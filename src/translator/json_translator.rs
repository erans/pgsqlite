use crate::PgSqliteError;
use sqlparser::ast::VisitMut;

/// Translates PostgreSQL JSON/JSONB types to SQLite-compatible types
pub struct JsonTranslator;

impl JsonTranslator {
    /// Translate SQL statement, converting JSON/JSONB types to TEXT
    pub fn translate_statement(sql: &str) -> Result<String, PgSqliteError> {
        // Quick check to avoid regex if not needed
        let lower_sql = sql.to_lowercase();
        if !lower_sql.contains("json") && !lower_sql.contains("jsonb") {
            return Ok(sql.to_string());
        }

        // For now, use simple string replacement for JSON/JSONB types
        // This is more reliable than trying to parse and modify the AST
        let mut result = sql.to_string();
        
        // Replace JSONB type (case-insensitive)
        result = Self::replace_type(&result, "JSONB", "TEXT");
        
        // Replace JSON type (case-insensitive)  
        result = Self::replace_type(&result, "JSON", "TEXT");
        
        Ok(result)
    }
    
    /// Replace a type name in SQL, preserving case and word boundaries
    fn replace_type(sql: &str, from_type: &str, to_type: &str) -> String {
        let regex_pattern = format!(r"\b{}\b", regex::escape(from_type));
        let re = regex::RegexBuilder::new(&regex_pattern)
            .case_insensitive(true)
            .build()
            .unwrap();
        re.replace_all(sql, to_type).to_string()
    }
    
    /// Check if a query is trying to use JSON/JSONB functions
    pub fn contains_json_operations(sql: &str) -> bool {
        let lower_sql = sql.to_lowercase();
        
        // PostgreSQL JSON operators and functions
        lower_sql.contains("->") ||
        lower_sql.contains("->>") ||
        lower_sql.contains("#>") ||
        lower_sql.contains("#>>") ||
        lower_sql.contains("@>") ||
        lower_sql.contains("<@") ||
        lower_sql.contains("?") ||
        lower_sql.contains("?|") ||
        lower_sql.contains("?&") ||
        lower_sql.contains("jsonb_") ||
        lower_sql.contains("json_") ||
        lower_sql.contains("to_json") ||
        lower_sql.contains("to_jsonb") ||
        lower_sql.contains("array_to_json") ||
        lower_sql.contains("row_to_json")
    }
    
    /// Translate JSON operators in SQL to SQLite-compatible functions
    pub fn translate_json_operators(sql: &str) -> Result<String, PgSqliteError> {
        Self::translate_json_operators_with_connection(sql, None)
    }

    pub fn translate_json_operators_with_connection(
        sql: &str,
        connection: Option<&rusqlite::Connection>,
    ) -> Result<String, PgSqliteError> {
        if !Self::contains_json_operators(sql) {
            return Ok(sql.to_string());
        }
        let Ok(mut statements) = sqlparser::parser::Parser::parse_sql(
            &sqlparser::dialect::PostgreSqlDialect {},
            sql,
        ) else {
            return Ok(sql.to_string());
        };
        let mut changed = false;
        for statement in &mut statements {
            let mut rewriter = JsonOperatorRewriter {
                changed: false,
                connection,
                context: crate::rewriter::QueryContext::default(),
                context_stack: Vec::new(),
            };
            let _ = statement.visit(&mut rewriter);
            changed |= rewriter.changed;
        }
        if !changed {
            return Ok(sql.to_string());
        }
        Ok(statements
            .iter()
            .map(|statement| statement.to_string())
            .collect::<Vec<_>>()
            .join("; "))
    }

    /// No longer needed - we use custom functions instead of $ paths
    pub fn restore_json_path_root(sql: &str) -> String {
        sql.to_string()
    }

    /// Check if SQL contains JSON operators
    fn contains_json_operators(sql: &str) -> bool {
        sql.contains("->") ||
        sql.contains("->>") ||
        sql.contains("#>") ||
        sql.contains("#>>") ||
        sql.contains("@>") ||
        sql.contains("<@") ||
        sql.contains("?") ||
        sql.contains("?|") ||
        sql.contains("?&")
    }
}

struct JsonOperatorRewriter<'a> {
    changed: bool,
    connection: Option<&'a rusqlite::Connection>,
    context: crate::rewriter::QueryContext,
    context_stack: Vec<crate::rewriter::QueryContext>,
}

impl JsonOperatorRewriter<'_> {
    fn operand_is_array(&self, expr: &sqlparser::ast::Expr) -> bool {
        if is_array_expr(expr) {
            return true;
        }
        let Some(connection) = self.connection else {
            return false;
        };
        let mut resolver = crate::rewriter::ExpressionTypeResolver::new(connection);
        resolver
            .resolve_expr_type(expr, &self.context)
            .is_array()
    }
}

impl sqlparser::ast::VisitorMut for JsonOperatorRewriter<'_> {
    type Break = ();

    fn pre_visit_query(
        &mut self,
        query: &mut sqlparser::ast::Query,
    ) -> std::ops::ControlFlow<()> {
        self.context_stack.push(std::mem::take(&mut self.context));
        self.context = if let Some(connection) = self.connection {
            let mut resolver = crate::rewriter::ExpressionTypeResolver::new(connection);
            resolver.build_context(query)
        } else {
            crate::rewriter::QueryContext::default()
        };
        std::ops::ControlFlow::Continue(())
    }

    fn post_visit_query(
        &mut self,
        _query: &mut sqlparser::ast::Query,
    ) -> std::ops::ControlFlow<()> {
        self.context = self.context_stack.pop().unwrap_or_default();
        std::ops::ControlFlow::Continue(())
    }

    fn pre_visit_statement(
        &mut self,
        statement: &mut sqlparser::ast::Statement,
    ) -> std::ops::ControlFlow<()> {
        use sqlparser::ast::{FromTable, Statement, TableObject};
        self.context_stack.push(std::mem::take(&mut self.context));
        let mut context = crate::rewriter::QueryContext::default();
        if let Some(connection) = self.connection {
            let mut resolver = crate::rewriter::ExpressionTypeResolver::new(connection);
            match statement {
                Statement::Update { table, .. } => {
                    resolver.process_table_with_joins(&table.relation, &table.joins, &mut context);
                }
                Statement::Insert(insert) => {
                    if let TableObject::TableName(name) = &insert.table {
                        let table_name = name
                            .0
                            .last()
                            .and_then(sqlparser::ast::ObjectNamePart::as_ident)
                            .map(|ident| ident.value.to_ascii_lowercase())
                            .unwrap_or_else(|| name.to_string());
                        if let Some(alias) = &insert.table_alias {
                            context
                                .table_aliases
                                .insert(alias.value.to_ascii_lowercase(), table_name.clone());
                        }
                        context.default_table = Some(table_name);
                    }
                }
                Statement::Delete(delete) => {
                    let tables = match &delete.from {
                        FromTable::WithFromKeyword(tables)
                        | FromTable::WithoutKeyword(tables) => tables,
                    };
                    for table in tables {
                        resolver.process_table_with_joins(&table.relation, &table.joins, &mut context);
                    }
                }
                _ => {}
            }
        }
        self.context = context;
        std::ops::ControlFlow::Continue(())
    }

    fn post_visit_statement(
        &mut self,
        _statement: &mut sqlparser::ast::Statement,
    ) -> std::ops::ControlFlow<()> {
        self.context = self.context_stack.pop().unwrap_or_default();
        std::ops::ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut sqlparser::ast::Expr) -> std::ops::ControlFlow<()> {
        use sqlparser::ast::{BinaryOperator, Expr};

        let Expr::BinaryOp { left, op, right } = expr else {
            return std::ops::ControlFlow::Continue(());
        };

        let transformed = match op {
            BinaryOperator::AtArrow => {
                if self.operand_is_array(left)
                    || self.operand_is_array(right)
                    || is_brace_array_literal(left)
                    || is_brace_array_literal(right)
                {
                    None
                } else {
                    Some(make_function("jsonb_contains", vec![(**left).clone(), (**right).clone()]))
                }
            }
            BinaryOperator::ArrowAt => {
                if self.operand_is_array(left)
                    || self.operand_is_array(right)
                    || is_brace_array_literal(left)
                    || is_brace_array_literal(right)
                {
                    None
                } else {
                    Some(make_function("jsonb_contained", vec![(**left).clone(), (**right).clone()]))
                }
            }
            BinaryOperator::Question => Some(make_function(
                "pgsqlite_json_has_key",
                vec![(**left).clone(), (**right).clone()],
            )),
            BinaryOperator::QuestionPipe => Some(make_function(
                "pgsqlite_json_has_any_key",
                vec![(**left).clone(), key_list_argument(right)],
            )),
            BinaryOperator::QuestionAnd => Some(make_function(
                "pgsqlite_json_has_all_keys",
                vec![(**left).clone(), key_list_argument(right)],
            )),
            BinaryOperator::Arrow | BinaryOperator::LongArrow => {
                let name = if integer_index_literal(right).is_some() {
                    match op {
                        BinaryOperator::LongArrow => "pgsqlite_json_get_array_text",
                        _ => "pgsqlite_json_get_array_json",
                    }
                } else if is_string_literal(right) {
                    match op {
                        BinaryOperator::LongArrow => "pgsqlite_json_get_text",
                        _ => "pgsqlite_json_get_json",
                    }
                } else {
                    match op {
                        BinaryOperator::LongArrow => "pgsqlite_json_get_dynamic_text",
                        _ => "pgsqlite_json_get_dynamic_json",
                    }
                };
                Some(make_function(name, vec![(**left).clone(), (**right).clone()]))
            }
            BinaryOperator::HashArrow => Some(make_function(
                "pgsqlite_json_path_json",
                vec![(**left).clone(), path_argument(right)],
            )),
            BinaryOperator::HashLongArrow => Some(make_function(
                "pgsqlite_json_path_text",
                vec![(**left).clone(), path_argument(right)],
            )),
            _ => None,
        };

        if let Some(new_expr) = transformed {
            *expr = new_expr;
            self.changed = true;
        }
        std::ops::ControlFlow::Continue(())
    }
}

fn integer_index_literal(expr: &sqlparser::ast::Expr) -> Option<i64> {
    use sqlparser::ast::{Expr, UnaryOperator, Value, ValueWithSpan};
    match expr {
        Expr::Value(ValueWithSpan { value: Value::Number(value, _), .. }) => {
            value.parse::<i64>().ok()
        }
        Expr::UnaryOp { op: UnaryOperator::Minus, expr } => {
            integer_index_literal(expr).map(|value| -value)
        }
        Expr::UnaryOp { op: UnaryOperator::Plus, expr } => integer_index_literal(expr),
        _ => None,
    }
}

fn is_brace_array_literal(expr: &sqlparser::ast::Expr) -> bool {
    if let sqlparser::ast::Expr::Value(sqlparser::ast::ValueWithSpan {
        value: sqlparser::ast::Value::SingleQuotedString(value),
        ..
    }) = expr
    {
        let trimmed = value.trim();
        trimmed.starts_with('{')
            && trimmed.ends_with('}')
            && serde_json::from_str::<serde_json::Value>(trimmed).is_err()
    } else {
        false
    }
}

fn is_string_literal(expr: &sqlparser::ast::Expr) -> bool {
    matches!(
        expr,
        sqlparser::ast::Expr::Value(sqlparser::ast::ValueWithSpan {
            value: sqlparser::ast::Value::SingleQuotedString(_),
            ..
        })
    )
}

fn is_array_expr(expr: &sqlparser::ast::Expr) -> bool {
    match expr {
        sqlparser::ast::Expr::Array(_) => true,
        sqlparser::ast::Expr::Nested(inner)
        | sqlparser::ast::Expr::Cast { expr: inner, .. } => is_array_expr(inner),
        _ => false,
    }
}

fn normalize_braced_list(inner: &str) -> String {
    let mut entries: Vec<(String, bool)> = Vec::new();
    let mut current = String::new();
    let mut chars = inner.chars().peekable();
    let mut quoted = false;
    let mut token_quoted = false;
    let mut saw_escape = false;
    while let Some(c) = chars.next() {
        if quoted {
            if c == '\\' {
                saw_escape = true;
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            } else if c == '"' {
                quoted = false;
            } else {
                current.push(c);
            }
        } else {
            match c {
                '"' => {
                    if current.trim().is_empty() {
                        current.clear();
                    }
                    quoted = true;
                    token_quoted = true;
                }
                ',' => {
                    entries.push((
                        if token_quoted {
                            current.clone()
                        } else {
                            current.trim().to_string()
                        },
                        token_quoted,
                    ));
                    current.clear();
                    token_quoted = false;
                }
                '\\' => {
                    saw_escape = true;
                    if let Some(next) = chars.next() {
                        current.push(next);
                    }
                }
                c if token_quoted && c.is_whitespace() => {}
                _ => current.push(c),
            }
        }
    }
    entries.push((
        if token_quoted {
            current.clone()
        } else {
            current.trim().to_string()
        },
        token_quoted,
    ));
    let complex = saw_escape
        || entries.iter().any(|(value, quoted)| {
            *quoted || (!*quoted && value.eq_ignore_ascii_case("NULL"))
        });
    if !complex {
        return entries
            .into_iter()
            .map(|(value, _)| value)
            .collect::<Vec<_>>()
            .join(",");
    }
    let values: Vec<serde_json::Value> = entries
        .into_iter()
        .map(|(value, quoted)| {
            if !quoted && value.eq_ignore_ascii_case("NULL") {
                serde_json::Value::Null
            } else {
                serde_json::Value::String(value)
            }
        })
        .collect();
    serde_json::to_string(&values).unwrap_or_else(|_| inner.to_string())
}

fn array_argument_expr(array: &sqlparser::ast::Array) -> sqlparser::ast::Expr {
    if let Some(literal) = array_expr_to_json_literal(array) {
        return literal;
    }
    let args = array
        .elem
        .iter()
        .map(|element| match element {
            sqlparser::ast::Expr::Array(inner) => array_argument_expr(inner),
            other => other.clone(),
        })
        .collect();
    make_function("json_array", args)
}

fn path_argument(expr: &sqlparser::ast::Expr) -> sqlparser::ast::Expr {
    match expr {
        sqlparser::ast::Expr::Value(sqlparser::ast::ValueWithSpan {
            value: sqlparser::ast::Value::SingleQuotedString(path),
            ..
        }) => {
            let trimmed = path.trim();
            let inner = trimmed
                .strip_prefix('{')
                .and_then(|value| value.strip_suffix('}'))
                .unwrap_or(trimmed);
            string_literal(&normalize_braced_list(inner))
        }
        sqlparser::ast::Expr::Array(array) => array_argument_expr(array),
        _ => expr.clone(),
    }
}

fn key_list_argument(expr: &sqlparser::ast::Expr) -> sqlparser::ast::Expr {
    match expr {
        sqlparser::ast::Expr::Array(array) => array_argument_expr(array),
        sqlparser::ast::Expr::Value(sqlparser::ast::ValueWithSpan {
            value: sqlparser::ast::Value::SingleQuotedString(keys),
            ..
        }) => {
            let trimmed = keys.trim();
            if let Some(inner) = trimmed.strip_prefix('{').and_then(|v| v.strip_suffix('}')) {
                string_literal(&normalize_braced_list(inner))
            } else {
                expr.clone()
            }
        }
        _ => expr.clone(),
    }
}

fn array_expr_to_json_literal(array: &sqlparser::ast::Array) -> Option<sqlparser::ast::Expr> {
    use sqlparser::ast::{Value, ValueWithSpan};
    fn convert(expr: &sqlparser::ast::Expr) -> Option<serde_json::Value> {
        match expr {
            sqlparser::ast::Expr::Value(ValueWithSpan { value, .. }) => match value {
                Value::SingleQuotedString(s) => Some(serde_json::Value::String(s.clone())),
                Value::Number(n, _) => serde_json::from_str(n).ok(),
                Value::Boolean(b) => Some(serde_json::Value::Bool(*b)),
                Value::Null => Some(serde_json::Value::Null),
                _ => None,
            },
            sqlparser::ast::Expr::Array(inner) => inner
                .elem
                .iter()
                .map(convert)
                .collect::<Option<Vec<_>>>()
                .map(serde_json::Value::Array),
            _ => None,
        }
    }
    let values = array.elem.iter().map(convert).collect::<Option<Vec<_>>>()?;
    let json = serde_json::to_string(&serde_json::Value::Array(values)).ok()?;
    Some(sqlparser::ast::Expr::Value(ValueWithSpan {
        value: Value::SingleQuotedString(json),
        span: sqlparser::tokenizer::Span::empty(),
    }))
}

fn string_literal(value: &str) -> sqlparser::ast::Expr {
    sqlparser::ast::Expr::Value(sqlparser::ast::ValueWithSpan {
        value: sqlparser::ast::Value::SingleQuotedString(value.to_string()),
        span: sqlparser::tokenizer::Span::empty(),
    })
}

fn make_function(name: &str, args: Vec<sqlparser::ast::Expr>) -> sqlparser::ast::Expr {
    use sqlparser::ast::{
        Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments,
        Ident, ObjectName, ObjectNamePart,
    };
    Expr::Function(Function {
        name: ObjectName(vec![ObjectNamePart::Identifier(Ident::new(name))]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)))
                .collect(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_create_table_json_translation() {
        let sql = "CREATE TABLE test (id INTEGER, data JSON, metadata JSONB)";
        let translated = JsonTranslator::translate_statement(sql).unwrap();
        
        // Should convert JSON/JSONB to TEXT
        assert!(translated.contains("TEXT"));
        assert!(!translated.to_uppercase().contains("JSONB"));
        assert!(!translated.to_uppercase().contains(" JSON"));
    }
    
    #[test]
    fn test_alter_table_json_translation() {
        let sql = "ALTER TABLE test ADD COLUMN config JSONB";
        let translated = JsonTranslator::translate_statement(sql).unwrap();
        
        assert!(translated.contains("TEXT"));
        assert!(!translated.to_uppercase().contains("JSONB"));
    }
    
    #[test]
    fn test_json_operation_detection() {
        assert!(JsonTranslator::contains_json_operations("SELECT data->>'name' FROM users"));
        assert!(JsonTranslator::contains_json_operations("SELECT * WHERE config @> '{\"active\": true}'"));
        assert!(JsonTranslator::contains_json_operations("SELECT jsonb_array_length(items) FROM orders"));
        assert!(!JsonTranslator::contains_json_operations("SELECT * FROM users"));
    }
    
    #[test]
    fn test_text_extract_operator() {
        // Test ->> operator with string key
        let sql = "SELECT data->>'name' FROM users";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT pgsqlite_json_get_text(data, 'name') FROM users");
        
        // Test ->> operator with integer index
        let sql = "SELECT items->>0 FROM orders";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT pgsqlite_json_get_array_text(items, 0) FROM orders");
        
        // Test with table alias
        let sql = "SELECT u.data->>'email' FROM users u";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT pgsqlite_json_get_text(u.data, 'email') FROM users AS u");
    }
    
    #[test]
    fn test_json_extract_operator() {
        // Test -> operator with string key
        let sql = "SELECT data->'address' FROM users";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT pgsqlite_json_get_json(data, 'address') FROM users");
        
        // Test -> operator with integer index
        let sql = "SELECT tags->1 FROM posts";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT pgsqlite_json_get_array_json(tags, 1) FROM posts");
    }
    
    #[test]
    fn test_path_operators() {
        // Test #>> operator
        let sql = "SELECT data#>>'{address,city}' FROM users";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT pgsqlite_json_path_text(data, 'address,city') FROM users");
        
        // Test #> operator
        let sql = "SELECT data#>'{items,0}' FROM orders";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT pgsqlite_json_path_json(data, 'items,0') FROM orders");
    }
    
    #[test]
    fn test_contains_operators() {
        // Test @> operator
        let sql = "SELECT * FROM users WHERE data @> '{\"active\": true}'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT * FROM users WHERE jsonb_contains(data, '{\"active\": true}')");
        
        // Test <@ operator
        let sql = "SELECT * FROM items WHERE metadata <@ '{\"type\": \"product\", \"status\": \"active\"}'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT * FROM items WHERE jsonb_contained(metadata, '{\"type\": \"product\", \"status\": \"active\"}')");
        
        // Test <@ operator with reversed operands
        let sql = "SELECT id FROM users WHERE '{\"name\": \"Bob\"}' <@ data";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT id FROM users WHERE jsonb_contained('{\"name\": \"Bob\"}', data)");
    }
    
    #[test]
    fn test_combined_operators() {
        // Test multiple operators in one query
        let sql = "SELECT id, data->>'name', data->'address' FROM users WHERE data @> '{\"verified\": true}'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert!(translated.contains("pgsqlite_json_get_text(data, 'name')"));
        assert!(translated.contains("pgsqlite_json_get_json(data, 'address')"));
        assert!(translated.contains("jsonb_contains(data, '{\"verified\": true}')"));
    }
    
    #[test]
    fn test_chained_operators() {
        // Test chained JSON operations like data->'items'->1->>'name'
        let sql = "SELECT id, data->'items'->1->>'name' AS item_name FROM test";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        
        // The translation should at least start replacing the operators with our custom functions
        assert!(translated.contains("pgsqlite_json_get_json(data, 'items')"));
        assert!(translated.contains("pgsqlite_json_get"));
        // The key improvement is that our custom functions can handle any input type
        // which solves the original "Invalid function parameter type" error
    }
    
    #[test]
    fn test_existence_operators() {
        // Test ? operator (key exists)
        let sql = "SELECT * FROM users WHERE data ? 'name'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT * FROM users WHERE pgsqlite_json_has_key(data, 'name')");
        
        // Test ?| operator (any key exists)
        let sql = "SELECT * FROM users WHERE config ?| '{admin,user}'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT * FROM users WHERE pgsqlite_json_has_any_key(config, 'admin,user')");
        
        // Test ?& operator (all keys exist)
        let sql = "SELECT * FROM items WHERE metadata ?& '{name,price,category}'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT * FROM items WHERE pgsqlite_json_has_all_keys(metadata, 'name,price,category')");
        
        // Test with table alias
        let sql = "SELECT u.id FROM users u WHERE u.profile ? 'email'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, "SELECT u.id FROM users AS u WHERE pgsqlite_json_has_key(u.profile, 'email')");
    }

    #[test]
    fn test_literal_jsonb_operators() {
        let sql = "SELECT '{\"a\":1,\"b\":2}' @> '{\"b\":2}'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(
            translated,
            "SELECT jsonb_contains('{\"a\":1,\"b\":2}', '{\"b\":2}')"
        );

        let sql = "SELECT '{\"a\":1}' ? 'a'";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(
            translated,
            "SELECT pgsqlite_json_has_key('{\"a\":1}', 'a')"
        );

        let sql = "SELECT '{\"a\":1}' ?& ARRAY['a', 'b']";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert!(
            translated.contains("pgsqlite_json_has_all_keys")
                && translated.contains("[\"a\",\"b\"]"),
            "{translated}"
        );

        let sql = "SELECT ARRAY[1] <@ ARRAY[1,2]";
        let translated = JsonTranslator::translate_json_operators(sql).unwrap();
        assert_eq!(translated, sql);
    }

}