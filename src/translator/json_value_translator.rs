use std::collections::HashMap;
use std::ops::ControlFlow;

use rusqlite::Connection;
use sqlparser::ast::{
    Expr, FromTable, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, ObjectNamePart, Query, Statement, TableObject, Value,
    ValueWithSpan, VisitMut, VisitorMut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::rewriter::{ExpressionTypeResolver, QueryContext};
use crate::types::PgType;
use crate::PgSqliteError;

pub struct JsonValueTranslator;

const JSON_VALUE_TARGETS: [&str; 13] = [
    "to_json",
    "json_build_object",
    "jsonb_build_object",
    "json_build_array",
    "jsonb_build_array",
    "json_object",
    "json_object_agg",
    "jsonb_object_agg",
    "json_agg",
    "jsonb_agg",
    "array_to_json",
    "row_to_json",
    "json_array",
];

impl JsonValueTranslator {
    pub fn needs_translation(query: &str) -> bool {
        let lower = query.to_ascii_lowercase();
        JSON_VALUE_TARGETS.iter().any(|name| lower.contains(name))
    }

    pub fn translate(query: &str, conn: &Connection) -> Result<String, PgSqliteError> {
        Self::translate_with_param_types(query, conn, &[])
    }

    pub fn translate_with_param_types(
        query: &str,
        conn: &Connection,
        param_oids: &[i32],
    ) -> Result<String, PgSqliteError> {
        if !Self::needs_translation(query) {
            return Ok(query.to_string());
        }
        let Ok(mut statements) = Parser::parse_sql(&PostgreSqlDialect {}, query) else {
            return Ok(query.to_string());
        };
        let param_types: HashMap<usize, PgType> = param_oids
            .iter()
            .enumerate()
            .filter_map(|(index, oid)| PgType::from_oid(*oid).map(|pg_type| (index + 1, pg_type)))
            .collect();
        let mut changed = false;
        for statement in &mut statements {
            let mut rewriter = JsonValueRewriter::new(conn, param_types.clone());
            let _ = statement.visit(&mut rewriter);
            changed |= rewriter.changed;
        }
        if !changed {
            return Ok(query.to_string());
        }
        Ok(statements
            .iter()
            .map(|statement| statement.to_string())
            .collect::<Vec<_>>()
            .join("; "))
    }
}

struct JsonValueRewriter<'a> {
    resolver: ExpressionTypeResolver<'a>,
    context: QueryContext,
    context_stack: Vec<QueryContext>,
    param_types: HashMap<usize, PgType>,
    changed: bool,
}

impl<'a> JsonValueRewriter<'a> {
    fn new(conn: &'a Connection, param_types: HashMap<usize, PgType>) -> Self {
        Self {
            resolver: ExpressionTypeResolver::new(conn),
            context: QueryContext::default(),
            context_stack: Vec::new(),
            param_types,
            changed: false,
        }
    }

    fn kind_for_type(pg_type: PgType) -> Option<&'static str> {
        if pg_type.is_array() {
            return Some("json");
        }
        match pg_type {
            PgType::Bool => Some("bool"),
            PgType::Json | PgType::Jsonb => Some("json"),
            PgType::Date => Some("date"),
            PgType::Time => Some("time"),
            PgType::Timetz => Some("timetz"),
            PgType::Timestamp => Some("timestamp"),
            PgType::Timestamptz => Some("timestamptz"),
            PgType::Interval => Some("interval"),
            _ => None,
        }
    }

    fn type_kind(&mut self, expr: &Expr) -> Option<&'static str> {
        if let Expr::Value(ValueWithSpan { value: Value::Placeholder(name), .. }) = expr
            && let Some(index) = placeholder_index(name)
            && let Some(pg_type) = self.param_types.get(&index)
        {
            return Self::kind_for_type(*pg_type);
        }
        let pg_type = self.resolver.resolve_expr_type(expr, &self.context);
        Self::kind_for_type(pg_type)
    }

    fn rewrite_argument(
        &mut self,
        arg: &mut FunctionArg,
        mode: ArgumentMode,
    ) -> bool {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = arg else {
            return false;
        };
        let Some(kind) = self.type_kind(expr) else {
            return false;
        };
        let original = lower_typed_string(expr);
        let value_call = make_function(
            "__pgsqlite_json_value",
            vec![original, string_literal(kind)],
        );
        *expr = match mode {
            ArgumentMode::RawMarker => make_function("__pgsqlite_json_raw", vec![value_call]),
            ArgumentMode::SqliteJson => make_function("json", vec![value_call]),
        };
        true
    }

    fn rewrite_pair_values(&mut self, args: &mut FunctionArguments, mode: ArgumentMode) -> bool {
        let FunctionArguments::List(list) = args else {
            return false;
        };
        let mut changed = false;
        let mut index = 1usize;
        while index < list.args.len() {
            changed |= self.rewrite_argument(&mut list.args[index], mode);
            index += 2;
        }
        changed
    }

    fn rewrite_all_args(&mut self, args: &mut FunctionArguments, mode: ArgumentMode) -> bool {
        let FunctionArguments::List(list) = args else {
            return false;
        };
        let mut changed = false;
        for arg in &mut list.args {
            changed |= self.rewrite_argument(arg, mode);
        }
        changed
    }

    fn rewrite_function(&mut self, mut function: Function) -> Expr {
        let name = function
            .name
            .0
            .last()
            .and_then(ObjectNamePart::as_ident)
            .map(|ident| ident.value.to_ascii_lowercase())
            .unwrap_or_default();

        match name.as_str() {
            "to_json" | "to_jsonb" | "array_to_json" => {
                if let FunctionArguments::List(list) = &mut function.args
                    && list.args.len() == 1
                    && let FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) = &mut list.args[0]
                {
                    let original = expr.clone();
                    if let Some(kind) = self.type_kind(&original) {
                        self.changed = true;
                        let value_call = make_function(
                            "__pgsqlite_json_value",
                            vec![lower_typed_string(&original), string_literal(kind)],
                        );
                        *expr = make_function("__pgsqlite_json_raw", vec![value_call]);
                    }
                }
            }
            "json_build_object" | "jsonb_build_object" => {
                self.changed |= self.rewrite_pair_values(&mut function.args, ArgumentMode::RawMarker);
            }
            "json_build_array" | "jsonb_build_array" => {
                self.changed |= self.rewrite_all_args(&mut function.args, ArgumentMode::RawMarker);
            }
            "json_object" => {
                self.changed |= self.rewrite_pair_values(&mut function.args, ArgumentMode::SqliteJson);
            }
            "json_object_agg" | "jsonb_object_agg" => {
                self.changed |= self.rewrite_pair_values(&mut function.args, ArgumentMode::RawMarker);
            }
            "json_agg" | "jsonb_agg" => {
                self.changed |= self.rewrite_all_args(&mut function.args, ArgumentMode::RawMarker);
            }
            "json_array" => {
                self.changed |= self.rewrite_all_args(&mut function.args, ArgumentMode::SqliteJson);
            }
            _ => {}
        }
        Expr::Function(function)
    }
}

#[derive(Clone, Copy)]
enum ArgumentMode {
    RawMarker,
    SqliteJson,
}

impl VisitorMut for JsonValueRewriter<'_> {
    type Break = ();

    fn pre_visit_statement(&mut self, statement: &mut Statement) -> ControlFlow<()> {
        self.context_stack.push(std::mem::take(&mut self.context));
        let mut context = QueryContext::default();
        match statement {
            Statement::Update { table, .. } => {
                self.resolver
                    .process_table_with_joins(&table.relation, &table.joins, &mut context);
            }
            Statement::Insert(insert) => {
                if let TableObject::TableName(name) = &insert.table {
                    let table_name = object_name_lower(name);
                    if let Some(alias) = &insert.table_alias {
                        let alias_name = if alias.quote_style.is_some() {
                            alias.value.clone()
                        } else {
                            alias.value.to_ascii_lowercase()
                        };
                        context.table_aliases.insert(alias_name, table_name.clone());
                    }
                    context.default_table = Some(table_name);
                }
            }
            Statement::Delete(delete) => {
                let tables = match &delete.from {
                    FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
                };
                for table in tables {
                    self.resolver
                        .process_table_with_joins(&table.relation, &table.joins, &mut context);
                }
            }
            _ => {}
        }
        self.context = context;
        ControlFlow::Continue(())
    }

    fn post_visit_statement(&mut self, _statement: &mut Statement) -> ControlFlow<()> {
        self.context = self.context_stack.pop().unwrap_or_default();
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        let parent = std::mem::take(&mut self.context);
        self.context_stack.push(parent.clone());
        let child = self.resolver.build_context(query);
        let mut merged = parent;
        merged.table_aliases.extend(child.table_aliases);
        merged.cte_columns.extend(child.cte_columns);
        merged.derived_table_columns.extend(child.derived_table_columns);
        if child.default_table.is_some() {
            merged.default_table = child.default_table;
        }
        self.context = merged;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<()> {
        self.context = self.context_stack.pop().unwrap_or_default();
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let placeholder = Expr::Identifier(Ident::new("__pgsqlite_json_placeholder"));
        let current = std::mem::replace(expr, placeholder);
        *expr = match current {
            Expr::Function(function) => self.rewrite_function(function),
            other => other,
        };
        ControlFlow::Continue(())
    }
}

fn placeholder_index(name: &str) -> Option<usize> {
    let digits = name.trim_start_matches(['$', '?']).trim();
    digits.parse::<usize>().ok().filter(|index| *index > 0)
}

fn object_name_lower(name: &ObjectName) -> String {
    name.0
        .last()
        .and_then(ObjectNamePart::as_ident)
        .map(|ident| {
            if ident.quote_style.is_some() {
                ident.value.clone()
            } else {
                ident.value.to_ascii_lowercase()
            }
        })
        .unwrap_or_else(|| name.to_string())
}

fn lower_typed_string(expr: &Expr) -> Expr {
    match expr {
        Expr::TypedString { data_type, value } => {
            rewrite_typed_string(data_type, value).unwrap_or_else(|| expr.clone())
        }
        other => other.clone(),
    }
}

fn rewrite_typed_string(data_type: &sqlparser::ast::DataType, value: &Value) -> Option<Expr> {
    let Value::SingleQuotedString(text) = value else {
        return None;
    };
    let upper = data_type.to_string().to_ascii_uppercase();
    let pg_type = if upper.starts_with("DATE") && !upper.contains("TIME") {
        crate::types::PgType::Date
    } else if upper.contains("TIMETZ") || upper.contains("TIME WITH TIME ZONE") {
        crate::types::PgType::Timetz
    } else if upper.starts_with("TIME") && !upper.contains("STAMP") {
        crate::types::PgType::Time
    } else if upper.contains("TIMESTAMPTZ") || upper.contains("TIMESTAMP WITH TIME ZONE") {
        crate::types::PgType::Timestamptz
    } else if upper.contains("TIMESTAMP") {
        crate::types::PgType::Timestamp
    } else {
        return None;
    };
    let stored = crate::types::value_converter::ValueConverter::pg_to_sqlite(text, pg_type).ok()?;
    stored.parse::<i128>().ok()?;
    Some(Expr::Value(ValueWithSpan {
        value: Value::Number(stored, false),
        span: sqlparser::tokenizer::Span::empty(),
    }))
}

fn string_literal(value: &str) -> Expr {
    Expr::Value(ValueWithSpan {
        value: Value::SingleQuotedString(value.to_string()),
        span: sqlparser::tokenizer::Span::empty(),
    })
}

fn make_function(name: &str, args: Vec<Expr>) -> Expr {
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
    fn placeholder_typed_by_parse_oid_is_wrapped() {
        let conn = Connection::open_in_memory().unwrap();
        let translated = JsonValueTranslator::translate_with_param_types(
            "SELECT json_build_object('b', $1)",
            &conn,
            &[crate::types::PgType::Bool.to_oid()],
        )
        .unwrap();
        assert!(translated.contains("'bool'"), "{translated}");
    }

    #[test]
    fn unrelated_typed_string_is_not_lowered() {
        let conn = Connection::open_in_memory().unwrap();
        let translated = JsonValueTranslator::translate(
            "SELECT DATE '2024-01-15', to_json(true)",
            &conn,
        )
        .unwrap();
        assert!(translated.contains("DATE '2024-01-15'"), "{translated}");
        assert!(
            translated.contains("__pgsqlite_json_value(true, 'bool')"),
            "{translated}"
        );
    }
}
