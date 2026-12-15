use sqlparser::ast::{Expr, BinaryOperator, Value as SqlValue, UnaryOperator};
use std::collections::HashMap;
use tracing::debug;

/// Evaluates WHERE clauses against catalog row data
pub struct WhereEvaluator;

impl WhereEvaluator {
    /// Evaluate a WHERE clause expression against a row of data.
    /// Unknown predicates default to including the row.
    pub fn evaluate(
        expr: &Expr,
        row_data: &HashMap<String, String>,
        column_mapping: &HashMap<String, usize>,
    ) -> bool {
        Self::evaluate_opt(expr, row_data, column_mapping).unwrap_or(true)
    }

    /// Evaluate a WHERE clause expression, returning `None` when it cannot be
    /// evaluated. Keeping unknown as `None` lets `NOT` preserve uncertainty
    /// instead of flipping it into exclusion.
    pub fn evaluate_opt(
        expr: &Expr,
        row_data: &HashMap<String, String>,
        column_mapping: &HashMap<String, usize>,
    ) -> Option<bool> {
        match expr {
            Expr::BinaryOp { left, op, right } => {
                Self::evaluate_binary_op(left, op, right, row_data, column_mapping)
            }
            Expr::UnaryOp { op, expr } => {
                Self::evaluate_unary_op(op, expr, row_data, column_mapping)
            }
            Expr::Nested(expr) => Self::evaluate_opt(expr, row_data, column_mapping),
            Expr::InList { expr, list, negated } => {
                Self::evaluate_in_list(expr, list, *negated, row_data, column_mapping)
            }
            Expr::IsNull(expr) => Self::get_expression_value(expr, row_data).map(|v| v.is_none()),
            Expr::IsNotNull(expr) => {
                Self::get_expression_value(expr, row_data).map(|v| v.is_some())
            }
            Expr::Like { expr, pattern, negated, .. } => {
                Self::evaluate_like(expr, pattern, *negated, row_data, column_mapping)
            }
            Expr::ILike { expr, pattern, negated, .. } => {
                Self::evaluate_ilike(expr, pattern, *negated, row_data, column_mapping)
            }
            Expr::Value(val) => Some(match &val.value {
                SqlValue::Boolean(b) => *b,
                SqlValue::SingleQuotedString(s) => s == "t" || s == "true",
                _ => false,
            }),
            Expr::Function(func) => {
                let func_name = func.name.to_string().to_lowercase();
                if func_name == "pg_table_is_visible" || func_name == "pg_catalog.pg_table_is_visible" {
                    Some(true)
                } else {
                    debug!("Unsupported function in WHERE clause: {}", func_name);
                    None
                }
            }
            _ => {
                debug!("Unsupported WHERE expression type: {:?}", expr);
                None
            }
        }
    }

    fn evaluate_binary_op(
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        row_data: &HashMap<String, String>,
        column_mapping: &HashMap<String, usize>,
    ) -> Option<bool> {
        match op {
            BinaryOperator::Eq => {
                let left_val = Self::get_expression_value(left, row_data);
                let right_val = Self::get_expression_value(right, row_data);
                match (left_val, right_val) {
                    (Some(left_val), Some(right_val)) => Some(left_val == right_val),
                    _ => None,
                }
            }
            BinaryOperator::NotEq => {
                let left_val = Self::get_expression_value(left, row_data);
                let right_val = Self::get_expression_value(right, row_data);
                match (left_val, right_val) {
                    (Some(left_val), Some(right_val)) => Some(left_val != right_val),
                    _ => None,
                }
            }
            BinaryOperator::Lt => Self::compare_operands(left, right, row_data, |l, r| {
                Self::compare_values(l, r) < 0
            }),
            BinaryOperator::LtEq => Self::compare_operands(left, right, row_data, |l, r| {
                Self::compare_values(l, r) <= 0
            }),
            BinaryOperator::Gt => Self::compare_operands(left, right, row_data, |l, r| {
                Self::compare_values(l, r) > 0
            }),
            BinaryOperator::GtEq => Self::compare_operands(left, right, row_data, |l, r| {
                Self::compare_values(l, r) >= 0
            }),
            BinaryOperator::And => {
                let left = Self::evaluate_opt(left, row_data, column_mapping);
                let right = Self::evaluate_opt(right, row_data, column_mapping);
                match (left, right) {
                    (Some(false), _) | (_, Some(false)) => Some(false),
                    (Some(true), Some(true)) => Some(true),
                    _ => None,
                }
            }
            BinaryOperator::Or => {
                let left = Self::evaluate_opt(left, row_data, column_mapping);
                let right = Self::evaluate_opt(right, row_data, column_mapping);
                match (left, right) {
                    (Some(true), _) | (_, Some(true)) => Some(true),
                    (Some(false), Some(false)) => Some(false),
                    _ => None,
                }
            }
            BinaryOperator::PGRegexMatch => {
                Self::evaluate_regex_match(left, right, false, row_data)
            }
            BinaryOperator::PGRegexNotMatch => {
                Self::evaluate_regex_match(left, right, true, row_data)
            }
            _ => {
                debug!("Unsupported binary operator: {:?}", op);
                None
            }
        }
    }

    fn evaluate_unary_op(
        op: &UnaryOperator,
        expr: &Expr,
        row_data: &HashMap<String, String>,
        column_mapping: &HashMap<String, usize>,
    ) -> Option<bool> {
        match op {
            UnaryOperator::Not => Self::evaluate_opt(expr, row_data, column_mapping).map(|v| !v),
            _ => {
                debug!("Unsupported unary operator: {:?}", op);
                None
            }
        }
    }

    fn compare_operands(
        left: &Expr,
        right: &Expr,
        row_data: &HashMap<String, String>,
        compare: impl FnOnce(&str, &str) -> bool,
    ) -> Option<bool> {
        match (
            Self::get_expression_value(left, row_data),
            Self::get_expression_value(right, row_data),
        ) {
            (Some(Some(left_val)), Some(Some(right_val))) => Some(compare(&left_val, &right_val)),
            (Some(_), Some(_)) => Some(false),
            _ => None,
        }
    }

    fn evaluate_in_list(
        expr: &Expr,
        list: &[Expr],
        negated: bool,
        row_data: &HashMap<String, String>,
        _column_mapping: &HashMap<String, usize>,
    ) -> Option<bool> {
        let value = match Self::get_expression_value(expr, row_data) {
            Some(Some(value)) => value,
            Some(None) => return Some(false),
            None => return None,
        };

        let mut found = false;
        let mut unknown = false;
        for item in list {
            match Self::get_expression_value(item, row_data) {
                Some(Some(item_val)) if value == item_val => {
                    found = true;
                    break;
                }
                Some(_) => {}
                None => unknown = true,
            }
        }

        if !found && unknown {
            None
        } else if negated {
            Some(!found)
        } else {
            Some(found)
        }
    }

    fn evaluate_like(
        expr: &Expr,
        pattern: &Expr,
        negated: bool,
        row_data: &HashMap<String, String>,
        _column_mapping: &HashMap<String, usize>,
    ) -> Option<bool> {
        match (
            Self::get_expression_value(expr, row_data),
            Self::get_expression_value(pattern, row_data),
        ) {
            (Some(Some(value)), Some(Some(pattern_str))) => {
                let matches = Self::like_match(&value, &pattern_str);
                debug!("LIKE evaluation: '{}' LIKE '{}' = {}", value, pattern_str, matches);
                Some(if negated { !matches } else { matches })
            }
            (Some(_), Some(_)) => {
                debug!("LIKE evaluation failed to get values from expressions");
                Some(false)
            }
            _ => None,
        }
    }

    fn evaluate_ilike(
        expr: &Expr,
        pattern: &Expr,
        negated: bool,
        row_data: &HashMap<String, String>,
        _column_mapping: &HashMap<String, usize>,
    ) -> Option<bool> {
        match (
            Self::get_expression_value(expr, row_data),
            Self::get_expression_value(pattern, row_data),
        ) {
            (Some(Some(value)), Some(Some(pattern_str))) => {
                let matches = Self::like_match(&value.to_lowercase(), &pattern_str.to_lowercase());
                Some(if negated { !matches } else { matches })
            }
            (Some(_), Some(_)) => Some(false),
            _ => None,
        }
    }

    fn evaluate_regex_match(
        expr: &Expr,
        pattern: &Expr,
        negated: bool,
        row_data: &HashMap<String, String>,
    ) -> Option<bool> {
        match (
            Self::get_expression_value(expr, row_data),
            Self::get_expression_value(pattern, row_data),
        ) {
            (Some(Some(value)), Some(Some(pattern_str))) => {
                // PostgreSQL ~ operator uses POSIX regex
                // For now, use simple pattern matching as a placeholder
                let matches = if pattern_str.starts_with('^') && pattern_str.ends_with('$') {
                    let pattern_content = &pattern_str[1..pattern_str.len() - 1];
                    value == pattern_content
                } else if let Some(pattern_content) = pattern_str.strip_prefix('^') {
                    value.starts_with(pattern_content)
                } else if pattern_str.ends_with('$') {
                    let pattern_content = &pattern_str[..pattern_str.len() - 1];
                    value.ends_with(pattern_content)
                } else {
                    value.contains(&pattern_str)
                };
                Some(if negated { !matches } else { matches })
            }
            (Some(_), Some(_)) => Some(false),
            _ => None,
        }
    }

    fn get_column_value(expr: &Expr, row_data: &HashMap<String, String>) -> Option<String> {
        match expr {
            Expr::Identifier(ident) => {
                row_data.get(&ident.value.to_lowercase()).cloned()
            }
            Expr::CompoundIdentifier(parts) => {
                // For compound identifiers like t.column, use just the column name
                if let Some(last) = parts.last() {
                    row_data.get(&last.value.to_lowercase()).cloned()
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Returns `None` for unevaluable expressions and `Some(None)` for SQL NULL.
    fn get_expression_value(
        expr: &Expr,
        row_data: &HashMap<String, String>,
    ) -> Option<Option<String>> {
        match expr {
            Expr::Value(val) => match &val.value {
                SqlValue::SingleQuotedString(s) => Some(Some(s.clone())),
                SqlValue::Number(n, _) => Some(Some(n.clone())),
                SqlValue::Boolean(b) => Some(Some(if *b { "t".to_string() } else { "f".to_string() })),
                SqlValue::Null => Some(None),
                _ => None,
            },
            Expr::Identifier(_) | Expr::CompoundIdentifier(_) => {
                Some(Self::get_column_value(expr, row_data))
            }
            Expr::Function(func) => {
                let func_name = func.name.to_string().to_lowercase();
                if func_name == "pg_table_is_visible"
                    || func_name == "pg_catalog.pg_table_is_visible"
                {
                    Some(Some("t".to_string()))
                } else {
                    None
                }
            }
            Expr::Nested(expr) => Self::get_expression_value(expr, row_data),
            _ => None,
        }
    }

    fn compare_values(left: &str, right: &str) -> i32 {
        // Try to compare as numbers first
        if let (Ok(left_num), Ok(right_num)) = (left.parse::<i64>(), right.parse::<i64>()) {
            left_num.cmp(&right_num) as i32
        } else if let (Ok(left_num), Ok(right_num)) = (left.parse::<f64>(), right.parse::<f64>()) {
            if left_num < right_num {
                -1
            } else if left_num > right_num {
                1
            } else {
                0
            }
        } else {
            // Compare as strings
            left.cmp(right) as i32
        }
    }

    fn like_match(value: &str, pattern: &str) -> bool {
        // Convert SQL LIKE pattern to simple pattern matching
        // % matches any sequence of characters
        // _ matches any single character
        
        // For simplicity, we'll use a basic implementation
        // that handles common cases
        if pattern == "%" {
            return true;
        }

        let pattern_chars: Vec<char> = pattern.chars().collect();
        let value_chars: Vec<char> = value.chars().collect();
        
        Self::like_match_recursive(&value_chars, &pattern_chars, 0, 0)
    }

    fn like_match_recursive(
        value: &[char],
        pattern: &[char],
        val_idx: usize,
        pat_idx: usize,
    ) -> bool {
        if pat_idx >= pattern.len() {
            return val_idx >= value.len();
        }

        if val_idx >= value.len() {
            // Only match if remaining pattern is all %
            return pattern[pat_idx..].iter().all(|&c| c == '%');
        }

        match pattern[pat_idx] {
            '%' => {
                // Try matching 0 or more characters
                for i in val_idx..=value.len() {
                    if Self::like_match_recursive(value, pattern, i, pat_idx + 1) {
                        return true;
                    }
                }
                false
            }
            '_' => {
                // Match exactly one character
                Self::like_match_recursive(value, pattern, val_idx + 1, pat_idx + 1)
            }
            c => {
                // Match literal character
                if value[val_idx] == c {
                    Self::like_match_recursive(value, pattern, val_idx + 1, pat_idx + 1)
                } else {
                    false
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::ast::{SetExpr, Statement};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    fn parse_where(where_sql: &str) -> Expr {
        let sql = format!("SELECT * FROM t WHERE {where_sql}");
        let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql).unwrap();
        let Statement::Query(query) = statements.remove(0) else {
            panic!("expected query");
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("expected select");
        };
        select.selection.expect("expected where clause")
    }

    #[test]
    fn test_unknown_function_is_unknown_and_not_stays_unknown() {
        let mut row_data = HashMap::new();
        row_data.insert("relname".to_string(), "users".to_string());
        let column_mapping = HashMap::new();

        let unknown = parse_where("foobar(relname)");
        assert_eq!(WhereEvaluator::evaluate_opt(&unknown, &row_data, &column_mapping), None);
        assert!(WhereEvaluator::evaluate(&unknown, &row_data, &column_mapping));

        let negated = parse_where("NOT foobar(relname)");
        assert_eq!(WhereEvaluator::evaluate_opt(&negated, &row_data, &column_mapping), None);
        assert!(WhereEvaluator::evaluate(&negated, &row_data, &column_mapping));
    }

    #[test]
    fn test_unknown_operand_in_value_predicates_stays_unknown() {
        let mut row_data = HashMap::new();
        row_data.insert("relname".to_string(), "users".to_string());
        let column_mapping = HashMap::new();

        for where_sql in [
            "NOT (foobar(relname) = 'x')",
            "NOT (foobar(relname) <> 'x')",
            "NOT (foobar(relname) LIKE 'x%')",
            "NOT (foobar(relname) IN ('x'))",
            "NOT (foobar(relname) IS NULL)",
            "NOT (foobar(relname) IS NOT NULL)",
        ] {
            let expr = parse_where(where_sql);
            assert_eq!(
                WhereEvaluator::evaluate_opt(&expr, &row_data, &column_mapping),
                None,
                "{where_sql} should stay unknown"
            );
            assert!(
                WhereEvaluator::evaluate(&expr, &row_data, &column_mapping),
                "{where_sql} should include the row at top level"
            );
        }
    }

    #[test]
    fn test_supported_function_operand_is_still_evaluated() {
        let mut row_data = HashMap::new();
        row_data.insert("oid".to_string(), "100".to_string());
        let column_mapping = HashMap::new();

        let expr = parse_where("pg_table_is_visible(oid) = false");
        assert_eq!(WhereEvaluator::evaluate_opt(&expr, &row_data, &column_mapping), Some(false));
        assert!(!WhereEvaluator::evaluate(&expr, &row_data, &column_mapping));

        let expr = parse_where("pg_table_is_visible(oid) = true");
        assert_eq!(WhereEvaluator::evaluate_opt(&expr, &row_data, &column_mapping), Some(true));
        assert!(WhereEvaluator::evaluate(&expr, &row_data, &column_mapping));
    }

    #[test]
    fn test_unknown_combines_with_known_boolean_values() {
        let mut row_data = HashMap::new();
        row_data.insert("relkind".to_string(), "r".to_string());
        let column_mapping = HashMap::new();

        assert_eq!(
            WhereEvaluator::evaluate_opt(
                &parse_where("foobar(relname) AND relkind = 'r'"),
                &row_data,
                &column_mapping,
            ),
            None
        );
        assert_eq!(
            WhereEvaluator::evaluate_opt(
                &parse_where("foobar(relname) AND relkind = 'x'"),
                &row_data,
                &column_mapping,
            ),
            Some(false)
        );
        assert_eq!(
            WhereEvaluator::evaluate_opt(
                &parse_where("foobar(relname) OR relkind = 'r'"),
                &row_data,
                &column_mapping,
            ),
            Some(true)
        );
        assert_eq!(
            WhereEvaluator::evaluate_opt(
                &parse_where("foobar(relname) OR relkind = 'x'"),
                &row_data,
                &column_mapping,
            ),
            None
        );
        assert!(WhereEvaluator::evaluate(
            &parse_where("NOT (foobar(relname) AND relkind = 'r')"),
            &row_data,
            &column_mapping,
        ));
        assert!(!WhereEvaluator::evaluate(
            &parse_where("NOT (foobar(relname) OR relkind = 'r')"),
            &row_data,
            &column_mapping,
        ));
    }

    #[test]
    fn test_simple_equality() {
        let mut row_data = HashMap::new();
        row_data.insert("relkind".to_string(), "r".to_string());
        row_data.insert("relname".to_string(), "users".to_string());

        let expr = Expr::BinaryOp {
            left: Box::new(Expr::Identifier(sqlparser::ast::Ident::new("relkind"))),
            op: BinaryOperator::Eq,
            right: Box::new(Expr::Value(sqlparser::ast::ValueWithSpan {
                value: SqlValue::SingleQuotedString("r".to_string()),
                span: sqlparser::tokenizer::Span {
                    start: sqlparser::tokenizer::Location { line: 1, column: 1 },
                    end: sqlparser::tokenizer::Location { line: 1, column: 1 },
                },
            })),
        };

        let column_mapping = HashMap::new();
        assert!(WhereEvaluator::evaluate(&expr, &row_data, &column_mapping));
    }

    #[test]
    fn test_in_list() {
        let mut row_data = HashMap::new();
        row_data.insert("relkind".to_string(), "r".to_string());

        let expr = Expr::InList {
            expr: Box::new(Expr::Identifier(sqlparser::ast::Ident::new("relkind"))),
            list: vec![
                Expr::Value(sqlparser::ast::ValueWithSpan {
                    value: SqlValue::SingleQuotedString("r".to_string()),
                    span: sqlparser::tokenizer::Span {
                    start: sqlparser::tokenizer::Location { line: 1, column: 1 },
                    end: sqlparser::tokenizer::Location { line: 1, column: 1 },
                },
                }),
                Expr::Value(sqlparser::ast::ValueWithSpan {
                    value: SqlValue::SingleQuotedString("p".to_string()),
                    span: sqlparser::tokenizer::Span {
                    start: sqlparser::tokenizer::Location { line: 1, column: 1 },
                    end: sqlparser::tokenizer::Location { line: 1, column: 1 },
                },
                }),
            ],
            negated: false,
        };

        let column_mapping = HashMap::new();
        assert!(WhereEvaluator::evaluate(&expr, &row_data, &column_mapping));
    }

    #[test]
    fn test_like_match_function() {
        // Test basic like patterns
        assert!(WhereEvaluator::like_match("pgclass_test_table1", "pgclass_test_%"));
        assert!(WhereEvaluator::like_match("pgclass_test_table2", "pgclass_test_%"));
        assert!(!WhereEvaluator::like_match("other_table", "pgclass_test_%"));
        assert!(WhereEvaluator::like_match("test", "test"));
        assert!(WhereEvaluator::like_match("test", "te%"));
        assert!(WhereEvaluator::like_match("test", "%st"));
        assert!(WhereEvaluator::like_match("test", "t_st"));
    }
    
    #[test]
    fn test_like_pattern() {
        let mut row_data = HashMap::new();
        row_data.insert("nspname".to_string(), "pg_toast".to_string());

        let expr = Expr::Like {
            expr: Box::new(Expr::Identifier(sqlparser::ast::Ident::new("nspname"))),
            pattern: Box::new(Expr::Value(sqlparser::ast::ValueWithSpan {
                value: SqlValue::SingleQuotedString("pg_%".to_string()),
                span: sqlparser::tokenizer::Span {
                    start: sqlparser::tokenizer::Location { line: 1, column: 1 },
                    end: sqlparser::tokenizer::Location { line: 1, column: 1 },
                },
            })),
            negated: false,
            escape_char: None,
            any: false,
        };

        let column_mapping = HashMap::new();
        assert!(WhereEvaluator::evaluate(&expr, &row_data, &column_mapping));
        
        // Test our specific case
        let mut row_data2 = HashMap::new();
        row_data2.insert("relname".to_string(), "pgclass_test_table1".to_string());
        
        let expr2 = Expr::Like {
            expr: Box::new(Expr::Identifier(sqlparser::ast::Ident::new("relname"))),
            pattern: Box::new(Expr::Value(sqlparser::ast::ValueWithSpan {
                value: SqlValue::SingleQuotedString("pgclass_test_%".to_string()),
                span: sqlparser::tokenizer::Span {
                    start: sqlparser::tokenizer::Location { line: 1, column: 1 },
                    end: sqlparser::tokenizer::Location { line: 1, column: 1 },
                },
            })),
            negated: false,
            escape_char: None,
            any: false,
        };
        
        assert!(WhereEvaluator::evaluate(&expr2, &row_data2, &column_mapping),
            "pgclass_test_table1 should match pgclass_test_%");
    }
}