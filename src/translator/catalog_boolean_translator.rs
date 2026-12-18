use std::borrow::Cow;
use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, Expr, JoinConstraint, JoinOperator, ObjectName, ObjectNamePart, Query,
    SelectItem, SetExpr, Statement, TableFactor, TableWithJoins, UnaryOperator, Value,
    ValueWithSpan, Visit, VisitMut, Visitor, VisitorMut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Span;

const TARGET_RELATIONS: &[&str] = &[
    "pg_attribute",
    "pg_proc",
    "pg_description",
    "pg_roles",
    "pg_user",
    "pg_stats",
];

pub struct CatalogBooleanTranslator;

impl CatalogBooleanTranslator {
    pub fn translate(query: &str) -> Option<String> {
        let lower = query.to_ascii_lowercase();
        if !TARGET_RELATIONS.iter().any(|name| lower.contains(name)) {
            return None;
        }
        let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, query).ok()?;
        if statements.len() != 1 {
            return None;
        }
        let Statement::Query(query_ast) = &mut statements[0] else {
            return None;
        };
        let mut relations = TargetRelationCollector { found: false };
        let _ = Visit::visit(&*query_ast, &mut relations);
        if !relations.found {
            return None;
        }

        let before = query_ast.to_string();
        rewrite_query(query_ast);
        let mut expressions = BoolExpressionRewriter;
        let _ = query_ast.visit(&mut expressions);
        let after = query_ast.to_string();
        (after != before).then_some(after)
    }
}

struct TargetRelationCollector {
    found: bool,
}

impl Visitor for TargetRelationCollector {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
        let base = relation
            .0
            .last()
            .and_then(ObjectNamePart::as_ident)
            .map(|ident| ident.value.to_ascii_lowercase());
        if base.as_deref().is_some_and(|name| TARGET_RELATIONS.contains(&name)) {
            self.found = true;
        }
        ControlFlow::Continue(())
    }
}

fn is_target_boolean_column(name: &str) -> bool {
    matches!(
        name,
        "attnotnull"
            | "atthasdef"
            | "atthasmissing"
            | "attbyval"
            | "attisdropped"
            | "attislocal"
            | "prosecdef"
            | "proleakproof"
            | "proisstrict"
            | "proretset"
            | "rolsuper"
            | "rolinherit"
            | "rolcreaterole"
            | "rolcreatedb"
            | "rolcanlogin"
            | "rolreplication"
            | "rolbypassrls"
            | "usecreatedb"
            | "usesuper"
            | "userepl"
            | "usebypassrls"
            | "inherited"
    )
}

fn boolean_column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.to_ascii_lowercase()),
        Expr::CompoundIdentifier(idents) => idents.last().map(|ident| ident.value.to_ascii_lowercase()),
        _ => None,
    }
}

fn is_boolean_column(expr: &Expr) -> bool {
    boolean_column_name(expr).is_some_and(|name| is_target_boolean_column(&name))
}

fn text_literal(text: &str) -> Expr {
    Expr::Value(ValueWithSpan {
        value: Value::SingleQuotedString(text.to_string()),
        span: Span::empty(),
    })
}

fn boolean_literal_text(expr: &Expr) -> Option<&'static str> {
    let Expr::Value(ValueWithSpan { value, .. }) = expr else {
        return None;
    };
    match value {
        Value::Boolean(true) => Some("t"),
        Value::Boolean(false) => Some("f"),
        Value::SingleQuotedString(text) if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("t") => Some("t"),
        Value::SingleQuotedString(text) if text.eq_ignore_ascii_case("false") || text.eq_ignore_ascii_case("f") => Some("f"),
        _ => None,
    }
}

fn normalize_boolean_operands(left: &mut Expr, right: &mut Expr) {
    if is_boolean_column(left)
        && let Some(text) = boolean_literal_text(right)
    {
        *right = text_literal(text);
    } else if is_boolean_column(right)
        && let Some(text) = boolean_literal_text(left)
    {
        *left = text_literal(text);
    }
}

fn rewrite_query(query: &mut Query) {
    if let Some(with) = &mut query.with {
        for cte in &mut with.cte_tables {
            rewrite_query(&mut cte.query);
        }
    }
    rewrite_set_expr(&mut query.body);
}

fn rewrite_set_expr(expr: &mut SetExpr) {
    match expr {
        SetExpr::Select(select) => {
            for item in &mut select.projection {
                if let SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } = item {
                    rewrite_projection_expr(expr);
                }
            }
            for table in &mut select.from {
                rewrite_table_with_joins(table);
            }
            if let Some(selection) = &mut select.selection {
                rewrite_predicate(selection);
            }
            if let Some(prewhere) = &mut select.prewhere {
                rewrite_predicate(prewhere);
            }
            if let Some(having) = &mut select.having {
                rewrite_predicate(having);
            }
            if let Some(qualify) = &mut select.qualify {
                rewrite_predicate(qualify);
            }
            if let Some(connect_by) = &mut select.connect_by {
                rewrite_predicate(&mut connect_by.condition);
                for relationship in &mut connect_by.relationships {
                    rewrite_predicate(relationship);
                }
            }
        }
        SetExpr::Query(query) => rewrite_query(query),
        SetExpr::SetOperation { left, right, .. } => {
            rewrite_set_expr(left);
            rewrite_set_expr(right);
        }
        _ => {}
    }
}

fn rewrite_projection_expr(expr: &mut Expr) {
    if let Expr::Subquery(query) = expr {
        rewrite_query(query);
    }
}

fn rewrite_table_with_joins(table: &mut TableWithJoins) {
    rewrite_table_factor(&mut table.relation);
    for join in &mut table.joins {
        rewrite_table_factor(&mut join.relation);
        if let Some(constraint) = join_constraint_mut(&mut join.join_operator)
            && let JoinConstraint::On(expr) = constraint
        {
            rewrite_predicate(expr);
        }
    }
}

fn rewrite_table_factor(table: &mut TableFactor) {
    match table {
        TableFactor::Derived { subquery, .. } => rewrite_query(subquery),
        TableFactor::NestedJoin { table_with_joins, .. } => rewrite_table_with_joins(table_with_joins),
        _ => {}
    }
}

fn join_constraint_mut(operator: &mut JoinOperator) -> Option<&mut JoinConstraint> {
    match operator {
        JoinOperator::Join(constraint)
        | JoinOperator::Inner(constraint)
        | JoinOperator::Left(constraint)
        | JoinOperator::LeftOuter(constraint)
        | JoinOperator::Right(constraint)
        | JoinOperator::RightOuter(constraint)
        | JoinOperator::FullOuter(constraint)
        | JoinOperator::Semi(constraint)
        | JoinOperator::LeftSemi(constraint)
        | JoinOperator::RightSemi(constraint)
        | JoinOperator::Anti(constraint)
        | JoinOperator::LeftAnti(constraint)
        | JoinOperator::RightAnti(constraint) => Some(constraint),
        _ => None,
    }
}

fn rewrite_predicate(expr: &mut Expr) {
    match expr {
        Expr::Nested(inner) => rewrite_predicate(inner),
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: inner,
        } => rewrite_predicate(inner),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And | BinaryOperator::Or,
            right,
        } => {
            rewrite_predicate(left);
            rewrite_predicate(right);
        }
        _ if is_boolean_column(expr) => {
            let column = expr.clone();
            *expr = Expr::BinaryOp {
                left: Box::new(column),
                op: BinaryOperator::Eq,
                right: Box::new(text_literal("t")),
            };
        }
        _ => {}
    }
}

struct BoolExpressionRewriter;

impl VisitorMut for BoolExpressionRewriter {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::BinaryOp {
                left,
                op:
                    BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq,
                right,
            } => {
                normalize_boolean_operands(left, right);
            }
            Expr::InList { expr: target, list, .. } if is_boolean_column(target) => {
                for item in list {
                    if let Some(text) = boolean_literal_text(item) {
                        *item = text_literal(text);
                    }
                }
            }
            Expr::IsTrue(inner) if is_boolean_column(inner) => {
                let column = inner.as_ref().clone();
                *expr = Expr::BinaryOp {
                    left: Box::new(column),
                    op: BinaryOperator::Eq,
                    right: Box::new(text_literal("t")),
                };
            }
            Expr::IsNotTrue(inner) if is_boolean_column(inner) => {
                let column = inner.as_ref().clone();
                *expr = Expr::BinaryOp {
                    left: Box::new(column),
                    op: BinaryOperator::NotEq,
                    right: Box::new(text_literal("t")),
                };
            }
            Expr::IsFalse(inner) if is_boolean_column(inner) => {
                let column = inner.as_ref().clone();
                *expr = Expr::BinaryOp {
                    left: Box::new(column),
                    op: BinaryOperator::Eq,
                    right: Box::new(text_literal("f")),
                };
            }
            Expr::IsNotFalse(inner) if is_boolean_column(inner) => {
                let column = inner.as_ref().clone();
                *expr = Expr::BinaryOp {
                    left: Box::new(column),
                    op: BinaryOperator::NotEq,
                    right: Box::new(text_literal("f")),
                };
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

pub fn translate_catalog_boolean_predicates(query: &str) -> Option<String> {
    CatalogBooleanTranslator::translate(query)
}

pub fn normalize_catalog_boolean_predicates(query: &str) -> Cow<'_, str> {
    match CatalogBooleanTranslator::translate(query) {
        Some(translated) => Cow::Owned(translated),
        None => Cow::Borrowed(query),
    }
}

#[cfg(test)]
mod tests {
    use super::CatalogBooleanTranslator;

    fn translate(query: &str) -> String {
        CatalogBooleanTranslator::translate(query).unwrap_or_else(|| query.to_string())
    }

    #[test]
    fn rewrites_boolean_literals_and_bare_predicates() {
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull = true"),
            "SELECT attname FROM pg_attribute WHERE attnotnull = 't'"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull = false"),
            "SELECT attname FROM pg_attribute WHERE attnotnull = 'f'"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE NOT attnotnull"),
            "SELECT attname FROM pg_attribute WHERE NOT attnotnull = 't'"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attisdropped = 'f' AND attislocal"),
            "SELECT attname FROM pg_attribute WHERE attisdropped = 'f' AND attislocal = 't'"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull IS TRUE"),
            "SELECT attname FROM pg_attribute WHERE attnotnull = 't'"
        );
    }

    #[test]
    fn leaves_projection_text_and_non_catalog_queries_unchanged() {
        assert_eq!(
            translate("SELECT attnotnull FROM pg_attribute"),
            "SELECT attnotnull FROM pg_attribute"
        );
        let query = "SELECT 'pg_attribute' AS label FROM users WHERE attnotnull = true";
        assert!(CatalogBooleanTranslator::translate(query).is_none());
    }

    #[test]
    fn rewrites_migrated_relation_boolean_columns() {
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = true"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 't'"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_stats WHERE inherited = false"),
            "SELECT attname FROM pg_stats WHERE inherited = 'f'"
        );
    }
}
