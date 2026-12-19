use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, Expr, ObjectName, ObjectNamePart, Query, Select, SelectItem, SetExpr,
    Statement, TableFactor, TableWithJoins, Value, ValueWithSpan, Visit, VisitMut, Visitor,
    VisitorMut,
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
        let mut rewriter = CatalogBooleanPredicateRewriter {
            scopes: Vec::new(),
            changed: false,
        };
        let _ = VisitMut::visit(&mut statements[0], &mut rewriter);
        if !rewriter.changed {
            return None;
        }
        Some(statements[0].to_string())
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

fn relation_base_name(name: &ObjectName) -> Option<String> {
    name.0
        .last()
        .and_then(ObjectNamePart::as_ident)
        .map(|ident| ident.value.to_ascii_lowercase())
}

struct TargetRelationCollector {
    found: bool,
}

impl Visitor for TargetRelationCollector {
    type Break = ();

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
        if relation_base_name(relation)
            .as_deref()
            .is_some_and(|name| TARGET_RELATIONS.contains(&name))
        {
            self.found = true;
        }
        ControlFlow::Continue(())
    }
}

fn query_references_target(query: &Query) -> bool {
    let mut collector = TargetRelationCollector { found: false };
    let _ = Visit::visit(query, &mut collector);
    collector.found
}

#[derive(Default)]
struct Scope {
    has_relations: bool,
    has_target: bool,
    target_aliases: HashSet<String>,
    non_target_aliases: HashSet<String>,
}

fn collect_table_factor(
    factor: &TableFactor,
    ctes: &HashMap<String, bool>,
    scope: &mut Scope,
) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            scope.has_relations = true;
            let base = relation_base_name(name).unwrap_or_default();
            let is_target = ctes
                .get(&base)
                .copied()
                .unwrap_or_else(|| TARGET_RELATIONS.contains(&base.as_str()));
            if is_target {
                scope.has_target = true;
                if !base.is_empty() {
                    scope.target_aliases.insert(base);
                }
                if let Some(alias) = alias {
                    scope
                        .target_aliases
                        .insert(alias.name.value.to_ascii_lowercase());
                }
            } else if let Some(alias) = alias {
                scope
                    .non_target_aliases
                    .insert(alias.name.value.to_ascii_lowercase());
            } else if !base.is_empty() {
                scope.non_target_aliases.insert(base);
            }
        }
        TableFactor::Derived { alias, .. } => {
            // Conservative: derived-table columns are not traced back to catalog
            // relations, so never treat the derived alias as a catalog relation.
            scope.has_relations = true;
            if let Some(alias) = alias {
                scope
                    .non_target_aliases
                    .insert(alias.name.value.to_ascii_lowercase());
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_table_with_joins(table_with_joins, ctes, scope),
        _ => {
            scope.has_relations = true;
        }
    }
}

fn collect_table_with_joins(
    table: &TableWithJoins,
    ctes: &HashMap<String, bool>,
    scope: &mut Scope,
) {
    collect_table_factor(&table.relation, ctes, scope);
    for join in &table.joins {
        collect_table_factor(&join.relation, ctes, scope);
    }
}

fn collect_select_scope(select: &Select, ctes: &HashMap<String, bool>, scope: &mut Scope) {
    for table in &select.from {
        collect_table_with_joins(table, ctes, scope);
    }
}

fn collect_set_expr_scope(expr: &SetExpr, ctes: &HashMap<String, bool>, scope: &mut Scope) {
    match expr {
        SetExpr::Select(select) => collect_select_scope(select, ctes, scope),
        SetExpr::Query(_) => {
            scope.has_relations = true;
        }
        SetExpr::SetOperation { left, right, .. } => {
            collect_set_expr_scope(left, ctes, scope);
            collect_set_expr_scope(right, ctes, scope);
        }
        _ => {}
    }
}

fn expression_boolean_column(expr: &Expr) -> Option<(Option<String>, String)> {
    match expr {
        Expr::Identifier(ident) => Some((None, ident.value.to_ascii_lowercase())),
        Expr::CompoundIdentifier(idents) => {
            let column = idents.last()?.value.to_ascii_lowercase();
            let qualifier = if idents.len() >= 2 {
                Some(idents[idents.len() - 2].value.to_ascii_lowercase())
            } else {
                None
            };
            Some((qualifier, column))
        }
        _ => None,
    }
}

fn resolves_to_target_boolean_column(expr: &Expr, scopes: &[Scope]) -> bool {
    let Some((qualifier, column)) = expression_boolean_column(expr) else {
        return false;
    };
    if !is_target_boolean_column(&column) {
        return false;
    }
    if let Some(qualifier) = qualifier {
        for scope in scopes.iter().rev() {
            if scope.target_aliases.contains(&qualifier) {
                return true;
            }
            if scope.non_target_aliases.contains(&qualifier) {
                return false;
            }
        }
        return false;
    }
    for scope in scopes.iter().rev() {
        if scope.has_relations {
            return scope.has_target;
        }
    }
    false
}

fn literal_boolean_int(expr: &Expr) -> Option<&'static str> {
    let Expr::Value(ValueWithSpan { value, .. }) = expr else {
        return None;
    };
    match value {
        Value::Boolean(true) => Some("1"),
        Value::Boolean(false) => Some("0"),
        Value::SingleQuotedString(text)
            if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("t") =>
        {
            Some("1")
        }
        Value::SingleQuotedString(text)
            if text.eq_ignore_ascii_case("false") || text.eq_ignore_ascii_case("f") =>
        {
            Some("0")
        }
        _ => None,
    }
}

fn integer_expr(value: &str) -> Expr {
    Expr::Value(ValueWithSpan {
        value: Value::Number(value.to_string(), false),
        span: Span::empty(),
    })
}

fn boolean_placeholder_expr(expr: &Expr) -> Option<Expr> {
    let Expr::Value(ValueWithSpan {
        value: Value::Placeholder(placeholder),
        ..
    }) = expr
    else {
        return None;
    };
    let sql = format!(
        "SELECT CASE WHEN {placeholder} IS NULL THEN NULL \
         WHEN lower({placeholder}) IN ('t', 'true', '1') THEN 1 ELSE 0 END"
    );
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, &sql).ok()?;
    let Statement::Query(query) = statements.pop()? else {
        return None;
    };
    let SetExpr::Select(select) = *query.body else {
        return None;
    };
    match select.projection.into_iter().next() {
        Some(SelectItem::UnnamedExpr(expr)) => Some(expr),
        _ => None,
    }
}

struct CatalogBooleanPredicateRewriter {
    scopes: Vec<Scope>,
    changed: bool,
}

impl CatalogBooleanPredicateRewriter {
    fn rewrite_other_operand(&mut self, column: &Expr, other: &mut Expr) {
        if !resolves_to_target_boolean_column(column, &self.scopes) {
            return;
        }
        if let Some(value) = literal_boolean_int(other) {
            if let Expr::Value(ValueWithSpan {
                value: Value::Number(existing, _),
                ..
            }) = other
                && existing == value
            {
                return;
            }
            *other = integer_expr(value);
            self.changed = true;
            return;
        }
        if let Some(coerced) = boolean_placeholder_expr(other) {
            *other = coerced;
            self.changed = true;
        }
    }

}

impl VisitorMut for CatalogBooleanPredicateRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let mut ctes = HashMap::new();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                ctes.insert(cte.alias.name.value.to_ascii_lowercase(), false);
            }
        }
        let mut scope = Scope::default();
        collect_set_expr_scope(&query.body, &ctes, &mut scope);
        self.scopes.push(scope);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }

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
                self.rewrite_other_operand(left, right);
                self.rewrite_other_operand(right, left);
            }
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                self.rewrite_other_operand(left, right);
                self.rewrite_other_operand(right, left);
            }
            Expr::InList {
                expr: target, list, ..
            } => {
                if resolves_to_target_boolean_column(target, &self.scopes) {
                    for item in list {
                        if let Some(value) = literal_boolean_int(item) {
                            if !matches!(
                                item,
                                Expr::Value(ValueWithSpan {
                                    value: Value::Number(existing, _),
                                    ..
                                }) if existing == value
                            ) {
                                *item = integer_expr(value);
                                self.changed = true;
                            }
                        } else if let Some(coerced) = boolean_placeholder_expr(item) {
                            *item = coerced;
                            self.changed = true;
                        }
                    }
                }
            }
            Expr::IsTrue(inner) => {
                let column = resolves_to_target_boolean_column(inner, &self.scopes)
                    .then(|| inner.as_ref().clone());
                if let Some(column) = column {
                    *expr = Expr::BinaryOp {
                        left: Box::new(column),
                        op: BinaryOperator::Eq,
                        right: Box::new(integer_expr("1")),
                    };
                    self.changed = true;
                }
            }
            Expr::IsNotTrue(inner) => {
                let column = resolves_to_target_boolean_column(inner, &self.scopes)
                    .then(|| inner.as_ref().clone());
                if let Some(column) = column {
                    *expr = Expr::BinaryOp {
                        left: Box::new(column),
                        op: BinaryOperator::NotEq,
                        right: Box::new(integer_expr("1")),
                    };
                    self.changed = true;
                }
            }
            Expr::IsFalse(inner) => {
                let column = resolves_to_target_boolean_column(inner, &self.scopes)
                    .then(|| inner.as_ref().clone());
                if let Some(column) = column {
                    *expr = Expr::BinaryOp {
                        left: Box::new(column),
                        op: BinaryOperator::Eq,
                        right: Box::new(integer_expr("0")),
                    };
                    self.changed = true;
                }
            }
            Expr::IsNotFalse(inner) => {
                let column = resolves_to_target_boolean_column(inner, &self.scopes)
                    .then(|| inner.as_ref().clone());
                if let Some(column) = column {
                    *expr = Expr::BinaryOp {
                        left: Box::new(column),
                        op: BinaryOperator::NotEq,
                        right: Box::new(integer_expr("0")),
                    };
                    self.changed = true;
                }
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

struct BooleanOutputMapping {
    explicit: HashSet<String>,
    wildcard_target: bool,
    excluded: HashSet<String>,
}

impl BooleanOutputMapping {
    fn matches(&self, column: &str) -> bool {
        self.explicit.contains(column)
            || (self.wildcard_target
                && is_target_boolean_column(column)
                && !self.excluded.contains(column))
    }
}

fn projected_boolean_outputs(query: &str) -> Option<BooleanOutputMapping> {
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, query).ok()?;
    let Statement::Query(query_ast) = statements.first()? else {
        return None;
    };
    if !query_references_target(query_ast) {
        return None;
    }
    let SetExpr::Select(select) = &*query_ast.body else {
        return None;
    };
    let mut ctes = HashMap::new();
    if let Some(with) = &query_ast.with {
        for cte in &with.cte_tables {
            ctes.insert(cte.alias.name.value.to_ascii_lowercase(), false);
        }
    }
    let mut scope = Scope::default();
    collect_select_scope(select, &ctes, &mut scope);
    let scopes = std::slice::from_ref(&scope);
    let mut explicit = HashSet::new();
    let mut excluded = HashSet::new();
    let mut wildcard_target = false;
    let unqualified_wildcard_safe = scope.has_relations && scope.non_target_aliases.is_empty();
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) => {
                if resolves_to_target_boolean_column(expr, scopes)
                    && let Some((_, column)) = expression_boolean_column(expr)
                {
                    explicit.insert(column);
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let output = alias.value.to_ascii_lowercase();
                if resolves_to_target_boolean_column(expr, scopes) {
                    explicit.insert(output);
                } else {
                    excluded.insert(output);
                }
            }
            SelectItem::Wildcard(_) => {
                wildcard_target = unqualified_wildcard_safe;
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                let target = match kind {
                    sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                        relation_base_name(name).is_some_and(|qualifier| {
                            scope.target_aliases.contains(&qualifier)
                        })
                    }
                    sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(expr) => {
                        expression_boolean_column(expr)
                            .and_then(|(qualifier, _)| qualifier)
                            .is_some_and(|qualifier| scope.target_aliases.contains(&qualifier))
                    }
                };
                wildcard_target = target;
            }
        }
    }
    Some(BooleanOutputMapping {
        explicit,
        wildcard_target,
        excluded,
    })
}

pub fn convert_catalog_boolean_response(
    query: &str,
    response: &mut crate::session::db_handler::DbResponse,
) {
    let Some(projected) = projected_boolean_outputs(query) else {
        return;
    };
    let indices: Vec<usize> = response
        .columns
        .iter()
        .enumerate()
        .filter_map(|(index, column)| {
            projected.matches(&column.to_ascii_lowercase()).then_some(index)
        })
        .collect();
    if indices.is_empty() {
        return;
    }
    for row in &mut response.rows {
        for &index in &indices {
            if let Some(Some(value)) = row.get_mut(index) {
                if value.as_slice() == b"0" {
                    *value = b"f".to_vec();
                } else if value.as_slice() == b"1" {
                    *value = b"t".to_vec();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CatalogBooleanTranslator;

    fn translate(query: &str) -> String {
        CatalogBooleanTranslator::translate(query).unwrap_or_else(|| query.to_string())
    }

    #[test]
    fn normalizes_boolean_literals_for_target_columns() {
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull = true"),
            "SELECT attname FROM pg_attribute WHERE attnotnull = 1"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull = 't'"),
            "SELECT attname FROM pg_attribute WHERE attnotnull = 1"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attisdropped = 'f'"),
            "SELECT attname FROM pg_attribute WHERE attisdropped = 0"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull IS TRUE"),
            "SELECT attname FROM pg_attribute WHERE attnotnull = 1"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull IN ('t', false)"),
            "SELECT attname FROM pg_attribute WHERE attnotnull IN (1, 0)"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull IS DISTINCT FROM 't'"),
            "SELECT attname FROM pg_attribute WHERE attnotnull IS DISTINCT FROM 1"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE 'f' IS NOT DISTINCT FROM attnotnull"),
            "SELECT attname FROM pg_attribute WHERE 0 IS NOT DISTINCT FROM attnotnull"
        );
        let placeholder = translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = $1");
        assert!(placeholder.contains("CASE WHEN $1 IS NULL"), "{placeholder}");
        assert!(placeholder.contains("lower($1) IN ('t', 'true', '1')"), "{placeholder}");
    }

    #[test]
    fn leaves_numeric_boolean_contexts_untouched() {
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull"),
            "SELECT attname FROM pg_attribute WHERE attnotnull"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE NOT attnotnull"),
            "SELECT attname FROM pg_attribute WHERE NOT attnotnull"
        );
        assert_eq!(
            translate("SELECT CASE WHEN attnotnull THEN 1 ELSE 0 END FROM pg_attribute"),
            "SELECT CASE WHEN attnotnull THEN 1 ELSE 0 END FROM pg_attribute"
        );
    }

    #[test]
    fn scopes_qualified_columns_to_target_aliases() {
        let query = "SELECT s.inherited FROM pg_stats s JOIN events e ON e.inherited = true WHERE e.inherited = 't'";
        assert!(CatalogBooleanTranslator::translate(query).is_none());
        assert_eq!(
            translate(
                "SELECT s.inherited FROM pg_stats s JOIN events e ON e.inherited = true WHERE s.inherited = 't'"
            ),
            "SELECT s.inherited FROM pg_stats AS s JOIN events AS e ON e.inherited = true WHERE s.inherited = 1"
        );
    }

    #[test]
    fn derives_boolean_response_columns_from_projection() {
        use super::projected_boolean_outputs;
        let literal = projected_boolean_outputs("SELECT 1 AS rolcanlogin FROM pg_roles").unwrap();
        assert!(!literal.matches("rolcanlogin"));
        let alias = projected_boolean_outputs("SELECT rolcanlogin AS can_login FROM pg_roles").unwrap();
        assert!(alias.matches("can_login"));
        assert!(!alias.matches("rolcanlogin"));
        let join = projected_boolean_outputs(
            "SELECT s.inherited AS target, e.inherited AS other FROM pg_stats s JOIN events e ON true",
        )
        .unwrap();
        assert!(join.matches("target"));
        assert!(!join.matches("other"));
        let wildcard = projected_boolean_outputs("SELECT * FROM pg_roles").unwrap();
        assert!(wildcard.matches("rolcanlogin"));
        assert!(projected_boolean_outputs("SELECT *, 'pg_stats' FROM user_table").is_none());
        assert!(!projected_boolean_outputs(
            "SELECT * FROM pg_roles JOIN user_table ON true"
        )
        .unwrap()
        .wildcard_target);
    }

    #[test]
    fn does_not_treat_cte_or_derived_columns_as_catalog_columns() {
        let query = "WITH c AS (SELECT e.rolcanlogin FROM events e CROSS JOIN pg_roles r) \
                     SELECT rolcanlogin FROM c WHERE rolcanlogin = 't'";
        assert!(CatalogBooleanTranslator::translate(query).is_none());
        let mapping = super::projected_boolean_outputs(query).unwrap();
        assert!(!mapping.matches("rolcanlogin"));
        let derived = "SELECT inherited FROM (SELECT inherited FROM user_events CROSS JOIN pg_stats) s WHERE inherited = true";
        assert!(CatalogBooleanTranslator::translate(derived).is_none());
    }

    #[test]
    fn rewrites_migrated_relation_boolean_columns() {
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = true"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 1"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_stats WHERE inherited = false"),
            "SELECT attname FROM pg_stats WHERE inherited = 0"
        );
        let literal_query = "SELECT 'pg_attribute' AS label FROM users WHERE attnotnull = true";
        assert!(CatalogBooleanTranslator::translate(literal_query).is_none());
    }
}
