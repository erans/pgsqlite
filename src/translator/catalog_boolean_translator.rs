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

fn target_relation_boolean_columns(relation: &str) -> Option<&'static [&'static str]> {
    match relation {
        "pg_attribute" => Some(&[
            "attnotnull",
            "atthasdef",
            "atthasmissing",
            "attbyval",
            "attisdropped",
            "attislocal",
        ]),
        "pg_proc" => Some(&["prosecdef", "proleakproof", "proisstrict", "proretset"]),
        "pg_roles" => Some(&[
            "rolsuper",
            "rolinherit",
            "rolcreaterole",
            "rolcreatedb",
            "rolcanlogin",
            "rolreplication",
            "rolbypassrls",
        ]),
        "pg_user" => Some(&["usecreatedb", "usesuper", "userepl", "usebypassrls"]),
        "pg_stats" => Some(&["inherited"]),
        "pg_description" => Some(&[]),
        _ => None,
    }
}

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
    has_non_target: bool,
    target_aliases: HashMap<String, HashSet<String>>,
    non_target_aliases: HashSet<String>,
    unqualified_target_columns: HashSet<String>,
}

type CteLineage = HashMap<String, HashSet<String>>;

fn build_cte_lineage(query: &Query, inherited: &CteLineage) -> CteLineage {
    let mut ctes = inherited.clone();
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            let columns = project_query_boolean_columns(&cte.query, &ctes);
            ctes.insert(cte.alias.name.value.to_ascii_lowercase(), columns);
        }
    }
    ctes
}

fn project_query_boolean_columns(query: &Query, inherited_ctes: &CteLineage) -> HashSet<String> {
    let ctes = build_cte_lineage(query, inherited_ctes);
    let mut outputs = HashSet::new();
    project_set_expr_boolean_columns(&query.body, &ctes, &mut outputs);
    outputs
}

fn project_set_expr_boolean_columns(
    expr: &SetExpr,
    ctes: &CteLineage,
    outputs: &mut HashSet<String>,
) {
    match expr {
        SetExpr::Select(select) => {
            let mut scope = Scope::default();
            collect_select_scope(select, ctes, &mut scope);
            project_select_boolean_columns(select, &scope, outputs);
        }
        SetExpr::Query(query) => {
            outputs.extend(project_query_boolean_columns(query, ctes));
        }
        SetExpr::SetOperation { left, right, .. } => {
            project_set_expr_boolean_columns(left, ctes, outputs);
            project_set_expr_boolean_columns(right, ctes, outputs);
        }
        _ => {}
    }
}

fn project_select_boolean_columns(
    select: &Select,
    scope: &Scope,
    outputs: &mut HashSet<String>,
) {
    let scopes = std::slice::from_ref(scope);
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) => {
                if resolves_to_target_boolean_column(expr, scopes)
                    && let Some((_, column)) = expression_boolean_column(expr)
                {
                    outputs.insert(column);
                }
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                if resolves_to_target_boolean_column(expr, scopes) {
                    outputs.insert(alias.value.to_ascii_lowercase());
                }
            }
            SelectItem::Wildcard(_) => {
                if scope.has_relations && !scope.has_non_target {
                    outputs.extend(scope.unqualified_target_columns.iter().cloned());
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                let columns = match kind {
                    sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                        relation_base_name(name)
                            .and_then(|qualifier| scope.target_aliases.get(&qualifier))
                    }
                    sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(expr) => {
                        expression_boolean_column(expr)
                            .and_then(|(qualifier, _)| qualifier)
                            .and_then(|qualifier| scope.target_aliases.get(&qualifier))
                    }
                };
                if let Some(columns) = columns {
                    outputs.extend(columns.iter().cloned());
                }
            }
        }
    }
}

fn collect_table_factor(factor: &TableFactor, ctes: &CteLineage, scope: &mut Scope) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            scope.has_relations = true;
            let base = relation_base_name(name).unwrap_or_default();
            let alias_name = alias
                .as_ref()
                .map(|alias| alias.name.value.to_ascii_lowercase());
            if let Some(columns) = ctes.get(&base) {
                if columns.is_empty() {
                    scope.has_non_target = true;
                    scope
                        .non_target_aliases
                        .insert(alias_name.clone().unwrap_or_else(|| base.clone()));
                } else {
                    let columns = columns.clone();
                    scope
                        .target_aliases
                        .insert(alias_name.unwrap_or_else(|| base.clone()), columns.clone());
                    if !base.is_empty() && !scope.target_aliases.contains_key(&base) {
                        scope.target_aliases.insert(base, columns.clone());
                    }
                    scope.unqualified_target_columns.extend(columns);
                }
            } else if let Some(columns) = target_relation_boolean_columns(&base) {
                let columns: HashSet<String> = columns.iter().map(|c| c.to_string()).collect();
                let key = alias_name.unwrap_or_else(|| base.clone());
                scope.target_aliases.insert(key, columns.clone());
                if !base.is_empty() && !scope.target_aliases.contains_key(&base) {
                    scope.target_aliases.insert(base, columns.clone());
                }
                scope.unqualified_target_columns.extend(columns);
            } else {
                scope.has_non_target = true;
                scope.non_target_aliases.insert(alias_name.unwrap_or(base));
            }
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            scope.has_relations = true;
            let columns = project_query_boolean_columns(subquery, ctes);
            if let Some(alias) = alias {
                let alias = alias.name.value.to_ascii_lowercase();
                if columns.is_empty() {
                    scope.has_non_target = true;
                    scope.non_target_aliases.insert(alias);
                } else {
                    scope.target_aliases.insert(alias, columns.clone());
                    scope.unqualified_target_columns.extend(columns);
                }
            } else {
                scope.has_non_target = true;
                scope.unqualified_target_columns.clear();
            }
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_table_with_joins(table_with_joins, ctes, scope),
        _ => {
            scope.has_relations = true;
            scope.has_non_target = true;
        }
    }
}

fn collect_table_with_joins(table: &TableWithJoins, ctes: &CteLineage, scope: &mut Scope) {
    collect_table_factor(&table.relation, ctes, scope);
    for join in &table.joins {
        collect_table_factor(&join.relation, ctes, scope);
    }
}

fn collect_select_scope(select: &Select, ctes: &CteLineage, scope: &mut Scope) {
    for table in &select.from {
        collect_table_with_joins(table, ctes, scope);
    }
}

fn collect_set_expr_scope(expr: &SetExpr, ctes: &CteLineage, scope: &mut Scope) {
    match expr {
        SetExpr::Select(select) => collect_select_scope(select, ctes, scope),
        SetExpr::Query(query) => {
            scope.has_relations = true;
            let columns = project_query_boolean_columns(query, ctes);
            if columns.is_empty() {
                scope.has_non_target = true;
            } else {
                scope.unqualified_target_columns.extend(columns);
            }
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
    if let Some(qualifier) = qualifier {
        for scope in scopes.iter().rev() {
            if let Some(columns) = scope.target_aliases.get(&qualifier) {
                return columns.contains(&column);
            }
            if scope.non_target_aliases.contains(&qualifier) {
                return false;
            }
        }
        return false;
    }
    for scope in scopes.iter().rev() {
        if scope.has_relations {
            if scope.has_non_target {
                return false;
            }
            return scope.unqualified_target_columns.contains(&column);
        }
    }
    false
}

fn is_boolean_data_type(data_type: &sqlparser::ast::DataType) -> bool {
    let name = data_type.to_string().to_ascii_lowercase();
    name == "boolean" || name == "bool"
}

fn unwrap_boolean_cast(expr: &Expr) -> &Expr {
    let mut current = expr;
    loop {
        match current {
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } if is_boolean_data_type(data_type) => current = inner,
            _ => return current,
        }
    }
}

fn boolean_text_to_int(text: &str) -> Option<&'static str> {
    match text.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "y" | "yes" | "on" | "1" => Some("1"),
        "f" | "false" | "n" | "no" | "off" | "0" => Some("0"),
        _ => None,
    }
}

fn literal_boolean_int(expr: &Expr) -> Option<&'static str> {
    let Expr::Value(ValueWithSpan { value, .. }) = expr else {
        return None;
    };
    match value {
        Value::Boolean(true) => Some("1"),
        Value::Boolean(false) => Some("0"),
        Value::SingleQuotedString(text) => boolean_text_to_int(text),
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
    let sql = format!("SELECT __pgsqlite_parse_bool({placeholder})");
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

fn boolean_coercion_expr(expr: &Expr) -> Option<Expr> {
    let target = unwrap_boolean_cast(expr);
    if let Some(value) = literal_boolean_int(target) {
        return Some(integer_expr(value));
    }
    boolean_placeholder_expr(target)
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
        let Some(coerced) = boolean_coercion_expr(other) else {
            return;
        };
        if other == &coerced {
            return;
        }
        *other = coerced;
        self.changed = true;
    }
}

impl VisitorMut for CatalogBooleanPredicateRewriter {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        let ctes = build_cte_lineage(query, &CteLineage::new());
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
                        if let Some(coerced) = boolean_coercion_expr(item)
                            && item != &coerced
                        {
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
    wildcard_columns: Option<HashSet<String>>,
    excluded: HashSet<String>,
}

impl BooleanOutputMapping {
    fn matches(&self, column: &str) -> bool {
        self.explicit.contains(column)
            || (self
                .wildcard_columns
                .as_ref()
                .is_some_and(|columns| columns.contains(column))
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
    let ctes = build_cte_lineage(query_ast, &CteLineage::new());
    let mut scope = Scope::default();
    collect_select_scope(select, &ctes, &mut scope);
    let scopes = std::slice::from_ref(&scope);
    let mut explicit = HashSet::new();
    let mut excluded = HashSet::new();
    let mut wildcard_columns = None;
    let unqualified_wildcard_safe =
        scope.has_relations && !scope.has_non_target && !scope.target_aliases.is_empty();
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
                wildcard_columns = if unqualified_wildcard_safe {
                    Some(scope.unqualified_target_columns.clone())
                } else {
                    None
                };
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                wildcard_columns = match kind {
                    sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
                        relation_base_name(name)
                            .and_then(|qualifier| scope.target_aliases.get(&qualifier))
                            .cloned()
                    }
                    sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(expr) => {
                        expression_boolean_column(expr)
                            .and_then(|(qualifier, _)| qualifier)
                            .and_then(|qualifier| scope.target_aliases.get(&qualifier))
                            .cloned()
                    }
                };
            }
        }
    }
    Some(BooleanOutputMapping {
        explicit,
        wildcard_columns,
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
            translate("SELECT attname FROM pg_attribute WHERE attnotnull = 't'::boolean"),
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
        assert_eq!(
            placeholder,
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = __pgsqlite_parse_bool($1)"
        );
        let cast_placeholder =
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = $1::boolean");
        assert_eq!(
            cast_placeholder,
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = __pgsqlite_parse_bool($1)"
        );
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = '1'"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 1"
        );
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = 'yes'"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 1"
        );
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = 'no'"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 0"
        );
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
        let alias =
            projected_boolean_outputs("SELECT rolcanlogin AS can_login FROM pg_roles").unwrap();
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
        .matches("inherited"));
    }

    #[test]
    fn tracks_simple_cte_boolean_column_lineage() {
        let aliased = "WITH r AS (SELECT rolname, rolcanlogin AS can_login FROM pg_roles) \
                       SELECT rolname FROM r WHERE can_login = 't'";
        assert_eq!(
            translate(aliased),
            "WITH r AS (SELECT rolname, rolcanlogin AS can_login FROM pg_roles) \
             SELECT rolname FROM r WHERE can_login = 1"
        );
        let aliased_mapping = super::projected_boolean_outputs(
            "WITH r AS (SELECT rolcanlogin AS can_login FROM pg_roles) SELECT can_login FROM r",
        )
        .unwrap();
        assert!(aliased_mapping.matches("can_login"));
        let derived_alias = "SELECT can_login FROM (SELECT rolcanlogin AS can_login FROM pg_roles) s \
                             WHERE can_login = 't'";
        assert_eq!(
            translate(derived_alias),
            "SELECT can_login FROM (SELECT rolcanlogin AS can_login FROM pg_roles) AS s \
             WHERE can_login = 1"
        );
        let simple = "WITH r AS (SELECT rolcanlogin FROM pg_roles) SELECT rolname FROM r WHERE rolcanlogin = 't'";
        assert_eq!(
            translate(simple),
            "WITH r AS (SELECT rolcanlogin FROM pg_roles) SELECT rolname FROM r WHERE rolcanlogin = 1"
        );
        let mapping = super::projected_boolean_outputs(
            "WITH r AS (SELECT rolcanlogin FROM pg_roles) SELECT rolcanlogin FROM r",
        )
        .unwrap();
        assert!(mapping.matches("rolcanlogin"));
        let ambiguous = "WITH c AS (SELECT e.rolcanlogin FROM events e CROSS JOIN pg_roles r) \
                         SELECT rolcanlogin FROM c WHERE rolcanlogin = 't'";
        assert!(CatalogBooleanTranslator::translate(ambiguous).is_none());
        let ambiguous_mapping = super::projected_boolean_outputs(ambiguous).unwrap();
        assert!(!ambiguous_mapping.matches("rolcanlogin"));
        let derived = "SELECT inherited FROM (SELECT inherited FROM user_events CROSS JOIN pg_stats) s WHERE inherited = true";
        assert!(CatalogBooleanTranslator::translate(derived).is_none());
        let derived_simple = "SELECT inherited FROM (SELECT inherited FROM pg_stats) s WHERE inherited = 't'";
        assert_eq!(
            translate(derived_simple),
            "SELECT inherited FROM (SELECT inherited FROM pg_stats) AS s WHERE inherited = 1"
        );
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
