use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, Expr, ObjectName, ObjectNamePart, Query, Select, SelectItem, SetExpr,
    Statement, TableAlias, TableFactor, TableWithJoins, Value, ValueWithSpan, Visit, VisitMut,
    Visitor, VisitorMut,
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

fn target_relation_columns(relation: &str) -> Option<&'static [&'static str]> {
    match relation {
        "pg_attribute" => Some(&[
            "attrelid",
            "attname",
            "atttypid",
            "attstattarget",
            "attlen",
            "attnum",
            "attndims",
            "attcacheoff",
            "atttypmod",
            "attbyval",
            "attstorage",
            "attalign",
            "attnotnull",
            "atthasdef",
            "atthasmissing",
            "attidentity",
            "attgenerated",
            "attisdropped",
            "attislocal",
            "attinhcount",
            "attcollation",
            "attacl",
            "attoptions",
            "attfdwoptions",
            "attmissingval",
            "adsrc",
        ]),
        "pg_proc" => Some(&[
            "oid",
            "proname",
            "pronamespace",
            "proowner",
            "prolang",
            "procost",
            "prorows",
            "provariadic",
            "prosupport",
            "prokind",
            "prosecdef",
            "proleakproof",
            "proisstrict",
            "proretset",
            "provolatile",
            "proparallel",
            "pronargs",
            "pronargdefaults",
            "prorettype",
            "proargtypes",
            "proallargtypes",
            "proargmodes",
            "proargnames",
            "proargdefaults",
            "protrftypes",
            "prosrc",
            "probin",
            "prosqlbody",
            "proconfig",
            "proacl",
        ]),
        "pg_description" => Some(&["objoid", "classoid", "objsubid", "description"]),
        "pg_roles" => Some(&[
            "oid",
            "rolname",
            "rolsuper",
            "rolinherit",
            "rolcreaterole",
            "rolcreatedb",
            "rolcanlogin",
            "rolreplication",
            "rolconnlimit",
            "rolpassword",
            "rolvaliduntil",
            "rolbypassrls",
            "rolconfig",
        ]),
        "pg_user" => Some(&[
            "usename",
            "usesysid",
            "usecreatedb",
            "usesuper",
            "userepl",
            "usebypassrls",
            "passwd",
            "valuntil",
            "useconfig",
        ]),
        "pg_stats" => Some(&[
            "schemaname",
            "tablename",
            "attname",
            "inherited",
            "null_frac",
            "n_distinct",
            "most_common_vals",
            "most_common_freqs",
            "histogram_bounds",
            "correlation",
            "most_common_elems",
            "most_common_elem_freqs",
            "elem_count_histogram",
        ]),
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
            cte_lineage_stack: Vec::new(),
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

#[derive(Clone, Default)]
struct ColumnLineage {
    name: String,
    is_boolean: bool,
    is_unknown: bool,
}

#[derive(Default)]
struct Scope {
    has_relations: bool,
    has_non_target: bool,
    target_aliases: HashMap<String, HashSet<String>>,
    layouts: HashMap<String, Vec<ColumnLineage>>,
    non_target_aliases: HashSet<String>,
    unqualified_target_columns: HashSet<String>,
}

type CteLineage = HashMap<String, Vec<ColumnLineage>>;

fn target_relation_layout(relation: &str) -> Option<Vec<ColumnLineage>> {
    let columns = target_relation_columns(relation)?;
    let boolean_columns = target_relation_boolean_columns(relation)?;
    Some(
        columns
            .iter()
            .map(|column| ColumnLineage {
                name: (*column).to_string(),
                is_boolean: boolean_columns.contains(column),
                is_unknown: false,
            })
            .collect(),
    )
}

fn apply_alias_columns(alias: Option<&TableAlias>, mut layout: Vec<ColumnLineage>) -> Vec<ColumnLineage> {
    let Some(alias) = alias else {
        return layout;
    };
    for (column, renamed) in layout.iter_mut().zip(alias.columns.iter()) {
        column.name = renamed.name.value.to_ascii_lowercase();
    }
    layout
}

fn build_cte_lineage(query: &Query, inherited: &CteLineage) -> CteLineage {
    let mut ctes = inherited.clone();
    if let Some(with) = &query.with {
        for cte in &with.cte_tables {
            let name = cte.alias.name.value.to_ascii_lowercase();
            let seed = if let SetExpr::SetOperation { left, .. } = &*cte.query.body {
                project_set_expr_columns(left, &ctes)
                    .map(|layout| apply_alias_columns(Some(&cte.alias), layout))
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            if !seed.is_empty() {
                ctes.insert(name.clone(), seed);
            }
            let layout = project_query_columns(&cte.query, &ctes).unwrap_or_default();
            let layout = apply_alias_columns(Some(&cte.alias), layout);
            ctes.insert(name, layout);
        }
    }
    ctes
}

fn project_query_columns(
    query: &Query,
    inherited_ctes: &CteLineage,
) -> Option<Vec<ColumnLineage>> {
    let ctes = build_cte_lineage(query, inherited_ctes);
    project_set_expr_columns(&query.body, &ctes)
}

fn project_set_expr_columns(
    expr: &SetExpr,
    ctes: &CteLineage,
) -> Option<Vec<ColumnLineage>> {
    match expr {
        SetExpr::Select(select) => project_select_columns(select, ctes),
        SetExpr::Query(query) => project_query_columns(query, ctes),
        SetExpr::SetOperation { left, right, .. } => {
            let left = project_set_expr_columns(left, ctes)?;
            let right = project_set_expr_columns(right, ctes)?;
            Some(merge_column_lineages(left, &right))
        }
        SetExpr::Values(values) => {
            let mut rows = values.rows.iter();
            let first = rows.next()?;
            let mut layout: Vec<ColumnLineage> = first
                .iter()
                .enumerate()
                .map(|(index, expr)| values_column_lineage(index, expr))
                .collect();
            for row in rows {
                let next: Vec<ColumnLineage> = row
                    .iter()
                    .enumerate()
                    .map(|(index, expr)| values_column_lineage(index, expr))
                    .collect();
                layout = merge_column_lineages(layout, &next);
            }
            Some(layout)
        }
        _ => None,
    }
}

fn values_column_lineage(index: usize, expr: &Expr) -> ColumnLineage {
    let is_boolean = is_boolean_literal_expr(expr);
    ColumnLineage {
        name: format!("column{}", index + 1),
        is_boolean,
        is_unknown: !is_boolean && is_untyped_null_expr(expr),
    }
}

fn merge_column_lineages(
    left: Vec<ColumnLineage>,
    right: &[ColumnLineage],
) -> Vec<ColumnLineage> {
    left.into_iter()
        .enumerate()
        .map(|(index, column)| {
            let other = right.get(index);
            let other_boolean = other.is_some_and(|other| other.is_boolean);
            let other_unknown = other.is_some_and(|other| other.is_unknown);
            let is_boolean = (column.is_boolean && (other_boolean || other_unknown))
                || (column.is_unknown && other_boolean);
            ColumnLineage {
                is_boolean,
                is_unknown: !is_boolean && column.is_unknown && other_unknown,
                ..column
            }
        })
        .collect()
}

fn table_factor_layout(
    factor: &TableFactor,
    ctes: &CteLineage,
) -> Option<Vec<ColumnLineage>> {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let base = relation_base_name(name)?;
            let layout = if let Some(layout) = ctes.get(&base) {
                if layout.is_empty() {
                    return None;
                }
                layout.clone()
            } else {
                target_relation_layout(&base)?
            };
            Some(apply_alias_columns(alias.as_ref(), layout))
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let layout = project_query_columns(subquery, ctes)?;
            Some(apply_alias_columns(alias.as_ref(), layout))
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => table_with_joins_layout(table_with_joins, ctes),
        _ => None,
    }
}

fn table_with_joins_layout(
    table: &TableWithJoins,
    ctes: &CteLineage,
) -> Option<Vec<ColumnLineage>> {
    let mut layout = table_factor_layout(&table.relation, ctes)?;
    for join in &table.joins {
        layout.extend(table_factor_layout(&join.relation, ctes)?);
    }
    Some(layout)
}

fn unqualified_wildcard_layout(
    select: &Select,
    ctes: &CteLineage,
) -> Option<Vec<ColumnLineage>> {
    let mut layout = Vec::new();
    for table in &select.from {
        layout.extend(table_with_joins_layout(table, ctes)?);
    }
    Some(layout)
}

fn qualified_wildcard_layout(
    kind: &sqlparser::ast::SelectItemQualifiedWildcardKind,
    scope: &Scope,
) -> Option<Vec<ColumnLineage>> {
    let qualifier = match kind {
        sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(name) => {
            relation_base_name(name)?
        }
        sqlparser::ast::SelectItemQualifiedWildcardKind::Expr(expr) => {
            expression_boolean_column(expr)?.0?
        }
    };
    scope.layouts.get(&qualifier).cloned()
}

fn is_untyped_null_expr(expr: &Expr) -> bool {
    let mut current = expr;
    loop {
        match current {
            Expr::Value(ValueWithSpan {
                value: Value::Null, ..
            }) => return true,
            Expr::Nested(inner) => current = inner,
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } if is_boolean_data_type(data_type) => current = inner,
            _ => return false,
        }
    }
}

fn is_boolean_literal_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Value(ValueWithSpan {
            value: Value::Boolean(_),
            ..
        }) => true,
        Expr::Cast { data_type, .. } if is_boolean_data_type(data_type) => true,
        Expr::Nested(inner) => is_boolean_literal_expr(inner),
        _ => false,
    }
}

fn project_select_columns(
    select: &Select,
    ctes: &CteLineage,
) -> Option<Vec<ColumnLineage>> {
    let mut scope = Scope::default();
    collect_select_scope(select, ctes, &mut scope);
    let scopes = std::slice::from_ref(&scope);
    let mut outputs = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) => {
                let name = expression_boolean_column(expr)
                    .map(|(_, column)| column)
                    .unwrap_or_else(|| expr.to_string().to_ascii_lowercase());
                let is_boolean = resolves_to_target_boolean_column(expr, scopes)
                    || is_boolean_literal_expr(expr);
                outputs.push(ColumnLineage {
                    name,
                    is_boolean,
                    is_unknown: !is_boolean && is_untyped_null_expr(expr),
                });
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let is_boolean = resolves_to_target_boolean_column(expr, scopes)
                    || is_boolean_literal_expr(expr);
                outputs.push(ColumnLineage {
                    name: alias.value.to_ascii_lowercase(),
                    is_boolean,
                    is_unknown: !is_boolean && is_untyped_null_expr(expr),
                });
            }
            SelectItem::Wildcard(_) => {
                outputs.extend(unqualified_wildcard_layout(select, ctes)?);
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                outputs.extend(qualified_wildcard_layout(kind, &scope)?);
            }
        }
    }
    Some(outputs)
}

fn register_layout_in_scope(
    scope: &mut Scope,
    key: String,
    layout: Vec<ColumnLineage>,
) {
    let boolean_columns: HashSet<String> = layout
        .iter()
        .filter(|column| column.is_boolean)
        .map(|column| column.name.clone())
        .collect();
    if !layout.is_empty() {
        scope.layouts.insert(key.clone(), layout);
    }
    scope.target_aliases.insert(key, boolean_columns.clone());
    scope.unqualified_target_columns.extend(boolean_columns);
}

fn collect_table_factor(factor: &TableFactor, ctes: &CteLineage, scope: &mut Scope) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            scope.has_relations = true;
            let base = relation_base_name(name).unwrap_or_default();
            let key = alias
                .as_ref()
                .map(|alias| alias.name.value.to_ascii_lowercase())
                .unwrap_or_else(|| base.clone());
            let layout = if let Some(layout) = ctes.get(&base) {
                if layout.is_empty() {
                    None
                } else {
                    Some(apply_alias_columns(alias.as_ref(), layout.clone()))
                }
            } else {
                target_relation_layout(&base)
                    .map(|layout| apply_alias_columns(alias.as_ref(), layout))
            };
            if let Some(layout) = layout {
                register_layout_in_scope(scope, key, layout);
            } else {
                scope.has_non_target = true;
                scope.non_target_aliases.insert(key);
            }
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            scope.has_relations = true;
            let layout = project_query_columns(subquery, ctes);
            if let Some(alias) = alias {
                let key = alias.name.value.to_ascii_lowercase();
                if let Some(layout) = layout {
                    register_layout_in_scope(
                        scope,
                        key,
                        apply_alias_columns(Some(alias), layout),
                    );
                } else {
                    scope.has_non_target = true;
                    scope.non_target_aliases.insert(key);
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
            if let Some(layout) = project_query_columns(query, ctes) {
                register_layout_in_scope(scope, String::new(), layout);
            } else {
                scope.has_non_target = true;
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
        Expr::Nested(inner) => expression_boolean_column(inner),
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

fn null_safe_truth_expr(
    column: Expr,
    op: BinaryOperator,
    value: &str,
    true_on_null: bool,
) -> Expr {
    let null_check = if true_on_null {
        Expr::IsNull(Box::new(column.clone()))
    } else {
        Expr::IsNotNull(Box::new(column.clone()))
    };
    let comparison = Expr::BinaryOp {
        left: Box::new(column),
        op,
        right: Box::new(integer_expr(value)),
    };
    let (left, op) = if true_on_null {
        (null_check, BinaryOperator::Or)
    } else {
        (null_check, BinaryOperator::And)
    };
    Expr::Nested(Box::new(Expr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(comparison),
    }))
}

struct CatalogBooleanPredicateRewriter {
    scopes: Vec<Scope>,
    cte_lineage_stack: Vec<CteLineage>,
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
        let inherited = self.cte_lineage_stack.last().cloned().unwrap_or_default();
        let ctes = build_cte_lineage(query, &inherited);
        let mut scope = Scope::default();
        collect_set_expr_scope(&query.body, &ctes, &mut scope);
        self.cte_lineage_stack.push(ctes);
        self.scopes.push(scope);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut Query) -> ControlFlow<Self::Break> {
        self.scopes.pop();
        self.cte_lineage_stack.pop();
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
                    *expr = null_safe_truth_expr(column, BinaryOperator::Eq, "1", false);
                    self.changed = true;
                }
            }
            Expr::IsNotTrue(inner) => {
                let column = resolves_to_target_boolean_column(inner, &self.scopes)
                    .then(|| inner.as_ref().clone());
                if let Some(column) = column {
                    *expr = null_safe_truth_expr(column, BinaryOperator::NotEq, "1", true);
                    self.changed = true;
                }
            }
            Expr::IsFalse(inner) => {
                let column = resolves_to_target_boolean_column(inner, &self.scopes)
                    .then(|| inner.as_ref().clone());
                if let Some(column) = column {
                    *expr = null_safe_truth_expr(column, BinaryOperator::Eq, "0", false);
                    self.changed = true;
                }
            }
            Expr::IsNotFalse(inner) => {
                let column = resolves_to_target_boolean_column(inner, &self.scopes)
                    .then(|| inner.as_ref().clone());
                if let Some(column) = column {
                    *expr = null_safe_truth_expr(column, BinaryOperator::NotEq, "0", true);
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

fn projected_boolean_outputs(query: &str) -> Option<HashSet<usize>> {
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, query).ok()?;
    let Statement::Query(query_ast) = statements.first()? else {
        return None;
    };
    if !query_references_target(query_ast) {
        return None;
    }
    let layout = project_query_columns(query_ast, &CteLineage::new())?;
    Some(
        layout
            .iter()
            .enumerate()
            .filter_map(|(index, column)| column.is_boolean.then_some(index))
            .collect(),
    )
}

pub fn projected_catalog_boolean_indices(query: &str) -> Option<HashSet<usize>> {
    projected_boolean_outputs(query)
}

pub fn convert_catalog_boolean_response(
    query: &str,
    response: &mut crate::session::db_handler::DbResponse,
) {
    let Some(indices) = projected_boolean_outputs(query) else {
        return;
    };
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

pub fn is_projected_catalog_boolean(query: &str, column_name: &str) -> bool {
    let target = column_name.to_ascii_lowercase();
    let Ok(statements) = Parser::parse_sql(&PostgreSqlDialect {}, query) else {
        return false;
    };
    let Some(Statement::Query(query_ast)) = statements.first() else {
        return false;
    };
    let Some(layout) = project_query_columns(query_ast, &CteLineage::new()) else {
        return false;
    };
    let mut matching = layout
        .iter()
        .filter(|column| column.name == target)
        .map(|column| column.is_boolean);
    let Some(first) = matching.next() else {
        return false;
    };
    first && matching.all(|is_boolean| is_boolean)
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
            translate("SELECT attname FROM pg_attribute WHERE attnotnull = '1'::boolean"),
            "SELECT attname FROM pg_attribute WHERE attnotnull = 1"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attisdropped = 'f'"),
            "SELECT attname FROM pg_attribute WHERE attisdropped = 0"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull IS TRUE"),
            "SELECT attname FROM pg_attribute WHERE (attnotnull IS NOT NULL AND attnotnull = 1)"
        );
        assert_eq!(
            translate("SELECT attname FROM pg_attribute WHERE attnotnull IS NOT TRUE"),
            "SELECT attname FROM pg_attribute WHERE (attnotnull IS NULL OR attnotnull <> 1)"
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
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = 'yes'"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 1"
        );
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = 'no'"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 0"
        );
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = $1"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = __pgsqlite_parse_bool($1)"
        );
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = $1::boolean"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = __pgsqlite_parse_bool($1)"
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
    fn maps_boolean_response_fields_by_projection_ordinal() {
        use super::projected_boolean_outputs;
        let literal = projected_boolean_outputs("SELECT 1 AS rolcanlogin FROM pg_roles").unwrap();
        assert!(!literal.contains(&0));
        let alias =
            projected_boolean_outputs("SELECT rolcanlogin AS can_login FROM pg_roles").unwrap();
        assert!(alias.contains(&0));
        let duplicate = projected_boolean_outputs(
            "SELECT r.rolcanlogin, 0 AS rolcanlogin FROM pg_roles r",
        )
        .unwrap();
        assert!(duplicate.contains(&0));
        assert!(!duplicate.contains(&1));
        let join = projected_boolean_outputs(
            "SELECT r.*, u.* FROM pg_roles r JOIN pg_user u ON true",
        )
        .unwrap();
        assert!(join.contains(&6));
        assert!(join.contains(&(13 + 2)));
        let nested_projection =
            projected_boolean_outputs("SELECT (rolcanlogin) FROM pg_roles").unwrap();
        assert!(nested_projection.contains(&0));
        let mixed = projected_boolean_outputs(
            "SELECT *, 'pg_stats' FROM user_table",
        );
        assert!(mixed.is_none());
    }

    #[test]
    fn tracks_simple_cte_boolean_column_lineage() {
        let nested = "WITH r AS (SELECT rolname, rolcanlogin FROM pg_roles) \
                      SELECT rolname FROM r WHERE EXISTS (SELECT 1 FROM r r2 WHERE r2.rolcanlogin = 't')";
        assert_eq!(
            translate(nested),
            "WITH r AS (SELECT rolname, rolcanlogin FROM pg_roles) \
             SELECT rolname FROM r WHERE EXISTS (SELECT 1 FROM r AS r2 WHERE r2.rolcanlogin = 1)"
        );
        let simple = "WITH r AS (SELECT rolcanlogin FROM pg_roles) SELECT rolname FROM r WHERE rolcanlogin = 't'";
        assert_eq!(
            translate(simple),
            "WITH r AS (SELECT rolcanlogin FROM pg_roles) SELECT rolname FROM r WHERE rolcanlogin = 1"
        );
        let aliased = "WITH r AS (SELECT rolname, rolcanlogin AS can_login FROM pg_roles) \
                       SELECT rolname FROM r WHERE can_login = 't'";
        assert_eq!(
            translate(aliased),
            "WITH r AS (SELECT rolname, rolcanlogin AS can_login FROM pg_roles) \
             SELECT rolname FROM r WHERE can_login = 1"
        );
        let derived_alias = "SELECT can_login FROM (SELECT rolcanlogin AS can_login FROM pg_roles) s \
                             WHERE can_login = 't'";
        assert_eq!(
            translate(derived_alias),
            "SELECT can_login FROM (SELECT rolcanlogin AS can_login FROM pg_roles) AS s \
             WHERE can_login = 1"
        );
        let ambiguous = "WITH c AS (SELECT e.rolcanlogin FROM events e CROSS JOIN pg_roles r) \
                         SELECT rolcanlogin FROM c WHERE rolcanlogin = 't'";
        assert!(CatalogBooleanTranslator::translate(ambiguous).is_none());
    }

    #[test]
    fn tracks_cte_column_aliases_wildcards_and_set_operations() {
        use super::{is_projected_catalog_boolean, projected_boolean_outputs};
        let explicit_cte = "WITH r(can_login) AS (SELECT rolcanlogin FROM pg_roles) \
                            SELECT * FROM r WHERE can_login = 't'";
        assert_eq!(
            translate(explicit_cte),
            "WITH r (can_login) AS (SELECT rolcanlogin FROM pg_roles) SELECT * FROM r WHERE can_login = 1"
        );
        let explicit_cte_mapping = projected_boolean_outputs(
            "WITH r(can_login) AS (SELECT rolcanlogin FROM pg_roles) SELECT * FROM r",
        )
        .unwrap();
        assert!(explicit_cte_mapping.contains(&0));
        assert!(is_projected_catalog_boolean(
            "WITH r(can_login) AS (SELECT rolcanlogin FROM pg_roles) SELECT * FROM r",
            "can_login"
        ));

        let derived_alias = "SELECT can_login FROM (SELECT rolcanlogin FROM pg_roles) \
                             AS s(can_login) WHERE can_login = 't'";
        assert_eq!(
            translate(derived_alias),
            "SELECT can_login FROM (SELECT rolcanlogin FROM pg_roles) AS s (can_login) WHERE can_login = 1"
        );
        let derived_mapping = projected_boolean_outputs(
            "SELECT * FROM (SELECT rolcanlogin FROM pg_roles) AS s(can_login)",
        )
        .unwrap();
        assert!(derived_mapping.contains(&0));

        let cte_wildcard = projected_boolean_outputs(
            "WITH r AS (SELECT rolcanlogin FROM pg_roles) SELECT * FROM r",
        )
        .unwrap();
        assert!(cte_wildcard.contains(&0));

        let union_query =
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT rolcanlogin FROM pg_roles";
        assert!(projected_boolean_outputs(union_query).unwrap().contains(&0));
        assert!(is_projected_catalog_boolean(union_query, "rolcanlogin"));
        let mixed_union =
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT 0 AS rolcanlogin";
        assert!(!projected_boolean_outputs(mixed_union).unwrap().contains(&0));
        let values_null_union = "SELECT rolcanlogin FROM pg_roles UNION ALL VALUES (NULL)";
        assert!(projected_boolean_outputs(values_null_union).unwrap().contains(&0));
        assert!(is_projected_catalog_boolean(values_null_union, "rolcanlogin"));
        let null_union =
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT NULL";
        assert!(projected_boolean_outputs(null_union).unwrap().contains(&0));
        assert!(is_projected_catalog_boolean(null_union, "rolcanlogin"));
        for literal_union in [
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT TRUE",
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT FALSE",
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT CAST(NULL AS BOOLEAN)",
        ] {
            assert!(
                projected_boolean_outputs(literal_union).unwrap().contains(&0),
                "{literal_union}"
            );
        }
        for null_union in [
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT CAST(NULL AS BOOLEAN)",
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT NULL::boolean",
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT CAST(CAST(NULL AS BOOLEAN) AS BOOL)",
        ] {
            assert!(
                projected_boolean_outputs(null_union).unwrap().contains(&0),
                "{null_union}"
            );
            assert!(is_projected_catalog_boolean(null_union, "rolcanlogin"));
        }
    }

    #[test]
    fn resolves_unqualified_boolean_with_non_boolean_catalog_join() {
        use super::{is_projected_catalog_boolean, projected_boolean_outputs};
        let query = "SELECT rolcanlogin FROM pg_roles CROSS JOIN pg_description \
                     WHERE rolcanlogin = 't'";
        assert_eq!(
            translate(query),
            "SELECT rolcanlogin FROM pg_roles CROSS JOIN pg_description WHERE rolcanlogin = 1"
        );
        assert!(projected_boolean_outputs(query).unwrap().contains(&0));
        assert!(is_projected_catalog_boolean(query, "rolcanlogin"));
    }

    #[test]
    fn tracks_recursive_cte_boolean_lineage() {
        use super::{is_projected_catalog_boolean, projected_boolean_outputs};
        let query = "WITH RECURSIVE r(can_login) AS (\
                     SELECT rolcanlogin FROM pg_roles UNION SELECT can_login FROM r\
                     ) SELECT can_login FROM r WHERE can_login = 't'";
        assert_eq!(
            translate(query),
            "WITH RECURSIVE r (can_login) AS (SELECT rolcanlogin FROM pg_roles UNION SELECT can_login FROM r) SELECT can_login FROM r WHERE can_login = 1"
        );
        let select_query = "WITH RECURSIVE r(can_login) AS (\
                            SELECT rolcanlogin FROM pg_roles UNION SELECT can_login FROM r\
                            ) SELECT can_login FROM r";
        assert!(projected_boolean_outputs(select_query).unwrap().contains(&0));
        assert!(is_projected_catalog_boolean(select_query, "can_login"));
    }

    #[test]
    fn does_not_type_duplicate_output_names_as_boolean() {
        use super::{is_projected_catalog_boolean, projected_boolean_outputs};
        let query = "SELECT rolcanlogin AS x, 0 AS x FROM pg_roles \
                     UNION ALL SELECT rolcanlogin, 0 FROM pg_roles";
        let indices = projected_boolean_outputs(query).unwrap();
        assert!(indices.contains(&0));
        assert!(!indices.contains(&1));
        assert!(!is_projected_catalog_boolean(query, "x"));
    }

    #[test]
    fn rewrites_migrated_relation_boolean_columns() {
        assert_eq!(
            translate("SELECT rolname FROM pg_roles WHERE rolcanlogin = true"),
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 1"
        );
        let literal_query = "SELECT 'pg_attribute' AS label FROM users WHERE attnotnull = true";
        assert!(CatalogBooleanTranslator::translate(literal_query).is_none());
        assert!(super::is_projected_catalog_boolean(
            "SELECT r.rolcanlogin FROM pg_roles r",
            "rolcanlogin"
        ));
        assert!(!super::is_projected_catalog_boolean(
            "SELECT e.rolcanlogin FROM events e JOIN pg_roles r ON true",
            "rolcanlogin"
        ));
    }
}
