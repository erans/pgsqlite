use rusqlite::{Connection, OptionalExtension};
use sqlparser::ast::{
    DataType, Expr, JoinConstraint, JoinOperator, ObjectName, ObjectNamePart, Query, Select,
    SelectItem, SelectItemQualifiedWildcardKind, Statement, TableFactor, TableWithJoins, With,
};
use sqlparser::dialect::{PostgreSqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use std::collections::{HashMap, HashSet};

type CteMap = HashMap<String, CteDef>;

const MAX_RESOLUTION_DEPTH: usize = 128;

#[derive(Debug, Clone)]
struct CteDef {
    query: Box<Query>,
    columns: Vec<String>,
}

/// Resolve the PostgreSQL type of a relation column. Tables use their
/// `__pgsqlite_schema` declaration; views trace passthrough columns back
/// through the view query. An unresolved view column falls back to `text`
/// rather than SQLite's physical storage type (which leaks `integer` for
/// datetime columns).
pub fn relation_column_type(connection: &Connection, relation: &str, column: &str) -> Option<String> {
    resolve_relation_column(connection, relation, column, 0)
}

fn resolve_relation_column(
    connection: &Connection,
    relation: &str,
    column: &str,
    depth: usize,
) -> Option<String> {
    if depth > MAX_RESOLUTION_DEPTH {
        return None;
    }

    let (object_type, sql): (String, Option<String>) = connection
        .query_row(
            "SELECT type, sql FROM sqlite_master
             WHERE name = ?1 COLLATE NOCASE AND type IN ('table', 'view')
             LIMIT 1",
            [relation],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .ok()
        .flatten()?;

    if !relation_column_exists(connection, relation, column) {
        return None;
    }

    if object_type == "table" {
        let schema_type = connection
            .query_row(
                "SELECT pg_type FROM __pgsqlite_schema
                 WHERE table_name = ?1 COLLATE NOCASE AND column_name = ?2 COLLATE NOCASE
                 LIMIT 1",
                rusqlite::params![relation, column],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .ok()
            .flatten()
            .flatten()
            .filter(|value| !value.trim().is_empty());
        if schema_type.is_some() {
            return schema_type;
        }
        return connection
            .query_row(
                "SELECT type FROM pragma_table_info(?1)
                 WHERE name = ?2 COLLATE NOCASE LIMIT 1",
                rusqlite::params![relation, column],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .ok()
            .flatten()
            .flatten()
            .filter(|value| !value.trim().is_empty());
    }

    let ordinal = relation_columns(connection, relation)
        .iter()
        .position(|name| name.eq_ignore_ascii_case(column))?;
    Some(
        sql.as_deref()
            .and_then(|sql| resolve_view_column(connection, sql, column, ordinal, depth + 1))
            .unwrap_or_else(|| "text".to_string()),
    )
}

fn relation_column_exists(connection: &Connection, relation: &str, column: &str) -> bool {
    connection
        .prepare("SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2 COLLATE NOCASE LIMIT 1")
        .and_then(|mut statement| statement.exists([relation, column]))
        .unwrap_or(false)
}

fn relation_columns(connection: &Connection, relation: &str) -> Vec<String> {
    let Ok(mut statement) =
        connection.prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")
    else {
        return Vec::new();
    };
    let Ok(rows) = statement.query_map([relation], |row| row.get::<_, String>(0)) else {
        return Vec::new();
    };
    rows.filter_map(Result::ok).collect()
}

fn resolve_view_column(
    connection: &Connection,
    sql: &str,
    target_column: &str,
    view_ordinal: usize,
    depth: usize,
) -> Option<String> {
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .or_else(|_| Parser::parse_sql(&SQLiteDialect {}, sql))
        .ok()?;
    let Statement::CreateView { query, columns, .. } = statements.first()? else {
        return None;
    };
    let explicit_ordinal = columns
        .iter()
        .position(|column| column.name.value.eq_ignore_ascii_case(target_column));
    let target_ordinal = explicit_ordinal.unwrap_or(view_ordinal);

    if let Some(resolved) =
        resolve_query_ordinal(connection, query, target_ordinal, &CteMap::new(), depth)
    {
        return Some(resolved);
    }

    let Some(select) = query.body.as_select() else {
        return Some("text".to_string());
    };
    let ctes = merged_ctes(&CteMap::new(), query.with.as_ref());
    let sources = collect_sources(select, &ctes);
    resolve_select_column(connection, select, &sources, &ctes, target_column, depth)
        .or_else(|| Some("text".to_string()))
}

fn resolve_query_column(
    connection: &Connection,
    query: &Query,
    source: &Source,
    target_column: &str,
    ctes: &CteMap,
    depth: usize,
) -> Option<String> {
    if depth > MAX_RESOLUTION_DEPTH {
        return None;
    }
    if let Some(index) = source
        .column_aliases
        .iter()
        .position(|name| name.eq_ignore_ascii_case(target_column))
    {
        return resolve_query_ordinal(connection, query, index, ctes, depth + 1);
    }
    if let Some(select) = query.body.as_select() {
        let merged = merged_ctes(ctes, query.with.as_ref());
        let sources = collect_sources(select, &merged);
        return resolve_select_column(
            connection,
            select,
            &sources,
            &merged,
            target_column,
            depth + 1,
        );
    }
    let names = query_output_columns(connection, query, ctes, depth + 1);
    let ordinal = names
        .iter()
        .position(|name| name.eq_ignore_ascii_case(target_column))?;
    resolve_query_ordinal(connection, query, ordinal, ctes, depth + 1)
}

fn resolve_query_ordinal(
    connection: &Connection,
    query: &Query,
    ordinal: usize,
    ctes: &CteMap,
    depth: usize,
) -> Option<String> {
    if depth > MAX_RESOLUTION_DEPTH {
        return None;
    }
    let merged = merged_ctes(ctes, query.with.as_ref());
    resolve_set_expr_ordinal(connection, &query.body, ordinal, &merged, depth + 1)
}

fn resolve_set_expr_ordinal(
    connection: &Connection,
    body: &sqlparser::ast::SetExpr,
    ordinal: usize,
    ctes: &CteMap,
    depth: usize,
) -> Option<String> {
    if depth > MAX_RESOLUTION_DEPTH {
        return None;
    }
    match body {
        sqlparser::ast::SetExpr::Select(select) => {
            let sources = collect_sources(select, ctes);
            let projection_column =
                expanded_projection_columns(connection, select, &sources, ctes, depth)
                    .into_iter()
                    .nth(ordinal)?;
            resolve_projection_column(connection, &projection_column, &sources, ctes, depth)
        }
        sqlparser::ast::SetExpr::Query(query) => {
            resolve_query_ordinal(connection, query, ordinal, ctes, depth + 1)
        }
        sqlparser::ast::SetExpr::SetOperation { left, right, .. } => {
            let left_type = resolve_set_expr_ordinal(connection, left, ordinal, ctes, depth + 1);
            let right_type = resolve_set_expr_ordinal(connection, right, ordinal, ctes, depth + 1);
            match (left_type, right_type) {
                (Some(left), Some(right)) => common_type(&left, &right),
                (Some(left), None) => Some(left),
                (None, Some(right)) => Some(right),
                _ => None,
            }
        }
        _ => None,
    }
}

fn resolve_projection_column(
    connection: &Connection,
    projection_column: &ProjectionColumn<'_>,
    sources: &[Source],
    ctes: &CteMap,
    depth: usize,
) -> Option<String> {
    match projection_column {
        ProjectionColumn::Expr(expr) => resolve_expr(connection, expr, sources, ctes, depth),
        ProjectionColumn::SourceColumn {
            source,
            column,
            column_index,
        } => {
            if let (SourceOrigin::Query(query), Some(index)) = (&source.origin, column_index) {
                resolve_query_ordinal(connection, query, *index, ctes, depth)
            } else {
                resolve_source_column(connection, source, column, ctes, depth)
            }
        }
    }
}

enum ProjectionColumn<'a> {
    Expr(&'a Expr),
    SourceColumn {
        source: Source,
        column: String,
        column_index: Option<usize>,
    },
}

fn expanded_projection_columns<'a>(
    connection: &Connection,
    select: &'a Select,
    sources: &[Source],
    ctes: &CteMap,
    depth: usize,
) -> Vec<ProjectionColumn<'a>> {
    let mut columns = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                columns.push(ProjectionColumn::Expr(expr));
            }
            SelectItem::Wildcard(_) => {
                let mut seen = HashSet::new();
                for source in sources {
                    for (index, column) in source_output_columns(connection, source, ctes, depth)
                        .into_iter()
                        .enumerate()
                    {
                        let lower = column.to_ascii_lowercase();
                        let duplicate = matches!(source.suppress, Suppress::Natural)
                            && seen.contains(&lower);
                        let suppressed = match &source.suppress {
                            Suppress::Using(names) => names.contains(&lower),
                            _ => false,
                        };
                        seen.insert(lower);
                        if duplicate || suppressed {
                            continue;
                        }
                        columns.push(ProjectionColumn::SourceColumn {
                            source: source.clone(),
                            column,
                            column_index: Some(index),
                        });
                    }
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                if let SelectItemQualifiedWildcardKind::ObjectName(name) = kind
                    && let Some(qualifier) = object_name_last_part(name)
                {
                    for source in matching_sources(sources, &qualifier) {
                        for (index, column) in source_output_columns(connection, source, ctes, depth)
                            .into_iter()
                            .enumerate()
                        {
                            columns.push(ProjectionColumn::SourceColumn {
                                source: source.clone(),
                                column,
                                column_index: Some(index),
                            });
                        }
                    }
                }
            }
        }
    }
    columns
}

fn query_output_columns(
    connection: &Connection,
    query: &Query,
    ctes: &CteMap,
    depth: usize,
) -> Vec<String> {
    if depth > MAX_RESOLUTION_DEPTH {
        return Vec::new();
    }
    let merged = merged_ctes(ctes, query.with.as_ref());
    set_expr_output_columns(connection, &query.body, &merged, depth)
}

fn set_expr_output_columns(
    connection: &Connection,
    body: &sqlparser::ast::SetExpr,
    ctes: &CteMap,
    depth: usize,
) -> Vec<String> {
    if depth > MAX_RESOLUTION_DEPTH {
        return Vec::new();
    }
    let select = match body {
        sqlparser::ast::SetExpr::Select(select) => select,
        sqlparser::ast::SetExpr::Query(query) => {
            return query_output_columns(connection, query, ctes, depth + 1);
        }
        sqlparser::ast::SetExpr::SetOperation { left, .. } => {
            return set_expr_output_columns(connection, left, ctes, depth + 1);
        }
        _ => return Vec::new(),
    };
    let sources = collect_sources(select, ctes);
    let mut names = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { alias, .. } => names.push(alias.value.clone()),
            SelectItem::UnnamedExpr(expr) => {
                names.push(expr_output_name(expr).unwrap_or_default());
            }
            SelectItem::Wildcard(_) => {
                let mut seen = HashSet::new();
                for source in &sources {
                    for column in source_output_columns(connection, source, ctes, depth) {
                        let lower = column.to_ascii_lowercase();
                        let duplicate = matches!(source.suppress, Suppress::Natural)
                            && seen.contains(&lower);
                        let suppressed = match &source.suppress {
                            Suppress::Using(names) => names.contains(&lower),
                            _ => false,
                        };
                        seen.insert(lower);
                        if duplicate || suppressed {
                            continue;
                        }
                        names.push(column);
                    }
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                if let SelectItemQualifiedWildcardKind::ObjectName(name) = kind
                    && let Some(qualifier) = object_name_last_part(name)
                {
                    for source in matching_sources(&sources, &qualifier) {
                        names.extend(source_output_columns(connection, source, ctes, depth));
                    }
                }
            }
        }
    }
    names
}

fn source_output_columns(
    connection: &Connection,
    source: &Source,
    ctes: &CteMap,
    depth: usize,
) -> Vec<String> {
    if !source.column_aliases.is_empty() {
        return source.column_aliases.clone();
    }
    match &source.origin {
        SourceOrigin::Relation(relation) => relation_columns(connection, relation),
        SourceOrigin::Query(query) => query_output_columns(connection, query, ctes, depth),
    }
}

fn source_has_column(
    connection: &Connection,
    source: &Source,
    column: &str,
    ctes: &CteMap,
    depth: usize,
) -> bool {
    match &source.origin {
        SourceOrigin::Relation(relation) => relation_column_exists(connection, relation, column),
        SourceOrigin::Query(_) => source_output_columns(connection, source, ctes, depth)
            .iter()
            .any(|name| name.eq_ignore_ascii_case(column)),
    }
}

fn resolve_source_column(
    connection: &Connection,
    source: &Source,
    column: &str,
    ctes: &CteMap,
    depth: usize,
) -> Option<String> {
    match &source.origin {
        SourceOrigin::Relation(relation) => {
            resolve_relation_column(connection, relation, column, depth)
        }
        SourceOrigin::Query(query) => {
            resolve_query_column(connection, query, source, column, ctes, depth)
        }
    }
}

fn merged_ctes(base: &CteMap, with: Option<&With>) -> CteMap {
    let mut merged = base.clone();
    if let Some(with) = with {
        for cte in &with.cte_tables {
            let name = cte.alias.name.value.to_ascii_lowercase();
            let columns = cte
                .alias
                .columns
                .iter()
                .map(|column| column.name.value.clone())
                .collect();
            merged.insert(
                name,
                CteDef {
                    query: cte.query.clone(),
                    columns,
                },
            );
        }
    }
    merged
}

#[derive(Debug, Clone)]
enum SourceOrigin {
    Relation(String),
    Query(Box<Query>),
}

#[derive(Debug, Clone)]
struct Source {
    qualifier: String,
    extra_qualifiers: Vec<String>,
    origin: SourceOrigin,
    column_aliases: Vec<String>,
    suppress: Suppress,
}

#[derive(Debug, Clone)]
enum Suppress {
    None,
    Using(Vec<String>),
    Natural,
}

fn collect_sources(select: &Select, ctes: &CteMap) -> Vec<Source> {
    let mut sources = Vec::new();
    for table in &select.from {
        collect_table_factor(&table.relation, Suppress::None, Vec::new(), ctes, &mut sources);
        for join in &table.joins {
            collect_table_factor(
                &join.relation,
                suppress_for_join(&join.join_operator),
                Vec::new(),
                ctes,
                &mut sources,
            );
        }
    }
    sources
}

fn collect_table_factor(
    factor: &TableFactor,
    suppress: Suppress,
    extra_qualifiers: Vec<String>,
    ctes: &CteMap,
    sources: &mut Vec<Source>,
) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            if let Some(relation) = object_name_last_part(name) {
                let qualifier = alias
                    .as_ref()
                    .map(|alias| alias.name.value.clone())
                    .unwrap_or_else(|| relation.clone());
                if let Some(cte) = ctes.get(&relation.to_ascii_lowercase()) {
                    let column_aliases = if let Some(alias) = alias
                        && !alias.columns.is_empty()
                    {
                        alias
                            .columns
                            .iter()
                            .map(|column| column.name.value.clone())
                            .collect()
                    } else {
                        cte.columns.clone()
                    };
                    sources.push(Source {
                        qualifier,
                        extra_qualifiers,
                        origin: SourceOrigin::Query(cte.query.clone()),
                        column_aliases,
                        suppress,
                    });
                } else {
                    sources.push(Source {
                        qualifier,
                        extra_qualifiers,
                        origin: SourceOrigin::Relation(relation),
                        column_aliases: Vec::new(),
                        suppress,
                    });
                }
            }
        }
        TableFactor::Derived {
            subquery, alias, ..
        } => {
            let qualifier = alias
                .as_ref()
                .map(|alias| alias.name.value.clone())
                .unwrap_or_default();
            let column_aliases = alias
                .as_ref()
                .map(|alias| {
                    alias
                        .columns
                        .iter()
                        .map(|column| column.name.value.clone())
                        .collect()
                })
                .unwrap_or_default();
            sources.push(Source {
                qualifier,
                extra_qualifiers,
                origin: SourceOrigin::Query(subquery.clone()),
                column_aliases,
                suppress,
            });
        }
        TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let mut child_extra = extra_qualifiers;
            if let Some(alias) = alias {
                child_extra.push(alias.name.value.clone());
            }
            collect_table_with_joins(table_with_joins, suppress, child_extra, ctes, sources);
        }
        _ => {}
    }
}

fn collect_table_with_joins(
    table: &TableWithJoins,
    suppress: Suppress,
    extra_qualifiers: Vec<String>,
    ctes: &CteMap,
    sources: &mut Vec<Source>,
) {
    collect_table_factor(
        &table.relation,
        suppress,
        extra_qualifiers.clone(),
        ctes,
        sources,
    );
    for join in &table.joins {
        collect_table_factor(
            &join.relation,
            suppress_for_join(&join.join_operator),
            extra_qualifiers.clone(),
            ctes,
            sources,
        );
    }
}

fn matching_sources<'a>(sources: &'a [Source], qualifier: &str) -> Vec<&'a Source> {
    let direct: Vec<&Source> = sources
        .iter()
        .filter(|source| source.qualifier.eq_ignore_ascii_case(qualifier))
        .collect();
    if !direct.is_empty() {
        return direct;
    }
    sources
        .iter()
        .filter(|source| {
            source
                .extra_qualifiers
                .iter()
                .any(|name| name.eq_ignore_ascii_case(qualifier))
        })
        .collect()
}

fn suppress_for_join(operator: &JoinOperator) -> Suppress {
    let constraint = match operator {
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
        | JoinOperator::RightAnti(constraint)
        | JoinOperator::StraightJoin(constraint) => constraint,
        _ => return Suppress::None,
    };
    match constraint {
        JoinConstraint::Natural => Suppress::Natural,
        JoinConstraint::Using(columns) => Suppress::Using(
            columns
                .iter()
                .filter_map(object_name_last_part)
                .map(|name| name.to_ascii_lowercase())
                .collect(),
        ),
        _ => Suppress::None,
    }
}

fn resolve_select_column(
    connection: &Connection,
    select: &Select,
    sources: &[Source],
    ctes: &CteMap,
    target_column: &str,
    depth: usize,
) -> Option<String> {
    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                if alias.value.eq_ignore_ascii_case(target_column) {
                    return Some(
                        resolve_expr(connection, expr, sources, ctes, depth)
                            .unwrap_or_else(|| "text".to_string()),
                    );
                }
            }
            SelectItem::UnnamedExpr(expr) => {
                if expr_output_name(expr)
                    .is_some_and(|name| name.eq_ignore_ascii_case(target_column))
                {
                    return Some(
                        resolve_expr(connection, expr, sources, ctes, depth)
                            .unwrap_or_else(|| "text".to_string()),
                    );
                }
            }
            SelectItem::Wildcard(_) => {
                if let Some(resolved) =
                    resolve_among_sources(connection, sources, ctes, None, target_column, depth)
                {
                    return Some(resolved);
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                if let SelectItemQualifiedWildcardKind::ObjectName(name) = kind
                    && let Some(qualifier) = object_name_last_part(name)
                    && let Some(resolved) = resolve_among_sources(
                        connection,
                        sources,
                        ctes,
                        Some(&qualifier),
                        target_column,
                        depth,
                    )
                {
                    return Some(resolved);
                }
            }
        }
    }
    None
}

fn resolve_expr(
    connection: &Connection,
    expr: &Expr,
    sources: &[Source],
    ctes: &CteMap,
    depth: usize,
) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => {
            resolve_among_sources(connection, sources, ctes, None, &ident.value, depth)
        }
        Expr::CompoundIdentifier(parts) if !parts.is_empty() => {
            let column = &parts[parts.len() - 1].value;
            let qualifier = (parts.len() >= 2).then(|| parts[parts.len() - 2].value.clone());
            resolve_among_sources(
                connection,
                sources,
                ctes,
                qualifier.as_deref(),
                column,
                depth,
            )
        }
        Expr::Cast { data_type, .. } => Some(cast_data_type(data_type)),
        Expr::Nested(inner) => resolve_expr(connection, inner, sources, ctes, depth),
        _ => None,
    }
}

fn resolve_among_sources(
    connection: &Connection,
    sources: &[Source],
    ctes: &CteMap,
    qualifier: Option<&str>,
    column: &str,
    depth: usize,
) -> Option<String> {
    if let Some(qualifier) = qualifier {
        let matching = matching_sources(sources, qualifier);
        if matching.len() == 1 {
            return resolve_source_column(connection, matching[0], column, ctes, depth);
        }
        return resolve_among_source_group(connection, &matching, ctes, column, depth);
    }
    let all: Vec<&Source> = sources.iter().collect();
    resolve_among_source_group(connection, &all, ctes, column, depth)
}

fn resolve_among_source_group(
    connection: &Connection,
    sources: &[&Source],
    ctes: &CteMap,
    column: &str,
    depth: usize,
) -> Option<String> {
    let lower = column.to_ascii_lowercase();
    let mut seen_column = false;
    let mut matches = Vec::new();
    for source in sources {
        if !source_has_column(connection, source, column, ctes, depth) {
            continue;
        }
        let suppressed = match &source.suppress {
            Suppress::Using(names) => names.iter().any(|name| name.eq_ignore_ascii_case(&lower)),
            Suppress::Natural => seen_column,
            Suppress::None => false,
        };
        seen_column = true;
        if suppressed {
            continue;
        }
        if let Some(value) = resolve_source_column(connection, source, column, ctes, depth) {
            matches.push(value);
        }
    }

    let first = matches.first()?.clone();
    if matches
        .iter()
        .any(|value| !value.eq_ignore_ascii_case(&first))
    {
        return None;
    }
    Some(first)
}

fn common_type(left: &str, right: &str) -> Option<String> {
    if left.eq_ignore_ascii_case(right) {
        return Some(left.to_string());
    }
    let left_info = crate::catalog::column_type_info::pg_column_info(left);
    let right_info = crate::catalog::column_type_info::pg_column_info(right);
    let numeric_rank = |data_type: &str| match data_type {
        "smallint" => Some(1),
        "integer" => Some(2),
        "bigint" => Some(3),
        "numeric" => Some(4),
        "real" => Some(5),
        "double precision" => Some(6),
        _ => None,
    };
    if let (Some(left_rank), Some(right_rank)) = (
        numeric_rank(&left_info.data_type),
        numeric_rank(&right_info.data_type),
    ) {
        return Some(match left_rank.max(right_rank) {
            1 => "SMALLINT",
            2 => "INTEGER",
            3 => "BIGINT",
            4 => "NUMERIC",
            5 => "REAL",
            _ => "DOUBLE PRECISION",
        }.to_string());
    }
    let character_types = ["character varying", "character", "text", "name"];
    if character_types.contains(&left_info.data_type.as_str())
        && character_types.contains(&right_info.data_type.as_str())
    {
        return Some(if left_info.data_type == right_info.data_type {
            left_info.data_type
        } else {
            "TEXT".to_string()
        });
    }
    None
}

fn cast_data_type(data_type: &DataType) -> String {
    let rendered = data_type.to_string();
    rendered
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(&rendered)
        .to_string()
}

fn expr_output_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(ident.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|part| part.value.clone()),
        _ => None,
    }
}

fn object_name_last_part(name: &ObjectName) -> Option<String> {
    name.0.last().map(|part| match part {
        ObjectNamePart::Identifier(ident) => ident.value.clone(),
    })
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn view_over_metadata_less_table_uses_declared_type() {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE __pgsqlite_schema (
                    table_name TEXT NOT NULL,
                    column_name TEXT NOT NULL,
                    pg_type TEXT NOT NULL,
                    sqlite_type TEXT NOT NULL,
                    PRIMARY KEY (table_name, column_name)
                );
                CREATE TABLE raw_table (i INTEGER, name VARCHAR(20), ratio DOUBLE, vals DOUBLE[]);
                CREATE VIEW raw_view AS SELECT i, name, ratio, vals FROM raw_table;",
            )
            .unwrap();
        assert_eq!(
            relation_column_type(&connection, "raw_view", "i").as_deref(),
            Some("INTEGER")
        );
        assert_eq!(
            relation_column_type(&connection, "raw_view", "name").as_deref(),
            Some("VARCHAR(20)")
        );
        assert_eq!(
            relation_column_type(&connection, "raw_view", "ratio").as_deref(),
            Some("DOUBLE")
        );
        assert_eq!(
            relation_column_type(&connection, "raw_view", "vals").as_deref(),
            Some("DOUBLE[]")
        );
    }

    #[test]
    fn natural_join_uses_ascii_only_column_folding() {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch(
                "CREATE TABLE __pgsqlite_schema (
                    table_name TEXT NOT NULL,
                    column_name TEXT NOT NULL,
                    pg_type TEXT NOT NULL,
                    sqlite_type TEXT NOT NULL,
                    PRIMARY KEY (table_name, column_name)
                );
                CREATE TABLE a (\"Ä\" INTEGER);
                CREATE TABLE b (\"ä\" BIGINT);
                CREATE VIEW v (\"Ä\", \"ä\") AS SELECT * FROM a NATURAL JOIN b;",
            )
            .unwrap();
        assert_eq!(
            relation_column_type(&connection, "v", "ä").as_deref(),
            Some("BIGINT")
        );
    }
}
