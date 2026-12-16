use rusqlite::{Connection, OptionalExtension};
use sqlparser::ast::{
    DataType, Expr, JoinConstraint, JoinOperator, ObjectName, ObjectNamePart, Select, SelectItem,
    SelectItemQualifiedWildcardKind, Statement, TableFactor, TableWithJoins,
};
use std::collections::HashSet;
use sqlparser::dialect::{PostgreSqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;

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
    if depth > 8 {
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
        return connection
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
    let select = query.body.as_select()?;
    let sources = collect_sources(select);
    let explicit_ordinal = columns
        .iter()
        .position(|column| column.name.value.eq_ignore_ascii_case(target_column));
    let target_ordinal = explicit_ordinal.unwrap_or(view_ordinal);

    if let Some(projection_column) = expanded_projection_columns(connection, select, &sources)
        .into_iter()
        .nth(target_ordinal)
    {
        return Some(match projection_column {
            ProjectionColumn::Expr(expr) => resolve_expr(connection, expr, &sources, depth)
                .unwrap_or_else(|| "text".to_string()),
            ProjectionColumn::RelationColumn { relation, column } => {
                resolve_relation_column(connection, &relation, &column, depth)
                    .unwrap_or_else(|| "text".to_string())
            }
        });
    }

    resolve_select_column(connection, select, target_column, depth)
}

enum ProjectionColumn<'a> {
    Expr(&'a Expr),
    RelationColumn { relation: String, column: String },
}

fn expanded_projection_columns<'a>(
    connection: &Connection,
    select: &'a Select,
    sources: &[Source],
) -> Vec<ProjectionColumn<'a>> {
    let mut columns = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(expr)
            | SelectItem::ExprWithAlias { expr, .. } => {
                columns.push(ProjectionColumn::Expr(expr));
            }
            SelectItem::Wildcard(_) => {
                let mut seen = HashSet::new();
                for entry in collect_wildcard_sources(select) {
                    for column in relation_columns(connection, &entry.source.relation) {
                        let lower = column.to_lowercase();
                        let duplicate = matches!(entry.suppress, Suppress::Natural)
                            && seen.contains(&lower);
                        let suppressed = match &entry.suppress {
                            Suppress::Using(names) => names.contains(&lower),
                            _ => false,
                        };
                        seen.insert(lower);
                        if duplicate || suppressed {
                            continue;
                        }
                        columns.push(ProjectionColumn::RelationColumn {
                            relation: entry.source.relation.clone(),
                            column,
                        });
                    }
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                if let SelectItemQualifiedWildcardKind::ObjectName(name) = kind
                    && let Some(qualifier) = object_name_last_part(name)
                    && let Some(source) = sources
                        .iter()
                        .find(|source| source.qualifier.eq_ignore_ascii_case(&qualifier))
                {
                    for column in relation_columns(connection, &source.relation) {
                        columns.push(ProjectionColumn::RelationColumn {
                            relation: source.relation.clone(),
                            column,
                        });
                    }
                }
            }
        }
    }
    columns
}

#[derive(Debug, Clone)]
struct Source {
    qualifier: String,
    relation: String,
}

#[derive(Debug, Clone)]
enum Suppress {
    None,
    Using(Vec<String>),
    Natural,
}

#[derive(Debug, Clone)]
struct WildcardSource {
    source: Source,
    suppress: Suppress,
}

fn collect_wildcard_sources(select: &Select) -> Vec<WildcardSource> {
    let mut sources = Vec::new();
    for table in &select.from {
        collect_wildcard_table(&table.relation, Suppress::None, &mut sources);
        for join in &table.joins {
            collect_wildcard_table(
                &join.relation,
                suppress_for_join(&join.join_operator),
                &mut sources,
            );
        }
    }
    sources
}

fn collect_wildcard_table(
    factor: &TableFactor,
    suppress: Suppress,
    sources: &mut Vec<WildcardSource>,
) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            if let Some(relation) = object_name_last_part(name) {
                let qualifier = alias
                    .as_ref()
                    .map(|alias| alias.name.value.clone())
                    .unwrap_or_else(|| relation.clone());
                sources.push(WildcardSource {
                    source: Source { qualifier, relation },
                    suppress,
                });
            }
        }
        TableFactor::NestedJoin { table_with_joins, .. } => {
            collect_wildcard_table(&table_with_joins.relation, suppress, sources);
            for join in &table_with_joins.joins {
                collect_wildcard_table(
                    &join.relation,
                    suppress_for_join(&join.join_operator),
                    sources,
                );
            }
        }
        _ => {}
    }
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
                .filter_map(|name| object_name_last_part(name))
                .map(|name| name.to_lowercase())
                .collect(),
        ),
        _ => Suppress::None,
    }
}

fn resolve_select_column(
    connection: &Connection,
    select: &Select,
    target_column: &str,
    depth: usize,
) -> Option<String> {
    let sources = collect_sources(select);

    for item in &select.projection {
        match item {
            SelectItem::ExprWithAlias { expr, alias } => {
                if alias.value.eq_ignore_ascii_case(target_column) {
                    return Some(resolve_expr(connection, expr, &sources, depth).unwrap_or_else(|| "text".to_string()));
                }
            }
            SelectItem::UnnamedExpr(expr) => {
                if expr_output_name(expr).is_some_and(|name| name.eq_ignore_ascii_case(target_column)) {
                    return Some(resolve_expr(connection, expr, &sources, depth).unwrap_or_else(|| "text".to_string()));
                }
            }
            SelectItem::Wildcard(_) => {
                if let Some(resolved) =
                    resolve_among_sources(connection, &sources, None, target_column, depth)
                {
                    return Some(resolved);
                }
            }
            SelectItem::QualifiedWildcard(kind, _) => {
                if let SelectItemQualifiedWildcardKind::ObjectName(name) = kind
                    && let Some(qualifier) = object_name_last_part(name)
                    && let Some(resolved) = resolve_among_sources(
                        connection,
                        &sources,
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
    depth: usize,
) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => {
            resolve_among_sources(connection, sources, None, &ident.value, depth)
        }
        Expr::CompoundIdentifier(parts) if !parts.is_empty() => {
            let column = &parts[parts.len() - 1].value;
            let qualifier = (parts.len() >= 2).then(|| parts[parts.len() - 2].value.clone());
            resolve_among_sources(connection, sources, qualifier.as_deref(), column, depth)
        }
        Expr::Cast { data_type, .. } => Some(cast_data_type(data_type)),
        Expr::Nested(inner) => resolve_expr(connection, inner, sources, depth),
        _ => None,
    }
}

fn resolve_among_sources(
    connection: &Connection,
    sources: &[Source],
    qualifier: Option<&str>,
    column: &str,
    depth: usize,
) -> Option<String> {
    if let Some(qualifier) = qualifier {
        let source = sources
            .iter()
            .find(|source| source.qualifier.eq_ignore_ascii_case(qualifier))?;
        return resolve_relation_column(connection, &source.relation, column, depth);
    }

    let mut matches = sources
        .iter()
        .filter_map(|source| resolve_relation_column(connection, &source.relation, column, depth));
    let first = matches.next()?;
    if matches.any(|value| !value.eq_ignore_ascii_case(&first)) {
        return None;
    }
    Some(first)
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

fn collect_sources(select: &Select) -> Vec<Source> {
    let mut sources = Vec::new();
    for table in &select.from {
        collect_table_factor(&table.relation, &mut sources);
        for join in &table.joins {
            collect_table_factor(&join.relation, &mut sources);
        }
    }
    sources
}

fn collect_table_factor(factor: &TableFactor, sources: &mut Vec<Source>) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            if let Some(relation) = object_name_last_part(name) {
                let qualifier = alias
                    .as_ref()
                    .map(|alias| alias.name.value.clone())
                    .unwrap_or_else(|| relation.clone());
                sources.push(Source { qualifier, relation });
            }
        }
        TableFactor::NestedJoin { table_with_joins, .. } => {
            collect_table_with_joins(table_with_joins, sources);
        }
        _ => {}
    }
}

fn collect_table_with_joins(table: &TableWithJoins, sources: &mut Vec<Source>) {
    collect_table_factor(&table.relation, sources);
    for join in &table.joins {
        collect_table_factor(&join.relation, sources);
    }
}

fn object_name_last_part(name: &ObjectName) -> Option<String> {
    name.0.last().map(|part| match part {
        ObjectNamePart::Identifier(ident) => ident.value.clone(),
    })
}
