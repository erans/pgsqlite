//! Keep pgsqlite's metadata in step with ALTER TABLE column changes.
//!
//! SQLite accepts ADD/DROP/RENAME COLUMN, but pgsqlite remembers PostgreSQL
//! types and type-specific constraints in its own tables. Without this module
//! the next schema-drift check sees columns that no longer match.

use rusqlite::{Connection, OptionalExtension, Result, params};
use sqlparser::ast::{AlterTableOperation, ColumnDef, Ident, ObjectName, Statement};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::PgSqliteError;
use crate::metadata::{EnumTriggers, TypeMapping};
use crate::translator::CreateTableTranslator;

const TEMP_TABLE: &str = "__pgsqlite_alter_tmp";

enum AlterColumn {
    Add {
        column_def: ColumnDef,
        if_not_exists: bool,
    },
    Drop {
        column: Ident,
        if_exists: bool,
    },
    Rename {
        from: Ident,
        to: Ident,
    },
}

struct ParsedAlter {
    name: ObjectName,
    table: String,
    if_exists: bool,
    operation: AlterColumn,
}

fn parse(query: &str) -> Option<ParsedAlter> {
    if !query
        .trim_start()
        .get(..11)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("ALTER TABLE"))
    {
        return None;
    }
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, query).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let Statement::AlterTable {
        name,
        if_exists,
        operations,
        ..
    } = statements.pop()?
    else {
        return None;
    };
    if operations.len() != 1 {
        return None;
    }
    let table = name.0.last()?.as_ident()?.value.clone();
    let operation = match operations.into_iter().next()? {
        AlterTableOperation::AddColumn {
            column_def,
            if_not_exists,
            ..
        } => AlterColumn::Add {
            column_def,
            if_not_exists,
        },
        AlterTableOperation::DropColumn {
            column_name,
            if_exists,
            ..
        } => AlterColumn::Drop {
            column: column_name,
            if_exists,
        },
        AlterTableOperation::RenameColumn {
            old_column_name,
            new_column_name,
        } => AlterColumn::Rename {
            from: old_column_name,
            to: new_column_name,
        },
        _ => return None,
    };
    Some(ParsedAlter {
        name,
        table,
        if_exists,
        operation,
    })
}

fn sql_err(message: String) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
        Some(message),
    )
}

fn pg_err(error: PgSqliteError) -> rusqlite::Error {
    sql_err(error.to_string())
}

fn ensure_metadata_tables(conn: &Connection) -> Result<()> {
    crate::metadata::TypeMetadata::init(conn)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS __pgsqlite_string_constraints (
            table_name TEXT NOT NULL,
            column_name TEXT NOT NULL,
            max_length INTEGER NOT NULL,
            is_char_type INTEGER DEFAULT 0,
            PRIMARY KEY (table_name, column_name)
        );
        CREATE TABLE IF NOT EXISTS __pgsqlite_numeric_constraints (
            table_name TEXT NOT NULL,
            column_name TEXT NOT NULL,
            precision INTEGER NOT NULL,
            scale INTEGER NOT NULL,
            PRIMARY KEY (table_name, column_name)
        );
        CREATE TABLE IF NOT EXISTS __pgsqlite_array_types (
            table_name TEXT NOT NULL,
            column_name TEXT NOT NULL,
            element_type TEXT NOT NULL,
            dimensions INTEGER DEFAULT 1,
            PRIMARY KEY (table_name, column_name)
        );",
    )?;
    Ok(())
}

fn canonical_table_name(conn: &Connection, table: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT name FROM sqlite_master
         WHERE type IN ('table', 'view') AND name = ?1 COLLATE NOCASE",
        [table],
        |row| row.get(0),
    )
    .optional()
}

fn column_exists(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM pragma_table_info(?1) WHERE name = ?2 COLLATE NOCASE",
        [table, column],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}

fn normalize_column_identifier(raw: &str) -> String {
    let raw = raw.trim();
    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        raw[1..raw.len() - 1].replace("\"\"", "\"")
    } else {
        raw.to_string()
    }
}

fn column_matches(raw: &str, semantic_name: &str) -> bool {
    normalize_column_identifier(raw).eq_ignore_ascii_case(semantic_name)
}

fn store_type_mapping(
    conn: &Connection,
    table: &str,
    column: &str,
    mapping: &TypeMapping,
) -> Result<()> {
    let has_type_modifier = conn.query_row(
        "SELECT COUNT(*) FROM pragma_table_info('__pgsqlite_schema') WHERE name = 'type_modifier'",
        [],
        |row| row.get::<_, i64>(0),
    )? > 0;

    if has_type_modifier {
        conn.execute(
            "INSERT OR REPLACE INTO __pgsqlite_schema
             (table_name, column_name, pg_type, sqlite_type, type_modifier)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                table,
                column,
                mapping.pg_type,
                mapping.sqlite_type,
                mapping.type_modifier
            ],
        )?;
    } else {
        conn.execute(
            "INSERT OR REPLACE INTO __pgsqlite_schema
             (table_name, column_name, pg_type, sqlite_type)
             VALUES (?1, ?2, ?3, ?4)",
            params![table, column, mapping.pg_type, mapping.sqlite_type],
        )?;
    }

    let Some(modifier) = mapping.type_modifier else {
        return Ok(());
    };
    let base_type = mapping
        .pg_type
        .split('(')
        .next()
        .unwrap_or(&mapping.pg_type)
        .split('[')
        .next()
        .unwrap_or(&mapping.pg_type)
        .trim()
        .to_lowercase();

    match base_type.as_str() {
        "varchar" | "char" | "character varying" | "character" | "nvarchar" => {
            let is_char = base_type == "char" || base_type == "character";
            conn.execute(
                "INSERT OR REPLACE INTO __pgsqlite_string_constraints
                 (table_name, column_name, max_length, is_char_type)
                 VALUES (?1, ?2, ?3, ?4)",
                params![table, column, modifier, is_char as i32],
            )?;
        }
        "numeric" | "decimal" => {
            let typmod = modifier - 4;
            let precision = (typmod >> 16) & 0xFFFF;
            let scale = typmod & 0xFFFF;
            conn.execute(
                "INSERT OR REPLACE INTO __pgsqlite_numeric_constraints
                 (table_name, column_name, precision, scale)
                 VALUES (?1, ?2, ?3, ?4)",
                params![table, column, precision, scale],
            )?;
        }
        _ => {}
    }
    Ok(())
}

fn store_add_metadata(
    conn: &Connection,
    table: &str,
    column: &str,
    result: &crate::translator::CreateTableResult,
) -> Result<()> {
    let mapping_prefix = format!("{TEMP_TABLE}.");
    for (full_column, mapping) in &result.type_mappings {
        let Some(raw_column) = full_column.strip_prefix(&mapping_prefix) else {
            continue;
        };
        if column_matches(raw_column, column) {
            store_type_mapping(conn, table, column, mapping)?;
        }
    }
    for (column_name, element_type, dimensions) in &result.array_columns {
        if column_matches(column_name, column) {
            conn.execute(
                "INSERT OR REPLACE INTO __pgsqlite_array_types
                 (table_name, column_name, element_type, dimensions)
                 VALUES (?1, ?2, ?3, ?4)",
                params![table, column, element_type, dimensions],
            )?;
        }
    }
    for (column_name, enum_type) in &result.enum_columns {
        if column_matches(column_name, column) {
            EnumTriggers::record_enum_usage(conn, table, column, enum_type).map_err(pg_err)?;
            EnumTriggers::create_enum_validation_triggers(conn, table, column, enum_type)
                .map_err(pg_err)?;
        }
    }
    Ok(())
}

fn update_column_metadata(conn: &Connection, table: &str, from: &str, to: &str) -> Result<()> {
    for metadata_table in [
        "__pgsqlite_schema",
        "__pgsqlite_string_constraints",
        "__pgsqlite_numeric_constraints",
        "__pgsqlite_array_types",
        "__pgsqlite_enum_usage",
    ] {
        conn.execute(
            &format!(
                "UPDATE {metadata_table} SET column_name = ?3
                 WHERE table_name = ?1 AND column_name = ?2 COLLATE NOCASE"
            ),
            params![table, from, to],
        )?;
    }
    Ok(())
}

fn delete_column_metadata(conn: &Connection, table: &str, column: &str) -> Result<()> {
    for metadata_table in [
        "__pgsqlite_schema",
        "__pgsqlite_string_constraints",
        "__pgsqlite_numeric_constraints",
        "__pgsqlite_array_types",
        "__pgsqlite_enum_usage",
    ] {
        conn.execute(
            &format!(
                "DELETE FROM {metadata_table}
                 WHERE table_name = ?1 AND column_name = ?2 COLLATE NOCASE"
            ),
            params![table, column],
        )?;
    }
    Ok(())
}

fn enum_type_for(conn: &Connection, table: &str, column: &str) -> Result<Option<String>> {
    let mut stmt = conn.prepare(
        "SELECT enum_type FROM __pgsqlite_enum_usage
         WHERE table_name = ?1 AND column_name = ?2 COLLATE NOCASE",
    )?;
    let mut rows = stmt.query(params![table, column])?;
    match rows.next()? {
        Some(row) => Ok(Some(row.get(0)?)),
        None => Ok(None),
    }
}

fn add_column(
    conn: &Connection,
    name: &ObjectName,
    table: &str,
    column_def: &ColumnDef,
    if_not_exists: bool,
) -> Result<usize> {
    let column = column_def.name.value.clone();
    if if_not_exists && column_exists(conn, table, &column)? {
        return Ok(0);
    }

    let fake = format!("CREATE TABLE {TEMP_TABLE} ({column_def})");
    let result = CreateTableTranslator::translate_with_connection_full(&fake, Some(conn)).map_err(
        |error| {
            sql_err(format!(
                "ALTER TABLE ADD COLUMN translation failed: {error}"
            ))
        },
    )?;
    let prefix = format!("CREATE TABLE {TEMP_TABLE} (");
    let column_sql = result
        .sql
        .strip_prefix(&prefix)
        .and_then(|sql| sql.strip_suffix(')'))
        .ok_or_else(|| sql_err("ALTER TABLE ADD COLUMN: invalid translated column".into()))?;

    let rows = conn.execute(&format!("ALTER TABLE {name} ADD COLUMN {column_sql}"), [])?;
    store_add_metadata(conn, table, &column, &result)?;
    Ok(rows)
}

fn drop_column(
    conn: &Connection,
    name: &ObjectName,
    table: &str,
    column: &Ident,
    if_exists: bool,
) -> Result<Option<usize>> {
    if !column_exists(conn, table, &column.value)? {
        return if if_exists { Ok(Some(0)) } else { Ok(None) };
    }
    let enum_type = enum_type_for(conn, table, &column.value)?;
    // SQLite validates trigger bodies during DROP COLUMN, so enum triggers
    // must go first. Restore them if the ALTER itself fails.
    if let Some(enum_type) = &enum_type {
        EnumTriggers::drop_enum_validation_triggers(conn, table, &column.value, enum_type)
            .map_err(pg_err)?;
    }
    let rows = match conn.execute(&format!("ALTER TABLE {name} DROP COLUMN {column}"), []) {
        Ok(rows) => rows,
        Err(error) => {
            if let Some(enum_type) = &enum_type {
                EnumTriggers::create_enum_validation_triggers(
                    conn,
                    table,
                    &column.value,
                    enum_type,
                )
                .map_err(pg_err)?;
            }
            return Err(error);
        }
    };
    delete_column_metadata(conn, table, &column.value)?;
    Ok(Some(rows))
}

fn rename_column(
    conn: &Connection,
    name: &ObjectName,
    table: &str,
    from: &Ident,
    to: &Ident,
) -> Result<usize> {
    let enum_type = enum_type_for(conn, table, &from.value)?;
    let rows = conn.execute(
        &format!("ALTER TABLE {name} RENAME COLUMN {from} TO {to}"),
        [],
    )?;
    if let Some(enum_type) = &enum_type {
        EnumTriggers::drop_enum_validation_triggers(conn, table, &from.value, enum_type)
            .map_err(pg_err)?;
    }
    update_column_metadata(conn, table, &from.value, &to.value)?;
    if let Some(enum_type) = enum_type {
        EnumTriggers::record_enum_usage(conn, table, &to.value, &enum_type).map_err(pg_err)?;
        EnumTriggers::create_enum_validation_triggers(conn, table, &to.value, &enum_type)
            .map_err(pg_err)?;
    }
    Ok(rows)
}

/// Execute an ALTER TABLE column statement and update pgsqlite metadata.
/// Returns Ok(None) when the statement is not one of the supported forms, so
/// the caller can run its existing path unchanged.
pub fn execute_if_supported(conn: &Connection, query: &str) -> Result<Option<usize>> {
    let Some(parsed) = parse(query) else {
        return Ok(None);
    };
    let Some(table) = canonical_table_name(conn, &parsed.table)? else {
        if parsed.if_exists {
            return Ok(Some(0));
        }
        return Ok(None);
    };
    if table.to_ascii_lowercase().starts_with("__pgsqlite_") {
        return Ok(None);
    }

    ensure_metadata_tables(conn)?;
    match &parsed.operation {
        AlterColumn::Add {
            column_def,
            if_not_exists,
        } => add_column(conn, &parsed.name, &table, column_def, *if_not_exists).map(Some),
        AlterColumn::Drop { column, if_exists } => {
            drop_column(conn, &parsed.name, &table, column, *if_exists)
        }
        AlterColumn::Rename { from, to } => {
            rename_column(conn, &parsed.name, &table, from, to).map(Some)
        }
    }
}
