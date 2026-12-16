use rusqlite::{Connection, OptionalExtension, params};

use crate::utils::generate_table_oid;

const OID_TABLE: &str = "__pgsqlite_relation_oids";
const OID_MIN: u32 = 16_384;
const OID_MAX: u32 = i32::MAX as u32;

pub fn ensure_table(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS __pgsqlite_relation_oids (
            name TEXT PRIMARY KEY,
            oid INTEGER NOT NULL UNIQUE
        )",
    )
}

pub fn lookup_relation_oid(conn: &Connection, name: &str) -> rusqlite::Result<Option<u32>> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [OID_TABLE],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let oid: Option<i64> = conn
        .query_row(
            "SELECT oid FROM __pgsqlite_relation_oids WHERE name = ?1 COLLATE NOCASE LIMIT 1",
            [name],
            |row| row.get(0),
        )
        .optional()?;
    Ok(oid.map(|value| value as u32))
}

fn canonical_relation_name(conn: &Connection, name: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT name FROM sqlite_master
         WHERE type IN ('table', 'view', 'index') AND name = ?1 COLLATE NOCASE
         LIMIT 1",
        [name],
        |row| row.get(0),
    )
    .optional()
}

pub fn relation_oid_or_base(conn: &Connection, name: &str) -> u32 {
    if let Ok(Some(oid)) = lookup_relation_oid(conn, name) {
        return oid;
    }
    let canonical = canonical_relation_name(conn, name)
        .ok()
        .flatten()
        .unwrap_or_else(|| name.to_string());
    generate_table_oid(&canonical)
}

pub fn ensure_relation_oid(conn: &Connection, name: &str) -> rusqlite::Result<u32> {
    ensure_table(conn)?;
    if let Some(oid) = lookup_relation_oid(conn, name)? {
        return Ok(oid);
    }

    let canonical = canonical_relation_name(conn, name)?.unwrap_or_else(|| name.to_string());
    let mut oid = generate_table_oid(&canonical);
    loop {
        let owner: Option<String> = conn
            .query_row(
                "SELECT name FROM __pgsqlite_relation_oids WHERE oid = ?1",
                [i64::from(oid)],
                |row| row.get(0),
            )
            .optional()?;
        if owner.is_none() {
            conn.execute(
                "INSERT OR IGNORE INTO __pgsqlite_relation_oids (name, oid) VALUES (?1, ?2)",
                params![&canonical, i64::from(oid)],
            )?;
            if let Some(existing) = lookup_relation_oid(conn, name)? {
                return Ok(existing);
            }
        }
        oid = if oid >= OID_MAX { OID_MIN } else { oid + 1 };
    }
}

pub fn register_sqlite_relations(conn: &Connection) -> rusqlite::Result<()> {
    ensure_table(conn)?;
    let names: Vec<String> = {
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master
             WHERE type IN ('table', 'view', 'index')
               AND name NOT LIKE 'sqlite_%'
             ORDER BY name",
        )?;
        let rows = stmt.query_map([], |row| row.get(0))?;
        rows.collect::<rusqlite::Result<Vec<String>>>()?
    };
    for name in names {
        ensure_relation_oid(conn, &name)?;
    }
    Ok(())
}

pub async fn relation_oid_for_db(
    db: &crate::session::db_handler::DbHandler,
    name: &str,
) -> u32 {
    let escaped = name.replace('\'', "''");
    let query = format!(
        "SELECT oid FROM __pgsqlite_relation_oids WHERE name = '{}' COLLATE NOCASE LIMIT 1",
        escaped
    );
    match db.query(&query).await {
        Ok(response) => response
            .rows
            .first()
            .and_then(|row| row.first())
            .and_then(|value| value.as_ref())
            .and_then(|bytes| String::from_utf8_lossy(bytes).parse::<u32>().ok())
            .unwrap_or_else(|| generate_table_oid(name)),
        Err(_) => generate_table_oid(name),
    }
}

fn parse_dropped_relations(query: &str) -> Vec<String> {
    use sqlparser::ast::Statement;
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;
    let Ok(mut statements) = Parser::parse_sql(&PostgreSqlDialect {}, query) else {
        return Vec::new();
    };
    if statements.len() != 1 {
        return Vec::new();
    }
    match statements.pop() {
        Some(Statement::Drop { names, .. }) => names
            .into_iter()
            .filter_map(|name| name.0.last().and_then(|part| part.as_ident()).map(|ident| ident.value.clone()))
            .collect(),
        _ => Vec::new(),
    }
}

fn cleanup_relation_state(conn: &Connection, name: &str) -> rusqlite::Result<()> {
    let Some(oid) = lookup_relation_oid(conn, name)? else {
        return Ok(());
    };
    let oid_text = oid.to_string();
    for (table, sql) in [
        ("pg_constraint", "DELETE FROM pg_constraint WHERE conrelid = ?1"),
        ("pg_index", "DELETE FROM pg_index WHERE indrelid = ?1 OR indexrelid = ?1"),
        ("pg_attrdef", "DELETE FROM pg_attrdef WHERE adrelid = ?1"),
        ("pg_depend", "DELETE FROM pg_depend WHERE refobjid = ?1 OR objid = ?1"),
    ] {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
            [table],
            |row| row.get(0),
        )?;
        if exists {
            conn.execute(sql, [&oid_text])?;
        }
    }
    let comments_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '__pgsqlite_comments')",
        [],
        |row| row.get(0),
    )?;
    if comments_exists {
        conn.execute(
            "DELETE FROM __pgsqlite_comments WHERE object_oid = ?1 AND catalog_name = 'pg_class'",
            [i64::from(oid)],
        )?;
    }
    // Keep the registry row while a child FK still points at this OID: it
    // reserves the OID against unrelated collisions and lets recreation reclaim it.
    let constraints_exist: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'pg_constraint')",
        [],
        |row| row.get(0),
    )?;
    let still_referenced = if constraints_exist {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE confrelid = ?1)",
            [&oid_text],
            |row| row.get::<_, bool>(0),
        )?
    } else {
        false
    };
    if !still_referenced {
        conn.execute("DELETE FROM __pgsqlite_relation_oids WHERE oid = ?1", [i64::from(oid)])?;
    }
    Ok(())
}

fn parse_table_rename(query: &str) -> Option<(String, String)> {
    use sqlparser::ast::{AlterTableOperation, Statement};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, query).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let Statement::AlterTable { name, operations, .. } = statements.pop()? else {
        return None;
    };
    if operations.len() != 1 {
        return None;
    }
    match operations.into_iter().next()? {
        AlterTableOperation::RenameTable { table_name } => {
            let old = name.0.last()?.as_ident()?.value.clone();
            let new = table_name.0.last()?.as_ident()?.value.clone();
            Some((old, new))
        }
        _ => None,
    }
}

fn reconcile_relation_oid(conn: &Connection, from_oid: i64, to_oid: i64) -> rusqlite::Result<()> {
    if from_oid == to_oid {
        return Ok(());
    }
    let from = from_oid.to_string();
    let to = to_oid.to_string();
    for (table, sql) in [
        ("pg_constraint", "UPDATE pg_constraint SET conrelid = ?1 WHERE conrelid = ?2"),
        ("pg_constraint", "UPDATE pg_constraint SET confrelid = ?1 WHERE confrelid = ?2"),
        ("pg_index", "UPDATE pg_index SET indrelid = ?1 WHERE indrelid = ?2"),
        ("pg_attrdef", "UPDATE pg_attrdef SET adrelid = ?1 WHERE adrelid = ?2"),
        ("pg_depend", "UPDATE OR REPLACE pg_depend SET refobjid = ?1 WHERE refobjid = ?2"),
        ("pg_depend", "UPDATE OR REPLACE pg_depend SET objid = ?1 WHERE objid = ?2"),
    ] {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
            [table],
            |row| row.get(0),
        )?;
        if exists {
            conn.execute(sql, params![to, from])?;
        }
    }
    let comments_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '__pgsqlite_comments')",
        [],
        |row| row.get(0),
    )?;
    if comments_exists {
        conn.execute(
            "UPDATE OR REPLACE __pgsqlite_comments SET object_oid = ?1
             WHERE object_oid = ?2 AND catalog_name = 'pg_class'",
            params![to_oid, from_oid],
        )?;
    }
    Ok(())
}

fn rename_relation(conn: &Connection, old: &str, new: &str) -> rusqlite::Result<()> {
    ensure_table(conn)?;
    let old_oid: Option<i64> = conn
        .query_row(
            "SELECT oid FROM __pgsqlite_relation_oids WHERE name = ?1 COLLATE NOCASE LIMIT 1",
            [old],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(oid) = old_oid {
        let canonical_new = canonical_relation_name(conn, new)?.unwrap_or_else(|| new.to_string());
        let existing_new: Option<i64> = conn
            .query_row(
                "SELECT oid FROM __pgsqlite_relation_oids WHERE name = ?1 COLLATE NOCASE LIMIT 1",
                [&canonical_new],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(existing_oid) = existing_new
            && existing_oid != oid
        {
            reconcile_relation_oid(conn, existing_oid, oid)?;
            conn.execute(
                "DELETE FROM __pgsqlite_relation_oids WHERE oid = ?1",
                [existing_oid],
            )?;
        }
        conn.execute(
            "UPDATE __pgsqlite_relation_oids SET name = ?1 WHERE oid = ?2",
            params![canonical_new, oid],
        )?;
    }
    Ok(())
}

fn first_keyword(query: &str) -> Option<String> {
    let mut rest = query;
    loop {
        rest = rest.trim_start();
        if let Some(after) = rest.strip_prefix("--") {
            rest = after.split_once('\n').map_or("", |(_, tail)| tail);
            continue;
        }
        if let Some(after) = rest.strip_prefix("/*") {
            rest = after.split_once("*/").map_or("", |(_, tail)| tail);
            continue;
        }
        break;
    }
    let keyword: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect();
    (!keyword.is_empty()).then(|| keyword.to_ascii_uppercase())
}

fn is_ddl(query: &str) -> bool {
    matches!(
        first_keyword(query).as_deref(),
        Some("CREATE") | Some("ALTER") | Some("DROP")
    )
}

pub fn is_ddl_query(query: &str) -> bool {
    is_ddl(query)
}

pub fn sync_after_ddl(conn: &Connection, query: &str) -> rusqlite::Result<()> {
    match first_keyword(query).as_deref() {
        Some("ALTER") => {
            if let Some((old, new)) = parse_table_rename(query) {
                rename_relation(conn, &old, &new)?;
            }
            register_sqlite_relations(conn)?;
        }
        Some("CREATE") => {
            register_sqlite_relations(conn)?;
        }
        Some("DROP") => {
            for name in parse_dropped_relations(query) {
                cleanup_relation_state(conn, &name)?;
            }
            register_sqlite_relations(conn)?;
        }
        _ => {}
    }
    Ok(())
}

/// Execute DDL and its registry synchronization in one savepoint so a failed
/// registry update rolls back the DDL instead of leaving OIDs inconsistent.
pub fn execute_with_registry_sync(
    conn: &Connection,
    original_query: &str,
    processed_query: &str,
) -> rusqlite::Result<usize> {
    if !is_ddl(original_query) {
        return conn.execute(processed_query, []);
    }

    conn.execute_batch("SAVEPOINT __pgsqlite_ddl_registry")?;
    let result = (|| {
        let rows = conn.execute(processed_query, [])?;
        sync_after_ddl(conn, original_query)?;
        Ok(rows)
    })();
    match result {
        Ok(rows) => {
            conn.execute_batch("RELEASE __pgsqlite_ddl_registry")?;
            Ok(rows)
        }
        Err(error) => {
            let _ = conn.execute_batch(
                "ROLLBACK TO __pgsqlite_ddl_registry; RELEASE __pgsqlite_ddl_registry",
            );
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    #[test]
    fn ddl_detection_accepts_non_space_whitespace() {
        assert!(is_ddl("CREATE\tTABLE x (id INTEGER)"));
        assert!(is_ddl("  -- comment\nALTER\nTABLE x RENAME TO y"));
        assert!(is_ddl("/* lead */ DROP TABLE x"));
        assert!(is_ddl("ALTER/*x*/TABLE x RENAME TO y"));
        assert!(is_ddl("CREATE--x\nTABLE x (id INTEGER)"));
        assert!(!is_ddl("SELECT 1"));
    }

    #[test]
    fn collision_probes_to_next_free_oid() {
        let conn = Connection::open_in_memory().unwrap();
        ensure_table(&conn).unwrap();
        let base = generate_table_oid("collisions");
        conn.execute(
            "INSERT INTO __pgsqlite_relation_oids (name, oid) VALUES (?1, ?2)",
            params!["occupant", i64::from(base)],
        ).unwrap();

        let assigned = ensure_relation_oid(&conn, "collisions").unwrap();
        assert_ne!(assigned, base);
        assert_eq!(assigned, base + 1);
        assert_eq!(lookup_relation_oid(&conn, "collisions").unwrap(), Some(assigned));
    }
}
