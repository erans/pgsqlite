use rusqlite::{Connection, Result, functions::FunctionFlags};
use tracing::debug;

fn legacy_hash(text: &str) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

/// Register the legacy hash functions. Their output must not change because
/// expression indexes may have persisted keys computed with them. Catalog
/// views no longer call `oid_hash`; the relation-OID registry owns relation IDs.
pub fn register_hash_functions(conn: &Connection) -> Result<()> {
    debug!("Registering hash functions");

    conn.create_scalar_function(
        "hash",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let text: String = ctx.get(0)?;
            Ok(legacy_hash(&text) as i64)
        },
    )?;

    conn.create_scalar_function(
        "oid_hash",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let text: String = ctx.get(0)?;
            Ok(((legacy_hash(&text) & 0x7FFFFFFF) % 1_000_000 + 16_384) as i32)
        },
    )?;

    debug!("Hash functions registered successfully");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_function() {
        let conn = Connection::open_in_memory().unwrap();
        register_hash_functions(&conn).unwrap();

        let hash1: i64 = conn
            .query_row("SELECT hash('test_table')", [], |row| row.get(0))
            .unwrap();
        let hash2: i64 = conn
            .query_row("SELECT hash('test_table')", [], |row| row.get(0))
            .unwrap();
        assert_eq!(hash1, hash2);

        let hash3: i64 = conn
            .query_row("SELECT hash('other_table')", [], |row| row.get(0))
            .unwrap();
        assert_ne!(hash1, hash3);
    }

    #[test]
    fn test_oid_hash_legacy_function_remains_available() {
        let conn = Connection::open_in_memory().unwrap();
        register_hash_functions(&conn).unwrap();
        let oid1: i32 = conn
            .query_row("SELECT oid_hash('test_table')", [], |row| row.get(0))
            .unwrap();
        let oid2: i32 = conn
            .query_row("SELECT oid_hash('test_table')", [], |row| row.get(0))
            .unwrap();
        assert_eq!(oid1, oid2);
        assert!(oid1 >= 16_384);
        assert!(oid1 < 1_016_384);
    }
}
