use rusqlite::{Connection, Result, functions::FunctionFlags};
use tracing::debug;

/// Register the legacy hash function. Its output must not change because expression
/// indexes may have persisted keys computed with it.
pub fn register_hash_functions(conn: &Connection) -> Result<()> {
    debug!("Registering hash functions");

    conn.create_scalar_function(
        "hash",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let text: String = ctx.get(0)?;
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};
            let mut hasher = DefaultHasher::new();
            text.hash(&mut hasher);
            Ok(hasher.finish() as i64)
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
}
