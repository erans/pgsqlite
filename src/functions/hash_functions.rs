use rusqlite::{Connection, Result, functions::FunctionFlags};
use tracing::debug;

/// Register stable hash functions.
pub fn register_hash_functions(conn: &Connection) -> Result<()> {
    debug!("Registering hash functions");

    conn.create_scalar_function(
        "hash",
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let text: String = ctx.get(0)?;
            let mut hash: u64 = 14_695_981_039_346_656_037;
            for byte in text.as_bytes() {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(1_099_511_628_211);
            }
            Ok(hash as i64)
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
