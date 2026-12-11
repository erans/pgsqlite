pub mod alter_column;
pub mod enum_ddl_handler;
pub mod comment_ddl_handler;

pub use enum_ddl_handler::EnumDdlHandler;
pub use comment_ddl_handler::CommentDdlHandler;

/// Check whether a table or view with this name already exists.
pub fn relation_exists(conn: &rusqlite::Connection, name: &str) -> rusqlite::Result<bool> {
    let count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table', 'view') AND name = ?1 COLLATE NOCASE",
        [name],
        |row| row.get(0),
    )?;
    Ok(count > 0)
}