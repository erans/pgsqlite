use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_postgres::{Client, NoTls};
use uuid::Uuid;

fn temp_db() -> String {
    format!("/tmp/pgsqlite_metadata_ddl_{}.db", Uuid::new_v4().simple())
}

async fn start_server(db_path: String) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = tokio::spawn(async move {
        let db_handler = Arc::new(pgsqlite::session::DbHandler::new(&db_path).unwrap());
        let (stream, addr) = listener.accept().await.unwrap();
        let _ = pgsqlite::handle_test_connection_with_pool(stream, addr, db_handler).await;
    });
    (port, handle)
}

async fn connect(port: u16) -> Client {
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} dbname=test user=test"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

fn metadata_columns(db_path: &str, table: &str) -> Vec<(String, String)> {
    let conn = rusqlite::Connection::open(db_path).unwrap();
    let mut stmt = conn
        .prepare("SELECT column_name, pg_type FROM __pgsqlite_schema WHERE table_name = ?1 ORDER BY column_name")
        .unwrap();
    stmt.query_map([table], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(|row| row.unwrap())
        .collect()
}

fn cleanup(db_path: &str) {
    for suffix in ["", "-journal", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{db_path}{suffix}"));
    }
}

#[tokio::test]
async fn create_table_if_not_exists_is_a_metadata_noop_simple_protocol() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE ifne_simple (id INT)")
        .await
        .unwrap();
    client
        .simple_query("CREATE TABLE IF NOT EXISTS ifne_simple (id TEXT, extra TEXT)")
        .await
        .unwrap();

    drop(client);
    server.abort();
    let _ = server.await;

    assert_eq!(
        metadata_columns(&db_path, "ifne_simple"),
        vec![("id".to_string(), "INT".to_string())]
    );
    assert!(
        pgsqlite::session::DbHandler::new(&db_path).is_ok(),
        "metadata must match SQLite after restart"
    );
    cleanup(&db_path);
}

#[tokio::test]
async fn create_table_if_not_exists_is_a_metadata_noop_extended_protocol() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .execute("CREATE TABLE ifne_extended (id INT)", &[])
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE IF NOT EXISTS ifne_extended (id TEXT, extra TEXT)",
            &[],
        )
        .await
        .unwrap();

    drop(client);
    server.abort();
    let _ = server.await;

    assert_eq!(
        metadata_columns(&db_path, "ifne_extended"),
        vec![("id".to_string(), "INT".to_string())]
    );
    assert!(
        pgsqlite::session::DbHandler::new(&db_path).is_ok(),
        "metadata must match SQLite after restart"
    );
    cleanup(&db_path);
}

#[tokio::test]
async fn alter_column_add_and_rename_keep_numeric_constraints() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE numeric_meta (id INT PRIMARY KEY)")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE numeric_meta ADD COLUMN amount NUMERIC(5,2)")
        .await
        .unwrap();
    assert!(
        client
            .simple_query("INSERT INTO numeric_meta (id, amount) VALUES (1, 1234.56)")
            .await
            .is_err(),
        "ADD COLUMN must record numeric precision"
    );

    client
        .simple_query("ALTER TABLE numeric_meta RENAME COLUMN amount TO total")
        .await
        .unwrap();
    assert!(
        client
            .simple_query("INSERT INTO numeric_meta (id, total) VALUES (2, 1234.56)")
            .await
            .is_err(),
        "RENAME COLUMN must move numeric precision to the new name"
    );

    drop(client);
    server.abort();
    let _ = server.await;
    cleanup(&db_path);
}

#[tokio::test]
async fn alter_column_updates_string_and_array_metadata() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE types_meta (id INT PRIMARY KEY, name VARCHAR(3), tags TEXT[])")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE types_meta RENAME COLUMN name TO title")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE types_meta RENAME COLUMN tags TO labels")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE types_meta ADD COLUMN code VARCHAR(4)")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE types_meta ADD COLUMN nums INTEGER[]")
        .await
        .unwrap();

    drop(client);
    server.abort();
    let _ = server.await;

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let string_columns: Vec<String> = conn
        .prepare("SELECT column_name FROM __pgsqlite_string_constraints WHERE table_name = 'types_meta' ORDER BY column_name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(
        string_columns,
        vec!["code".to_string(), "title".to_string()]
    );

    let array_columns: Vec<String> = conn
        .prepare("SELECT column_name FROM __pgsqlite_array_types WHERE table_name = 'types_meta' ORDER BY column_name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(
        array_columns,
        vec!["labels".to_string(), "nums".to_string()]
    );

    drop(conn);
    cleanup(&db_path);
}

#[tokio::test]
async fn alter_column_add_rename_drop_enum_keeps_triggers_in_sync() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .simple_query("CREATE TYPE mood AS ENUM ('happy', 'sad')")
        .await
        .unwrap();
    client
        .simple_query("CREATE TABLE enum_meta (id INT PRIMARY KEY)")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE enum_meta ADD COLUMN m mood")
        .await
        .unwrap();
    assert!(
        client
            .simple_query("INSERT INTO enum_meta (id, m) VALUES (1, 'angry')")
            .await
            .is_err()
    );

    client
        .simple_query("ALTER TABLE enum_meta RENAME COLUMN m TO feeling")
        .await
        .unwrap();
    assert!(
        client
            .simple_query("INSERT INTO enum_meta (id, feeling) VALUES (2, 'angry')")
            .await
            .is_err()
    );

    client
        .simple_query("ALTER TABLE enum_meta DROP COLUMN feeling")
        .await
        .unwrap();

    drop(client);
    server.abort();
    let _ = server.await;

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let trigger_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'enum_meta'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(trigger_count, 0);
    let usage_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM __pgsqlite_enum_usage WHERE table_name = 'enum_meta'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(usage_count, 0);

    drop(conn);
    cleanup(&db_path);
}

#[tokio::test]
async fn alter_column_quoted_mixed_case_add_updates_metadata() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE quoted_meta (id INT)")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE quoted_meta ADD COLUMN \"MixedCase\" INTEGER")
        .await
        .unwrap();

    drop(client);
    server.abort();
    let _ = server.await;

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let sqlite_columns: Vec<(String, String)> = conn
        .prepare("SELECT name, type FROM pragma_table_info('quoted_meta') ORDER BY cid")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert!(sqlite_columns.contains(&("MixedCase".to_string(), "INTEGER".to_string())));
    drop(conn);

    let metadata = metadata_columns(&db_path, "quoted_meta");
    assert!(
        metadata.iter().any(|(name, _)| name == "MixedCase"),
        "metadata must contain the quoted column, got {metadata:?}"
    );
    assert!(
        pgsqlite::session::DbHandler::new(&db_path).is_ok(),
        "metadata must match SQLite after restart"
    );
    cleanup(&db_path);
}

#[tokio::test]
async fn alter_column_case_insensitive_table_rename_updates_metadata() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE Foo (a INT)")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE foo RENAME COLUMN a TO b")
        .await
        .unwrap();

    drop(client);
    server.abort();
    let _ = server.await;

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let sqlite_columns: Vec<String> = conn
        .prepare("SELECT name FROM pragma_table_info('Foo') ORDER BY cid")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(sqlite_columns, vec!["b".to_string()]);
    drop(conn);

    assert_eq!(
        metadata_columns(&db_path, "Foo"),
        vec![("b".to_string(), "INT".to_string())]
    );
    assert!(
        pgsqlite::session::DbHandler::new(&db_path).is_ok(),
        "metadata must match SQLite after restart"
    );
    cleanup(&db_path);
}

#[tokio::test]
async fn alter_column_drop_removes_numeric_constraints() {
    let db_path = temp_db();
    let (port, server) = start_server(db_path.clone()).await;
    let client = connect(port).await;

    client
        .simple_query("CREATE TABLE drop_meta (id INT PRIMARY KEY, amount NUMERIC(5,2))")
        .await
        .unwrap();
    client
        .simple_query("ALTER TABLE drop_meta DROP COLUMN amount")
        .await
        .unwrap();

    drop(client);
    server.abort();
    let _ = server.await;

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM __pgsqlite_numeric_constraints WHERE table_name = 'drop_meta' AND column_name = 'amount'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    drop(conn);
    cleanup(&db_path);
}
