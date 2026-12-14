mod common;

use common::*;
use tokio_postgres::SimpleQueryMessage;

async fn first_column(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    client
        .simple_query(sql)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .collect()
}

async fn setup() -> common::TestServer {
    setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE src (name TEXT, id INTEGER)").await?;
            db.execute("INSERT INTO src (name, id) VALUES ('alice', 42)").await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn ctas_with_typed_column_list_copies_rows() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE snap (name TEXT) AS SELECT name FROM src")
        .await
        .expect("typed CTAS should succeed");
    assert_eq!(first_column(&server.client, "SELECT count(*) FROM snap").await, vec!["1"]);
    assert_eq!(first_column(&server.client, "SELECT name FROM snap").await, vec!["alice"]);

    server.abort();
}

#[tokio::test]
async fn ctas_with_column_name_list_preserves_names_and_rows() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE snap2 (who, ident) AS SELECT name, id FROM src")
        .await
        .expect("column-name CTAS should succeed");
    assert_eq!(first_column(&server.client, "SELECT who FROM snap2").await, vec!["alice"]);
    assert_eq!(first_column(&server.client, "SELECT ident FROM snap2").await, vec!["42"]);

    server.abort();
}

#[tokio::test]
async fn ctas_if_not_exists_with_column_list_copies_rows() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE IF NOT EXISTS snap3 (name TEXT) AS SELECT name FROM src")
        .await
        .expect("CTAS IF NOT EXISTS should succeed");
    assert_eq!(first_column(&server.client, "SELECT count(*) FROM snap3").await, vec!["1"]);

    server.abort();
}
