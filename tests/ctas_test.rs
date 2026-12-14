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
async fn ctas_with_data_modifiers_are_honored() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE empty_snap (name TEXT) AS SELECT name FROM src WITH NO DATA")
        .await
        .expect("CTAS WITH NO DATA should succeed");
    assert_eq!(first_column(&server.client, "SELECT count(*) FROM empty_snap").await, vec!["0"]);
    assert_eq!(first_column(&server.client, "SELECT name FROM empty_snap").await, Vec::<String>::new());

    server
        .client
        .simple_query("CREATE TABLE data_snap (name TEXT) AS SELECT name FROM src WITH DATA")
        .await
        .expect("CTAS WITH DATA should succeed");
    assert_eq!(first_column(&server.client, "SELECT count(*) FROM data_snap").await, vec!["1"]);

    server.abort();
}

#[tokio::test]
async fn plain_ctas_data_modifiers_are_honored() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE plain_empty AS SELECT name FROM src WITH NO DATA")
        .await
        .expect("plain CTAS WITH NO DATA should succeed");
    assert_eq!(first_column(&server.client, "SELECT count(*) FROM plain_empty").await, vec!["0"]);

    server
        .client
        .simple_query("CREATE TABLE plain_data AS SELECT name FROM src WITH DATA")
        .await
        .expect("plain CTAS WITH DATA should succeed");
    assert_eq!(first_column(&server.client, "SELECT count(*) FROM plain_data").await, vec!["1"]);

    server.abort();
}

#[tokio::test]
async fn ctas_with_storage_options_before_as_copies_rows() {
    let server = setup().await;

    server
        .client
        .simple_query(
            "CREATE TABLE opts_snap (name) WITH (fillfactor = 70) AS SELECT name FROM src",
        )
        .await
        .expect("CTAS with storage options should succeed");
    assert_eq!(first_column(&server.client, "SELECT count(*) FROM opts_snap").await, vec!["1"]);
    assert_eq!(first_column(&server.client, "SELECT name FROM opts_snap").await, vec!["alice"]);

    server.abort();
}

#[tokio::test]
async fn ctas_accepts_parenthesized_query_and_escaped_table_identifier() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE paren_snap (name) AS (SELECT name FROM src)")
        .await
        .expect("parenthesized CTAS query should succeed");
    assert_eq!(
        first_column(&server.client, "SELECT name FROM paren_snap").await,
        vec!["alice"]
    );

    server
        .client
        .simple_query("CREATE TABLE \"a\"\"b\" (name) AS SELECT name FROM src")
        .await
        .expect("escaped-quote table name should succeed");
    assert_eq!(
        first_column(&server.client, "SELECT name FROM \"a\"\"b\"").await,
        vec!["alice"]
    );

    server.abort();
}

#[tokio::test]
async fn ctas_handles_comments_without_creating_rows_or_breaking_sql() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE comment_empty (x INTEGER) -- AS SELECT 1\n")
        .await
        .expect("commented non-CTAS should succeed");
    assert_eq!(
        first_column(&server.client, "SELECT count(*) FROM comment_empty").await,
        vec!["0"]
    );

    server
        .client
        .simple_query("CREATE TABLE comment_ctas (name) AS SELECT name FROM src -- trailing comment")
        .await
        .expect("CTAS with a trailing comment should succeed");
    assert_eq!(
        first_column(&server.client, "SELECT name FROM comment_ctas").await,
        vec!["alice"]
    );

    server.abort();
}

#[tokio::test]
async fn ctas_preserves_quoted_column_name_with_comma() {
    let server = setup().await;

    server
        .client
        .simple_query("CREATE TABLE comma_snap (\"a,b\") AS SELECT 1")
        .await
        .expect("quoted comma column CTAS should succeed");
    assert_eq!(
        first_column(&server.client, "SELECT \"a,b\" FROM comma_snap").await,
        vec!["1"]
    );

    server.abort();
}

#[tokio::test]
async fn ctas_column_mismatch_error_does_not_expose_internal_prefix() {
    let server = setup().await;

    let err = server
        .client
        .simple_query("CREATE TABLE bad_snap (a, b) AS SELECT name FROM src")
        .await
        .expect_err("column-count mismatch should fail")
        .to_string();
    assert!(
        !err.contains("__pgsqlite_"),
        "internal-looking CTE name leaked into error: {err}"
    );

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
