mod common;

use common::setup_test_server;
use pgsqlite::session::DbHandler;
use std::sync::Arc;
use uuid::Uuid;

#[tokio::test]
async fn catalog_words_inside_literals_are_not_intercepted() {
    let server = setup_test_server().await;

    let row = server
        .client
        .query_one("SELECT 'pg_index array_agg' AS note", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, &str>(0), "pg_index array_agg");

    let row = server
        .client
        .query_one("SELECT 'pg_attrdef pg_get_expr' AS note", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, &str>(0), "pg_attrdef pg_get_expr");
}

#[tokio::test]
async fn catalog_words_in_literals_do_not_change_count_type() {
    let server = setup_test_server().await;

    server
        .client
        .execute("CREATE TABLE notes (id INT, msg TEXT)", &[])
        .await
        .unwrap();
    server
        .client
        .execute(
            "INSERT INTO notes VALUES (1, 'see pg_catalog.pg_class for details')",
            &[],
        )
        .await
        .unwrap();

    let row = server
        .client
        .query_one(
            "SELECT count(*) FROM notes WHERE msg = 'see pg_catalog.pg_class for details'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
}

#[tokio::test]
async fn count_star_over_pg_class_is_int8() {
    let server = setup_test_server().await;

    let row = server
        .client
        .query_one("SELECT count(*) FROM pg_class", &[])
        .await
        .unwrap();
    assert!(row.get::<_, i64>(0) >= 0);
}

#[tokio::test]
async fn aliased_catalog_expression_types_follow_projection() {
    let server = setup_test_server().await;

    let row = server
        .client
        .query_one("SELECT count(*) AS total FROM pg_class", &[])
        .await
        .unwrap();
    assert!(row.get::<_, i64>("total") >= 0);

    let rows = server
        .client
        .query("SELECT 'x' AS relhasindex FROM pg_class", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(rows[0].get::<_, &str>("relhasindex"), "x");

    let rows = server
        .client
        .query("SELECT 'pg_attribute' AS attnotnull", &[])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<_, &str>("attnotnull"), "pg_attribute");

    let rows = server
        .client
        .query("SELECT CAST(true AS BOOLEAN) AS enabled FROM pg_class", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert!(rows[0].get::<_, bool>("enabled"));

    let rows = server
        .client
        .query("SELECT 1.5 AS amount FROM pg_class", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(rows[0].get::<_, f64>("amount"), 1.5);

    let rows = server
        .client
        .query("SELECT 2147483648 AS n FROM pg_class", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    assert_eq!(rows[0].get::<_, i64>("n"), 2147483648);

    let rows = server
        .client
        .query("SELECT relhasindex FROM PG_CLASS", &[])
        .await
        .unwrap();
    assert!(!rows.is_empty());
    let _: bool = rows[0].get("relhasindex");

    server.abort();
}

#[tokio::test]
async fn standalone_system_function_types_are_preserved() {
    let server = setup_test_server().await;

    let stmt = server
        .client
        .prepare("SELECT to_regtype('integer')")
        .await
        .unwrap();
    assert_eq!(
        stmt.columns()[0].type_(),
        &tokio_postgres::types::Type::INT4
    );

    let stmt = server
        .client
        .prepare("SELECT pg_table_is_visible(oid) FROM pg_class")
        .await
        .unwrap();
    assert_eq!(
        stmt.columns()[0].type_(),
        &tokio_postgres::types::Type::BOOL
    );

    server.abort();
}

#[tokio::test]
async fn prepare_deferred_catalog_handler_reports_columns() {
    let server = setup_test_server().await;

    let stmt = server
        .client
        .prepare("SELECT * FROM pg_sequence")
        .await
        .unwrap();
    assert_eq!(stmt.columns().len(), 8);

    let stmt = server
        .client
        .prepare("SELECT * FROM pg_stat_user_tables")
        .await
        .unwrap();
    assert!(!stmt.columns().is_empty());

    server.abort();
}

#[tokio::test]
async fn db_handler_preserves_information_schema_literals() {
    let temp_dir = tempfile::tempdir().unwrap();
    let db_path = temp_dir.path().join("literal.db");
    let db_handler = Arc::new(DbHandler::new(db_path.to_str().unwrap()).unwrap());
    let session_id = Uuid::new_v4();
    db_handler.create_session_connection(session_id).await.unwrap();

    db_handler
        .execute_with_session("CREATE TABLE notes (msg TEXT)", &session_id)
        .await
        .unwrap();
    db_handler
        .execute_with_session(
            "INSERT INTO notes VALUES ('information_schema.tables')",
            &session_id,
        )
        .await
        .unwrap();

    let result = db_handler
        .query_with_session(
            "SELECT msg FROM notes WHERE msg = 'information_schema.tables'",
            &session_id,
        )
        .await
        .unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0].as_deref(), Some(b"information_schema.tables".as_slice()));

    db_handler.remove_session_connection(&session_id);
}

#[tokio::test]
async fn catalog_words_in_stored_text_do_not_change_query_results() {
    let server = setup_test_server().await;

    server
        .client
        .execute("CREATE TABLE notes (body TEXT)", &[])
        .await
        .unwrap();
    server
        .client
        .execute("INSERT INTO notes VALUES ('pg_index array_agg')", &[])
        .await
        .unwrap();

    let row = server
        .client
        .query_one("SELECT body FROM notes WHERE body = 'pg_index array_agg'", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, &str>(0), "pg_index array_agg");
}
