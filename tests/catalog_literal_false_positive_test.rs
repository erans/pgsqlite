mod common;

use common::setup_test_server;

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
