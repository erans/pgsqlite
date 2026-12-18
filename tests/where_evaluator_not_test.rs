mod common;

use common::setup_test_server;
use tokio_postgres::SimpleQueryMessage;

fn row_count(messages: Vec<SimpleQueryMessage>) -> usize {
    messages
        .into_iter()
        .filter(|message| matches!(message, SimpleQueryMessage::Row(_)))
        .count()
}

#[tokio::test]
async fn unknown_catalog_predicate_under_not_keeps_rows() {
    let server = setup_test_server().await;
    let all_rows = row_count(
        server
            .client
            .simple_query("SELECT name FROM pg_settings WHERE name IS NOT NULL")
            .await
            .unwrap(),
    );
    let negated_rows = row_count(
        server
            .client
            .simple_query("SELECT name FROM pg_settings WHERE NOT foobar(name)")
            .await
            .unwrap(),
    );

    assert!(all_rows > 0, "expected pg_settings default rows");
    assert_eq!(
        negated_rows, all_rows,
        "an unevaluable predicate under NOT must not exclude rows"
    );

    server.abort();
}
