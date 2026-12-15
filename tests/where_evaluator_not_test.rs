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
            .simple_query("SELECT rolname FROM pg_roles")
            .await
            .unwrap(),
    );
    let negated_rows = row_count(
        server
            .client
            .simple_query("SELECT rolname FROM pg_roles WHERE NOT foobar(rolname)")
            .await
            .unwrap(),
    );

    assert!(all_rows > 0, "expected pg_roles default rows");
    assert_eq!(
        negated_rows, all_rows,
        "an unevaluable predicate under NOT must not exclude rows"
    );

    server.abort();
}
