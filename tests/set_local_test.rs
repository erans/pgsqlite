mod common;

use common::setup_test_server;
use tokio_postgres::SimpleQueryMessage;

#[tokio::test]
async fn set_local_is_accepted_on_simple_and_extended_protocols() {
    let server = setup_test_server().await;

    server
        .client
        .simple_query("SET LOCAL search_path = pg_catalog, pg_temp")
        .await
        .unwrap();
    server
        .client
        .execute("SET LOCAL search_path = pg_catalog, pg_temp", &[])
        .await
        .unwrap();
    server
        .client
        .execute("SET LOCAL TIME ZONE 'UTC'", &[])
        .await
        .unwrap();

    let messages = server
        .client
        .simple_query("SET LOCAL search_path = pg_catalog, pg_temp; SELECT 1 AS one")
        .await
        .unwrap();
    let row = messages
        .iter()
        .find_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .expect("SELECT after SET LOCAL should return a row");
    assert_eq!(row.get(0), Some("1"));

    server.abort();
}
