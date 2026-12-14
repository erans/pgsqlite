mod common;

use common::*;
use tokio_postgres::{Client, SimpleQueryMessage};

const DBEAVER_INDEX_QUERY: &str = "SELECT i.relname AS index_name, array_agg(COALESCE(a.attname, pg_get_indexdef(ix.indexrelid, CAST(k.n AS INTEGER), true)) ORDER BY k.n) AS columns, ix.indisunique AS is_unique, ix.indisprimary AS is_primary, pg_get_expr(ix.indpred, ix.indrelid) AS filter_expr, am.amname AS index_type, ix.indnkeyatts AS nkeyatts, ix.indkey AS indkey, obj_description(i.oid, 'pg_class') AS index_comment FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid JOIN pg_class i ON i.oid = ix.indexrelid JOIN pg_namespace n ON n.oid = t.relnamespace JOIN pg_am am ON am.oid = i.relam JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, n) ON true LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum AND k.attnum > 0 WHERE n.nspname = 'public' AND t.relname = 'bath_records' GROUP BY i.relname, i.oid, ix.indisunique, ix.indisprimary, ix.indpred, ix.indrelid, am.amname, ix.indnkeyatts, ix.indkey ORDER BY i.relname";

fn simple_values(messages: Vec<SimpleQueryMessage>) -> Vec<String> {
    messages
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap_or("").to_string()),
            _ => None,
        })
        .collect()
}

fn row_values(row: &tokio_postgres::Row) -> Vec<String> {
    (0..row.len())
        .map(|i| {
            if let Ok(value) = row.try_get::<_, String>(i) {
                value
            } else if let Ok(value) = row.try_get::<_, bool>(i) {
                if value { "1".to_string() } else { "0".to_string() }
            } else if let Ok(value) = row.try_get::<_, i32>(i) {
                value.to_string()
            } else if let Ok(value) = row.try_get::<_, i64>(i) {
                value.to_string()
            } else {
                "<unsupported>".to_string()
            }
        })
        .collect()
}

async fn extended_values(client: &Client, sql: &str) -> Result<Vec<String>, String> {
    client
        .query(sql, &[])
        .await
        .map_err(|e| e.to_string())
        .map(|rows| rows.iter().flat_map(row_values).collect())
}

async fn simple_result(client: &Client, sql: &str) -> Result<Vec<String>, String> {
    client
        .simple_query(sql)
        .await
        .map_err(|e| e.to_string())
        .map(simple_values)
}

#[tokio::test]
async fn protocol_parity_for_simple_path_normalizers() {
    let server = setup_test_server_with_init(|_| Box::pin(async { Ok(()) })).await;

    for sql in [
        "SELECT 'a' ILIKE 'A'",
        r"SELECT E'a\b'",
        "SELECT 1 LIMIT NULL",
        r"SELECT E'a\'b -- c' AS x",
    ] {
        let simple = simple_result(&server.client, sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let extended = extended_values(&server.client, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(simple, extended, "protocol mismatch for {sql}");
    }

    assert_eq!(
        simple_result(&server.client, r"SELECT E'a\'b -- c' AS x").await.unwrap(),
        vec!["a'b -- c"]
    );

    server.abort();
}

#[tokio::test]
async fn repeated_parse_with_parameter_cache_still_describes_columns() {
    let server = setup_test_server_with_init(|_| Box::pin(async { Ok(()) })).await;

    let sql = "SELECT E'foo' AS v WHERE $1::int = 1";
    for attempt in 0..2 {
        let rows = server
            .client
            .query(sql, &[&1i32])
            .await
            .unwrap_or_else(|e| panic!("attempt {attempt} failed: {e}"));
        assert_eq!(rows.len(), 1);
    }

    server.abort();
}

#[tokio::test]
async fn parse_describe_of_parameterized_limit_null_has_columns() {
    let server = setup_test_server_with_init(|_| Box::pin(async { Ok(()) })).await;

    let stmt = server
        .client
        .prepare("SELECT 1 LIMIT $1")
        .await
        .expect("PREPARE with LIMIT $1 should succeed");
    assert_eq!(stmt.columns().len(), 1, "Describe must report the result column");

    server.abort();
}

#[tokio::test]
async fn unsupported_array_and_lateral_rewrites_do_not_return_fabricated_data() {
    let server = setup_test_server_with_init(|_| Box::pin(async { Ok(()) })).await;

    let array_query = "SELECT ARRAY(SELECT generate_series(1,3))";
    assert!(
        simple_result(&server.client, array_query).await.is_err(),
        "simple ARRAY/generate_series should error instead of returning NULL"
    );
    assert!(
        extended_values(&server.client, array_query).await.is_err(),
        "extended ARRAY/generate_series should error instead of returning NULL"
    );

    let lateral_query = "SELECT t.id, u.v FROM (SELECT 1 AS id, '[1,2]' AS a) t JOIN LATERAL unnest(t.a) WITH ORDINALITY AS u(v, n) ON true";
    assert!(
        simple_result(&server.client, lateral_query).await.is_err(),
        "simple LATERAL unnest should error instead of returning an empty join"
    );
    assert!(
        extended_values(&server.client, lateral_query).await.is_err(),
        "extended LATERAL unnest should error instead of returning an empty join"
    );

    server.abort();
}

#[tokio::test]
async fn catalog_aggregate_is_not_hijacked_but_dbeaver_index_query_still_works() {
    let server = setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE bath_records (id INTEGER PRIMARY KEY)").await?;
            db.execute("CREATE INDEX idx_bath_records_id ON bath_records(id)").await?;
            Ok(())
        })
    })
    .await;

    let rows = server
        .client
        .query(
            "SELECT array_agg(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid",
            &[],
        )
        .await
        .expect("aggregate over pg_index should succeed");
    assert_eq!(rows.len(), 1, "aggregate should return one row");
    assert_eq!(rows[0].len(), 1, "aggregate should return one column");

    let dbx_rows = server
        .client
        .simple_query(DBEAVER_INDEX_QUERY)
        .await
        .expect("DBeaver index-list template should still be supported");
    let row = dbx_rows
        .iter()
        .find_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .expect("DBeaver template should return the table's index");
    assert_eq!(row.get(0), Some("idx_bath_records_id"));
    assert_eq!(row.len(), 9, "DBeaver template should return nine columns");

    server.abort();
}
