mod common;
use common::setup_test_server_with_init;

#[tokio::test]
async fn test_pg_attribute_count_star() {
    let server = setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE t1 (a INTEGER, b TEXT)").await?;
            db.execute("CREATE TABLE t2 (c INTEGER)").await?;
            Ok(())
        })
    }).await;

    let rows = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't1')",
        &[],
    ).await.expect("count query should succeed");
    assert_eq!(rows.len(), 1, "COUNT(*) must return one row");
    assert_eq!(rows[0].len(), 1, "COUNT(*) must return one column");
    assert_eq!(rows[0].get::<_, i64>(0), 2);

    let all = server.client.query("SELECT COUNT(*) FROM pg_attribute", &[])
        .await.expect("unfiltered count query should succeed");
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].len(), 1);
    assert!(all[0].get::<_, i64>(0) > 0);

    let aliased_stmt = server.client
        .prepare("SELECT COUNT(*) AS total FROM pg_attribute")
        .await.expect("aliased count prepare should succeed");
    assert_eq!(aliased_stmt.columns()[0].name(), "total");
    let aliased = server.client.query("SELECT COUNT(*) AS total FROM pg_attribute", &[])
        .await.expect("aliased count query should succeed");
    assert_eq!(aliased.len(), 1);
    assert_eq!(aliased[0].get::<_, i64>(0), all[0].get::<_, i64>(0));
}
