mod common;
use common::setup_test_server_with_init;

async fn setup() -> common::TestServer {
    setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)").await?;
            db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER)").await?;
            db.execute("CREATE TABLE empty_table (id INTEGER)").await?;
            db.execute("CREATE TABLE defaults_table (id INTEGER PRIMARY KEY, val TEXT DEFAULT 'x')").await?;
            Ok(())
        })
    }).await
}

#[tokio::test]
async fn test_catalog_join_with_pg_get_constraintdef_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, pg_get_constraintdef(con.oid) \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         WHERE c.relname = 'customers' ORDER BY c.relname",
        &[],
    ).await.expect("catalog join with pg_get_constraintdef should succeed");

    assert!(!rows.is_empty(), "expected customers constraint row");
    for row in &rows {
        assert_eq!(row.get::<_, String>(0), "customers");
    }
}

#[tokio::test]
async fn test_catalog_join_with_namespace_and_constraintdef_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, pg_get_constraintdef(con.oid) \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'public' AND c.relname = 'customers'",
        &[],
    ).await.expect("catalog join with pg_namespace + system function should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "customers");
}

#[tokio::test]
async fn test_catalog_join_with_pg_attrdef_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT a.attname, format_type(a.atttypid, -1) \
         FROM pg_attribute a JOIN pg_attrdef d \
           ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
         WHERE a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("pg_attribute JOIN pg_attrdef with format_type should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "val");
}

#[tokio::test]
async fn test_catalog_join_with_format_type_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, format_type(a.atttypid, -1) \
         FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid \
         WHERE c.relname = 'customers' ORDER BY a.attnum",
        &[],
    ).await.expect("catalog join with format_type should succeed");

    assert_eq!(rows.len(), 2, "customers has two columns");
    for row in &rows {
        assert_eq!(row.get::<_, String>(0), "customers");
    }
}

#[tokio::test]
async fn test_catalog_join_with_pg_table_is_visible_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, con.conname \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         WHERE pg_table_is_visible(c.oid) AND c.relname = 'customers'",
        &[],
    ).await.expect("catalog join with pg_table_is_visible should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "customers");
    assert_eq!(rows[0].get::<_, String>(1), "customers_pkey");

    let empty = server.client.query(
        "SELECT c.relname, con.conname \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         WHERE pg_table_is_visible(c.oid) AND c.relname = 'empty_table'",
        &[],
    ).await.expect("join for constraint-less table should succeed");
    assert!(empty.is_empty(), "table with no constraints must not produce a constraint row");
}
