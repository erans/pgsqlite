mod common;
use common::setup_test_server_with_init;

#[tokio::test]
async fn test_pg_attribute_count_star() {
    let server = setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE t1 (a INTEGER PRIMARY KEY, b TEXT NOT NULL DEFAULT 'x')").await?;
            db.execute("CREATE TABLE t2 (c INTEGER)").await?;
            db.execute("CREATE TABLE t3 (big BIGINT, flag BOOLEAN, span INTERVAL, note TEXT, bits BIT(8), net INET)").await?;
            Ok(())
        })
    }).await;

    server.client.simple_query("CREATE TYPE mood AS ENUM ('happy', 'sad')").await.unwrap();
    server.client.simple_query("CREATE TABLE t4 (m mood)").await.unwrap();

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

    let and_count = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't1') AND attname = 'a'",
        &[],
    ).await.expect("AND count query should succeed");
    assert_eq!(and_count[0].get::<_, i64>(0), 1);

    let or_count = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't1') \
            OR attrelid = (SELECT oid FROM pg_class WHERE relname = 't2')",
        &[],
    ).await.expect("OR count query should succeed");
    assert_eq!(or_count[0].get::<_, i64>(0), 3);

    let grouped = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute GROUP BY attrelid",
        &[],
    ).await.expect("GROUP BY COUNT query should fall back to SQLite view");
    assert!(grouped.len() > 1);
    assert_eq!(grouped[0].len(), 1);

    let wrapped = server.client.query("SELECT COALESCE(COUNT(*), 0) FROM pg_attribute", &[])
        .await.expect("wrapped aggregate should fall back to SQLite view");
    assert_eq!(wrapped.len(), 1);
    assert_eq!(
        wrapped[0].get::<_, String>(0).parse::<i64>().unwrap(),
        all[0].get::<_, i64>(0)
    );

    let offset = server.client.query("SELECT COUNT(*) FROM pg_attribute OFFSET 1", &[])
        .await.expect("OFFSET count query should fall back to SQLite view");
    assert!(offset.is_empty());

    let not_equal = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid <> (SELECT oid FROM pg_class WHERE relname = 't1')",
        &[],
    ).await.expect("not-equal predicate count should succeed");
    assert_eq!(
        not_equal[0].get::<_, i64>(0),
        all[0].get::<_, i64>(0) - 2
    );

    let typmod_count = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute WHERE atttypmod = -1 AND attlen = 4",
        &[],
    ).await.expect("atttypmod/attlen predicate count should succeed");
    assert!(typmod_count[0].get::<_, i64>(0) > 0);

    let not_null_count = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't1') AND attnotnull = 't'",
        &[],
    ).await.expect("bare boolean predicate should work in SQLite view");
    assert_eq!(not_null_count[0].get::<_, i64>(0), 2);

    let type_oids = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't3') \
           AND atttypid = 20",
        &[],
    ).await.expect("pg type OID predicate should work in SQLite view");
    assert_eq!(type_oids[0].get::<_, i64>(0), 1);

    let null_counts = server.client.query(
        "SELECT COUNT(attacl), COUNT(*) FROM pg_attribute",
        &[],
    ).await.expect("nullable metadata aggregate should work");
    assert_eq!(null_counts[0].get::<_, i64>(0), 0);
    assert_eq!(null_counts[0].get::<_, i64>(1), all[0].get::<_, i64>(0));

    let enum_count = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't4') \
           AND atttypid = (SELECT oid FROM pg_type WHERE typname = 'mood')",
        &[],
    ).await.expect("enum atttypid predicate should work in SQLite view");
    assert_eq!(enum_count[0].get::<_, i64>(0), 1);

    let coll = server.client.query(
        "SELECT CAST(attcollation AS TEXT), COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't1') \
         GROUP BY attcollation",
        &[],
    ).await.expect("collation aggregate should work");
    assert_eq!(coll.len(), 1);
    assert_eq!(coll[0].get::<_, String>(0), "0");

    let t1_oid: String = server.client.query(
        "SELECT CAST(oid AS TEXT) FROM pg_class WHERE relname = 't1'",
        &[],
    ).await.unwrap()[0].get(0);
    let literal_oid_rows = server.client.query(
        &format!("SELECT attname FROM pg_attribute WHERE attrelid = '{t1_oid}' ORDER BY attnum"),
        &[],
    ).await.expect("literal OID attrelid query should succeed");
    let literal_names: Vec<String> = literal_oid_rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(literal_names, vec!["a", "b"]);

    let interval_len = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't3') AND attlen = 16",
        &[],
    ).await.expect("interval attlen predicate should succeed");
    assert_eq!(interval_len[0].get::<_, i64>(0), 1);

    let bit_typmod = server.client.query(
        "SELECT COUNT(*) FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't3') \
           AND attname = 'bits' AND atttypmod = 8",
        &[],
    ).await.expect("bit typmod predicate should succeed");
    assert_eq!(bit_typmod[0].get::<_, i64>(0), 1);

    let distinct = server.client.query(
        "SELECT DISTINCT attlen FROM pg_attribute ORDER BY attlen",
        &[],
    ).await.expect("DISTINCT query should fall back to SQLite view");
    let lens: Vec<i16> = distinct.iter().map(|r| r.get(0)).collect();
    let mut unique_lens = lens.clone();
    unique_lens.dedup();
    assert_eq!(lens, unique_lens);

    let net_layout = server.client.query(
        "SELECT attlen, attstorage, attbyval FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't3') AND attname = 'net'",
        &[],
    ).await.expect("network type layout query should succeed");
    assert_eq!(net_layout[0].get::<_, i16>(0), -1);
    assert_eq!(net_layout[0].get::<_, String>(1), "x");
    assert!(!net_layout[0].get::<_, bool>(2));

    let layout = server.client.query(
        "SELECT attstorage, attalign, attbyval FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't3') AND attname = 'note'",
        &[],
    ).await.expect("layout query should succeed");
    assert_eq!(layout[0].get::<_, String>(0), "x");
    assert_eq!(layout[0].get::<_, String>(1), "i");
    assert!(!layout[0].get::<_, bool>(2));

    let adsrc = server.client.query(
        "SELECT adsrc FROM pg_attribute \
         WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 't1') AND attname = 'b'",
        &[],
    ).await.expect("adsrc query should succeed");
    assert_eq!(adsrc.len(), 1);
    assert!(adsrc[0].get::<_, Option<String>>(0).unwrap_or_default().contains('x'));

    let json_agg = server.client.query(
        "SELECT json_object_agg(attname, attnum) FROM pg_attribute",
        &[],
    ).await.expect("json_object_agg should fall back to SQLite view");
    assert_eq!(json_agg.len(), 1);

    let aliased_stmt = server.client
        .prepare("SELECT COUNT(*) AS total FROM pg_attribute")
        .await.expect("aliased count prepare should succeed");
    assert_eq!(aliased_stmt.columns()[0].name(), "total");
    let aliased = server.client.query("SELECT COUNT(*) AS total FROM pg_attribute", &[])
        .await.expect("aliased count query should succeed");
    assert_eq!(aliased.len(), 1);
    assert_eq!(aliased[0].get::<_, i64>(0), all[0].get::<_, i64>(0));
}
