mod common;
use common::setup_test_server_with_init;

#[tokio::test]
async fn test_obj_and_col_description_use_canonical_comment_oids() {
    let server = setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)").await?;
            db.execute("COMMENT ON TABLE users IS 'user table comment'").await?;
            db.execute("COMMENT ON COLUMN users.name IS 'name column comment'").await?;
            Ok(())
        })
    }).await;

    let rows = server.client.query(
        "SELECT c.relname, obj_description(c.oid, 'pg_class') \
         FROM pg_class c WHERE c.relname = 'users'",
        &[],
    ).await.expect("obj_description variable query should succeed");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "users");
    assert_eq!(
        rows[0].get::<_, Option<String>>(1).as_deref(),
        Some("user table comment")
    );

    let one_arg = server.client.query(
        "SELECT obj_description(c.oid) FROM pg_class c WHERE c.relname = 'users'",
        &[],
    ).await.expect("one-arg obj_description should succeed");
    assert_eq!(
        one_arg[0].get::<_, Option<String>>(0).as_deref(),
        Some("user table comment")
    );

    let cols = server.client.query(
        "SELECT a.attname, col_description(a.attrelid, a.attnum) \
         FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
         WHERE c.relname = 'users' ORDER BY a.attnum",
        &[],
    ).await.expect("col_description variable query should succeed");
    assert_eq!(cols.len(), 2);
    assert_eq!(cols[0].get::<_, Option<String>>(1), None);
    assert_eq!(
        cols[1].get::<_, Option<String>>(1).as_deref(),
        Some("name column comment")
    );

    server.client.execute("COMMENT ON TABLE users IS 'owner''s table'", &[]).await.unwrap();
    let apostrophe = server.client.query(
        "SELECT obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.relname = 'users'",
        &[],
    ).await.unwrap();
    assert_eq!(
        apostrophe[0].get::<_, Option<String>>(0).as_deref(),
        Some("owner's table")
    );

    server.client.execute("COMMENT ON TABLE users IS 'updated via extended'", &[]).await.unwrap();
    let updated = server.client.query(
        "SELECT obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.relname = 'users'",
        &[],
    ).await.unwrap();
    assert_eq!(
        updated[0].get::<_, Option<String>>(0).as_deref(),
        Some("updated via extended")
    );

    server.client.simple_query("COMMENT ON TABLE users IS 'updated via simple'").await.unwrap();
    let updated = server.client.query(
        "SELECT obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.relname = 'users'",
        &[],
    ).await.unwrap();
    assert_eq!(
        updated[0].get::<_, Option<String>>(0).as_deref(),
        Some("updated via simple")
    );

    server.client
        .execute("COMMENT ON FUNCTION length(text) IS 'length function comment'", &[])
        .await
        .unwrap();
    let funcs = server.client.query(
        "SELECT p.proname, obj_description(p.oid, 'pg_proc') \
         FROM pg_proc p WHERE p.proname = 'length'",
        &[],
    ).await.unwrap();
    assert_eq!(funcs.len(), 1);
    assert_eq!(funcs[0].get::<_, String>(0), "length");
    assert_eq!(
        funcs[0].get::<_, Option<String>>(1).as_deref(),
        Some("length function comment")
    );

    server.client
        .execute("COMMENT ON FUNCTION LENGTH(text) IS 'uppercase function comment'", &[])
        .await
        .unwrap();
    let upper = server.client.query(
        "SELECT obj_description(p.oid, 'pg_proc') FROM pg_proc p WHERE p.proname = 'length'",
        &[],
    ).await.unwrap();
    assert_eq!(
        upper[0].get::<_, Option<String>>(0).as_deref(),
        Some("uppercase function comment")
    );

    server.client.simple_query("COMMENT ON TABLE users IS 'first; second'").await.unwrap();
    let with_semicolon = server.client.query(
        "SELECT obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.relname = 'users'",
        &[],
    ).await.unwrap();
    assert_eq!(
        with_semicolon[0].get::<_, Option<String>>(0).as_deref(),
        Some("first; second")
    );

    server.client.execute("COMMENT ON TABLE users IS 'date(foo)'", &[]).await.unwrap();
    let date_literal = server.client.query(
        "SELECT obj_description(c.oid, 'pg_class') FROM pg_class c WHERE c.relname = 'users'",
        &[],
    ).await.unwrap();
    assert_eq!(
        date_literal[0].get::<_, Option<String>>(0).as_deref(),
        Some("date(foo)")
    );
}
