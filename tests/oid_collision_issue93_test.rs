mod common;
use common::setup_test_server_with_init;
use pgsqlite::functions::register_all_functions;
use pgsqlite::migration::{MigrationAction, MigrationRunner, MIGRATIONS};
use pgsqlite::utils::{generate_oid, generate_table_oid};
use rusqlite::Connection;
use tempfile::TempDir;

#[tokio::test]
async fn test_colliding_table_names_have_distinct_oids_and_columns() {
    let server = setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, only_orders TEXT)").await?;
            db.execute("CREATE TABLE orderz (id INTEGER PRIMARY KEY, only_orderz TEXT)").await?;
            db.execute("CREATE INDEX idx_orders_only ON orders(only_orders)").await?;
            db.execute("CREATE TABLE costarring (id INTEGER PRIMARY KEY, only_costarring TEXT)").await?;
            db.execute("CREATE TABLE liquid (id INTEGER PRIMARY KEY, only_liquid TEXT)").await?;
            db.execute("CREATE TABLE Parent (id INTEGER PRIMARY KEY)").await?;
            db.execute("CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))").await?;
            db.execute("CREATE TABLE rename_old (id INTEGER PRIMARY KEY, val TEXT DEFAULT 'x')").await?;
            db.execute("COMMENT ON TABLE rename_old IS 'kept through rename'").await?;
            db.execute("ALTER TABLE rename_old RENAME TO rename_new").await?;
            db.execute("CREATE TABLE fk_child (id INTEGER PRIMARY KEY, target_id INTEGER REFERENCES future_target(id))").await?;
            db.execute("CREATE TABLE source_table (id INTEGER PRIMARY KEY)").await?;
            db.execute("ALTER TABLE source_table RENAME TO future_target").await?;
            db.execute("CREATE TABLE dropped_old (id INTEGER PRIMARY KEY, val TEXT DEFAULT 'x')").await?;
            db.execute("COMMENT ON TABLE dropped_old IS 'stale dropped comment'").await?;
            db.execute("DROP TABLE dropped_old").await?;
            db.execute("CREATE TABLE rename_source (id INTEGER PRIMARY KEY, val TEXT DEFAULT 'y')").await?;
            db.execute("COMMENT ON TABLE rename_source IS 'source comment'").await?;
            db.execute("ALTER TABLE rename_source RENAME TO dropped_old").await?;
            db.execute("CREATE TABLE drop_parent (id INTEGER PRIMARY KEY)").await?;
            db.execute("CREATE TABLE drop_child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES drop_parent(id))").await?;
            db.execute("DROP TABLE drop_parent").await?;
            db.execute("CREATE TABLE drop_parent (id INTEGER PRIMARY KEY)").await?;
            db.execute("CREATE TABLE reserved_parent (id INTEGER PRIMARY KEY)").await?;
            db.execute("CREATE TABLE reserved_child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES reserved_parent(id))").await?;
            db.execute("DROP TABLE reserved_parent").await?;
            Ok(())
        })
    }).await;

    let rows = server.client.query(
        "SELECT relname, CAST(oid AS TEXT) FROM pg_class WHERE relname IN ('orders', 'orderz') ORDER BY relname",
        &[],
    ).await.unwrap();
    assert_eq!(rows.len(), 2);
    let orders_oid: String = rows[0].get(1);
    let orderz_oid: String = rows[1].get(1);
    assert_ne!(orders_oid, orderz_oid, "colliding names must get distinct OIDs");

    let cols = server.client.query(
        "SELECT c.relname, a.attname FROM pg_class c \
         JOIN pg_attribute a ON a.attrelid = c.oid \
         WHERE c.relname IN ('orders', 'orderz') ORDER BY c.relname, a.attnum",
        &[],
    ).await.unwrap();
    let mut orders_cols = Vec::new();
    let mut orderz_cols = Vec::new();
    for row in cols {
        let relname: String = row.get(0);
        let attname: String = row.get(1);
        if relname == "orders" { orders_cols.push(attname); } else { orderz_cols.push(attname); }
    }
    assert!(orders_cols.iter().any(|c| c == "only_orders"));
    assert!(!orders_cols.iter().any(|c| c == "only_orderz"));
    assert!(orderz_cols.iter().any(|c| c == "only_orderz"));
    assert!(!orderz_cols.iter().any(|c| c == "only_orders"));

    let constraints = server.client.query(
        "SELECT c.relname, con.conname FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_constraint con ON con.conrelid = c.oid \
         WHERE c.relname IN ('orders', 'orderz') ORDER BY c.relname, con.conname",
        &[],
    ).await.unwrap();
    assert_eq!(constraints.len(), 2);
    assert_eq!(constraints[0].get::<_, String>(0), "orders");
    assert_eq!(constraints[0].get::<_, String>(1), "orders_pkey");
    assert_eq!(constraints[1].get::<_, String>(0), "orderz");
    assert_eq!(constraints[1].get::<_, String>(1), "orderz_pkey");

    let collision_rows = server.client.query(
        "SELECT c.relname, CAST(c.oid AS TEXT), a.attname FROM pg_class c \
         JOIN pg_attribute a ON a.attrelid = c.oid \
         WHERE c.relname IN ('costarring', 'liquid') ORDER BY c.relname, a.attnum",
        &[],
    ).await.unwrap();
    assert_eq!(collision_rows.len(), 4);
    assert_ne!(collision_rows[0].get::<_, String>(1), collision_rows[2].get::<_, String>(1));
    assert_eq!(collision_rows.iter().filter(|r| r.get::<_, String>(2) == "only_costarring").count(), 1);
    assert_eq!(collision_rows.iter().filter(|r| r.get::<_, String>(2) == "only_liquid").count(), 1);

    let case_rows = server.client.query(
        "SELECT c.relname FROM pg_class c WHERE c.oid = to_regclass('parent')",
        &[],
    ).await.unwrap();
    assert_eq!(case_rows.len(), 1);
    assert_eq!(case_rows[0].get::<_, String>(0), "Parent");

    let case_reg = server.client.query(
        "SELECT c.relname FROM pg_class c WHERE c.oid = regclass('parent')",
        &[],
    ).await.unwrap();
    assert_eq!(case_reg.len(), 1);
    assert_eq!(case_reg[0].get::<_, String>(0), "Parent");

    let fk_rows = server.client.query(
        "SELECT p.relname FROM pg_class p JOIN pg_constraint con ON con.confrelid = p.oid \
         WHERE p.relname = 'Parent'",
        &[],
    ).await.unwrap();
    assert!(!fk_rows.is_empty(), "FK confrelid must resolve the mixed-case parent table");

    let renamed_rows = server.client.query(
        "SELECT p.relname, CAST(p.oid AS TEXT), d.adrelid, c.comment_text \
         FROM pg_class p \
         LEFT JOIN pg_attrdef d ON d.adrelid = p.oid \
         LEFT JOIN __pgsqlite_comments c ON c.object_oid = CAST(p.oid AS INTEGER) \
           AND c.catalog_name = 'pg_class' AND c.subobject_id = 0 \
         WHERE p.relname IN ('rename_old', 'rename_new')",
        &[],
    ).await.unwrap();
    assert!(!renamed_rows.is_empty(), "renamed table should remain visible");
    assert_eq!(renamed_rows[0].get::<_, String>(0), "rename_new");
    assert!(renamed_rows.iter().all(|r| r.get::<_, Option<String>>(1).is_some()));
    assert!(renamed_rows.iter().any(|r| r.get::<_, Option<String>>(3).as_deref() == Some("kept through rename")));

    let placeholder_fk_rows = server.client.query(
        "SELECT p.relname FROM pg_class p JOIN pg_constraint con ON con.confrelid = p.oid \
         WHERE p.relname = 'future_target'",
        &[],
    ).await.unwrap();
    assert!(!placeholder_fk_rows.is_empty(),
        "FK confrelid must follow a table renamed onto a previously referenced placeholder");

    server.client.execute("CREATE TABLE proto_renamed (id INTEGER PRIMARY KEY)", &[]).await.unwrap();
    let before: String = server.client.query(
        "SELECT CAST(oid AS TEXT) FROM pg_class WHERE relname = 'proto_renamed'", &[],
    ).await.unwrap()[0].get(0);
    server.client.execute("ALTER TABLE proto_renamed RENAME TO proto_renamed_2", &[]).await.unwrap();
    let after: String = server.client.query(
        "SELECT CAST(oid AS TEXT) FROM pg_class WHERE relname = 'proto_renamed_2'", &[],
    ).await.unwrap()[0].get(0);
    assert_eq!(before, after, "prepared DDL rename must keep the registered OID");

    let dropped_reuse = server.client.query(
        "SELECT p.relname, c.comment_text FROM pg_class p \
         LEFT JOIN __pgsqlite_comments c ON c.object_oid = CAST(p.oid AS INTEGER) \
           AND c.catalog_name = 'pg_class' AND c.subobject_id = 0 \
         WHERE p.relname = 'dropped_old'",
        &[],
    ).await.unwrap();
    assert_eq!(dropped_reuse.len(), 1);
    assert_eq!(dropped_reuse[0].get::<_, Option<String>>(1).as_deref(), Some("source comment"));

    let recreated_fk = server.client.query(
        "SELECT p.relname FROM pg_class p JOIN pg_constraint con ON con.confrelid = p.oid \
         WHERE p.relname = 'drop_parent'",
        &[],
    ).await.unwrap();
    assert!(!recreated_fk.is_empty(), "child FK must remain after dropping and recreating its parent");

    let reserved: i64 = server.client.query(
        "SELECT COUNT(*) FROM __pgsqlite_relation_oids WHERE name = 'reserved_parent'", &[],
    ).await.unwrap()[0].get(0);
    assert_eq!(reserved, 1, "dropped referenced parent OID must stay reserved");

    let reg = server.client.query(
        "SELECT relname FROM pg_class WHERE oid = to_regclass('orders')",
        &[],
    ).await.unwrap();
    assert_eq!(reg.len(), 1);
    assert_eq!(reg[0].get::<_, String>(0), "orders");

    let stats = server.client.query(
        "SELECT relname FROM pg_stat_user_tables \
         WHERE CAST(relid AS TEXT) = (SELECT CAST(oid AS TEXT) FROM pg_class WHERE relname = 'orders')",
        &[],
    ).await.unwrap();
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].get::<_, String>(0), "orders");

}

#[test]
fn test_v32_migration_rewrites_colliding_persisted_oids() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("v32.db");
    let conn = Connection::open(&path).unwrap();
    let mut runner = MigrationRunner::new(conn);
    runner.run_pending_migrations().unwrap();
    let conn = runner.into_connection();
    register_all_functions(&conn).unwrap();

    conn.execute_batch(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, only_orders TEXT DEFAULT 'x');\
         CREATE TABLE orderz (id INTEGER PRIMARY KEY, only_orderz TEXT);\
         CREATE TABLE items (id INTEGER PRIMARY KEY, order_id INTEGER REFERENCES orders(id));\
         CREATE INDEX idx_orders_only ON orders(only_orders);\
         CREATE TABLE \"weird table\" (id INTEGER PRIMARY KEY, val TEXT);\
         CREATE INDEX \"idx order\" ON \"weird table\"(val);\
         CREATE TABLE MiXeDcAsElOnGnAmE (id INTEGER PRIMARY KEY);",
    ).unwrap();

    // Simulate the pre-v32 persisted catalog: both colliding names share 166426.
    let legacy_orders_comment_oid = {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut h = DefaultHasher::new();
        "orders".hash(&mut h);
        ((h.finish() & 0x7FFFFFFF) % 1_000_000 + 16_384) as i64
    };
    conn.execute_batch(
        "INSERT INTO pg_constraint (oid, conname, contype, conrelid, consrc) VALUES \
           ('9191', 'orders_pkey', 'p', '166426', 'PRIMARY KEY'), \
           ('9192', 'orderz_pkey', 'p', '166426', 'PRIMARY KEY'), \
           ('9193', 'items_order_id_fkey', 'f', '9999', 'FOREIGN KEY REFERENCES orders(id)'); \
         INSERT INTO pg_attrdef (oid, adrelid, adnum, adsrc) VALUES ('8888', '166426', 2, '''x'''); \
         INSERT INTO pg_index (indexrelid, indrelid, indnatts, indnkeyatts) VALUES ('7777', '166426', 1, 1); \
         INSERT INTO pg_depend (classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype) \
           VALUES ('1259', '6666', 0, '1259', '166426', 1, 'a');",
    ).unwrap();
    let legacy_function_comment_oid = {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut h = DefaultHasher::new();
        "function_calculate_age".hash(&mut h);
        ((h.finish() & 0x7FFFFFFF) % 1_000_000 + 16_384) as i64
    };
    let legacy_mixed_case_comment_oid = {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut h = DefaultHasher::new();
        "mIxEdCaSeLoNgNaMe".hash(&mut h);
        ((h.finish() & 0x7FFFFFFF) % 1_000_000 + 16_384) as i64
    };
    conn.execute(
        "INSERT INTO __pgsqlite_comments (object_oid, catalog_name, subobject_id, comment_text) \
         VALUES (?1, 'pg_class', 0, 'orders table'), (?1, 'pg_class', 2, 'only_orders column'), \
                (?2, 'pg_proc', 0, 'legacy function'), \
                (?3, 'pg_class', 0, 'mixed case legacy comment')",
        [legacy_orders_comment_oid, legacy_function_comment_oid, legacy_mixed_case_comment_oid],
    ).unwrap();

    let migration = MIGRATIONS.get(&32).expect("v32 migration must exist");
    let MigrationAction::Function(f) = &migration.up else {
        panic!("v32 migration should be a function");
    };
    f(&conn).unwrap();

    let orders_oid = generate_table_oid("orders").to_string();
    let orderz_oid = generate_table_oid("orderz").to_string();
    assert_ne!(orders_oid, orderz_oid);

    let legacy_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM pg_constraint WHERE conrelid = '166426'", [], |r| r.get(0),
    ).unwrap();
    assert_eq!(legacy_count, 0, "legacy colliding conrelid must be rewritten");

    let orders_con: String = conn.query_row(
        "SELECT conrelid FROM pg_constraint WHERE conname = 'orders_pkey'", [], |r| r.get(0),
    ).unwrap();
    let orderz_con: String = conn.query_row(
        "SELECT conrelid FROM pg_constraint WHERE conname = 'orderz_pkey'", [], |r| r.get(0),
    ).unwrap();
    assert_eq!(orders_con, orders_oid);
    assert_eq!(orderz_con, orderz_oid);

    let fk_confrelid: String = conn.query_row(
        "SELECT confrelid FROM pg_constraint WHERE contype = 'f' AND conrelid = ?1",
        [&generate_table_oid("items").to_string()], |r| r.get(0),
    ).unwrap();
    assert_eq!(fk_confrelid, orders_oid);

    let adrelid: String = conn.query_row(
        "SELECT adrelid FROM pg_attrdef WHERE adnum = 2", [], |r| r.get(0),
    ).unwrap();
    assert_eq!(adrelid, orders_oid);

    let expected_index_oid = generate_table_oid("idx_orders_only").to_string();
    let (indexrelid, indrelid): (String, String) = conn.query_row(
        "SELECT indexrelid, indrelid FROM pg_index WHERE indexrelid = ?1",
        [&expected_index_oid], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(indexrelid, expected_index_oid);
    assert_eq!(indrelid, orders_oid);

    let weird_index_oid = generate_table_oid("idx order").to_string();
    let weird_index_count: i64 = conn.query_row(
        "SELECT COUNT(*) FROM pg_index WHERE indexrelid = ?1",
        [&weird_index_oid], |r| r.get(0),
    ).unwrap();
    assert_eq!(weird_index_count, 1, "quoted index names must survive catalog rebuild");

    let (objid, refobjid): (String, String) = conn.query_row(
        "SELECT objid, refobjid FROM pg_depend WHERE refobjid = ?1",
        [&orders_oid], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(refobjid, orders_oid);
    assert_eq!(objid, (generate_oid("orders_id_seq") + 50_000).to_string());

    let pg_class_oid: String = conn.query_row(
        "SELECT oid FROM pg_class WHERE relname = 'orders'", [], |r| r.get(0),
    ).unwrap();
    assert_eq!(pg_class_oid, orders_oid);
    let attrelid: String = conn.query_row(
        "SELECT attrelid FROM pg_attribute WHERE attname = 'only_orders'", [], |r| r.get(0),
    ).unwrap();
    assert_eq!(attrelid, orders_oid);
    let relid: String = conn.query_row(
        "SELECT relid FROM pg_stat_user_tables WHERE relname = 'orders'", [], |r| r.get(0),
    ).unwrap();
    assert_eq!(relid, orders_oid);

    let table_comment: String = conn.query_row(
        "SELECT comment_text FROM __pgsqlite_comments \
         WHERE object_oid = ?1 AND catalog_name = 'pg_class' AND subobject_id = 0",
        [&orders_oid], |r| r.get(0),
    ).unwrap();
    let column_comment: String = conn.query_row(
        "SELECT comment_text FROM __pgsqlite_comments \
         WHERE object_oid = ?1 AND catalog_name = 'pg_class' AND subobject_id = 2",
        [&orders_oid], |r| r.get(0),
    ).unwrap();
    assert_eq!(table_comment, "orders table");
    assert_eq!(column_comment, "only_orders column");

    let function_comment_oid: i64 = conn.query_row(
        "SELECT object_oid FROM __pgsqlite_comments \
         WHERE catalog_name = 'pg_proc' AND subobject_id = 0 AND comment_text = 'legacy function'",
        [], |r| r.get(0),
    ).unwrap();
    assert_eq!(function_comment_oid, legacy_function_comment_oid);

    let mixed_case_comment_oid: i64 = conn.query_row(
        "SELECT object_oid FROM __pgsqlite_comments \
         WHERE catalog_name = 'pg_class' AND subobject_id = 0 AND comment_text = 'mixed case legacy comment'",
        [], |r| r.get(0),
    ).unwrap();
    assert_eq!(mixed_case_comment_oid, generate_table_oid("MiXeDcAsElOnGnAmE") as i64);
}
