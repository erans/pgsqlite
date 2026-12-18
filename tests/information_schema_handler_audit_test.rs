mod common;
use common::setup_test_server_with_init;

async fn setup_audit_server() -> common::TestServer {
    setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email VARCHAR(100) UNIQUE)")
                .await?;
            db.execute(
                "CREATE TABLE orders (
                    id INTEGER PRIMARY KEY,
                    user_id INTEGER REFERENCES users(id),
                    amount DECIMAL(10,2)
                )",
            )
            .await?;
            db.execute("CREATE VIEW order_view AS SELECT id, amount FROM orders")
                .await?;
            db.execute(
                "CREATE TABLE composite (a INTEGER, b INTEGER, c INTEGER, PRIMARY KEY (c, b))",
            )
            .await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn schemata_views_honor_order_by_aggregates_and_predicates() {
    let server = setup_audit_server().await;
    let client = &server.client;

    let rows = client
        .query(
            "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name",
            &[],
        )
        .await
        .unwrap();
    let names: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(names, vec!["information_schema", "pg_catalog", "public"]);

    let count = client
        .query("SELECT count(*) FROM information_schema.schemata", &[])
        .await
        .unwrap();
    assert_eq!(count[0].get::<_, i64>(0), 3);

    let filtered = client
        .query(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name = 'public'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].get::<_, String>(0), "public");

    let distinct = client
        .query("SELECT DISTINCT schema_name FROM information_schema.schemata", &[])
        .await
        .unwrap();
    assert_eq!(distinct.len(), 3);

    let star = client
        .query("SELECT * FROM information_schema.schemata LIMIT 1", &[])
        .await
        .expect("SELECT * from schemata must describe cleanly");
    assert_eq!(star[0].len(), 7);
}

#[tokio::test]
async fn constraint_views_honor_order_by_aggregates_and_predicates() {
    let server = setup_audit_server().await;
    let client = &server.client;

    let constraints = client
        .query(
            "SELECT constraint_name FROM information_schema.table_constraints \
             WHERE table_name IN ('users', 'orders') ORDER BY constraint_name",
            &[],
        )
        .await
        .unwrap();
    let names: Vec<String> = constraints.iter().map(|r| r.get(0)).collect();
    assert_eq!(
        names,
        vec![
            "orders_pkey",
            "orders_user_id_fkey",
            "users_email_key",
            "users_pkey",
        ]
    );
    let count = client
        .query(
            "SELECT count(*) FROM information_schema.table_constraints \
             WHERE table_name IN ('users', 'orders')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(count[0].get::<_, i64>(0), 4);
    let filtered = client
        .query(
            "SELECT constraint_name FROM information_schema.table_constraints WHERE table_name = 'orders' ORDER BY constraint_name",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(filtered.len(), 2);
    let types = client
        .query(
            "SELECT DISTINCT constraint_type FROM information_schema.table_constraints \
             WHERE table_name IN ('users', 'orders')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(types.len(), 3);
    let star = client
        .query(
            "SELECT * FROM information_schema.table_constraints WHERE table_name = 'users' LIMIT 1",
            &[],
        )
        .await
        .expect("SELECT * from table_constraints must describe cleanly");
    assert_eq!(star[0].len(), 11);

    let key_usage = client
        .query(
            "SELECT constraint_name, column_name FROM information_schema.key_column_usage \
             WHERE table_name IN ('users', 'orders') ORDER BY constraint_name",
            &[],
        )
        .await
        .unwrap();
    let key_rows: Vec<(String, String)> = key_usage
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        key_rows,
        vec![
            ("orders_pkey".to_string(), "id".to_string()),
            ("orders_user_id_fkey".to_string(), "user_id".to_string()),
            ("users_email_key".to_string(), "email".to_string()),
            ("users_pkey".to_string(), "id".to_string()),
        ]
    );
    let key_count = client
        .query(
            "SELECT count(*) FROM information_schema.key_column_usage \
             WHERE table_name IN ('users', 'orders')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(key_count[0].get::<_, i64>(0), 4);
    let key_filter = client
        .query(
            "SELECT constraint_name FROM information_schema.key_column_usage WHERE table_name = 'orders'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(key_filter.len(), 2);
    let key_distinct = client
        .query(
            "SELECT DISTINCT table_name FROM information_schema.key_column_usage \
             WHERE table_name IN ('users', 'orders')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(key_distinct.len(), 2);
    let key_star = client
        .query(
            "SELECT * FROM information_schema.key_column_usage WHERE table_name = 'users' LIMIT 1",
            &[],
        )
        .await
        .expect("SELECT * from key_column_usage must describe cleanly");
    assert_eq!(key_star[0].len(), 9);

    let composite = client
        .query(
            "SELECT column_name, ordinal_position FROM information_schema.key_column_usage \
             WHERE table_name = 'composite' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("composite primary key positions should resolve");
    let composite_rows: Vec<(String, i32)> = composite
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        composite_rows,
        vec![("c".to_string(), 1), ("b".to_string(), 2)]
    );

    let referential = client
        .query(
            "SELECT constraint_name, unique_constraint_name FROM information_schema.referential_constraints ORDER BY constraint_name",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(referential.len(), 1);
    assert_eq!(referential[0].get::<_, String>(0), "orders_user_id_fkey");
    assert_eq!(referential[0].get::<_, String>(1), "users_pkey");
    let ref_count = client
        .query("SELECT count(*) FROM information_schema.referential_constraints", &[])
        .await
        .unwrap();
    assert_eq!(ref_count[0].get::<_, i64>(0), 1);
    let ref_filter = client
        .query(
            "SELECT constraint_name FROM information_schema.referential_constraints \
             WHERE constraint_name LIKE '%user_id%'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(ref_filter.len(), 1);
    let rules = client
        .query("SELECT DISTINCT update_rule FROM information_schema.referential_constraints", &[])
        .await
        .unwrap();
    assert_eq!(rules.len(), 1);
    let ref_star = client
        .query(
            "SELECT * FROM information_schema.referential_constraints LIMIT 1",
            &[],
        )
        .await
        .expect("SELECT * from referential_constraints must describe cleanly");
    assert_eq!(ref_star[0].len(), 9);
}

#[tokio::test]
async fn routines_and_views_honor_order_by_aggregates_and_predicates() {
    let server = setup_audit_server().await;
    let client = &server.client;

    let routines = client
        .query(
            "SELECT routine_name FROM information_schema.routines ORDER BY routine_name",
            &[],
        )
        .await
        .unwrap();
    let names: Vec<String> = routines.iter().map(|r| r.get(0)).collect();
    assert_eq!(names.len(), 43);
    assert_eq!(names.first().map(String::as_str), Some("abs"));
    assert_eq!(names.last().map(String::as_str), Some("version"));
    let routine_count = client
        .query("SELECT count(*) FROM information_schema.routines", &[])
        .await
        .unwrap();
    assert_eq!(routine_count[0].get::<_, i64>(0), 43);
    let routine_filter = client
        .query(
            "SELECT routine_name, data_type FROM information_schema.routines WHERE routine_name = 'length'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(routine_filter.len(), 1);
    assert_eq!(routine_filter[0].get::<_, String>(1), "integer");
    let routine_types = client
        .query("SELECT DISTINCT routine_type FROM information_schema.routines", &[])
        .await
        .unwrap();
    assert_eq!(routine_types.len(), 1);
    let routine_star = client
        .query(
            "SELECT * FROM information_schema.routines WHERE routine_name = 'length'",
            &[],
        )
        .await
        .expect("SELECT * from routines must describe cleanly");
    assert_eq!(routine_star[0].len(), 82);

    let views = client
        .query(
            "SELECT table_name FROM information_schema.views ORDER BY table_name",
            &[],
        )
        .await
        .unwrap();
    let view_names: Vec<String> = views.iter().map(|r| r.get(0)).collect();
    assert_eq!(view_names, vec!["order_view"]);
    let view_count = client
        .query("SELECT count(*) FROM information_schema.views", &[])
        .await
        .unwrap();
    assert_eq!(view_count[0].get::<_, i64>(0), 1);
    let view_filter = client
        .query(
            "SELECT table_name, view_definition FROM information_schema.views WHERE table_name = 'order_view'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(view_filter.len(), 1);
    let def = view_filter[0].get::<_, String>(1);
    assert!(def.to_uppercase().contains("SELECT"));
    assert!(!def.to_uppercase().contains("CREATE VIEW"));
    let schemas = client
        .query("SELECT DISTINCT table_schema FROM information_schema.views", &[])
        .await
        .unwrap();
    assert_eq!(schemas.len(), 1);
    let view_star = client
        .query(
            "SELECT * FROM information_schema.views WHERE table_name = 'order_view'",
            &[],
        )
        .await
        .expect("SELECT * from views must describe cleanly");
    assert_eq!(view_star[0].len(), 10);

    for query in [
        "SELECT routine_name FROM information_schema.routines LIMIT 0",
        "SELECT table_name FROM information_schema.views LIMIT 0",
        "SELECT constraint_name FROM information_schema.referential_constraints LIMIT 0",
    ] {
        let rows = client
            .query(query, &[])
            .await
            .expect("LIMIT 0 catalog query must not fail");
        assert!(rows.is_empty());
    }

    let prepared = client
        .query(
            "SELECT routine_name FROM information_schema.routines \
             WHERE routine_name = $1 LIMIT 0",
            &[&"length"],
        )
        .await
        .expect("prepared LIMIT 0 catalog probe must not fail");
    assert!(prepared.is_empty());
}
