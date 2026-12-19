mod common;
use common::setup_test_server_with_init;

#[tokio::test]
async fn migrated_catalog_views_support_queries_aggregates_and_joins() {
    let server = setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT NOT NULL)").await?;
            db.execute("COMMENT ON TABLE docs IS 'documentation table'").await?;
            db.execute("COMMENT ON COLUMN docs.title IS 'documentation title'").await?;
            db.execute("CREATE TABLE events (rolcanlogin TEXT)").await?;
            db.execute("INSERT INTO events (rolcanlogin) VALUES ('secret')").await?;
            Ok(())
        })
    })
    .await;
    let client = &server.client;

    // pg_attribute
    let attrs = client
        .query(
            "SELECT attname FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'docs') \
             ORDER BY attname",
            &[],
        )
        .await
        .unwrap();
    let attr_names: Vec<String> = attrs.iter().map(|r| r.get(0)).collect();
    assert_eq!(attr_names, vec!["id", "title"]);
    let attr_count = client
        .query(
            "SELECT count(*) FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'docs')",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(attr_count[0].get::<_, i64>(0), 2);
    let attr_star = client
        .query("SELECT * FROM pg_attribute LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(attr_star[0].len(), 26);
    let attrs_bool_true = client
        .query(
            "SELECT attname FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'docs') \
             AND attnotnull = true ORDER BY attname",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(attrs_bool_true.len(), 2);
    let attrs_bare = client
        .query(
            "SELECT attname FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'docs') \
             AND attnotnull ORDER BY attname",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(attrs_bare.len(), 2);
    let attrs_not_true = client
        .query(
            "SELECT attname FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'docs') \
             AND NOT attnotnull",
            &[],
        )
        .await
        .unwrap();
    assert!(attrs_not_true.is_empty());
    let case_rows = client
        .query(
            "SELECT attname, CASE WHEN attnotnull THEN 1 ELSE 0 END AS nn \
             FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'docs') \
             ORDER BY attname",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(case_rows.len(), 2);
    let case_values: Vec<String> = case_rows.iter().map(|row| row.get::<_, String>(1)).collect();
    assert_eq!(case_values, vec!["1", "1"]);

    // pg_proc
    let procs = client
        .query("SELECT proname FROM pg_proc ORDER BY proname", &[])
        .await
        .unwrap();
    let proc_names: Vec<String> = procs.iter().map(|r| r.get(0)).collect();
    assert_eq!(proc_names.first().map(String::as_str), Some("abs"));
    assert!(client
        .query("SELECT count(*) FROM pg_proc", &[])
        .await
        .unwrap()[0]
        .get::<_, i64>(0)
        > 20);
    let one_proc = client
        .query("SELECT prokind FROM pg_proc WHERE proname = 'length'", &[])
        .await
        .unwrap();
    assert_eq!(one_proc.len(), 1);
    assert_eq!(one_proc[0].get::<_, String>(0), "f");
    let proc_star = client
        .query("SELECT * FROM pg_proc LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(proc_star[0].len(), 30);

    // pg_description
    let descriptions = client
        .query(
            "SELECT description FROM pg_description ORDER BY description",
            &[],
        )
        .await
        .unwrap();
    let desc: Vec<String> = descriptions.iter().map(|r| r.get(0)).collect();
    assert_eq!(desc, vec!["documentation table", "documentation title"]);
    let desc_count = client
        .query(
            "SELECT count(*) FROM pg_description WHERE description LIKE '%table%'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(desc_count[0].get::<_, i64>(0), 1);
    let desc_star = client
        .query("SELECT * FROM pg_description LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(desc_star[0].len(), 4);

    // pg_roles / pg_user
    let roles = client
        .query("SELECT rolname FROM pg_roles ORDER BY rolname", &[])
        .await
        .unwrap();
    let role_names: Vec<String> = roles.iter().map(|r| r.get(0)).collect();
    assert_eq!(role_names, vec!["pgsqlite_user", "postgres", "public"]);
    let role_count = client
        .query(
            "SELECT count(*) FROM pg_roles WHERE rolcanlogin = 't'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(role_count[0].get::<_, i64>(0), 2);
    let role_star = client
        .query("SELECT * FROM pg_roles LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(role_star[0].len(), 13);
    let role_bool = client
        .query(
            "SELECT rolcanlogin FROM pg_roles WHERE rolname = 'postgres'",
            &[],
        )
        .await
        .unwrap();
    assert!(role_bool[0].get::<_, bool>(0));
    let qualified_roles = client
        .query(
            "SELECT rolname FROM pg_catalog.pg_roles \
             WHERE rolcanlogin = 't' ORDER BY rolname",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(qualified_roles.len(), 2);
    let user_join_col = client
        .query(
            "SELECT e.rolcanlogin FROM events e JOIN pg_roles r ON true LIMIT 1",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(user_join_col[0].get::<_, String>(0), "secret");
    let null_safe_truth = client
        .query(
            "SELECT u.usename FROM pg_user u LEFT JOIN pg_roles r ON false \
             WHERE r.rolcanlogin IS NOT TRUE ORDER BY u.usename",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(null_safe_truth.len(), 2);
    let union_bools = client
        .query(
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT rolcanlogin FROM pg_roles",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(union_bools.len(), 6);
    assert_eq!(
        union_bools.iter().filter(|row| row.get::<_, bool>(0)).count(),
        4
    );
    let union_with_null = client
        .query(
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT NULL",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(union_with_null.len(), 4);
    assert_eq!(
        union_with_null
            .iter()
            .filter(|row| row.get::<_, Option<bool>>(0) == Some(true))
            .count(),
        2
    );
    let values_null_union = client
        .query(
            "SELECT rolcanlogin FROM pg_roles UNION ALL VALUES (NULL)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(values_null_union.len(), 4);
    assert_eq!(
        values_null_union
            .iter()
            .filter(|row| row.get::<_, Option<bool>>(0) == Some(true))
            .count(),
        2
    );
    let cast_null_union = client
        .query(
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT CAST(NULL AS BOOLEAN)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(cast_null_union.len(), 4);
    assert_eq!(
        cast_null_union
            .iter()
            .filter(|row| row.get::<_, Option<bool>>(0) == Some(true))
            .count(),
        2
    );
    let union_true = client
        .query(
            "SELECT rolcanlogin FROM pg_roles UNION ALL SELECT TRUE",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(union_true.len(), 4);
    assert_eq!(
        union_true.iter().filter(|row| row.get::<_, bool>(0)).count(),
        3
    );
    let alias_bool = client
        .query("SELECT rolcanlogin AS can_login FROM pg_roles", &[])
        .await
        .unwrap();
    assert_eq!(
        alias_bool
            .iter()
            .filter(|row| row.get::<_, bool>(0))
            .count(),
        2
    );
    let duplicate_names = client
        .query(
            "SELECT rolcanlogin AS x, 0 AS x FROM pg_roles \
             UNION ALL SELECT rolcanlogin, 0 FROM pg_roles",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(duplicate_names.len(), 6);
    assert_eq!(
        duplicate_names
            .iter()
            .filter(|row| row.get::<_, bool>(0))
            .count(),
        4
    );
    assert!(duplicate_names.iter().all(|row| row.get::<_, i32>(1) == 0));
    let role_bool_param = client
        .query(
            "SELECT rolcanlogin FROM pg_roles WHERE rolname = $1",
            &[&"postgres"],
        )
        .await
        .unwrap();
    assert!(role_bool_param[0].get::<_, bool>(0));
    let bound_true = client
        .query(
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = $1 ORDER BY rolname",
            &[&"t"],
        )
        .await
        .unwrap();
    assert_eq!(bound_true.len(), 2);
    let bound_false = client
        .query(
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = $1 ORDER BY rolname",
            &[&"f"],
        )
        .await
        .unwrap();
    assert_eq!(bound_false.len(), 1);
    assert_eq!(bound_false[0].get::<_, String>(0), "public");
    let yes_bound = client
        .query(
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = $1 ORDER BY rolname",
            &[&"yes"],
        )
        .await
        .unwrap();
    assert_eq!(yes_bound.len(), 2);
    let no_bound = client
        .query(
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = $1 ORDER BY rolname",
            &[&"no"],
        )
        .await
        .unwrap();
    assert_eq!(no_bound.len(), 1);
    let invalid_bound = client
        .query(
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = $1",
            &[&"maybe"],
        )
        .await;
    assert!(invalid_bound.is_err());
    let cast_bound = client
        .query(
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = $1::boolean ORDER BY rolname",
            &[&true],
        )
        .await
        .unwrap();
    let cast_bound_names: Vec<String> = cast_bound.iter().map(|r| r.get::<_, String>(0)).collect();
    assert_eq!(cast_bound_names, vec!["pgsqlite_user", "postgres"]);
    let cast_literal = client
        .query(
            "SELECT rolname FROM pg_roles WHERE rolcanlogin = 't'::boolean ORDER BY rolname",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(cast_literal.len(), 2);

    let users = client
        .query("SELECT usename FROM pg_user ORDER BY usename", &[])
        .await
        .unwrap();
    let user_names: Vec<String> = users.iter().map(|r| r.get(0)).collect();
    assert_eq!(user_names, vec!["pgsqlite_user", "postgres"]);
    let user_star = client
        .query("SELECT * FROM pg_user LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(user_star[0].len(), 9);

    let role_user_join = client
        .query(
            "SELECT r.rolname, u.usesysid FROM pg_roles r \
             JOIN pg_user u ON r.oid = u.usesysid \
             ORDER BY r.rolname",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(role_user_join.len(), 2);

    // pg_stats
    let stats = client
        .query(
            "SELECT tablename, attname FROM pg_stats \
             WHERE tablename = 'docs' ORDER BY attname",
            &[],
        )
        .await
        .unwrap();
    let stat_cols: Vec<String> = stats.iter().map(|r| r.get(1)).collect();
    assert_eq!(stat_cols, vec!["id", "title"]);
    let stats_count = client
        .query(
            "SELECT count(*) FROM pg_stats WHERE tablename = 'docs'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(stats_count[0].get::<_, i64>(0), 2);
    let high_cardinality = client
        .query(
            "SELECT attname FROM pg_stats WHERE n_distinct > 100 ORDER BY attname",
            &[],
        )
        .await
        .unwrap();
    assert!(high_cardinality.iter().any(|row| row.get::<_, String>(0) == "title"));
    let stats_star = client
        .query("SELECT * FROM pg_stats LIMIT 1", &[])
        .await
        .unwrap();
    assert_eq!(stats_star[0].len(), 13);
}
