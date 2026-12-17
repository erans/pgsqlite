mod common;
use common::setup_test_server_with_init;

async fn setup_view_server() -> common::TestServer {
    setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute(
                "CREATE TABLE base (
                    id INTEGER PRIMARY KEY,
                    name VARCHAR(50) NOT NULL,
                    amount NUMERIC(10,2),
                    ts TIMESTAMPTZ,
                    uid UUID,
                    payload JSONB,
                    active BOOLEAN
                )",
            )
            .await?;
            db.execute(
                "CREATE VIEW v AS SELECT id, name, amount, ts, uid, payload, active FROM base",
            )
            .await?;
            db.execute("CREATE VIEW v_star AS SELECT * FROM base").await?;
            db.execute(
                "CREATE VIEW v_expr AS SELECT id, amount * 2 AS doubled, upper(name) AS uname FROM base",
            )
            .await?;
            db.execute("CREATE VIEW v_alias AS SELECT b.ts AS when_ts FROM base b")
                .await?;
            db.execute("CREATE VIEW v_nested AS SELECT ts, uid FROM v").await?;
            db.execute("CREATE VIEW v_named (renamed_ts) AS SELECT ts FROM base")
                .await?;
            db.execute(
                "CREATE VIEW v_join AS SELECT b.ts, c.id FROM base b JOIN base c ON b.id = c.id",
            )
            .await?;
            db.execute("CREATE VIEW v_cast AS SELECT CAST(ts AS TEXT) AS value FROM base")
                .await?;
            db.execute(
                "CREATE VIEW v_star_renamed (rid, rname, ramount, rts, ruid, rpayload, ractive) \
                 AS SELECT * FROM base",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_star_expr (id_alias, rname, ramount, ts_alias, ruid, rpayload, ractive, x) \
                 AS SELECT *, 'x' FROM base",
            )
            .await?;
            db.execute("CREATE VIEW v_cast_named (as_uuid) AS SELECT CAST(id AS UUID) FROM base")
                .await?;
            db.execute("CREATE VIEW v_name_only AS SELECT name FROM base").await?;
            db.execute("CREATE VIEW v_unique_join AS SELECT id FROM v_name_only n JOIN base b ON true")
                .await?;
            db.execute("CREATE TABLE join_left (id INTEGER, ax TEXT)").await?;
            db.execute("CREATE TABLE join_right (id BIGINT, by_col TEXT)").await?;
            db.execute(
                "CREATE VIEW v_using (id, ax, by_col) AS \
                 SELECT * FROM join_left JOIN join_right USING (id)",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_natural (id, ax, by_col) AS \
                 SELECT * FROM join_left NATURAL JOIN join_right",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_dup AS \
                 SELECT * FROM join_left JOIN join_right ON join_left.id = join_right.id",
            )
            .await?;
            db.execute("CREATE VIEW IF NOT EXISTS v_if_not_exists AS SELECT ts FROM base")
                .await?;
            db.execute(
                "CREATE VIEW v_cte AS WITH c AS (SELECT ts, uid FROM base) SELECT ts FROM c",
            )
            .await?;
            db.execute("CREATE VIEW v_derived AS SELECT x.ts FROM (SELECT ts FROM base) x")
                .await?;
            db.execute(
                "CREATE VIEW v_using_select AS SELECT id FROM join_left JOIN join_right USING (id)",
            )
            .await?;
            db.execute("CREATE VIEW \"my view\" AS SELECT ts FROM base").await?;
            db.execute(
                "CREATE VIEW v_union AS SELECT ts FROM base UNION ALL SELECT ts FROM base",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_nested_alias AS \
                 SELECT j.ts FROM (base b JOIN base o ON b.id = o.id) AS j",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_using_qualified AS SELECT r.id FROM join_left l JOIN join_right r USING (id)",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_using_qualified_star AS SELECT r.* FROM join_left l JOIN join_right r USING (id)",
            )
            .await?;
            db.execute("CREATE TABLE reused (x UUID)").await?;
            db.execute("DROP TABLE reused").await?;
            db.execute("CREATE VIEW reused AS SELECT id AS x FROM base")
                .await?;
            db.execute("CREATE TABLE case_reused (x UUID)").await?;
            db.execute("DROP TABLE case_reused").await?;
            db.execute("CREATE VIEW Case_Reused AS SELECT id AS x FROM base")
                .await?;
            db.execute("CREATE TABLE int_table (id INTEGER)").await?;
            db.execute("CREATE TABLE bigint_table (id BIGINT)").await?;
            db.execute(
                "CREATE VIEW v_union_numeric AS \
                 SELECT id FROM int_table UNION ALL SELECT id FROM bigint_table",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_union_char AS \
                 SELECT name AS value FROM base UNION ALL SELECT CAST(id AS TEXT) AS value FROM base",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_derived_dup AS SELECT * FROM (\
                 SELECT l.id, r.id FROM join_left l JOIN join_right r ON l.id = r.id) d",
            )
            .await?;
            db.execute(
                "CREATE VIEW v_cte_dup AS WITH d AS (\
                 SELECT l.id, r.id FROM join_left l JOIN join_right r ON l.id = r.id) SELECT * FROM d",
            )
            .await?;
            db.execute("CREATE VIEW v_chain1 AS SELECT ts FROM base").await?;
            db.execute("CREATE VIEW v_chain2 AS SELECT ts FROM v_chain1").await?;
            db.execute("CREATE VIEW v_chain3 AS SELECT ts FROM v_chain2").await?;
            db.execute("CREATE VIEW v_chain4 AS SELECT ts FROM v_chain3").await?;
            db.execute("CREATE VIEW v_chain5 AS SELECT ts FROM v_chain4").await?;
            db.execute("CREATE TABLE double_table (ratio DOUBLE)").await?;
            db.execute("CREATE VIEW v_double AS SELECT ratio FROM double_table").await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn information_schema_columns_reports_view_columns_with_pg_types() {
    let server = setup_view_server().await;
    let client = &server.client;

    let rows = client
        .query(
            "SELECT column_name, data_type, udt_name, character_maximum_length, numeric_precision, numeric_scale \
             FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = 'v' \
             ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("information_schema.columns query for view should succeed");
    let got: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(
        got,
        vec![
            ("id".to_string(), "integer".to_string()),
            ("name".to_string(), "character varying".to_string()),
            ("amount".to_string(), "numeric".to_string()),
            ("ts".to_string(), "timestamp with time zone".to_string()),
            ("uid".to_string(), "uuid".to_string()),
            ("payload".to_string(), "jsonb".to_string()),
            ("active".to_string(), "boolean".to_string()),
        ]
    );
    assert_eq!(rows[1].get::<_, String>(2), "varchar");
    assert_eq!(rows[1].get::<_, Option<i32>>(3), Some(50));
    assert_eq!(rows[2].get::<_, Option<i32>>(4), Some(10));
    assert_eq!(rows[2].get::<_, Option<i32>>(5), Some(2));
    assert_eq!(rows[3].get::<_, String>(2), "timestamptz");

    let star_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = 'v_star' \
             ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("star view columns should succeed");
    let star: Vec<(String, String)> = star_rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(star.len(), 7);
    assert!(star.contains(&("ts".to_string(), "timestamp with time zone".to_string())));

    let alias_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_alias'",
            &[],
        )
        .await
        .expect("aliased view should succeed");
    assert_eq!(alias_rows.len(), 1);
    assert_eq!(alias_rows[0].get::<_, String>(0), "when_ts");
    assert_eq!(alias_rows[0].get::<_, String>(1), "timestamp with time zone");

    let nested_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_nested' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("view over view should succeed");
    let nested: Vec<(String, String)> = nested_rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(
        nested,
        vec![
            ("ts".to_string(), "timestamp with time zone".to_string()),
            ("uid".to_string(), "uuid".to_string()),
        ]
    );

    let named_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_named'",
            &[],
        )
        .await
        .expect("explicitly named view column should succeed");
    assert_eq!(named_rows.len(), 1);
    assert_eq!(named_rows[0].get::<_, String>(0), "renamed_ts");
    assert_eq!(named_rows[0].get::<_, String>(1), "timestamp with time zone");

    let join_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_join' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("joined view should succeed");
    let join: Vec<(String, String)> = join_rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(
        join,
        vec![
            ("ts".to_string(), "timestamp with time zone".to_string()),
            ("id".to_string(), "integer".to_string()),
        ]
    );

    let cast_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_cast'",
            &[],
        )
        .await
        .expect("cast view should succeed");
    assert_eq!(cast_rows[0].get::<_, String>(0), "value");
    assert_eq!(cast_rows[0].get::<_, String>(1), "text");

    let star_renamed_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_star_renamed' AND column_name = 'rts'",
            &[],
        )
        .await
        .expect("renamed wildcard view should succeed");
    assert_eq!(star_renamed_rows.len(), 1);
    assert_eq!(star_renamed_rows[0].get::<_, String>(1), "timestamp with time zone");

    let explicit_rows = client
        .query(
            "SELECT table_name, column_name, data_type FROM information_schema.columns \
             WHERE table_name IN ('v_star_expr', 'v_cast_named') \
               AND column_name IN ('id_alias', 'ts_alias', 'x', 'as_uuid') \
             ORDER BY table_name, ordinal_position",
            &[],
        )
        .await
        .expect("explicitly named projection views should succeed");
    let explicit: Vec<(String, String, String)> = explicit_rows
        .iter()
        .map(|r| {
            (
                r.get::<_, String>(0),
                r.get::<_, String>(1),
                r.get::<_, String>(2),
            )
        })
        .collect();
    assert_eq!(
        explicit,
        vec![
            ("v_cast_named".to_string(), "as_uuid".to_string(), "uuid".to_string()),
            ("v_star_expr".to_string(), "id_alias".to_string(), "integer".to_string()),
            (
                "v_star_expr".to_string(),
                "ts_alias".to_string(),
                "timestamp with time zone".to_string()
            ),
            ("v_star_expr".to_string(), "x".to_string(), "text".to_string()),
        ]
    );

    let updatable_rows = client
        .query(
            "SELECT table_name, is_updatable FROM information_schema.columns \
             WHERE table_name IN ('base', 'v') AND column_name = 'id' ORDER BY table_name",
            &[],
        )
        .await
        .expect("is_updatable query should succeed");
    assert_eq!(updatable_rows.len(), 2);
    assert_eq!(updatable_rows[0].get::<_, String>(0), "base");
    assert_eq!(updatable_rows[0].get::<_, String>(1), "YES");
    assert_eq!(updatable_rows[1].get::<_, String>(0), "v");
    assert_eq!(updatable_rows[1].get::<_, String>(1), "NO");

    let unique_join_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_unique_join'",
            &[],
        )
        .await
        .expect("unqualified join column should resolve from the source that has it");
    assert_eq!(unique_join_rows.len(), 1);
    assert_eq!(unique_join_rows[0].get::<_, String>(1), "integer");

    for view_name in ["v_using", "v_natural"] {
        let rows = client
            .query(
                &format!(
                    "SELECT column_name, data_type FROM information_schema.columns \
                     WHERE table_name = '{view_name}' ORDER BY ordinal_position"
                ),
                &[],
            )
            .await
            .expect("explicitly named wildcard join view should succeed");
        let got: Vec<(String, String)> = rows
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect();
        assert_eq!(
            got,
            vec![
                ("id".to_string(), "integer".to_string()),
                ("ax".to_string(), "text".to_string()),
                ("by_col".to_string(), "text".to_string()),
            ],
            "wrong columns for {view_name}"
        );
    }

    let dup_rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_dup' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("unnamed duplicate wildcard join view should succeed");
    let dup: Vec<(String, String)> = dup_rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(
        dup,
        vec![
            ("id".to_string(), "integer".to_string()),
            ("ax".to_string(), "text".to_string()),
            ("id:1".to_string(), "bigint".to_string()),
            ("by_col".to_string(), "text".to_string()),
        ]
    );

    let if_not_exists = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'v_if_not_exists' AND column_name = 'ts'",
            &[],
        )
        .await
        .expect("CREATE VIEW IF NOT EXISTS metadata should succeed");
    assert_eq!(if_not_exists.len(), 1);
    assert_eq!(if_not_exists[0].get::<_, String>(0), "timestamp with time zone");

    for view_name in ["v_cte", "v_derived"] {
        let rows = client
            .query(
                &format!(
                    "SELECT data_type FROM information_schema.columns \
                     WHERE table_name = '{view_name}' AND column_name = 'ts'"
                ),
                &[],
            )
            .await
            .expect("CTE/derived view metadata should succeed");
        assert_eq!(rows.len(), 1, "missing column for {view_name}");
        assert_eq!(rows[0].get::<_, String>(0), "timestamp with time zone");
    }

    let using_select = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'v_using_select' AND column_name = 'id'",
            &[],
        )
        .await
        .expect("USING join unqualified column should resolve left type");
    assert_eq!(using_select[0].get::<_, String>(0), "integer");

    let quoted = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'my view' AND column_name = 'ts'",
            &[],
        )
        .await
        .expect("quoted view metadata should succeed");
    assert_eq!(quoted.len(), 1);
    assert_eq!(quoted[0].get::<_, String>(0), "timestamp with time zone");

    for view_name in ["v_union", "v_nested_alias"] {
        let rows = client
            .query(
                &format!(
                    "SELECT data_type FROM information_schema.columns \
                     WHERE table_name = '{view_name}' AND column_name = 'ts'"
                ),
                &[],
            )
            .await
            .expect("set operation/nested join alias view metadata should succeed");
        assert_eq!(rows.len(), 1, "missing column for {view_name}");
        assert_eq!(rows[0].get::<_, String>(0), "timestamp with time zone");
    }

    let qualified_using = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'v_using_qualified' AND column_name = 'id'",
            &[],
        )
        .await
        .expect("qualified USING join column should resolve right type");
    assert_eq!(qualified_using[0].get::<_, String>(0), "bigint");

    let qualified_star = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_using_qualified_star' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("qualified wildcard USING join should succeed");
    let got: Vec<(String, String)> = qualified_star
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(
        got,
        vec![
            ("id".to_string(), "bigint".to_string()),
            ("by_col".to_string(), "text".to_string()),
        ]
    );

    let reused_info = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'reused' AND column_name = 'x'",
            &[],
        )
        .await
        .expect("view reusing a dropped table name should use view type");
    assert_eq!(reused_info.len(), 1);
    assert_eq!(reused_info[0].get::<_, String>(0), "integer");

    let numeric_union = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'v_union_numeric' AND column_name = 'id'",
            &[],
        )
        .await
        .expect("numeric union common type should resolve");
    assert_eq!(numeric_union.len(), 1);
    assert_eq!(numeric_union[0].get::<_, String>(0), "bigint");

    let char_union = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'v_union_char' AND column_name = 'value'",
            &[],
        )
        .await
        .expect("character union common type should resolve");
    assert_eq!(char_union.len(), 1);
    assert_eq!(char_union[0].get::<_, String>(0), "text");

    for view_name in ["v_derived_dup", "v_cte_dup"] {
        let rows = client
            .query(
                &format!(
                    "SELECT column_name, data_type FROM information_schema.columns \
                     WHERE table_name = '{view_name}' ORDER BY ordinal_position"
                ),
                &[],
            )
            .await
            .expect("derived/CTE duplicate column type should resolve");
        let got: Vec<(String, String)> = rows
            .iter()
            .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
            .collect();
        assert_eq!(
            got,
            vec![
                ("id".to_string(), "integer".to_string()),
                ("id:1".to_string(), "bigint".to_string()),
            ],
            "wrong duplicate columns for {view_name}"
        );
    }

    let chain = client
        .query(
            "SELECT data_type FROM information_schema.columns \
             WHERE table_name = 'v_chain5' AND column_name = 'ts'",
            &[],
        )
        .await
        .expect("nested view chain should resolve");
    assert_eq!(chain.len(), 1);
    assert_eq!(chain[0].get::<_, String>(0), "timestamp with time zone");
}

#[tokio::test]
async fn pg_attribute_reports_view_columns() {
    let server = setup_view_server().await;
    let client = &server.client;

    let joined = client
        .query(
            "SELECT a.attname, CAST(a.atttypid AS TEXT), a.attlen, a.atttypmod \
             FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = 'v' ORDER BY a.attnum",
            &[],
        )
        .await
        .expect("joined pg_attribute query for view should succeed");
    let attrs: Vec<(String, String)> = joined
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(
        attrs,
        vec![
            ("id".to_string(), "23".to_string()),
            ("name".to_string(), "1043".to_string()),
            ("amount".to_string(), "1700".to_string()),
            ("ts".to_string(), "1184".to_string()),
            ("uid".to_string(), "2950".to_string()),
            ("payload".to_string(), "3802".to_string()),
            ("active".to_string(), "16".to_string()),
        ]
    );
    assert_eq!(joined[3].get::<_, i16>(2), 8);
    assert_eq!(joined[1].get::<_, i32>(3), 54);

    let direct = client
        .query(
            "SELECT attname, CAST(atttypid AS TEXT) FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'v') \
             ORDER BY attnum",
            &[],
        )
        .await
        .expect("direct pg_attribute query for view should succeed");
    let names: Vec<String> = direct.iter().map(|r| r.get::<_, String>(0)).collect();
    assert_eq!(names, vec!["id", "name", "amount", "ts", "uid", "payload", "active"]);
    assert_eq!(direct[3].get::<_, String>(1), "1184");

    let quoted_view = client
        .query(
            "SELECT attname, CAST(atttypid AS TEXT) FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'my view') \
             ORDER BY attnum",
            &[],
        )
        .await
        .expect("direct pg_attribute query for quoted view should succeed");
    assert_eq!(quoted_view.len(), 1);
    assert_eq!(quoted_view[0].get::<_, String>(0), "ts");
    assert_eq!(quoted_view[0].get::<_, String>(1), "1184");

    let reused_view = client
        .query(
            "SELECT attname, CAST(atttypid AS TEXT) FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'reused') \
             ORDER BY attnum",
            &[],
        )
        .await
        .expect("direct pg_attribute query for reused-name view should succeed");
    assert_eq!(reused_view.len(), 1);
    assert_eq!(reused_view[0].get::<_, String>(0), "x");
    assert_eq!(reused_view[0].get::<_, String>(1), "23");

    let case_reused_view = client
        .query(
            "SELECT attname, CAST(atttypid AS TEXT) FROM pg_attribute \
             WHERE attrelid = (SELECT oid FROM pg_class WHERE relname = 'Case_Reused')",
            &[],
        )
        .await
        .expect("case-variant reused-name view should skip stale schema");
    assert_eq!(case_reused_view.len(), 1);
    assert_eq!(case_reused_view[0].get::<_, String>(0), "x");
    assert_eq!(case_reused_view[0].get::<_, String>(1), "23");

    let double_view = client
        .query(
            "SELECT CAST(a.atttypid AS TEXT) FROM pg_attribute a \
             JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = 'v_double' AND a.attname = 'ratio'",
            &[],
        )
        .await
        .expect("DOUBLE view column should report float8 in pg_attribute");
    assert_eq!(double_view.len(), 1);
    assert_eq!(double_view[0].get::<_, String>(0), "701");
}

#[tokio::test]
async fn view_expression_columns_fall_back_to_text() {
    let server = setup_view_server().await;
    let client = &server.client;

    let rows = client
        .query(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 'v_expr' ORDER BY ordinal_position",
            &[],
        )
        .await
        .expect("expression view should succeed");
    let got: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    assert_eq!(got[0], ("id".to_string(), "integer".to_string()));
    assert_eq!(got[1], ("doubled".to_string(), "text".to_string()));
    assert_eq!(got[2], ("uname".to_string(), "text".to_string()));
}
