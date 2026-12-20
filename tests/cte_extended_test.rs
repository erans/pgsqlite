mod common;

use common::setup_test_server;

#[tokio::test]
async fn top_level_cte_executes_in_extended_protocol() {
    let mut server = setup_test_server().await;
    let client = &mut server.client;
    client
        .simple_query("CREATE TABLE cte_items (id INTEGER, label TEXT)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO cte_items VALUES (1, 'one'), (2, 'two')")
        .await
        .unwrap();

    let rows = client
        .query(
            "WITH picked AS (SELECT id, label FROM cte_items WHERE id > 1) \
             SELECT id, label FROM picked",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, i32>(0), 2);
    assert_eq!(rows[0].get::<_, String>(1), "two");

    let parameterized = client
        .query(
            "WITH picked AS (SELECT id, label FROM cte_items WHERE id >= $1) \
             SELECT id, label FROM picked ORDER BY id",
            &[&1i32],
        )
        .await
        .unwrap();
    assert_eq!(parameterized.len(), 2);
    assert_eq!(parameterized[0].get::<_, i32>(0), 1);
    assert_eq!(parameterized[1].get::<_, i32>(0), 2);

    let catalog_cte = client
        .query(
            "WITH r(can_login) AS (SELECT rolcanlogin FROM pg_roles) \
             SELECT can_login FROM r",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(catalog_cte.len(), 3);
    assert_eq!(
        catalog_cte
            .iter()
            .filter(|row| row.get::<_, bool>(0))
            .count(),
        2
    );

    let update_result = client
        .execute(
            "WITH picked(id) AS (VALUES (2)) \
             UPDATE cte_items SET label = 'updated' WHERE id IN (SELECT id FROM picked)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(update_result, 1);
    let updated = client
        .query("SELECT label FROM cte_items WHERE id = 2", &[])
        .await
        .unwrap();
    assert_eq!(updated[0].get::<_, String>(0), "updated");

    let delete_result = client
        .execute(
            "WITH picked(id) AS (VALUES (1)) \
             DELETE FROM cte_items WHERE id IN (SELECT id FROM picked)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(delete_result, 1);
    let remaining = client
        .query("SELECT id FROM cte_items ORDER BY id", &[])
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].get::<_, i32>(0), 2);

    client
        .simple_query("CREATE TABLE cte_amounts (id INTEGER PRIMARY KEY, value NUMERIC(5,2))")
        .await
        .unwrap();
    let out_of_range = client
        .execute(
            "WITH picked(id) AS (VALUES (1)) \
             UPDATE cte_amounts SET value = 1234.56 WHERE id IN (SELECT id FROM picked)",
            &[],
        )
        .await;
    assert!(out_of_range.is_err());
    client
        .simple_query("INSERT INTO cte_amounts VALUES (1, 12.34)")
        .await
        .unwrap();
    let out_of_range_with_literal = client
        .execute(
            "WITH x AS (SELECT 'UPDATE cte_amounts SET value = 1 WHERE' AS note) \
             UPDATE cte_amounts SET value = 1234.56 WHERE id = 1",
            &[],
        )
        .await;
    assert!(out_of_range_with_literal.is_err());
    let amount_unchanged = client
        .query(
            "SELECT COUNT(*) FROM cte_amounts WHERE id = 1 AND value = 12.34",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(amount_unchanged[0].get::<_, i64>(0), 1);
    let out_of_range_present = client
        .query(
            "SELECT COUNT(*) FROM cte_amounts WHERE id = 1 AND value = 1234.56",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(out_of_range_present[0].get::<_, i64>(0), 0);

    let returning_update = client
        .query(
            "WITH picked(id) AS (VALUES (2)) \
             UPDATE cte_items SET label = 'returning' WHERE id IN (SELECT id FROM picked) RETURNING id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(returning_update.len(), 1);
    assert_eq!(returning_update[0].get::<_, i32>(0), 2);
    let returned_label = client
        .query("SELECT label FROM cte_items WHERE id = 2", &[])
        .await
        .unwrap();
    assert_eq!(returned_label[0].get::<_, String>(0), "returning");

    let aliased_returning = client
        .query(
            "UPDATE cte_items SET label = 'alias' WHERE id = 2 RETURNING id AS returned_id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(aliased_returning.len(), 1);
    assert_eq!(aliased_returning[0].get::<_, i32>(0), 2);

    let qualified_wildcard = client
        .query(
            "WITH picked(id) AS (SELECT 2) \
             UPDATE cte_items SET label = 'star' WHERE id IN (SELECT id FROM picked) \
             RETURNING cte_items.*",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(qualified_wildcard.len(), 1);
    assert_eq!(qualified_wildcard[0].get::<_, i32>(0), 2);
    assert_eq!(qualified_wildcard[0].get::<_, String>(1), "star");

    let mixed_wildcard = client
        .query(
            "WITH picked(id) AS (SELECT 2) \
             UPDATE cte_items SET label = 'mixed' WHERE id IN (SELECT id FROM picked) \
             RETURNING id, cte_items.*",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(mixed_wildcard.len(), 1);
    assert_eq!(mixed_wildcard[0].get::<_, i32>(0), 2);
    assert_eq!(mixed_wildcard[0].get::<_, i32>(1), 2);
    assert_eq!(mixed_wildcard[0].get::<_, String>(2), "mixed");

    let cast_returning = client
        .query(
            "UPDATE cte_items SET label = 'cast' WHERE id = 2 \
             RETURNING CAST(id AS TEXT) AS id_text",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(cast_returning.len(), 1);
    assert_eq!(cast_returning[0].get::<_, String>(0), "2");

    let expression_returning = client
        .query(
            "WITH picked(id) AS (VALUES (2)) \
             UPDATE cte_items SET label = 'expr' WHERE id IN (SELECT id FROM picked) \
             RETURNING coalesce(label, 'fallback') AS label_out",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(expression_returning.len(), 1);
    assert_eq!(expression_returning[0].get::<_, String>(0), "expr");

    let parameterized_cte_update = client
        .execute(
            "WITH picked(id) AS (VALUES (2)) \
             UPDATE cte_items SET label = 'param' WHERE id = $1 AND id IN (SELECT id FROM picked)",
            &[&2i32],
        )
        .await
        .unwrap();
    assert_eq!(parameterized_cte_update, 1);

    let normal_returning = client
        .query(
            "UPDATE cte_items SET label = 'normal' WHERE id = 2 RETURNING id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(normal_returning.len(), 1);
    assert_eq!(normal_returning[0].get::<_, i32>(0), 2);

    let returning_delete = client
        .query(
            "WITH picked(id) AS (VALUES (2)) \
             DELETE FROM cte_items WHERE id IN (SELECT id FROM picked) RETURNING id",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(returning_delete.len(), 1);
    assert_eq!(returning_delete[0].get::<_, i32>(0), 2);
    let after_returning_delete = client
        .query("SELECT COUNT(*) FROM cte_items", &[])
        .await
        .unwrap();
    assert_eq!(after_returning_delete[0].get::<_, i64>(0), 0);

    client
        .simple_query("INSERT INTO cte_items VALUES (2, 'old')")
        .await
        .unwrap();
    let literal_returning_update = client
        .execute(
            "WITH picked(id) AS (SELECT 2) \
             UPDATE cte_items SET label = ' RETURNING ' WHERE id IN (SELECT id FROM picked)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(literal_returning_update, 1);
    let literal_returning_label = client
        .query("SELECT label FROM cte_items WHERE id = 2", &[])
        .await
        .unwrap();
    assert_eq!(literal_returning_label[0].get::<_, String>(0), " RETURNING ");

    client
        .simple_query("CREATE TABLE cte_quoted_amounts (id INTEGER PRIMARY KEY, \"value\" NUMERIC(5,2))")
        .await
        .unwrap();
    let quoted_out_of_range = client
        .execute(
            "WITH picked(id) AS (SELECT 1) \
             UPDATE cte_quoted_amounts SET \"value\" = 1234.56 WHERE id IN (SELECT id FROM picked)",
            &[],
        )
        .await;
    assert!(quoted_out_of_range.is_err());

    client
        .simple_query("CREATE TABLE cte_typed (id INTEGER PRIMARY KEY, n INTEGER)")
        .await
        .unwrap();
    client
        .simple_query("CREATE TABLE cte_case (id INTEGER PRIMARY KEY, \"N\" INTEGER)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO cte_case VALUES (1, 0)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO cte_typed VALUES (1, 0)")
        .await
        .unwrap();
    let set_assignment = client
        .execute(
            "WITH picked(id) AS (SELECT 1) \
             UPDATE cte_typed SET n = $1 WHERE id IN (SELECT id FROM picked)",
            &[&7i32],
        )
        .await
        .unwrap();
    assert_eq!(set_assignment, 1);
    let typed_value = client
        .query("SELECT n FROM cte_typed WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(typed_value[0].get::<_, i32>(0), 7);
    let literal_placeholder = client
        .execute(
            "WITH picked(id) AS (SELECT 1) \
             UPDATE cte_typed SET n = 9 WHERE id IN (SELECT id FROM picked) AND '$1' <> ''",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(literal_placeholder, 1);
    let quoted_set_assignment = client
        .execute(
            "WITH picked(id) AS (SELECT 1) \
             UPDATE cte_typed SET \"n\" = $1 WHERE id IN (SELECT id FROM picked)",
            &[&10i32],
        )
        .await
        .unwrap();
    assert_eq!(quoted_set_assignment, 1);
    let quoted_set_value = client
        .query("SELECT n FROM cte_typed WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(quoted_set_value[0].get::<_, i32>(0), 10);

    let cte_insert_select_param = client
        .execute(
            "WITH src AS (SELECT $1 AS id, 'selected' AS label) \
             INSERT INTO cte_items (id, label) SELECT id, label FROM src",
            &[&20i32],
        )
        .await
        .unwrap();
    assert_eq!(cte_insert_select_param, 1);
    let selected_row = client
        .query("SELECT id, label FROM cte_items WHERE id = 20", &[])
        .await
        .unwrap();
    assert_eq!(selected_row.len(), 1);
    assert_eq!(selected_row[0].get::<_, i32>(0), 20);
    assert_eq!(selected_row[0].get::<_, String>(1), "selected");

    let cte_alias_values_param = client
        .execute(
            "WITH src(id) AS (VALUES ($1)) \
             INSERT INTO cte_items (id, label) SELECT id, 'alias-values' FROM src",
            &[&21i32],
        )
        .await
        .unwrap();
    assert_eq!(cte_alias_values_param, 1);
    let two_cte_param = client
        .execute(
            "WITH a AS (SELECT $1 AS id), b AS (SELECT $2 AS id) \
             INSERT INTO cte_items (id, label) SELECT id, 'two-ctes' FROM a",
            &[&22i32, &"unused"],
        )
        .await
        .unwrap();
    assert_eq!(two_cte_param, 1);
    let two_cte_row = client
        .query("SELECT id FROM cte_items WHERE label = 'two-ctes'", &[])
        .await
        .unwrap();
    assert_eq!(two_cte_row[0].get::<_, i32>(0), 22);

    client
        .simple_query("CREATE TABLE cte_mixed (\"Amount\" INTEGER)")
        .await
        .unwrap();
    let quoted_target_param = client
        .execute(
            "WITH src AS (SELECT $1 AS amount) \
             INSERT INTO cte_mixed (\"Amount\") SELECT amount FROM src",
            &[&24i32],
        )
        .await
        .unwrap();
    assert_eq!(quoted_target_param, 1);
    let mixed_row = client
        .query("SELECT \"Amount\" FROM cte_mixed", &[])
        .await
        .unwrap();
    assert_eq!(mixed_row[0].get::<_, i32>(0), 24);

    let cte_insert_returning = client
        .query(
            "WITH new_row(id, label) AS (VALUES (3, 'inserted')) \
             INSERT INTO cte_items (id, label) SELECT id, label FROM new_row \
             RETURNING id, label",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(cte_insert_returning.len(), 1);
    assert_eq!(cte_insert_returning[0].get::<_, i32>(0), 3);
    assert_eq!(cte_insert_returning[0].get::<_, String>(1), "inserted");

    let case_assignment = client
        .execute(
            "WITH picked(id) AS (SELECT 1) \
             UPDATE cte_case SET \"N\" = $1 WHERE id IN (SELECT id FROM picked)",
            &[&5i32],
        )
        .await
        .unwrap();
    assert_eq!(case_assignment, 1);
    let case_value = client
        .query("SELECT \"N\" FROM cte_case WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(case_value[0].get::<_, i32>(0), 5);

    let cte_value_param = client
        .execute(
            "WITH ids(id) AS (VALUES ($1)) \
             UPDATE cte_typed SET n = 8 WHERE id IN (SELECT id FROM ids)",
            &[&1i32],
        )
        .await
        .unwrap();
    assert_eq!(cte_value_param, 1);
    let cte_value = client
        .query("SELECT n FROM cte_typed WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(cte_value[0].get::<_, i32>(0), 8);

    client
        .simple_query("CREATE TABLE \"cte quoted\" (id INTEGER, note TEXT)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO \"cte quoted\" VALUES (1, 'quoted')")
        .await
        .unwrap();
    let quoted_wildcard = client
        .query(
            "WITH picked(id) AS (SELECT 1) \
             UPDATE \"cte quoted\" SET note = 'updated' \
             WHERE id IN (SELECT id FROM picked) RETURNING *",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(quoted_wildcard.len(), 1);
    assert_eq!(quoted_wildcard[0].get::<_, String>(0), "1");
    assert_eq!(quoted_wildcard[0].get::<_, String>(1), "updated");

    let tx = client.transaction().await.unwrap();
    let portal_statement = tx
        .prepare(
            "WITH picked(id) AS (SELECT id FROM cte_items) \
             UPDATE cte_items SET label = 'portal' WHERE id IN (SELECT id FROM picked) \
             RETURNING id",
        )
        .await
        .unwrap();
    let portal = tx.bind(&portal_statement, &[]).await.unwrap();
    let first_batch = tx.query_portal(&portal, 1).await.unwrap();
    let second_batch = tx.query_portal(&portal, 1).await.unwrap();
    assert_eq!(first_batch.len(), 1);
    assert_eq!(second_batch.len(), 1);
    tx.rollback().await.unwrap();

    server.abort();
}
