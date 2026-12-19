mod common;

use common::setup_test_server;

#[tokio::test]
async fn top_level_cte_executes_in_extended_protocol() {
    let server = setup_test_server().await;
    let client = &server.client;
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

    server.abort();
}
