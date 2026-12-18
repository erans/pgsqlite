mod common;
use common::setup_test_server;

async fn raw_scalar(client: &tokio_postgres::Client, sql: &str) -> String {
    let messages = client.simple_query(sql).await.unwrap();
    messages
        .iter()
        .find_map(|msg| match msg {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().to_string()),
            _ => None,
        })
        .expect("expected a row")
}

async fn assert_predicate(
    client: &tokio_postgres::Client,
    expr: &str,
    expected: bool,
) {
    let raw = raw_scalar(
        client,
        &format!("SELECT CASE WHEN ({expr}) THEN 't' ELSE 'f' END"),
    )
    .await;
    assert_eq!(raw, if expected { "t" } else { "f" }, "expr: {expr}");
}

#[tokio::test]
async fn jsonb_containment_operators_work_for_objects_and_arrays() {
    let server = setup_test_server().await;
    let client = &server.client;

    assert_predicate(
        client,
        "'{\"a\":1,\"b\":2}'::jsonb @> '{\"b\":2}'::jsonb",
        true,
    )
    .await;
    assert_predicate(
        client,
        "'{\"a\":1,\"b\":2}'::jsonb @> '{\"b\":3}'::jsonb",
        false,
    )
    .await;
    assert_predicate(
        client,
        "'{\"b\":2}'::jsonb <@ '{\"a\":1,\"b\":2}'::jsonb",
        true,
    )
    .await;
    assert_predicate(
        client,
        "'{\"a\":1}'::jsonb <@ '{\"a\":1}'::jsonb",
        true,
    )
    .await;
    assert_predicate(
        client,
        "'{\"c\":1}'::jsonb <@ '{\"a\":1}'::jsonb",
        false,
    )
    .await;
    assert_predicate(
        client,
        "'[1,2,3]'::jsonb @> '[2,3]'::jsonb",
        true,
    )
    .await;
    assert_predicate(client, "ARRAY[1] <@ ARRAY[1,2]", true).await;
    assert_predicate(client, "ARRAY[1] <@ '{\"1\"}'", true).await;
    assert_predicate(client, "'{1}'::int[] @> '{\"1\"}'::int[]", true).await;
    assert_predicate(
        client,
        "array_contains('[null,1]', '{\"1\"}')",
        true,
    )
    .await;

    client
        .simple_query("CREATE TABLE array_data (tags TEXT)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO array_data VALUES ('{\"electronics\",\"portable\"}')")
        .await
        .unwrap();
    assert_eq!(
        raw_scalar(
            client,
            "SELECT CASE WHEN (tags @> '{\"electronics\",\"portable\"}') \
             THEN 't' ELSE 'f' END FROM array_data",
        )
        .await,
        "t"
    );
    client
        .simple_query("INSERT INTO array_data VALUES ('{\"NULL\"}')")
        .await
        .unwrap();
    client
        .simple_query("CREATE TABLE typed_tags (tags TEXT[])")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO typed_tags VALUES ('[\"true\"]')")
        .await
        .unwrap();
    assert_eq!(
        raw_scalar(
            client,
            "SELECT CASE WHEN (tags @> '{true}') THEN 't' ELSE 'f' END \
             FROM typed_tags",
        )
        .await,
        "t"
    );
    let updated_tags = raw_scalar(
        client,
        "UPDATE typed_tags SET tags = tags WHERE tags @> '{true}' RETURNING tags",
    )
    .await;
    assert!(updated_tags.contains("true"), "{updated_tags}");
    assert_predicate(client, "ARRAY[1] <@ '{\"NULL\"}'", false).await;
    assert_eq!(
        raw_scalar(
            client,
            "SELECT CASE WHEN COUNT(*) = 1 THEN 't' ELSE 'f' END \
             FROM array_data WHERE tags @> '{\"NULL\"}'",
        )
        .await,
        "t"
    );
    assert_eq!(
        raw_scalar(
            client,
            "SELECT CASE WHEN COUNT(*) = 0 THEN 't' ELSE 'f' END \
             FROM array_data WHERE tags = '{\"NULL\"}' AND tags @> '{NULL}'",
        )
        .await,
        "t"
    );

    let null_containment = raw_scalar(
        client,
        "SELECT CASE WHEN ('{\"a\":1}'::jsonb @> CAST(NULL AS JSONB)) IS NULL THEN 't' ELSE 'f' END",
    )
    .await;
    assert_eq!(null_containment, "t");

    let null_existence = raw_scalar(
        client,
        "SELECT CASE WHEN ('{\"a\":1}'::jsonb ? CAST(NULL AS TEXT)) IS NULL THEN 't' ELSE 'f' END",
    )
    .await;
    assert_eq!(null_existence, "t");
}

#[tokio::test]
async fn jsonb_existence_operators_follow_object_and_array_semantics() {
    let server = setup_test_server().await;
    let client = &server.client;

    assert_predicate(client, "'{\"a\":null}'::jsonb ? 'a'", true).await;
    assert_predicate(client, "'{\"a\":1}'::jsonb ? 'b'", false).await;
    assert_predicate(client, "'[\"a\",\"b\"]'::jsonb ? 'a'", true).await;
    assert_predicate(client, "'[1,2]'::jsonb ? '1'", false).await;

    assert_predicate(
        client,
        "'{\"a\":1,\"b\":2}'::jsonb ?| ARRAY['b','d']",
        true,
    )
    .await;
    assert_predicate(
        client,
        "'{\"a\":1}'::jsonb ?| ARRAY['b','d']",
        false,
    )
    .await;
    assert_predicate(
        client,
        "'{\"a\":1}'::jsonb ?| ARRAY[]::text[]",
        false,
    )
    .await;

    assert_predicate(
        client,
        "'{\"a\":1,\"b\":2}'::jsonb ?& ARRAY['a','b']",
        true,
    )
    .await;
    assert_predicate(
        client,
        "'{\"a\":1}'::jsonb ?& ARRAY['a','b']",
        false,
    )
    .await;
    assert_predicate(
        client,
        "'{\"a\":1}'::jsonb ?& ARRAY[]::text[]",
        true,
    )
    .await;
    assert_predicate(
        client,
        "'[\"a\",\"b\",\"c\"]'::jsonb ?& ARRAY['a','b']",
        true,
    )
    .await;
    assert_predicate(
        client,
        "'{\"NULL\":1}'::jsonb ?| '{NULL}'",
        false,
    )
    .await;
    assert_predicate(
        client,
        "'{\"NULL\":1}'::jsonb ?| '{\"NULL\"}'",
        true,
    )
    .await;
}

#[tokio::test]
async fn jsonb_path_operators_work_on_literals() {
    let server = setup_test_server().await;
    let client = &server.client;

    let json = raw_scalar(
        client,
        "SELECT '{\"a\":{\"b\":1}}'::jsonb #> '{a}'",
    )
    .await;
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed, serde_json::json!({"b": 1}));

    assert_eq!(
        raw_scalar(client, "SELECT '{\"a\":{\"b\":2}}'::jsonb #>> '{a,b}'").await,
        "2"
    );

    let json = raw_scalar(
        client,
        "SELECT '{\"a\":{\"b\":1}}'::jsonb #> ARRAY['a']",
    )
    .await;
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed, serde_json::json!({"b": 1}));

    assert_eq!(
        raw_scalar(
            client,
            "SELECT '{\"a\":{\"b\":2}}'::jsonb #>> ARRAY['a','b']"
        )
        .await,
        "2"
    );
    assert_eq!(
        raw_scalar(client, "SELECT '{\"a,b\":1}'::jsonb #> ARRAY['a,b']").await,
        "1"
    );
    assert_eq!(
        raw_scalar(client, "SELECT '[\"a\",\"b\"]'::jsonb #>> '{-1}'").await,
        "b"
    );
    let root = raw_scalar(client, "SELECT '{\"a\":1}'::jsonb #> ARRAY[]::text[]").await;
    let root: serde_json::Value = serde_json::from_str(&root).unwrap();
    assert_eq!(root, serde_json::json!({"a": 1}));

    assert_eq!(
        raw_scalar(client, "SELECT '{\"a,b\":1}'::jsonb #> '{\"a,b\"}'").await,
        "1"
    );
    assert_eq!(
        raw_scalar(client, "SELECT '{\" a \":1}'::jsonb #> '{\" a \"}'").await,
        "1"
    );
    assert_eq!(
        raw_scalar(client, "SELECT '{\"a,b\":1}'::jsonb #> '{a\\,b}'").await,
        "1"
    );
    let json_null_text = raw_scalar(
        client,
        "SELECT CASE WHEN ('{\"a\":null}'::jsonb #>> '{a}') IS NULL THEN 't' ELSE 'f' END",
    )
    .await;
    assert_eq!(json_null_text, "t");
    let null_path = raw_scalar(
        client,
        "SELECT CASE WHEN ('{\"null\":1}'::jsonb #> ARRAY[NULL]) IS NULL THEN 't' ELSE 'f' END",
    )
    .await;
    assert_eq!(null_path, "t");
    let null_path_arg = raw_scalar(
        client,
        "SELECT CASE WHEN ('{\"a\":1}'::jsonb #>> CAST(NULL AS TEXT[])) IS NULL THEN 't' ELSE 'f' END",
    )
    .await;
    assert_eq!(null_path_arg, "t");
    assert_eq!(
        raw_scalar(client, "SELECT '{\"a\":1}'::jsonb #> '{ \"a\" }'").await,
        "1"
    );

    let param_stmt = client
        .prepare_typed(
            "SELECT '{\"a\":1}'::jsonb #> ARRAY[$1]",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let param_row = client.query(&param_stmt, &[&"a"]).await.unwrap();
    let param_value: serde_json::Value = param_row[0].get(0);
    assert_eq!(param_value, serde_json::json!(1));

    client
        .simple_query("CREATE TABLE jsonb_array_data (data JSONB)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO jsonb_array_data VALUES ('[\"a\",\"b\"]')")
        .await
        .unwrap();
    let index_stmt = client
        .prepare_typed(
            "SELECT data ->> $1 FROM jsonb_array_data",
            &[tokio_postgres::types::Type::INT4],
        )
        .await
        .unwrap();
    let index_row = client.query(&index_stmt, &[&0i32]).await.unwrap();
    assert_eq!(index_row[0].get::<_, String>(0), "a");

    let json_result_stmt = client
        .prepare_typed(
            "SELECT data -> $1 FROM jsonb_array_data",
            &[tokio_postgres::types::Type::INT4],
        )
        .await
        .unwrap();
    let json_result_row = client.query(&json_result_stmt, &[&1i32]).await.unwrap();
    let json_result: serde_json::Value = json_result_row[0].get(0);
    assert_eq!(json_result, serde_json::json!("b"));

    client
        .simple_query("CREATE TABLE jsonb_wildcard (id INTEGER, data JSONB)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO jsonb_wildcard VALUES (1, '{\"a\":{\"b\":1}}')")
        .await
        .unwrap();
    let wildcard_stmt = client
        .prepare_typed(
            "SELECT *, data -> $1 FROM jsonb_wildcard",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let wildcard_row = client.query(&wildcard_stmt, &[&"a"]).await.unwrap();
    let wildcard_value: serde_json::Value = wildcard_row[0].get(2);
    assert_eq!(wildcard_value, serde_json::json!({"b": 1}));

    let chained_stmt = client
        .prepare_typed(
            "SELECT (data -> $1) -> $2 FROM jsonb_wildcard",
            &[tokio_postgres::types::Type::TEXT, tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let chained_row = client.query(&chained_stmt, &[&"a", &"b"]).await.unwrap();
    let chained_value: serde_json::Value = chained_row[0].get(0);
    assert_eq!(chained_value, serde_json::json!(1));

    let jsonb_fn_stmt = client
        .prepare_typed(
            "SELECT jsonb_set(data, '{a}', '{\"b\":1}') -> 'a' FROM jsonb_wildcard",
            &[],
        )
        .await
        .unwrap();
    let jsonb_fn_row = client.query(&jsonb_fn_stmt, &[]).await.unwrap();
    let jsonb_fn_value: serde_json::Value = jsonb_fn_row[0].get(0);
    assert_eq!(jsonb_fn_value, serde_json::json!({"b": 1}));

    let cte_stmt = client
        .prepare_typed(
            "SELECT *, data -> $1 FROM (SELECT data FROM jsonb_wildcard) c",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .unwrap();
    let cte_row = client.query(&cte_stmt, &[&"a"]).await.unwrap();
    let cte_value: serde_json::Value = cte_row[0].get(1);
    assert_eq!(cte_value, serde_json::json!({"b": 1}));
}

#[tokio::test]
async fn jsonb_array_operators_support_negative_indexes() {
    let server = setup_test_server().await;
    let client = &server.client;

    assert_eq!(
        raw_scalar(client, "SELECT '[\"a\",\"b\",\"c\"]'::jsonb ->> -1").await,
        "c"
    );
    let last = raw_scalar(client, "SELECT '[\"a\",\"b\",\"c\"]'::jsonb -> -1").await;
    assert_eq!(last, "\"c\"");
}

#[tokio::test]
async fn jsonb_operators_work_over_extended_protocol() {
    let server = setup_test_server().await;
    let client = &server.client;
    client
        .simple_query("CREATE TABLE jsonb_data (data JSONB)")
        .await
        .unwrap();
    client
        .simple_query("INSERT INTO jsonb_data VALUES ('{\"a\":1}')")
        .await
        .unwrap();

    let row = client
        .query(
            "SELECT CASE WHEN (data @> '{\"a\":1}' AND data ? 'a') THEN 1 ELSE 0 END \
             FROM jsonb_data",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row[0].get::<_, i32>(0), 1);
}
