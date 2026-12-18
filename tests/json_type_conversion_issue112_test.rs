mod common;
use common::setup_test_server_with_init;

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

async fn setup_typed() -> common::TestServer {
    setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute(
                "CREATE TABLE typed_json (
                    id INTEGER PRIMARY KEY,
                    active BOOLEAN,
                    d DATE,
                    ts TIMESTAMPTZ,
                    j JSONB,
                    arr INTEGER[]
                )",
            )
            .await?;
            db.execute(
                "INSERT INTO typed_json VALUES (
                    1, true, '2024-01-15', '2024-01-15 14:30:45', '{\"a\":1}', ARRAY[1,2,3]
                )",
            )
            .await?;
            Ok(())
        })
    })
    .await
}

#[tokio::test]
async fn to_json_converts_literals_and_typed_columns() {
    let server = setup_typed().await;
    let client = &server.client;

    assert_eq!(raw_scalar(client, "SELECT to_json(true)").await, "true");
    assert_eq!(raw_scalar(client, "SELECT to_json(false)").await, "false");
    assert_eq!(raw_scalar(client, "SELECT to_jsonb(true)").await, "true");
    assert_eq!(
        raw_scalar(client, "SELECT to_json(CAST('2024-01-15' AS DATE))").await,
        "\"2024-01-15\""
    );

    assert_eq!(
        raw_scalar(client, "SELECT to_json(active) FROM typed_json WHERE id = 1").await,
        "true"
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(d) FROM typed_json WHERE id = 1").await,
        "\"2024-01-15\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(ts) FROM typed_json WHERE id = 1").await,
        "\"2024-01-15T14:30:45+00:00\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(TIMETZ '14:30:45+02:00')").await,
        "\"12:30:45+00:00\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(CAST(NULL AS BOOLEAN))").await,
        "null"
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(j) FROM typed_json WHERE id = 1").await,
        "{\"a\":1}"
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(arr) FROM typed_json WHERE id = 1").await,
        "[1,2,3]"
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(ARRAY[1,2,3])").await,
        "[1,2,3]"
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(DATE '2024-01-15')").await,
        "\"2024-01-15\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT array_to_json(ARRAY[1,2])").await,
        "[1,2]"
    );
    let pretty_array = raw_scalar(client, "SELECT array_to_json(ARRAY[1,2], true)").await;
    assert!(pretty_array.contains('\n'), "{pretty_array}");
    assert!(pretty_array.contains('1') && pretty_array.contains('2'));
    assert_eq!(
        raw_scalar(client, "SELECT to_json(TIMESTAMP '1969-12-31 23:59:59.500000')").await,
        "\"1969-12-31T23:59:59.500000\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(INTERVAL '1 month')").await,
        "\"1 mon\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(INTERVAL '-01:30:00')").await,
        "\"-01:30:00\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(INTERVAL '1.5 day')").await,
        "\"1 day 12:00:00\""
    );
    assert_eq!(
        raw_scalar(client, "SELECT to_json(INTERVAL '-1.5 day')").await,
        "\"-1 days -12:00:00\""
    );
    let control_text = raw_scalar(
        client,
        "SELECT json_build_object('v', CAST(char(30) || 'false' AS TEXT))",
    )
    .await;
    let control_value: serde_json::Value = serde_json::from_str(&control_text).unwrap();
    assert_eq!(control_value, serde_json::json!({"v": "\u{001e}false"}));

    let literal_object = raw_scalar(
        client,
        "SELECT json_build_object('b', true, 'a', ARRAY[1,2,3])",
    )
    .await;
    let literal_object: serde_json::Value = serde_json::from_str(&literal_object).unwrap();
    assert_eq!(literal_object, serde_json::json!({"b": true, "a": [1, 2, 3]}));

    let cast_bool = raw_scalar(
        client,
        "SELECT json_build_object('b', CAST(true AS BOOLEAN), 'j', CAST('{\"a\":1}' AS JSONB))",
    )
    .await;
    let cast_bool: serde_json::Value = serde_json::from_str(&cast_bool).unwrap();
    assert_eq!(cast_bool, serde_json::json!({"b": true, "j": {"a": 1}}));

}

#[tokio::test]
async fn json_build_object_embeds_typed_values() {
    let server = setup_typed().await;
    let client = &server.client;

    let raw = raw_scalar(
        client,
        "SELECT json_build_object('b', active, 'd', d, 'ts', ts, 'j', j, 'a', arr) \
         FROM typed_json WHERE id = 1",
    )
    .await;
    let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(value["b"], serde_json::json!(true));
    assert_eq!(value["d"], serde_json::json!("2024-01-15"));
    assert_eq!(value["ts"], serde_json::json!("2024-01-15T14:30:45+00:00"));
    assert_eq!(value["j"], serde_json::json!({"a": 1}));
    assert_eq!(value["a"], serde_json::json!([1, 2, 3]));

    let upper_column = raw_scalar(
        client,
        "SELECT json_build_object('b', ACTIVE) FROM typed_json WHERE id = 1",
    )
    .await;
    let upper_column: serde_json::Value = serde_json::from_str(&upper_column).unwrap();
    assert_eq!(upper_column, serde_json::json!({"b": true}));

    let upper_cte = raw_scalar(
        client,
        "WITH cte AS (SELECT true::boolean AS Active) SELECT json_build_object('a', Active) FROM cte",
    )
    .await;
    let upper_cte: serde_json::Value = serde_json::from_str(&upper_cte).unwrap();
    assert_eq!(upper_cte, serde_json::json!({"a": true}));

    let cte_chain = raw_scalar(
        client,
        "WITH a AS (SELECT active FROM typed_json WHERE id = 1), \
         b AS (SELECT json_build_object('active', active) FROM a) \
         SELECT * FROM b",
    )
    .await;
    let cte_chain: serde_json::Value = serde_json::from_str(&cte_chain).unwrap();
    assert_eq!(cte_chain, serde_json::json!({"active": true}));

    let qualified_table = raw_scalar(
        client,
        "SELECT json_build_object('b', active) FROM public.typed_json WHERE id = 1",
    )
    .await;
    let qualified_table: serde_json::Value = serde_json::from_str(&qualified_table).unwrap();
    assert_eq!(qualified_table, serde_json::json!({"b": true}));

    let cte_wildcard = raw_scalar(
        client,
        "WITH a AS (SELECT active FROM typed_json WHERE id = 1), \
         b AS (SELECT * FROM a) SELECT json_build_object('b', active) FROM b",
    )
    .await;
    let cte_wildcard: serde_json::Value = serde_json::from_str(&cte_wildcard).unwrap();
    assert_eq!(cte_wildcard, serde_json::json!({"b": true}));

    let qualified_wildcard = raw_scalar(
        client,
        "WITH a AS (SELECT active FROM typed_json WHERE id = 1), \
         b AS (SELECT A.* FROM a AS A) SELECT json_build_object('b', active) FROM b",
    )
    .await;
    let qualified_wildcard: serde_json::Value = serde_json::from_str(&qualified_wildcard).unwrap();
    assert_eq!(qualified_wildcard, serde_json::json!({"b": true}));

    let derived_cte = raw_scalar(
        client,
        "WITH a AS (SELECT true::boolean AS active) \
         SELECT json_build_object('v', b.active) FROM (SELECT active FROM a) b",
    )
    .await;
    let derived_cte: serde_json::Value = serde_json::from_str(&derived_cte).unwrap();
    assert_eq!(derived_cte, serde_json::json!({"v": true}));

    let derived_qualified_wildcard = raw_scalar(
        client,
        "WITH c AS (SELECT x.* FROM (SELECT true::boolean AS b) x) \
         SELECT json_build_object('b', b) FROM c",
    )
    .await;
    let derived_qualified_wildcard: serde_json::Value =
        serde_json::from_str(&derived_qualified_wildcard).unwrap();
    assert_eq!(derived_qualified_wildcard, serde_json::json!({"b": true}));

    let coalesce_bool = raw_scalar(
        client,
        "SELECT json_build_object('b', COALESCE(active, false)) FROM typed_json WHERE id = 1",
    )
    .await;
    let coalesce_bool: serde_json::Value = serde_json::from_str(&coalesce_bool).unwrap();
    assert_eq!(coalesce_bool, serde_json::json!({"b": true}));

    let case_bool = raw_scalar(
        client,
        "SELECT json_build_object('v', CASE WHEN active THEN active ELSE NULL END) \
         FROM typed_json WHERE id = 1",
    )
    .await;
    let case_bool: serde_json::Value = serde_json::from_str(&case_bool).unwrap();
    assert_eq!(case_bool, serde_json::json!({"v": true}));

    let null_object = raw_scalar(
        client,
        "SELECT json_build_object('b', CAST(NULL AS BOOLEAN))",
    )
    .await;
    let null_object: serde_json::Value = serde_json::from_str(&null_object).unwrap();
    assert_eq!(null_object, serde_json::json!({"b": null}));

    let nested = raw_scalar(
        client,
        "SELECT json_build_object('inner', json_build_object('b', active)) \
         FROM typed_json WHERE id = 1",
    )
    .await;
    let nested: serde_json::Value = serde_json::from_str(&nested).unwrap();
    assert_eq!(nested, serde_json::json!({"inner": {"b": true}}));

    let to_json_nested = raw_scalar(
        client,
        "SELECT json_build_object('b', to_json(active), 'j', to_json(j)) \
         FROM typed_json WHERE id = 1",
    )
    .await;
    let to_json_nested: serde_json::Value = serde_json::from_str(&to_json_nested).unwrap();
    assert_eq!(to_json_nested, serde_json::json!({"b": true, "j": {"a": 1}}));

    let extended_row = client
        .query(
            "SELECT json_build_object('b', active, 'd', d, 'j', j, 'a', arr) \
             FROM typed_json WHERE id = 1",
            &[],
        )
        .await
        .unwrap();
    let extended_value: serde_json::Value = extended_row[0].get(0);
    assert_eq!(
        extended_value,
        serde_json::json!({"b": true, "d": "2024-01-15", "j": {"a": 1}, "a": [1, 2, 3]})
    );

    let prepared_row = client
        .query(
            "SELECT json_build_object('b', active) FROM typed_json WHERE id = $1",
            &[&1i32],
        )
        .await
        .unwrap();
    let prepared_value: serde_json::Value = prepared_row[0].get(0);
    assert_eq!(prepared_value, serde_json::json!({"b": true}));

    let to_json_row = client.query("SELECT to_json(true)", &[]).await.unwrap();
    let to_json_value: serde_json::Value = to_json_row[0].get(0);
    assert_eq!(to_json_value, serde_json::json!(true));

    let array_row = client
        .query("SELECT json_build_array(true, 1)", &[])
        .await
        .unwrap();
    let array_value: serde_json::Value = array_row[0].get(0);
    assert_eq!(array_value, serde_json::json!([true, 1]));

    let stmt = client
        .prepare_typed(
            "SELECT json_build_object('b', $1)",
            &[tokio_postgres::types::Type::BOOL],
        )
        .await
        .unwrap();
    let bool_param = client.query(&stmt, &[&true]).await.unwrap();
    let bool_param: serde_json::Value = bool_param[0].get(0);
    assert_eq!(bool_param, serde_json::json!({"b": true}));
}

#[tokio::test]
async fn json_build_array_and_object_agg_convert_typed_values() {
    let server = setup_typed().await;
    let client = &server.client;

    let raw = raw_scalar(
        client,
        "SELECT json_build_array(active, 1, 'x') FROM typed_json WHERE id = 1",
    )
    .await;
    let value: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(value, serde_json::json!([true, 1, "x"]));

    let rawb = raw_scalar(
        client,
        "SELECT jsonb_build_array(active, j) FROM typed_json WHERE id = 1",
    )
    .await;
    let valueb: serde_json::Value = serde_json::from_str(&rawb).unwrap();
    assert_eq!(valueb, serde_json::json!([true, {"a": 1}]));

    let agg = raw_scalar(
        client,
        "SELECT json_object_agg('active', active) FROM typed_json WHERE id = 1",
    )
    .await;
    let agg: serde_json::Value = serde_json::from_str(&agg).unwrap();
    assert_eq!(agg, serde_json::json!({"active": true}));

    let agg_ts = raw_scalar(
        client,
        "SELECT json_object_agg('ts', ts) FROM typed_json WHERE id = 1",
    )
    .await;
    let agg_ts: serde_json::Value = serde_json::from_str(&agg_ts).unwrap();
    assert_eq!(agg_ts, serde_json::json!({"ts": "2024-01-15T14:30:45+00:00"}));

    let agg_text = raw_scalar(client, "SELECT json_agg('true')").await;
    let agg_text: serde_json::Value = serde_json::from_str(&agg_text).unwrap();
    assert_eq!(agg_text, serde_json::json!(["true"]));

    let agg_bool = raw_scalar(
        client,
        "SELECT json_agg(active) FROM typed_json WHERE id = 1",
    )
    .await;
    let agg_bool: serde_json::Value = serde_json::from_str(&agg_bool).unwrap();
    assert_eq!(agg_bool, serde_json::json!([true]));

    let nested_agg = raw_scalar(
        client,
        "SELECT json_build_object('items', json_agg(active)) FROM typed_json WHERE id = 1",
    )
    .await;
    let nested_agg: serde_json::Value = serde_json::from_str(&nested_agg).unwrap();
    assert_eq!(nested_agg, serde_json::json!({"items": [true]}));

    let jsonb_obj = raw_scalar(
        client,
        "SELECT jsonb_build_object('b', active, 'b', false, 'j', j) FROM typed_json WHERE id = 1",
    )
    .await;
    let jsonb_obj: serde_json::Value = serde_json::from_str(&jsonb_obj).unwrap();
    assert_eq!(jsonb_obj, serde_json::json!({"b": false, "j": {"a": 1}}));

    let agg_typed = raw_scalar(
        client,
        "SELECT jsonb_agg(json_build_object('d', d, 'j', j, 'a', arr)) FROM typed_json WHERE id = 1",
    )
    .await;
    let agg_typed: serde_json::Value = serde_json::from_str(&agg_typed).unwrap();
    assert_eq!(
        agg_typed,
        serde_json::json!([{"d": "2024-01-15", "j": {"a": 1}, "a": [1, 2, 3]}])
    );

    let jsonb_agg = raw_scalar(
        client,
        "SELECT jsonb_object_agg('active', active) FROM typed_json WHERE id = 1",
    )
    .await;
    let jsonb_agg: serde_json::Value = serde_json::from_str(&jsonb_agg).unwrap();
    assert_eq!(jsonb_agg, serde_json::json!({"active": true}));

    let row = raw_scalar(
        client,
        "SELECT row_to_json(x) FROM (\
         SELECT active, d, ts, j, arr FROM typed_json WHERE id = 1) x",
    )
    .await;
    let row: serde_json::Value = serde_json::from_str(&row).unwrap();
    assert_eq!(row["active"], serde_json::json!(true));
    assert_eq!(row["d"], serde_json::json!("2024-01-15"));
    assert_eq!(row["ts"], serde_json::json!("2024-01-15T14:30:45+00:00"));
    assert_eq!(row["j"], serde_json::json!({"a": 1}));
    assert_eq!(row["arr"], serde_json::json!([1, 2, 3]));
}


#[tokio::test]
async fn dml_returning_converts_typed_values() {
    let server = setup_typed().await;
    let client = &server.client;

    let updated = raw_scalar(
        client,
        "UPDATE typed_json SET active = false WHERE id = 1 \
         RETURNING json_build_object('active', active, 'd', d)",
    )
    .await;
    let updated: serde_json::Value = serde_json::from_str(&updated).unwrap();
    assert_eq!(
        updated,
        serde_json::json!({"active": false, "d": "2024-01-15"})
    );

    let quoted = raw_scalar(
        client,
        "UPDATE \"typed_json\" SET active = true WHERE id = 1 \
         RETURNING json_build_object('b', active)",
    )
    .await;
    let quoted: serde_json::Value = serde_json::from_str(&quoted).unwrap();
    assert_eq!(quoted, serde_json::json!({"b": true}));
}

#[tokio::test]
async fn extended_typed_parameters_convert_to_json() {
    let server = started_server_for_params().await;
    let client = &server.client;

    let date_stmt = client
        .prepare_typed(
            "SELECT json_build_object('d', $1)",
            &[tokio_postgres::types::Type::DATE],
        )
        .await
        .unwrap();
    let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
    let date_row = client.query(&date_stmt, &[&date]).await.unwrap();
    let date_value: serde_json::Value = date_row[0].get(0);
    assert_eq!(date_value, serde_json::json!({"d": "2024-01-15"}));

    let json_stmt = client
        .prepare_typed(
            "SELECT json_build_object('j', $1)",
            &[tokio_postgres::types::Type::JSONB],
        )
        .await
        .unwrap();
    let json = serde_json::json!({"a": 1});
    let json_row = client.query(&json_stmt, &[&json]).await.unwrap();
    let json_value: serde_json::Value = json_row[0].get(0);
    assert_eq!(json_value, serde_json::json!({"j": {"a": 1}}));

    let ts_stmt = client
        .prepare_typed(
            "SELECT json_build_object('ts', $1)",
            &[tokio_postgres::types::Type::TIMESTAMPTZ],
        )
        .await
        .unwrap();
    let ts = chrono::DateTime::parse_from_rfc3339("2024-01-15T14:30:45Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let ts_row = client.query(&ts_stmt, &[&ts]).await.unwrap();
    let ts_value: serde_json::Value = ts_row[0].get(0);
    assert_eq!(ts_value, serde_json::json!({"ts": "2024-01-15T14:30:45+00:00"}));

    let date_array_stmt = client
        .prepare_typed(
            "SELECT json_build_object('d', $1)",
            &[tokio_postgres::types::Type::DATE_ARRAY],
        )
        .await
        .unwrap();
    let dates = vec![date];
    let date_array_row = client.query(&date_array_stmt, &[&dates]).await.unwrap();
    let date_array_value: serde_json::Value = date_array_row[0].get(0);
    assert_eq!(date_array_value, serde_json::json!({"d": ["2024-01-15"]}));

    let array_stmt = client
        .prepare_typed(
            "SELECT json_build_object('a', $1)",
            &[tokio_postgres::types::Type::INT4_ARRAY],
        )
        .await
        .unwrap();
    let array = vec![1i32, 2, 3];
    let array_row = client.query(&array_stmt, &[&array]).await.unwrap();
    let array_value: serde_json::Value = array_row[0].get(0);
    assert_eq!(array_value, serde_json::json!({"a": [1, 2, 3]}));
}

async fn started_server_for_params() -> common::TestServer {
    setup_typed().await
}
