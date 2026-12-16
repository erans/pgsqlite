mod common;
use common::setup_test_server_with_init;

async fn setup() -> common::TestServer {
    setup_test_server_with_init(|db| {
        Box::pin(async move {
            db.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)").await?;
            db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER)").await?;
            db.execute("CREATE TABLE empty_table (id INTEGER)").await?;
            db.execute("CREATE TABLE defaults_table (id INTEGER PRIMARY KEY, val TEXT DEFAULT 'x')").await?;
            db.execute("CREATE TABLE format_type (id INTEGER)").await?;
            db.execute("CREATE TABLE pg_myreport (id INTEGER PRIMARY KEY)").await?;
            db.execute("CREATE TABLE information_schema_export (id INTEGER PRIMARY KEY)").await?;
            Ok(())
        })
    }).await
}

#[tokio::test]
async fn test_catalog_join_with_pg_get_constraintdef_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, pg_get_constraintdef(con.oid) \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         WHERE c.relname = 'customers' ORDER BY c.relname",
        &[],
    ).await.expect("catalog join with pg_get_constraintdef should succeed");

    assert!(!rows.is_empty(), "expected customers constraint row");
    for row in &rows {
        assert_eq!(row.get::<_, String>(0), "customers");
    }
}

#[tokio::test]
async fn test_catalog_join_with_namespace_and_constraintdef_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, pg_get_constraintdef(con.oid) \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = 'public' AND c.relname = 'customers'",
        &[],
    ).await.expect("catalog join with pg_namespace + system function should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "customers");
}

#[tokio::test]
async fn test_catalog_join_with_pg_attrdef_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT a.attname, format_type(a.atttypid, -1) \
         FROM pg_attribute a JOIN pg_attrdef d \
           ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
         WHERE a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("pg_attribute JOIN pg_attrdef with format_type should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "val");
}

#[tokio::test]
async fn test_catalog_join_with_format_type_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, format_type(a.atttypid, -1) \
         FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid \
         WHERE c.relname = 'customers' ORDER BY a.attnum",
        &[],
    ).await.expect("catalog join with format_type should succeed");

    assert_eq!(rows.len(), 2, "customers has two columns");
    for row in &rows {
        assert_eq!(row.get::<_, String>(0), "customers");
    }
}

#[tokio::test]
async fn test_pg_attrdef_join_with_pg_get_expr_is_not_shortcut() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT a.attname, pg_get_expr(d.adbin, d.adrelid) \
         FROM pg_attribute a JOIN pg_attrdef d \
           ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
         WHERE a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("pg_attrdef + pg_get_expr join must execute via SQLite");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "val");

    let joined = server.client.query(
        "SELECT a.attname, d.adnum, pg_get_expr(d.adbin, d.adrelid) \
         FROM pg_attribute a JOIN pg_attrdef d \
           ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
         JOIN pg_class c ON c.oid = a.attrelid \
         WHERE c.relname = 'defaults_table' AND a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("pg_attrdef + pg_get_expr JOIN with relname must reach SQLite");
    assert_eq!(joined.len(), 1);
    assert_eq!(joined[0].get::<_, String>(0), "val");
    let _adnum: String = joined[0].get(1);
    let _expr: Option<String> = joined[0].get(2);

    let nested = server.client.query(
        "SELECT a.attname, d.adnum, pg_get_expr(d.adbin, d.adrelid) \
         FROM (pg_attribute a JOIN pg_attrdef d \
                 ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
               JOIN pg_class c ON c.oid = a.attrelid AND 1 = 0) \
         WHERE c.relname = 'defaults_table' AND a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("parenthesized join must reach SQLite and preserve join predicate");
    assert!(nested.is_empty(), "false join predicate must produce no rows");
}

#[tokio::test]
async fn test_catalog_comma_join_with_uppercase_format_type() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT a.attname, FORMAT_TYPE(a.atttypid, -1) \
         FROM pg_attribute a, pg_attrdef d \
         WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum \
           AND a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("comma join with uppercase FORMAT_TYPE should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "val");
}

#[tokio::test]
async fn test_cte_over_handler_only_catalog_does_not_delegate_to_sqlite() {
    let server = setup().await;
    let result = server.client.simple_query(
        "WITH ts AS (SELECT oid FROM pg_tablespace) \
         SELECT a.attname, format_type(a.atttypid, -1) \
         FROM pg_attribute a JOIN pg_attrdef d \
           ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
         WHERE a.attname = 'val' AND d.adsrc LIKE '%x%' \
           AND EXISTS (SELECT 1 FROM ts)",
    ).await;
    let err = result.expect_err("handler-only CTE relation should return an explicit unsupported error");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_user_table_join_with_system_function_executes_in_sqlite() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT u.id, format_type(a.atttypid, -1) \
         FROM customers u JOIN pg_attribute a ON a.attrelid = to_regclass('customers') \
         WHERE u.id = 1 AND a.attname = 'id'",
        &[],
    ).await;
    assert!(result.is_ok(), "user table + catalog join should execute in SQLite: {:?}", result.err());
}

#[tokio::test]
async fn test_translated_catalog_join_applies_casts_on_session_connection() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_constraint con ON c.oid::text = con.conrelid \
         WHERE c.relname = 'customers'",
        &[],
    ).await.expect("translated routed catalog join should apply casts");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "customers");
}

#[tokio::test]
async fn test_pg_table_is_visible_join_predicate_is_not_discarded() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT pg_class.relname FROM pg_class JOIN pg_tablespace \
         ON pg_table_is_visible(pg_class.oid) AND 1 = 0 \
         WHERE pg_class.relname = 'customers'",
        &[],
    ).await;
    let err = result.expect_err("false join over handler-only catalog must not return customers");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_cte_only_join_without_outer_from_returns_unsupported_error() {
    let server = setup().await;
    let result = server.client.simple_query(
        "WITH x AS (SELECT a.attname FROM pg_attribute a JOIN pg_tablespace t ON 1 = 0) \
         SELECT EXISTS (SELECT 1 FROM x)",
    ).await;
    let err = result.expect_err("CTE-only unbacked join must return unsupported error");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_nested_cte_shadow_does_not_hide_handler_only_relation() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT a.attname FROM pg_attribute a JOIN pg_tablespace t ON 1 = 0 \
         WHERE EXISTS (WITH pg_tablespace AS (SELECT 1) SELECT 1)",
        &[],
    ).await;
    let err = result.expect_err("nested CTE shadow must not make real pg_tablespace look backed");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_set_operation_join_returns_unsupported_error() {
    let server = setup().await;
    let result = server.client.simple_query(
        "SELECT a.attname FROM pg_attribute a JOIN pg_tablespace t ON 1 = 0 \
         UNION ALL SELECT 'x'",
    ).await;
    let err = result.expect_err("set-operation unbacked join must return unsupported error");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_derived_relation_join_with_format_type_is_sqlite_routable() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT format_type(25, -1) FROM (SELECT 1) a JOIN (SELECT 1) b ON true",
        &[],
    ).await.expect("derived-only join with format_type should execute in SQLite");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "text");
}

#[tokio::test]
async fn test_pg_type_namespace_join_qualifier_aware_where_is_correct() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT t.typname FROM pg_type t JOIN pg_namespace n \
         ON t.typnamespace = n.oid WHERE n.oid = 11 ORDER BY t.typname LIMIT 1",
        &[],
    ).await.expect("namespace-qualified filter should be evaluated in SQLite");
    assert_eq!(rows.len(), 1);
    let name: String = rows[0].get(0);
    assert!(!name.is_empty());
}

#[tokio::test]
async fn test_pg_type_namespace_join_projection_uses_sqlite_when_needed() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT CAST(n.oid AS TEXT) FROM pg_type t JOIN pg_namespace n \
         ON t.typnamespace = n.oid WHERE t.oid = 25",
        &[],
    ).await.expect("namespace projection should execute in SQLite");
    assert_eq!(rows.len(), 1);
    let ns_oid: String = rows[0].get(0);
    assert_eq!(ns_oid, "11");
}

#[tokio::test]
async fn test_pg_type_namespace_join_evaluates_namespace_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT t.typname FROM pg_type t JOIN pg_namespace n \
         ON t.typnamespace = n.oid WHERE n.nspname = 'public'",
        &[],
    ).await.expect("pg_type/pg_namespace join should execute in SQLite");
    assert!(rows.is_empty(), "built-in types are in pg_catalog, not public");
}

#[tokio::test]
async fn test_unavailable_information_schema_join_is_rejected() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT format_type(a.atttypid, -1) FROM information_schema.applicable_roles r \
         JOIN pg_attribute a ON 1 = 0",
        &[],
    ).await;
    let err = result.expect_err("unavailable information_schema relation must be rejected");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_pg_type_join_with_false_pg_range_predicate_is_rejected() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT t.typname FROM pg_type t JOIN pg_range r ON 1 = 0",
        &[],
    ).await;
    let err = result.expect_err("false pg_type/pg_range join must be rejected");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_pg_type_join_with_pg_namespace_false_predicate_evaluates_in_sqlite() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT t.typname FROM pg_type t JOIN pg_namespace n ON 1 = 0",
        &[],
    ).await.expect("pg_type + pg_namespace join should execute in SQLite");
    assert!(rows.is_empty(), "false join predicate must produce no rows");
}

#[tokio::test]
async fn test_pg_type_join_with_handler_only_table_is_rejected() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT t.typname FROM pg_type t JOIN pg_tablespace s ON 1 = 0",
        &[],
    ).await;
    let err = result.expect_err("pg_type join over handler-only table must be rejected");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_pg_extension_join_returns_explicit_unsupported_error() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT format_type(a.atttypid, -1) FROM pg_extension e \
         JOIN pg_attribute a ON 1 = 0",
        &[],
    ).await;
    let err = result.expect_err("virtual-only catalog join must return explicit unsupported error");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_pg_catalog_join_uses_session_connection_for_temp_tables() {
    let server = setup().await;
    server.client.execute("CREATE TEMP TABLE temp_session_tbl (id INTEGER)", &[]).await.unwrap();
    server.client.execute("INSERT INTO temp_session_tbl VALUES (1)", &[]).await.unwrap();
    let rows = server.client.query(
        "SELECT t.id, format_type(25, -1) \
         FROM temp_session_tbl t JOIN pg_catalog.pg_class c ON c.relname = 'customers' \
         WHERE t.id = 1",
        &[],
    ).await.expect("translated catalog join should execute on session connection");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "1");
}

#[tokio::test]
async fn test_alias_named_like_system_function_does_not_trigger_shortcut() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT c.relname AS PG_TABLE_IS_VISIBLE \
         FROM pg_class c JOIN pg_tablespace t ON 1 = 0 \
         WHERE pg_class.relname = 'customers'",
        &[],
    ).await;
    if let Ok(rows) = result {
        assert!(!rows.iter().any(|r| r.get::<_, String>(0) == "customers"),
            "alias named like a system function must not trigger the existence shortcut");
    }
}

#[tokio::test]
async fn test_to_regclass_in_join_constraint_is_detected() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT a.attname FROM pg_attribute a JOIN pg_tablespace t \
         ON to_regclass('customers') IS NOT NULL",
        &[],
    ).await;
    let err = result.expect_err("unbacked join with to_regclass must not fall through");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_user_tables_with_catalog_like_prefixes_remain_sqlite_routable() {
    let server = setup().await;
    for table in ["pg_myreport", "information_schema_export"] {
        let result = server.client.query(
            &format!(
                "SELECT u.id, format_type(a.atttypid, -1) \
                 FROM {table} u JOIN pg_attribute a ON a.attrelid = to_regclass('{table}') \
                 WHERE u.id = 1 AND a.attname = 'id'"
            ),
            &[],
        ).await;
        assert!(result.is_ok(), "{table} should be treated as SQLite-routable: {:?}", result.err());
    }
}

#[tokio::test]
async fn test_system_function_in_join_constraint_is_detected() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT a.attname FROM pg_attribute a JOIN pg_tablespace t \
         ON to_regtype('integer') IS NOT NULL",
        &[],
    ).await;
    let err = result.expect_err("unbacked join with system function in ON must not fall through");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_pg_table_is_visible_processed_join_does_not_fall_through_to_handler() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT a.attname FROM pg_attribute a JOIN pg_stats s ON 1 = 0 \
         WHERE pg_table_is_visible(a.attrelid)",
        &[],
    ).await;
    let err = result.expect_err("unbacked join must not fall through to per-table handler");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_literal_named_like_system_function_is_not_treated_as_function() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT c.relname FROM pg_class c JOIN pg_tablespace t ON 1 = 1 \
         WHERE c.relname = 'format_type'",
        &[],
    ).await;
    if let Err(err) = result {
        assert!(
            !err.to_string().contains("unsupported catalog JOIN with system function"),
            "string literal must not trigger system-function routing: {err}"
        );
    }
}

#[tokio::test]
async fn test_information_schema_join_with_format_type_uses_sqlite() {
    let server = setup().await;
    let result = server.client.query(
        "SELECT c.table_name, format_type(a.atttypid, -1) \
         FROM information_schema.columns c \
         JOIN pg_attribute a ON a.attrelid = to_regclass(c.table_name) AND a.attname = c.column_name \
         WHERE c.table_name = 'customers' ORDER BY c.ordinal_position",
        &[],
    ).await;
    assert!(result.is_ok(), "information_schema + pg_attribute SQLite join should succeed: {:?}", result.err());
}

#[tokio::test]
async fn test_pg_attrdef_comma_join_with_relname_is_not_shortcut() {
    let server = setup().await;
    let joined = server.client.query(
        "SELECT a.attname, d.adnum, pg_get_expr(d.adbin, d.adrelid) \
         FROM pg_attribute a, pg_attrdef d, pg_class c \
         WHERE d.adrelid = a.attrelid AND d.adnum = a.attnum AND c.oid = a.attrelid \
           AND c.relname = 'defaults_table' AND a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("comma join over pg_attrdef must reach SQLite");
    assert_eq!(joined.len(), 1);
    assert_eq!(joined[0].get::<_, String>(0), "val");
    let _adnum: String = joined[0].get(1);
    let _expr: Option<String> = joined[0].get(2);

    let nested = server.client.query(
        "SELECT a.attname, d.adnum, pg_get_expr(d.adbin, d.adrelid) \
         FROM (pg_attribute a JOIN pg_attrdef d \
                 ON d.adrelid = a.attrelid AND d.adnum = a.attnum \
               JOIN pg_class c ON c.oid = a.attrelid AND 1 = 0) \
         WHERE c.relname = 'defaults_table' AND a.attname = 'val' AND d.adsrc LIKE '%x%'",
        &[],
    ).await.expect("parenthesized join must reach SQLite and preserve join predicate");
    assert!(nested.is_empty(), "false join predicate must produce no rows");
}

#[tokio::test]
async fn test_nested_join_system_function_in_cte_does_not_fall_through() {
    let server = setup().await;
    let result = server.client.simple_query(
        "WITH nested AS ( \
           SELECT a.attrelid FROM pg_attribute a JOIN pg_tablespace t \
             ON to_regtype('integer') IS NOT NULL) \
         SELECT a.attname FROM pg_attribute a \
         WHERE EXISTS (SELECT 1 FROM nested n WHERE n.attrelid = a.attrelid)",
    ).await;
    let err = result.expect_err("nested unbacked join must not fall through to handler");
    assert!(
        err.to_string().contains("unsupported catalog JOIN"),
        "expected explicit unsupported error, got: {err}"
    );
}

#[tokio::test]
async fn test_catalog_join_with_pg_table_is_visible_keeps_join_predicate() {
    let server = setup().await;
    let rows = server.client.query(
        "SELECT c.relname, con.conname \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         WHERE pg_table_is_visible(c.oid) AND c.relname = 'customers'",
        &[],
    ).await.expect("catalog join with pg_table_is_visible should succeed");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "customers");
    assert_eq!(rows[0].get::<_, String>(1), "customers_pkey");

    let empty = server.client.query(
        "SELECT c.relname, con.conname \
         FROM pg_class c JOIN pg_constraint con ON con.conrelid = c.oid \
         WHERE pg_table_is_visible(c.oid) AND c.relname = 'empty_table'",
        &[],
    ).await.expect("join for constraint-less table should succeed");
    assert!(empty.is_empty(), "table with no constraints must not produce a constraint row");
}
