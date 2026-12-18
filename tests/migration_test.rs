use pgsqlite::migration::{MigrationRunner, MIGRATIONS};
use rusqlite::Connection;
use tempfile::TempDir;

#[test]
fn test_fresh_database_migration() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    
    // Create a fresh database
    let conn = Connection::open(&db_path).unwrap();
    let runner = MigrationRunner::new(conn);
    
    // Check should fail on fresh database
    let check_result = runner.check_schema_version();
    assert!(check_result.is_err());
    assert!(check_result.unwrap_err().to_string().contains("Database schema is outdated"));
    
    // Now run migrations
    let conn = runner.into_connection();
    let mut runner = MigrationRunner::new(conn);
    let applied = runner.run_pending_migrations().unwrap();
    
    // Should apply all migrations
    assert_eq!(applied.len(), MIGRATIONS.len());
    assert_eq!(applied, vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38]);

    // Verify schema version
    let conn = runner.into_connection();
    let version: String = conn.query_row(
        "SELECT value FROM __pgsqlite_metadata WHERE key = 'schema_version'",
        [],
        |row| row.get(0)
    ).unwrap();
    assert_eq!(version, "38");

    // Now check should pass
    let runner2 = MigrationRunner::new(conn);
    assert!(runner2.check_schema_version().is_ok());

    // Verify all tables exist
    let conn = runner2.into_connection();
    let tables: Vec<String> = conn.prepare(
        "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '__pgsqlite_%' ORDER BY name"
    ).unwrap()
    .query_map([], |row| row.get(0)).unwrap()
    .collect::<Result<Vec<_>, _>>().unwrap();
    
    assert!(tables.contains(&"__pgsqlite_enum_types".to_string()));
    assert!(tables.contains(&"__pgsqlite_enum_usage".to_string()));
    assert!(tables.contains(&"__pgsqlite_enum_values".to_string()));
    assert!(tables.contains(&"__pgsqlite_metadata".to_string()));
    assert!(tables.contains(&"__pgsqlite_migration_locks".to_string()));
    assert!(tables.contains(&"__pgsqlite_migrations".to_string()));
    assert!(tables.contains(&"__pgsqlite_schema".to_string()));
    assert!(tables.contains(&"__pgsqlite_array_types".to_string()));
    assert!(tables.contains(&"__pgsqlite_fts_metadata".to_string()));
    assert!(tables.contains(&"__pgsqlite_type_map".to_string()));
    assert!(tables.contains(&"__pgsqlite_comments".to_string()));
}

#[test]
fn test_idempotent_migrations() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    
    // First run
    let conn = Connection::open(&db_path).unwrap();
    let mut runner = MigrationRunner::new(conn);
    let applied = runner.run_pending_migrations().unwrap();
    assert_eq!(applied.len(), 38);
    drop(runner);
    
    // Second run - should apply nothing
    let conn = Connection::open(&db_path).unwrap();
    let mut runner = MigrationRunner::new(conn);
    let applied = runner.run_pending_migrations().unwrap();
    assert_eq!(applied.len(), 0);
}

#[test]
fn test_existing_schema_detection() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    
    // Create a database with the old schema (pre-migration)
    let conn = Connection::open(&db_path).unwrap();
    conn.execute(
        "CREATE TABLE __pgsqlite_schema (
            table_name TEXT NOT NULL,
            column_name TEXT NOT NULL,
            pg_type TEXT NOT NULL,
            sqlite_type TEXT NOT NULL,
            PRIMARY KEY (table_name, column_name)
        )",
        []
    ).unwrap();
    drop(conn);
    
    // Check should fail on pre-migration database
    let conn = Connection::open(&db_path).unwrap();
    let runner = MigrationRunner::new(conn);
    let check_result = runner.check_schema_version();
    assert!(check_result.is_err());
    assert!(check_result.unwrap_err().to_string().contains("Database schema is outdated"));
    
    // Run migrations
    let conn = runner.into_connection();
    let mut runner = MigrationRunner::new(conn);
    let applied = runner.run_pending_migrations().unwrap();
    
    // Should recognize existing schema as version 1 and only apply versions 2-38
    assert_eq!(applied.len(), 37);
    assert_eq!(applied[0], 2);
    assert_eq!(applied[1], 3);
    assert_eq!(applied[2], 4);
    assert_eq!(applied[3], 5);
    assert_eq!(applied[4], 6);
    assert_eq!(applied[5], 7);
    assert_eq!(applied[6], 8);
    assert_eq!(applied[7], 9);
    assert_eq!(applied[8], 10);
    assert_eq!(applied[9], 11);
    assert_eq!(applied[10], 12);
    assert_eq!(applied[25], 27);
    assert_eq!(applied[26], 28);
    assert_eq!(applied[27], 29);
    assert_eq!(applied[28], 30);
    assert_eq!(applied[29], 31);
    assert_eq!(applied[30], 32);
    assert_eq!(applied[31], 33);
    assert_eq!(applied[32], 34);
    assert_eq!(applied[33], 35);
    assert_eq!(applied[34], 36);
    assert_eq!(applied[35], 37);
    assert_eq!(applied[36], 38);

    // Verify final version
    let conn = runner.into_connection();
    let version: String = conn.query_row(
        "SELECT value FROM __pgsqlite_metadata WHERE key = 'schema_version'",
        [],
        |row| row.get(0)
    ).unwrap();
    assert_eq!(version, "38");
    
    // Now check should pass
    let runner2 = MigrationRunner::new(conn);
    assert!(runner2.check_schema_version().is_ok());
}

#[test]
fn test_migration_history() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    
    let conn = Connection::open(&db_path).unwrap();
    let mut runner = MigrationRunner::new(conn);
    runner.run_pending_migrations().unwrap();
    
    // Check migration history
    let conn = runner.into_connection();
    let migrations: Vec<(i32, String, String)> = conn.prepare(
        "SELECT version, name, status FROM __pgsqlite_migrations ORDER BY version"
    ).unwrap()
    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
    .unwrap()
    .collect::<Result<Vec<_>, _>>().unwrap();
    
    assert_eq!(migrations.len(), 38);
    assert_eq!(migrations[0], (1, "initial_schema".to_string(), "completed".to_string()));
    assert_eq!(migrations[1], (2, "enum_type_support".to_string(), "completed".to_string()));
    assert_eq!(migrations[2], (3, "datetime_timezone_support".to_string(), "completed".to_string()));
    assert_eq!(migrations[3], (4, "datetime_integer_storage".to_string(), "completed".to_string()));
    assert_eq!(migrations[4], (5, "pg_catalog_tables".to_string(), "completed".to_string()));
    assert_eq!(migrations[5], (6, "varchar_constraints".to_string(), "completed".to_string()));
    assert_eq!(migrations[6], (7, "numeric_constraints".to_string(), "completed".to_string()));
    assert_eq!(migrations[7], (8, "array_support".to_string(), "completed".to_string()));
    assert_eq!(migrations[8], (9, "fts_support".to_string(), "completed".to_string()));
    assert_eq!(migrations[9], (10, "typcategory_support".to_string(), "completed".to_string()));
    assert_eq!(migrations[10], (11, "fix_catalog_views".to_string(), "completed".to_string()));
    assert_eq!(migrations[25], (26, "enhanced_pg_attribute_support".to_string(), "completed".to_string()));
    assert_eq!(migrations[29], (30, "multi_database_registry".to_string(), "completed".to_string()));
    assert_eq!(migrations[30], (31, "pg_class_exact_namespace".to_string(), "completed".to_string()));
    assert_eq!(migrations[31], (32, "canonical_relation_oids".to_string(), "completed".to_string()));
    assert_eq!(migrations[32], (33, "pg_proc_comment_oids".to_string(), "completed".to_string()));
    assert_eq!(migrations[33], (34, "info_schema_column_lengths".to_string(), "completed".to_string()));
    assert_eq!(migrations[34], (35, "pg_attribute_full_view".to_string(), "completed".to_string()));
    assert_eq!(migrations[35], (36, "view_columns".to_string(), "completed".to_string()));
    assert_eq!(migrations[36], (37, "info_schema_handler_views".to_string(), "completed".to_string()));
    assert_eq!(migrations[37], (38, "pg_stats_view".to_string(), "completed".to_string()));
}

#[test] 
fn test_concurrent_migration_lock() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    
    // First runner acquires lock
    let conn1 = Connection::open(&db_path).unwrap();
    let mut runner1 = MigrationRunner::new(conn1);
    
    // Manually acquire lock to simulate long-running migration
    runner1.run_pending_migrations().unwrap();
    let conn = runner1.into_connection();
    
    // Insert a manual lock that hasn't expired
    let now = chrono::Utc::now().timestamp() as f64;
    conn.execute(
        "INSERT OR REPLACE INTO __pgsqlite_migration_locks (id, locked_by, locked_at, expires_at) 
         VALUES (1, 'test-process', ?1, ?2)",
        rusqlite::params![now, now + 300.0]
    ).unwrap();
    drop(conn);
    
    // Second runner should fail to acquire lock
    let conn2 = Connection::open(&db_path).unwrap();
    let mut runner2 = MigrationRunner::new(conn2);
    let result = runner2.run_pending_migrations();
    
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("Migration lock held"));
}

#[test]
fn test_check_up_to_date_database() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("test.db");
    
    // Create and migrate database
    let conn = Connection::open(&db_path).unwrap();
    let mut runner = MigrationRunner::new(conn);
    runner.run_pending_migrations().unwrap();
    drop(runner);
    
    // Open database again and check version
    let conn = Connection::open(&db_path).unwrap();
    let runner = MigrationRunner::new(conn);
    
    // Check should pass for up-to-date database
    assert!(runner.check_schema_version().is_ok());
}

#[test]
fn test_v29_information_schema_views_are_namespace_aware() {
    let temp_dir = TempDir::new().unwrap();
    let db_path = temp_dir.path().join("v29.db");

    let conn = Connection::open(&db_path).unwrap();
    let mut runner = MigrationRunner::new(conn);
    runner.run_pending_migrations().unwrap();
    let conn = runner.into_connection();

    // The views call UDFs, which the migration runner's connection does not have.
    pgsqlite::functions::register_all_functions(&conn).unwrap();
    conn.pragma_update(None, "trusted_schema", true).unwrap();

    conn.execute_batch(
        "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR(50), amount NUMERIC(10,2));",
    )
    .unwrap();

    // Internal relations are not in public.
    let internal_in_public: i32 = conn
        .query_row(
            "SELECT COUNT(*) FROM information_schema_tables \
             WHERE table_schema = 'public' AND table_name LIKE 'pg\\_%' ESCAPE '\\'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(internal_in_public, 0, "pg_* relations still reported in public");

    let pg_class_schema: String = conn
        .query_row(
            "SELECT table_schema FROM information_schema_tables WHERE table_name = 'pg_class'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(pg_class_schema, "pg_catalog");

    let is_tables_schema: String = conn
        .query_row(
            "SELECT table_schema FROM information_schema_tables \
             WHERE table_name = 'information_schema_tables'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(is_tables_schema, "information_schema");

    // The user table is the only thing in public.
    let public_tables: Vec<String> = conn
        .prepare("SELECT table_name FROM information_schema_tables WHERE table_schema = 'public' ORDER BY table_name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(public_tables, vec!["customers".to_string()]);

    // Column metadata the old view lost.
    let (dt, len): (String, Option<i32>) = conn
        .query_row(
            "SELECT data_type, character_maximum_length FROM information_schema_columns \
             WHERE table_name = 'customers' AND column_name = 'name'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(dt, "character varying");
    assert_eq!(len, Some(50));

    let (p, s): (Option<i32>, Option<i32>) = conn
        .query_row(
            "SELECT numeric_precision, numeric_scale FROM information_schema_columns \
             WHERE table_name = 'customers' AND column_name = 'amount'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((p, s), (Some(10), Some(2)));

    // INTEGER PRIMARY KEY is NOT NULL, which the v14 view got wrong.
    let nullable: String = conn
        .query_row(
            "SELECT is_nullable FROM information_schema_columns \
             WHERE table_name = 'customers' AND column_name = 'id'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(nullable, "NO");
}