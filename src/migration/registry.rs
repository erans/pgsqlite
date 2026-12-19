use super::{Migration, MigrationAction};
use rusqlite::{Connection, OptionalExtension};
use lazy_static::lazy_static;
use std::collections::BTreeMap;

lazy_static! {
    pub static ref MIGRATIONS: BTreeMap<u32, Migration> = {
        let mut registry = BTreeMap::new();
        
        // Register all migrations
        register_v1_initial_schema(&mut registry);
        register_v2_enum_support(&mut registry);
        register_v3_datetime_support(&mut registry);
        register_v4_datetime_integer_storage(&mut registry);
        register_v5_pg_catalog_tables(&mut registry);
        register_v6_varchar_constraints(&mut registry);
        register_v7_numeric_constraints(&mut registry);
        register_v8_array_support(&mut registry);
        register_v9_fts_support(&mut registry);
        register_v10_typcategory_support(&mut registry);
        register_v11_fix_catalog_views(&mut registry);
        register_v12_comment_system(&mut registry);
        register_v13_pg_stat_views(&mut registry);
        register_v14_information_schema_views(&mut registry);
        register_v15_pg_depend_support(&mut registry);
        register_v16_pg_proc_support(&mut registry);
        register_v17_pg_description_support(&mut registry);
        register_v18_pg_roles_user_support(&mut registry);
        register_v19_pg_stats_support(&mut registry);
        register_v20_information_schema_routines_support(&mut registry);
        register_v21_information_schema_views_support(&mut registry);
        register_v22_information_schema_referential_constraints_support(&mut registry);
        register_v23_information_schema_check_constraints_support(&mut registry);
        register_v24_pg_tablespace_support(&mut registry);
        register_v25_information_schema_triggers_support(&mut registry);
        register_v26_enhanced_pg_attribute_support(&mut registry);
        register_v27_fix_pg_proc_types(&mut registry);
        register_v28_pg_class_full_columns(&mut registry);
        register_v29_information_schema_namespace(&mut registry);
        register_v30_multi_database_registry(&mut registry);
        register_v31_pg_class_exact_namespace(&mut registry);
        register_v32_canonical_relation_oids(&mut registry);
        register_v33_pg_proc_comment_oids(&mut registry);
        register_v34_info_schema_column_lengths(&mut registry);
        register_v35_pg_attribute_full_view(&mut registry);
        register_v36_view_columns(&mut registry);
        register_v37_info_schema_handler_views(&mut registry);
        register_v38_pg_stats_view(&mut registry);

        registry
    };
}

/// Version 1: Initial schema
fn register_v1_initial_schema(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(1, Migration {
        version: 1,
        name: "initial_schema",
        description: "Create initial pgsqlite system tables",
        up: MigrationAction::Sql(r#"
            -- Core schema tracking (matching existing structure)
            CREATE TABLE IF NOT EXISTS __pgsqlite_schema (
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                pg_type TEXT NOT NULL,
                sqlite_type TEXT NOT NULL,
                PRIMARY KEY (table_name, column_name)
            );
            
            -- System metadata
            CREATE TABLE IF NOT EXISTS __pgsqlite_metadata (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                created_at REAL DEFAULT (strftime('%s', 'now')),
                updated_at REAL DEFAULT (strftime('%s', 'now'))
            );
            
            -- Migration tracking
            CREATE TABLE IF NOT EXISTS __pgsqlite_migrations (
                version INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                description TEXT,
                applied_at REAL NOT NULL,
                execution_time_ms INTEGER,
                checksum TEXT NOT NULL,
                status TEXT CHECK(status IN ('pending', 'running', 'completed', 'failed', 'rolled_back')),
                error_message TEXT,
                rolled_back_at REAL
            );
            
            -- Migration locks table (prevent concurrent migrations)
            CREATE TABLE IF NOT EXISTS __pgsqlite_migration_locks (
                id INTEGER PRIMARY KEY CHECK (id = 1),  -- Only one row allowed
                locked_by TEXT NOT NULL,  -- Process/connection identifier
                locked_at REAL NOT NULL,
                expires_at REAL NOT NULL  -- Timeout for stale locks
            );
            
            -- Set initial version
            INSERT INTO __pgsqlite_metadata (key, value) VALUES 
                ('schema_version', '1'),
                ('pgsqlite_version', '0.1.0');
        "#),
        down: None,  // Cannot rollback initial schema
        dependencies: vec![],
    });
}

/// Version 2: ENUM support (matching existing schema)
fn register_v2_enum_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(2, Migration {
        version: 2,
        name: "enum_type_support",
        description: "Add PostgreSQL ENUM type support",
        up: MigrationAction::SqlBatch(&[
            r#"
            -- Track ENUM type definitions
            CREATE TABLE IF NOT EXISTS __pgsqlite_enum_types (
                type_oid INTEGER PRIMARY KEY,
                type_name TEXT NOT NULL UNIQUE,
                namespace_oid INTEGER DEFAULT 2200, -- public schema
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            "#,
            r#"
            -- Track ENUM values with ordering
            CREATE TABLE IF NOT EXISTS __pgsqlite_enum_values (
                value_oid INTEGER PRIMARY KEY,
                type_oid INTEGER NOT NULL,
                label TEXT NOT NULL,
                sort_order REAL NOT NULL,
                FOREIGN KEY (type_oid) REFERENCES __pgsqlite_enum_types(type_oid),
                UNIQUE (type_oid, label)
            );
            "#,
            r#"
            -- Index for efficient lookups
            CREATE INDEX IF NOT EXISTS idx_enum_values_type ON __pgsqlite_enum_values(type_oid);
            CREATE INDEX IF NOT EXISTS idx_enum_values_label ON __pgsqlite_enum_values(type_oid, label);
            "#,
            r#"
            -- Track ENUM usage in tables
            CREATE TABLE IF NOT EXISTS __pgsqlite_enum_usage (
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                enum_type TEXT NOT NULL,
                PRIMARY KEY (table_name, column_name),
                FOREIGN KEY (enum_type) REFERENCES __pgsqlite_enum_types(type_name) ON DELETE CASCADE
            );
            "#,
            r#"
            -- Update schema version
            UPDATE __pgsqlite_metadata 
            SET value = '2', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            DROP TABLE IF EXISTS __pgsqlite_enum_usage;
            DROP INDEX IF EXISTS idx_enum_values_label;
            DROP INDEX IF EXISTS idx_enum_values_type;
            DROP TABLE IF EXISTS __pgsqlite_enum_values;
            DROP TABLE IF EXISTS __pgsqlite_enum_types;
            UPDATE __pgsqlite_metadata 
            SET value = '1', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![1],
    });
}

/// Version 3: DateTime and Timezone support
fn register_v3_datetime_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(3, Migration {
        version: 3,
        name: "datetime_timezone_support",
        description: "Add datetime format and timezone metadata for PostgreSQL datetime types",
        up: MigrationAction::SqlBatch(&[
            r#"
            -- Add datetime format column to track which PostgreSQL datetime type is used
            ALTER TABLE __pgsqlite_schema ADD COLUMN datetime_format TEXT;
            "#,
            r#"
            -- Add timezone offset column for TIMETZ type (stores offset in seconds from UTC)
            ALTER TABLE __pgsqlite_schema ADD COLUMN timezone_offset INTEGER;
            "#,
            r#"
            -- Create datetime conversion cache table for performance
            CREATE TABLE IF NOT EXISTS __pgsqlite_datetime_cache (
                query_hash TEXT NOT NULL,
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                has_datetime BOOLEAN NOT NULL,
                datetime_columns TEXT,  -- JSON array of datetime column info
                PRIMARY KEY (query_hash, table_name, column_name)
            );
            "#,
            r#"
            -- Index for efficient cache lookups
            CREATE INDEX IF NOT EXISTS idx_datetime_cache_table 
            ON __pgsqlite_datetime_cache(table_name);
            "#,
            r#"
            -- Track session timezone settings
            CREATE TABLE IF NOT EXISTS __pgsqlite_session_settings (
                session_id TEXT PRIMARY KEY,
                timezone TEXT DEFAULT 'UTC',
                timezone_offset_seconds INTEGER DEFAULT 0,
                datestyle TEXT DEFAULT 'ISO, MDY',
                created_at REAL DEFAULT (strftime('%s', 'now')),
                updated_at REAL DEFAULT (strftime('%s', 'now'))
            );
            "#,
            r#"
            -- Update schema version
            UPDATE __pgsqlite_metadata 
            SET value = '3', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Note: SQLite doesn't support DROP COLUMN in older versions
            -- We would need to recreate the table without the columns
            DROP TABLE IF EXISTS __pgsqlite_session_settings;
            DROP INDEX IF EXISTS idx_datetime_cache_table;
            DROP TABLE IF EXISTS __pgsqlite_datetime_cache;
            
            -- For __pgsqlite_schema, we'd need to recreate it without the new columns
            -- This is left as an exercise since downgrade is rarely needed
            
            UPDATE __pgsqlite_metadata 
            SET value = '2', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![2],
    });
}

/// Version 4: Convert datetime storage from REAL/TEXT to INTEGER microseconds
fn register_v4_datetime_integer_storage(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(4, Migration {
        version: 4,
        name: "datetime_integer_storage",
        description: "Convert all datetime types to INTEGER storage using microseconds",
        up: MigrationAction::SqlBatch(&[
            // Update type mappings in __pgsqlite_schema
            r#"
            UPDATE __pgsqlite_schema 
            SET sqlite_type = 'INTEGER'
            WHERE pg_type IN ('DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMPTZ', 
                              'date', 'time', 'timestamp', 'timestamptz',
                              'timestamp with time zone', 'timestamp without time zone',
                              'time with time zone', 'time without time zone',
                              'timetz', 'interval');
            "#,
            
            // Note: Data conversion would happen here in a real migration
            // Since we're not supporting backwards compatibility, existing databases
            // would need to be recreated or have their data converted separately
            
            r#"
            -- Update schema version
            UPDATE __pgsqlite_metadata 
            SET value = '4', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: None, // No backwards compatibility needed
        dependencies: vec![3],
    });
}

/// Version 5: PostgreSQL Catalog Tables
fn register_v5_pg_catalog_tables(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(5, Migration {
        version: 5,
        name: "pg_catalog_tables",
        description: "Create PostgreSQL-compatible catalog tables and views for psql compatibility",
        up: MigrationAction::Combined {
            pre_sql: Some(r#"
                -- pg_namespace view (schemas)
                CREATE VIEW IF NOT EXISTS pg_namespace AS
                SELECT 
                    11 as oid,
                    'pg_catalog' as nspname,
                    10 as nspowner,
                    NULL as nspacl
                UNION ALL
                SELECT 
                    2200 as oid,
                    'public' as nspname,
                    10 as nspowner,
                    NULL as nspacl;
                
                -- pg_am view (access methods)
                CREATE VIEW IF NOT EXISTS pg_am AS
                SELECT 
                    403 as oid,
                    'btree' as amname,
                    'i' as amtype;
                
                -- pg_type view (data types)
                CREATE VIEW IF NOT EXISTS pg_type AS
                SELECT 
                    oid,
                    typname,
                    typtype,
                    typelem,
                    typbasetype,
                    typnamespace
                FROM (
                    -- Basic types
                    SELECT 16 as oid, 'bool' as typname, 'b' as typtype, 0 as typelem, 0 as typbasetype, 11 as typnamespace
                    UNION ALL SELECT 17, 'bytea', 'b', 0, 0, 11
                    UNION ALL SELECT 20, 'int8', 'b', 0, 0, 11
                    UNION ALL SELECT 21, 'int2', 'b', 0, 0, 11
                    UNION ALL SELECT 23, 'int4', 'b', 0, 0, 11
                    UNION ALL SELECT 25, 'text', 'b', 0, 0, 11
                    UNION ALL SELECT 114, 'json', 'b', 0, 0, 11
                    UNION ALL SELECT 700, 'float4', 'b', 0, 0, 11
                    UNION ALL SELECT 701, 'float8', 'b', 0, 0, 11
                    UNION ALL SELECT 1042, 'char', 'b', 0, 0, 11
                    UNION ALL SELECT 1043, 'varchar', 'b', 0, 0, 11
                    UNION ALL SELECT 1082, 'date', 'b', 0, 0, 11
                    UNION ALL SELECT 1083, 'time', 'b', 0, 0, 11
                    UNION ALL SELECT 1114, 'timestamp', 'b', 0, 0, 11
                    UNION ALL SELECT 1184, 'timestamptz', 'b', 0, 0, 11
                    UNION ALL SELECT 1700, 'numeric', 'b', 0, 0, 11
                    UNION ALL SELECT 2950, 'uuid', 'b', 0, 0, 11
                    UNION ALL SELECT 3802, 'jsonb', 'b', 0, 0, 11
                );
                
                -- pg_attribute view (column information)
                CREATE VIEW IF NOT EXISTS pg_attribute AS
                SELECT 
                    CAST(
                    (
                        (unicode(substr(m.name, 1, 1)) * 1000000) +
                        (unicode(substr(m.name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(m.name || '  ', 3, 1)) * 100) +
                        (length(m.name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as attrelid,     -- table OID
                    p.cid + 1 as attnum,                             -- column number (1-based)
                    p.name as attname,                               -- column name
                    CASE 
                        WHEN p.type LIKE '%INT%' THEN 23            -- int4
                        WHEN p.type LIKE '%CHAR%' THEN 1043         -- varchar
                        WHEN p.type LIKE '%TEXT%' THEN 25           -- text
                        WHEN p.type LIKE '%REAL%' OR p.type LIKE '%FLOA%' OR p.type LIKE '%DOUB%' THEN 701  -- float8
                        WHEN p.type LIKE '%NUMERIC%' OR p.type LIKE '%DECIMAL%' THEN 1700  -- numeric
                        WHEN p.type LIKE '%DATE%' THEN 1082         -- date
                        WHEN p.type LIKE '%TIME%' THEN 1083         -- time
                        ELSE 25                                      -- default to text
                    END as atttypid,                                -- type OID
                    -1 as attstattarget,
                    -1 as attlen,
                    p.cid + 1 as attnum,
                    0 as attndims,
                    -1 as attcacheoff,
                    -1 as atttypmod,
                    'f' as attbyval,
                    's' as attstorage,
                    'p' as attalign,
                    CASE WHEN p."notnull" = 1 THEN 't' ELSE 'f' END as attnotnull,
                    'f' as atthasdef,
                    'f' as atthasmissing,
                    '' as attidentity,
                    '' as attgenerated,
                    'f' as attisdropped,
                    't' as attislocal,
                    0 as attinhcount,
                    0 as attcollation,
                    NULL as attacl,
                    NULL as attoptions,
                    NULL as attfdwoptions,
                    NULL as attmissingval
                FROM sqlite_master m
                JOIN pragma_table_info(m.name) p
                WHERE m.type = 'table'
                  AND m.name NOT LIKE 'sqlite_%'
                  AND m.name NOT LIKE '__pgsqlite_%';
                
                -- Enhanced pg_class view that works with JOINs
                CREATE VIEW IF NOT EXISTS pg_class AS
                SELECT 
                    -- Generate stable OID from table name using SQLite built-in functions
                    -- Cast to TEXT to handle both numeric and string comparisons
                    CAST(
                        (
                            (unicode(substr(name, 1, 1)) * 1000000) +
                            (unicode(substr(name || ' ', 2, 1)) * 10000) +
                            (unicode(substr(name || '  ', 3, 1)) * 100) +
                            (length(name) * 7)
                        ) % 1000000 + 16384
                    AS TEXT) as oid,
                    name as relname,
                    2200 as relnamespace,  -- public schema
                    CASE 
                        WHEN type = 'table' THEN 'r'
                        WHEN type = 'view' THEN 'v'
                        WHEN type = 'index' THEN 'i'
                    END as relkind,
                    10 as relowner,
                    CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                    0 as relfilenode,
                    0 as reltablespace,
                    0 as relpages,
                    -1 as reltuples,
                    0 as relallvisible,
                    0 as reltoastrelid,
                    CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                    'f' as relisshared,
                    'p' as relpersistence,
                    CAST(
                        (
                            (unicode(substr(name || '_type', 1, 1)) * 1000000) +
                            (unicode(substr(name || '_type' || ' ', 2, 1)) * 10000) +
                            (unicode(substr(name || '_type' || '  ', 3, 1)) * 100) +
                            (length(name || '_type') * 7)
                        ) % 1000000 + 16384
                    AS TEXT) as reltype,
                    0 as reloftype,
                    0 as relnatts,
                    0 as relchecks,
                    'f' as relhasrules,
                    'f' as relhastriggers,
                    'f' as relhassubclass,
                    'f' as relrowsecurity,
                    'f' as relforcerowsecurity,
                    't' as relispopulated,
                    'd' as relreplident,
                    'f' as relispartition,
                    0 as relrewrite,
                    0 as relfrozenxid,
                    0 as relminmxid,
                    NULL as relacl,
                    NULL as reloptions,
                    NULL as relpartbound
                FROM sqlite_master
                WHERE type IN ('table', 'view', 'index')
                  AND name NOT LIKE 'sqlite_%'
                  AND name NOT LIKE '__pgsqlite_%';
                
                -- pg_constraint table for constraints
                CREATE TABLE IF NOT EXISTS pg_constraint (
                    oid TEXT PRIMARY KEY,
                    conname TEXT NOT NULL,
                    connamespace INTEGER DEFAULT 2200,
                    contype CHAR(1) NOT NULL,  -- 'p' primary, 'u' unique, 'c' check, 'f' foreign
                    condeferrable BOOLEAN DEFAULT 0,
                    condeferred BOOLEAN DEFAULT 0,
                    convalidated BOOLEAN DEFAULT 1,
                    conrelid TEXT NOT NULL,  -- table OID
                    contypid INTEGER DEFAULT 0,
                    conindid INTEGER DEFAULT 0,  -- index OID for unique/primary
                    conparentid INTEGER DEFAULT 0,
                    confrelid TEXT DEFAULT '0', -- referenced table for foreign keys (TEXT to match pg_class.oid)
                    confupdtype CHAR(1) DEFAULT ' ',
                    confdeltype CHAR(1) DEFAULT ' ',
                    confmatchtype CHAR(1) DEFAULT ' ',
                    conislocal BOOLEAN DEFAULT 1,
                    coninhcount INTEGER DEFAULT 0,
                    connoinherit BOOLEAN DEFAULT 0,
                    conkey TEXT,    -- column numbers as comma-separated list
                    confkey TEXT,   -- referenced columns
                    conpfeqop TEXT,
                    conppeqop TEXT,
                    conffeqop TEXT,
                    conexclop TEXT,
                    conbin TEXT,    -- expression tree
                    consrc TEXT     -- human-readable
                );
                
                -- pg_attrdef table for column defaults
                CREATE TABLE IF NOT EXISTS pg_attrdef (
                    oid TEXT PRIMARY KEY,
                    adrelid TEXT NOT NULL,    -- table OID
                    adnum SMALLINT NOT NULL,     -- column number
                    adbin TEXT,                  -- expression tree
                    adsrc TEXT                   -- human-readable default
                );
                
                -- pg_index table for indexes
                CREATE TABLE IF NOT EXISTS pg_index (
                    indexrelid TEXT PRIMARY KEY,  -- index OID
                    indrelid TEXT NOT NULL,       -- table OID
                    indnatts SMALLINT NOT NULL,
                    indnkeyatts SMALLINT NOT NULL,
                    indisunique BOOLEAN DEFAULT 0,
                    indisprimary BOOLEAN DEFAULT 0,
                    indisexclusion BOOLEAN DEFAULT 0,
                    indimmediate BOOLEAN DEFAULT 1,
                    indisclustered BOOLEAN DEFAULT 0,
                    indisvalid BOOLEAN DEFAULT 1,
                    indcheckxmin BOOLEAN DEFAULT 0,
                    indisready BOOLEAN DEFAULT 1,
                    indislive BOOLEAN DEFAULT 1,
                    indisreplident BOOLEAN DEFAULT 0,
                    indkey TEXT,                     -- column numbers
                    indcollation TEXT,
                    indclass TEXT,
                    indoption TEXT,
                    indexprs TEXT,                   -- expression trees
                    indpred TEXT                     -- partial index predicate
                );
                
                -- Update schema version
                UPDATE __pgsqlite_metadata 
                SET value = '5', updated_at = strftime('%s', 'now')
                WHERE key = 'schema_version';
            "#),
            function: populate_catalog_tables,
            post_sql: None,
        },
        down: Some(MigrationAction::Sql(r#"
            DROP VIEW IF EXISTS pg_type;
            DROP VIEW IF EXISTS pg_attribute;
            DROP VIEW IF EXISTS pg_class;
            DROP VIEW IF EXISTS pg_am;
            DROP VIEW IF EXISTS pg_namespace;
            DROP TABLE IF EXISTS pg_index;
            DROP TABLE IF EXISTS pg_attrdef;
            DROP TABLE IF EXISTS pg_constraint;
            UPDATE __pgsqlite_metadata 
            SET value = '4', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![4],
    });
}

/// Populate catalog tables with metadata from sqlite_master
fn populate_catalog_tables(conn: &rusqlite::Connection) -> anyhow::Result<()> {
    use rusqlite::params;
    
    // Get all tables
    let mut stmt = conn.prepare("
        SELECT name, sql FROM sqlite_master 
        WHERE type = 'table' 
        AND name NOT LIKE 'sqlite_%'
        AND name NOT LIKE '__pgsqlite_%'
    ")?;
    
    let tables = stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?.collect::<Result<Vec<_>, rusqlite::Error>>()?;
    
    for (table_name, create_sql) in tables {
        // Generate table OID (same as in pg_class view)
        let table_oid = generate_table_oid(&table_name);
        
        // Parse CREATE TABLE statement to extract constraints
        if let Some(constraints) = parse_table_constraints(&table_name, &create_sql) {
            for constraint in constraints {
                // Insert into pg_constraint
                conn.execute("
                    INSERT OR IGNORE INTO pg_constraint (
                        oid, conname, contype, conrelid, conkey, consrc
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                ", params![
                    constraint.oid,
                    constraint.name,
                    constraint.contype,
                    table_oid,
                    constraint.columns.join(","),
                    constraint.definition
                ])?;
            }
        }
        
        // Parse column defaults
        if let Some(defaults) = parse_column_defaults(&table_name, &create_sql) {
            for default in defaults {
                conn.execute("
                    INSERT OR IGNORE INTO pg_attrdef (
                        oid, adrelid, adnum, adsrc
                    ) VALUES (?1, ?2, ?3, ?4)
                ", params![
                    default.oid,
                    table_oid,
                    default.column_num,
                    default.default_expr
                ])?;
            }
        }
    }
    
    // Populate pg_index from sqlite_master indexes
    let mut stmt = conn.prepare("
        SELECT name, tbl_name, sql FROM sqlite_master 
        WHERE type = 'index' 
        AND sql IS NOT NULL
    ")?;
    
    let indexes = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?
        ))
    })?.collect::<Result<Vec<_>, _>>()?;
    
    for (index_name, table_name, create_sql) in indexes {
        let index_oid = generate_table_oid(&index_name);
        let table_oid = generate_table_oid(&table_name);
        
        // Parse index info
        let is_unique = create_sql.to_uppercase().contains("UNIQUE");
        
        conn.execute("
            INSERT OR IGNORE INTO pg_index (
                indexrelid, indrelid, indnatts, indnkeyatts, 
                indisunique, indisprimary
            ) VALUES (?1, ?2, 1, 1, ?3, 0)
        ", params![
            index_oid,
            table_oid,
            is_unique as i32
        ])?;
    }
    
    Ok(())
}

// Helper functions for parsing and OID generation
fn generate_table_oid(name: &str) -> i32 {
    crate::utils::generate_table_oid(name) as i32
}

struct ConstraintInfo {
    oid: i32,
    name: String,
    contype: String,
    columns: Vec<String>,
    definition: String,
}

fn parse_table_constraints(table_name: &str, create_sql: &str) -> Option<Vec<ConstraintInfo>> {
    use regex::Regex;
    
    let mut constraints = Vec::new();
    
    // Parse PRIMARY KEY constraints
    // Look for both inline PRIMARY KEY and table-level PRIMARY KEY
    if let Ok(pk_regex) = Regex::new(r"(?i)\b(\w+)\s+[^,\)]*\bPRIMARY\s+KEY\b") {
        for cap in pk_regex.captures_iter(create_sql) {
            if let Some(column_name) = cap.get(1) {
                constraints.push(ConstraintInfo {
                    oid: generate_table_oid(&format!("{table_name}_pkey")),
                    name: format!("{table_name}_pkey"),
                    contype: "p".to_string(),
                    columns: vec![column_name.as_str().to_string()],
                    definition: "PRIMARY KEY".to_string(),
                });
            }
        }
    }
    
    // Parse table-level PRIMARY KEY constraints
    if let Ok(table_pk_regex) = Regex::new(r"(?i)PRIMARY\s+KEY\s*\(\s*([^)]+)\s*\)") {
        for cap in table_pk_regex.captures_iter(create_sql) {
            if let Some(columns_str) = cap.get(1) {
                let columns: Vec<String> = columns_str.as_str()
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect();
                constraints.push(ConstraintInfo {
                    oid: generate_table_oid(&format!("{table_name}_pkey")),
                    name: format!("{table_name}_pkey"),
                    contype: "p".to_string(),
                    columns,
                    definition: "PRIMARY KEY".to_string(),
                });
            }
        }
    }
    
    // Parse UNIQUE constraints
    if let Ok(unique_regex) = Regex::new(r"(?i)\b(\w+)\s+[^,\)]*\bUNIQUE\b") {
        for cap in unique_regex.captures_iter(create_sql) {
            if let Some(column_name) = cap.get(1) {
                constraints.push(ConstraintInfo {
                    oid: generate_table_oid(&format!("{}_{}_key", table_name, column_name.as_str())),
                    name: format!("{}_{}_key", table_name, column_name.as_str()),
                    contype: "u".to_string(),
                    columns: vec![column_name.as_str().to_string()],
                    definition: "UNIQUE".to_string(),
                });
            }
        }
    }
    
    // Parse table-level UNIQUE constraints
    if let Ok(table_unique_regex) = Regex::new(r"(?i)UNIQUE\s*\(\s*([^)]+)\s*\)") {
        for cap in table_unique_regex.captures_iter(create_sql) {
            if let Some(columns_str) = cap.get(1) {
                let columns: Vec<String> = columns_str.as_str()
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .collect();
                let constraint_name = format!("{}_{}_key", table_name, columns.join("_"));
                constraints.push(ConstraintInfo {
                    oid: generate_table_oid(&constraint_name),
                    name: constraint_name,
                    contype: "u".to_string(),
                    columns,
                    definition: "UNIQUE".to_string(),
                });
            }
        }
    }
    
    // Parse CHECK constraints
    if let Ok(check_regex) = Regex::new(r"(?i)CHECK\s*\(\s*([^)]+)\s*\)") {
        for (i, cap) in check_regex.captures_iter(create_sql).enumerate() {
            if let Some(check_expr) = cap.get(1) {
                let constraint_name = format!("{}_check{}", table_name, i + 1);
                constraints.push(ConstraintInfo {
                    oid: generate_table_oid(&constraint_name),
                    name: constraint_name,
                    contype: "c".to_string(),
                    columns: vec![], // CHECK constraints don't have specific columns
                    definition: format!("CHECK ({})", check_expr.as_str()),
                });
            }
        }
    }
    
    // Parse NOT NULL constraints (treated as check constraints in PostgreSQL)
    if let Ok(not_null_regex) = Regex::new(r"(?i)\b(\w+)\s+[^,\)]*\bNOT\s+NULL\b") {
        for cap in not_null_regex.captures_iter(create_sql) {
            if let Some(column_name) = cap.get(1) {
                let constraint_name = format!("{}_{}_not_null", table_name, column_name.as_str());
                constraints.push(ConstraintInfo {
                    oid: generate_table_oid(&constraint_name),
                    name: constraint_name,
                    contype: "c".to_string(),
                    columns: vec![column_name.as_str().to_string()],
                    definition: format!("{} IS NOT NULL", column_name.as_str()),
                });
            }
        }
    }
    
    if constraints.is_empty() {
        None
    } else {
        Some(constraints)
    }
}

struct DefaultInfo {
    oid: i32,
    column_num: i16,
    default_expr: String,
}

fn parse_column_defaults(table_name: &str, create_sql: &str) -> Option<Vec<DefaultInfo>> {
    use regex::Regex;
    
    let mut defaults = Vec::new();
    
    // Parse DEFAULT clauses - look for column definitions with DEFAULT
    if let Ok(default_regex) = Regex::new(r"(?i)\b(\w+)\s+[^,\)]*\bDEFAULT\s+([^,\)]+)") {
        for cap in default_regex.captures_iter(create_sql) {
            if let (Some(column_name), Some(default_value)) = (cap.get(1), cap.get(2)) {
                // Get column number by counting columns before this one
                let column_num = get_column_number(create_sql, column_name.as_str()).unwrap_or(1);
                
                defaults.push(DefaultInfo {
                    oid: generate_table_oid(&format!("{}_{}_default", table_name, column_name.as_str())),
                    column_num,
                    default_expr: default_value.as_str().trim().to_string(),
                });
            }
        }
    }
    
    if defaults.is_empty() {
        None
    } else {
        Some(defaults)
    }
}

/// Get the column number (1-based) for a given column name in a CREATE TABLE statement
fn get_column_number(create_sql: &str, target_column: &str) -> Option<i16> {
    use regex::Regex;
    
    // Extract the column definitions from CREATE TABLE
    if let Ok(table_regex) = Regex::new(r"(?i)CREATE\s+TABLE\s+[^(]+\(\s*(.+)\s*\)")
        && let Some(cap) = table_regex.captures(create_sql)
            && let Some(columns_part) = cap.get(1) {
                // Split by comma and look for our target column
                let columns_str = columns_part.as_str();
                let mut column_count = 0i16;
                
                // Simple column parsing - split by commas but be careful of nested parentheses
                let mut paren_depth = 0;
                let mut current_column = String::new();
                
                for ch in columns_str.chars() {
                    match ch {
                        '(' => {
                            paren_depth += 1;
                            current_column.push(ch);
                        }
                        ')' => {
                            paren_depth -= 1;
                            current_column.push(ch);
                        }
                        ',' if paren_depth == 0 => {
                            // End of column definition
                            column_count += 1;
                            if current_column.trim().starts_with(target_column) {
                                return Some(column_count);
                            }
                            current_column.clear();
                        }
                        _ => {
                            current_column.push(ch);
                        }
                    }
                }
                
                // Check the last column
                if !current_column.trim().is_empty() {
                    column_count += 1;
                    if current_column.trim().starts_with(target_column) {
                        return Some(column_count);
                    }
                }
            }
    
    None
}

/// Version 6: VARCHAR/CHAR length constraints
fn register_v6_varchar_constraints(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(6, Migration {
        version: 6,
        name: "varchar_constraints",
        description: "Add support for VARCHAR/CHAR length constraints",
        up: MigrationAction::SqlBatch(&[
            r#"
            -- Add type_modifier column to store length constraints
            ALTER TABLE __pgsqlite_schema ADD COLUMN type_modifier INTEGER;
            "#,
            r#"
            -- Create table to cache string constraints for performance
            CREATE TABLE IF NOT EXISTS __pgsqlite_string_constraints (
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                max_length INTEGER NOT NULL,
                is_char_type BOOLEAN NOT NULL DEFAULT 0,  -- 1 for CHAR (needs padding), 0 for VARCHAR
                PRIMARY KEY (table_name, column_name)
            );
            "#,
            r#"
            -- Create index for fast constraint lookups
            CREATE INDEX IF NOT EXISTS idx_string_constraints_table 
            ON __pgsqlite_string_constraints(table_name);
            "#,
            r#"
            -- Update schema version
            UPDATE __pgsqlite_metadata 
            SET value = '6', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Note: SQLite doesn't support DROP COLUMN in older versions
            -- We would need to recreate the table without the column
            DROP INDEX IF EXISTS idx_string_constraints_table;
            DROP TABLE IF EXISTS __pgsqlite_string_constraints;
            
            -- For __pgsqlite_schema, we'd need to recreate it without type_modifier
            -- This is left as an exercise since downgrade is rarely needed
            
            UPDATE __pgsqlite_metadata 
            SET value = '5', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![5],
    });
}

/// Version 7: NUMERIC/DECIMAL precision and scale constraints
fn register_v7_numeric_constraints(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(7, Migration {
        version: 7,
        name: "numeric_constraints",
        description: "Add support for NUMERIC/DECIMAL precision and scale constraints",
        up: MigrationAction::SqlBatch(&[
            // Create table for numeric constraints
            r#"
            CREATE TABLE IF NOT EXISTS __pgsqlite_numeric_constraints (
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                precision INTEGER NOT NULL,
                scale INTEGER NOT NULL,
                PRIMARY KEY (table_name, column_name)
            );
            "#,
            
            // Create index for efficient lookups
            r#"
            CREATE INDEX IF NOT EXISTS idx_numeric_constraints_table 
            ON __pgsqlite_numeric_constraints(table_name);
            "#,
            
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata 
            SET value = '7', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            DROP INDEX IF EXISTS idx_numeric_constraints_table;
            DROP TABLE IF EXISTS __pgsqlite_numeric_constraints;
            
            UPDATE __pgsqlite_metadata 
            SET value = '6', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![6],
    });
}

/// Version 8: Array type support
fn register_v8_array_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(8, Migration {
        version: 8,
        name: "array_support",
        description: "Add support for PostgreSQL array types",
        up: MigrationAction::SqlBatch(&[
            // Create table for array type metadata
            r#"
            CREATE TABLE IF NOT EXISTS __pgsqlite_array_types (
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                element_type TEXT NOT NULL,
                dimensions INTEGER DEFAULT 1,
                PRIMARY KEY (table_name, column_name)
            );
            "#,
            
            // Create index for efficient lookups
            r#"
            CREATE INDEX IF NOT EXISTS idx_array_types_table 
            ON __pgsqlite_array_types(table_name);
            "#,
            
            // Drop the old pg_type view
            r#"
            DROP VIEW IF EXISTS pg_type;
            "#,
            
            // Recreate pg_type view with typarray field
            r#"
            CREATE VIEW pg_type AS
            SELECT 
                oid,
                typname,
                typtype,
                typelem,
                typarray,
                typbasetype,
                typnamespace
            FROM (
                -- Basic types with their array types
                SELECT 16 as oid, 'bool' as typname, 'b' as typtype, 0 as typelem, 1000 as typarray, 0 as typbasetype, 11 as typnamespace
                UNION ALL SELECT 17, 'bytea', 'b', 0, 1001, 0, 11
                UNION ALL SELECT 20, 'int8', 'b', 0, 1016, 0, 11
                UNION ALL SELECT 21, 'int2', 'b', 0, 1005, 0, 11
                UNION ALL SELECT 23, 'int4', 'b', 0, 1007, 0, 11
                UNION ALL SELECT 25, 'text', 'b', 0, 1009, 0, 11
                UNION ALL SELECT 114, 'json', 'b', 0, 199, 0, 11
                UNION ALL SELECT 700, 'float4', 'b', 0, 1021, 0, 11
                UNION ALL SELECT 701, 'float8', 'b', 0, 1022, 0, 11
                UNION ALL SELECT 1042, 'char', 'b', 0, 1014, 0, 11
                UNION ALL SELECT 1043, 'varchar', 'b', 0, 1015, 0, 11
                UNION ALL SELECT 1082, 'date', 'b', 0, 1182, 0, 11
                UNION ALL SELECT 1083, 'time', 'b', 0, 1183, 0, 11
                UNION ALL SELECT 1114, 'timestamp', 'b', 0, 1115, 0, 11
                UNION ALL SELECT 1184, 'timestamptz', 'b', 0, 1185, 0, 11
                UNION ALL SELECT 1700, 'numeric', 'b', 0, 1231, 0, 11
                UNION ALL SELECT 2950, 'uuid', 'b', 0, 2951, 0, 11
                UNION ALL SELECT 3802, 'jsonb', 'b', 0, 3807, 0, 11
                -- Array types
                UNION ALL SELECT 1000, '_bool', 'b', 16, 0, 0, 11
                UNION ALL SELECT 1001, '_bytea', 'b', 17, 0, 0, 11
                UNION ALL SELECT 1005, '_int2', 'b', 21, 0, 0, 11
                UNION ALL SELECT 1007, '_int4', 'b', 23, 0, 0, 11
                UNION ALL SELECT 1009, '_text', 'b', 25, 0, 0, 11
                UNION ALL SELECT 1014, '_char', 'b', 1042, 0, 0, 11
                UNION ALL SELECT 1015, '_varchar', 'b', 1043, 0, 0, 11
                UNION ALL SELECT 1016, '_int8', 'b', 20, 0, 0, 11
                UNION ALL SELECT 1021, '_float4', 'b', 700, 0, 0, 11
                UNION ALL SELECT 1022, '_float8', 'b', 701, 0, 0, 11
                UNION ALL SELECT 1182, '_date', 'b', 1082, 0, 0, 11
                UNION ALL SELECT 1183, '_time', 'b', 1083, 0, 0, 11
                UNION ALL SELECT 1115, '_timestamp', 'b', 1114, 0, 0, 11
                UNION ALL SELECT 1185, '_timestamptz', 'b', 1184, 0, 0, 11
                UNION ALL SELECT 1231, '_numeric', 'b', 1700, 0, 0, 11
                UNION ALL SELECT 199, '_json', 'b', 114, 0, 0, 11
                UNION ALL SELECT 2951, '_uuid', 'b', 2950, 0, 0, 11
                UNION ALL SELECT 3807, '_jsonb', 'b', 3802, 0, 0, 11
            );
            "#,
            
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata 
            SET value = '8', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            DROP INDEX IF EXISTS idx_array_types_table;
            DROP TABLE IF EXISTS __pgsqlite_array_types;
            
            -- Restore original pg_type view without typarray
            DROP VIEW IF EXISTS pg_type;
            CREATE VIEW pg_type AS
            SELECT 
                oid,
                typname,
                typtype,
                typelem,
                typbasetype,
                typnamespace
            FROM (
                SELECT 16 as oid, 'bool' as typname, 'b' as typtype, 0 as typelem, 0 as typbasetype, 11 as typnamespace
                UNION ALL SELECT 17, 'bytea', 'b', 0, 0, 11
                UNION ALL SELECT 20, 'int8', 'b', 0, 0, 11
                UNION ALL SELECT 21, 'int2', 'b', 0, 0, 11
                UNION ALL SELECT 23, 'int4', 'b', 0, 0, 11
                UNION ALL SELECT 25, 'text', 'b', 0, 0, 11
                UNION ALL SELECT 114, 'json', 'b', 0, 0, 11
                UNION ALL SELECT 700, 'float4', 'b', 0, 0, 11
                UNION ALL SELECT 701, 'float8', 'b', 0, 0, 11
                UNION ALL SELECT 1042, 'char', 'b', 0, 0, 11
                UNION ALL SELECT 1043, 'varchar', 'b', 0, 0, 11
                UNION ALL SELECT 1082, 'date', 'b', 0, 0, 11
                UNION ALL SELECT 1083, 'time', 'b', 0, 0, 11
                UNION ALL SELECT 1114, 'timestamp', 'b', 0, 0, 11
                UNION ALL SELECT 1184, 'timestamptz', 'b', 0, 0, 11
                UNION ALL SELECT 1700, 'numeric', 'b', 0, 0, 11
                UNION ALL SELECT 2950, 'uuid', 'b', 0, 0, 11
                UNION ALL SELECT 3802, 'jsonb', 'b', 0, 0, 11
            );
            
            UPDATE __pgsqlite_metadata 
            SET value = '7', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![7],
    });
}

/// Version 9: Full-Text Search support
fn register_v9_fts_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(9, Migration {
        version: 9,
        name: "fts_support",
        description: "Add PostgreSQL Full-Text Search support using FTS5",
        up: MigrationAction::SqlBatch(&[
            // Create FTS metadata table
            r#"
            CREATE TABLE IF NOT EXISTS __pgsqlite_fts_metadata (
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                fts_table_name TEXT NOT NULL,
                config_name TEXT NOT NULL DEFAULT 'english',
                tokenizer TEXT NOT NULL DEFAULT 'porter unicode61',
                stop_words TEXT,  -- JSON array
                PRIMARY KEY (table_name, column_name)
            );
            "#,
            
            // Add FTS columns to schema table
            r#"
            ALTER TABLE __pgsqlite_schema ADD COLUMN fts_table_name TEXT;
            "#,
            r#"
            ALTER TABLE __pgsqlite_schema ADD COLUMN fts_config TEXT DEFAULT 'english';
            "#,
            r#"
            ALTER TABLE __pgsqlite_schema ADD COLUMN fts_weights TEXT;  -- JSON mapping
            "#,
            
            // Create index for efficient FTS metadata lookups
            r#"
            CREATE INDEX IF NOT EXISTS idx_fts_metadata_table 
            ON __pgsqlite_fts_metadata(table_name);
            "#,
            
            // Create table for type map if it doesn't exist
            r#"
            CREATE TABLE IF NOT EXISTS __pgsqlite_type_map (
                pg_type TEXT PRIMARY KEY,
                sqlite_type TEXT NOT NULL,
                oid INTEGER NOT NULL UNIQUE
            );
            "#,
            
            // Register FTS types in type map
            r#"
            INSERT OR IGNORE INTO __pgsqlite_type_map (pg_type, sqlite_type, oid)
            VALUES 
                ('tsvector', 'TEXT', 3614),
                ('tsquery', 'TEXT', 3615),
                ('regconfig', 'TEXT', 3734);
            "#,
            
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata 
            SET value = '9', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            DROP INDEX IF EXISTS idx_fts_metadata_table;
            DROP TABLE IF EXISTS __pgsqlite_fts_metadata;
            
            -- Note: We can't easily remove columns from __pgsqlite_schema in SQLite
            -- Would need to recreate the table without the FTS columns
            
            -- Remove FTS types from type map
            DELETE FROM __pgsqlite_type_map 
            WHERE pg_type IN ('tsvector', 'tsquery', 'regconfig');
            
            UPDATE __pgsqlite_metadata 
            SET value = '8', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![8],
    });
}

/// Version 10: Add typcategory column to pg_type view
fn register_v10_typcategory_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(10, Migration {
        version: 10,
        name: "typcategory_support",
        description: "Add typcategory column to pg_type view for PostgreSQL compatibility",
        up: MigrationAction::SqlBatch(&[
            // Drop the old pg_type view
            r#"
            DROP VIEW IF EXISTS pg_type;
            "#,
            
            // Recreate pg_type view with typcategory field
            r#"
            CREATE VIEW pg_type AS
            SELECT 
                oid,
                typname,
                typtype,
                typelem,
                typarray,
                typbasetype,
                typnamespace,
                typcategory
            FROM (
                -- Basic types with their array types and categories
                SELECT 16 as oid, 'bool' as typname, 'b' as typtype, 0 as typelem, 1000 as typarray, 0 as typbasetype, 11 as typnamespace, 'B' as typcategory
                UNION ALL SELECT 17, 'bytea', 'b', 0, 1001, 0, 11, 'U'
                UNION ALL SELECT 20, 'int8', 'b', 0, 1016, 0, 11, 'N'
                UNION ALL SELECT 21, 'int2', 'b', 0, 1005, 0, 11, 'N'
                UNION ALL SELECT 23, 'int4', 'b', 0, 1007, 0, 11, 'N'
                UNION ALL SELECT 25, 'text', 'b', 0, 1009, 0, 11, 'S'
                UNION ALL SELECT 114, 'json', 'b', 0, 199, 0, 11, 'U'
                UNION ALL SELECT 700, 'float4', 'b', 0, 1021, 0, 11, 'N'
                UNION ALL SELECT 701, 'float8', 'b', 0, 1022, 0, 11, 'N'
                UNION ALL SELECT 1042, 'char', 'b', 0, 1014, 0, 11, 'S'
                UNION ALL SELECT 1043, 'varchar', 'b', 0, 1015, 0, 11, 'S'
                UNION ALL SELECT 1082, 'date', 'b', 0, 1182, 0, 11, 'D'
                UNION ALL SELECT 1083, 'time', 'b', 0, 1183, 0, 11, 'D'
                UNION ALL SELECT 1114, 'timestamp', 'b', 0, 1115, 0, 11, 'D'
                UNION ALL SELECT 1184, 'timestamptz', 'b', 0, 1185, 0, 11, 'D'
                UNION ALL SELECT 1186, 'interval', 'b', 0, 1187, 0, 11, 'T'
                UNION ALL SELECT 1266, 'timetz', 'b', 0, 1270, 0, 11, 'D'
                UNION ALL SELECT 1560, 'bit', 'b', 0, 1561, 0, 11, 'V'
                UNION ALL SELECT 1562, 'varbit', 'b', 0, 1563, 0, 11, 'V'
                UNION ALL SELECT 1700, 'numeric', 'b', 0, 1231, 0, 11, 'N'
                UNION ALL SELECT 2950, 'uuid', 'b', 0, 2951, 0, 11, 'U'
                UNION ALL SELECT 3614, 'tsvector', 'b', 0, 3643, 0, 11, 'U'
                UNION ALL SELECT 3615, 'tsquery', 'b', 0, 3645, 0, 11, 'U'
                UNION ALL SELECT 3734, 'regconfig', 'b', 0, 3735, 0, 11, 'U'
                UNION ALL SELECT 3802, 'jsonb', 'b', 0, 3807, 0, 11, 'U'
                -- Array types (all have category 'A')
                UNION ALL SELECT 1000, '_bool', 'b', 16, 0, 0, 11, 'A'
                UNION ALL SELECT 1001, '_bytea', 'b', 17, 0, 0, 11, 'A'
                UNION ALL SELECT 1005, '_int2', 'b', 21, 0, 0, 11, 'A'
                UNION ALL SELECT 1007, '_int4', 'b', 23, 0, 0, 11, 'A'
                UNION ALL SELECT 1009, '_text', 'b', 25, 0, 0, 11, 'A'
                UNION ALL SELECT 1014, '_char', 'b', 1042, 0, 0, 11, 'A'
                UNION ALL SELECT 1015, '_varchar', 'b', 1043, 0, 0, 11, 'A'
                UNION ALL SELECT 1016, '_int8', 'b', 20, 0, 0, 11, 'A'
                UNION ALL SELECT 1021, '_float4', 'b', 700, 0, 0, 11, 'A'
                UNION ALL SELECT 1022, '_float8', 'b', 701, 0, 0, 11, 'A'
                UNION ALL SELECT 1115, '_timestamp', 'b', 1114, 0, 0, 11, 'A'
                UNION ALL SELECT 1182, '_date', 'b', 1082, 0, 0, 11, 'A'
                UNION ALL SELECT 1183, '_time', 'b', 1083, 0, 0, 11, 'A'
                UNION ALL SELECT 1185, '_timestamptz', 'b', 1184, 0, 0, 11, 'A'
                UNION ALL SELECT 1187, '_interval', 'b', 1186, 0, 0, 11, 'A'
                UNION ALL SELECT 1231, '_numeric', 'b', 1700, 0, 0, 11, 'A'
                UNION ALL SELECT 1270, '_timetz', 'b', 1266, 0, 0, 11, 'A'
                UNION ALL SELECT 1561, '_bit', 'b', 1560, 0, 0, 11, 'A'
                UNION ALL SELECT 1563, '_varbit', 'b', 1562, 0, 0, 11, 'A'
                UNION ALL SELECT 2951, '_uuid', 'b', 2950, 0, 0, 11, 'A'
                UNION ALL SELECT 3643, '_tsvector', 'b', 3614, 0, 0, 11, 'A'
                UNION ALL SELECT 3645, '_tsquery', 'b', 3615, 0, 0, 11, 'A'
                UNION ALL SELECT 3735, '_regconfig', 'b', 3734, 0, 0, 11, 'A'
                UNION ALL SELECT 3807, '_jsonb', 'b', 3802, 0, 0, 11, 'A'
                UNION ALL SELECT 199, '_json', 'b', 114, 0, 0, 11, 'A'
                -- ENUM types from __pgsqlite_enum_types (category 'E')
                UNION ALL
                SELECT 
                    e.type_oid as oid,
                    e.type_name as typname,
                    'e' as typtype,
                    0 as typelem,
                    0 as typarray,  -- ENUMs don't have array types in our schema
                    0 as typbasetype,
                    e.namespace_oid as typnamespace,
                    'E' as typcategory
                FROM __pgsqlite_enum_types e
            );
            "#,
            
            // Create pg_enum view for ENUM values
            r#"
            CREATE VIEW IF NOT EXISTS pg_enum AS
            SELECT 
                v.type_oid as enumtypid,
                v.sort_order as enumsortorder,
                v.label as enumlabel
            FROM __pgsqlite_enum_values v;
            "#,
            
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata 
            SET value = '10', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Drop pg_enum view
            DROP VIEW IF EXISTS pg_enum;
            
            -- Restore v8 pg_type view without typcategory
            DROP VIEW IF EXISTS pg_type;
            CREATE VIEW pg_type AS
            SELECT 
                oid,
                typname,
                typtype,
                typelem,
                typarray,
                typbasetype,
                typnamespace
            FROM (
                -- Basic types with their array types
                SELECT 16 as oid, 'bool' as typname, 'b' as typtype, 0 as typelem, 1000 as typarray, 0 as typbasetype, 11 as typnamespace
                UNION ALL SELECT 17, 'bytea', 'b', 0, 1001, 0, 11
                UNION ALL SELECT 20, 'int8', 'b', 0, 1016, 0, 11
                UNION ALL SELECT 21, 'int2', 'b', 0, 1005, 0, 11
                UNION ALL SELECT 23, 'int4', 'b', 0, 1007, 0, 11
                UNION ALL SELECT 25, 'text', 'b', 0, 1009, 0, 11
                UNION ALL SELECT 114, 'json', 'b', 0, 199, 0, 11
                UNION ALL SELECT 700, 'float4', 'b', 0, 1021, 0, 11
                UNION ALL SELECT 701, 'float8', 'b', 0, 1022, 0, 11
                UNION ALL SELECT 1042, 'char', 'b', 0, 1014, 0, 11
                UNION ALL SELECT 1043, 'varchar', 'b', 0, 1015, 0, 11
                UNION ALL SELECT 1082, 'date', 'b', 0, 1182, 0, 11
                UNION ALL SELECT 1083, 'time', 'b', 0, 1183, 0, 11
                UNION ALL SELECT 1114, 'timestamp', 'b', 0, 1115, 0, 11
                UNION ALL SELECT 1184, 'timestamptz', 'b', 0, 1185, 0, 11
                UNION ALL SELECT 1186, 'interval', 'b', 0, 1187, 0, 11
                UNION ALL SELECT 1266, 'timetz', 'b', 0, 1270, 0, 11
                UNION ALL SELECT 1560, 'bit', 'b', 0, 1561, 0, 11
                UNION ALL SELECT 1562, 'varbit', 'b', 0, 1563, 0, 11
                UNION ALL SELECT 1700, 'numeric', 'b', 0, 1231, 0, 11
                UNION ALL SELECT 2950, 'uuid', 'b', 0, 2951, 0, 11
                UNION ALL SELECT 3614, 'tsvector', 'b', 0, 3643, 0, 11
                UNION ALL SELECT 3615, 'tsquery', 'b', 0, 3645, 0, 11
                UNION ALL SELECT 3734, 'regconfig', 'b', 0, 3735, 0, 11
                UNION ALL SELECT 3802, 'jsonb', 'b', 0, 3807, 0, 11
                -- Array types
                UNION ALL SELECT 1000, '_bool', 'b', 16, 0, 0, 11
                UNION ALL SELECT 1001, '_bytea', 'b', 17, 0, 0, 11
                UNION ALL SELECT 1005, '_int2', 'b', 21, 0, 0, 11
                UNION ALL SELECT 1007, '_int4', 'b', 23, 0, 0, 11
                UNION ALL SELECT 1009, '_text', 'b', 25, 0, 0, 11
                UNION ALL SELECT 1014, '_char', 'b', 1042, 0, 0, 11
                UNION ALL SELECT 1015, '_varchar', 'b', 1043, 0, 0, 11
                UNION ALL SELECT 1016, '_int8', 'b', 20, 0, 0, 11
                UNION ALL SELECT 1021, '_float4', 'b', 700, 0, 0, 11
                UNION ALL SELECT 1022, '_float8', 'b', 701, 0, 0, 11
                UNION ALL SELECT 1115, '_timestamp', 'b', 1114, 0, 0, 11
                UNION ALL SELECT 1182, '_date', 'b', 1082, 0, 0, 11
                UNION ALL SELECT 1183, '_time', 'b', 1083, 0, 0, 11
                UNION ALL SELECT 1185, '_timestamptz', 'b', 1184, 0, 0, 11
                UNION ALL SELECT 1187, '_interval', 'b', 1186, 0, 0, 11
                UNION ALL SELECT 1231, '_numeric', 'b', 1700, 0, 0, 11
                UNION ALL SELECT 1270, '_timetz', 'b', 1266, 0, 0, 11
                UNION ALL SELECT 1561, '_bit', 'b', 1560, 0, 0, 11
                UNION ALL SELECT 1563, '_varbit', 'b', 1562, 0, 0, 11
                UNION ALL SELECT 2951, '_uuid', 'b', 2950, 0, 0, 11
                UNION ALL SELECT 3643, '_tsvector', 'b', 3614, 0, 0, 11
                UNION ALL SELECT 3645, '_tsquery', 'b', 3615, 0, 0, 11
                UNION ALL SELECT 3735, '_regconfig', 'b', 3734, 0, 0, 11
                UNION ALL SELECT 3807, '_jsonb', 'b', 3802, 0, 0, 11
                UNION ALL SELECT 199, '_json', 'b', 114, 0, 0, 11
                -- ENUM types from __pgsqlite_enum_types
                UNION ALL
                SELECT 
                    e.type_oid as oid,
                    e.type_name as typname,
                    'e' as typtype,
                    0 as typelem,
                    0 as typarray,  -- ENUMs don't have array types in our schema
                    0 as typbasetype,
                    e.namespace_oid as typnamespace
                FROM __pgsqlite_enum_types e
            );
            
            UPDATE __pgsqlite_metadata 
            SET value = '9', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![9],
    });
}

/// Version 11: Fix catalog views to not use oid_hash function
fn register_v11_fix_catalog_views(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(11, Migration {
        version: 11,
        name: "fix_catalog_views",
        description: "Replace oid_hash function with built-in SQLite functions in catalog views",
        up: MigrationAction::SqlBatch(&[
            // Drop existing views
            "DROP VIEW IF EXISTS pg_attribute;",
            "DROP VIEW IF EXISTS pg_class;",
            
            // Recreate pg_class view with built-in functions
            r#"
            CREATE VIEW IF NOT EXISTS pg_class AS
            SELECT 
                -- Generate stable OID from table name using SQLite's built-in functions
                -- Use a deterministic formula based on the table name's character codes
                -- Cast to TEXT to handle both numeric and string comparisons
                CAST(
                    (
                        (unicode(substr(name, 1, 1)) * 1000000) +
                        (unicode(substr(name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(name || '  ', 3, 1)) * 100) +
                        (length(name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as oid,
                name as relname,
                2200 as relnamespace,  -- public schema
                CASE 
                    WHEN type = 'table' THEN 'r'
                    WHEN type = 'view' THEN 'v'
                    WHEN type = 'index' THEN 'i'
                END as relkind,
                10 as relowner,
                CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                0 as relfilenode,
                0 as reltablespace,
                0 as relpages,
                -1 as reltuples,
                0 as relallvisible,
                0 as reltoastrelid,
                CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                'f' as relisshared,
                'p' as relpersistence,
                -- Generate type OID using a different formula to avoid collisions
                CAST(
                    (
                        (unicode(substr(name || '_type', 1, 1)) * 1000000) +
                        (unicode(substr(name || '_type' || ' ', 2, 1)) * 10000) +
                        (unicode(substr(name || '_type' || '  ', 3, 1)) * 100) +
                        (length(name || '_type') * 7)
                    ) % 1000000 + 16384
                AS TEXT) as reltype,
                0 as reloftype,
                0 as relnatts,
                0 as relchecks,
                'f' as relhasrules,
                'f' as relhastriggers,
                'f' as relhassubclass,
                'f' as relrowsecurity,
                'f' as relforcerowsecurity,
                't' as relispopulated,
                'p' as relreplident,
                't' as relispartition,
                0 as relrewrite,
                0 as relfrozenxid,
                '{}' as relminmxid,
                '' as relacl,
                '' as reloptions,
                '' as relpartbound
            FROM sqlite_master
            WHERE type IN ('table', 'view', 'index')
              AND name NOT LIKE 'sqlite_%'
              AND name NOT LIKE '__pgsqlite_%';
            "#,
            
            // Recreate pg_attribute view with built-in functions
            r#"
            CREATE VIEW IF NOT EXISTS pg_attribute AS
            SELECT 
                -- Use same formula as pg_class to ensure consistent OIDs
                CAST(
                    (
                        (unicode(substr(m.name, 1, 1)) * 1000000) +
                        (unicode(substr(m.name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(m.name || '  ', 3, 1)) * 100) +
                        (length(m.name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as attrelid,     -- table OID
                p.cid + 1 as attnum,                             -- column number (1-based)
                p.name as attname,                               -- column name
                CASE 
                    WHEN p.type LIKE '%INT%' THEN 23            -- int4
                    WHEN p.type = 'TEXT' THEN 25                -- text
                    WHEN p.type = 'REAL' THEN 700               -- float4
                    WHEN p.type = 'BLOB' THEN 17                -- bytea
                    WHEN p.type LIKE '%CHAR%' THEN 1043         -- varchar
                    WHEN p.type = 'BOOLEAN' THEN 16             -- bool
                    WHEN p.type = 'DATE' THEN 1082              -- date
                    WHEN p.type LIKE 'TIME%' THEN 1083          -- time
                    WHEN p.type LIKE 'TIMESTAMP%' THEN 1114     -- timestamp
                    ELSE 25                                      -- default to text
                END as atttypid,
                -1 as attstattarget,
                0 as attlen,
                0 as attndims,
                -1 as attcacheoff,
                CASE WHEN p.type LIKE '%NOT NULL%' THEN 't' ELSE 'f' END as attnotnull,
                'f' as atthasdef,
                'f' as atthasmissing,
                '' as attidentity,
                '' as attgenerated,
                't' as attisdropped,
                't' as attislocal,
                0 as attinhcount,
                0 as attcollation,
                '' as attacl,
                '' as attoptions,
                '' as attfdwoptions,
                '' as attmissingval
            FROM pragma_table_info(m.name) p
            JOIN sqlite_master m ON m.type = 'table'
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND m.name NOT LIKE '__pgsqlite_%';
            "#,
            
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata 
            SET value = '11', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::SqlBatch(&[
            // Drop new views
            "DROP VIEW IF EXISTS pg_attribute;",
            "DROP VIEW IF EXISTS pg_class;",
            
            // Restore old views with oid_hash (note: this won't work without the function)
            r#"
            CREATE VIEW IF NOT EXISTS pg_class AS
            SELECT 
                CAST(oid_hash(name) AS TEXT) as oid,
                name as relname,
                2200 as relnamespace,
                CASE 
                    WHEN type = 'table' THEN 'r'
                    WHEN type = 'view' THEN 'v'
                    WHEN type = 'index' THEN 'i'
                END as relkind,
                10 as relowner,
                CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                0 as relfilenode,
                0 as reltablespace,
                0 as relpages,
                -1 as reltuples,
                0 as relallvisible,
                0 as reltoastrelid,
                CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                'f' as relisshared,
                'p' as relpersistence,
                CAST(oid_hash(name || '_type') AS TEXT) as reltype,
                0 as reloftype,
                0 as relnatts,
                0 as relchecks,
                'f' as relhasrules,
                'f' as relhastriggers,
                'f' as relhassubclass,
                'f' as relrowsecurity,
                'f' as relforcerowsecurity,
                't' as relispopulated,
                'p' as relreplident,
                't' as relispartition,
                0 as relrewrite,
                0 as relfrozenxid,
                '{}' as relminmxid,
                '' as relacl,
                '' as reloptions,
                '' as relpartbound
            FROM sqlite_master
            WHERE type IN ('table', 'view', 'index')
              AND name NOT LIKE 'sqlite_%'
              AND name NOT LIKE '__pgsqlite_%';
            "#,
            
            r#"
            CREATE VIEW IF NOT EXISTS pg_attribute AS
            SELECT 
                CAST(
                    (
                        (unicode(substr(m.name, 1, 1)) * 1000000) +
                        (unicode(substr(m.name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(m.name || '  ', 3, 1)) * 100) +
                        (length(m.name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as attrelid,
                p.cid + 1 as attnum,
                p.name as attname,
                CASE 
                    WHEN p.type LIKE '%INT%' THEN 23
                    WHEN p.type = 'TEXT' THEN 25
                    WHEN p.type = 'REAL' THEN 700
                    WHEN p.type = 'BLOB' THEN 17
                    WHEN p.type LIKE '%CHAR%' THEN 1043
                    WHEN p.type = 'BOOLEAN' THEN 16
                    WHEN p.type = 'DATE' THEN 1082
                    WHEN p.type LIKE 'TIME%' THEN 1083
                    WHEN p.type LIKE 'TIMESTAMP%' THEN 1114
                    ELSE 25
                END as atttypid,
                -1 as attstattarget,
                0 as attlen,
                0 as attndims,
                -1 as attcacheoff,
                CASE WHEN p.type LIKE '%NOT NULL%' THEN 't' ELSE 'f' END as attnotnull,
                'f' as atthasdef,
                'f' as atthasmissing,
                '' as attidentity,
                '' as attgenerated,
                't' as attisdropped,
                't' as attislocal,
                0 as attinhcount,
                0 as attcollation,
                '' as attacl,
                '' as attoptions,
                '' as attfdwoptions,
                '' as attmissingval
            FROM pragma_table_info(m.name) p
            JOIN sqlite_master m ON m.type = 'table'
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND m.name NOT LIKE '__pgsqlite_%';
            "#,
            
            // Restore version
            r#"
            UPDATE __pgsqlite_metadata 
            SET value = '10', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ])),
        dependencies: vec![10],
    });
}

/// Version 12: Comment system
fn register_v12_comment_system(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(12, Migration {
        version: 12,
        name: "comment_system",
        description: "Add support for PostgreSQL-style comments on database objects",
        up: MigrationAction::Sql(r#"
            -- Comments table to store object comments
            CREATE TABLE IF NOT EXISTS __pgsqlite_comments (
                object_oid INTEGER NOT NULL,        -- OID of the commented object
                catalog_name TEXT NOT NULL,         -- 'pg_class', 'pg_proc', 'pg_type', etc.
                subobject_id INTEGER DEFAULT 0,     -- Column number for column comments, 0 for others
                comment_text TEXT,                  -- The actual comment (NULL = remove comment)
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (object_oid, catalog_name, subobject_id)
            );

            -- Index for fast lookups
            CREATE INDEX IF NOT EXISTS idx_comments_lookup 
            ON __pgsqlite_comments(object_oid, catalog_name, subobject_id);
            
            -- Update schema version
            UPDATE __pgsqlite_metadata 
            SET value = '12', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#),
        down: Some(MigrationAction::Sql(r#"
            -- Remove comments table
            DROP TABLE IF EXISTS __pgsqlite_comments;
            DROP INDEX IF EXISTS idx_comments_lookup;
            
            -- Restore schema version
            UPDATE __pgsqlite_metadata 
            SET value = '11', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![11],
    });
}

/// Version 13: PostgreSQL statistics and system views
fn register_v13_pg_stat_views(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(13, Migration {
        version: 13,
        name: "pg_stat_views",
        description: "Add minimal PostgreSQL statistics views, pg_database, and pg_foreign_data_wrapper for compatibility",
        up: MigrationAction::Sql(r#"
            -- Create pg_stat_activity view with minimal but essential columns
            CREATE VIEW IF NOT EXISTS pg_stat_activity AS
            SELECT
                1 as datid,                                            -- Database OID
                'main' as datname,                                     -- Database name (SQLite default)
                1 as pid,                                              -- Process ID (static in SQLite)
                NULL as leader_pid,                                    -- Parallel leader PID (not applicable)
                10 as usesysid,                                        -- User OID (default owner)
                'postgres' as usename,                                 -- Username (default)
                'pgsqlite' as application_name,                        -- Application name
                NULL as client_addr,                                   -- Client address (local)
                NULL as client_hostname,                               -- Client hostname
                NULL as client_port,                                   -- Client port
                datetime('now') as backend_start,                      -- Backend start time
                NULL as xact_start,                                    -- Transaction start
                NULL as query_start,                                   -- Query start
                datetime('now') as state_change,                       -- Last state change
                NULL as wait_event_type,                               -- Wait event type
                NULL as wait_event,                                    -- Wait event name
                'idle' as state,                                       -- Current state
                NULL as backend_xid,                                   -- Transaction ID
                NULL as backend_xmin,                                  -- Transaction min ID
                NULL as query_id,                                      -- Query identifier
                '<IDLE>' as query,                                     -- Current query
                'client backend' as backend_type;                      -- Backend type

            -- Create pg_stat_database view with database-wide statistics
            CREATE VIEW IF NOT EXISTS pg_stat_database AS
            SELECT
                1 as datid,                                            -- Database OID
                'main' as datname,                                     -- Database name
                1 as numbackends,                                      -- Number of backends
                0 as xact_commit,                                      -- Committed transactions
                0 as xact_rollback,                                    -- Rolled back transactions
                0 as blks_read,                                        -- Blocks read
                0 as blks_hit,                                         -- Blocks hit
                0 as tup_returned,                                     -- Tuples returned
                0 as tup_fetched,                                      -- Tuples fetched
                0 as tup_inserted,                                     -- Tuples inserted
                0 as tup_updated,                                      -- Tuples updated
                0 as tup_deleted,                                      -- Tuples deleted
                0 as conflicts,                                        -- Conflicts
                0 as temp_files,                                       -- Temp files
                0 as temp_bytes,                                       -- Temp bytes
                0 as deadlocks,                                        -- Deadlocks
                0 as checksum_failures,                                -- Checksum failures
                NULL as checksum_last_failure,                         -- Last checksum failure
                0 as blk_read_time,                                    -- Block read time
                0 as blk_write_time,                                   -- Block write time
                NULL as session_time,                                  -- Session time
                NULL as active_time,                                   -- Active time
                NULL as idle_in_transaction_time,                      -- Idle in transaction time
                0 as sessions,                                         -- Sessions
                0 as sessions_abandoned,                               -- Abandoned sessions
                0 as sessions_fatal,                                   -- Fatal sessions
                0 as sessions_killed,                                  -- Killed sessions
                datetime('now') as stats_reset;                        -- Stats reset time

            -- Create pg_stat_user_tables view with table access statistics
            CREATE VIEW IF NOT EXISTS pg_stat_user_tables AS
            SELECT
                CAST(
                    (
                        (unicode(substr(name, 1, 1)) * 1000000) +
                        (unicode(substr(name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(name || '  ', 3, 1)) * 100) +
                        (length(name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as relid,                 -- Table OID
                'public' as schemaname,                                -- Schema name
                name as relname,                                       -- Table name
                0 as seq_scan,                                         -- Sequential scans
                NULL as last_seq_scan,                                 -- Last sequential scan
                0 as seq_tup_read,                                     -- Sequential tuples read
                0 as idx_scan,                                         -- Index scans
                NULL as last_idx_scan,                                 -- Last index scan
                0 as idx_tup_fetch,                                    -- Index tuples fetched
                0 as n_tup_ins,                                        -- Tuples inserted
                0 as n_tup_upd,                                        -- Tuples updated
                0 as n_tup_del,                                        -- Tuples deleted
                0 as n_tup_hot_upd,                                    -- Hot updated tuples
                0 as n_tup_newpage_upd,                                -- New page updated tuples
                0 as n_live_tup,                                       -- Live tuples
                0 as n_dead_tup,                                       -- Dead tuples
                0 as n_mod_since_analyze,                              -- Modified since analyze
                0 as n_ins_since_vacuum,                               -- Inserts since vacuum
                NULL as last_vacuum,                                   -- Last vacuum
                NULL as last_autovacuum,                               -- Last autovacuum
                NULL as last_analyze,                                  -- Last analyze
                NULL as last_autoanalyze,                              -- Last autoanalyze
                0 as vacuum_count,                                     -- Vacuum count
                0 as autovacuum_count,                                 -- Autovacuum count
                0 as analyze_count,                                    -- Analyze count
                0 as autoanalyze_count                                 -- Autoanalyze count
            FROM sqlite_master
            WHERE type = 'table'
            AND name NOT LIKE '__pgsqlite_%'
            AND name NOT LIKE 'sqlite_%';

            -- Create pg_database view with database catalog information
            CREATE VIEW IF NOT EXISTS pg_database AS
            SELECT
                1 as oid,                                              -- Database OID
                'main' as datname,                                     -- Database name
                10 as datdba,                                          -- Database owner OID
                6 as encoding,                                         -- Encoding (UTF8)
                'c' as datlocprovider,                                 -- Locale provider
                false as datistemplate,                                -- Is template
                true as datallowconn,                                  -- Allow connections
                false as dathasloginevt,                               -- Has login events
                -1 as datconnlimit,                                    -- Connection limit
                1 as datfrozenxid,                                     -- Frozen transaction ID
                1 as datminmxid,                                       -- Minimum multixact ID
                1663 as dattablespace,                                 -- Default tablespace OID
                'en_US.UTF-8' as datcollate,                           -- Collation
                'en_US.UTF-8' as datctype,                             -- Character type
                'en_US.UTF-8' as datlocale,                            -- Locale
                NULL as daticurules,                                   -- ICU rules
                NULL as datcollversion,                                -- Collation version
                NULL as datacl;                                        -- Access control list

            -- Create pg_foreign_data_wrapper view (empty but compatible)
            CREATE VIEW IF NOT EXISTS pg_foreign_data_wrapper AS
            SELECT
                NULL as oid,                                           -- FDW OID
                NULL as fdwname,                                       -- FDW name
                NULL as fdwowner,                                      -- FDW owner OID
                NULL as fdwhandler,                                    -- Handler function OID
                NULL as fdwvalidator,                                  -- Validator function OID
                NULL as fdwacl,                                        -- Access control list
                NULL as fdwoptions                                     -- FDW options
            WHERE 0 = 1;  -- Always empty (no FDWs in SQLite)

            -- Additional statistics views commonly queried
            CREATE VIEW IF NOT EXISTS pg_stat_all_tables AS
            SELECT * FROM pg_stat_user_tables;

            CREATE VIEW IF NOT EXISTS pg_stat_user_indexes AS
            SELECT
                NULL as relid,                                         -- Table OID
                NULL as indexrelid,                                    -- Index OID
                'public' as schemaname,                                -- Schema name
                NULL as relname,                                       -- Table name
                NULL as indexrelname,                                  -- Index name
                0 as idx_scan,                                         -- Index scans
                0 as idx_tup_read,                                     -- Index tuples read
                0 as idx_tup_fetch                                     -- Index tuples fetched
            WHERE 0 = 1;  -- Empty view

            CREATE VIEW IF NOT EXISTS pg_stat_all_indexes AS
            SELECT * FROM pg_stat_user_indexes;

            -- Update schema version
            UPDATE __pgsqlite_metadata
            SET value = '13', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#),
        down: Some(MigrationAction::Sql(r#"
            -- Remove all the statistics views
            DROP VIEW IF EXISTS pg_stat_activity;
            DROP VIEW IF EXISTS pg_stat_database;
            DROP VIEW IF EXISTS pg_stat_user_tables;
            DROP VIEW IF EXISTS pg_stat_all_tables;
            DROP VIEW IF EXISTS pg_stat_user_indexes;
            DROP VIEW IF EXISTS pg_stat_all_indexes;
            DROP VIEW IF EXISTS pg_database;
            DROP VIEW IF EXISTS pg_foreign_data_wrapper;

            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '12', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![12],
    });
}

/// Version 14: Information schema views as real SQLite views
fn register_v14_information_schema_views(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(14, Migration {
        version: 14,
        name: "information_schema_views",
        description: "Create information_schema views as real SQLite views to enable JOINs for ORM compatibility",
        up: MigrationAction::SqlBatch(&[
            // Create information_schema views as real SQLite views with underscores
            // These can be JOINed and the interceptor will query them
            // Use existing pg_* catalog tables for consistency
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_tables AS
            SELECT
                'main' as table_catalog,
                'public' as table_schema,
                relname as table_name,
                CASE relkind
                    WHEN 'r' THEN 'BASE TABLE'
                    WHEN 'v' THEN 'VIEW'
                    ELSE 'UNKNOWN'
                END as table_type,
                'YES' as is_insertable_into,
                NULL as self_referencing_column_name,
                NULL as reference_generation,
                NULL as user_defined_type_catalog,
                NULL as user_defined_type_schema,
                NULL as user_defined_type_name,
                'NO' as is_typed,
                'NO' as commit_action
            FROM pg_class
            WHERE relkind IN ('r', 'v');
            "#,

            // Create information_schema.columns view
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_columns AS
            SELECT
                'main' as table_catalog,
                'public' as table_schema,
                c.relname as table_name,
                a.attname as column_name,
                a.attnum as ordinal_position,
                NULL as column_default,
                CASE WHEN a.attnotnull = 't' THEN 'NO' ELSE 'YES' END as is_nullable,
                CASE a.atttypid
                    WHEN 23 THEN 'integer'
                    WHEN 25 THEN 'text'
                    WHEN 700 THEN 'real'
                    WHEN 701 THEN 'double precision'
                    WHEN 17 THEN 'bytea'
                    WHEN 1043 THEN 'character varying'
                    WHEN 1042 THEN 'character'
                    WHEN 16 THEN 'boolean'
                    WHEN 1082 THEN 'date'
                    WHEN 1083 THEN 'time without time zone'
                    WHEN 1114 THEN 'timestamp without time zone'
                    WHEN 1184 THEN 'timestamp with time zone'
                    WHEN 1700 THEN 'numeric'
                    ELSE 'text'
                END as data_type,
                NULL as character_maximum_length,
                NULL as character_octet_length,
                NULL as numeric_precision,
                NULL as numeric_precision_radix,
                NULL as numeric_scale,
                NULL as datetime_precision,
                NULL as interval_type,
                NULL as interval_precision,
                NULL as character_set_catalog,
                NULL as character_set_schema,
                NULL as character_set_name,
                NULL as collation_catalog,
                NULL as collation_schema,
                NULL as collation_name,
                NULL as domain_catalog,
                NULL as domain_schema,
                NULL as domain_name,
                NULL as udt_catalog,
                NULL as udt_schema,
                NULL as udt_name,
                NULL as scope_catalog,
                NULL as scope_schema,
                NULL as scope_name,
                NULL as maximum_cardinality,
                NULL as dtd_identifier,
                'NO' as is_self_referencing,
                'NO' as is_identity,
                NULL as identity_generation,
                NULL as identity_start,
                NULL as identity_increment,
                NULL as identity_maximum,
                NULL as identity_minimum,
                NULL as identity_cycle,
                'NO' as is_generated,
                NULL as generation_expression,
                'NO' as is_updatable
            FROM pg_class c
            JOIN pg_attribute a ON c.oid = a.attrelid
            WHERE c.relkind = 'r'
              AND a.attnum > 0;
            "#,

            // Create information_schema.key_column_usage view
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_key_column_usage AS
            SELECT
                'main' as constraint_catalog,
                'public' as constraint_schema,
                con.conname as constraint_name,
                'main' as table_catalog,
                'public' as table_schema,
                c.relname as table_name,
                a.attname as column_name,
                a.attnum as ordinal_position,
                NULL as position_in_unique_constraint
            FROM pg_constraint con
            JOIN pg_class c ON con.conrelid = c.oid
            JOIN pg_attribute a ON c.oid = a.attrelid
            WHERE con.contype IN ('p', 'u', 'f')
              AND a.attnum > 0
              AND (',' || con.conkey || ',') LIKE ('%,' || a.attnum || ',%');
            "#,

            // Create information_schema.table_constraints view
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_table_constraints AS
            SELECT
                'main' as constraint_catalog,
                'public' as constraint_schema,
                con.conname as constraint_name,
                'main' as table_catalog,
                'public' as table_schema,
                c.relname as table_name,
                CASE con.contype
                    WHEN 'p' THEN 'PRIMARY KEY'
                    WHEN 'u' THEN 'UNIQUE'
                    WHEN 'f' THEN 'FOREIGN KEY'
                    WHEN 'c' THEN 'CHECK'
                    ELSE 'UNKNOWN'
                END as constraint_type,
                CASE WHEN con.condeferrable THEN 'YES' ELSE 'NO' END as is_deferrable,
                CASE WHEN con.condeferred THEN 'YES' ELSE 'NO' END as initially_deferred,
                CASE WHEN con.convalidated THEN 'YES' ELSE 'NO' END as enforced
            FROM pg_constraint con
            JOIN pg_class c ON con.conrelid = c.oid;
            "#,

            // Create information_schema.referential_constraints view
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_referential_constraints AS
            SELECT
                'main' as constraint_catalog,
                'public' as constraint_schema,
                con.conname as constraint_name,
                'main' as unique_constraint_catalog,
                'public' as unique_constraint_schema,
                ref_c.relname || '_pkey' as unique_constraint_name,
                'NONE' as match_option,
                CASE con.confupdtype
                    WHEN 'a' THEN 'NO ACTION'
                    WHEN 'r' THEN 'RESTRICT'
                    WHEN 'c' THEN 'CASCADE'
                    WHEN 'n' THEN 'SET NULL'
                    WHEN 'd' THEN 'SET DEFAULT'
                    ELSE 'NO ACTION'
                END as update_rule,
                CASE con.confdeltype
                    WHEN 'a' THEN 'NO ACTION'
                    WHEN 'r' THEN 'RESTRICT'
                    WHEN 'c' THEN 'CASCADE'
                    WHEN 'n' THEN 'SET NULL'
                    WHEN 'd' THEN 'SET DEFAULT'
                    ELSE 'NO ACTION'
                END as delete_rule
            FROM pg_constraint con
            JOIN pg_class c ON con.conrelid = c.oid
            LEFT JOIN pg_class ref_c ON con.confrelid = ref_c.oid
            WHERE con.contype = 'f';
            "#,

            // Create information_schema.schemata view
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_schemata AS
            SELECT
                'main' as catalog_name,
                'public' as schema_name,
                'postgres' as schema_owner,
                NULL as default_character_set_catalog,
                NULL as default_character_set_schema,
                NULL as default_character_set_name,
                NULL as sql_path;
            "#,

            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '14', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Remove information_schema views
            DROP VIEW IF EXISTS information_schema_tables;
            DROP VIEW IF EXISTS information_schema_columns;
            DROP VIEW IF EXISTS information_schema_key_column_usage;
            DROP VIEW IF EXISTS information_schema_table_constraints;
            DROP VIEW IF EXISTS information_schema_referential_constraints;
            DROP VIEW IF EXISTS information_schema_schemata;

            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '13', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![13],
    });
}

/// Version 15: pg_depend support for Rails sequence ownership detection
fn register_v15_pg_depend_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(15, Migration {
        version: 15,
        name: "pg_depend_support",
        description: "Add pg_depend view for Rails sequence ownership detection and ORM compatibility",
        up: MigrationAction::SqlBatch(&[
            // Create pg_depend table for storing object dependencies
            r#"
            CREATE TABLE IF NOT EXISTS pg_depend (
                classid TEXT NOT NULL,      -- OID of system catalog (e.g., '1259' for pg_class)
                objid TEXT NOT NULL,        -- OID of dependent object
                objsubid INTEGER NOT NULL,  -- Column number for table dependencies, 0 otherwise
                refclassid TEXT NOT NULL,   -- OID of system catalog where referenced object is listed
                refobjid TEXT NOT NULL,     -- OID of referenced object
                refobjsubid INTEGER NOT NULL, -- Column number for referenced object
                deptype CHAR(1) NOT NULL,   -- Dependency type: 'a' = automatic, 'n' = normal, etc.
                PRIMARY KEY (classid, objid, objsubid, refclassid, refobjid, refobjsubid)
            );
            "#,

            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '15', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Remove pg_depend table
            DROP TABLE IF EXISTS pg_depend;

            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '14', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![14],
    });
}

/// Version 16: pg_proc support for function introspection and \df command
fn register_v16_pg_proc_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(16, Migration {
        version: 16,
        name: "pg_proc_support",
        description: "Add pg_proc view for function introspection, \\df command, and complete ORM compatibility",
        up: MigrationAction::SqlBatch(&[
            // Create pg_proc view with essential function metadata
            r#"
            CREATE VIEW IF NOT EXISTS pg_proc AS
            SELECT
                (16384 + row_number() OVER ()) as oid,          -- Unique OID starting from 16384
                func_name as proname,                           -- Function name
                11 as pronamespace,                             -- pg_catalog namespace
                10 as proowner,                                 -- postgres user OID
                12 as prolang,                                  -- SQL language OID
                1 as procost,                                   -- Cost estimate
                0 as prorows,                                   -- Estimated result rows
                0 as provariadic,                               -- Variadic argument OID
                0 as prosupport,                                -- Support function OID
                CAST(func_kind AS TEXT) as prokind,             -- Function kind ('f', 'a', 'p')
                CAST('f' AS TEXT) as prosecdef,                 -- Security definer
                CAST('f' AS TEXT) as proleakproof,              -- Leak proof
                CAST(func_strict AS TEXT) as proisstrict,       -- Strict (returns null on null input)
                CAST(func_retset AS TEXT) as proretset,         -- Returns set
                CAST(func_volatile AS TEXT) as provolatile,     -- Volatility ('i', 's', 'v')
                CAST('s' AS TEXT) as proparallel,               -- Parallel safety
                0 as pronargs,                                  -- Number of arguments (simplified)
                0 as pronargdefaults,                           -- Number of default arguments
                func_rettype as prorettype,                     -- Return type OID
                '' as proargtypes,                              -- Argument types (simplified)
                NULL as proallargtypes,                         -- All argument types
                NULL as proargmodes,                            -- Argument modes
                NULL as proargnames,                            -- Argument names
                NULL as proargdefaults,                         -- Argument defaults
                NULL as protrftypes,                            -- Transform types
                '' as prosrc,                                   -- Function source
                NULL as probin,                                 -- Object file
                NULL as prosqlbody,                             -- SQL body
                NULL as proconfig,                              -- Configuration
                NULL as proacl                                  -- Access privileges
            FROM (
                -- String functions
                SELECT 'length' as func_name, 'f' as func_kind, 't' as func_strict, 'f' as func_retset, 'i' as func_volatile, 23 as func_rettype
                UNION ALL SELECT 'lower', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'upper', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'substr', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'replace', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'trim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'ltrim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'rtrim', 'f', 't', 'f', 'i', 25

                -- Math functions
                UNION ALL SELECT 'abs', 'f', 't', 'f', 'i', 23
                UNION ALL SELECT 'round', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'ceil', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'floor', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'sqrt', 'f', 't', 'f', 'i', 701
                UNION ALL SELECT 'power', 'f', 't', 'f', 'i', 701

                -- Aggregate functions
                UNION ALL SELECT 'count', 'a', 'f', 't', 'v', 20  -- bigint
                UNION ALL SELECT 'sum', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'avg', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'max', 'a', 'f', 't', 'v', 2283  -- any
                UNION ALL SELECT 'min', 'a', 'f', 't', 'v', 2283  -- any

                -- Date/time functions
                UNION ALL SELECT 'now', 'f', 'f', 'f', 'v', 1184  -- timestamptz
                UNION ALL SELECT 'date', 'f', 't', 'f', 'i', 1082  -- date
                UNION ALL SELECT 'extract', 'f', 't', 'f', 'i', 701  -- float8

                -- JSON functions
                UNION ALL SELECT 'json_agg', 'a', 'f', 't', 'v', 114     -- json
                UNION ALL SELECT 'jsonb_agg', 'a', 'f', 't', 'v', 3802   -- jsonb
                UNION ALL SELECT 'json_object_agg', 'a', 'f', 't', 'v', 114  -- json
                UNION ALL SELECT 'json_extract', 'f', 't', 'f', 'i', 25   -- text
                UNION ALL SELECT 'jsonb_set', 'f', 't', 'f', 'i', 3802    -- jsonb

                -- Array functions
                UNION ALL SELECT 'array_agg', 'a', 'f', 't', 'v', 2277    -- anyarray
                UNION ALL SELECT 'unnest', 'f', 'f', 't', 'i', 2283       -- setof any
                UNION ALL SELECT 'array_length', 'f', 't', 'f', 'i', 23   -- int4

                -- UUID functions
                UNION ALL SELECT 'uuid_generate_v4', 'f', 'f', 'f', 'v', 2950  -- uuid

                -- System functions
                UNION ALL SELECT 'version', 'f', 'f', 'f', 's', 25        -- text
                UNION ALL SELECT 'current_database', 'f', 'f', 'f', 's', 19  -- name
                UNION ALL SELECT 'current_user', 'f', 'f', 'f', 's', 19   -- name
                UNION ALL SELECT 'pg_table_is_visible', 'f', 't', 'f', 's', 16  -- bool
                UNION ALL SELECT 'format_type', 'f', 't', 'f', 'i', 25    -- text
                UNION ALL SELECT 'pg_get_constraintdef', 'f', 't', 'f', 's', 25  -- text
            );
            "#,

            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '16', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Remove pg_proc view
            DROP VIEW IF EXISTS pg_proc;

            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '15', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![15],
    });
}

/// Version 17: pg_description support for object comments and documentation
fn register_v17_pg_description_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(17, Migration {
        version: 17,
        name: "pg_description_support",
        description: "Add pg_description view for object comments, table/column documentation, and complete ORM compatibility",
        up: MigrationAction::SqlBatch(&[
            // Create pg_description view with object comment metadata
            r#"
            CREATE VIEW IF NOT EXISTS pg_description AS
            SELECT
                objoid,
                classoid,
                objsubid,
                description
            FROM (
                -- Table comments (objsubid = 0)
                SELECT
                    object_oid as objoid,
                    1259 as classoid,                                  -- pg_class OID
                    subobject_id as objsubid,                          -- 0 for table itself
                    comment_text as description
                FROM __pgsqlite_comments
                WHERE catalog_name = 'pg_class' AND subobject_id = 0

                UNION ALL

                -- Column comments (objsubid = column number)
                SELECT
                    object_oid as objoid,
                    1259 as classoid,                                  -- pg_class OID
                    subobject_id as objsubid,                          -- Column number
                    comment_text as description
                FROM __pgsqlite_comments
                WHERE catalog_name = 'pg_class' AND subobject_id > 0

                UNION ALL

                -- Function comments (objsubid = 0)
                SELECT
                    object_oid as objoid,
                    1255 as classoid,                                  -- pg_proc OID
                    subobject_id as objsubid,                          -- 0 for function itself
                    comment_text as description
                FROM __pgsqlite_comments
                WHERE catalog_name = 'pg_proc'
            )
            WHERE description IS NOT NULL AND description != '';
            "#,

            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '17', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Remove pg_description view
            DROP VIEW IF EXISTS pg_description;

            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '16', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![16],
    });
}

/// Version 18: Add pg_roles and pg_user support
fn register_v18_pg_roles_user_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(18, Migration {
        version: 18,
        name: "pg_roles_user_support",
        description: "Add PostgreSQL pg_roles and pg_user views for user and role management",
        up: MigrationAction::SqlBatch(&[
            // Create pg_roles view for role information
            r#"
            CREATE VIEW IF NOT EXISTS pg_roles AS
            SELECT
                10 as oid,
                'postgres' as rolname,
                't' as rolsuper,
                't' as rolinherit,
                't' as rolcreaterole,
                't' as rolcreatedb,
                't' as rolcanlogin,
                't' as rolreplication,
                -1 as rolconnlimit,
                '********' as rolpassword,
                NULL as rolvaliduntil,
                't' as rolbypassrls,
                NULL as rolconfig
            UNION ALL
            SELECT
                0 as oid,
                'public' as rolname,
                'f' as rolsuper,
                't' as rolinherit,
                'f' as rolcreaterole,
                'f' as rolcreatedb,
                'f' as rolcanlogin,
                'f' as rolreplication,
                -1 as rolconnlimit,
                NULL as rolpassword,
                NULL as rolvaliduntil,
                'f' as rolbypassrls,
                NULL as rolconfig
            UNION ALL
            SELECT
                100 as oid,
                'pgsqlite_user' as rolname,
                't' as rolsuper,
                't' as rolinherit,
                't' as rolcreaterole,
                't' as rolcreatedb,
                't' as rolcanlogin,
                'f' as rolreplication,
                -1 as rolconnlimit,
                '********' as rolpassword,
                NULL as rolvaliduntil,
                't' as rolbypassrls,
                NULL as rolconfig;
            "#,
            // Create pg_user view for user information
            r#"
            CREATE VIEW IF NOT EXISTS pg_user AS
            SELECT
                'postgres' as usename,
                10 as usesysid,
                't' as usecreatedb,
                't' as usesuper,
                't' as userepl,
                't' as usebypassrls,
                '********' as passwd,
                NULL as valuntil,
                NULL as useconfig
            UNION ALL
            SELECT
                'pgsqlite_user' as usename,
                100 as usesysid,
                't' as usecreatedb,
                't' as usesuper,
                'f' as userepl,
                't' as usebypassrls,
                '********' as passwd,
                NULL as valuntil,
                NULL as useconfig;
            "#,
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '18', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- Remove pg_roles and pg_user views
            DROP VIEW IF EXISTS pg_roles;
            DROP VIEW IF EXISTS pg_user;

            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '17', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![17],
    });
}

/// Version 19: Add pg_stats support for query optimization hints
fn register_v19_pg_stats_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(19, Migration {
        version: 19,
        name: "pg_stats_support",
        description: "Add PostgreSQL pg_stats view for query optimization and performance hints",
        up: MigrationAction::SqlBatch(&[
            // Note: pg_stats is handled by the catalog interceptor, no SQLite view needed
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '19', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- pg_stats is handled by catalog interceptor, no view to remove
            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '18', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![18],
    });
}

/// Version 20: Add information_schema.routines support for function metadata
fn register_v20_information_schema_routines_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(20, Migration {
        version: 20,
        name: "information_schema_routines_support",
        description: "Add PostgreSQL information_schema.routines view for function and procedure metadata",
        up: MigrationAction::SqlBatch(&[
            // Note: information_schema.routines is handled by the catalog interceptor, no SQLite view needed
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '20', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- information_schema.routines is handled by catalog interceptor, no view to remove
            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '19', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![19],
    });
}

/// Version 21: Add information_schema.views support for view metadata
fn register_v21_information_schema_views_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(21, Migration {
        version: 21,
        name: "information_schema_views_support",
        description: "Add PostgreSQL information_schema.views view for view metadata and introspection",
        up: MigrationAction::SqlBatch(&[
            // Note: information_schema.views is handled by the catalog interceptor, no SQLite view needed
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '21', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- information_schema.views is handled by catalog interceptor, no view to remove
            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '20', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![20],
    });
}

fn register_v22_information_schema_referential_constraints_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(22, Migration {
        version: 22,
        name: "information_schema_referential_constraints_support",
        description: "Add PostgreSQL information_schema.referential_constraints view for foreign key constraint metadata and introspection",
        up: MigrationAction::SqlBatch(&[
            // Note: information_schema.referential_constraints is handled by the catalog interceptor, no SQLite view needed
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '22', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- information_schema.referential_constraints is handled by catalog interceptor, no view to remove
            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '21', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![21],
    });
}

/// Version 23: information_schema.check_constraints support
fn register_v23_information_schema_check_constraints_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(23, Migration {
        version: 23,
        name: "information_schema_check_constraints",
        description: "Add PostgreSQL information_schema.check_constraints view for check constraint metadata and introspection",
        up: MigrationAction::SqlBatch(&[
            // Note: information_schema.check_constraints is handled by the catalog interceptor, no SQLite view needed
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '23', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- information_schema.check_constraints is handled by catalog interceptor, no view to remove
            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '22', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![22],
    });
}

/// Version 24: pg_tablespace support
fn register_v24_pg_tablespace_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(24, Migration {
        version: 24,
        name: "pg_tablespace_support",
        description: "Add PostgreSQL pg_tablespace catalog support for tablespace introspection and ORM compatibility",
        up: MigrationAction::SqlBatch(&[
            // Note: pg_tablespace is handled by the catalog interceptor, no SQLite view needed
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '24', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- pg_tablespace is handled by catalog interceptor, no view to remove
            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '23', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![23],
    });
}

/// Version 25: information_schema.triggers support
fn register_v25_information_schema_triggers_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(25, Migration {
        version: 25,
        name: "information_schema_triggers_support",
        description: "Add PostgreSQL information_schema.triggers support for trigger introspection and ORM compatibility",
        up: MigrationAction::SqlBatch(&[
            // Note: information_schema.triggers is handled by the catalog interceptor, no SQLite view needed
            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '25', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::Sql(r#"
            -- information_schema.triggers is handled by catalog interceptor, no view to remove
            -- Restore schema version
            UPDATE __pgsqlite_metadata
            SET value = '24', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
        "#)),
        dependencies: vec![24],
    });
}

/// Version 26: Enhanced pg_attribute support with proper default and identity detection
fn register_v26_enhanced_pg_attribute_support(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(26, Migration {
        version: 26,
        name: "enhanced_pg_attribute_support",
        description: "Enhanced pg_attribute view with proper default and identity column detection for JOIN queries",
        up: MigrationAction::SqlBatch(&[
            // Drop existing views separately to ensure they're really gone
            r#"DROP VIEW IF EXISTS pg_attribute"#,
            r#"DROP VIEW IF EXISTS pg_class"#,

            // Recreate pg_class with SQLite built-in functions for consistent OID generation
            r#"
            CREATE VIEW IF NOT EXISTS pg_class AS
            SELECT
                -- Use SQLite built-in functions for consistent OID generation
                CAST(
                    (
                        (unicode(substr(name, 1, 1)) * 1000000) +
                        (unicode(substr(name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(name || '  ', 3, 1)) * 100) +
                        (length(name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as oid,
                name as relname,
                2200 as relnamespace,  -- public schema
                CASE
                    WHEN type = 'table' THEN 'r'
                    WHEN type = 'view' THEN 'v'
                    WHEN type = 'index' THEN 'i'
                END as relkind,
                10 as relowner,
                CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                0 as relfilenode,
                0 as reltablespace,
                0 as relpages,
                -1 as reltuples,
                0 as relallvisible,
                0 as reltoastrelid,
                CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                'f' as relisshared,
                'p' as relpersistence,
                'h' as relkind_full,
                't' as relispopulated,
                'v' as relreplident,
                't' as relispartition,
                0 as relrewrite,
                0 as relfrozenxid,
                0 as relminmxid,
                NULL as relacl,
                NULL as reloptions,
                NULL as relpartbound
            FROM sqlite_master
            WHERE type IN ('table', 'view', 'index')
              AND name NOT LIKE 'sqlite_%'
              AND name NOT LIKE '__pgsqlite_%';
            "#,

            // Create enhanced pg_attribute view with proper default and identity detection
            r#"
            CREATE VIEW IF NOT EXISTS pg_attribute AS
            SELECT
                CAST(
                    (
                        (unicode(substr(m.name, 1, 1)) * 1000000) +
                        (unicode(substr(m.name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(m.name || '  ', 3, 1)) * 100) +
                        (length(m.name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as attrelid,
                p.cid + 1 as attnum,
                p.name as attname,
                CASE
                    WHEN p.type LIKE '%INT%' THEN 23
                    WHEN p.type = 'TEXT' THEN 25
                    WHEN p.type = 'REAL' THEN 700
                    WHEN p.type = 'BLOB' THEN 17
                    WHEN p.type LIKE '%CHAR%' THEN 1043
                    WHEN p.type = 'BOOLEAN' THEN 16
                    WHEN p.type = 'DATE' THEN 1082
                    WHEN p.type LIKE 'TIME%' THEN 1083
                    WHEN p.type LIKE 'TIMESTAMP%' THEN 1114
                    ELSE 25
                END as atttypid,
                -1 as attstattarget,
                0 as attlen,
                0 as attndims,
                -1 as attcacheoff,
                CASE WHEN p."notnull" = 1 THEN 't' ELSE 'f' END as attnotnull,

                -- Enhanced default detection using pg_attrdef table
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM pg_attrdef def
                        WHERE def.adrelid = CAST(
                            (
                                (unicode(substr(m.name, 1, 1)) * 1000000) +
                                (unicode(substr(m.name || ' ', 2, 1)) * 10000) +
                                (unicode(substr(m.name || '  ', 3, 1)) * 100) +
                                (length(m.name) * 7)
                            ) % 1000000 + 16384
                        AS TEXT)
                        AND def.adnum = CAST(p.cid + 1 AS TEXT)
                    ) THEN 't'
                    ELSE 'f'
                END as atthasdef,

                'f' as atthasmissing,

                -- Enhanced identity column detection for INTEGER PRIMARY KEY
                CASE
                    WHEN p.type LIKE '%INT%' AND p.pk = 1 THEN 'd'
                    ELSE ''
                END as attidentity,

                '' as attgenerated,
                'f' as attisdropped,
                't' as attislocal,
                0 as attinhcount,
                0 as attcollation,
                '' as attacl,
                '' as attoptions,
                '' as attfdwoptions,
                '' as attmissingval
            FROM pragma_table_info(m.name) p
            JOIN sqlite_master m ON m.type = 'table'
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND m.name NOT LIKE '__pgsqlite_%';
            "#,

            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '26', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::SqlBatch(&[
            // Drop enhanced view
            r#"
            DROP VIEW IF EXISTS pg_attribute;
            "#,

            // Restore original simple view
            r#"
            CREATE VIEW IF NOT EXISTS pg_attribute AS
            SELECT
                CAST(
                    (
                        (unicode(substr(m.name, 1, 1)) * 1000000) +
                        (unicode(substr(m.name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(m.name || '  ', 3, 1)) * 100) +
                        (length(m.name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as attrelid,
                p.cid + 1 as attnum,
                p.name as attname,
                CASE
                    WHEN p.type LIKE '%INT%' THEN 23
                    WHEN p.type = 'TEXT' THEN 25
                    WHEN p.type = 'REAL' THEN 700
                    WHEN p.type = 'BLOB' THEN 17
                    WHEN p.type LIKE '%CHAR%' THEN 1043
                    WHEN p.type = 'BOOLEAN' THEN 16
                    WHEN p.type = 'DATE' THEN 1082
                    WHEN p.type LIKE 'TIME%' THEN 1083
                    WHEN p.type LIKE 'TIMESTAMP%' THEN 1114
                    ELSE 25
                END as atttypid,
                -1 as attstattarget,
                0 as attlen,
                0 as attndims,
                -1 as attcacheoff,
                CASE WHEN p.type LIKE '%NOT NULL%' THEN 't' ELSE 'f' END as attnotnull,
                'f' as atthasdef,
                'f' as atthasmissing,
                '' as attidentity,
                '' as attgenerated,
                't' as attisdropped,
                't' as attislocal,
                0 as attinhcount,
                0 as attcollation,
                '' as attacl,
                '' as attoptions,
                '' as attfdwoptions,
                '' as attmissingval
            FROM pragma_table_info(m.name) p
            JOIN sqlite_master m ON m.type = 'table'
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND m.name NOT LIKE '__pgsqlite_%';
            "#,

            // Restore schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '25', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ])),
        dependencies: vec![25],
    });
}

/// Version 27: Fix pg_proc column types
fn register_v27_fix_pg_proc_types(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(27, Migration {
        version: 27,
        name: "fix_pg_proc_types",
        description: "Fix pg_proc view column types to ensure proper text type inference",
        up: MigrationAction::SqlBatch(&[
            // Drop and recreate the view with proper type casting
            r#"DROP VIEW IF EXISTS pg_proc;"#,

            r#"
            CREATE VIEW IF NOT EXISTS pg_proc AS
            SELECT
                (16384 + row_number() OVER ()) as oid,          -- Unique OID starting from 16384
                func_name as proname,                           -- Function name
                11 as pronamespace,                             -- pg_catalog namespace
                10 as proowner,                                 -- postgres user OID
                12 as prolang,                                  -- SQL language OID
                1 as procost,                                   -- Cost estimate
                0 as prorows,                                   -- Estimated result rows
                0 as provariadic,                               -- Variadic argument OID
                0 as prosupport,                                -- Support function OID
                CAST(func_kind AS TEXT) as prokind,             -- Function kind ('f', 'a', 'p')
                CAST('f' AS TEXT) as prosecdef,                 -- Security definer
                CAST('f' AS TEXT) as proleakproof,              -- Leak proof
                CAST(func_strict AS TEXT) as proisstrict,       -- Strict (returns null on null input)
                CAST(func_retset AS TEXT) as proretset,         -- Returns set
                CAST(func_volatile AS TEXT) as provolatile,     -- Volatility ('i', 's', 'v')
                CAST('s' AS TEXT) as proparallel,               -- Parallel safety
                0 as pronargs,                                  -- Number of arguments (simplified)
                0 as pronargdefaults,                           -- Number of default arguments
                func_rettype as prorettype,                     -- Return type OID
                '' as proargtypes,                              -- Argument types (simplified)
                NULL as proallargtypes,                         -- All argument types
                NULL as proargmodes,                            -- Argument modes
                NULL as proargnames,                            -- Argument names
                NULL as proargdefaults,                         -- Default expressions
                NULL as protrftypes,                            -- Transform types
                '' as prosrc,                                   -- Source code
                NULL as probin,                                 -- Binary location
                NULL as prosqlbody,                             -- SQL body
                NULL as proconfig,                              -- Configuration
                NULL as proacl                                  -- Access privileges
            FROM (
                -- String functions
                SELECT 'length' as func_name, 'f' as func_kind, 't' as func_strict, 'f' as func_retset, 'i' as func_volatile, 23 as func_rettype
                UNION ALL SELECT 'lower', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'upper', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'substr', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'replace', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'trim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'ltrim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'rtrim', 'f', 't', 'f', 'i', 25

                -- Math functions
                UNION ALL SELECT 'abs', 'f', 't', 'f', 'i', 23
                UNION ALL SELECT 'round', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'ceil', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'floor', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'sqrt', 'f', 't', 'f', 'i', 701
                UNION ALL SELECT 'power', 'f', 't', 'f', 'i', 701

                -- Aggregate functions
                UNION ALL SELECT 'count', 'a', 'f', 't', 'v', 20  -- bigint
                UNION ALL SELECT 'sum', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'avg', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'max', 'a', 'f', 't', 'v', 2283  -- any
                UNION ALL SELECT 'min', 'a', 'f', 't', 'v', 2283  -- any

                -- Date/time functions
                UNION ALL SELECT 'now', 'f', 'f', 'f', 'v', 1184  -- timestamptz
                UNION ALL SELECT 'date', 'f', 't', 'f', 'i', 1082  -- date
                UNION ALL SELECT 'extract', 'f', 't', 'f', 'i', 701  -- float8

                -- JSON functions
                UNION ALL SELECT 'json_agg', 'a', 'f', 't', 'v', 114     -- json
                UNION ALL SELECT 'jsonb_agg', 'a', 'f', 't', 'v', 3802   -- jsonb
                UNION ALL SELECT 'json_object_agg', 'a', 'f', 't', 'v', 114  -- json
                UNION ALL SELECT 'json_extract', 'f', 't', 'f', 'i', 25   -- text
                UNION ALL SELECT 'jsonb_set', 'f', 't', 'f', 'i', 3802    -- jsonb

                -- Array functions
                UNION ALL SELECT 'array_agg', 'a', 'f', 't', 'v', 2277    -- anyarray
                UNION ALL SELECT 'unnest', 'f', 'f', 't', 'i', 2283       -- setof any
                UNION ALL SELECT 'array_length', 'f', 't', 'f', 'i', 23   -- int4

                -- UUID functions
                UNION ALL SELECT 'uuid_generate_v4', 'f', 'f', 'f', 'v', 2950  -- uuid

                -- System functions
                UNION ALL SELECT 'version', 'f', 'f', 'f', 's', 25         -- text
                UNION ALL SELECT 'current_database', 'f', 'f', 'f', 's', 19  -- name
                UNION ALL SELECT 'current_user', 'f', 'f', 'f', 's', 19      -- name
                UNION ALL SELECT 'session_user', 'f', 'f', 'f', 's', 19      -- name
                UNION ALL SELECT 'current_schema', 'f', 'f', 'f', 's', 19    -- name

                -- PostgreSQL system functions
                UNION ALL SELECT 'pg_has_role', 'f', 'f', 'f', 's', 16       -- boolean
                UNION ALL SELECT 'has_table_privilege', 'f', 'f', 'f', 's', 16  -- boolean

                -- Full-text search
                UNION ALL SELECT 'to_tsvector', 'f', 't', 'f', 'i', 3614     -- tsvector
                UNION ALL SELECT 'to_tsquery', 'f', 't', 'f', 'i', 3615      -- tsquery
                UNION ALL SELECT 'plainto_tsquery', 'f', 't', 'f', 'i', 3615 -- tsquery
            );
            "#,

            // Update schema version
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '27', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::SqlBatch(&[
            // Restore previous version
            r#"DROP VIEW IF EXISTS pg_proc;"#,

            r#"
            UPDATE __pgsqlite_metadata
            SET value = '26', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ])),
        dependencies: vec![26],
    });
}

/// Version 28: Serve pg_class from SQLite with full column parity.
/// Adds the nine columns the Rust pg_class handler used to synthesize, assigns internal
/// pg_*/information_schema_* relations to their proper namespaces, and fixes
/// three pre-existing view bugs (relkind_full is not a real PostgreSQL column;
/// relreplident should be 'd'; relispartition should be 'f').
fn register_v28_pg_class_full_columns(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(28, Migration {
        version: 28,
        name: "pg_class_full_columns",
        description: "Enrich pg_class view to full 33-column parity and namespace internal relations so SQLite can serve pg_class directly",
        up: MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS pg_class"#,
            r#"DROP VIEW IF EXISTS pg_namespace"#,

            r#"
            CREATE VIEW pg_namespace AS
                SELECT 11 as oid, 'pg_catalog' as nspname, 10 as nspowner, NULL as nspacl
                UNION ALL
                SELECT 2200 as oid, 'public' as nspname, 10 as nspowner, NULL as nspacl
                UNION ALL
                SELECT 13000 as oid, 'information_schema' as nspname, 10 as nspowner, NULL as nspacl
            "#,

            r#"
            CREATE VIEW pg_class AS
            WITH base AS (
                SELECT name, type,
                    ((unicode(substr(name, 1, 1)) * 1000000) +
                     (unicode(substr(name || ' ', 2, 1)) * 10000) +
                     (unicode(substr(name || '  ', 3, 1)) * 100) +
                     (length(name) * 7)) % 1000000 + 16384 AS oid_num
                FROM sqlite_master
                WHERE type IN ('table', 'view', 'index')
                  AND name NOT LIKE 'sqlite_%'
                  AND name NOT LIKE '__pgsqlite_%'
            )
            SELECT
                CAST(oid_num AS TEXT) as oid,
                name as relname,
                CASE
                    WHEN name LIKE 'pg\_%' ESCAPE '\' THEN 11
                    WHEN name LIKE 'information\_schema\_%' ESCAPE '\' THEN 13000
                    ELSE 2200
                END as relnamespace,
                CAST(oid_num + 1 AS TEXT) as reltype,
                0 as reloftype,
                10 as relowner,
                CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                0 as relfilenode,
                0 as reltablespace,
                0 as relpages,
                -1 as reltuples,
                0 as relallvisible,
                0 as reltoastrelid,
                CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                'f' as relisshared,
                'p' as relpersistence,
                CASE type
                    WHEN 'table' THEN 'r'
                    WHEN 'view' THEN 'v'
                    WHEN 'index' THEN 'i'
                END as relkind,
                (SELECT COUNT(*) FROM pragma_table_info(base.name)) as relnatts,
                0 as relchecks,
                'f' as relhasrules,
                CASE WHEN EXISTS(
                    SELECT 1 FROM sqlite_master t
                    WHERE t.type = 'trigger' AND t.tbl_name = base.name
                ) THEN 't' ELSE 'f' END as relhastriggers,
                'f' as relhassubclass,
                'f' as relrowsecurity,
                'f' as relforcerowsecurity,
                't' as relispopulated,
                'd' as relreplident,
                'f' as relispartition,
                0 as relrewrite,
                0 as relfrozenxid,
                0 as relminmxid,
                NULL as relacl,
                NULL as reloptions,
                NULL as relpartbound
            FROM base
            "#,

            r#"
            UPDATE __pgsqlite_metadata
            SET value = '28', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS pg_class"#,
            r#"DROP VIEW IF EXISTS pg_namespace"#,

            // Restore the v26 pg_class view: copied verbatim from
            // register_v26_enhanced_pg_attribute_support's `up`.
            r#"
            CREATE VIEW IF NOT EXISTS pg_class AS
            SELECT
                -- Use SQLite built-in functions for consistent OID generation
                CAST(
                    (
                        (unicode(substr(name, 1, 1)) * 1000000) +
                        (unicode(substr(name || ' ', 2, 1)) * 10000) +
                        (unicode(substr(name || '  ', 3, 1)) * 100) +
                        (length(name) * 7)
                    ) % 1000000 + 16384
                AS TEXT) as oid,
                name as relname,
                2200 as relnamespace,  -- public schema
                CASE
                    WHEN type = 'table' THEN 'r'
                    WHEN type = 'view' THEN 'v'
                    WHEN type = 'index' THEN 'i'
                END as relkind,
                10 as relowner,
                CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                0 as relfilenode,
                0 as reltablespace,
                0 as relpages,
                -1 as reltuples,
                0 as relallvisible,
                0 as reltoastrelid,
                CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                'f' as relisshared,
                'p' as relpersistence,
                'h' as relkind_full,
                't' as relispopulated,
                'v' as relreplident,
                't' as relispartition,
                0 as relrewrite,
                0 as relfrozenxid,
                0 as relminmxid,
                NULL as relacl,
                NULL as reloptions,
                NULL as relpartbound
            FROM sqlite_master
            WHERE type IN ('table', 'view', 'index')
              AND name NOT LIKE 'sqlite_%'
              AND name NOT LIKE '__pgsqlite_%';
            "#,

            // Restore the two-row pg_namespace view: copied verbatim from
            // register_v5_pg_catalog_tables's `up`.
            r#"
                CREATE VIEW IF NOT EXISTS pg_namespace AS
                SELECT 
                    11 as oid,
                    'pg_catalog' as nspname,
                    10 as nspowner,
                    NULL as nspacl
                UNION ALL
                SELECT 
                    2200 as oid,
                    'public' as nspname,
                    10 as nspowner,
                    NULL as nspacl;
            "#,

            r#"
            UPDATE __pgsqlite_metadata
            SET value = '27', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ])),
        dependencies: vec![27],
    });
}

/// Version 29: Namespace-aware information_schema views (#88)
///
/// The views are rebuilt rather than patched. `information_schema_tables`
/// derives `table_schema` from `__pgsqlite_relnamespace` rather than hardcoding
/// `'public'`, and reads the UDF directly rather than `pg_class.relnamespace` so
/// it does not inherit v28's `LIKE 'pg\_%'` heuristic (#102).
///
/// `information_schema_columns` reads sqlite_master, pragma_table_info and
/// __pgsqlite_schema directly rather than layering on pg_attribute, which keeps
/// this migration off a view every ORM reads and is what makes column_default,
/// is_nullable, character_maximum_length and numeric precision/scale reachable.
fn register_v29_information_schema_namespace(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(29, Migration {
        version: 29,
        name: "information_schema_namespace",
        description: "Namespace-aware information_schema.tables and .columns served from SQLite",
        up: MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS information_schema_tables"#,
            r#"DROP VIEW IF EXISTS information_schema_columns"#,

            // Column order matches PostgreSQL: is_insertable_into is 10th, not
            // 5th as in v14. The deleted Rust handler already used this order.
            r#"
            CREATE VIEW information_schema_tables AS
            SELECT
                'main' as table_catalog,
                n.nspname as table_schema,
                c.relname as table_name,
                CASE c.relkind
                    WHEN 'r' THEN 'BASE TABLE'
                    WHEN 'v' THEN 'VIEW'
                    ELSE 'UNKNOWN'
                END as table_type,
                NULL as self_referencing_column_name,
                NULL as reference_generation,
                NULL as user_defined_type_catalog,
                NULL as user_defined_type_schema,
                NULL as user_defined_type_name,
                CASE c.relkind WHEN 'r' THEN 'YES' ELSE 'NO' END as is_insertable_into,
                'NO' as is_typed,
                NULL as commit_action
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = __pgsqlite_relnamespace(c.relname)
            WHERE c.relkind IN ('r', 'v')
            "#,

            // 44 columns in v14's order, which matches PostgreSQL.
            // substr(...) <> '__pgsqlite_' rather than LIKE '__pgsqlite_%':
            // `_` is a LIKE wildcard, so the LIKE form matches unrelated names.
            r#"
            CREATE VIEW information_schema_columns AS
            SELECT
                'main' as table_catalog,
                n.nspname as table_schema,
                m.name as table_name,
                p.name as column_name,
                p.cid + 1 as ordinal_position,
                p.dflt_value as column_default,
                CASE WHEN p."notnull" = 1 OR p.pk > 0 THEN 'NO' ELSE 'YES' END as is_nullable,
                __pgsqlite_pg_data_type(COALESCE(s.pg_type, p.type)) as data_type,
                __pgsqlite_char_max_length(COALESCE(s.pg_type, p.type)) as character_maximum_length,
                __pgsqlite_char_max_length(COALESCE(s.pg_type, p.type)) as character_octet_length,
                __pgsqlite_numeric_precision(COALESCE(s.pg_type, p.type)) as numeric_precision,
                CASE __pgsqlite_pg_data_type(COALESCE(s.pg_type, p.type))
                    WHEN 'smallint' THEN 2
                    WHEN 'integer' THEN 2
                    WHEN 'bigint' THEN 2
                    WHEN 'real' THEN 2
                    WHEN 'double precision' THEN 2
                    WHEN 'numeric' THEN 10
                    ELSE NULL
                END as numeric_precision_radix,
                __pgsqlite_numeric_scale(COALESCE(s.pg_type, p.type)) as numeric_scale,
                NULL as datetime_precision,
                NULL as interval_type,
                NULL as interval_precision,
                NULL as character_set_catalog,
                NULL as character_set_schema,
                NULL as character_set_name,
                NULL as collation_catalog,
                NULL as collation_schema,
                NULL as collation_name,
                NULL as domain_catalog,
                NULL as domain_schema,
                NULL as domain_name,
                'main' as udt_catalog,
                'pg_catalog' as udt_schema,
                __pgsqlite_pg_data_type(COALESCE(s.pg_type, p.type)) as udt_name,
                NULL as scope_catalog,
                NULL as scope_schema,
                NULL as scope_name,
                NULL as maximum_cardinality,
                p.cid + 1 as dtd_identifier,
                'NO' as is_self_referencing,
                'NO' as is_identity,
                NULL as identity_generation,
                NULL as identity_start,
                NULL as identity_increment,
                NULL as identity_maximum,
                NULL as identity_minimum,
                'NO' as identity_cycle,
                'NEVER' as is_generated,
                NULL as generation_expression,
                'YES' as is_updatable
            FROM sqlite_master m
            JOIN pragma_table_info(m.name) p
            LEFT JOIN __pgsqlite_schema s
                ON s.table_name = m.name AND s.column_name = p.name
            JOIN pg_namespace n ON n.oid = __pgsqlite_relnamespace(m.name)
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND substr(m.name, 1, 11) <> '__pgsqlite_'
            "#,

            r#"
            UPDATE __pgsqlite_metadata
            SET value = '29', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS information_schema_tables"#,
            r#"DROP VIEW IF EXISTS information_schema_columns"#,

            // Restore the v14 views: copied verbatim from
            // register_v14_information_schema_views's `up`.
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_tables AS
            SELECT
                'main' as table_catalog,
                'public' as table_schema,
                relname as table_name,
                CASE relkind
                    WHEN 'r' THEN 'BASE TABLE'
                    WHEN 'v' THEN 'VIEW'
                    ELSE 'UNKNOWN'
                END as table_type,
                'YES' as is_insertable_into,
                NULL as self_referencing_column_name,
                NULL as reference_generation,
                NULL as user_defined_type_catalog,
                NULL as user_defined_type_schema,
                NULL as user_defined_type_name,
                'NO' as is_typed,
                'NO' as commit_action
            FROM pg_class
            WHERE relkind IN ('r', 'v');
            "#,

            // NOTE TO IMPLEMENTER: this `down` is never executed. No rollback
            // path exists in src/migration/ -- `Migration::down` is stored and
            // never read. It is populated to match repo convention so a future
            // rollback runner finds it, not because it can be tested.
            r#"
            CREATE VIEW IF NOT EXISTS information_schema_columns AS
            SELECT
                'main' as table_catalog,
                'public' as table_schema,
                c.relname as table_name,
                a.attname as column_name,
                a.attnum as ordinal_position,
                NULL as column_default,
                CASE WHEN a.attnotnull = 't' THEN 'NO' ELSE 'YES' END as is_nullable,
                CASE a.atttypid
                    WHEN 23 THEN 'integer'
                    WHEN 25 THEN 'text'
                    WHEN 700 THEN 'real'
                    WHEN 701 THEN 'double precision'
                    WHEN 17 THEN 'bytea'
                    WHEN 1043 THEN 'character varying'
                    WHEN 1042 THEN 'character'
                    WHEN 16 THEN 'boolean'
                    WHEN 1082 THEN 'date'
                    WHEN 1083 THEN 'time without time zone'
                    WHEN 1114 THEN 'timestamp without time zone'
                    WHEN 1184 THEN 'timestamp with time zone'
                    WHEN 1700 THEN 'numeric'
                    ELSE 'text'
                END as data_type,
                NULL as character_maximum_length,
                NULL as character_octet_length,
                NULL as numeric_precision,
                NULL as numeric_precision_radix,
                NULL as numeric_scale,
                NULL as datetime_precision,
                NULL as interval_type,
                NULL as interval_precision,
                NULL as character_set_catalog,
                NULL as character_set_schema,
                NULL as character_set_name,
                NULL as collation_catalog,
                NULL as collation_schema,
                NULL as collation_name,
                NULL as domain_catalog,
                NULL as domain_schema,
                NULL as domain_name,
                NULL as udt_catalog,
                NULL as udt_schema,
                NULL as udt_name,
                NULL as scope_catalog,
                NULL as scope_schema,
                NULL as scope_name,
                NULL as maximum_cardinality,
                NULL as dtd_identifier,
                'NO' as is_self_referencing,
                'NO' as is_identity,
                NULL as identity_generation,
                NULL as identity_start,
                NULL as identity_increment,
                NULL as identity_maximum,
                NULL as identity_minimum,
                NULL as identity_cycle,
                'NO' as is_generated,
                NULL as generation_expression,
                'NO' as is_updatable
            FROM pg_class c
            JOIN pg_attribute a ON c.oid = a.attrelid
            WHERE c.relkind = 'r'
              AND a.attnum > 0;
            "#,

            r#"
            UPDATE __pgsqlite_metadata
            SET value = '28', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ])),
        dependencies: vec![28],
    });
}

fn register_v30_multi_database_registry(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(30, Migration {
        version: 30,
        name: "multi_database_registry",
        description: "Add __pgsqlite_databases registry table and re-point pg_database view at it for multi-database support",
        up: MigrationAction::SqlBatch(&[
            r#"
            -- Per-file registry table listing every database served by this process.
            -- Populated at server startup (multi-database mode) so that querying
            -- pg_database from any file lists all databases.
            CREATE TABLE IF NOT EXISTS __pgsqlite_databases (
                oid INTEGER PRIMARY KEY,
                datname TEXT NOT NULL,
                datdba INTEGER DEFAULT 10,
                encoding INTEGER DEFAULT 6,
                datlocprovider TEXT DEFAULT 'c',
                datistemplate INTEGER DEFAULT 0,
                datallowconn INTEGER DEFAULT 1,
                dathasloginevt INTEGER DEFAULT 0,
                datconnlimit INTEGER DEFAULT -1,
                datfrozenxid INTEGER DEFAULT 1,
                datminmxid INTEGER DEFAULT 1,
                dattablespace INTEGER DEFAULT 1663,
                datcollate TEXT DEFAULT 'en_US.UTF-8',
                datctype TEXT DEFAULT 'en_US.UTF-8',
                datlocale TEXT DEFAULT 'en_US.UTF-8',
                daticurules TEXT,
                datcollversion TEXT,
                datacl TEXT
            );
            "#,
            r#"
            -- Keep the single-database view usable before main() syncs a
            -- multi-database registry (tests and library callers use it too).
            INSERT OR IGNORE INTO __pgsqlite_databases (oid, datname)
            VALUES (1, 'main');
            "#,
            r#"
            -- Re-point pg_database at the registry table so every file can list
            -- all databases served by this process.
            DROP VIEW IF EXISTS pg_database;
            CREATE VIEW pg_database AS SELECT * FROM __pgsqlite_databases;
            "#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '30', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS pg_database;"#,
            r#"DROP TABLE IF EXISTS __pgsqlite_databases;"#,
            r#"
            -- Restore the single-database pg_database view
            CREATE VIEW IF NOT EXISTS pg_database AS
            SELECT
                1 as oid,
                'main' as datname,
                10 as datdba,
                6 as encoding,
                'c' as datlocprovider,
                false as datistemplate,
                true as datallowconn,
                false as dathasloginevt,
                -1 as datconnlimit,
                1 as datfrozenxid,
                1 as datminmxid,
                1663 as dattablespace,
                'en_US.UTF-8' as datcollate,
                'en_US.UTF-8' as datctype,
                'en_US.UTF-8' as datlocale,
                NULL as daticurules,
                NULL as datcollversion,
                NULL as datacl;
            "#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '29', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ])),
        dependencies: vec![29],
    });
}

fn register_v31_pg_class_exact_namespace(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(31, Migration {
        version: 31,
        name: "pg_class_exact_namespace",
        description: "Assign pg_class.relnamespace from the exact internal-relation registry instead of name prefixes",
        up: MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS pg_class"#,
            r#"
            CREATE VIEW pg_class AS
            WITH base AS (
                SELECT name, type,
                    ((unicode(substr(name, 1, 1)) * 1000000) +
                     (unicode(substr(name || ' ', 2, 1)) * 10000) +
                     (unicode(substr(name || '  ', 3, 1)) * 100) +
                     (length(name) * 7)) % 1000000 + 16384 AS oid_num
                FROM sqlite_master
                WHERE type IN ('table', 'view', 'index')
                  AND name NOT LIKE 'sqlite_%'
                  AND name NOT LIKE '__pgsqlite_%'
            )
            SELECT
                CAST(oid_num AS TEXT) as oid,
                name as relname,
                __pgsqlite_relnamespace(name) as relnamespace,
                CAST(oid_num + 1 AS TEXT) as reltype,
                0 as reloftype,
                10 as relowner,
                CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                0 as relfilenode,
                0 as reltablespace,
                0 as relpages,
                -1 as reltuples,
                0 as relallvisible,
                0 as reltoastrelid,
                CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                'f' as relisshared,
                'p' as relpersistence,
                CASE type
                    WHEN 'table' THEN 'r'
                    WHEN 'view' THEN 'v'
                    WHEN 'index' THEN 'i'
                END as relkind,
                (SELECT COUNT(*) FROM pragma_table_info(base.name)) as relnatts,
                0 as relchecks,
                'f' as relhasrules,
                CASE WHEN EXISTS(
                    SELECT 1 FROM sqlite_master t
                    WHERE t.type = 'trigger' AND t.tbl_name = base.name
                ) THEN 't' ELSE 'f' END as relhastriggers,
                'f' as relhassubclass,
                'f' as relrowsecurity,
                'f' as relforcerowsecurity,
                't' as relispopulated,
                'd' as relreplident,
                'f' as relispartition,
                0 as relrewrite,
                0 as relfrozenxid,
                0 as relminmxid,
                NULL as relacl,
                NULL as reloptions,
                NULL as relpartbound
            FROM base
            "#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '31', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: Some(MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS pg_class"#,
            r#"
            CREATE VIEW pg_class AS
            WITH base AS (
                SELECT name, type,
                    ((unicode(substr(name, 1, 1)) * 1000000) +
                     (unicode(substr(name || ' ', 2, 1)) * 10000) +
                     (unicode(substr(name || '  ', 3, 1)) * 100) +
                     (length(name) * 7)) % 1000000 + 16384 AS oid_num
                FROM sqlite_master
                WHERE type IN ('table', 'view', 'index')
                  AND name NOT LIKE 'sqlite_%'
                  AND name NOT LIKE '__pgsqlite_%'
            )
            SELECT
                CAST(oid_num AS TEXT) as oid,
                name as relname,
                CASE
                    WHEN name LIKE 'pg\_%' ESCAPE '\' THEN 11
                    WHEN name LIKE 'information\_schema\_%' ESCAPE '\' THEN 13000
                    ELSE 2200
                END as relnamespace,
                CAST(oid_num + 1 AS TEXT) as reltype,
                0 as reloftype,
                10 as relowner,
                CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
                0 as relfilenode,
                0 as reltablespace,
                0 as relpages,
                -1 as reltuples,
                0 as relallvisible,
                0 as reltoastrelid,
                CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
                'f' as relisshared,
                'p' as relpersistence,
                CASE type
                    WHEN 'table' THEN 'r'
                    WHEN 'view' THEN 'v'
                    WHEN 'index' THEN 'i'
                END as relkind,
                (SELECT COUNT(*) FROM pragma_table_info(base.name)) as relnatts,
                0 as relchecks,
                'f' as relhasrules,
                CASE WHEN EXISTS(
                    SELECT 1 FROM sqlite_master t
                    WHERE t.type = 'trigger' AND t.tbl_name = base.name
                ) THEN 't' ELSE 'f' END as relhastriggers,
                'f' as relhassubclass,
                'f' as relrowsecurity,
                'f' as relforcerowsecurity,
                't' as relispopulated,
                'd' as relreplident,
                'f' as relispartition,
                0 as relrewrite,
                0 as relfrozenxid,
                0 as relminmxid,
                NULL as relacl,
                NULL as reloptions,
                NULL as relpartbound
            FROM base
            "#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '30', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ])),
        dependencies: vec![30],
    });
}

/// Version 32: One stable, low-collision OID formula for relations and persisted catalogs.
fn register_v32_canonical_relation_oids(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(32, Migration {
        version: 32,
        name: "canonical_relation_oids",
        description: "Use one stable low-collision relation OID formula in views and persisted catalogs",
        up: MigrationAction::Function(migrate_v32_canonical_relation_oids),
        down: None,
        dependencies: vec![31],
    });
}

fn migrate_v32_canonical_relation_oids(conn: &rusqlite::Connection) -> anyhow::Result<()> {
    crate::catalog::oid_registry::register_sqlite_relations(conn)?;
    let catalog_tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'
         AND name IN ('pg_constraint', 'pg_attrdef', 'pg_index', 'pg_depend')",
        [],
        |row| row.get(0),
    )?;

    // These catalogs are derived from sqlite_master DDL. Rebuilding them resolves
    // rows whose old OIDs collided (the old value alone cannot identify the table).
    if catalog_tables == 4 {
        conn.execute("DELETE FROM pg_constraint", [])?;
        conn.execute("DELETE FROM pg_attrdef", [])?;
        conn.execute("DELETE FROM pg_index", [])?;
        conn.execute("DELETE FROM pg_depend", [])?;

        let tables: Vec<String> = {
            let mut stmt = conn.prepare(
                "SELECT name FROM sqlite_master
                 WHERE type = 'table' AND sql IS NOT NULL
                   AND name NOT LIKE 'sqlite_%'
                   AND name NOT LIKE '__pgsqlite_%'
                 ORDER BY name",
            )?;
            let rows = stmt.query_map([], |row| row.get(0))?;
            rows.collect::<std::result::Result<Vec<String>, rusqlite::Error>>()?
        };
        for table in tables {
            crate::catalog::constraint_populator::populate_constraints_for_table(conn, &table)?;
        }

        // Explicit indexes on internal __pgsqlite_* tables were also written by the old
        // migration v5 populator. Rebuild those rows too, keeping its minimal shape.
        let internal_indexes: Vec<(String, String, String)> = {
            let mut stmt = conn.prepare(
                "SELECT name, tbl_name, sql FROM sqlite_master
                 WHERE type = 'index' AND sql IS NOT NULL
                   AND tbl_name LIKE '__pgsqlite_%'",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
            rows.collect::<std::result::Result<Vec<_>, rusqlite::Error>>()?
        };
        for (index_name, table_name, create_sql) in internal_indexes {
            let index_oid = crate::catalog::oid_registry::ensure_relation_oid(conn, &index_name)?.to_string();
            let table_oid = crate::catalog::oid_registry::ensure_relation_oid(conn, &table_name)?.to_string();
            let is_unique = create_sql.to_uppercase().contains("UNIQUE") as i32;
            conn.execute(
                "INSERT OR IGNORE INTO pg_index (
                    indexrelid, indrelid, indnatts, indnkeyatts, indisunique, indisprimary
                 ) VALUES (?1, ?2, 1, 1, ?3, 0)",
                rusqlite::params![index_oid, table_oid, is_unique],
            )?;
        }
    }

    migrate_v32_comment_oids(conn)?;

    conn.execute_batch(r#"
        DROP VIEW IF EXISTS pg_class;
        CREATE VIEW pg_class AS
        WITH base AS (
            SELECT name, type, __pgsqlite_table_oid(name) AS oid_num
            FROM sqlite_master
            WHERE type IN ('table', 'view', 'index')
              AND name NOT LIKE 'sqlite_%'
              AND name NOT LIKE '__pgsqlite_%'
        )
        SELECT
            CAST(oid_num AS TEXT) as oid,
            name as relname,
            __pgsqlite_relnamespace(name) as relnamespace,
            CAST(oid_num + 1 AS TEXT) as reltype,
            0 as reloftype,
            10 as relowner,
            CASE WHEN type = 'index' THEN 403 ELSE 0 END as relam,
            0 as relfilenode,
            0 as reltablespace,
            0 as relpages,
            -1 as reltuples,
            0 as relallvisible,
            0 as reltoastrelid,
            CASE WHEN type = 'table' THEN 't' ELSE 'f' END as relhasindex,
            'f' as relisshared,
            'p' as relpersistence,
            CASE type
                WHEN 'table' THEN 'r'
                WHEN 'view' THEN 'v'
                WHEN 'index' THEN 'i'
            END as relkind,
            (SELECT COUNT(*) FROM pragma_table_info(base.name)) as relnatts,
            0 as relchecks,
            'f' as relhasrules,
            CASE WHEN EXISTS(
                SELECT 1 FROM sqlite_master t
                WHERE t.type = 'trigger' AND t.tbl_name = base.name
            ) THEN 't' ELSE 'f' END as relhastriggers,
            'f' as relhassubclass,
            'f' as relrowsecurity,
            'f' as relforcerowsecurity,
            't' as relispopulated,
            'd' as relreplident,
            'f' as relispartition,
            0 as relrewrite,
            0 as relfrozenxid,
            0 as relminmxid,
            NULL as relacl,
            NULL as reloptions,
            NULL as relpartbound
        FROM base;

        DROP VIEW IF EXISTS pg_attribute;
        CREATE VIEW pg_attribute AS
        SELECT
            CAST(__pgsqlite_table_oid(m.name) AS TEXT) as attrelid,
            p.cid + 1 as attnum,
            p.name as attname,
            CASE
                WHEN p.type LIKE '%INT%' THEN 23
                WHEN p.type = 'TEXT' THEN 25
                WHEN p.type = 'REAL' THEN 700
                WHEN p.type = 'BLOB' THEN 17
                WHEN p.type LIKE '%CHAR%' THEN 1043
                WHEN p.type = 'BOOLEAN' THEN 16
                WHEN p.type = 'DATE' THEN 1082
                WHEN p.type LIKE 'TIME%' THEN 1083
                WHEN p.type LIKE 'TIMESTAMP%' THEN 1114
                ELSE 25
            END as atttypid,
            -1 as attstattarget,
            0 as attlen,
            0 as attndims,
            -1 as attcacheoff,
            CASE WHEN p."notnull" = 1 THEN 't' ELSE 'f' END as attnotnull,
            CASE
                WHEN EXISTS (
                    SELECT 1 FROM pg_attrdef def
                    WHERE def.adrelid = CAST(__pgsqlite_table_oid(m.name) AS TEXT)
                    AND def.adnum = CAST(p.cid + 1 AS TEXT)
                ) THEN 't'
                ELSE 'f'
            END as atthasdef,
            'f' as atthasmissing,
            CASE
                WHEN p.type LIKE '%INT%' AND p.pk = 1 THEN 'd'
                ELSE ''
            END as attidentity,
            '' as attgenerated,
            'f' as attisdropped,
            't' as attislocal,
            0 as attinhcount,
            0 as attcollation,
            '' as attacl,
            '' as attoptions,
            '' as attfdwoptions,
            '' as attmissingval
        FROM pragma_table_info(m.name) p
        JOIN sqlite_master m ON m.type = 'table'
        WHERE m.type = 'table'
          AND m.name NOT LIKE 'sqlite_%'
          AND m.name NOT LIKE '__pgsqlite_%';

        DROP VIEW IF EXISTS pg_stat_user_tables;
        CREATE VIEW pg_stat_user_tables AS
        SELECT
            CAST(__pgsqlite_table_oid(name) AS TEXT) as relid,
            'public' as schemaname,
            name as relname,
            0 as seq_scan,
            NULL as last_seq_scan,
            0 as seq_tup_read,
            0 as idx_scan,
            NULL as last_idx_scan,
            0 as idx_tup_fetch,
            0 as n_tup_ins,
            0 as n_tup_upd,
            0 as n_tup_del,
            0 as n_tup_hot_upd,
            0 as n_tup_newpage_upd,
            0 as n_live_tup,
            0 as n_dead_tup,
            0 as n_mod_since_analyze,
            0 as n_ins_since_vacuum,
            NULL as last_vacuum,
            NULL as last_autovacuum,
            NULL as last_analyze,
            NULL as last_autoanalyze,
            0 as vacuum_count,
            0 as autovacuum_count,
            0 as analyze_count,
            0 as autoanalyze_count
        FROM sqlite_master
        WHERE type = 'table'
        AND name NOT LIKE '__pgsqlite_%'
        AND name NOT LIKE 'sqlite_%';
    "#)?;
    Ok(())
}

/// Rewrite old comment OIDs to the canonical relation OID. The old ObjectResolver
/// used DefaultHasher, so that legacy calculation is kept only for this migration.
fn migrate_v32_comment_oids(conn: &rusqlite::Connection) -> anyhow::Result<()> {
    let has_comments: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '__pgsqlite_comments')",
        [],
        |row| row.get(0),
    )?;
    if !has_comments {
        return Ok(());
    }

    let mut stmt = conn.prepare(
        "SELECT name FROM sqlite_master
         WHERE type = 'table'
           AND name NOT LIKE 'sqlite_%'
           AND name NOT LIKE '__pgsqlite_%'",
    )?;
    let names: Vec<String> = stmt
        .query_map([], |row| row.get(0))?
        .collect::<std::result::Result<Vec<String>, rusqlite::Error>>()?;
    drop(stmt);

    use std::collections::{HashMap, HashSet};
    let mut exact_to_new: HashMap<i64, i64> = HashMap::new();
    let mut ambiguous: HashSet<i64> = HashSet::new();
    for name in &names {
        let new_oid = i64::from(
            crate::catalog::oid_registry::lookup_relation_oid(conn, name)?
                .unwrap_or_else(|| crate::utils::generate_table_oid(name)),
        );
        let old_oid = i64::from(legacy_default_hash_oid(name));
        match exact_to_new.get(&old_oid) {
            Some(existing) if *existing != new_oid => {
                ambiguous.insert(old_oid);
            }
            None => {
                exact_to_new.insert(old_oid, new_oid);
            }
            _ => {}
        }
    }
    for old_oid in ambiguous {
        exact_to_new.remove(&old_oid);
    }

    let rows: Vec<(i64, i64, Option<String>)> = {
        let mut stmt = conn.prepare(
            "SELECT object_oid, subobject_id, comment_text FROM __pgsqlite_comments WHERE catalog_name = 'pg_class'",
        )?;
        stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<std::result::Result<Vec<_>, rusqlite::Error>>()?
    };
    // Remove all pg_class rows before reinserting remapped keys. Otherwise a
    // replacement for relation A can delete relation B's not-yet-processed row.
    conn.execute("DELETE FROM __pgsqlite_comments WHERE catalog_name = 'pg_class'", [])?;

    let mut case_resolution: HashMap<i64, Option<i64>> = HashMap::new();
    for (old_oid, subobject_id, comment_text) in rows {
        let new_oid = if let Some(&new_oid) = exact_to_new.get(&old_oid) {
            Some(new_oid)
        } else {
            *case_resolution.entry(old_oid).or_insert_with(|| {
                let matches: Vec<i64> = names
                    .iter()
                    .filter_map(|name| {
                        legacy_case_variant_matches(name, old_oid).map(|_| {
                            i64::from(
                                crate::catalog::oid_registry::lookup_relation_oid(conn, name)
                                    .ok()
                                    .flatten()
                                    .unwrap_or_else(|| crate::utils::generate_table_oid(name)),
                            )
                        })
                    })
                    .collect();
                if matches.len() == 1 {
                    Some(matches[0])
                } else {
                    None
                }
            })
        };
        let final_oid = match new_oid {
            Some(new_oid) => new_oid,
            None => {
                tracing::warn!(
                    "v32: could not resolve legacy pg_class comment OID {} (subobject {}); keeping it unchanged",
                    old_oid,
                    subobject_id
                );
                old_oid
            }
        };
        conn.execute(
            "INSERT OR REPLACE INTO __pgsqlite_comments (object_oid, catalog_name, subobject_id, comment_text)
             VALUES (?1, 'pg_class', ?2, ?3)",
            rusqlite::params![final_oid, subobject_id, comment_text],
        )?;
    }

    Ok(())
}

/// Find a case variant of `name` that reproduces a legacy DefaultHasher comment key.
/// Case-insensitive COMMENT could store any ASCII-case spelling of a relation name.
fn legacy_case_variant_matches(name: &str, target_oid: i64) -> Option<String> {
    let base = name.as_bytes();
    let alpha_positions: Vec<usize> = base
        .iter()
        .enumerate()
        .filter_map(|(i, b)| b.is_ascii_alphabetic().then_some(i))
        .collect();
    if alpha_positions.is_empty() {
        return (legacy_default_hash_oid(name) as i64 == target_oid).then(|| name.to_string());
    }

    let mut bytes = base.to_vec();
    for &pos in &alpha_positions {
        bytes[pos] = bytes[pos].to_ascii_lowercase();
    }
    let check = |bytes: &[u8]| legacy_default_hash_bytes(bytes) as i64 == target_oid;
    if check(&bytes) {
        return Some(String::from_utf8_lossy(&bytes).into_owned());
    }

    // The legacy target is only a 20-bit hash space, so long names have many
    // matching case variants. Exhaustive up to 24 letters; beyond that scan a
    // 25-bit Gray-code slice and report unresolved rows if none matches.
    let bits = alpha_positions.len().min(25);
    let total = 1u64 << bits;
    for i in 1..total {
        let bit = i.trailing_zeros() as usize;
        let pos = alpha_positions[bit];
        let c = bytes[pos];
        bytes[pos] = if c.is_ascii_lowercase() {
            c.to_ascii_uppercase()
        } else {
            c.to_ascii_lowercase()
        };
        if check(&bytes) {
            return Some(String::from_utf8_lossy(&bytes).into_owned());
        }
    }
    None
}

/// Legacy DefaultHasher key for a UTF-8 string, matching `str::hash`.
fn legacy_default_hash_bytes(bytes: &[u8]) -> u32 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hasher;
    let mut hasher = DefaultHasher::new();
    hasher.write(bytes);
    hasher.write_u8(0xff);
    ((hasher.finish() & 0x7FFFFFFF) % 1_000_000 + 16_384) as u32
}

/// Legacy ObjectResolver comment OID, retained only to migrate old comments.
fn legacy_default_hash_oid(name: &str) -> u32 {
    legacy_default_hash_bytes(name.as_bytes())
}

/// Version 33: pg_proc OIDs match the function-comment storage keys and
/// existing comment text is normalized to decoded SQL string values.
fn register_v33_pg_proc_comment_oids(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(33, Migration {
        version: 33,
        name: "pg_proc_comment_oids",
        description: "Use stable function OIDs in pg_proc so obj_description works for function comments",
        up: MigrationAction::Function(migrate_v33_pg_proc_comment_oids),
        down: None,
        dependencies: vec![32],
    });
}

fn migrate_v33_pg_proc_comment_oids(conn: &rusqlite::Connection) -> anyhow::Result<()> {
    let comments_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '__pgsqlite_comments')",
        [],
        |row| row.get(0),
    )?;
    if comments_exists {
        let rows: Vec<(i64, Option<String>)> = {
            let mut stmt = conn.prepare("SELECT rowid, comment_text FROM __pgsqlite_comments")?;
            stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<std::result::Result<Vec<_>, rusqlite::Error>>()?
        };
        for (rowid, text) in rows {
            if let Some(text) = text
                && text.contains("''")
            {
                conn.execute(
                    "UPDATE __pgsqlite_comments SET comment_text = ?1 WHERE rowid = ?2",
                    rusqlite::params![text.replace("''", "'"), rowid],
                )?;
            }
        }

        let has_pg_proc: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'view' AND name = 'pg_proc')",
            [],
            |row| row.get(0),
        )?;
        let names: Vec<String> = if has_pg_proc {
            let mut stmt = conn.prepare("SELECT DISTINCT proname FROM pg_proc")?;
            stmt.query_map([], |row| row.get(0))?
                .collect::<std::result::Result<Vec<String>, rusqlite::Error>>()?
        } else {
            Vec::new()
        };
        let pg_rows: Vec<(i64, i64, Option<String>)> = {
            let mut stmt = conn.prepare(
                "SELECT object_oid, subobject_id, comment_text
                 FROM __pgsqlite_comments WHERE catalog_name = 'pg_proc'",
            )?;
            stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                .collect::<std::result::Result<Vec<_>, rusqlite::Error>>()?
        };
        if !pg_rows.is_empty() {
            conn.execute("DELETE FROM __pgsqlite_comments WHERE catalog_name = 'pg_proc'", [])?;
            for (old_oid, subobject_id, comment_text) in pg_rows {
                let old_oid_u32 = old_oid as u32;
                let mut matched = Vec::new();
                for name in &names {
                    let lower = format!("function_{}", name.to_ascii_lowercase());
                    let upper = format!("function_{}", name.to_ascii_uppercase());
                    if legacy_default_hash_oid(&lower) == old_oid_u32
                        || legacy_default_hash_oid(&upper) == old_oid_u32
                    {
                        matched.push(i64::from(
                            crate::metadata::ObjectResolver::resolve_function_oid(name),
                        ));
                    }
                }
                if matched.is_empty() {
                    for name in &names {
                        if legacy_case_variant_matches(&format!("function_{name}"), old_oid)
                            .is_some()
                        {
                            matched.push(i64::from(
                                crate::metadata::ObjectResolver::resolve_function_oid(name),
                            ));
                        }
                    }
                }
                matched.sort_unstable();
                matched.dedup();
                let final_oid = if matched.len() == 1 {
                    matched[0]
                } else {
                    old_oid
                };
                conn.execute(
                    "INSERT OR REPLACE INTO __pgsqlite_comments
                     (object_oid, catalog_name, subobject_id, comment_text)
                     VALUES (?1, 'pg_proc', ?2, ?3)",
                    rusqlite::params![final_oid, subobject_id, comment_text],
                )?;
            }
        }
    }

    conn.execute_batch("DROP VIEW IF EXISTS pg_proc;")?;
    conn.execute_batch(r#"
CREATE VIEW pg_proc AS
            SELECT
                __pgsqlite_function_oid(func_name) as oid,       -- Stable OID matching comment storage
                func_name as proname,                           -- Function name
                11 as pronamespace,                             -- pg_catalog namespace
                10 as proowner,                                 -- postgres user OID
                12 as prolang,                                  -- SQL language OID
                1 as procost,                                   -- Cost estimate
                0 as prorows,                                   -- Estimated result rows
                0 as provariadic,                               -- Variadic argument OID
                0 as prosupport,                                -- Support function OID
                CAST(func_kind AS TEXT) as prokind,             -- Function kind ('f', 'a', 'p')
                CAST('f' AS TEXT) as prosecdef,                 -- Security definer
                CAST('f' AS TEXT) as proleakproof,              -- Leak proof
                CAST(func_strict AS TEXT) as proisstrict,       -- Strict (returns null on null input)
                CAST(func_retset AS TEXT) as proretset,         -- Returns set
                CAST(func_volatile AS TEXT) as provolatile,     -- Volatility ('i', 's', 'v')
                CAST('s' AS TEXT) as proparallel,               -- Parallel safety
                0 as pronargs,                                  -- Number of arguments (simplified)
                0 as pronargdefaults,                           -- Number of default arguments
                func_rettype as prorettype,                     -- Return type OID
                '' as proargtypes,                              -- Argument types (simplified)
                NULL as proallargtypes,                         -- All argument types
                NULL as proargmodes,                            -- Argument modes
                NULL as proargnames,                            -- Argument names
                NULL as proargdefaults,                         -- Default expressions
                NULL as protrftypes,                            -- Transform types
                '' as prosrc,                                   -- Source code
                NULL as probin,                                 -- Binary location
                NULL as prosqlbody,                             -- SQL body
                NULL as proconfig,                              -- Configuration
                NULL as proacl                                  -- Access privileges
            FROM (
                -- String functions
                SELECT 'length' as func_name, 'f' as func_kind, 't' as func_strict, 'f' as func_retset, 'i' as func_volatile, 23 as func_rettype
                UNION ALL SELECT 'lower', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'upper', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'substr', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'replace', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'trim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'ltrim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'rtrim', 'f', 't', 'f', 'i', 25

                -- Math functions
                UNION ALL SELECT 'abs', 'f', 't', 'f', 'i', 23
                UNION ALL SELECT 'round', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'ceil', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'floor', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'sqrt', 'f', 't', 'f', 'i', 701
                UNION ALL SELECT 'power', 'f', 't', 'f', 'i', 701

                -- Aggregate functions
                UNION ALL SELECT 'count', 'a', 'f', 't', 'v', 20  -- bigint
                UNION ALL SELECT 'sum', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'avg', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'max', 'a', 'f', 't', 'v', 2283  -- any
                UNION ALL SELECT 'min', 'a', 'f', 't', 'v', 2283  -- any

                -- Date/time functions
                UNION ALL SELECT 'now', 'f', 'f', 'f', 'v', 1184  -- timestamptz
                UNION ALL SELECT 'date', 'f', 't', 'f', 'i', 1082  -- date
                UNION ALL SELECT 'extract', 'f', 't', 'f', 'i', 701  -- float8

                -- JSON functions
                UNION ALL SELECT 'json_agg', 'a', 'f', 't', 'v', 114     -- json
                UNION ALL SELECT 'jsonb_agg', 'a', 'f', 't', 'v', 3802   -- jsonb
                UNION ALL SELECT 'json_object_agg', 'a', 'f', 't', 'v', 114  -- json
                UNION ALL SELECT 'json_extract', 'f', 't', 'f', 'i', 25   -- text
                UNION ALL SELECT 'jsonb_set', 'f', 't', 'f', 'i', 3802    -- jsonb

                -- Array functions
                UNION ALL SELECT 'array_agg', 'a', 'f', 't', 'v', 2277    -- anyarray
                UNION ALL SELECT 'unnest', 'f', 'f', 't', 'i', 2283       -- setof any
                UNION ALL SELECT 'array_length', 'f', 't', 'f', 'i', 23   -- int4

                -- UUID functions
                UNION ALL SELECT 'uuid_generate_v4', 'f', 'f', 'f', 'v', 2950  -- uuid

                -- System functions
                UNION ALL SELECT 'version', 'f', 'f', 'f', 's', 25         -- text
                UNION ALL SELECT 'current_database', 'f', 'f', 'f', 's', 19  -- name
                UNION ALL SELECT 'current_user', 'f', 'f', 'f', 's', 19      -- name
                UNION ALL SELECT 'session_user', 'f', 'f', 'f', 's', 19      -- name
                UNION ALL SELECT 'current_schema', 'f', 'f', 'f', 's', 19    -- name

                -- PostgreSQL system functions
                UNION ALL SELECT 'pg_has_role', 'f', 'f', 'f', 's', 16       -- boolean
                UNION ALL SELECT 'has_table_privilege', 'f', 'f', 'f', 's', 16  -- boolean

                -- Full-text search
                UNION ALL SELECT 'to_tsvector', 'f', 't', 'f', 'i', 3614     -- tsvector
                UNION ALL SELECT 'to_tsquery', 'f', 't', 'f', 'i', 3615      -- tsquery
                UNION ALL SELECT 'plainto_tsquery', 'f', 't', 'f', 'i', 3615 -- tsquery
            )
    "#)?;
    Ok(())
}

/// Version 34: information_schema.columns octet length and internal udt_name.
fn register_v34_info_schema_column_lengths(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(34, Migration {
        version: 34,
        name: "info_schema_column_lengths",
        description: "Report PostgreSQL character_octet_length and udt_name in information_schema.columns",
        up: MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS information_schema_columns"#,
            r#"
CREATE VIEW information_schema_columns AS
            SELECT
                'main' as table_catalog,
                n.nspname as table_schema,
                m.name as table_name,
                p.name as column_name,
                p.cid + 1 as ordinal_position,
                p.dflt_value as column_default,
                CASE WHEN p."notnull" = 1 OR p.pk > 0 THEN 'NO' ELSE 'YES' END as is_nullable,
                CASE WHEN e.type_oid IS NOT NULL
                        AND __pgsqlite_pg_data_type(COALESCE(s.pg_type, p.type)) <> 'ARRAY'
                     THEN 'USER-DEFINED'
                     ELSE __pgsqlite_pg_data_type(COALESCE(s.pg_type, p.type))
                END as data_type,
                __pgsqlite_char_max_length(COALESCE(s.pg_type, p.type)) as character_maximum_length,
                __pgsqlite_char_octet_length(COALESCE(s.pg_type, p.type)) as character_octet_length,
                __pgsqlite_numeric_precision(COALESCE(s.pg_type, p.type)) as numeric_precision,
                CASE __pgsqlite_pg_data_type(COALESCE(s.pg_type, p.type))
                    WHEN 'smallint' THEN 2
                    WHEN 'integer' THEN 2
                    WHEN 'bigint' THEN 2
                    WHEN 'real' THEN 2
                    WHEN 'double precision' THEN 2
                    WHEN 'numeric' THEN 10
                    ELSE NULL
                END as numeric_precision_radix,
                __pgsqlite_numeric_scale(COALESCE(s.pg_type, p.type)) as numeric_scale,
                NULL as datetime_precision,
                NULL as interval_type,
                NULL as interval_precision,
                NULL as character_set_catalog,
                NULL as character_set_schema,
                NULL as character_set_name,
                NULL as collation_catalog,
                NULL as collation_schema,
                NULL as collation_name,
                NULL as domain_catalog,
                NULL as domain_schema,
                NULL as domain_name,
                'main' as udt_catalog,
                CASE WHEN e.type_oid IS NOT NULL THEN
                    CASE e.namespace_oid
                        WHEN 11 THEN 'pg_catalog'
                        WHEN 13000 THEN 'information_schema'
                        ELSE 'public'
                    END
                ELSE 'pg_catalog' END as udt_schema,
                CASE WHEN e.type_oid IS NOT NULL THEN
                    CASE WHEN __pgsqlite_pg_data_type(COALESCE(s.pg_type, p.type)) = 'ARRAY'
                         THEN '_' || lower(e.type_name)
                         ELSE lower(e.type_name) END
                ELSE __pgsqlite_udt_name(COALESCE(s.pg_type, p.type))
                END as udt_name,
                NULL as scope_catalog,
                NULL as scope_schema,
                NULL as scope_name,
                NULL as maximum_cardinality,
                p.cid + 1 as dtd_identifier,
                'NO' as is_self_referencing,
                'NO' as is_identity,
                NULL as identity_generation,
                NULL as identity_start,
                NULL as identity_increment,
                NULL as identity_maximum,
                NULL as identity_minimum,
                'NO' as identity_cycle,
                'NEVER' as is_generated,
                NULL as generation_expression,
                'YES' as is_updatable
            FROM sqlite_master m
            JOIN pragma_table_info(m.name) p
            LEFT JOIN __pgsqlite_schema s
                ON s.table_name = m.name AND s.column_name = p.name
            LEFT JOIN __pgsqlite_enum_types e
                ON lower(e.type_name) = lower(
                    __pgsqlite_array_element_type(COALESCE(s.pg_type, p.type))
                )
            JOIN pg_namespace n ON n.oid = __pgsqlite_relnamespace(m.name)
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND substr(m.name, 1, 11) <> '__pgsqlite_'
            "#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '34', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: None,
        dependencies: vec![33],
    });
}

/// Version 35: expose handler-compatible pg_attribute columns from SQLite.
fn register_v35_pg_attribute_full_view(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(35, Migration {
        version: 35,
        name: "pg_attribute_full_view",
        description: "Expose atttypmod, attlen, attbyval, attstorage, attalign and adsrc in pg_attribute",
        up: MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS pg_attribute"#,
            r#"
            CREATE VIEW pg_attribute AS
            SELECT
                CAST(__pgsqlite_table_oid(m.name) AS TEXT) as attrelid,
                p.name as attname,
                CASE WHEN e.type_oid IS NOT NULL
                        AND COALESCE(s.pg_type, p.type) NOT LIKE '%]'
                     THEN e.type_oid
                     ELSE __pgsqlite_pg_type_oid(COALESCE(s.pg_type, p.type))
                END as atttypid,
                -1 as attstattarget,
                __pgsqlite_attlen(COALESCE(s.pg_type, p.type)) as attlen,
                p.cid + 1 as attnum,
                0 as attndims,
                -1 as attcacheoff,
                __pgsqlite_atttypmod(COALESCE(s.pg_type, p.type)) as atttypmod,
                __pgsqlite_attbyval(COALESCE(s.pg_type, p.type)) as attbyval,
                __pgsqlite_attstorage(COALESCE(s.pg_type, p.type)) as attstorage,
                __pgsqlite_attalign(COALESCE(s.pg_type, p.type)) as attalign,
                CASE WHEN p."notnull" = 1 OR p.pk > 0 THEN 1 ELSE 0 END as attnotnull,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM pg_attrdef def
                        WHERE def.adrelid = CAST(__pgsqlite_table_oid(m.name) AS TEXT)
                        AND def.adnum = CAST(p.cid + 1 AS TEXT)
                    ) THEN 1
                    ELSE 0
                END as atthasdef,
                0 as atthasmissing,
                CASE WHEN p.type LIKE '%INT%' AND p.pk = 1 THEN 'd' ELSE '' END as attidentity,
                '' as attgenerated,
                0 as attisdropped,
                1 as attislocal,
                0 as attinhcount,
                0 as attcollation,
                NULL as attacl,
                NULL as attoptions,
                NULL as attfdwoptions,
                NULL as attmissingval,
                COALESCE((
                    SELECT def.adsrc FROM pg_attrdef def
                    WHERE def.adrelid = CAST(__pgsqlite_table_oid(m.name) AS TEXT)
                    AND def.adnum = CAST(p.cid + 1 AS TEXT)
                ), '') as adsrc
            FROM pragma_table_info(m.name) p
            JOIN sqlite_master m ON m.type = 'table'
            LEFT JOIN __pgsqlite_schema s
                ON s.table_name = m.name AND s.column_name = p.name
            LEFT JOIN __pgsqlite_enum_types e
                ON lower(e.type_name) = lower(
                    __pgsqlite_array_element_type(COALESCE(s.pg_type, p.type))
                )
            WHERE m.type = 'table'
              AND m.name NOT LIKE 'sqlite_%'
              AND m.name NOT LIKE '__pgsqlite_%'

            "#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '35', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: None,
        dependencies: vec![34],
    });
}

/// Version 36: include view columns in information_schema.columns and
/// pg_attribute, resolving passthrough types through the view definition.
fn register_v36_view_columns(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(36, Migration {
        version: 36,
        name: "view_columns",
        description: "Report view columns in information_schema.columns and pg_attribute",
        up: MigrationAction::SqlBatch(&[
            r#"DROP VIEW IF EXISTS information_schema_columns"#,
            r#"
CREATE VIEW information_schema_columns AS
WITH cols AS (
    SELECT
        m.name AS relation_name,
        m.type AS object_type,
        p.cid,
        p.name,
        p.type,
        p."notnull",
        p.dflt_value,
        p.pk,
        COALESCE(
            s.pg_type,
            __pgsqlite_relation_column_type(m.name, p.name),
            NULLIF(p.type, ''),
            'TEXT'
        ) AS pg_type
    FROM sqlite_master m
    JOIN pragma_table_info(m.name) p
    LEFT JOIN __pgsqlite_schema s
        ON m.type = 'table'
       AND s.table_name = m.name AND s.column_name = p.name
    WHERE m.type IN ('table', 'view')
      AND m.name NOT LIKE 'sqlite_%'
      AND substr(m.name, 1, 11) <> '__pgsqlite_'
)
SELECT
    'main' as table_catalog,
    n.nspname as table_schema,
    p.relation_name as table_name,
    p.name as column_name,
    p.cid + 1 as ordinal_position,
    p.dflt_value as column_default,
    CASE WHEN p."notnull" = 1 OR p.pk > 0 THEN 'NO' ELSE 'YES' END as is_nullable,
    CASE WHEN e.type_oid IS NOT NULL
            AND __pgsqlite_pg_data_type(p.pg_type) <> 'ARRAY'
         THEN 'USER-DEFINED'
         ELSE __pgsqlite_pg_data_type(p.pg_type)
    END as data_type,
    __pgsqlite_char_max_length(p.pg_type) as character_maximum_length,
    __pgsqlite_char_octet_length(p.pg_type) as character_octet_length,
    __pgsqlite_numeric_precision(p.pg_type) as numeric_precision,
    CASE __pgsqlite_pg_data_type(p.pg_type)
        WHEN 'smallint' THEN 2
        WHEN 'integer' THEN 2
        WHEN 'bigint' THEN 2
        WHEN 'real' THEN 2
        WHEN 'double precision' THEN 2
        WHEN 'numeric' THEN 10
        ELSE NULL
    END as numeric_precision_radix,
    __pgsqlite_numeric_scale(p.pg_type) as numeric_scale,
    NULL as datetime_precision,
    NULL as interval_type,
    NULL as interval_precision,
    NULL as character_set_catalog,
    NULL as character_set_schema,
    NULL as character_set_name,
    NULL as collation_catalog,
    NULL as collation_schema,
    NULL as collation_name,
    NULL as domain_catalog,
    NULL as domain_schema,
    NULL as domain_name,
    'main' as udt_catalog,
    CASE WHEN e.type_oid IS NOT NULL THEN
        CASE e.namespace_oid
            WHEN 11 THEN 'pg_catalog'
            WHEN 13000 THEN 'information_schema'
            ELSE 'public'
        END
    ELSE 'pg_catalog' END as udt_schema,
    CASE WHEN e.type_oid IS NOT NULL THEN
        CASE WHEN __pgsqlite_pg_data_type(p.pg_type) = 'ARRAY'
             THEN '_' || lower(e.type_name)
             ELSE lower(e.type_name) END
    ELSE __pgsqlite_udt_name(p.pg_type)
    END as udt_name,
    NULL as scope_catalog,
    NULL as scope_schema,
    NULL as scope_name,
    NULL as maximum_cardinality,
    p.cid + 1 as dtd_identifier,
    'NO' as is_self_referencing,
    'NO' as is_identity,
    NULL as identity_generation,
    NULL as identity_start,
    NULL as identity_increment,
    NULL as identity_maximum,
    NULL as identity_minimum,
    'NO' as identity_cycle,
    'NEVER' as is_generated,
    NULL as generation_expression,
    CASE WHEN p.object_type = 'view' THEN 'NO' ELSE 'YES' END as is_updatable
FROM cols p
LEFT JOIN __pgsqlite_enum_types e
    ON lower(e.type_name) = lower(__pgsqlite_array_element_type(p.pg_type))
JOIN pg_namespace n ON n.oid = __pgsqlite_relnamespace(p.relation_name)
"#,
            r#"DROP VIEW IF EXISTS pg_attribute"#,
            r#"
CREATE VIEW pg_attribute AS
WITH attrs AS (
    SELECT
        m.name AS relation_name,
        p.cid,
        p.name,
        p.type,
        p."notnull",
        p.pk,
        COALESCE(
            s.pg_type,
            __pgsqlite_relation_column_type(m.name, p.name),
            NULLIF(p.type, ''),
            'TEXT'
        ) AS pg_type
    FROM sqlite_master m
    JOIN pragma_table_info(m.name) p
    LEFT JOIN __pgsqlite_schema s
        ON m.type = 'table'
       AND s.table_name = m.name AND s.column_name = p.name
    WHERE m.type IN ('table', 'view')
      AND m.name NOT LIKE 'sqlite_%'
      AND substr(m.name, 1, 11) <> '__pgsqlite_'
)
SELECT
    CAST(__pgsqlite_table_oid(p.relation_name) AS TEXT) as attrelid,
    p.name as attname,
    CASE WHEN e.type_oid IS NOT NULL
            AND p.pg_type NOT LIKE '%]'
         THEN e.type_oid
         ELSE __pgsqlite_pg_type_oid(p.pg_type)
    END as atttypid,
    -1 as attstattarget,
    __pgsqlite_attlen(p.pg_type) as attlen,
    p.cid + 1 as attnum,
    0 as attndims,
    -1 as attcacheoff,
    __pgsqlite_atttypmod(p.pg_type) as atttypmod,
    __pgsqlite_attbyval(p.pg_type) as attbyval,
    __pgsqlite_attstorage(p.pg_type) as attstorage,
    __pgsqlite_attalign(p.pg_type) as attalign,
    CASE WHEN p."notnull" = 1 OR p.pk > 0 THEN 1 ELSE 0 END as attnotnull,
    CASE
        WHEN EXISTS (
            SELECT 1 FROM pg_attrdef def
            WHERE def.adrelid = CAST(__pgsqlite_table_oid(p.relation_name) AS TEXT)
            AND def.adnum = CAST(p.cid + 1 AS TEXT)
        ) THEN 1
        ELSE 0
    END as atthasdef,
    0 as atthasmissing,
    CASE WHEN p.type LIKE '%INT%' AND p.pk = 1 THEN 'd' ELSE '' END as attidentity,
    '' as attgenerated,
    0 as attisdropped,
    1 as attislocal,
    0 as attinhcount,
    0 as attcollation,
    NULL as attacl,
    NULL as attoptions,
    NULL as attfdwoptions,
    NULL as attmissingval,
    COALESCE((
        SELECT def.adsrc FROM pg_attrdef def
        WHERE def.adrelid = CAST(__pgsqlite_table_oid(p.relation_name) AS TEXT)
        AND def.adnum = CAST(p.cid + 1 AS TEXT)
    ), '') as adsrc
FROM attrs p
LEFT JOIN __pgsqlite_enum_types e
    ON lower(e.type_name) = lower(__pgsqlite_array_element_type(p.pg_type))
"#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '36', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
        ]),
        down: None,
        dependencies: vec![35],
    });
}

/// Version 37: back the six information_schema handler relations with views.
fn register_v37_info_schema_handler_views(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(37, Migration {
        version: 37,
        name: "info_schema_handler_views",
        description: "Serve schemata, key_column_usage, table_constraints, referential_constraints, routines and views from SQLite views",
        up: MigrationAction::Function(migrate_v37_info_schema_handler_views),
        down: None,
        dependencies: vec![36],
    });
}

const V37_INFO_SCHEMA_VIEW_SQL: &[&str] = &[
            r#"DROP VIEW IF EXISTS information_schema_schemata"#,
            r#"
CREATE VIEW information_schema_schemata AS
SELECT
    'main' as catalog_name,
    'public' as schema_name,
    'postgres' as schema_owner,
    NULL as default_character_set_catalog,
    NULL as default_character_set_schema,
    NULL as default_character_set_name,
    NULL as sql_path
UNION ALL
SELECT 'main', 'pg_catalog', 'postgres', NULL, NULL, NULL, NULL
UNION ALL
SELECT 'main', 'information_schema', 'postgres', NULL, NULL, NULL, NULL
"#,
            r#"DROP VIEW IF EXISTS information_schema_key_column_usage"#,
            r#"
CREATE VIEW information_schema_key_column_usage AS
SELECT
    'main' as constraint_catalog,
    'public' as constraint_schema,
    con.conname as constraint_name,
    'main' as table_catalog,
    'public' as table_schema,
    c.relname as table_name,
    a.attname as column_name,
    (length(substr(',' || con.conkey || ',', 1, instr(',' || con.conkey || ',', ',' || a.attnum || ',')))
     - length(replace(substr(',' || con.conkey || ',', 1, instr(',' || con.conkey || ',', ',' || a.attnum || ',')), ',', ''))) as ordinal_position,
    NULL as position_in_unique_constraint
FROM pg_constraint con
JOIN pg_class c ON con.conrelid = c.oid
JOIN pg_attribute a ON c.oid = a.attrelid
WHERE con.contype IN ('p', 'u', 'f')
  AND a.attnum > 0
  AND (',' || con.conkey || ',') LIKE ('%,' || a.attnum || ',%')
  AND __pgsqlite_relnamespace(c.relname) = 2200
"#,
            r#"DROP VIEW IF EXISTS information_schema_table_constraints"#,
            r#"
CREATE VIEW information_schema_table_constraints AS
SELECT
    'main' as constraint_catalog,
    'public' as constraint_schema,
    con.conname as constraint_name,
    'main' as table_catalog,
    'public' as table_schema,
    c.relname as table_name,
    CASE con.contype
        WHEN 'p' THEN 'PRIMARY KEY'
        WHEN 'u' THEN 'UNIQUE'
        WHEN 'f' THEN 'FOREIGN KEY'
        WHEN 'c' THEN 'CHECK'
        ELSE 'UNKNOWN'
    END as constraint_type,
    CASE WHEN con.condeferrable IN (1, 't', 'true', '1') THEN 'YES' ELSE 'NO' END as is_deferrable,
    CASE WHEN con.condeferred IN (1, 't', 'true', '1') THEN 'YES' ELSE 'NO' END as initially_deferred,
    CASE WHEN con.convalidated IN (1, 't', 'true', '1') THEN 'YES' ELSE 'NO' END as enforced,
    'YES' as nulls_distinct
FROM pg_constraint con
JOIN pg_class c ON con.conrelid = c.oid
WHERE __pgsqlite_relnamespace(c.relname) = 2200
  AND con.contype IN ('p', 'u', 'f', 'c')
"#,
            r#"DROP VIEW IF EXISTS information_schema_referential_constraints"#,
            r#"
CREATE VIEW information_schema_referential_constraints AS
SELECT
    'main' as constraint_catalog,
    'public' as constraint_schema,
    con.conname as constraint_name,
    'main' as unique_constraint_catalog,
    'public' as unique_constraint_schema,
    COALESCE(ref_c.relname, '') || '_pkey' as unique_constraint_name,
    'NONE' as match_option,
    CASE con.confupdtype
        WHEN 'a' THEN 'NO ACTION'
        WHEN 'r' THEN 'RESTRICT'
        WHEN 'c' THEN 'CASCADE'
        WHEN 'n' THEN 'SET NULL'
        WHEN 'd' THEN 'SET DEFAULT'
        ELSE 'NO ACTION'
    END as update_rule,
    CASE con.confdeltype
        WHEN 'a' THEN 'NO ACTION'
        WHEN 'r' THEN 'RESTRICT'
        WHEN 'c' THEN 'CASCADE'
        WHEN 'n' THEN 'SET NULL'
        WHEN 'd' THEN 'SET DEFAULT'
        ELSE 'NO ACTION'
    END as delete_rule
FROM pg_constraint con
JOIN pg_class c ON con.conrelid = c.oid
LEFT JOIN pg_class ref_c ON con.confrelid = ref_c.oid
WHERE con.contype = 'f'
  AND __pgsqlite_relnamespace(c.relname) = 2200
"#,
            r#"DROP VIEW IF EXISTS information_schema_views"#,
            r#"
CREATE VIEW information_schema_views AS
SELECT
    'main' as table_catalog,
    'public' as table_schema,
    m.name as table_name,
    __pgsqlite_view_definition(m.sql) as view_definition,
    'NONE' as check_option,
    'NO' as is_updatable,
    'NO' as is_insertable_into,
    'NO' as is_trigger_updatable,
    'NO' as is_trigger_deletable,
    'NO' as is_trigger_insertable_into
FROM sqlite_master m
WHERE m.type = 'view'
  AND __pgsqlite_relnamespace(m.name) = 2200
"#,
            r#"DROP VIEW IF EXISTS information_schema_routines"#,
            r#"CREATE VIEW information_schema_routines AS
WITH functions (routine_name, return_type, external_language, sql_data_access) AS (
    VALUES
        ('length', 'integer', 'SQL', 'CONTAINS_SQL'),
        ('lower', 'text', 'SQL', 'CONTAINS_SQL'),
        ('upper', 'text', 'SQL', 'CONTAINS_SQL'),
        ('substr', 'text', 'SQL', 'CONTAINS_SQL'),
        ('replace', 'text', 'SQL', 'CONTAINS_SQL'),
        ('trim', 'text', 'SQL', 'CONTAINS_SQL'),
        ('ltrim', 'text', 'SQL', 'CONTAINS_SQL'),
        ('rtrim', 'text', 'SQL', 'CONTAINS_SQL'),
        ('abs', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('round', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('ceil', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('floor', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('sqrt', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('power', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('count', 'bigint', 'SQL', 'CONTAINS_SQL'),
        ('sum', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('avg', 'numeric', 'SQL', 'CONTAINS_SQL'),
        ('max', 'anyelement', 'SQL', 'CONTAINS_SQL'),
        ('min', 'anyelement', 'SQL', 'CONTAINS_SQL'),
        ('now', 'timestamp with time zone', 'SQL', 'CONTAINS_SQL'),
        ('current_timestamp', 'timestamp with time zone', 'SQL', 'CONTAINS_SQL'),
        ('current_date', 'date', 'SQL', 'CONTAINS_SQL'),
        ('current_time', 'time with time zone', 'SQL', 'CONTAINS_SQL'),
        ('date_trunc', 'timestamp with time zone', 'SQL', 'CONTAINS_SQL'),
        ('extract', 'double precision', 'SQL', 'CONTAINS_SQL'),
        ('json_agg', 'json', 'SQL', 'CONTAINS_SQL'),
        ('jsonb_agg', 'jsonb', 'SQL', 'CONTAINS_SQL'),
        ('json_object_agg', 'json', 'SQL', 'CONTAINS_SQL'),
        ('jsonb_object_agg', 'jsonb', 'SQL', 'CONTAINS_SQL'),
        ('json_extract', 'json', 'SQL', 'CONTAINS_SQL'),
        ('jsonb_extract', 'jsonb', 'SQL', 'CONTAINS_SQL'),
        ('array_agg', 'anyarray', 'SQL', 'CONTAINS_SQL'),
        ('unnest', 'setof anyelement', 'SQL', 'CONTAINS_SQL'),
        ('array_length', 'integer', 'SQL', 'CONTAINS_SQL'),
        ('uuid_generate_v4', 'uuid', 'SQL', 'CONTAINS_SQL'),
        ('version', 'text', 'SQL', 'CONTAINS_SQL'),
        ('current_user', 'name', 'SQL', 'CONTAINS_SQL'),
        ('session_user', 'name', 'SQL', 'CONTAINS_SQL'),
        ('user', 'name', 'SQL', 'CONTAINS_SQL'),
        ('to_tsvector', 'tsvector', 'SQL', 'CONTAINS_SQL'),
        ('to_tsquery', 'tsquery', 'SQL', 'CONTAINS_SQL'),
        ('plainto_tsquery', 'tsquery', 'SQL', 'CONTAINS_SQL'),
        ('ts_rank', 'real', 'SQL', 'CONTAINS_SQL')
)
SELECT
    'main' as specific_catalog,
    'pg_catalog' as specific_schema,
    f.routine_name || '_main_pg_catalog' as specific_name,
    'main' as routine_catalog,
    'pg_catalog' as routine_schema,
    f.routine_name as routine_name,
    'FUNCTION' as routine_type,
    '' as module_catalog,
    '' as module_schema,
    '' as module_name,
    'main' as udt_catalog,
    'pg_catalog' as udt_schema,
    f.return_type as udt_name,
    f.return_type as data_type,
    '' as character_maximum_length,
    '' as character_octet_length,
    '' as character_set_catalog,
    '' as character_set_schema,
    '' as character_set_name,
    '' as collation_catalog,
    '' as collation_schema,
    '' as collation_name,
    '' as numeric_precision,
    '' as numeric_precision_radix,
    '' as numeric_scale,
    '' as datetime_precision,
    '' as interval_type,
    '' as interval_precision,
    'main' as type_udt_catalog,
    'pg_catalog' as type_udt_schema,
    f.return_type as type_udt_name,
    '' as scope_catalog,
    '' as scope_schema,
    '' as scope_name,
    '' as maximum_cardinality,
    '1' as dtd_identifier,
    'EXTERNAL' as routine_body,
    '' as routine_definition,
    f.routine_name as external_name,
    f.external_language as external_language,
    'SQL' as parameter_style,
    'NO' as is_deterministic,
    f.sql_data_access as sql_data_access,
    'YES' as is_null_call,
    '' as sql_path,
    'YES' as schema_level_routine,
    '0' as max_dynamic_result_sets,
    'NO' as is_user_defined_cast,
    'NO' as is_implicitly_invocable,
    'INVOKER' as security_type,
    '' as to_sql_specific_catalog,
    '' as to_sql_specific_schema,
    '' as to_sql_specific_name,
    'NO' as as_locator,
    '' as created,
    '' as last_altered,
    '' as new_savepoint_level,
    'NO' as is_udt_dependent,
    '' as result_cast_from_data_type,
    '' as result_cast_as_locator,
    '' as result_cast_char_max_length,
    '' as result_cast_char_octet_length,
    '' as result_cast_char_set_catalog,
    '' as result_cast_char_set_schema,
    '' as result_cast_char_set_name,
    '' as result_cast_collation_catalog,
    '' as result_cast_collation_schema,
    '' as result_cast_collation_name,
    '' as result_cast_numeric_precision,
    '' as result_cast_numeric_precision_radix,
    '' as result_cast_numeric_scale,
    '' as result_cast_datetime_precision,
    '' as result_cast_interval_type,
    '' as result_cast_interval_precision,
    '' as result_cast_type_udt_catalog,
    '' as result_cast_type_udt_schema,
    '' as result_cast_type_udt_name,
    '' as result_cast_scope_catalog,
    '' as result_cast_scope_schema,
    '' as result_cast_scope_name,
    '' as result_cast_maximum_cardinality,
    '' as result_cast_dtd_identifier
FROM functions f;"#,
            r#"
            UPDATE __pgsqlite_metadata
            SET value = '37', updated_at = strftime('%s', 'now')
            WHERE key = 'schema_version';
            "#,
];

fn is_legacy_internal_view(name: &str, sql: &str) -> bool {
    let normalized = sql
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    match name {
        "information_schema_schemata" => {
            normalized.contains("'main' as catalog_name")
                && normalized.contains("'public' as schema_name")
                && normalized.contains("'postgres' as schema_owner")
        }
        "information_schema_key_column_usage" => {
            normalized.contains("information_schema_key_column_usage")
                && normalized.contains("from pg_constraint con")
                && normalized.contains("position_in_unique_constraint")
        }
        "information_schema_table_constraints" => {
            normalized.contains("information_schema_table_constraints")
                && normalized.contains("from pg_constraint con")
                && normalized.contains("constraint_type")
                && normalized.contains("is_deferrable")
        }
        "information_schema_referential_constraints" => {
            normalized.contains("information_schema_referential_constraints")
                && normalized.contains("from pg_constraint con")
                && normalized.contains("unique_constraint_name")
                && normalized.contains("update_rule")
                && normalized.contains("delete_rule")
        }
        _ => false,
    }
}

fn migrate_v37_info_schema_handler_views(conn: &Connection) -> anyhow::Result<()> {
    const NEW_RELATIONS: [&str; 2] = ["information_schema_routines", "information_schema_views"];
    const LEGACY_RELATIONS: [&str; 4] = [
        "information_schema_schemata",
        "information_schema_key_column_usage",
        "information_schema_table_constraints",
        "information_schema_referential_constraints",
    ];
    for name in NEW_RELATIONS {
        let exists: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE lower(name) = lower(?1))",
            [name],
            |row| row.get(0),
        )?;
        if exists {
            anyhow::bail!(
                "cannot create {name}: an object with that name already exists; rename or drop it before migrating to schema version 37"
            );
        }
    }
    for name in LEGACY_RELATIONS {
        let object: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT type, sql FROM sqlite_master WHERE lower(name) = lower(?1) LIMIT 1",
                [name],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((object_type, sql)) = object {
            let valid_view = object_type == "view"
                && sql.as_deref().is_some_and(|sql| is_legacy_internal_view(name, sql));
            if !valid_view {
                anyhow::bail!(
                    "cannot replace {name}: an object with that name already exists and is not pgsqlite's catalog view; rename or drop it before migrating to schema version 37"
                );
            }
        }
    }
    for sql in V37_INFO_SCHEMA_VIEW_SQL {
        conn.execute_batch(sql)
            .map_err(|e| anyhow::anyhow!("migration v37 failed: {e}"))?;
    }
    Ok(())
}

/// Version 38: back pg_stats with a view and keep migrated catalog booleans
/// numeric for SQLite predicate semantics.
fn register_v38_pg_stats_view(registry: &mut BTreeMap<u32, Migration>) {
    registry.insert(38, Migration {
        version: 38,
        name: "pg_stats_view",
        description: "Serve pg_stats from SQLite view and normalize migrated catalog booleans",
        up: MigrationAction::Function(migrate_v38_pg_stats_view),
        down: None,
        dependencies: vec![37],
    });
}

fn migrate_v38_pg_stats_view(conn: &Connection) -> anyhow::Result<()> {
    let pg_stats_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE lower(name) = lower('pg_stats'))",
        [],
        |row| row.get(0),
    )?;
    if pg_stats_exists {
        anyhow::bail!(
            "cannot create pg_stats: an object with that name already exists; rename or drop it before migrating to schema version 38"
        );
    }

    type ViewValidator = fn(&str) -> bool;
    let existing_views: [(&str, ViewValidator); 4] = [
        ("pg_attribute", is_pgsqlite_pg_attribute_view),
        ("pg_proc", is_pgsqlite_pg_proc_view),
        ("pg_roles", is_pgsqlite_pg_roles_view),
        ("pg_user", is_pgsqlite_pg_user_view),
    ];
    for (name, validator) in existing_views {
        let existing: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT type, sql FROM sqlite_master WHERE lower(name) = lower(?1) LIMIT 1",
                [name],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((object_type, sql)) = existing {
            let valid_view = object_type == "view"
                && sql.as_deref().is_some_and(validator);
            if !valid_view {
                anyhow::bail!(
                    "cannot replace {name}: an object with that name already exists and is not pgsqlite's catalog view; rename or drop it before migrating to schema version 38"
                );
            }
        }
    }

    for (label, sql) in [
        ("pg_attribute", V38_PG_ATTRIBUTE_VIEW_SQL),
        ("pg_stats", V38_PG_STATS_VIEW_SQL),
        ("pg_proc", V38_PG_PROC_VIEW_SQL),
        ("pg_roles", V38_PG_ROLES_VIEW_SQL),
        ("pg_user", V38_PG_USER_VIEW_SQL),
    ] {
        conn.execute_batch(sql)
            .map_err(|e| anyhow::anyhow!("migration v38 {label} failed: {e}"))?;
    }
    conn.execute_batch(
        "UPDATE __pgsqlite_metadata \
         SET value = '38', updated_at = strftime('%s', 'now') \
         WHERE key = 'schema_version';",
    )
    .map_err(|e| anyhow::anyhow!("migration v38 version update failed: {e}"))?;
    Ok(())
}

#[derive(Clone, Copy)]
enum MigratedViewKind {
    Attribute,
    Proc,
    Roles,
    User,
}

fn normalize_view_sql(sql: &str) -> String {
    let mut without_comments = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();
    let mut in_block_comment = false;
    while let Some(ch) = chars.next() {
        if in_block_comment {
            if ch == '*' && chars.peek() == Some(&'/') {
                chars.next();
                in_block_comment = false;
            }
            without_comments.push(' ');
            continue;
        }
        if ch == '/' && chars.peek() == Some(&'*') {
            chars.next();
            in_block_comment = true;
            without_comments.push(' ');
            continue;
        }
        if ch == '-' && chars.peek() == Some(&'-') {
            chars.next();
            for next in chars.by_ref() {
                if next == '\n' {
                    break;
                }
            }
            without_comments.push(' ');
            continue;
        }
        without_comments.push(ch);
    }
    let mut normalized = without_comments
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    while normalized.ends_with(';') {
        normalized.pop();
        normalized = normalized.trim_end().to_string();
    }
    normalized
}

fn canonical_view_sql(sql: &str) -> String {
    let lower = sql.to_ascii_lowercase();
    let start = lower.find("create view").unwrap_or(0);
    normalize_view_sql(&sql[start..])
}

fn current_view_sql(kind: MigratedViewKind) -> &'static str {
    match kind {
        MigratedViewKind::Attribute => V38_PG_ATTRIBUTE_VIEW_SQL,
        MigratedViewKind::Proc => V38_PG_PROC_VIEW_SQL,
        MigratedViewKind::Roles => V38_PG_ROLES_VIEW_SQL,
        MigratedViewKind::User => V38_PG_USER_VIEW_SQL,
    }
}

fn view_body_sql(sql: &str) -> &str {
    let lower = sql.to_ascii_lowercase();
    let start = lower.find("create view").unwrap_or(0);
    &sql[start..]
}

fn expected_old_view_sql(kind: MigratedViewKind) -> String {
    let current = view_body_sql(current_view_sql(kind));
    match kind {
        MigratedViewKind::Attribute => canonical_view_sql(current),
        MigratedViewKind::Proc => {
            let filtered = current
                .lines()
                .filter(|line| {
                    let lower = line.to_ascii_lowercase();
                    !(lower.contains("'pg_table_is_visible'")
                        || lower.contains("'format_type'")
                        || lower.contains("'pg_get_constraintdef'"))
                })
                .collect::<Vec<_>>()
                .join("\n");
            let old = filtered
                .replace("0 as prosecdef", "CAST('f' AS TEXT) as prosecdef")
                .replace("0 as proleakproof", "CAST('f' AS TEXT) as proleakproof")
                .replace(
                    "CASE WHEN func_strict = 't' THEN 1 ELSE 0 END as proisstrict",
                    "CAST(func_strict AS TEXT) as proisstrict",
                )
                .replace(
                    "CASE WHEN func_retset = 't' THEN 1 ELSE 0 END as proretset",
                    "CAST(func_retset AS TEXT) as proretset",
                );
            canonical_view_sql(&old)
        }
        MigratedViewKind::Roles | MigratedViewKind::User => {
            let columns: &[&str] = if matches!(kind, MigratedViewKind::Roles) {
                &[
                    "rolsuper",
                    "rolinherit",
                    "rolcreaterole",
                    "rolcreatedb",
                    "rolcanlogin",
                    "rolreplication",
                    "rolbypassrls",
                ]
            } else {
                &["usecreatedb", "usesuper", "userepl", "usebypassrls"]
            };
            let old = current
                .lines()
                .map(|line| {
                    let indent_len = line.len() - line.trim_start().len();
                    let indent = &line[..indent_len];
                    let trimmed = line.trim_start();
                    for column in columns {
                        if trimmed.starts_with(&format!("1 as {column},")) {
                            return format!("{indent}'t' as {}", &trimmed[5..]);
                        }
                        if trimmed.starts_with(&format!("0 as {column},")) {
                            return format!("{indent}'f' as {}", &trimmed[5..]);
                        }
                    }
                    line.to_string()
                })
                .collect::<Vec<_>>()
                .join("\n");
            canonical_view_sql(&old)
        }
    }
}

fn matches_known_migrated_view(kind: MigratedViewKind, sql: &str) -> bool {
    let normalized = canonical_view_sql(sql);
    normalized == expected_old_view_sql(kind)
        || normalized == canonical_view_sql(current_view_sql(kind))
}

fn is_pgsqlite_pg_attribute_view(sql: &str) -> bool {
    matches_known_migrated_view(MigratedViewKind::Attribute, sql)
}

fn is_pgsqlite_pg_proc_view(sql: &str) -> bool {
    matches_known_migrated_view(MigratedViewKind::Proc, sql)
}

fn is_pgsqlite_pg_roles_view(sql: &str) -> bool {
    matches_known_migrated_view(MigratedViewKind::Roles, sql)
}

fn is_pgsqlite_pg_user_view(sql: &str) -> bool {
    matches_known_migrated_view(MigratedViewKind::User, sql)
}

const V38_PG_ATTRIBUTE_VIEW_SQL: &str = r#"DROP VIEW IF EXISTS pg_attribute;
CREATE VIEW pg_attribute AS
WITH attrs AS (
    SELECT
        m.name AS relation_name,
        p.cid,
        p.name,
        p.type,
        p."notnull",
        p.pk,
        COALESCE(
            s.pg_type,
            __pgsqlite_relation_column_type(m.name, p.name),
            NULLIF(p.type, ''),
            'TEXT'
        ) AS pg_type
    FROM sqlite_master m
    JOIN pragma_table_info(m.name) p
    LEFT JOIN __pgsqlite_schema s
        ON m.type = 'table'
       AND s.table_name = m.name AND s.column_name = p.name
    WHERE m.type IN ('table', 'view')
      AND m.name NOT LIKE 'sqlite_%'
      AND substr(m.name, 1, 11) <> '__pgsqlite_'
)
SELECT
    CAST(__pgsqlite_table_oid(p.relation_name) AS TEXT) as attrelid,
    p.name as attname,
    CASE WHEN e.type_oid IS NOT NULL
            AND p.pg_type NOT LIKE '%]'
         THEN e.type_oid
         ELSE __pgsqlite_pg_type_oid(p.pg_type)
    END as atttypid,
    -1 as attstattarget,
    __pgsqlite_attlen(p.pg_type) as attlen,
    p.cid + 1 as attnum,
    0 as attndims,
    -1 as attcacheoff,
    __pgsqlite_atttypmod(p.pg_type) as atttypmod,
    __pgsqlite_attbyval(p.pg_type) as attbyval,
    __pgsqlite_attstorage(p.pg_type) as attstorage,
    __pgsqlite_attalign(p.pg_type) as attalign,
    CASE WHEN p."notnull" = 1 OR p.pk > 0 THEN 1 ELSE 0 END as attnotnull,
    CASE
        WHEN EXISTS (
            SELECT 1 FROM pg_attrdef def
            WHERE def.adrelid = CAST(__pgsqlite_table_oid(p.relation_name) AS TEXT)
            AND def.adnum = CAST(p.cid + 1 AS TEXT)
        ) THEN 1
        ELSE 0
    END as atthasdef,
    0 as atthasmissing,
    CASE WHEN p.type LIKE '%INT%' AND p.pk = 1 THEN 'd' ELSE '' END as attidentity,
    '' as attgenerated,
    0 as attisdropped,
    1 as attislocal,
    0 as attinhcount,
    0 as attcollation,
    NULL as attacl,
    NULL as attoptions,
    NULL as attfdwoptions,
    NULL as attmissingval,
    COALESCE((
        SELECT def.adsrc FROM pg_attrdef def
        WHERE def.adrelid = CAST(__pgsqlite_table_oid(p.relation_name) AS TEXT)
        AND def.adnum = CAST(p.cid + 1 AS TEXT)
    ), '') as adsrc
FROM attrs p
LEFT JOIN __pgsqlite_enum_types e
    ON lower(e.type_name) = lower(__pgsqlite_array_element_type(p.pg_type));"#;

const V38_PG_STATS_VIEW_SQL: &str = r#"DROP VIEW IF EXISTS pg_stats;
CREATE VIEW pg_stats AS
SELECT
    'public' as schemaname,
    m.name as tablename,
    p.name as attname,
    0 as inherited,
    CASE
        WHEN upper(p.type) IN ('INTEGER', 'INT', 'BIGINT') THEN
            CASE
                WHEN instr(lower(p.name), 'id') > 0 OR lower(p.name) = 'rowid' THEN 0.0
                WHEN instr(lower(p.name), 'count') > 0 OR instr(lower(p.name), 'quantity') > 0 THEN 0.05
                ELSE 0.1
            END
        WHEN upper(p.type) IN ('REAL', 'FLOAT', 'DOUBLE', 'NUMERIC', 'DECIMAL') THEN
            CASE
                WHEN instr(lower(p.name), 'price') > 0 OR instr(lower(p.name), 'amount') > 0 OR instr(lower(p.name), 'cost') > 0 THEN 0.15
                ELSE 0.1
            END
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR') THEN
            CASE
                WHEN instr(lower(p.name), 'name') > 0 OR instr(lower(p.name), 'title') > 0 THEN 0.05
                WHEN instr(lower(p.name), 'email') > 0 THEN 0.02
                WHEN instr(lower(p.name), 'status') > 0 OR instr(lower(p.name), 'type') > 0 OR instr(lower(p.name), 'category') > 0 THEN 0.1
                ELSE 0.2
            END
        WHEN upper(p.type) IN ('BOOLEAN', 'BOOL') THEN 0.05
        WHEN upper(p.type) IN ('DATE', 'DATETIME', 'TIMESTAMP') THEN 0.1
        ELSE 0.1
    END as null_frac,
    CASE
        WHEN upper(p.type) IN ('INTEGER', 'INT', 'BIGINT') THEN
            CASE
                WHEN instr(lower(p.name), 'id') > 0 OR lower(p.name) = 'rowid' THEN -1
                WHEN instr(lower(p.name), 'count') > 0 OR instr(lower(p.name), 'quantity') > 0 THEN 50
                ELSE 100
            END
        WHEN upper(p.type) IN ('REAL', 'FLOAT', 'DOUBLE', 'NUMERIC', 'DECIMAL') THEN
            CASE
                WHEN instr(lower(p.name), 'price') > 0 OR instr(lower(p.name), 'amount') > 0 OR instr(lower(p.name), 'cost') > 0 THEN 500
                ELSE 200
            END
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR') THEN
            CASE
                WHEN instr(lower(p.name), 'name') > 0 OR instr(lower(p.name), 'title') > 0 THEN 1000
                WHEN instr(lower(p.name), 'email') > 0 THEN -0.9
                WHEN instr(lower(p.name), 'status') > 0 OR instr(lower(p.name), 'type') > 0 OR instr(lower(p.name), 'category') > 0 THEN 10
                ELSE 300
            END
        WHEN upper(p.type) IN ('BOOLEAN', 'BOOL') THEN 2
        WHEN upper(p.type) IN ('DATE', 'DATETIME', 'TIMESTAMP') THEN 365
        ELSE 100
    END as n_distinct,
    CASE
        WHEN upper(p.type) IN ('BOOLEAN', 'BOOL') THEN '{t,f}'
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR')
             AND instr(lower(p.name), 'status') > 0 THEN '{active,inactive,pending}'
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR')
             AND (instr(lower(p.name), 'type') > 0 OR instr(lower(p.name), 'category') > 0)
             THEN '{standard,premium,basic}'
        WHEN upper(p.type) IN ('INTEGER', 'INT', 'BIGINT')
             AND (instr(lower(p.name), 'count') > 0 OR instr(lower(p.name), 'quantity') > 0)
             THEN '{1,2,3,4,5}'
        ELSE ''
    END as most_common_vals,
    CASE
        WHEN upper(p.type) IN ('BOOLEAN', 'BOOL') THEN '{0.6,0.4}'
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR')
             AND instr(lower(p.name), 'status') > 0 THEN '{0.7,0.2,0.1}'
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR')
             AND (instr(lower(p.name), 'type') > 0 OR instr(lower(p.name), 'category') > 0)
             THEN '{0.5,0.3,0.2}'
        WHEN upper(p.type) IN ('INTEGER', 'INT', 'BIGINT')
             AND (instr(lower(p.name), 'count') > 0 OR instr(lower(p.name), 'quantity') > 0)
             THEN '{0.3,0.25,0.2,0.15,0.1}'
        ELSE ''
    END as most_common_freqs,
    CASE
        WHEN upper(p.type) IN ('INTEGER', 'INT', 'BIGINT') THEN '{1,10,25,50,100,250,500,1000,2500,5000,10000}'
        WHEN upper(p.type) IN ('REAL', 'FLOAT', 'DOUBLE', 'NUMERIC', 'DECIMAL') THEN '{0.01,1.0,5.0,10.0,25.0,50.0,100.0,250.0,500.0,1000.0}'
        WHEN upper(p.type) IN ('DATE', 'DATETIME', 'TIMESTAMP') THEN '{2020-01-01,2020-04-01,2020-07-01,2020-10-01,2021-01-01,2021-04-01,2021-07-01,2021-10-01,2022-01-01}'
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR') THEN '{A,E,I,M,Q,T,X,Z}'
        ELSE ''
    END as histogram_bounds,
    CASE
        WHEN upper(p.type) IN ('INTEGER', 'INT', 'BIGINT') THEN
            CASE
                WHEN instr(lower(p.name), 'id') > 0 OR lower(p.name) = 'rowid' THEN 1.0
                WHEN instr(lower(p.name), 'count') > 0 OR instr(lower(p.name), 'quantity') > 0 THEN 0.8
                ELSE 0.3
            END
        WHEN upper(p.type) IN ('REAL', 'FLOAT', 'DOUBLE', 'NUMERIC', 'DECIMAL') THEN
            CASE
                WHEN instr(lower(p.name), 'price') > 0 OR instr(lower(p.name), 'amount') > 0 OR instr(lower(p.name), 'cost') > 0 THEN 0.2
                ELSE 0.4
            END
        WHEN upper(p.type) IN ('TEXT', 'VARCHAR', 'CHAR') THEN
            CASE
                WHEN instr(lower(p.name), 'name') > 0 OR instr(lower(p.name), 'title') > 0 THEN 0.1
                WHEN instr(lower(p.name), 'email') > 0 THEN 0.05
                WHEN instr(lower(p.name), 'status') > 0 OR instr(lower(p.name), 'type') > 0 OR instr(lower(p.name), 'category') > 0 THEN 0.7
                ELSE 0.2
            END
        WHEN upper(p.type) IN ('BOOLEAN', 'BOOL') THEN 0.5
        WHEN upper(p.type) IN ('DATE', 'DATETIME', 'TIMESTAMP') THEN 0.9
        ELSE 0.3
    END as correlation,
    '' as most_common_elems,
    '' as most_common_elem_freqs,
    '' as elem_count_histogram
FROM sqlite_master m
JOIN pragma_table_info(m.name) p
WHERE m.type = 'table'
  AND m.name NOT LIKE 'sqlite_%'
  AND substr(m.name, 1, 11) <> '__pgsqlite_';"#;

const V38_PG_PROC_VIEW_SQL: &str = r#"DROP VIEW IF EXISTS pg_proc;
CREATE VIEW pg_proc AS
            SELECT
                __pgsqlite_function_oid(func_name) as oid,       -- Stable OID matching comment storage
                func_name as proname,                           -- Function name
                11 as pronamespace,                             -- pg_catalog namespace
                10 as proowner,                                 -- postgres user OID
                12 as prolang,                                  -- SQL language OID
                1 as procost,                                   -- Cost estimate
                0 as prorows,                                   -- Estimated result rows
                0 as provariadic,                               -- Variadic argument OID
                0 as prosupport,                                -- Support function OID
                CAST(func_kind AS TEXT) as prokind,             -- Function kind ('f', 'a', 'p')
                0 as prosecdef,                 -- Security definer
                0 as proleakproof,              -- Leak proof
                CASE WHEN func_strict = 't' THEN 1 ELSE 0 END as proisstrict,       -- Strict (returns null on null input)
                CASE WHEN func_retset = 't' THEN 1 ELSE 0 END as proretset,         -- Returns set
                CAST(func_volatile AS TEXT) as provolatile,     -- Volatility ('i', 's', 'v')
                CAST('s' AS TEXT) as proparallel,               -- Parallel safety
                0 as pronargs,                                  -- Number of arguments (simplified)
                0 as pronargdefaults,                           -- Number of default arguments
                func_rettype as prorettype,                     -- Return type OID
                '' as proargtypes,                              -- Argument types (simplified)
                NULL as proallargtypes,                         -- All argument types
                NULL as proargmodes,                            -- Argument modes
                NULL as proargnames,                            -- Argument names
                NULL as proargdefaults,                         -- Default expressions
                NULL as protrftypes,                            -- Transform types
                '' as prosrc,                                   -- Source code
                NULL as probin,                                 -- Binary location
                NULL as prosqlbody,                             -- SQL body
                NULL as proconfig,                              -- Configuration
                NULL as proacl                                  -- Access privileges
            FROM (
                -- String functions
                SELECT 'length' as func_name, 'f' as func_kind, 't' as func_strict, 'f' as func_retset, 'i' as func_volatile, 23 as func_rettype
                UNION ALL SELECT 'lower', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'upper', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'substr', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'replace', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'trim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'ltrim', 'f', 't', 'f', 'i', 25
                UNION ALL SELECT 'rtrim', 'f', 't', 'f', 'i', 25

                -- Math functions
                UNION ALL SELECT 'abs', 'f', 't', 'f', 'i', 23
                UNION ALL SELECT 'round', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'ceil', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'floor', 'f', 't', 'f', 'i', 1700
                UNION ALL SELECT 'sqrt', 'f', 't', 'f', 'i', 701
                UNION ALL SELECT 'power', 'f', 't', 'f', 'i', 701

                -- Aggregate functions
                UNION ALL SELECT 'count', 'a', 'f', 't', 'v', 20  -- bigint
                UNION ALL SELECT 'sum', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'avg', 'a', 'f', 't', 'v', 1700  -- numeric
                UNION ALL SELECT 'max', 'a', 'f', 't', 'v', 2283  -- any
                UNION ALL SELECT 'min', 'a', 'f', 't', 'v', 2283  -- any

                -- Date/time functions
                UNION ALL SELECT 'now', 'f', 'f', 'f', 'v', 1184  -- timestamptz
                UNION ALL SELECT 'date', 'f', 't', 'f', 'i', 1082  -- date
                UNION ALL SELECT 'extract', 'f', 't', 'f', 'i', 701  -- float8

                -- JSON functions
                UNION ALL SELECT 'json_agg', 'a', 'f', 't', 'v', 114     -- json
                UNION ALL SELECT 'jsonb_agg', 'a', 'f', 't', 'v', 3802   -- jsonb
                UNION ALL SELECT 'json_object_agg', 'a', 'f', 't', 'v', 114  -- json
                UNION ALL SELECT 'json_extract', 'f', 't', 'f', 'i', 25   -- text
                UNION ALL SELECT 'jsonb_set', 'f', 't', 'f', 'i', 3802    -- jsonb

                -- Array functions
                UNION ALL SELECT 'array_agg', 'a', 'f', 't', 'v', 2277    -- anyarray
                UNION ALL SELECT 'unnest', 'f', 'f', 't', 'i', 2283       -- setof any
                UNION ALL SELECT 'array_length', 'f', 't', 'f', 'i', 23   -- int4

                -- UUID functions
                UNION ALL SELECT 'uuid_generate_v4', 'f', 'f', 'f', 'v', 2950  -- uuid

                -- System functions
                UNION ALL SELECT 'version', 'f', 'f', 'f', 's', 25         -- text
                UNION ALL SELECT 'current_database', 'f', 'f', 'f', 's', 19  -- name
                UNION ALL SELECT 'current_user', 'f', 'f', 'f', 's', 19      -- name
                UNION ALL SELECT 'session_user', 'f', 'f', 'f', 's', 19      -- name
                UNION ALL SELECT 'current_schema', 'f', 'f', 'f', 's', 19    -- name

                -- PostgreSQL system functions
                UNION ALL SELECT 'pg_has_role', 'f', 'f', 'f', 's', 16       -- boolean
                UNION ALL SELECT 'has_table_privilege', 'f', 'f', 'f', 's', 16  -- boolean

                -- Full-text search
                UNION ALL SELECT 'to_tsvector', 'f', 't', 'f', 'i', 3614     -- tsvector
                UNION ALL SELECT 'to_tsquery', 'f', 't', 'f', 'i', 3615      -- tsquery
                UNION ALL SELECT 'plainto_tsquery', 'f', 't', 'f', 'i', 3615 -- tsquery

                -- System introspection functions
                UNION ALL SELECT 'pg_table_is_visible', 'f', 't', 'f', 's', 16  -- bool
                UNION ALL SELECT 'format_type', 'f', 't', 'f', 'i', 25    -- text
                UNION ALL SELECT 'pg_get_constraintdef', 'f', 't', 'f', 's', 25  -- text
            )
"#;

const V38_PG_ROLES_VIEW_SQL: &str = r#"DROP VIEW IF EXISTS pg_roles;
CREATE VIEW pg_roles AS
            SELECT
                10 as oid,
                'postgres' as rolname,
                1 as rolsuper,
                1 as rolinherit,
                1 as rolcreaterole,
                1 as rolcreatedb,
                1 as rolcanlogin,
                1 as rolreplication,
                -1 as rolconnlimit,
                '********' as rolpassword,
                NULL as rolvaliduntil,
                1 as rolbypassrls,
                NULL as rolconfig
            UNION ALL
            SELECT
                0 as oid,
                'public' as rolname,
                0 as rolsuper,
                1 as rolinherit,
                0 as rolcreaterole,
                0 as rolcreatedb,
                0 as rolcanlogin,
                0 as rolreplication,
                -1 as rolconnlimit,
                NULL as rolpassword,
                NULL as rolvaliduntil,
                0 as rolbypassrls,
                NULL as rolconfig
            UNION ALL
            SELECT
                100 as oid,
                'pgsqlite_user' as rolname,
                1 as rolsuper,
                1 as rolinherit,
                1 as rolcreaterole,
                1 as rolcreatedb,
                1 as rolcanlogin,
                0 as rolreplication,
                -1 as rolconnlimit,
                '********' as rolpassword,
                NULL as rolvaliduntil,
                1 as rolbypassrls,
                NULL as rolconfig;
"#;

const V38_PG_USER_VIEW_SQL: &str = r#"DROP VIEW IF EXISTS pg_user;
CREATE VIEW pg_user AS
            SELECT
                'postgres' as usename,
                10 as usesysid,
                1 as usecreatedb,
                1 as usesuper,
                1 as userepl,
                1 as usebypassrls,
                '********' as passwd,
                NULL as valuntil,
                NULL as useconfig
            UNION ALL
            SELECT
                'pgsqlite_user' as usename,
                100 as usesysid,
                1 as usecreatedb,
                1 as usesuper,
                0 as userepl,
                1 as usebypassrls,
                '********' as passwd,
                NULL as valuntil,
                NULL as useconfig;
"#;

#[cfg(test)]
mod tests {
    use super::{MIGRATIONS};
    use rusqlite::Connection;

    #[test]
    fn migration_v37_refuses_to_overwrite_user_objects() {
        use super::migrate_v37_info_schema_handler_views;
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE VIEW information_schema_views AS SELECT 1")
            .unwrap();
        let err = migrate_v37_info_schema_handler_views(&conn).unwrap_err();
        assert!(err.to_string().contains("rename or drop"), "{err}");

        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE VIEW information_schema_schemata AS SELECT 'user' AS x")
            .unwrap();
        let err = migrate_v37_info_schema_handler_views(&conn).unwrap_err();
        assert!(err.to_string().contains("rename or drop"), "{err}");
    }

    #[test]
    fn migration_v38_refuses_to_overwrite_user_objects() {
        use super::migrate_v38_pg_stats_view;
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE VIEW pg_stats AS SELECT 1 AS x").unwrap();
        let err = migrate_v38_pg_stats_view(&conn).unwrap_err();
        assert!(err.to_string().contains("rename or drop"), "{err}");

        for (relation, create) in [
            ("pg_attribute", "CREATE VIEW pg_attribute AS SELECT 1 AS x"),
            ("pg_proc", "CREATE VIEW pg_proc AS SELECT 1 AS x"),
            (
                "pg_roles",
                "CREATE VIEW pg_roles AS SELECT 'postgres' AS rolname, NULL AS rolpassword",
            ),
            ("pg_user", "CREATE VIEW pg_user AS SELECT 1 AS x"),
        ] {
            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(create).unwrap();
            let err = migrate_v38_pg_stats_view(&conn).unwrap_err();
            assert!(
                err.to_string().contains("rename or drop"),
                "{relation}: {err}"
            );
        }
    }

    #[test]
    fn migration_versions_are_contiguous() {
        let versions: Vec<u32> = MIGRATIONS.keys().copied().collect();
        let expected: Vec<u32> = (1..=*versions.last().unwrap()).collect();
        assert_eq!(versions, expected);
    }
}
