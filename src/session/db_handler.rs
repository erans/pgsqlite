use std::sync::Arc;
use uuid::Uuid;
use rusqlite::OptionalExtension;
use regex::Regex;
use once_cell::sync::Lazy;
use crate::cache::{ParameterTypeCache, QueryCache, RowDescriptionCache, SchemaCache};
use crate::optimization::{OptimizationManager, statement_cache_optimizer::StatementCacheOptimizer};
use crate::error_message;
use crate::query::{
    QueryTypeDetector, QueryType, process_query,
    executor::{TableSchemaInfo, extract_table_name_from_create, should_store_create_table_metadata},
};
use crate::config::Config;
use crate::migration::MigrationRunner;
use crate::validator::{NumericValidator, StringConstraintValidator};
use crate::session::ConnectionManager;
use crate::ddl::CommentDdlHandler;
use crate::PgSqliteError;
use crate::security::{events, SqlInjectionDetector};
use crate::query::projection_resolver::resolve_columns_with_legacy;
use tracing::{debug, info, error, warn};

/// Security limits for query validation
const MAX_QUERY_LENGTH: usize = 1_000_000; // 1MB max query length
const MAX_QUERY_DEPTH: usize = 100; // Maximum nesting depth for subqueries

// Regex patterns used in database handler
static FROM_TABLE_REGEX: Lazy<Result<Regex, regex::Error>> = Lazy::new(|| {
    Regex::new(r"(?i)FROM\s+(\w+)")
});

static DML_TABLE_REGEX: Lazy<Result<Regex, regex::Error>> = Lazy::new(|| {
    Regex::new(r"(?i)(?:INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(\w+)")
});

static RELNAME_REGEX: Lazy<Result<Regex, regex::Error>> = Lazy::new(|| {
    Regex::new(r"relname\s*=\s*'([^']+)'")
});

/// Database response structure
#[derive(Debug)]
pub struct DbResponse {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
    pub rows_affected: usize,
}

/// Type alias for database result rows to simplify complex type signatures
pub type DbRows = Vec<Vec<Option<Vec<u8>>>>;

/// Thread-safe database handler using per-session connections
/// 
/// This implementation provides true connection isolation where each
/// PostgreSQL session gets its own SQLite connection, matching PostgreSQL's
/// behavior and ensuring full SQLAlchemy compatibility.
pub struct DbHandler {
    connection_manager: Arc<ConnectionManager>,
    schema_cache: Arc<SchemaCache>,
    table_schema_cache: Arc<parking_lot::RwLock<std::collections::HashMap<String, TableSchemaInfo>>>,
    parameter_cache: Arc<ParameterTypeCache>,
    query_cache: Arc<QueryCache>,
    row_description_cache: Arc<RowDescriptionCache>,
    catalog_cols_cache: Arc<parking_lot::Mutex<std::collections::HashMap<String, Vec<String>>>>,
    string_validator: Arc<StringConstraintValidator>,
    numeric_validator: Arc<NumericValidator>,
    statement_cache_optimizer: Arc<StatementCacheOptimizer>,
    sql_injection_detector: Arc<SqlInjectionDetector>,
    pub(crate) db_path: String,
    /// Keeps a shared-cache in-memory SQLite database alive for the lifetime of this
    /// handler. SQLite destroys a shared-cache `:memory:` database as soon as its last
    /// connection closes, so without this the migrated schema (including the pg_class /
    /// pg_namespace views) would vanish the moment the initial migration connection is
    /// dropped, before any session connection is opened.
    _memory_keepalive: Option<Arc<parking_lot::Mutex<rusqlite::Connection>>>,
}

impl DbHandler {
    /// Validate SQL query for security concerns using advanced AST-based detection
    fn validate_sql_security(&self, query: &str) -> Result<(), PgSqliteError> {
        // Use the advanced SQL injection detector
        let _analysis = self.sql_injection_detector.analyze_query(query)?;
        Ok(())
    }

    /// Legacy pattern-based validation (kept for backward compatibility)
    fn validate_sql_security_legacy(query: &str) -> Result<(), PgSqliteError> {
        // Length validation
        if query.len() > MAX_QUERY_LENGTH {
            warn!("Rejected oversized query: {} bytes", query.len());
            return Err(PgSqliteError::InvalidParameter(
                format!("Query too long: {} bytes (max: {})", query.len(), MAX_QUERY_LENGTH)
            ));
        }

        // Basic depth analysis by counting parentheses nesting
        let mut paren_depth = 0;
        let mut max_depth = 0;
        let mut in_single_quote = false;
        let mut in_double_quote = false;
        let mut escape_next = false;

        for ch in query.chars() {
            if escape_next {
                escape_next = false;
                continue;
            }

            let in_string = in_single_quote || in_double_quote;

            match ch {
                '\\' if in_string => escape_next = true,
                '\'' if !in_double_quote => in_single_quote = !in_single_quote,
                '"' if !in_single_quote => in_double_quote = !in_double_quote,
                '(' if !in_string => {
                    paren_depth += 1;
                    max_depth = max_depth.max(paren_depth);
                    if max_depth > MAX_QUERY_DEPTH {
                        warn!("Rejected deeply nested query: {} levels", max_depth);
                        return Err(PgSqliteError::InvalidParameter(
                            format!("Query nesting too deep: {} levels (max: {})", max_depth, MAX_QUERY_DEPTH)
                        ));
                    }
                }
                ')' if !in_string => {
                    paren_depth = paren_depth.saturating_sub(1);
                }
                _ => {}
            }
        }

        // Check for suspicious patterns that might indicate SQL injection attempts
        // First check in the full query for quote-based injection patterns
        let query_upper = query.to_uppercase();
        let quote_injection_patterns = [
            "'; DROP",
            "\"; DROP",
            "'; DELETE",
            "\"; DELETE",
            "'; INSERT",
            "\"; INSERT",
            "'; UPDATE",
            "\"; UPDATE",
            "\"1\"=\"1\"",
            "'1'='1'",
            "\" OR \"",
            "' OR '",
        ];

        for pattern in &quote_injection_patterns {
            if query_upper.contains(pattern) {
                warn!("Rejected query with quote injection pattern: {}", pattern);

                // Log SQL injection attempt
                events::sql_injection_attempt(None, None, query, pattern);

                return Err(PgSqliteError::InvalidParameter(
                    error_message!("Query contains potentially malicious quote injection pattern").into_owned()
                ));
            }
        }

        // Then check for other patterns outside of quoted strings
        let query_no_strings = Self::remove_quoted_strings(query);
        let query_no_strings_upper = query_no_strings.to_uppercase();

        let suspicious_patterns = [
            "OR 1=1",
            "OR 1 = 1",
            "AND 1=1",
            "AND 1 = 1",
            "UNION SELECT PASSWORD",
            "UNION SELECT * FROM",
            "EXEC(",
            "EXECUTE(",
            "SP_EXECUTESQL",
            "XP_CMDSHELL",
        ];

        for pattern in &suspicious_patterns {
            if query_no_strings_upper.contains(pattern) {
                warn!("Rejected query with suspicious pattern: {}", pattern);

                // Log SQL injection attempt
                events::sql_injection_attempt(None, None, query, pattern);

                return Err(PgSqliteError::InvalidParameter(
                    error_message!("Query contains potentially malicious pattern").into_owned()
                ));
            }
        }

        // Check for multiple statements with dangerous operations
        let statement_count = query.matches(';').count();
        if statement_count > 0 {
            // If there are multiple statements, check for dangerous combinations
            let dangerous_multi_statement_patterns = [
                "; DROP",
                "; DELETE",
                "; INSERT",
                "; UPDATE",
                "; CREATE",
                "; ALTER",
                "; EXEC",
            ];

            for pattern in &dangerous_multi_statement_patterns {
                if query_upper.contains(pattern) {
                    warn!("Rejected query with dangerous multi-statement pattern: {}", pattern);

                    // Log SQL injection attempt
                    events::sql_injection_attempt(None, None, query, pattern);

                    return Err(PgSqliteError::InvalidParameter(
                        error_message!("Query contains dangerous multi-statement pattern").into_owned()
                    ));
                }
            }
        }

        // Check for excessive semicolon statements (potential SQL injection)
        if statement_count > 2 {
            warn!("Rejected query with excessive statements: {} semicolons", statement_count);
            return Err(PgSqliteError::InvalidParameter(
                format!("Too many statements in query: {} (max: 2)", statement_count)
            ));
        }

        Ok(())
    }

    /// Remove quoted string literals to avoid false positives in pattern detection
    fn remove_quoted_strings(query: &str) -> String {
        let mut result = String::with_capacity(query.len());
        let mut in_single_quote = false;
        let mut in_double_quote = false;
        let mut i = 0;
        let chars: Vec<char> = query.chars().collect();

        while i < chars.len() {
            let ch = chars[i];

            match ch {
                '\'' if !in_double_quote => {
                    // Check if this quote is escaped
                    let mut escape_count = 0;
                    let mut j = i;
                    while j > 0 && chars[j - 1] == '\\' {
                        escape_count += 1;
                        j -= 1;
                    }
                    // If odd number of backslashes, the quote is escaped
                    if escape_count % 2 == 0 {
                        in_single_quote = !in_single_quote;
                        if !in_single_quote {
                            result.push(' '); // Replace string content with space
                        }
                    } else if !in_single_quote {
                        result.push(ch); // Escaped quote outside of string
                    }
                }
                '"' if !in_single_quote => {
                    // Check if this quote is escaped
                    let mut escape_count = 0;
                    let mut j = i;
                    while j > 0 && chars[j - 1] == '\\' {
                        escape_count += 1;
                        j -= 1;
                    }
                    // If odd number of backslashes, the quote is escaped
                    if escape_count % 2 == 0 {
                        in_double_quote = !in_double_quote;
                        if !in_double_quote {
                            result.push(' '); // Replace string content with space
                        }
                    } else if !in_double_quote {
                        result.push(ch); // Escaped quote outside of string
                    }
                }
                _ => {
                    if !in_single_quote && !in_double_quote {
                        result.push(ch);
                    }
                }
            }
            i += 1;
        }

        result
    }

    pub fn new(db_path: &str) -> Result<Self, rusqlite::Error> {
        Self::new_with_config(db_path, &Config::load())
    }
    
    pub fn new_with_config(db_path: &str, config: &Config) -> Result<Self, rusqlite::Error> {
        // For initial setup, we need to ensure database exists and run migrations
        if !db_path.contains(":memory:") && !std::path::Path::new(db_path).exists() {
            debug!("New database file detected, will run initial migrations...");
        }
        
        // Create a temporary connection for migrations
        let temp_conn = Self::create_initial_connection(db_path, config)?;

        // Run migrations if needed
        let temp_conn = Self::run_migrations_if_needed(temp_conn, db_path)?;

        // Initialize optimization components
        let optimization_manager = Arc::new(OptimizationManager::new(true));
        let statement_cache_optimizer = Arc::new(StatementCacheOptimizer::new(200, optimization_manager));

        // Create connection manager
        let connection_manager = Arc::new(ConnectionManager::new(
            db_path.to_string(),
            Arc::new(config.clone())
        ));

        // Shared-cache in-memory databases are destroyed as soon as their last connection
        // closes. Keep the migration connection alive for the lifetime of this DbHandler so
        // the migrated schema survives until the first real session connection is created.
        let is_memory_db = db_path == ":memory:" || db_path.contains("mode=memory");
        let memory_keepalive = if is_memory_db {
            Some(Arc::new(parking_lot::Mutex::new(temp_conn)))
        } else {
            drop(temp_conn);
            None
        };

        // DbHandler initialized

        Ok(Self {
            connection_manager,
            schema_cache: Arc::new(SchemaCache::new(config.schema_cache_ttl)),
            table_schema_cache: Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
            parameter_cache: Arc::new(ParameterTypeCache::new(
                config.param_cache_size,
                config.param_cache_ttl_duration(),
            )),
            query_cache: Arc::new(QueryCache::new(
                config.query_cache_size,
                config.query_cache_ttl,
            )),
            row_description_cache: Arc::new(RowDescriptionCache::new(
                config.row_desc_cache_size,
                config.row_desc_cache_ttl_duration(),
            )),
            catalog_cols_cache: Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new())),
            string_validator: Arc::new(StringConstraintValidator::new()),
            numeric_validator: Arc::new(NumericValidator::new()),
            statement_cache_optimizer,
            sql_injection_detector: Arc::new(SqlInjectionDetector::new()),
            db_path: db_path.to_string(),
            _memory_keepalive: memory_keepalive,
        })
    }
    
    fn create_initial_connection(db_path: &str, config: &Config) -> Result<rusqlite::Connection, rusqlite::Error> {
        use rusqlite::{Connection, OpenFlags};
        
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE 
            | OpenFlags::SQLITE_OPEN_CREATE 
            | OpenFlags::SQLITE_OPEN_FULL_MUTEX
            | OpenFlags::SQLITE_OPEN_URI;
            
        let conn = if db_path == ":memory:" {
            // For memory databases, each connection gets its own database
            Connection::open_with_flags(db_path, flags)?
        } else {
            // For file databases, use the path as-is
            Connection::open_with_flags(db_path, flags)?
        };
        
        // Set pragmas
        let pragma_sql = format!(
            "PRAGMA journal_mode = {};
             PRAGMA synchronous = {};
             PRAGMA cache_size = {};
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = {};",
            config.pragma_journal_mode,
            config.pragma_synchronous,
            config.pragma_cache_size,
            config.pragma_mmap_size
        );
        conn.execute_batch(&pragma_sql)?;

        // pragma_table_info() is a virtual table; views (e.g. pg_class.relnatts) that call it
        // require trusted_schema=ON. It defaults to ON in the C API, but pin it explicitly
        // so a future default change or defensive-mode setting can't silently break those views.
        conn.execute_batch("PRAGMA trusted_schema=ON;")?;

        Ok(conn)
    }
    
    fn run_migrations_if_needed(conn: rusqlite::Connection, db_path: &str) -> Result<rusqlite::Connection, rusqlite::Error> {
        // Skip all checks for in-memory databases
        if db_path.contains(":memory:") || db_path.contains("mode=memory") {
            debug!("Running initial migrations for in-memory database...");

            // Register functions before migrations
            crate::functions::register_all_functions(&conn)?;

            let mut runner = MigrationRunner::new(conn);
            match runner.run_pending_migrations() {
                Ok(applied) => {
                    if !applied.is_empty() {
                        // Migrations applied
                    }
                }
                Err(e) => {
                    return Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(format!("Migration failed: {e}"))
                    ));
                }
            }
            return Ok(runner.into_connection());
        }
        
        // For file-based databases, first check for schema drift
        // This needs to happen before migration checks to catch incomplete setups
        let schema_table_exists = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='__pgsqlite_schema'",
            [],
            |row| row.get::<_, i64>(0)
        ).unwrap_or(0) > 0;
        
        if schema_table_exists {
            // Database has pgsqlite schema - check for drift
            use crate::schema_drift::SchemaDriftDetector;
            match SchemaDriftDetector::detect_drift(&conn) {
                Ok(drift) => {
                    if !drift.is_empty() {
                        return Err(rusqlite::Error::SqliteFailure(
                            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                            Some(format!("Schema drift detected: {}", drift.format_report()))
                        ));
                    }
                }
                Err(_e) => {
                    // Don't fail on drift detection errors, just log them
                    // Schema drift check failed
                }
            }
        }
        
        // Now check if migrations are needed
        let needs_migrations = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='__pgsqlite_migrations'",
            [],
            |row| row.get::<_, i64>(0)
        ).unwrap_or(0) == 0;
        
        if needs_migrations {
            debug!("Running initial migrations...");

            // Register functions before migrations
            crate::functions::register_all_functions(&conn)?;

            let mut runner = MigrationRunner::new(conn);
            match runner.run_pending_migrations() {
                Ok(applied) => {
                    if !applied.is_empty() {
                        // Migrations applied
                    }
                }
                Err(e) => {
                    return Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(format!("Migration failed: {e}"))
                    ));
                }
            }
            Ok(runner.into_connection())
        } else {
            // Check if we need to run any pending migrations
            // Register functions first
            crate::functions::register_all_functions(&conn)?;

            let runner = MigrationRunner::new(conn);
            match runner.check_schema_version() {
                Ok(()) => {
                    // Schema is up to date
                    debug!("Schema version check passed");
                    Ok(runner.into_connection())
                }
                Err(e) => {
                    // Schema is outdated, run migrations
                    debug!("Schema is outdated: {}", e);
                    let mut runner = runner;
                    match runner.run_pending_migrations() {
                        Ok(applied) => {
                            if !applied.is_empty() {
                                debug!("Applied {} migrations", applied.len());
                            }
                        }
                        Err(e) => {
                            return Err(rusqlite::Error::SqliteFailure(
                                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                                Some(format!("Migration failed: {e}"))
                            ));
                        }
                    }
                    Ok(runner.into_connection())
                }
            }
        }
    }
    
    /// Create a connection for a new session
    pub async fn create_session_connection(&self, session_id: Uuid) -> Result<(), PgSqliteError> {
        self.connection_manager.create_connection(session_id)
    }
    
    /// Remove a session's connection
    pub fn remove_session_connection(&self, session_id: &Uuid) {
        self.connection_manager.remove_connection(session_id);
    }
    
    
    /// Execute with bound parameters
    pub async fn execute_with_params(
        &self,
        query: &str,
        params: &[Option<Vec<u8>>],
        session_id: &Uuid
    ) -> Result<DbResponse, PgSqliteError> {
        // Validate SQL security first
        self.validate_sql_security(query)?;
        debug!("execute_with_params called with query: {}", query);
        debug!("execute_with_params params count: {}", params.len());
        if CommentDdlHandler::is_comment_ddl(query) {
            self.connection_manager.execute_with_session_mut(session_id, |conn| {
                match CommentDdlHandler::handle_comment_ddl(conn, query) {
                    Ok(()) => Ok(()),
                    Err(PgSqliteError::Sqlite(e)) => Err(e),
                    Err(PgSqliteError::Protocol(msg)) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(msg),
                    )),
                    Err(_) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some("Comment operation failed".to_string()),
                    )),
                }
            })?;
            return Ok(DbResponse {
                columns: vec![],
                rows: vec![],
                rows_affected: 0,
            });
        }
        let result = self.connection_manager.execute_with_session(session_id, |conn| {
            // Process query with fast path optimization
            let processed_query = process_query(query, conn, &self.schema_cache)?;
            debug!("Processed query: {}", processed_query);
            
            let mut stmt = conn.prepare(&processed_query)?;
            
            // Convert params to rusqlite values
            // For now, be more aggressive about converting to text since most PostgreSQL
            // parameters in text mode should be text-compatible
            let values: Vec<rusqlite::types::Value> = params.iter()
                .map(|p| match p {
                    Some(data) => {
                        match String::from_utf8(data.clone()) {
                            Ok(s) => {
                                // Parameter converted to text
                                rusqlite::types::Value::Text(s)
                            },
                            Err(_e) => {
                                // For psycopg3 in text mode, all parameters should be UTF-8 text
                                // If UTF-8 conversion fails, try to recover by using lossy conversion
                                // UTF-8 conversion failed, trying lossy
                                let lossy_string = String::from_utf8_lossy(data);
                                if !lossy_string.is_empty() {
                                    // Lossy conversion successful
                                    rusqlite::types::Value::Text(lossy_string.into_owned())
                                } else {
                                    // Storing as blob
                                    rusqlite::types::Value::Blob(data.clone())
                                }
                            },
                        }
                    }
                    None => {
                        // Null parameter
                        rusqlite::types::Value::Null
                    },
                })
                .collect();
            
            let query_type = QueryTypeDetector::detect_query_type(query);
            let ddl_query = crate::catalog::oid_registry::is_ddl_query(query);
            
            let result = match query_type {
                QueryType::Select => {
                    let column_count = stmt.column_count();
                    let columns: Vec<String> = resolve_columns_with_legacy(
                        &stmt, query, &std::collections::HashMap::new(),
                        &crate::translator::TranslationMetadata::new(), false,
                    )?.iter().map(|m| m.wire_name.clone()).collect();
                    
                    let rows: Result<Vec<_>, _> = stmt.query_map(rusqlite::params_from_iter(values.iter()), |row| {
                        let mut row_data = Vec::with_capacity(column_count);
                        for i in 0..column_count {
                            let value: Option<rusqlite::types::Value> = row.get(i)?;
                            row_data.push(match value {
                                Some(rusqlite::types::Value::Text(s)) => Some(s.into_bytes()),
                                Some(rusqlite::types::Value::Integer(i)) => Some(i.to_string().into_bytes()),
                                Some(rusqlite::types::Value::Real(f)) => Some(f.to_string().into_bytes()),
                                Some(rusqlite::types::Value::Blob(b)) => Some(b),
                                Some(rusqlite::types::Value::Null) | None => None,
                            });
                        }
                        Ok(row_data)
                    })?.collect();
                    
                    let result_rows = rows?;
                    debug!("Query returned {} rows", result_rows.len());
                    DbResponse {
                        columns,
                        rows: result_rows,
                        rows_affected: 0,
                    }
                }
                _ => {
                    let rows_affected = if ddl_query {
                        conn.execute_batch("SAVEPOINT __pgsqlite_ddl_registry")?;
                        let rows = stmt.execute(rusqlite::params_from_iter(values.iter()));
                        let synced = match rows {
                            Ok(rows_affected) => {
                                drop(stmt);
                                match crate::catalog::oid_registry::sync_after_ddl(conn, query) {
                                    Ok(()) => conn
                                        .execute_batch("RELEASE __pgsqlite_ddl_registry")
                                        .map(|()| rows_affected),
                                    Err(e) => {
                                        let _ = conn.execute_batch(
                                            "ROLLBACK TO __pgsqlite_ddl_registry; RELEASE __pgsqlite_ddl_registry",
                                        );
                                        Err(e)
                                    }
                                }
                            }
                            Err(e) => {
                                let _ = conn.execute_batch(
                                    "ROLLBACK TO __pgsqlite_ddl_registry; RELEASE __pgsqlite_ddl_registry",
                                );
                                Err(e)
                            }
                        };
                        synced?
                    } else {
                        stmt.execute(rusqlite::params_from_iter(values.iter()))?
                    };
                    DbResponse {
                        columns: vec![],
                        rows: vec![],
                        rows_affected,
                    }
                }
            };
            
            // After a successful DML operation, check if we need to trigger WAL refresh
            // This is needed for autocommit mode where no explicit COMMIT is sent
            if query_type != QueryType::Select && result.rows_affected > 0 {
                // Check if we're in autocommit mode
                if conn.is_autocommit() {
                    debug!("DML operation completed in autocommit mode, need to trigger WAL refresh for session {}", session_id);
                    // Note: We can't trigger refresh from within the connection closure
                    // We'll need to return a flag to the caller
                }
            }
            
            Ok(result)
        })?;
        
        // After the closure completes, check if we need WAL refresh
        let query_type = QueryTypeDetector::detect_query_type(query);
        if query_type != QueryType::Select && result.rows_affected > 0 {
            // Check if we're in autocommit mode
            let is_autocommit = self.connection_manager.execute_with_session(session_id, |conn| {
                Ok(conn.is_autocommit())
            })?;
            
            if is_autocommit {
                debug!("DML operation completed in autocommit mode, triggering WAL refresh for session {}", session_id);
                self.connection_manager.refresh_all_other_connections(session_id)?;
            }
        }
        
        Ok(result)
    }
    
    /// Query without session (uses temporary connection)
    pub async fn query(&self, query: &str) -> Result<DbResponse, rusqlite::Error> {
        // Check for pg_stats queries first - they should be intercepted regardless of database type
        let lower_query = crate::catalog::query_interceptor::mask_string_literals(query).to_lowercase();

        // Handle pg_sequence queries
        if lower_query.contains("pg_sequence") || lower_query.contains("pg_catalog.pg_sequence") {
            use crate::catalog::pg_sequence::PgSequenceHandler;

            // For aggregate queries (COUNT, AVG, etc), we need to materialize pg_sequence as a temp table
            // and run the query against it
            if lower_query.contains("count(") || lower_query.contains("avg(") ||
               lower_query.contains("sum(") || lower_query.contains("max(") ||
               lower_query.contains("min(") {
                // Create a temporary connection and materialize pg_sequence data
                let temp_conn = rusqlite::Connection::open_in_memory().map_err(|e| {
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(format!("Failed to create temp connection: {e}"))
                    )
                })?;

                // Create temp table with pg_sequence schema
                temp_conn.execute("
                    CREATE TEMP TABLE pg_sequence (
                        seqrelid INTEGER,
                        seqtypid INTEGER,
                        seqstart BIGINT,
                        seqincrement BIGINT,
                        seqmax BIGINT,
                        seqmin BIGINT,
                        seqcache BIGINT,
                        seqcycle BOOLEAN
                    )
                ", []).ok();

                // Get pg_sequence data and insert into temp table
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, "SELECT * FROM pg_sequence");
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            if let Ok(sequence_data) = PgSequenceHandler::handle_query(select, self).await {
                                // Insert the data into temp table
                                for row in &sequence_data.rows {
                                    let mut values = Vec::new();
                                    for col in row {
                                        if let Some(bytes) = col {
                                            values.push(String::from_utf8_lossy(bytes).to_string());
                                        } else {
                                            values.push(String::new());
                                        }
                                    }

                                    let insert_sql = format!(
                                        "INSERT INTO pg_sequence VALUES ({}, {}, {}, {}, {}, {}, {}, {})",
                                        values[0], values[1], values[2], values[3],
                                        values[4], values[5], values[6], if values[7] == "t" { "1" } else { "0" }
                                    );
                                    temp_conn.execute(&insert_sql, []).ok();
                                }
                            }
                        }

                // Now execute the actual query against the temp table
                let mut stmt = temp_conn.prepare(query)?;
                let column_count = stmt.column_count();
                let columns: Vec<String> = resolve_columns_with_legacy(
                    &stmt, query, &std::collections::HashMap::new(),
                    &crate::translator::TranslationMetadata::new(), false,
                )?.iter().map(|m| m.wire_name.clone()).collect();

                let rows_result: rusqlite::Result<Vec<Vec<Option<Vec<u8>>>>> = stmt.query_map([], |row| {
                    let mut values = Vec::new();
                    for i in 0..column_count {
                        // Try different types since COUNT returns integer
                        if let Ok(int_val) = row.get::<_, i64>(i) {
                            values.push(Some(int_val.to_string().into_bytes()));
                        } else if let Ok(Some(string_val)) = row.get::<_, Option<String>>(i) {
                            values.push(Some(string_val.into_bytes()));
                        } else {
                            values.push(None);
                        }
                    }
                    Ok(values)
                })?.collect();

                return match rows_result {
                    Ok(rows) => {
                        let rows_affected = rows.len();
                        Ok(DbResponse {
                            columns,
                            rows,
                            rows_affected,
                        })
                    }
                    Err(e) => Err(e),
                };
            } else {
                // For simple SELECT queries, handle directly via PgSequenceHandler
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            if let Ok(response) = PgSequenceHandler::handle_query(select, self).await {
                                return Ok(response);
                            }
                        }
            }
        }

        if lower_query.contains("pg_stats") || lower_query.contains("pg_catalog.pg_stats") {
            use crate::catalog::pg_stats::PgStatsHandler;

            // For aggregate queries (COUNT, AVG, etc), we need to materialize pg_stats as a temp table
            // and run the query against it
            if lower_query.contains("count(") || lower_query.contains("avg(") ||
               lower_query.contains("sum(") || lower_query.contains("max(") ||
               lower_query.contains("min(") {
                // Create a temporary connection and materialize pg_stats data
                let temp_conn = rusqlite::Connection::open_in_memory().map_err(|e| {
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(format!("Failed to create temp connection: {e}"))
                    )
                })?;

                // Create temp table with pg_stats schema
                temp_conn.execute("
                    CREATE TEMP TABLE pg_stats (
                        schemaname TEXT,
                        tablename TEXT,
                        attname TEXT,
                        inherited TEXT,
                        null_frac TEXT,
                        n_distinct TEXT,
                        most_common_vals TEXT,
                        most_common_freqs TEXT,
                        histogram_bounds TEXT,
                        correlation TEXT,
                        most_common_elems TEXT,
                        most_common_elem_freqs TEXT,
                        elem_count_histogram TEXT
                    )
                ", []).ok();

                // Get pg_stats data and insert into temp table
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, "SELECT * FROM pg_stats");
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            if let Ok(stats_data) = PgStatsHandler::handle_query(select, self).await {
                                // Insert the data into temp table
                                for row in &stats_data.rows {
                                    let mut values = Vec::new();
                                    for col in row {
                                        if let Some(bytes) = col {
                                            values.push(String::from_utf8_lossy(bytes).to_string());
                                        } else {
                                            values.push("".to_string());
                                        }
                                    }
                                    // Pad with empty values if needed
                                    while values.len() < 13 {
                                        values.push("".to_string());
                                    }

                                    temp_conn.execute(
                                        "INSERT INTO pg_stats VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                                        rusqlite::params![
                                            values[0], values[1], values[2], values[3], values[4],
                                            values[5], values[6], values[7], values[8], values[9],
                                            values[10], values[11], values[12]
                                        ]
                                    ).ok();
                                }

                                // Now execute the original query against the temp table
                                let mut stmt = temp_conn.prepare(query)?;
                                let column_count = stmt.column_count();
                                let columns: Vec<String> = resolve_columns_with_legacy(
                                    &stmt, query, &std::collections::HashMap::new(),
                                    &crate::translator::TranslationMetadata::new(), false,
                                )?.iter().map(|m| m.wire_name.clone()).collect();

                                let rows: Result<Vec<_>, _> = stmt.query_map([], |row| {
                                    let mut row_data = Vec::with_capacity(column_count);
                                    for i in 0..column_count {
                                        let value: Option<rusqlite::types::Value> = row.get(i)?;
                                        row_data.push(match value {
                                            Some(rusqlite::types::Value::Text(s)) => Some(s.into_bytes()),
                                            Some(rusqlite::types::Value::Integer(i)) => Some(i.to_string().into_bytes()),
                                            Some(rusqlite::types::Value::Real(f)) => Some(f.to_string().into_bytes()),
                                            Some(rusqlite::types::Value::Blob(b)) => Some(b),
                                            Some(rusqlite::types::Value::Null) | None => None,
                                        });
                                    }
                                    Ok(row_data)
                                })?.collect();

                                return Ok(DbResponse {
                                    columns,
                                    rows: rows?,
                                    rows_affected: 0,
                                });
                            }
                        }
            } else {
                // For non-aggregate queries, use the direct handler
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            match PgStatsHandler::handle_query(select, self).await {
                                Ok(response) => return Ok(response),
                                Err(_) => {
                                    // Fallback to empty response
                                    return Ok(DbResponse {
                                        columns: vec!["schemaname".to_string(), "tablename".to_string(), "attname".to_string()],
                                        rows: vec![],
                                        rows_affected: 0,
                                    });
                                }
                            }
                        }
            }

            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["schemaname".to_string(), "tablename".to_string(), "attname".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_settings queries
        if lower_query.contains("pg_settings") || lower_query.contains("pg_catalog.pg_settings") {
            use crate::catalog::pg_settings::PgSettingsHandler;

            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        match PgSettingsHandler::handle_query(select) {
                            Ok(response) => return Ok(response),
                            Err(_) => {
                                // Fallback to empty response
                                return Ok(DbResponse {
                                    columns: vec!["name".to_string(), "setting".to_string()],
                                    rows: vec![],
                                    rows_affected: 0,
                                });
                            }
                        }
                    }

            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["name".to_string(), "setting".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Check if it's any form of memory database (including named shared memory)
        if self.db_path == ":memory:" || self.db_path.contains("mode=memory") {
            // For memory databases, use a temporary session connection
            let temp_session = Uuid::new_v4();
            if let Err(e) = self.create_session_connection(temp_session).await {
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                    Some(format!("Failed to create temporary session: {e}"))
                ));
            }
            
            let result = self.query_with_session(query, &temp_session).await
                .map_err(|e| match e {
                    PgSqliteError::Sqlite(sqlite_err) => sqlite_err,
                    other => rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(format!("Query error: {other}"))
                    )
                })?;
            
            self.remove_session_connection(&temp_session);
            Ok(result)
        } else {
            // For file databases, create a temporary connection
            let conn = Self::create_initial_connection(&self.db_path, &Config::load())?;
            
            // Register functions on the temporary connection
            crate::functions::register_all_functions(&conn)?;
            
            // Process query with fast path optimization
            let processed_query = process_query(query, &conn, &self.schema_cache)?;
            
            let mut stmt = conn.prepare(&processed_query)?;
            let column_count = stmt.column_count();
            let columns: Vec<String> = resolve_columns_with_legacy(
                &stmt, query, &std::collections::HashMap::new(),
                &crate::translator::TranslationMetadata::new(), false,
            )?.iter().map(|m| m.wire_name.clone()).collect();
            
            let rows: Result<Vec<_>, _> = stmt.query_map([], |row| {
                let mut row_data = Vec::with_capacity(column_count);
                for i in 0..column_count {
                    let value: Option<rusqlite::types::Value> = row.get(i)?;
                    row_data.push(match value {
                        Some(rusqlite::types::Value::Text(s)) => Some(s.into_bytes()),
                        Some(rusqlite::types::Value::Integer(i)) => Some(i.to_string().into_bytes()),
                        Some(rusqlite::types::Value::Real(f)) => Some(f.to_string().into_bytes()),
                        Some(rusqlite::types::Value::Blob(b)) => Some(b),
                        Some(rusqlite::types::Value::Null) | None => None,
                    });
                }
                Ok(row_data)
            })?.collect();
            
            Ok(DbResponse {
                columns,
                rows: rows?,
                rows_affected: 0,
            })
        }
    }
    
    /// Query with session-specific connection (with optional cached connection)
    pub async fn query_with_session_cached(
        &self, 
        query: &str, 
        session_id: &Uuid,
        cached_conn: Option<&Arc<parking_lot::Mutex<rusqlite::Connection>>>
    ) -> Result<DbResponse, PgSqliteError> {
        // Check if this is a catalog query that should be intercepted
        // We need to do this before applying translations
        let lower_query = crate::catalog::query_interceptor::mask_string_literals(query).to_lowercase();

        // We'll rewrite the query just before execution if needed
        
        // Handle special system function queries
        if lower_query.trim() == "select current_user()" {
            return Ok(DbResponse {
                columns: vec!["current_user".to_string()],
                rows: vec![vec![Some("postgres".to_string().into_bytes())]],
                rows_affected: 1,
            });
        }

        // Handle pg_tablespace queries
        if lower_query.contains("pg_tablespace") || lower_query.contains("pg_catalog.pg_tablespace") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_tablespace_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["oid".to_string(), "spcname".to_string(), "spcowner".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_collation queries
        if lower_query.contains("pg_collation") || lower_query.contains("pg_catalog.pg_collation") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_collation_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["oid".to_string(), "collname".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_replication_slots queries (always empty - SQLite has no replication)
        if lower_query.contains("pg_replication_slots") || lower_query.contains("pg_catalog.pg_replication_slots") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_replication_slots_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["slot_name".to_string(), "plugin".to_string(), "slot_type".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_shdepend queries (always empty - SQLite has no shared dependencies)
        if lower_query.contains("pg_shdepend") || lower_query.contains("pg_catalog.pg_shdepend") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_shdepend_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["dbid".to_string(), "classid".to_string(), "objid".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_statistic queries (always empty - internal stats table)
        if lower_query.contains("pg_statistic") || lower_query.contains("pg_catalog.pg_statistic") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_statistic_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["starelid".to_string(), "staattnum".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_stats queries
        if lower_query.contains("pg_stats") || lower_query.contains("pg_catalog.pg_stats") {
            use crate::catalog::pg_stats::PgStatsHandler;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        match PgStatsHandler::handle_query(select, self).await {
                            Ok(response) => return Ok(response),
                            Err(_) => {
                                // Fallback to empty response
                                return Ok(DbResponse {
                                    columns: vec!["schemaname".to_string(), "tablename".to_string(), "attname".to_string()],
                                    rows: vec![],
                                    rows_affected: 0,
                                });
                            }
                        }
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["schemaname".to_string(), "tablename".to_string(), "attname".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.routines queries first
        if lower_query.contains("information_schema.routines") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_routines_query(select, self).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["routine_name".to_string(), "routine_type".to_string(), "data_type".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.triggers queries
        if lower_query.contains("information_schema.triggers") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_triggers_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["trigger_catalog".to_string(), "trigger_schema".to_string(), "trigger_name".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.referential_constraints queries
        if lower_query.contains("information_schema.referential_constraints") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_referential_constraints_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["constraint_name".to_string(), "constraint_catalog".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.check_constraints queries
        if lower_query.contains("information_schema.check_constraints") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_check_constraints_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["constraint_catalog".to_string(), "constraint_schema".to_string(), "constraint_name".to_string(), "check_clause".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.views queries
        if lower_query.contains("information_schema.views") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_views_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["table_name".to_string(), "view_definition".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        if (lower_query.contains("pg_catalog") ||
           lower_query.contains("pg_type") || lower_query.contains("pg_class") ||
           lower_query.contains("pg_attribute") || lower_query.contains("pg_enum") ||
           lower_query.contains("pg_stats") || lower_query.contains("pg_roles") ||
           lower_query.contains("pg_user")) &&
           !lower_query.contains("information_schema") {
            // For catalog queries, we need to use the catalog interceptor
            // This requires an Arc<DbHandler>, but we can't create a cyclic Arc here
            // Instead, let's handle specific queries directly for now
            if lower_query.contains("information_schema.key_column_usage") {
                use crate::catalog::query_interceptor::CatalogInterceptor;
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            return CatalogInterceptor::handle_information_schema_key_column_usage_query(select, self, session_id).await;
                        }
                // Fallback to empty response if parsing fails
                return Ok(DbResponse {
                    columns: vec!["constraint_name".to_string(), "table_name".to_string(), "column_name".to_string()],
                    rows: vec![],
                    rows_affected: 0,
                });
            }

            if lower_query.contains("information_schema.table_constraints") {
                use crate::catalog::query_interceptor::CatalogInterceptor;
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            return CatalogInterceptor::handle_information_schema_table_constraints_query(select, self, session_id).await;
                        }
                // Fallback to empty response if parsing fails
                return Ok(DbResponse {
                    columns: vec!["constraint_name".to_string(), "table_name".to_string(), "constraint_type".to_string()],
                    rows: vec![],
                    rows_affected: 0,
                });
            }

            if lower_query.contains("information_schema.routines") {
                use crate::catalog::query_interceptor::CatalogInterceptor;
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            return CatalogInterceptor::handle_information_schema_routines_query(select, self).await;
                        }
                // Fallback to empty response if parsing fails
                return Ok(DbResponse {
                    columns: vec!["routine_name".to_string(), "routine_type".to_string(), "data_type".to_string()],
                    rows: vec![],
                    rows_affected: 0,
                });
            }

            // Handle SQLAlchemy table existence check with a simpler query
            if lower_query.contains("pg_class.relname") && 
               lower_query.contains("pg_namespace") && 
               lower_query.contains("pg_table_is_visible") &&
               lower_query.contains("any") && 
               lower_query.contains("array") {
                return self.handle_table_existence_query(query, session_id).await;
            }
            
            // For other pg_catalog queries, let them go through LazyQueryProcessor
            // which will strip the schema prefix and allow them to query the views
        }
        
        // Use cached connection if available, otherwise fall back to lookup
        match cached_conn {
            Some(conn) => {
                self.connection_manager.execute_with_cached_connection(conn, |conn| {
                    // Process query with fast path optimization
                    let processed_query = process_query(query, conn, &self.schema_cache)?;
                    
                    let mut stmt = conn.prepare(&processed_query)?;
                    let column_count = stmt.column_count();
                    let columns: Vec<String> = resolve_columns_with_legacy(
                        &stmt, query, &std::collections::HashMap::new(),
                        &crate::translator::TranslationMetadata::new(), false,
                    )?.iter().map(|m| m.wire_name.clone()).collect();
                    
                    let rows: Result<Vec<_>, _> = stmt.query_map([], |row| {
                        let mut row_data = Vec::with_capacity(column_count);
                        for i in 0..column_count {
                            let value: Option<rusqlite::types::Value> = row.get(i)?;
                            row_data.push(match value {
                                Some(rusqlite::types::Value::Text(s)) => Some(s.into_bytes()),
                                Some(rusqlite::types::Value::Integer(i)) => Some(i.to_string().into_bytes()),
                                Some(rusqlite::types::Value::Real(f)) => Some(f.to_string().into_bytes()),
                                Some(rusqlite::types::Value::Blob(b)) => Some(b),
                                Some(rusqlite::types::Value::Null) | None => None,
                            });
                        }
                        Ok(row_data)
                    })?.collect();
                    
                    Ok(DbResponse {
                        columns,
                        rows: rows?,
                        rows_affected: 0,
                    })
                })
            }
            None => {
                // Fall back to regular lookup
                self.query_with_session(query, session_id).await
            }
        }
    }
    
    /// Query with session-specific connection
    pub async fn query_with_session(&self, query: &str, session_id: &Uuid) -> Result<DbResponse, PgSqliteError> {
        debug!("query_with_session called with query: {}", query);
        // Check if this is a catalog query that should be intercepted
        // We need to do this before applying translations
        let lower_query = crate::catalog::query_interceptor::mask_string_literals(query).to_lowercase();

        // Handle special system function queries
        if lower_query.trim() == "select current_user()" {
            return Ok(DbResponse {
                columns: vec!["current_user".to_string()],
                rows: vec![vec![Some("postgres".to_string().into_bytes())]],
                rows_affected: 1,
            });
        }

        // Handle pg_tablespace queries
        if lower_query.contains("pg_tablespace") || lower_query.contains("pg_catalog.pg_tablespace") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_tablespace_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["oid".to_string(), "spcname".to_string(), "spcowner".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_collation queries
        if lower_query.contains("pg_collation") || lower_query.contains("pg_catalog.pg_collation") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_collation_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["oid".to_string(), "collname".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_replication_slots queries (always empty - SQLite has no replication)
        if lower_query.contains("pg_replication_slots") || lower_query.contains("pg_catalog.pg_replication_slots") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_replication_slots_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["slot_name".to_string(), "plugin".to_string(), "slot_type".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_shdepend queries (always empty - SQLite has no shared dependencies)
        if lower_query.contains("pg_shdepend") || lower_query.contains("pg_catalog.pg_shdepend") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_shdepend_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["dbid".to_string(), "classid".to_string(), "objid".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_statistic queries (always empty - internal stats table)
        if lower_query.contains("pg_statistic") || lower_query.contains("pg_catalog.pg_statistic") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return Ok(CatalogInterceptor::handle_pg_statistic_query(select));
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["starelid".to_string(), "staattnum".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_stats queries
        if lower_query.contains("pg_stats") || lower_query.contains("pg_catalog.pg_stats") {
            use crate::catalog::pg_stats::PgStatsHandler;

            // For aggregate queries (COUNT, AVG, etc), we need to materialize pg_stats as a temp table
            // and run the query against it
            if lower_query.contains("count(") || lower_query.contains("avg(") ||
               lower_query.contains("sum(") || lower_query.contains("max(") ||
               lower_query.contains("min(") {
                // Use the session connection to create a temp table
                let result = self.connection_manager.execute_with_session(session_id, |conn| {
                    // Create temp table with pg_stats schema
                    conn.execute("
                        CREATE TEMP TABLE IF NOT EXISTS pg_stats (
                            schemaname TEXT,
                            tablename TEXT,
                            attname TEXT,
                            inherited TEXT,
                            null_frac TEXT,
                            n_distinct TEXT,
                            most_common_vals TEXT,
                            most_common_freqs TEXT,
                            histogram_bounds TEXT,
                            correlation TEXT,
                            most_common_elems TEXT,
                            most_common_elem_freqs TEXT,
                            elem_count_histogram TEXT
                        )
                    ", [])?;

                    // Clear existing data
                    conn.execute("DELETE FROM pg_stats", [])?;

                    Ok(())
                });

                if result.is_ok() {
                    // Get pg_stats data
                    let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, "SELECT * FROM pg_stats");
                    if let Ok(mut statements) = parsed_query
                        && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                            && let Some(select) = query_ast.body.as_select() {
                                if let Ok(stats_data) = PgStatsHandler::handle_query(select, self).await {
                                    // Insert the data into temp table
                                    for row in &stats_data.rows {
                                        let mut values = Vec::new();
                                        for col in row {
                                            if let Some(bytes) = col {
                                                values.push(String::from_utf8_lossy(bytes).to_string());
                                            } else {
                                                values.push("".to_string());
                                            }
                                        }
                                        // Pad with empty values if needed
                                        while values.len() < 13 {
                                            values.push("".to_string());
                                        }

                                        self.connection_manager.execute_with_session(session_id, |conn| {
                                            conn.execute(
                                                "INSERT INTO pg_stats VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                                                rusqlite::params![
                                                    &values[0], &values[1], &values[2], &values[3], &values[4],
                                                    &values[5], &values[6], &values[7], &values[8], &values[9],
                                                    &values[10], &values[11], &values[12]
                                                ]
                                            )?;
                                            Ok(())
                                        }).ok();
                                    }

                                    // Now execute the original query against the temp table
                                    return self.connection_manager.execute_with_session(session_id, |conn| {
                                        let processed_query = process_query(query, conn, &self.schema_cache)?;
                                        let mut stmt = conn.prepare(&processed_query)?;
                                        let column_count = stmt.column_count();
                                        let columns: Vec<String> = resolve_columns_with_legacy(
                                            &stmt, query, &std::collections::HashMap::new(),
                                            &crate::translator::TranslationMetadata::new(), false,
                                        )?.iter().map(|m| m.wire_name.clone()).collect();

                                        let rows: Result<Vec<_>, _> = stmt.query_map([], |row| {
                                            let mut row_data = Vec::with_capacity(column_count);
                                            for i in 0..column_count {
                                                let value: Option<rusqlite::types::Value> = row.get(i)?;
                                                row_data.push(match value {
                                                    Some(rusqlite::types::Value::Text(s)) => Some(s.into_bytes()),
                                                    Some(rusqlite::types::Value::Integer(i)) => Some(i.to_string().into_bytes()),
                                                    Some(rusqlite::types::Value::Real(f)) => Some(f.to_string().into_bytes()),
                                                    Some(rusqlite::types::Value::Blob(b)) => Some(b),
                                                    Some(rusqlite::types::Value::Null) | None => None,
                                                });
                                            }
                                            Ok(row_data)
                                        })?.collect();

                                        Ok(DbResponse {
                                            columns,
                                            rows: rows?,
                                            rows_affected: 0,
                                        })
                                    });
                                }
                            }
                }
            } else {
                // For non-aggregate queries, use the direct handler
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            match PgStatsHandler::handle_query(select, self).await {
                                Ok(response) => return Ok(response),
                                Err(_) => {
                                    // Fallback to empty response
                                    return Ok(DbResponse {
                                        columns: vec!["schemaname".to_string(), "tablename".to_string(), "attname".to_string()],
                                        rows: vec![],
                                        rows_affected: 0,
                                    });
                                }
                            }
                        }
            }

            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["schemaname".to_string(), "tablename".to_string(), "attname".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.routines queries first
        if lower_query.contains("information_schema.routines") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_routines_query(select, self).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["routine_name".to_string(), "routine_type".to_string(), "data_type".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.triggers queries
        if lower_query.contains("information_schema.triggers") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_triggers_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["trigger_catalog".to_string(), "trigger_schema".to_string(), "trigger_name".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.referential_constraints queries
        if lower_query.contains("information_schema.referential_constraints") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_referential_constraints_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["constraint_name".to_string(), "constraint_catalog".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.check_constraints queries
        if lower_query.contains("information_schema.check_constraints") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_check_constraints_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["constraint_catalog".to_string(), "constraint_schema".to_string(), "constraint_name".to_string(), "check_clause".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle information_schema.views queries
        if lower_query.contains("information_schema.views") {
            use crate::catalog::query_interceptor::CatalogInterceptor;
            let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
            if let Ok(mut statements) = parsed_query
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                    && let Some(select) = query_ast.body.as_select() {
                        return CatalogInterceptor::handle_information_schema_views_query_with_session(select, self, session_id).await;
                    }
            // Fallback to empty response if parsing fails
            return Ok(DbResponse {
                columns: vec!["table_name".to_string(), "view_definition".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        }

        // Handle pg_stats queries directly (simplified approach)
        if lower_query.contains("pg_stats") {
            use crate::catalog::pg_stats::PgStatsHandler;
            use sqlparser::parser::Parser;
            use sqlparser::dialect::PostgreSqlDialect;

            if let Ok(mut statements) = Parser::parse_sql(&PostgreSqlDialect {}, query)
                && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                && let Some(select) = query_ast.body.as_select() {
                match PgStatsHandler::handle_query(select, self).await {
                    Ok(response) => return Ok(response),
                    Err(_) => {
                        // Fallback to empty response
                        return Ok(DbResponse {
                            columns: vec!["schemaname".to_string(), "tablename".to_string(), "attname".to_string()],
                            rows: vec![],
                            rows_affected: 0,
                        });
                    }
                }
            }
        }

        if (lower_query.contains("pg_catalog") ||
           lower_query.contains("pg_type") || lower_query.contains("pg_class") ||
           lower_query.contains("pg_attribute") || lower_query.contains("pg_enum") ||
           lower_query.contains("pg_stats") || lower_query.contains("pg_roles") ||
           lower_query.contains("pg_user")) &&
           !lower_query.contains("information_schema") {
            // For catalog queries, we need to use the catalog interceptor
            // This requires an Arc<DbHandler>, but we can't create a cyclic Arc here
            // Instead, let's handle specific queries directly for now
            if lower_query.contains("information_schema.key_column_usage") {
                use crate::catalog::query_interceptor::CatalogInterceptor;
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            return CatalogInterceptor::handle_information_schema_key_column_usage_query(select, self, session_id).await;
                        }
                // Fallback to empty response if parsing fails
                return Ok(DbResponse {
                    columns: vec!["constraint_name".to_string(), "table_name".to_string(), "column_name".to_string()],
                    rows: vec![],
                    rows_affected: 0,
                });
            }

            if lower_query.contains("information_schema.table_constraints") {
                use crate::catalog::query_interceptor::CatalogInterceptor;
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            return CatalogInterceptor::handle_information_schema_table_constraints_query(select, self, session_id).await;
                        }
                // Fallback to empty response if parsing fails
                return Ok(DbResponse {
                    columns: vec!["constraint_name".to_string(), "table_name".to_string(), "constraint_type".to_string()],
                    rows: vec![],
                    rows_affected: 0,
                });
            }

            if lower_query.contains("information_schema.routines") {
                use crate::catalog::query_interceptor::CatalogInterceptor;
                let parsed_query = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::PostgreSqlDialect {}, query);
                if let Ok(mut statements) = parsed_query
                    && let Some(sqlparser::ast::Statement::Query(query_ast)) = statements.pop()
                        && let Some(select) = query_ast.body.as_select() {
                            return CatalogInterceptor::handle_information_schema_routines_query(select, self).await;
                        }
                // Fallback to empty response if parsing fails
                return Ok(DbResponse {
                    columns: vec!["routine_name".to_string(), "routine_type".to_string(), "data_type".to_string()],
                    rows: vec![],
                    rows_affected: 0,
                });
            }

            // Handle SQLAlchemy table existence check with a simpler query
            if lower_query.contains("pg_class.relname") && 
               lower_query.contains("pg_namespace") && 
               lower_query.contains("pg_table_is_visible") &&
               lower_query.contains("any") && 
               lower_query.contains("array") {
                return self.handle_table_existence_query(query, session_id).await;
            }
            
            // For other pg_catalog queries, let them go through LazyQueryProcessor
            // which will strip the schema prefix and allow them to query the views
        }

        // Rewrite information_schema queries to use real SQLite views
        let rewritten_query = if lower_query.contains("information_schema") {
            self.rewrite_information_schema_query(query)
        } else {
            query.to_string()
        };

        self.connection_manager.execute_with_session(session_id, move |conn| {
            // Process query with fast path optimization
            let processed_query = process_query(&rewritten_query, conn, &self.schema_cache)?;
            
            let mut stmt = conn.prepare(&processed_query)?;
            let column_count = stmt.column_count();
            let columns: Vec<String> = resolve_columns_with_legacy(
                &stmt, query, &std::collections::HashMap::new(),
                &crate::translator::TranslationMetadata::new(), false,
            )?.iter().map(|m| m.wire_name.clone()).collect();
            
            let rows: Result<Vec<_>, _> = stmt.query_map([], |row| {
                let mut row_data = Vec::with_capacity(column_count);
                for i in 0..column_count {
                    let value: Option<rusqlite::types::Value> = row.get(i)?;
                    row_data.push(match value {
                        Some(rusqlite::types::Value::Text(s)) => Some(s.into_bytes()),
                        Some(rusqlite::types::Value::Integer(i)) => Some(i.to_string().into_bytes()),
                        Some(rusqlite::types::Value::Real(f)) => Some(f.to_string().into_bytes()),
                        Some(rusqlite::types::Value::Blob(b)) => Some(b),
                        Some(rusqlite::types::Value::Null) | None => None,
                    });
                }
                Ok(row_data)
            })?.collect();
            
            Ok(DbResponse {
                columns,
                rows: rows?,
                rows_affected: 0,
            })
        })
    }
    
    /// Execute without session (compatibility - creates temporary connection)
    pub async fn execute(&self, query: &str) -> Result<DbResponse, rusqlite::Error> {
        // For compatibility with tests, use shared connection if available
        // Check if it's any form of memory database (including named shared memory)
        debug!("DbHandler::execute - db_path: {}, query: {}", self.db_path, query);
        if self.db_path == ":memory:" || self.db_path.contains("mode=memory") {
            // For memory databases, we need to use a session connection
            // Create a temporary session for backward compatibility
            let temp_session = Uuid::new_v4();
            if let Err(e) = self.create_session_connection(temp_session).await {
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                    Some(format!("Failed to create temporary session: {e}"))
                ));
            }
            
            let result = self.execute_with_session(query, &temp_session).await
                .map_err(|e| match e {
                    PgSqliteError::Sqlite(sqlite_err) => sqlite_err,
                    other => rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(format!("Execution error: {other}"))
                    )
                })?;
            
            self.remove_session_connection(&temp_session);
            Ok(result)
        } else {
            let mut conn = Self::create_initial_connection(&self.db_path, &Config::load())?;

            // Register functions on the temporary connection
            crate::functions::register_all_functions(&conn)?;

            // Handle COMMENT DDL statements
            if CommentDdlHandler::is_comment_ddl(query) {
                return match CommentDdlHandler::handle_comment_ddl(&mut conn, query) {
                    Ok(()) => Ok(DbResponse {
                        columns: vec![],
                        rows: vec![],
                        rows_affected: 0,
                    }),
                    Err(PgSqliteError::Sqlite(e)) => Err(e),
                    Err(PgSqliteError::Protocol(msg)) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(msg)
                    )),
                    Err(_) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some("Comment operation failed".to_string())
                    )),
                };
            }

            // Check if this is a CREATE TABLE statement that needs special handling
            let (processed_query, type_mappings) =
                if query.trim_start().to_uppercase().starts_with("CREATE TABLE") {
                    eprintln!("🔨 Processing CREATE TABLE statement in query_with_session...");
                    // Use CREATE TABLE translator with full metadata capture
                    use crate::translator::CreateTableTranslator;
                    match CreateTableTranslator::translate_with_connection_full(query, Some(&conn)) {
                        Ok(result) => {
                            debug!("CREATE TABLE translated with {} type mappings", result.type_mappings.len());
                            (result.sql, result.type_mappings)
                        }
                        Err(e) => {
                            return Err(rusqlite::Error::SqliteFailure(
                                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                                Some(format!("CREATE TABLE translation failed: {}", e))
                            ));
                        }
                    }
                } else {
                    // Process query with fast path optimization for non-CREATE TABLE statements
                    let processed = process_query(query, &conn, &self.schema_cache)?;
                    (processed, std::collections::HashMap::new())
                };

            let store_metadata = should_store_create_table_metadata(&conn, query);
            if let Some(rows_affected) =
                crate::ddl::alter_column::execute_if_supported(&conn, &processed_query)?
            {
                return Ok(DbResponse { columns: vec![], rows: vec![], rows_affected });
            }
            let rows_affected = crate::catalog::oid_registry::execute_with_registry_sync(&conn, query, &processed_query)?;

            // Handle CREATE TABLE metadata storage and constraints
            if store_metadata && let Some(table_name) = extract_table_name_from_create(query) {

                // Store type mappings in schema metadata table
                debug!("CREATE TABLE metadata storage: {} type mappings found", type_mappings.len());
                if !type_mappings.is_empty() {
                    // Initialize the metadata table if it doesn't exist
                    let init_query = "CREATE TABLE IF NOT EXISTS __pgsqlite_schema (
                        table_name TEXT NOT NULL,
                        column_name TEXT NOT NULL,
                        pg_type TEXT NOT NULL,
                        sqlite_type TEXT NOT NULL,
                        PRIMARY KEY (table_name, column_name)
                    )";

                    if let Err(e) = conn.execute(init_query, []) {
                        debug!("Failed to create __pgsqlite_schema table: {}", e);
                    }

                    // Initialize numeric constraints table if it doesn't exist
                    let init_numeric_query = "CREATE TABLE IF NOT EXISTS __pgsqlite_numeric_constraints (
                        table_name TEXT NOT NULL,
                        column_name TEXT NOT NULL,
                        precision INTEGER NOT NULL,
                        scale INTEGER NOT NULL,
                        PRIMARY KEY (table_name, column_name)
                    )";

                    if let Err(e) = conn.execute(init_numeric_query, []) {
                        debug!("Failed to create __pgsqlite_numeric_constraints table: {}", e);
                    }

                    // Store each type mapping
                    for (full_column, type_mapping) in &type_mappings {
                        // Split table.column format
                        let parts: Vec<&str> = full_column.split('.').collect();
                        if parts.len() == 2 && parts[0] == table_name {
                            let insert_query = format!(
                                "INSERT OR REPLACE INTO __pgsqlite_schema (table_name, column_name, pg_type, sqlite_type) VALUES ('{}', '{}', '{}', '{}')",
                                table_name, parts[1], type_mapping.pg_type, type_mapping.sqlite_type
                            );

                            if let Err(e) = conn.execute(&insert_query, []) {
                                debug!("Failed to store metadata for {}.{}: {}", table_name, parts[1], e);
                            } else {
                                debug!("Stored metadata: {}.{} -> {} ({})", table_name, parts[1], type_mapping.pg_type, type_mapping.sqlite_type);
                            }

                            // Store numeric constraints if present
                            debug!("Checking for numeric constraints: pg_type={}, modifier={:?}", type_mapping.pg_type, type_mapping.type_modifier);
                            if let Some(modifier) = type_mapping.type_modifier {
                                // Extract base type without parameters and array notation
                                let mut base_type = if let Some(paren_pos) = type_mapping.pg_type.find('(') {
                                    type_mapping.pg_type[..paren_pos].trim()
                                } else {
                                    &type_mapping.pg_type
                                };

                                // Handle array types by removing [] suffix
                                if let Some(bracket_pos) = base_type.find('[') {
                                    base_type = &base_type[..bracket_pos];
                                }
                                let pg_type_lower = base_type.to_lowercase();

                                if pg_type_lower == "numeric" || pg_type_lower == "decimal" {
                                    // Decode precision and scale from modifier
                                    let tmp_typmod = modifier - 4; // Remove VARHDRSZ
                                    let precision = (tmp_typmod >> 16) & 0xFFFF;
                                    let scale = tmp_typmod & 0xFFFF;

                                    let constraint_query = format!(
                                        "INSERT OR REPLACE INTO __pgsqlite_numeric_constraints (table_name, column_name, precision, scale) VALUES ('{}', '{}', {}, {})",
                                        table_name, parts[1], precision, scale
                                    );

                                    if let Err(e) = conn.execute(&constraint_query, []) {
                                        debug!("Failed to store numeric constraint for {}.{}: {}", table_name, parts[1], e);
                                    } else {
                                        debug!("Stored numeric constraint: {}.{} precision={} scale={}", table_name, parts[1], precision, scale);
                                    }
                                }
                            }
                        }
                    }
                }

                // Populate constraints for CREATE TABLE statements
                eprintln!("🔍 About to populate constraints for table: {}", table_name);
                info!("About to populate constraints for table: {}", table_name);
                if let Err(e) = crate::catalog::constraint_populator::populate_constraints_for_table(&conn, &table_name) {
                    // Log the error but don't fail the CREATE TABLE operation
                    error!("Failed to populate constraints for table {}: {}", table_name, e);
                } else {
                    info!("Successfully populated constraint catalog tables for table: {}", table_name);
                }
            }

            Ok(DbResponse {
                columns: vec![],
                rows: vec![],
                rows_affected,
            })
        }
    }
    
    /// Execute with session-specific connection (with optional cached connection)
    pub async fn execute_with_session_cached(
        &self,
        query: &str,
        session_id: &Uuid,
        cached_conn: Option<&Arc<parking_lot::Mutex<rusqlite::Connection>>>
    ) -> Result<DbResponse, PgSqliteError> {
        eprintln!("🗂️ execute_with_session_cached called, cached_conn: {}", cached_conn.is_some());
        if CommentDdlHandler::is_comment_ddl(query) {
            return self.connection_manager.execute_with_session_mut(session_id, |conn| {
                match CommentDdlHandler::handle_comment_ddl(conn, query) {
                    Ok(()) => Ok(DbResponse {
                        columns: vec![],
                        rows: vec![],
                        rows_affected: 0,
                    }),
                    Err(PgSqliteError::Sqlite(e)) => Err(e),
                    Err(PgSqliteError::Protocol(msg)) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(msg),
                    )),
                    Err(_) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some("Comment operation failed".to_string()),
                    )),
                }
            });
        }
        match cached_conn {
            Some(conn) => {
                self.connection_manager.execute_with_cached_connection(conn, |conn| {
                    // Process query with fast path optimization
                    let processed_query = process_query(query, conn, &self.schema_cache)?;

                    let store_metadata = should_store_create_table_metadata(conn, query);
                    if let Some(rows_affected) =
                        crate::ddl::alter_column::execute_if_supported(conn, &processed_query)?
                    {
                        return Ok(DbResponse { columns: vec![], rows: vec![], rows_affected });
                    }
                    let rows_affected = crate::catalog::oid_registry::execute_with_registry_sync(&conn, query, &processed_query)?;

                    // Handle CREATE TABLE metadata storage
                    if store_metadata && let Some(table_name) = extract_table_name_from_create(query) {
                            // Get type mappings from CREATE TABLE translator
                            use crate::translator::CreateTableTranslator;
                            if let Ok(result) = CreateTableTranslator::translate_with_connection_full(query, Some(conn)) {
                                if !result.type_mappings.is_empty() {
                                    // Store type mappings and numeric constraints
                                    if let Err(e) = self.store_create_table_metadata(conn, &table_name, &result.type_mappings) {
                                        debug!("Failed to store CREATE TABLE metadata: {}", e);
                                    }
                                }

                                // Populate constraints for CREATE TABLE statements
                                if let Err(e) = crate::catalog::constraint_populator::populate_constraints_for_table(conn, &table_name) {
                                    // Log the error but don't fail the CREATE TABLE operation
                                    debug!("Failed to populate constraints for table {}: {}", table_name, e);
                                } else {
                                    debug!("Successfully populated constraint catalog tables for table: {}", table_name);
                                }
                            }
                        }

                    Ok(DbResponse {
                        columns: vec![],
                        rows: vec![],
                        rows_affected,
                    })
                })
            }
            None => {
                // Fall back to regular lookup
                self.execute_with_session(query, session_id).await
            }
        }
    }
    
    /// Execute with session-specific connection
    pub async fn execute_with_session(&self, query: &str, session_id: &Uuid) -> Result<DbResponse, PgSqliteError> {
        // Validate SQL security first
        self.validate_sql_security(query)?;
        // Handle COMMENT DDL statements (need mutable connection)
        if CommentDdlHandler::is_comment_ddl(query) {
            return self.connection_manager.execute_with_session_mut(session_id, |conn| {
                match CommentDdlHandler::handle_comment_ddl(conn, query) {
                    Ok(()) => Ok(DbResponse {
                        columns: vec![],
                        rows: vec![],
                        rows_affected: 0,
                    }),
                    Err(PgSqliteError::Sqlite(e)) => Err(e),
                    Err(PgSqliteError::Protocol(msg)) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(msg)
                    )),
                    Err(_) => Err(rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some("Comment operation failed".to_string())
                    )),
                }
            });
        }

        self.connection_manager.execute_with_session(session_id, |conn| {
            // Check if this is a CREATE TABLE statement that needs special handling
            let (processed_query, type_mappings, _array_columns, _enum_columns) =
                if query.trim_start().to_uppercase().starts_with("CREATE TABLE") {
                    debug!("Processing CREATE TABLE statement with translation...");
                    // Use CREATE TABLE translator with full metadata capture
                    use crate::translator::CreateTableTranslator;
                    match CreateTableTranslator::translate_with_connection_full(query, Some(conn)) {
                        Ok(result) => {
                            debug!("CREATE TABLE translated with {} type mappings and {} array columns",
                                result.type_mappings.len(), result.array_columns.len());
                            (result.sql, result.type_mappings, result.array_columns, result.enum_columns)
                        }
                        Err(e) => {
                            return Err(rusqlite::Error::SqliteFailure(
                                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                                Some(format!("CREATE TABLE translation failed: {}", e))
                            ));
                        }
                    }
                } else {
                    // Process query with fast path optimization for non-CREATE TABLE statements
                    let processed = process_query(query, conn, &self.schema_cache)?;
                    (processed, std::collections::HashMap::new(), Vec::new(), Vec::new())
                };

            let store_metadata = should_store_create_table_metadata(conn, query);
            if let Some(rows_affected) =
                crate::ddl::alter_column::execute_if_supported(conn, &processed_query)?
            {
                return Ok(DbResponse { columns: vec![], rows: vec![], rows_affected });
            }
            let rows_affected = crate::catalog::oid_registry::execute_with_registry_sync(&conn, query, &processed_query)?;

            // Handle CREATE TABLE metadata storage and constraints
            if store_metadata && let Some(table_name) = extract_table_name_from_create(query) {

                // Store type mappings in schema metadata table
                debug!("CREATE TABLE metadata storage: {} type mappings found", type_mappings.len());
                if !type_mappings.is_empty() {
                    // Initialize the metadata table if it doesn't exist
                    let init_query = "CREATE TABLE IF NOT EXISTS __pgsqlite_schema (
                        table_name TEXT NOT NULL,
                        column_name TEXT NOT NULL,
                        pg_type TEXT NOT NULL,
                        sqlite_type TEXT NOT NULL,
                        PRIMARY KEY (table_name, column_name)
                    )";

                    if let Err(e) = conn.execute(init_query, []) {
                        debug!("Failed to create __pgsqlite_schema table: {}", e);
                    }

                    // Initialize numeric constraints table if it doesn't exist
                    let init_numeric_query = "CREATE TABLE IF NOT EXISTS __pgsqlite_numeric_constraints (
                        table_name TEXT NOT NULL,
                        column_name TEXT NOT NULL,
                        precision INTEGER NOT NULL,
                        scale INTEGER NOT NULL,
                        PRIMARY KEY (table_name, column_name)
                    )";

                    if let Err(e) = conn.execute(init_numeric_query, []) {
                        debug!("Failed to create __pgsqlite_numeric_constraints table: {}", e);
                    }

                    // Store each type mapping
                    for (full_column, type_mapping) in &type_mappings {
                        // Split table.column format
                        let parts: Vec<&str> = full_column.split('.').collect();
                        if parts.len() == 2 && parts[0] == table_name {
                            let insert_query = format!(
                                "INSERT OR REPLACE INTO __pgsqlite_schema (table_name, column_name, pg_type, sqlite_type) VALUES ('{}', '{}', '{}', '{}')",
                                table_name, parts[1], type_mapping.pg_type, type_mapping.sqlite_type
                            );

                            if let Err(e) = conn.execute(&insert_query, []) {
                                debug!("Failed to store metadata for {}.{}: {}", table_name, parts[1], e);
                            } else {
                                debug!("Stored metadata: {}.{} -> {} ({})", table_name, parts[1], type_mapping.pg_type, type_mapping.sqlite_type);
                            }

                            // Store numeric constraints if present
                            debug!("Checking for numeric constraints: pg_type={}, modifier={:?}", type_mapping.pg_type, type_mapping.type_modifier);
                            if let Some(modifier) = type_mapping.type_modifier {
                                // Extract base type without parameters and array notation
                                let mut base_type = if let Some(paren_pos) = type_mapping.pg_type.find('(') {
                                    type_mapping.pg_type[..paren_pos].trim()
                                } else {
                                    &type_mapping.pg_type
                                };

                                // Handle array types by removing [] suffix
                                if let Some(bracket_pos) = base_type.find('[') {
                                    base_type = &base_type[..bracket_pos];
                                }
                                let pg_type_lower = base_type.to_lowercase();

                                if pg_type_lower == "numeric" || pg_type_lower == "decimal" {
                                    // Decode precision and scale from modifier
                                    let tmp_typmod = modifier - 4; // Remove VARHDRSZ
                                    let precision = (tmp_typmod >> 16) & 0xFFFF;
                                    let scale = tmp_typmod & 0xFFFF;

                                    let constraint_query = format!(
                                        "INSERT OR REPLACE INTO __pgsqlite_numeric_constraints (table_name, column_name, precision, scale) VALUES ('{}', '{}', {}, {})",
                                        table_name, parts[1], precision, scale
                                    );

                                    if let Err(e) = conn.execute(&constraint_query, []) {
                                        debug!("Failed to store numeric constraint for {}.{}: {}", table_name, parts[1], e);
                                    } else {
                                        debug!("Stored numeric constraint: {}.{} precision={} scale={}", table_name, parts[1], precision, scale);
                                    }
                                }
                            }
                        }
                    }
                }

                // Populate constraints for CREATE TABLE statements
                if let Err(e) = crate::catalog::constraint_populator::populate_constraints_for_table(conn, &table_name) {
                    // Log the error but don't fail the CREATE TABLE operation
                    debug!("Failed to populate constraints for table {}: {}", table_name, e);
                } else {
                    debug!("Successfully populated constraint catalog tables for table: {}", table_name);
                }
            }

            Ok(DbResponse {
                columns: vec![],
                rows: vec![],
                rows_affected,
            })
        })
    }
    
    /// Transaction control methods
    pub async fn begin_with_session(&self, session_id: &Uuid) -> Result<(), PgSqliteError> {
        self.connection_manager.execute_with_session(session_id, |conn| {
            conn.execute("BEGIN", [])?;
            Ok(())
        })
    }
    
    pub async fn commit(&self, session_id: &Uuid) -> Result<(), PgSqliteError> {
        // Execute the commit on the current session
        self.connection_manager.execute_with_session(session_id, |conn| {
            // PATCH v6: PostgreSQL answers a COMMIT issued outside of a transaction
            // with `WARNING: there is no transaction in progress` and still reports
            // CommandComplete(COMMIT). SQLite raises a hard error instead, which
            // surfaces in GUI clients as a failed statement whenever they commit in
            // autocommit mode. Mirror the tolerant ROLLBACK handling below.
            match conn.execute("COMMIT", []) {
                Ok(_) => Ok(()),
                Err(rusqlite::Error::SqliteFailure(_, Some(ref msg)))
                    if msg.contains("cannot commit - no transaction is active") => {
                    debug!("COMMIT called with no active transaction - ignoring");
                    Ok(())
                }
                Err(e) => Err(e),
            }?;
            Ok(())
        })?;
        
        // Force all other connections to refresh their WAL view (WAL mode only)
        // This ensures committed data is visible to all other sessions
        self.connection_manager.refresh_all_other_connections(session_id)?;
        
        Ok(())
    }
    
    pub async fn commit_with_session(&self, session_id: &Uuid) -> Result<(), PgSqliteError> {
        self.commit(session_id).await
    }
    
    pub async fn rollback(&self, session_id: &Uuid) -> Result<(), PgSqliteError> {
        self.connection_manager.execute_with_session(session_id, |conn| {
            match conn.execute("ROLLBACK", []) {
                Ok(_) => Ok(()),
                Err(rusqlite::Error::SqliteFailure(_, Some(msg))) 
                    if msg.contains("cannot rollback - no transaction is active") => {
                    // This is fine - no transaction was active
                    debug!("ROLLBACK called with no active transaction - ignoring");
                    Ok(())
                }
                Err(e) => Err(e),
            }?;
            Ok(())
        })
    }
    
    pub async fn rollback_with_session(&self, session_id: &Uuid) -> Result<(), PgSqliteError> {
        self.rollback(session_id).await
    }
    
    
    
    /// Get a mutable connection for operations that require &mut Connection
    pub fn get_mut_connection(&self) -> Result<std::sync::MutexGuard<'_, rusqlite::Connection>, rusqlite::Error> {
        // Create a temporary connection for operations that need it
        // This is not ideal but maintains compatibility
        Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
            Some("get_mut_connection not available in per-session mode".to_string())
        ))
    }
    
    /// Get table schema
    pub async fn get_table_schema(&self, table_name: &str) -> Result<crate::cache::schema::TableSchema, rusqlite::Error> {
        let conn = Self::create_initial_connection(&self.db_path, &Config::load())?;
        self.schema_cache.get_or_load(&conn, table_name)
    }
    
    /// Get schema type for a column using a dedicated connection
    pub async fn get_schema_type(&self, table_name: &str, column_name: &str) -> Result<Option<String>, rusqlite::Error> {
        // Create a dedicated connection to read schema data
        // This ensures we can read committed schema metadata regardless of session isolation
        let conn = Self::create_initial_connection(&self.db_path, &Config::load())?;
        
        debug!("get_schema_type: Looking for table='{}', column='{}'", table_name, column_name);
        
        // First, check what entries exist in the schema table
        let mut all_stmt = conn.prepare("SELECT table_name, column_name, pg_type FROM __pgsqlite_schema LIMIT 10")?;
        let mut rows = all_stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?))
        })?;
        
        debug!("get_schema_type: Schema table contains:");
        let mut found_entries = 0;
        while let Ok(Some(row)) = rows.next().transpose() {
            found_entries += 1;
            debug!("  table='{}', column='{}', pg_type='{}'", row.0, row.1, row.2);
        }
        debug!("get_schema_type: Found {} total schema entries", found_entries);
        
        let mut stmt = conn.prepare(
            "SELECT pg_type FROM __pgsqlite_schema WHERE table_name = ?1 AND column_name = ?2"
        )?;
        
        use rusqlite::OptionalExtension;
        let result = stmt.query_row([table_name, column_name], |row| {
            row.get::<_, String>(0)
        }).optional()?;
        
        debug!("get_schema_type: Query result for '{}','{}'= {:?}", table_name, column_name, result);
        
        Ok(result)
    }
    
    /// Get schema type for a column using the session connection to see uncommitted data
    pub async fn get_schema_type_with_session(&self, session_id: &Uuid, table_name: &str, column_name: &str) -> Result<Option<String>, PgSqliteError> {
        debug!("get_schema_type_with_session: Looking for table='{}', column='{}' in session {}", table_name, column_name, session_id);
        
        let result = self.with_session_connection(session_id, |conn| {
            let mut stmt = conn.prepare(
                "SELECT pg_type FROM __pgsqlite_schema WHERE table_name = ?1 AND column_name = ?2"
            )?;
            
            use rusqlite::OptionalExtension;
            let result = stmt.query_row([table_name, column_name], |row| {
                row.get::<_, String>(0)
            }).optional()?;
            
            Ok(result)
        }).await;
        
        match result {
            Ok(schema_result) => {
                debug!("get_schema_type_with_session: Query result for '{}','{}' in session {}= {:?}", 
                       table_name, column_name, session_id, schema_result);
                Ok(schema_result)
            }
            Err(e) => {
                debug!("get_schema_type_with_session: Error querying schema for '{}','{}': {}", table_name, column_name, e);
                Err(e)
            }
        }
    }

    /// Get column types from PRAGMA table_info for tables without __pgsqlite_schema metadata.
    /// Returns a HashMap mapping column names to PostgreSQL type name strings.
    pub async fn get_column_types_from_pragma(
        &self,
        session_id: &Uuid,
        table_name: &str,
    ) -> Result<std::collections::HashMap<String, String>, PgSqliteError> {
        let table_name = table_name.to_string();
        self.with_session_connection(session_id, move |conn| {
            let mut result = std::collections::HashMap::new();
            let query = format!("PRAGMA table_info(\"{}\")", table_name);
            let mut stmt = conn.prepare(&query)?;
            let mut rows = stmt.query_map([], |row| {
                let col_name: String = row.get(1)?;
                let col_type: String = row.get(2)?;
                Ok((col_name, col_type))
            })?;
            while let Some(Ok((col_name, col_type))) = rows.next() {
                if col_type.is_empty() {
                    continue;
                }
                let pg_type_name = crate::types::sqlite_type_info::sqlite_type_to_pg_type_name(&col_type);
                if pg_type_name == "text" {
                    continue;
                }
                result.insert(col_name, pg_type_name.to_string());
            }
            Ok(result)
        }).await
    }

    /// Try fast path execution with parameters
    pub async fn try_execute_fast_path_with_params(
        &self,
        query: &str,
        params: &[rusqlite::types::Value],
        session_id: &Uuid,
    ) -> Result<Option<DbResponse>, PgSqliteError> {
        
        // Detect query type before the closure
        let query_type = QueryTypeDetector::detect_query_type(query);
        
        // Use the connection manager to get the session connection
        let result = self.connection_manager.execute_with_session(session_id, |conn| {
            // Execute the query directly with rusqlite parameters
            let mut stmt = conn.prepare(query)?;
            
            let response: Result<DbResponse, rusqlite::Error> = match query_type {
                QueryType::Select => {
                    let column_count = stmt.column_count();
                    let column_names: Vec<String> = resolve_columns_with_legacy(
                        &stmt, query, &std::collections::HashMap::new(),
                        &crate::translator::TranslationMetadata::new(), false,
                    )?.iter().map(|m| m.wire_name.clone()).collect();
                    
                    // Build datetime column info for conversion
                    let mut datetime_columns = std::collections::HashMap::new();
                    
                    // Try to extract table name from query for schema lookup
                    let table_name = FROM_TABLE_REGEX.as_ref()
                        .ok()
                        .and_then(|regex| regex.captures(query))
                        .map(|captures| captures[1].to_string());
                    
                    
                    // Look up column types for datetime conversion
                    if let Some(ref table) = table_name {
                        for (i, column_name) in column_names.iter().enumerate() {
                            // Handle aliased columns by extracting the base column name
                            let base_column_name = if column_name.contains("_") {
                                // For aliased columns like "users_created_at", try to extract "created_at"
                                if let Some(underscore_pos) = column_name.rfind('_') {
                                    &column_name[underscore_pos + 1..]
                                } else {
                                    column_name
                                }
                            } else {
                                column_name
                            };
                            
                            // Look up schema type
                            let mut schema_stmt = conn.prepare(
                                "SELECT pg_type FROM __pgsqlite_schema WHERE table_name = ?1 AND column_name = ?2"
                            )?;
                            
                            if let Ok(Some(pg_type)) = schema_stmt.query_row([table, base_column_name], |row| {
                                row.get::<_, String>(0)
                            }).optional() {
                                if pg_type == "TIMESTAMP" || pg_type == "TIMESTAMP WITHOUT TIME ZONE" {
                                    datetime_columns.insert(i, "timestamp");
                                } else if pg_type == "DATE" {
                                    datetime_columns.insert(i, "date");
                                } else if pg_type == "TIME" || pg_type == "TIME WITHOUT TIME ZONE" {
                                    datetime_columns.insert(i, "time");
                                }
                            }
                        }
                    }
                    
                    let mut rows = Vec::new();
                    let mut prepared_stmt = stmt.query(rusqlite::params_from_iter(params.iter()))?;
                    
                    while let Some(row) = prepared_stmt.next()? {
                        let mut row_data = Vec::with_capacity(column_count);
                        for i in 0..column_count {
                            let value: Option<Vec<u8>> = match row.get_ref(i)? {
                                rusqlite::types::ValueRef::Null => None,
                                rusqlite::types::ValueRef::Integer(int_value) => {
                                    // Check if this column needs datetime conversion
                                    if let Some(datetime_type) = datetime_columns.get(&i) {
                                        match *datetime_type {
                                            "timestamp" => {
                                                let formatted = crate::types::datetime_utils::format_microseconds_to_timestamp(int_value);
                                                Some(formatted.into_bytes())
                                            }
                                            "date" => {
                                                let formatted = crate::types::datetime_utils::format_days_to_date(int_value);
                                                Some(formatted.into_bytes())
                                            }
                                            "time" => {
                                                let formatted = crate::types::datetime_utils::format_microseconds_to_time(int_value);
                                                Some(formatted.into_bytes())
                                            }
                                            _ => Some(int_value.to_string().into_bytes()),
                                        }
                                    } else {
                                        Some(int_value.to_string().into_bytes())
                                    }
                                }
                                rusqlite::types::ValueRef::Real(f) => Some(f.to_string().into_bytes()),
                                rusqlite::types::ValueRef::Text(s) => Some(s.to_vec()),
                                rusqlite::types::ValueRef::Blob(b) => Some(b.to_vec()),
                            };
                            row_data.push(value);
                        }
                        rows.push(row_data);
                    }
                    
                    Ok(DbResponse {
                        columns: column_names,
                        rows,
                        rows_affected: 0,
                    })
                }
                QueryType::Insert | QueryType::Update | QueryType::Delete => {
                    if query.contains("RETURNING") {
                        // Handle RETURNING clause
                        let column_count = stmt.column_count();
                        let column_names: Vec<String> = resolve_columns_with_legacy(
                            &stmt, query, &std::collections::HashMap::new(),
                            &crate::translator::TranslationMetadata::new(), false,
                        )?.iter().map(|m| m.wire_name.clone()).collect();
                        
                        // Build datetime column info for conversion
                        let mut datetime_columns = std::collections::HashMap::new();
                        
                        // Try to extract table name from query for schema lookup (INSERT/UPDATE/DELETE)
                        let table_name = DML_TABLE_REGEX.as_ref()
                            .ok()
                            .and_then(|regex| regex.captures(query))
                            .map(|captures| captures[1].to_string());
                        
                        // Look up column types for datetime conversion
                        if let Some(ref table) = table_name {
                            for (i, column_name) in column_names.iter().enumerate() {
                                // Handle table-prefixed columns like "users.created_at" -> "created_at"
                                let base_column_name = if column_name.contains('.') {
                                    column_name.split('.').next_back().unwrap_or(column_name)
                                } else {
                                    column_name
                                };
                                
                                // Look up schema type
                                let mut schema_stmt = conn.prepare(
                                    "SELECT pg_type FROM __pgsqlite_schema WHERE table_name = ?1 AND column_name = ?2"
                                )?;
                                
                                if let Ok(Some(pg_type)) = schema_stmt.query_row([table, base_column_name], |row| {
                                    row.get::<_, String>(0)
                                }).optional() {
                                    if pg_type == "TIMESTAMP" || pg_type == "TIMESTAMP WITHOUT TIME ZONE" {
                                        datetime_columns.insert(i, "timestamp");
                                    } else if pg_type == "DATE" {
                                        datetime_columns.insert(i, "date");
                                    } else if pg_type == "TIME" || pg_type == "TIME WITHOUT TIME ZONE" {
                                        datetime_columns.insert(i, "time");
                                    }
                                }
                            }
                        }
                        
                        let mut rows = Vec::new();
                        let mut prepared_stmt = stmt.query(rusqlite::params_from_iter(params.iter()))?;
                        let mut changes = 0;
                        
                        while let Some(row) = prepared_stmt.next()? {
                            let mut row_data = Vec::with_capacity(column_count);
                            for i in 0..column_count {
                                let value: Option<Vec<u8>> = match row.get_ref(i)? {
                                    rusqlite::types::ValueRef::Null => None,
                                    rusqlite::types::ValueRef::Integer(int_value) => {
                                        // Check if this column needs datetime conversion
                                        if let Some(datetime_type) = datetime_columns.get(&i) {
                                            match *datetime_type {
                                                "timestamp" => {
                                                    let formatted = crate::types::datetime_utils::format_microseconds_to_timestamp(int_value);
                                                    Some(formatted.into_bytes())
                                                }
                                                "date" => {
                                                    let formatted = crate::types::datetime_utils::format_days_to_date(int_value);
                                                    Some(formatted.into_bytes())
                                                }
                                                "time" => {
                                                    let formatted = crate::types::datetime_utils::format_microseconds_to_time(int_value);
                                                    Some(formatted.into_bytes())
                                                }
                                                _ => Some(int_value.to_string().into_bytes()),
                                            }
                                        } else {
                                            Some(int_value.to_string().into_bytes())
                                        }
                                    }
                                    rusqlite::types::ValueRef::Real(f) => Some(f.to_string().into_bytes()),
                                    rusqlite::types::ValueRef::Text(s) => Some(s.to_vec()),
                                    rusqlite::types::ValueRef::Blob(b) => Some(b.to_vec()),
                                };
                                row_data.push(value);
                            }
                            rows.push(row_data);
                            changes += 1;
                        }
                        
                        Ok(DbResponse {
                            columns: column_names,
                            rows,
                            rows_affected: changes,
                        })
                    } else {
                        // Regular DML without RETURNING
                        let changes = stmt.execute(rusqlite::params_from_iter(params.iter()))?;
                        
                        Ok(DbResponse {
                            columns: vec![],
                            rows: vec![],
                            rows_affected: changes,
                        })
                    }
                }
                _ => {
                    // Unsupported query type, fall back
                    return Ok(None);
                }
            };
            
            Ok(Some(response?))
        })?;
        
        // After a successful DML operation, check if we need to trigger WAL refresh
        // This is needed for autocommit mode where no explicit COMMIT is sent
        if let Some(ref response) = result
            && query_type != QueryType::Select && response.rows_affected > 0 {
                // Check if we're in autocommit mode
                let is_autocommit = self.connection_manager.execute_with_session(session_id, |conn| {
                    let autocommit = conn.is_autocommit();
                    Ok(autocommit)
                })?;
                
                if is_autocommit {
                    debug!("DML operation completed in autocommit mode, triggering WAL refresh for session {}", session_id);
                    self.connection_manager.refresh_all_other_connections(session_id)?;
                }
            }
        
        Ok(result)
    }
    
    /// Query with statement pool and parameters
    pub async fn query_with_statement_pool_params(
        &self,
        query: &str,
        params: &[Option<Vec<u8>>],
        session_id: &Uuid,
    ) -> Result<DbResponse, PgSqliteError> {
        // Forward to execute_with_params
        self.execute_with_params(query, params, session_id).await
    }
    
    /// Execute with statement pool and parameters
    pub async fn execute_with_statement_pool_params(
        &self,
        query: &str,
        params: &[Option<Vec<u8>>],
        session_id: &Uuid,
    ) -> Result<DbResponse, PgSqliteError> {
        // Forward to execute_with_params
        self.execute_with_params(query, params, session_id).await
    }
    
    // Execute a closure with access to the session's connection
    pub async fn with_session_connection<F, R>(
        &self,
        session_id: &Uuid,
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&rusqlite::Connection) -> Result<R, rusqlite::Error>
    {
        self.connection_manager.execute_with_session(session_id, f)
    }
    
    pub async fn with_session_connection_mut<F, R>(
        &self,
        session_id: &Uuid,
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, rusqlite::Error>
    {
        self.connection_manager.execute_with_session_mut(session_id, f)
    }
    
    /// Execute with a cached connection (fast path - no HashMap lookup)
    pub async fn with_cached_connection<F, R>(
        &self,
        cached_conn: &Arc<parking_lot::Mutex<rusqlite::Connection>>,
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&rusqlite::Connection) -> Result<R, rusqlite::Error>
    {
        self.connection_manager.execute_with_cached_connection(cached_conn, f)
    }
    
    /// Execute with a mutable cached connection (fast path - no HashMap lookup)
    pub async fn with_cached_connection_mut<F, R>(
        &self,
        cached_conn: &Arc<parking_lot::Mutex<rusqlite::Connection>>,
        f: F
    ) -> Result<R, PgSqliteError>
    where
        F: FnOnce(&mut rusqlite::Connection) -> Result<R, rusqlite::Error>
    {
        self.connection_manager.execute_with_cached_connection_mut(cached_conn, f)
    }
    
    /// Get the connection manager for caching purposes
    pub fn connection_manager(&self) -> &Arc<ConnectionManager> {
        &self.connection_manager
    }
    
    // Compatibility methods for existing code
    pub fn get_schema_cache(&self) -> &Arc<SchemaCache> {
        &self.schema_cache
    }

    pub fn get_table_schema_cache(
        &self,
    ) -> &Arc<parking_lot::RwLock<std::collections::HashMap<String, TableSchemaInfo>>> {
        &self.table_schema_cache
    }

    pub fn invalidate_table_schema_cache(&self, table_name: &str) {
        self.table_schema_cache.write().remove(table_name);
        self.query_cache.invalidate_table(table_name);
        self.parameter_cache.clear();
        self.row_description_cache.clear();
        self.catalog_cols_cache.lock().clear();
        self.numeric_validator.invalidate_cache(table_name);
        debug!("Invalidated schema cache for table: {}", table_name);
    }

    pub fn invalidate_all_table_schema_cache(&self) {
        self.table_schema_cache.write().clear();
        self.query_cache.clear();
        self.parameter_cache.clear();
        self.row_description_cache.clear();
        self.catalog_cols_cache.lock().clear();
        self.numeric_validator.clear_cache();
        debug!("Invalidated all schema cache");
    }

    pub fn get_parameter_cache(&self) -> &Arc<ParameterTypeCache> {
        &self.parameter_cache
    }

    pub fn get_query_cache(&self) -> &Arc<QueryCache> {
        &self.query_cache
    }

    pub fn get_row_description_cache(&self) -> &Arc<RowDescriptionCache> {
        &self.row_description_cache
    }

    pub fn get_catalog_cols_cache(
        &self,
    ) -> &Arc<parking_lot::Mutex<std::collections::HashMap<String, Vec<String>>>> {
        &self.catalog_cols_cache
    }

    pub fn get_string_validator(&self) -> &Arc<StringConstraintValidator> {
        &self.string_validator
    }

    pub fn get_numeric_validator(&self) -> &Arc<NumericValidator> {
        &self.numeric_validator
    }

    pub fn get_statement_cache_optimizer(&self) -> &Arc<StatementCacheOptimizer> {
        &self.statement_cache_optimizer
    }
    
    /// Handle SQLAlchemy table existence check query
    /// This optimizes the complex JOIN query by doing a simple table lookup
    async fn handle_table_existence_query(&self, query: &str, session_id: &Uuid) -> Result<DbResponse, PgSqliteError> {
        // Extract table name from the query
        // Look for patterns like "relname = 'table_name'" or "relname = $1"
        let table_name = if let Some(captures) = RELNAME_REGEX.as_ref()
            .ok()
            .and_then(|regex| regex.captures(query)) {
            captures[1].to_string()
        } else {
            // For parameterized queries, we need to look at the actual parameters
            // For now, return empty result to indicate table doesn't exist
            // This will cause SQLAlchemy to proceed with CREATE TABLE
            return Ok(DbResponse {
                columns: vec!["relname".to_string()],
                rows: vec![],
                rows_affected: 0,
            });
        };
        
        debug!("Checking table existence for: {}", table_name);
        
        // Simple table existence check
        let existence_query = "SELECT name FROM sqlite_master WHERE type IN ('table', 'view') AND name = ? AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '__pgsqlite_%'";
        
        self.connection_manager.execute_with_session(session_id, |conn| {
            let mut stmt = conn.prepare(existence_query)?;
            let rows: Result<Vec<_>, _> = stmt.query_map([&table_name], |row| {
                let name: String = row.get(0)?;
                Ok(vec![Some(name.into_bytes())])
            })?.collect();
            
            Ok(DbResponse {
                columns: vec!["relname".to_string()],
                rows: rows?,
                rows_affected: 0,
            })
        })
    }

    /// Store CREATE TABLE metadata including type mappings and numeric constraints
    fn store_create_table_metadata(
        &self,
        conn: &rusqlite::Connection,
        table_name: &str,
        type_mappings: &std::collections::HashMap<String, crate::metadata::TypeMapping>
    ) -> Result<(), rusqlite::Error> {
        debug!("Storing CREATE TABLE metadata: {} type mappings found", type_mappings.len());

        // Initialize the metadata table if it doesn't exist
        let init_query = "CREATE TABLE IF NOT EXISTS __pgsqlite_schema (
            table_name TEXT NOT NULL,
            column_name TEXT NOT NULL,
            pg_type TEXT NOT NULL,
            sqlite_type TEXT NOT NULL,
            PRIMARY KEY (table_name, column_name)
        )";

        conn.execute(init_query, [])?;

        // Initialize numeric constraints table if it doesn't exist
        let init_numeric_query = "CREATE TABLE IF NOT EXISTS __pgsqlite_numeric_constraints (
            table_name TEXT NOT NULL,
            column_name TEXT NOT NULL,
            precision INTEGER NOT NULL,
            scale INTEGER NOT NULL,
            PRIMARY KEY (table_name, column_name)
        )";

        conn.execute(init_numeric_query, [])?;

        // Store each type mapping
        for (full_column, type_mapping) in type_mappings {
            // Split table.column format
            let parts: Vec<&str> = full_column.split('.').collect();
            if parts.len() == 2 && parts[0] == table_name {
                let insert_query = format!(
                    "INSERT OR REPLACE INTO __pgsqlite_schema (table_name, column_name, pg_type, sqlite_type) VALUES ('{}', '{}', '{}', '{}')",
                    table_name, parts[1], type_mapping.pg_type, type_mapping.sqlite_type
                );

                if let Err(e) = conn.execute(&insert_query, []) {
                    debug!("Failed to store metadata for {}.{}: {}", table_name, parts[1], e);
                } else {
                    debug!("Stored metadata: {}.{} -> {} ({})", table_name, parts[1], type_mapping.pg_type, type_mapping.sqlite_type);
                }

                // Store numeric constraints if present
                debug!("Checking for numeric constraints: pg_type={}, modifier={:?}", type_mapping.pg_type, type_mapping.type_modifier);
                if let Some(modifier) = type_mapping.type_modifier {
                    // Extract base type without parameters
                    let base_type = if let Some(paren_pos) = type_mapping.pg_type.find('(') {
                        type_mapping.pg_type[..paren_pos].trim()
                    } else {
                        &type_mapping.pg_type
                    };
                    let pg_type_lower = base_type.to_lowercase();

                    if pg_type_lower == "numeric" || pg_type_lower == "decimal" {
                        // Decode precision and scale from modifier
                        let tmp_typmod = modifier - 4; // Remove VARHDRSZ
                        let precision = (tmp_typmod >> 16) & 0xFFFF;
                        let scale = tmp_typmod & 0xFFFF;

                        let constraint_query = format!(
                            "INSERT OR REPLACE INTO __pgsqlite_numeric_constraints (table_name, column_name, precision, scale) VALUES ('{}', '{}', {}, {})",
                            table_name, parts[1], precision, scale
                        );

                        if let Err(e) = conn.execute(&constraint_query, []) {
                            debug!("Failed to store numeric constraint for {}.{}: {}", table_name, parts[1], e);
                        } else {
                            debug!("Stored numeric constraint: {}.{} precision={} scale={}", table_name, parts[1], precision, scale);
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Rewrite information_schema queries to use real SQLite views
    fn rewrite_information_schema_query(&self, query: &str) -> String {
        crate::translator::SchemaPrefixTranslator::rewrite_information_schema_views(query)
    }
}

/// Helper function to extract table name from INSERT query
pub fn extract_insert_table_name(query: &str) -> Option<String> {
    // Simple regex-free parsing for performance - use case-insensitive search
    let into_pos = query.as_bytes().windows(6)
        .position(|window| window.eq_ignore_ascii_case(b" INTO "))?;
    let after_into = &query[into_pos + 6..].trim();
    // Find the table name (ends at space or opening parenthesis)
    let end = after_into.find(' ').or_else(|| after_into.find('(')).unwrap_or(after_into.len());
    let table_name = after_into[..end].trim();
    if !table_name.is_empty() {
        return Some(table_name.to_string());
    }
    None
}

/// Rewrite query to handle DECIMAL types if needed
pub fn rewrite_query_for_decimal(query: &str, conn: &rusqlite::Connection) -> Result<String, rusqlite::Error> {
    use sqlparser::parser::Parser;
    use sqlparser::dialect::PostgreSqlDialect;
    
    // Parse the SQL statement (keep JSON path placeholders for now)
    let dialect = PostgreSqlDialect {};
    let mut statements = Parser::parse_sql(&dialect, query)
        .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    
    if statements.is_empty() {
        return Ok(query.to_string());
    }
    
    // Rewrite the first statement for decimal handling
    let mut rewriter = crate::rewriter::DecimalQueryRewriter::new(conn);
    if let Err(e) = rewriter.rewrite_statement(&mut statements[0]) {
        // If rewriting fails, log and return original query
        tracing::warn!("Failed to rewrite query for decimal: {}", e);
        return Ok(query.to_string());
    }
    
    let rewritten = statements[0].to_string();
    tracing::debug!("Decimal rewriter output: {}", rewritten);
    Ok(rewritten)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sql_security_validation() {
        let db_path = "/tmp/test_security.db";
        let _ = std::fs::remove_file(db_path); // Clean up
        let handler = DbHandler::new(db_path).unwrap();

        // Test legitimate queries should pass
        assert!(handler.validate_sql_security("SELECT * FROM users WHERE id = 1").is_ok());
        assert!(handler.validate_sql_security("INSERT INTO users (name) VALUES (\"test\")").is_ok());

        // Test multi-statement query should fail
        let multi_statement = "SELECT 1; SELECT 2; SELECT 3; SELECT 4";
        assert!(handler.validate_sql_security(&multi_statement).is_err());
    }

    #[test]
    fn test_sql_injection_patterns() {
        let db_path = "/tmp/test_injection.db";
        let _ = std::fs::remove_file(db_path); // Clean up
        let handler = DbHandler::new(db_path).unwrap();

        // Test common SQL injection patterns should be rejected
        let injection_attempts = [
            "SELECT * FROM users WHERE id = 1 OR 1=1",
            "SELECT * FROM users\"; DROP TABLE users; --",
            "SELECT * FROM users WHERE name = \"test\" OR \"1\"=\"1\"",
            "EXEC(\"DROP TABLE users\")",
            "SELECT * FROM users WHERE id = 1 AND 1=1",
        ];

        for injection in &injection_attempts {
            let result = handler.validate_sql_security(injection);
            assert!(result.is_err(), "Should reject injection: {}", injection);
        }
    }

    #[test]
    fn test_sql_injection_resistance_edge_cases() {
        let db_path = "/tmp/test_edge_cases.db";
        let _ = std::fs::remove_file(db_path); // Clean up
        let handler = DbHandler::new(db_path).unwrap();

        // Test edge cases that should still work
        assert!(handler.validate_sql_security("SELECT \"OR 1=1\" AS text").is_ok()); // In string literal

        // Test legitimate UNION queries should work (when not excessive)
        assert!(handler.validate_sql_security("SELECT a FROM t1 UNION SELECT b FROM t2").is_ok());

        // Test string escaping
        assert!(handler.validate_sql_security("SELECT \"it\\\"s fine\" FROM users").is_ok());
    }
}
