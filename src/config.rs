use clap::Parser;
use std::env;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Parser, Debug, Clone)]
#[command(name = "pgsqlite")]
#[command(about = concat!("pgsqlite v", env!("CARGO_PKG_VERSION"), " - 🐘 PostgreSQL + 🪶 SQLite = ♥\nPostgreSQL wire protocol server on top of SQLite"), long_about = None)]
#[command(version)]
pub struct Config {
    // Basic configuration
    #[arg(short, long, default_value = "5432", env = "PGSQLITE_PORT")]
    pub port: u16,

    #[arg(short, long, default_value = "sqlite.db", env = "PGSQLITE_DATABASE")]
    pub database: String,

    #[arg(long, env = "PGSQLITE_DATABASES", value_delimiter = ',', help = "Multiple databases as name=path pairs (comma separated, e.g. --databases a=/x/a.sdb,b=/y/b.sdb). Overrides --database.")]
    pub databases: Vec<String>,

    #[arg(long, default_value = "127.0.0.1", env = "PGSQLITE_BIND_ADDRESS", help = "TCP bind address (default 127.0.0.1, use 0.0.0.0 to expose on all interfaces)")]
    pub bind_address: String,

    #[arg(long, default_value = "info", env = "PGSQLITE_LOG_LEVEL")]
    pub log_level: String,

    #[arg(long, env = "PGSQLITE_IN_MEMORY", help = "Use in-memory SQLite database (for testing/benchmarking only)")]
    pub in_memory: bool,

    #[arg(long, default_value = "/tmp", env = "PGSQLITE_SOCKET_DIR", help = "Directory for Unix domain socket")]
    pub socket_dir: String,

    #[arg(long, env = "PGSQLITE_NO_TCP", help = "Disable TCP listener and use only Unix socket")]
    pub no_tcp: bool,

    #[arg(long, env = "PGSQLITE_HIDE_INTERNAL_TABLES", help = "Hide pgsqlite's internal objects from client sqlite_master queries")]
    pub hide_internal_tables: bool,

    // Connection pool configuration
    #[arg(long, env = "PGSQLITE_USE_POOLING", help = "Enable connection pooling with read/write separation")]
    pub use_pooling: bool,

    #[arg(long, default_value = "100", env = "PGSQLITE_MAX_CONNECTIONS", help = "Maximum number of concurrent connections allowed")]
    pub max_connections: usize,

    #[arg(long, default_value = "8", env = "PGSQLITE_POOL_SIZE", help = "Number of connections in the read-only connection pool")]
    pub pool_size: usize,

    #[arg(long, default_value = "30", env = "PGSQLITE_POOL_CONNECTION_TIMEOUT_SECONDS", help = "Timeout for getting a connection from the pool")]
    pub pool_connection_timeout_seconds: u64,

    #[arg(long, default_value = "300", env = "PGSQLITE_POOL_IDLE_TIMEOUT_SECONDS", help = "Timeout for idle connections in the pool")]
    pub pool_idle_timeout_seconds: u64,

    #[arg(long, default_value = "60", env = "PGSQLITE_POOL_HEALTH_CHECK_INTERVAL_SECONDS", help = "Interval for connection health checks")]
    pub pool_health_check_interval_seconds: u64,

    #[arg(long, default_value = "3", env = "PGSQLITE_POOL_MAX_RETRIES", help = "Maximum number of retries for failed connections")]
    pub pool_max_retries: usize,

    // Cache configuration
    #[arg(long, default_value = "1000", env = "PGSQLITE_ROW_DESC_CACHE_SIZE", help = "Maximum number of RowDescription entries to cache")]
    pub row_desc_cache_size: usize,

    #[arg(long, default_value = "10", env = "PGSQLITE_ROW_DESC_CACHE_TTL_MINUTES", help = "TTL for RowDescription cache entries in minutes")]
    pub row_desc_cache_ttl: u64,

    #[arg(long, default_value = "500", env = "PGSQLITE_PARAM_CACHE_SIZE", help = "Maximum number of parameter type entries to cache")]
    pub param_cache_size: usize,

    #[arg(long, default_value = "30", env = "PGSQLITE_PARAM_CACHE_TTL_MINUTES", help = "TTL for parameter cache entries in minutes")]
    pub param_cache_ttl: u64,

    #[arg(long, default_value = "1000", env = "PGSQLITE_QUERY_CACHE_SIZE", help = "Maximum number of query plan entries to cache")]
    pub query_cache_size: usize,

    #[arg(long, default_value = "600", env = "PGSQLITE_QUERY_CACHE_TTL", help = "TTL for query cache entries in seconds")]
    pub query_cache_ttl: u64,

    #[arg(long, default_value = "300", env = "PGSQLITE_EXECUTION_CACHE_TTL", help = "TTL for execution metadata cache in seconds")]
    pub execution_cache_ttl: u64,

    #[arg(long, default_value = "100", env = "PGSQLITE_RESULT_CACHE_SIZE", help = "Maximum number of result set entries to cache")]
    pub result_cache_size: usize,

    #[arg(long, default_value = "60", env = "PGSQLITE_RESULT_CACHE_TTL", help = "TTL for result cache entries in seconds")]
    pub result_cache_ttl: u64,

    #[arg(long, default_value = "100", env = "PGSQLITE_STATEMENT_POOL_SIZE", help = "Maximum number of prepared statements to cache")]
    pub statement_pool_size: usize,

    #[arg(long, default_value = "300", env = "PGSQLITE_CACHE_METRICS_INTERVAL", help = "Interval for logging cache metrics in seconds")]
    pub cache_metrics_interval: u64,

    #[arg(long, default_value = "300", env = "PGSQLITE_SCHEMA_CACHE_TTL", help = "TTL for schema cache entries in seconds")]
    pub schema_cache_ttl: u64,

    // Buffer pool configuration
    #[arg(long, env = "PGSQLITE_BUFFER_MONITORING", help = "Enable buffer pool monitoring and statistics")]
    pub buffer_monitoring: bool,

    #[arg(long, default_value = "50", env = "PGSQLITE_BUFFER_POOL_SIZE", help = "Maximum number of buffers to keep in the pool")]
    pub buffer_pool_size: usize,

    #[arg(long, default_value = "4096", env = "PGSQLITE_BUFFER_INITIAL_CAPACITY", help = "Initial capacity for new buffers in bytes")]
    pub buffer_initial_capacity: usize,

    #[arg(long, default_value = "65536", env = "PGSQLITE_BUFFER_MAX_CAPACITY", help = "Maximum capacity a buffer can grow to before being discarded")]
    pub buffer_max_capacity: usize,

    // Memory monitor configuration
    #[arg(long, env = "PGSQLITE_AUTO_CLEANUP", help = "Enable automatic memory pressure response")]
    pub auto_cleanup: bool,

    #[arg(long, env = "PGSQLITE_MEMORY_MONITORING", help = "Enable detailed memory monitoring")]
    pub memory_monitoring: bool,

    #[arg(long, default_value = "67108864", env = "PGSQLITE_MEMORY_THRESHOLD", help = "Memory threshold in bytes before triggering cleanup (default: 64MB)")]
    pub memory_threshold: usize,

    #[arg(long, default_value = "134217728", env = "PGSQLITE_HIGH_MEMORY_THRESHOLD", help = "High memory threshold for aggressive cleanup (default: 128MB)")]
    pub high_memory_threshold: usize,

    #[arg(long, default_value = "10", env = "PGSQLITE_MEMORY_CHECK_INTERVAL", help = "Interval for memory usage checks in seconds")]
    pub memory_check_interval: u64,

    // Memory mapping configuration
    #[arg(long, env = "PGSQLITE_ENABLE_MMAP", help = "Enable memory mapping optimization for large values")]
    pub enable_mmap: bool,

    #[arg(long, default_value = "65536", env = "PGSQLITE_MMAP_MIN_SIZE", help = "Minimum size in bytes to use memory mapping (default: 64KB)")]
    pub mmap_min_size: usize,

    #[arg(long, default_value = "1048576", env = "PGSQLITE_MMAP_MAX_MEMORY", help = "Maximum size for in-memory values before using temp files (default: 1MB)")]
    pub mmap_max_memory: usize,

    #[arg(long, env = "PGSQLITE_TEMP_DIR", help = "Directory for temporary files used by memory mapping")]
    pub temp_dir: Option<String>,

    // SQLite PRAGMA settings
    #[arg(long, default_value = "WAL", env = "PGSQLITE_JOURNAL_MODE", help = "SQLite journal mode (WAL, DELETE, TRUNCATE, etc.)")]
    pub pragma_journal_mode: String,

    #[arg(long, default_value = "NORMAL", env = "PGSQLITE_SYNCHRONOUS", help = "SQLite synchronous mode (NORMAL, FULL, OFF)")]
    pub pragma_synchronous: String,

    #[arg(long, default_value = "-64000", env = "PGSQLITE_CACHE_SIZE", help = "SQLite page cache size in KB (negative for KB, positive for pages)")]
    pub pragma_cache_size: i32,

    #[arg(long, default_value = "268435456", env = "PGSQLITE_MMAP_SIZE", help = "SQLite memory-mapped I/O size in bytes")]
    pub pragma_mmap_size: u64,

    // SSL/TLS configuration
    #[arg(long, env = "PGSQLITE_SSL", help = "Enable SSL/TLS support")]
    pub ssl: bool,

    #[arg(long, env = "PGSQLITE_SSL_CERT", help = "Path to SSL certificate file")]
    pub ssl_cert: Option<String>,

    #[arg(long, env = "PGSQLITE_SSL_KEY", help = "Path to SSL private key file")]
    pub ssl_key: Option<String>,

    #[arg(long, env = "PGSQLITE_SSL_CA", help = "Path to CA certificate file")]
    pub ssl_ca: Option<String>,

    #[arg(long, env = "PGSQLITE_SSL_EPHEMERAL", help = "Generate ephemeral SSL certificates on startup")]
    pub ssl_ephemeral: bool,

    // Migration configuration
    #[arg(long, help = "Run pending database migrations and exit")]
    pub migrate: bool,
}

/// SQLite database name used for `--in-memory` mode.
pub const IN_MEMORY_DB_NAME: &str = "pgsqlite_mem";

/// Build the URI for an in-memory SQLite database.
///
/// A bare `:memory:` gives every connection its *own* private database, so migrations
/// run on one connection are invisible to the connections opened later for each client
/// session. The shared-cache URI form makes every connection in the process address one
/// database. This lives here rather than inline at the call site so tests can pin the
/// format instead of duplicating the literal.
pub fn in_memory_db_uri(name: &str) -> String {
    format!("file:{name}?mode=memory&cache=shared")
}

impl Config {
    /// Resolve the database path this configuration should open.
    pub fn resolve_db_path(&self) -> String {
        if self.in_memory {
            in_memory_db_uri(IN_MEMORY_DB_NAME)
        } else {
            self.database.clone()
        }
    }

    /// Derive a PostgreSQL database name from a SQLite file path.
    /// `/home/x/sdbs/grow_award.sdb` -> `grow_award`, `sqlite.db` -> `sqlite`.
    pub fn db_name_from_path(path: &str) -> String {
        std::path::Path::new(path)
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "main".to_string())
    }

    /// Build the ordered list of (database_name, sqlite_path) pairs this server serves.
    ///
    /// - `--in-memory`: single in-memory database named `main`.
    /// - `--databases a=/x/a.sdb,b=/y/b.sdb`: multi-database mode; each entry may
    ///   also be a bare path (name derived from the file stem).
    /// - otherwise: single `--database` path, still named `main` for backward
    ///   compatibility (single-db mode does not validate the StartupMessage
    ///   database name).
    pub fn database_registry(&self) -> Vec<(String, String)> {
        if self.in_memory {
            return vec![("main".to_string(), self.resolve_db_path())];
        }
        if !self.databases.is_empty() {
            self.databases
                .iter()
                .map(|entry| {
                    if let Some((n, p)) = entry.split_once('=') {
                        (n.trim().to_string(), p.trim().to_string())
                    } else {
                        let p = entry.trim().to_string();
                        (Self::db_name_from_path(&p), p)
                    }
                })
                .collect()
        } else {
            vec![("main".to_string(), self.database.clone())]
        }
    }

    /// Whether this process is a cargo test harness rather than the pgsqlite binary.
    fn is_test_harness_process() -> bool {
        if cfg!(test) {
            return true;
        }
        let Some(argv0) = env::args_os().next() else {
            return false;
        };
        let path = std::path::Path::new(&argv0);
        let name = path.file_name().and_then(|name| name.to_str()).unwrap_or("");
        if name == "pgsqlite" || name == "pgsqlite.exe" {
            return false;
        }
        let in_test_dir = path.components().any(|component| {
            matches!(component.as_os_str().to_str(), Some("deps" | "build"))
        });
        let hash_suffix = name.rsplit_once('-').is_some_and(|(_, suffix)| {
            suffix.len() >= 8 && suffix.chars().all(|c| c.is_ascii_hexdigit())
        });
        in_test_dir || hash_suffix
    }

    fn parse_process_args() -> Self {
        let args: Vec<_> = env::args_os().collect();
        match Self::try_parse_from(args) {
            Ok(config) => config,
            Err(_) if Self::is_test_harness_process() => Self::parse_from(["pgsqlite"]),
            Err(err) => err.exit(),
        }
    }

    /// Get a configuration instance with all values resolved from CLI args and environment variables
    pub fn load() -> Self {
        let config = Self::parse_process_args();
        
        // Validate SSL configuration
        if config.ssl && config.no_tcp {
            eprintln!("Error: SSL cannot be enabled when TCP is disabled (Unix sockets don't support SSL)");
            std::process::exit(1);
        }
        
        config
    }

    /// Get the cache metrics interval as Duration
    pub fn cache_metrics_interval_duration(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.cache_metrics_interval)
    }

    /// Get the memory check interval as Duration
    pub fn memory_check_interval_duration(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.memory_check_interval)
    }

    /// Get the row description cache TTL as Duration
    pub fn row_desc_cache_ttl_duration(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.row_desc_cache_ttl * 60)
    }

    /// Get the parameter cache TTL as Duration
    pub fn param_cache_ttl_duration(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.param_cache_ttl * 60)
    }

    /// Get the query cache TTL as Duration
    pub fn query_cache_ttl_duration(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.query_cache_ttl)
    }

    /// Get the result cache TTL as Duration
    pub fn result_cache_ttl_duration(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.result_cache_ttl)
    }

    /// Get the schema cache TTL as Duration
    pub fn schema_cache_ttl_duration(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.schema_cache_ttl)
    }

    /// Get the temp directory, defaulting to system temp if not specified
    pub fn get_temp_dir(&self) -> String {
        self.temp_dir.clone().unwrap_or_else(|| {
            env::temp_dir().to_string_lossy().to_string()
        })
    }
}

// Global configuration instance
lazy_static::lazy_static! {
    pub static ref CONFIG: Config = Config::load();
}

/// Process-global mirror of `Config::hide_internal_tables`, set once at startup.
///
/// The wire-protocol hooks read this instead of `CONFIG` because dereferencing
/// `CONFIG` calls `Config::parse()` on the current process argv, which aborts
/// any test binary invoked with harness arguments such as `--nocapture`.
static HIDE_INTERNAL_TABLES: AtomicBool = AtomicBool::new(false);

/// Set the global "hide internal tables" toggle. Called once from `main`.
pub fn set_hide_internal_tables(enabled: bool) {
    HIDE_INTERNAL_TABLES.store(enabled, Ordering::Relaxed);
}

/// Whether client `sqlite_master` queries should have `__pgsqlite_*` objects filtered out.
pub fn hide_internal_tables() -> bool {
    HIDE_INTERNAL_TABLES.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_ignores_test_harness_args() {
        let config = Config::load();
        assert!(config.port > 0);
        assert!(!config.database.is_empty());
    }

    #[test]
    fn hide_internal_tables_defaults_off_and_is_settable() {
        // Note: this test must never touch CONFIG — Config::parse() would run
        // against the test binary's argv and abort the process.
        assert!(!hide_internal_tables());
        set_hide_internal_tables(true);
        assert!(hide_internal_tables());
        set_hide_internal_tables(false);
        assert!(!hide_internal_tables());
    }
}