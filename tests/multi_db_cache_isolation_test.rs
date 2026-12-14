use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use pgsqlite::cache::{CachedParameterInfo, CachedQuery, RowDescriptionKey};
use pgsqlite::config::Config;
use pgsqlite::query::executor::TableSchemaInfo;
use pgsqlite::session::DbHandler;
use tempfile::TempDir;

const BOOL_OID: i32 = 16;
const TEXT_OID: i32 = 25;

struct MultiDbServer {
    _tmp: TempDir,
    child: Child,
    port: u16,
}

impl MultiDbServer {
    fn start() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let db_a = tmp.path().join("a.db");
        let db_b = tmp.path().join("b.db");
        let databases_arg = format!("a={},b={}", db_a.display(), db_b.display());
        let port = free_port();

        let child = Command::new(env!("CARGO_BIN_EXE_pgsqlite"))
            .args([
                "--port",
                &port.to_string(),
                "--databases",
                &databases_arg,
                "--socket-dir",
                tmp.path().to_str().unwrap(),
                "--log-level",
                "error",
            ])
            .env_remove("PGSQLITE_DATABASE")
            .env_remove("PGSQLITE_DATABASES")
            .env_remove("PGSQLITE_IN_MEMORY")
            .env_remove("PGSQLITE_USE_POOLING")
            .env_remove("PGSQLITE_SSL")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();

        let mut server = Self {
            _tmp: tmp,
            child,
            port,
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = server.child.try_wait().unwrap() {
                panic!("pgsqlite exited before accepting connections: {status}");
            }
            match PgConn::connect(server.port, "a") {
                Ok(_) => return server,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("pgsqlite did not become ready: {e}"),
            }
        }
    }

    fn connect(&self, database: &str) -> PgConn {
        PgConn::connect(self.port, database).unwrap()
    }
}

impl Drop for MultiDbServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

#[derive(Debug)]
struct Msg {
    kind: u8,
    payload: Vec<u8>,
}

struct PgConn {
    stream: TcpStream,
}

impl PgConn {
    fn connect(port: u16, database: &str) -> std::io::Result<Self> {
        let mut stream = TcpStream::connect(("127.0.0.1", port))?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;

        let mut params = Vec::new();
        params.extend_from_slice(b"user\0test\0database\0");
        params.extend_from_slice(database.as_bytes());
        params.extend_from_slice(b"\0\0");

        let len = 4 + 4 + params.len();
        stream.write_all(&(len as u32).to_be_bytes())?;
        stream.write_all(&196608u32.to_be_bytes())?;
        stream.write_all(&params)?;

        let mut conn = Self { stream };
        let messages = conn.read_until_ready()?;
        assert_eq!(ready_status(&messages), Some(b'I'));
        Ok(conn)
    }

    fn send(&mut self, kind: u8, payload: &[u8]) {
        self.stream.write_all(&[kind]).unwrap();
        self.stream
            .write_all(&((payload.len() + 4) as u32).to_be_bytes())
            .unwrap();
        self.stream.write_all(payload).unwrap();
        self.stream.flush().unwrap();
    }

    fn query(&mut self, sql: &str) -> Vec<Msg> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.send(b'Q', &payload);
        self.read_until_ready().unwrap()
    }

    fn parse_and_describe_statement(&mut self, name: &str, sql: &str) -> Vec<Msg> {
        let mut parse = cstr(name);
        parse.extend_from_slice(&cstr(sql));
        parse.extend_from_slice(&0u16.to_be_bytes());
        self.send(b'P', &parse);

        let mut describe = vec![b'S'];
        describe.extend_from_slice(&cstr(name));
        self.send(b'D', &describe);

        self.send(b'S', &[]);
        self.read_until_ready().unwrap()
    }

    fn execute_extended(&mut self, sql: &str) -> Vec<Msg> {
        let mut parse = cstr("");
        parse.extend_from_slice(&cstr(sql));
        parse.extend_from_slice(&0u16.to_be_bytes());
        self.send(b'P', &parse);

        let mut bind = cstr("");
        bind.extend_from_slice(&cstr(""));
        bind.extend_from_slice(&0u16.to_be_bytes());
        bind.extend_from_slice(&0u16.to_be_bytes());
        bind.extend_from_slice(&0u16.to_be_bytes());
        self.send(b'B', &bind);

        let mut describe = vec![b'P'];
        describe.extend_from_slice(&cstr(""));
        self.send(b'D', &describe);

        let mut execute = cstr("");
        execute.extend_from_slice(&0u32.to_be_bytes());
        self.send(b'E', &execute);

        self.send(b'S', &[]);
        self.read_until_ready().unwrap()
    }

    fn read_until_ready(&mut self) -> std::io::Result<Vec<Msg>> {
        let mut messages = Vec::new();
        loop {
            let msg = self.read_msg()?;
            let done = msg.kind == b'Z';
            messages.push(msg);
            if done {
                return Ok(messages);
            }
        }
    }

    fn read_msg(&mut self) -> std::io::Result<Msg> {
        let mut header = [0u8; 5];
        self.stream.read_exact(&mut header)?;
        let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
        let mut payload = vec![0u8; len - 4];
        self.stream.read_exact(&mut payload)?;
        Ok(Msg {
            kind: header[0],
            payload,
        })
    }
}

fn cstr(s: &str) -> Vec<u8> {
    let mut out = s.as_bytes().to_vec();
    out.push(0);
    out
}

fn ready_status(messages: &[Msg]) -> Option<u8> {
    messages
        .iter()
        .rev()
        .find(|m| m.kind == b'Z')
        .and_then(|m| m.payload.first().copied())
}

fn has_error(messages: &[Msg]) -> bool {
    messages.iter().any(|m| m.kind == b'E')
}

fn has_no_data(messages: &[Msg]) -> bool {
    messages.iter().any(|m| m.kind == b'n')
}

fn parse_row_description(messages: &[Msg]) -> Option<Vec<(String, i32)>> {
    let msg = messages.iter().find(|m| m.kind == b'T')?;
    let buf = &msg.payload;
    let count = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let mut pos = 2;
    let mut fields = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = buf[pos..].iter().position(|&b| b == 0).unwrap();
        let name = String::from_utf8(buf[pos..pos + nul].to_vec()).unwrap();
        pos += nul + 1;
        // table_oid (4) + column_id (2) + type_oid (4) + type_size (2) + type_modifier (4) + format (2)
        let type_oid = i32::from_be_bytes([
            buf[pos + 6],
            buf[pos + 7],
            buf[pos + 8],
            buf[pos + 9],
        ]);
        pos += 18;
        fields.push((name, type_oid));
    }
    Some(fields)
}

fn parse_data_rows(messages: &[Msg]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for msg in messages.iter().filter(|m| m.kind == b'D') {
        let buf = &msg.payload;
        let count = u16::from_be_bytes([buf[0], buf[1]]) as usize;
        let mut pos = 2;
        let mut row = Vec::with_capacity(count);
        for _ in 0..count {
            let len = i32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let len = len as usize;
                let val = String::from_utf8(buf[pos..pos + len].to_vec()).unwrap();
                pos += len;
                row.push(Some(val));
            }
        }
        rows.push(row);
    }
    rows
}

fn parse_parameter_description(messages: &[Msg]) -> Option<Vec<i32>> {
    let msg = messages.iter().find(|m| m.kind == b't')?;
    let buf = &msg.payload;
    let count = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    let mut oids = Vec::with_capacity(count);
    for i in 0..count {
        let base = 2 + i * 4;
        oids.push(i32::from_be_bytes([
            buf[base],
            buf[base + 1],
            buf[base + 2],
            buf[base + 3],
        ]));
    }
    Some(oids)
}

#[test]
fn simple_query_and_parse_describe_isolate_metadata_across_databases() {
    let server = MultiDbServer::start();

    let mut conn_a = server.connect("a");
    let mut conn_b = server.connect("b");

    // Create both tables before priming the query caches (exact issue #121 scenario)
    assert!(!has_error(&conn_a.query("CREATE TABLE items(v BOOLEAN)")));
    assert!(!has_error(&conn_a.query("INSERT INTO items(v) VALUES (true)")));

    assert!(!has_error(&conn_b.query("CREATE TABLE items(v TEXT)")));
    assert!(!has_error(&conn_b.query("INSERT INTO items(v) VALUES ('0')")));

    // Acceptance check 1: simple query A then B
    let res_a = conn_a.query("SELECT * FROM items");
    assert!(!has_error(&res_a), "database a query failed: {res_a:?}");
    assert_eq!(parse_row_description(&res_a), Some(vec![("v".to_string(), BOOL_OID)]));
    assert_eq!(parse_data_rows(&res_a), vec![vec![Some("t".to_string())]]);

    let res_b = conn_b.query("SELECT * FROM items");
    assert!(!has_error(&res_b), "database b query failed: {res_b:?}");
    assert_eq!(parse_row_description(&res_b), Some(vec![("v".to_string(), TEXT_OID)]));
    assert_eq!(parse_data_rows(&res_b), vec![vec![Some("0".to_string())]]);

    // Acceptance check 2: Parse + Describe(Statement) A then B
    let desc_a = conn_a.parse_and_describe_statement("", "SELECT * FROM items WHERE v=$1");
    assert!(!has_error(&desc_a), "database a describe failed: {desc_a:?}");
    assert_eq!(parse_parameter_description(&desc_a), Some(vec![BOOL_OID]));
    assert_eq!(parse_row_description(&desc_a), Some(vec![("v".to_string(), BOOL_OID)]));
    assert!(!has_no_data(&desc_a));

    let desc_b = conn_b.parse_and_describe_statement("", "SELECT * FROM items WHERE v=$1");
    assert!(!has_error(&desc_b), "database b describe failed: {desc_b:?}");
    assert_eq!(parse_parameter_description(&desc_b), Some(vec![TEXT_OID]));
    assert_eq!(parse_row_description(&desc_b), Some(vec![("v".to_string(), TEXT_OID)]));
    assert!(!has_no_data(&desc_b));
}

#[test]
fn complex_query_paths_isolate_row_descriptions_across_databases() {
    let server = MultiDbServer::start();
    let mut conn_a = server.connect("a");
    let mut conn_b = server.connect("b");

    assert!(!has_error(&conn_a.query("CREATE TABLE items(v BOOLEAN)")));
    assert!(!has_error(&conn_a.query("INSERT INTO items(v) VALUES (true)")));
    assert!(!has_error(&conn_b.query("CREATE TABLE items(v TEXT)")));
    assert!(!has_error(&conn_b.query("INSERT INTO items(v) VALUES ('0')")));

    let sql = "SELECT v FROM items WHERE v IS NOT NULL ORDER BY v";
    let res_a = conn_a.query(sql);
    assert_eq!(parse_row_description(&res_a), Some(vec![("v".to_string(), BOOL_OID)]));
    assert_eq!(parse_data_rows(&res_a), vec![vec![Some("t".to_string())]]);

    let res_b = conn_b.query(sql);
    assert_eq!(parse_row_description(&res_b), Some(vec![("v".to_string(), TEXT_OID)]));
    assert_eq!(parse_data_rows(&res_b), vec![vec![Some("0".to_string())]]);

    let ext_a = conn_a.execute_extended(sql);
    assert_eq!(parse_row_description(&ext_a), Some(vec![("v".to_string(), BOOL_OID)]));
    assert_eq!(parse_data_rows(&ext_a), vec![vec![Some("t".to_string())]]);

    let ext_b = conn_b.execute_extended(sql);
    assert_eq!(parse_row_description(&ext_b), Some(vec![("v".to_string(), TEXT_OID)]));
    assert_eq!(parse_data_rows(&ext_b), vec![vec![Some("0".to_string())]]);
}

#[test]
fn ddl_invalidation_in_one_database_does_not_affect_other_database() {
    let server = MultiDbServer::start();

    let mut conn_a = server.connect("a");
    let mut conn_b = server.connect("b");

    assert!(!has_error(&conn_a.query("CREATE TABLE items(v BOOLEAN)")));
    assert!(!has_error(&conn_a.query("INSERT INTO items(v) VALUES (true)")));

    assert!(!has_error(&conn_b.query("CREATE TABLE items(v TEXT)")));
    assert!(!has_error(&conn_b.query("INSERT INTO items(v) VALUES ('0')")));

    // Prime both databases
    assert_eq!(parse_data_rows(&conn_a.query("SELECT * FROM items")), vec![vec![Some("t".to_string())]]);
    assert_eq!(parse_data_rows(&conn_b.query("SELECT * FROM items")), vec![vec![Some("0".to_string())]]);

    // Drop and recreate items in database a with a different type
    assert!(!has_error(&conn_a.query("DROP TABLE items")));
    assert!(!has_error(&conn_a.query("CREATE TABLE items(v TEXT)")));
    assert!(!has_error(&conn_a.query("INSERT INTO items(v) VALUES ('hello')")));

    // Database a picks up its new schema; database b remains completely unaffected
    let res_a = conn_a.query("SELECT * FROM items");
    assert_eq!(parse_row_description(&res_a), Some(vec![("v".to_string(), TEXT_OID)]));
    assert_eq!(parse_data_rows(&res_a), vec![vec![Some("hello".to_string())]]);

    let res_b = conn_b.query("SELECT * FROM items");
    assert_eq!(parse_row_description(&res_b), Some(vec![("v".to_string(), TEXT_OID)]));
    assert_eq!(parse_data_rows(&res_b), vec![vec![Some("0".to_string())]]);
}

#[test]
fn cache_invalidation_is_strictly_scoped_per_db_handler() {
    let tmp = tempfile::tempdir().unwrap();
    let config = Config::parse_from(["pgsqlite"]);
    let db_a = DbHandler::new_with_config(tmp.path().join("a.db").to_str().unwrap(), &config).unwrap();
    let db_b = DbHandler::new_with_config(tmp.path().join("b.db").to_str().unwrap(), &config).unwrap();

    let schema_a = TableSchemaInfo {
        boolean_columns: HashSet::from(["v".to_string()]),
        datetime_columns: HashMap::new(),
        column_types: HashMap::from([("v".to_string(), "BOOLEAN".to_string())]),
        enum_columns: HashMap::new(),
    };
    let schema_b = TableSchemaInfo {
        boolean_columns: HashSet::new(),
        datetime_columns: HashMap::new(),
        column_types: HashMap::from([("v".to_string(), "TEXT".to_string())]),
        enum_columns: HashMap::new(),
    };

    db_a.get_table_schema_cache().write().insert("items".to_string(), schema_a);
    db_b.get_table_schema_cache().write().insert("items".to_string(), schema_b);

    let sql = "SELECT * FROM items WHERE v=$1";
    db_a.get_parameter_cache().insert(
        sql.to_string(),
        CachedParameterInfo {
            param_types: vec![BOOL_OID],
            original_types: vec![BOOL_OID],
            table_name: Some("items".to_string()),
            column_names: vec!["v".to_string()],
            created_at: Instant::now(),
        },
    );
    db_b.get_parameter_cache().insert(
        sql.to_string(),
        CachedParameterInfo {
            param_types: vec![TEXT_OID],
            original_types: vec![TEXT_OID],
            table_name: Some("items".to_string()),
            column_names: vec!["v".to_string()],
            created_at: Instant::now(),
        },
    );

    let stmt = sqlparser::parser::Parser::parse_sql(
        &sqlparser::dialect::PostgreSqlDialect {},
        sql,
    )
    .unwrap()
    .pop()
    .unwrap();
    db_a.get_query_cache().insert(
        sql.to_string(),
        CachedQuery {
            statement: stmt.clone(),
            param_types: vec![BOOL_OID],
            is_decimal_query: false,
            table_names: vec!["items".to_string()],
            column_types: Vec::new(),
            has_decimal_columns: false,
            rewritten_query: None,
            normalized_query: sql.to_string(),
        },
    );
    db_b.get_query_cache().insert(
        sql.to_string(),
        CachedQuery {
            statement: stmt,
            param_types: vec![TEXT_OID],
            is_decimal_query: false,
            table_names: vec!["items".to_string()],
            column_types: Vec::new(),
            has_decimal_columns: false,
            rewritten_query: None,
            normalized_query: sql.to_string(),
        },
    );

    let cat_sql = "SELECT * FROM pg_class";
    db_a.get_catalog_cols_cache()
        .lock()
        .insert(cat_sql.to_string(), vec!["a_col".to_string()]);
    db_b.get_catalog_cols_cache()
        .lock()
        .insert(cat_sql.to_string(), vec!["b_col".to_string()]);

    let row_desc_key = RowDescriptionKey {
        query: "select * from items".to_string(),
        table_name: Some("items".to_string()),
        columns: vec!["v".to_string()],
    };
    db_a.get_row_description_cache().insert(row_desc_key.clone(), Vec::new());
    db_b.get_row_description_cache().insert(row_desc_key.clone(), Vec::new());

    // Invalidate database a (both per-table and full clear)
    db_a.invalidate_table_schema_cache("items");
    db_a.invalidate_all_table_schema_cache();

    // Database a caches are cleared
    assert!(db_a.get_table_schema_cache().read().get("items").is_none());
    assert!(db_a.get_parameter_cache().get(sql).is_none());
    assert!(db_a.get_query_cache().get(sql).is_none());
    assert!(db_a.get_row_description_cache().get(&row_desc_key).is_none());
    assert!(db_a.get_catalog_cols_cache().lock().get(cat_sql).is_none());

    // Database b caches remain intact with b's metadata
    let b_schema = db_b.get_table_schema_cache().read().get("items").cloned().unwrap();
    assert!(!b_schema.boolean_columns.contains("v"));
    assert_eq!(b_schema.column_types.get("v").map(String::as_str), Some("TEXT"));
    assert_eq!(db_b.get_parameter_cache().get(sql).unwrap().param_types, vec![TEXT_OID]);
    assert_eq!(db_b.get_query_cache().get(sql).unwrap().param_types, vec![TEXT_OID]);
    assert_eq!(
        db_b.get_catalog_cols_cache().lock().get(cat_sql),
        Some(&vec!["b_col".to_string()])
    );
    assert!(db_b.get_row_description_cache().get(&row_desc_key).is_some());
}

#[test]
fn numeric_constraints_are_isolated_across_databases_under_concurrency() {
    let server = Arc::new(MultiDbServer::start());

    let mut conn_a = server.connect("a");
    let mut conn_b = server.connect("b");

    // Same table name `items`, tighter NUMERIC(5,2) in a vs wider NUMERIC(10,4) in b
    assert!(!has_error(&conn_a.query("CREATE TABLE items(v NUMERIC(5,2))")));
    assert!(!has_error(&conn_b.query("CREATE TABLE items(v NUMERIC(10,4))")));

    // Sequential check: 12345.6789 is valid for b (NUMERIC(10,4)) but out of range for a (NUMERIC(5,2))
    assert!(!has_error(&conn_b.query("INSERT INTO items(v) VALUES (12345.6789)")));
    assert!(has_error(&conn_a.query("INSERT INTO items(v) VALUES (12345.6789)")));
    assert!(!has_error(&conn_a.query("INSERT INTO items(v) VALUES (123.45)")));

    // Concurrent check across both databases on the same table name
    let server_a = server.clone();
    let server_b = server.clone();
    let handle_a = std::thread::spawn(move || {
        let mut c = server_a.connect("a");
        for _ in 0..20 {
            assert!(
                has_error(&c.query("INSERT INTO items(v) VALUES (12345.6789)")),
                "database a must reject value exceeding NUMERIC(5,2)"
            );
            assert!(
                !has_error(&c.query("INSERT INTO items(v) VALUES (99.99)")),
                "database a must accept value within NUMERIC(5,2)"
            );
        }
    });
    let handle_b = std::thread::spawn(move || {
        let mut c = server_b.connect("b");
        for _ in 0..20 {
            assert!(
                !has_error(&c.query("INSERT INTO items(v) VALUES (12345.6789)")),
                "database b must accept value within NUMERIC(10,4)"
            );
        }
    });

    handle_a.join().unwrap();
    handle_b.join().unwrap();
}
