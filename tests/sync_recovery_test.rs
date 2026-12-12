use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::TempDir;

struct TestServer {
    _tmp: TempDir,
    child: Child,
    port: u16,
}

impl TestServer {
    fn start() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("sync-recovery.db");
        let port = free_port();
        let child = Command::new(env!("CARGO_BIN_EXE_pgsqlite"))
            .args([
                "--port",
                &port.to_string(),
                "--database",
                db_path.to_str().unwrap(),
                "--socket-dir",
                tmp.path().to_str().unwrap(),
                "--log-level",
                "error",
            ])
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
            match PgConn::connect(server.port) {
                Ok(_) => return server,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("pgsqlite did not become ready: {e}"),
            }
        }
    }

    fn connect(&self) -> PgConn {
        PgConn::connect(self.port).unwrap()
    }
}

impl Drop for TestServer {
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
    fn connect(port: u16) -> std::io::Result<Self> {
        let mut stream = TcpStream::connect(("127.0.0.1", port))?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;

        let params = b"user\0test\0database\0main\0\0";
        let len = 4 + 4 + params.len();
        stream.write_all(&(len as u32).to_be_bytes())?;
        stream.write_all(&196608u32.to_be_bytes())?;
        stream.write_all(params)?;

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

    fn sync(&mut self) -> Vec<Msg> {
        self.send(b'S', &[]);
        self.read_until_ready().unwrap()
    }

    fn send_extended(&mut self, sql: &str) {
        self.send_extended_params(sql, &[]);
    }

    fn send_extended_params(&mut self, sql: &str, params: &[&[u8]]) {
        let mut parse = cstr("");
        parse.extend_from_slice(&cstr(sql));
        parse.extend_from_slice(&0u16.to_be_bytes());
        self.send(b'P', &parse);

        let mut bind = cstr("");
        bind.extend_from_slice(&cstr(""));
        bind.extend_from_slice(&0u16.to_be_bytes());
        bind.extend_from_slice(&(params.len() as u16).to_be_bytes());
        for param in params {
            bind.extend_from_slice(&(param.len() as u32).to_be_bytes());
            bind.extend_from_slice(param);
        }
        bind.extend_from_slice(&0u16.to_be_bytes());
        self.send(b'B', &bind);

        let mut describe = b"P".to_vec();
        describe.extend_from_slice(&cstr(""));
        self.send(b'D', &describe);

        let mut execute = cstr("");
        execute.extend_from_slice(&0u32.to_be_bytes());
        self.send(b'E', &execute);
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

    fn read_optional_msg(&mut self) -> Option<Msg> {
        self.stream
            .set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        let result = self.read_msg().ok();
        self.stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        result
    }
}

fn cstr(value: &str) -> Vec<u8> {
    let mut out = value.as_bytes().to_vec();
    out.push(0);
    out
}

fn ready_status(messages: &[Msg]) -> Option<u8> {
    messages
        .iter()
        .find(|msg| msg.kind == b'Z')
        .and_then(|msg| msg.payload.first().copied())
}

fn has_error(messages: &[Msg]) -> bool {
    messages.iter().any(|msg| msg.kind == b'E')
}

fn error_count(messages: &[Msg]) -> usize {
    messages.iter().filter(|msg| msg.kind == b'E').count()
}

fn command_tags(messages: &[Msg]) -> Vec<String> {
    messages
        .iter()
        .filter(|msg| msg.kind == b'C')
        .map(|msg| {
            let end = msg
                .payload
                .iter()
                .position(|b| *b == 0)
                .unwrap_or(msg.payload.len());
            String::from_utf8_lossy(&msg.payload[..end]).into_owned()
        })
        .collect()
}

fn scalar_text(messages: &[Msg]) -> Option<String> {
    let row = messages.iter().find(|msg| msg.kind == b'D')?;
    let count = u16::from_be_bytes([row.payload[0], row.payload[1]]) as usize;
    assert_eq!(count, 1, "expected one result column");
    let len = i32::from_be_bytes([
        row.payload[2],
        row.payload[3],
        row.payload[4],
        row.payload[5],
    ]);
    if len < 0 {
        return None;
    }
    let start = 6;
    let end = start + len as usize;
    Some(String::from_utf8_lossy(&row.payload[start..end]).into_owned())
}

#[test]
fn sync_preserves_failed_transaction_status() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    assert_eq!(ready_status(&conn.query("BEGIN")), Some(b'T'));
    conn.query("INSERT INTO t VALUES (1)");
    let failed = conn.query("INSERT INTO t VALUES (1)");
    assert!(has_error(&failed));
    assert_eq!(ready_status(&failed), Some(b'E'));

    let synced = conn.sync();
    assert_eq!(ready_status(&synced), Some(b'E'));

    let rolled_back = conn.query("ROLLBACK");
    assert_eq!(ready_status(&rolled_back), Some(b'I'));
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[test]
fn commit_in_failed_transaction_rolls_back() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");
    assert_eq!(
        ready_status(&conn.query("INSERT INTO t VALUES (1)")),
        Some(b'E')
    );
    assert_eq!(ready_status(&conn.sync()), Some(b'E'));

    let committed = conn.query("COMMIT");
    assert_eq!(command_tags(&committed), vec!["ROLLBACK"]);
    assert_eq!(ready_status(&committed), Some(b'I'));
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[test]
fn extended_error_in_transaction_sync_reports_failed() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");

    conn.send_extended("INSERT INTO t VALUES (1)");
    conn.send(b'S', &[]);
    let messages = conn.read_until_ready().unwrap();
    assert!(has_error(&messages));
    assert_eq!(ready_status(&messages), Some(b'E'));

    conn.query("ROLLBACK");
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[test]
fn extended_error_discards_query_until_sync() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("INSERT INTO t VALUES (1)");

    conn.send_extended("INSERT INTO t VALUES (1)");
    let mut query = b"INSERT INTO t VALUES (2)".to_vec();
    query.push(0);
    conn.send(b'Q', &query);
    conn.send(b'S', &[]);

    let messages = conn.read_until_ready().unwrap();
    assert!(has_error(&messages));
    assert_eq!(ready_status(&messages), Some(b'I'));
    assert!(
        conn.read_optional_msg().is_none(),
        "Sync must produce exactly one ReadyForQuery"
    );

    assert_eq!(
        scalar_text(&conn.query("SELECT group_concat(id) FROM t")).as_deref(),
        Some("1")
    );
}

#[test]
fn extended_begin_sets_in_transaction_status() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.send_extended("BEGIN");
    conn.send(b'S', &[]);
    let messages = conn.read_until_ready().unwrap();
    assert_eq!(ready_status(&messages), Some(b'T'));
}

#[test]
fn extended_rollback_recovers_failed_transaction() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");

    conn.send_extended("INSERT INTO t VALUES (1)");
    conn.send(b'S', &[]);
    let failed = conn.read_until_ready().unwrap();
    assert!(has_error(&failed));
    assert_eq!(ready_status(&failed), Some(b'E'));

    conn.send_extended("ROLLBACK");
    conn.send(b'S', &[]);
    let recovered = conn.read_until_ready().unwrap();
    assert_eq!(command_tags(&recovered), vec!["ROLLBACK"]);
    assert_eq!(ready_status(&recovered), Some(b'I'));
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[test]
fn extended_commit_in_failed_transaction_rolls_back() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");

    conn.send_extended("INSERT INTO t VALUES (1)");
    conn.send(b'S', &[]);
    let failed = conn.read_until_ready().unwrap();
    assert!(has_error(&failed));
    assert_eq!(ready_status(&failed), Some(b'E'));

    conn.send_extended("COMMIT");
    conn.send(b'S', &[]);
    let recovered = conn.read_until_ready().unwrap();
    assert_eq!(command_tags(&recovered), vec!["ROLLBACK"]);
    assert_eq!(ready_status(&recovered), Some(b'I'));
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[test]
fn extended_commands_in_failed_transaction_are_rejected() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");

    conn.send_extended("INSERT INTO t VALUES (1)");
    conn.send(b'S', &[]);
    let failed = conn.read_until_ready().unwrap();
    assert!(has_error(&failed));
    assert_eq!(ready_status(&failed), Some(b'E'));

    conn.send_extended("INSERT INTO t VALUES (2)");
    conn.send(b'S', &[]);
    let rejected = conn.read_until_ready().unwrap();
    assert!(has_error(&rejected));
    assert_eq!(error_count(&rejected), 1);
    assert!(command_tags(&rejected).is_empty());
    assert_eq!(ready_status(&rejected), Some(b'E'));

    conn.query("ROLLBACK");
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[test]
fn extended_numeric_validation_failure_aborts_transaction() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE nums(id INTEGER PRIMARY KEY, v NUMERIC(5,2))");
    conn.query("INSERT INTO nums(id, v) VALUES (1, 1.00)");
    conn.query("BEGIN");

    conn.send_extended_params(
        "INSERT INTO nums(id, v) VALUES ($1, $2)",
        &[b"1", b"1234.56"],
    );
    conn.send(b'S', &[]);
    let failed = conn.read_until_ready().unwrap();
    assert!(has_error(&failed));
    assert_eq!(error_count(&failed), 1);
    assert_eq!(ready_status(&failed), Some(b'E'));

    conn.query("ROLLBACK");
    assert_eq!(ready_status(&conn.query("SELECT 1")), Some(b'I'));
}

#[test]
fn simple_numeric_validation_failure_aborts_transaction() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE nums(v NUMERIC(5,2))");
    conn.query("BEGIN");

    let failed = conn.query("INSERT INTO nums(v) VALUES (1234.56)");
    assert!(has_error(&failed));
    assert_eq!(error_count(&failed), 1);
    assert_eq!(ready_status(&failed), Some(b'E'));

    conn.query("ROLLBACK");
    assert_eq!(ready_status(&conn.query("SELECT 1")), Some(b'I'));
}

#[test]
fn extended_comment_prefixed_rollback_recovers() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");

    conn.send_extended("INSERT INTO t VALUES (1)");
    conn.send(b'S', &[]);
    let failed = conn.read_until_ready().unwrap();
    assert_eq!(ready_status(&failed), Some(b'E'));

    conn.send_extended("/* recovery */ ROLLBACK");
    conn.send(b'S', &[]);
    let recovered = conn.read_until_ready().unwrap();
    assert_eq!(command_tags(&recovered), vec!["ROLLBACK"]);
    assert_eq!(ready_status(&recovered), Some(b'I'));
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[test]
fn extended_transaction_commands_use_token_boundaries() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");

    conn.send_extended("INSERT INTO t VALUES (1)");
    conn.send(b'S', &[]);
    let failed = conn.read_until_ready().unwrap();
    assert_eq!(ready_status(&failed), Some(b'E'));

    for sql in ["COMMITMENT", "COMMIT_foo", "COMMIT1", "COMMIT$foo"] {
        conn.send_extended(sql);
        conn.send(b'S', &[]);
        let rejected = conn.read_until_ready().unwrap();
        assert!(has_error(&rejected), "{sql} should be rejected");
        assert!(command_tags(&rejected).is_empty(), "{sql}");
        assert_eq!(ready_status(&rejected), Some(b'E'), "{sql}");
    }

    conn.query("ROLLBACK");
}

#[test]
fn simple_transaction_commands_use_token_boundaries() {
    let server = TestServer::start();
    let mut conn = server.connect();

    conn.query("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    conn.query("BEGIN");
    conn.query("INSERT INTO t VALUES (1)");
    assert_eq!(
        ready_status(&conn.query("INSERT INTO t VALUES (1)")),
        Some(b'E')
    );

    let rejected = conn.query("COMMITMENT");
    assert!(has_error(&rejected));
    assert!(command_tags(&rejected).is_empty());
    assert_eq!(ready_status(&rejected), Some(b'E'));

    let ended = conn.query("END;");
    assert_eq!(command_tags(&ended), vec!["ROLLBACK"]);
    assert_eq!(ready_status(&ended), Some(b'I'));
    assert_eq!(
        scalar_text(&conn.query("SELECT count(*) FROM t")).as_deref(),
        Some("0")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_handler_matches_production_error_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("test-handler.db");
    let db_handler =
        Arc::new(pgsqlite::session::DbHandler::new(db_path.to_str().unwrap()).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (stream, addr) = listener.accept().await.unwrap();
        pgsqlite::handle_test_connection_with_pool(stream, addr, db_handler)
            .await
            .unwrap();
    });

    let mut conn = PgConn::connect(port).unwrap();
    conn.query("CREATE TABLE nums(id INTEGER PRIMARY KEY, v NUMERIC(5,2))");
    conn.query("INSERT INTO nums(id, v) VALUES (1, 1.00)");
    conn.query("BEGIN");
    conn.query("INSERT INTO nums(id, v) VALUES (2, 2.00)");

    conn.send_extended_params(
        "INSERT INTO nums(id, v) VALUES ($1, $2)",
        &[b"1", b"1234.56"],
    );
    conn.send(b'S', &[]);
    let failed = conn.read_until_ready().unwrap();
    assert!(has_error(&failed));
    assert_eq!(ready_status(&failed), Some(b'E'));

    conn.send_extended("COMMIT");
    conn.send(b'S', &[]);
    let recovered = conn.read_until_ready().unwrap();
    assert_eq!(command_tags(&recovered), vec!["ROLLBACK"]);
    assert_eq!(ready_status(&recovered), Some(b'I'));

    assert_eq!(
        scalar_text(&conn.query("SELECT group_concat(id) FROM nums")).as_deref(),
        Some("1")
    );
    server.abort();
}
