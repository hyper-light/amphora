//! Phase 11 (`P2-11A`) deterministic behavioral tests:
//! - S11.1.1: Simultaneous multi-protocol per-dialect convergence (PG 19 wire on `postgres.db`;
//!   native Q/C, local owner & Records on `state.db`)
//! - S11.1.2: Learned session budget enforcement (`53300` / `Refused::Full`) & `O(cores)` threads
//! - S11.1.3: Embedded <-> Binary interoperability (rows, schemas, OIDs, `amphora sql`)
//! - S11.1.4: Authenticated local owner handoff over `hyper_rt::local`
//! - S11.2.2: Live PG TLS (`SSLRequest` + Direct TLS ALPN `postgresql`) & peer mTLS cert rotation
//! - S11.2.3: Graceful stop (`/readyz` 503, `57P01`, drain, Raft leadership transfer, `SIGTERM` exit 0)
//!   and abrupt `SIGKILL` recovery drill
//! - Built-in `/metrics` (Prometheus/OpenMetrics contract), `/healthz`, `/readyz`, and CLI smoke (`bench`, `sql`, `backup`/`restore`, `status`)

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream as StdTcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use amphora::daemon::{
    ClusterMode, CoreIngress, Daemon, DaemonStartError, LocalEndpoint, LocalOwnerClient, PgTlsMode,
    ServerSpec, TlsPaths,
};
use amphora::database::{AnswerMax, Database};
use amphora::lifecycle::{LifecycleState, Refused};
use amphora::memory::{Budget, Reading, Readings};
use amphora::postgres::listener::{Listener, PgTls, StoredRoles};
use amphora::postgres::scram;
use amphora::serve::{self, Client as NativeControlClient, Keys, SqlClient};
use amphora_api::{Consistency, Records, Refusal, Statement, Tx, Value, Write as RecordWrite};
use hmac::{Hmac, Mac};
use hyper_tls::pki_types::{CertificateDer, ServerName};
use hyper_tls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use sha2::{Digest, Sha256};

const PG_USER: &str = "amphora";
const PG_PASS: &str = "test-pass-11a";

fn until() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn pg_roles() -> StoredRoles {
    StoredRoles::single_user(PG_USER, PG_PASS, true).unwrap()
}

fn secret_bytes() -> Vec<u8> {
    b"0123456789abcdef0123456789abcdef-p2-11a-secret".to_vec()
}

fn base_spec(data_dir: &Path) -> ServerSpec {
    ServerSpec {
        data_dir: data_dir.to_path_buf(),
        pg_listen: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        native_listen: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        local_owner: Some(LocalEndpoint {
            path: data_dir.join("amphora.sock"),
        }),
        metrics_listen: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        cluster: ClusterMode::SingleVoterLocal,
        tls: None,
        pg_tls_mode: PgTlsMode::Require,
        pg_roles: Some(pg_roles()),
        session_budget_override: None,
        cluster_secret: Some(secret_bytes()),
        deadline: Duration::from_secs(10),
        cores: Some(2),
        install_signals: false,
        budget: None,
    }
}

// -----------------------------------------------------------------------------
// Minimal independent PostgreSQL 19 wire client (Plain, SSLRequest TLS, Direct TLS)
// -----------------------------------------------------------------------------

enum PgWireStream {
    Plain(StdTcpStream),
    Tls(Box<StreamOwned<ClientConnection, Counted, ClientConfig>>),
}

/// A TLS client's socket that counts the records it reads (RFC 8446 section 5.1: a 5-byte header
/// whose last two bytes are the length of what follows): one for each write of a server whose
/// writes are each under one record's 16 KiB of plaintext.
struct Counted {
    sock: StdTcpStream,
    header: Vec<u8>,
    body: usize,
    records: usize,
}

impl Counted {
    fn new(sock: StdTcpStream) -> Self {
        Self {
            sock,
            header: Vec::with_capacity(5),
            body: 0,
            records: 0,
        }
    }
}

impl Read for Counted {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.sock.read(buf)?;
        for &byte in &buf[..n] {
            if self.body > 0 {
                self.body -= 1;
                continue;
            }
            self.header.push(byte);
            if self.header.len() == 5 {
                self.body = usize::from(u16::from_be_bytes([self.header[3], self.header[4]]));
                self.records += 1;
                self.header.clear();
            }
        }
        Ok(n)
    }
}

impl Write for Counted {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.sock.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.sock.flush()
    }
}

impl Read for PgWireStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Tls(s) => s.read(buf),
        }
    }
}

impl Write for PgWireStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Tls(s) => s.flush(),
        }
    }
}

type PgQueryRows = (Vec<(String, u32)>, Vec<Vec<Option<String>>>);

struct PgClient {
    stream: PgWireStream,
    held: Vec<u8>,
    server_cert_der: Option<Vec<u8>>,
}

fn pg_hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn pg_salted_password(password: &str, salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut block = salt.to_vec();
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = pg_hmac(password.as_bytes(), &block);
    let mut out = u;
    for _ in 1..iterations {
        u = pg_hmac(password.as_bytes(), &u);
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    out
}

fn pg_frontend(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn pg_startup_packet(user: &str) -> Vec<u8> {
    let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(b"\0database\0");
    body.extend_from_slice(user.as_bytes());
    body.extend_from_slice(b"\0\0");
    let mut p = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    p.extend_from_slice(&body);
    p
}

fn pg_error_fields(body: &[u8]) -> Vec<(u8, String)> {
    body.split(|&b| b == 0)
        .filter(|f| !f.is_empty())
        .map(|f| (f[0], String::from_utf8(f[1..].to_vec()).unwrap()))
        .collect()
}

static PG_CLIENT_PROVIDER: LazyLock<hyper_tls::crypto::CryptoProvider> =
    LazyLock::new(hyper_tls::crypto::aws_lc_rs::default_provider);

fn pg_tls_client_config(ca_pem: &str, alpn: Option<&[u8]>) -> ClientConfig {
    use hyper_tls::pki_types::pem::PemObject;
    let mut roots = RootCertStore::empty();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(ca_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    for cert in certs {
        roots.add(cert).unwrap();
    }
    let mut cfg = ClientConfig::builder_with_provider(&PG_CLIENT_PROVIDER)
        .with_protocol_versions(hyper_tls::ALL_VERSIONS)
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    if let Some(proto) = alpn {
        cfg.alpn_protocols = vec![proto.to_vec()];
    }
    cfg
}

impl PgClient {
    fn connect_plain(addr: SocketAddr) -> Self {
        let stream = StdTcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Self {
            stream: PgWireStream::Plain(stream),
            held: Vec::new(),
            server_cert_der: None,
        }
    }

    fn connect_ssl_request(addr: SocketAddr, ca_pem: &str) -> Self {
        let mut tcp = StdTcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
        tcp.set_nodelay(true).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        tcp.set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        // SSLRequest: length=8, code=80877103
        let mut req = 8u32.to_be_bytes().to_vec();
        req.extend_from_slice(&80_877_103u32.to_be_bytes());
        tcp.write_all(&req).unwrap();
        tcp.flush().unwrap();
        let mut reply = [0u8; 1];
        tcp.read_exact(&mut reply).unwrap();
        assert_eq!(reply[0], b'S', "server must accept SSLRequest with 'S'");
        Self::upgrade_tls(tcp, ca_pem, None)
    }

    fn connect_direct_tls(addr: SocketAddr, ca_pem: &str) -> Self {
        let tcp = StdTcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
        tcp.set_nodelay(true).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        tcp.set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        Self::upgrade_tls(tcp, ca_pem, Some(b"postgresql"))
    }

    fn upgrade_tls(tcp: StdTcpStream, ca_pem: &str, alpn: Option<&[u8]>) -> Self {
        let mut cfg = pg_tls_client_config(ca_pem, alpn);
        let server_name = ServerName::try_from("127.0.0.1".to_owned()).unwrap();
        let conn = ClientConnection::new(&mut cfg, server_name).unwrap();
        let mut tls = StreamOwned::new(conn, cfg, Counted::new(tcp));
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock, &mut tls.config)
                .unwrap();
        }
        let server_cert_der = tls
            .conn
            .peer_certificates()
            .and_then(|certs| certs.first())
            .map(|c| c.as_ref().to_vec());
        Self {
            stream: PgWireStream::Tls(Box::new(tls)),
            held: Vec::new(),
            server_cert_der,
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
        self.stream.flush().unwrap();
    }

    /// The TLS records the server has sent so far.
    fn records(&self) -> usize {
        match &self.stream {
            PgWireStream::Plain(_) => 0,
            PgWireStream::Tls(tls) => tls.sock.records,
        }
    }

    fn recv(&mut self) -> Option<(u8, Vec<u8>)> {
        loop {
            if self.held.len() >= 5 {
                let len = usize::try_from(u32::from_be_bytes(self.held[1..5].try_into().unwrap()))
                    .unwrap();
                if self.held.len() > len {
                    let msg: Vec<u8> = self.held.drain(..=len).collect();
                    return Some((msg[0], msg[5..].to_vec()));
                }
            }
            let mut chunk = [0u8; 4096];
            let n = self.stream.read(&mut chunk).unwrap();
            if n == 0 {
                return None;
            }
            self.held.extend_from_slice(&chunk[..n]);
        }
    }

    fn try_log_in(&mut self, user: &str, pass: &str) -> Result<(), Vec<(u8, String)>> {
        self.send(&pg_startup_packet(user));
        let (tag, body) = self.recv().expect("server replied to startup");
        if tag == b'E' {
            return Err(pg_error_fields(&body));
        }
        assert_eq!((tag, &body[..4]), (b'R', &10i32.to_be_bytes()[..]));
        let mechs: Vec<&str> = body[4..]
            .split(|&b| b == 0)
            .filter(|s| !s.is_empty())
            .map(|s| std::str::from_utf8(s).unwrap())
            .collect();
        let (use_plus, mech, gs2_header, cbind_bytes) = if let Some(cert_der) =
            &self.server_cert_der
            && mechs.contains(&scram::MECHANISM_PLUS)
        {
            let cert_hash: [u8; 32] = Sha256::digest(cert_der).into();
            let gs2 = "p=tls-server-end-point,,";
            let mut cbind = gs2.as_bytes().to_vec();
            cbind.extend_from_slice(&cert_hash);
            (true, scram::MECHANISM_PLUS, gs2, cbind)
        } else {
            assert!(mechs.contains(&scram::MECHANISM), "mechs: {mechs:?}");
            (false, scram::MECHANISM, "n,,", b"n,,".to_vec())
        };
        let client_first_bare = "n=,r=p211aClientNonce01";
        let data = format!("{gs2_header}{client_first_bare}");
        let mut initial = mech.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
        initial.extend_from_slice(data.as_bytes());
        self.send(&pg_frontend(b'p', &initial));

        let (tag, body) = self.recv().unwrap();
        if tag == b'E' {
            return Err(pg_error_fields(&body));
        }
        assert_eq!((tag, &body[..4]), (b'R', &11i32.to_be_bytes()[..]));
        let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
        let attr = |name: &str| {
            server_first
                .split(',')
                .find_map(|a| a.strip_prefix(name))
                .unwrap()
                .to_owned()
        };
        let salted = pg_salted_password(
            pass,
            &scram::base64_decode(attr("s=").as_bytes()).unwrap(),
            attr("i=").parse().unwrap(),
        );
        let client_key = pg_hmac(&salted, b"Client Key");
        let stored_key: [u8; 32] = Sha256::digest(client_key).into();
        let without_proof = format!("c={},r={}", scram::base64_encode(&cbind_bytes), attr("r="));
        let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
        let signature = pg_hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(signature)
            .map(|(k, s)| k ^ s)
            .collect();
        self.send(&pg_frontend(
            b'p',
            format!("{without_proof},p={}", scram::base64_encode(&proof)).as_bytes(),
        ));

        let (tag, body) = self.recv().unwrap();
        if tag == b'E' {
            return Err(pg_error_fields(&body));
        }
        assert_eq!((tag, &body[..4]), (b'R', &12i32.to_be_bytes()[..]));
        if use_plus {
            let server_sig = pg_hmac(&pg_hmac(&salted, b"Server Key"), auth_message.as_bytes());
            assert_eq!(
                body[4..],
                format!("v={}", scram::base64_encode(&server_sig)).into_bytes()[..]
            );
        }
        let (tag, body) = self.recv().unwrap();
        assert_eq!((tag, body), (b'R', 0i32.to_be_bytes().to_vec()));
        loop {
            match self.recv().unwrap() {
                (b'S' | b'K', _) => {}
                (b'Z', _) => break,
                (b'E', err) => return Err(pg_error_fields(&err)),
                other => panic!("unexpected before ReadyForQuery: {other:?}"),
            }
        }
        Ok(())
    }

    fn log_in(&mut self) {
        self.try_log_in(PG_USER, PG_PASS).unwrap();
    }

    fn query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.send(&pg_frontend(b'Q', &body));
        let mut answer = Vec::new();
        loop {
            let msg = self.recv().expect("server answered query");
            let done = msg.0 == b'Z';
            answer.push(msg);
            if done {
                return answer;
            }
        }
    }

    fn query_rows(&mut self, sql: &str) -> PgQueryRows {
        let msgs = self.query(sql);
        let mut cols = Vec::new();
        let mut rows = Vec::new();
        for (tag, body) in msgs {
            match tag {
                b'E' => panic!("PG query error: {:?}", pg_error_fields(&body)),
                b'T' => {
                    let count = u16::from_be_bytes([body[0], body[1]]) as usize;
                    let mut pos = 2;
                    for _ in 0..count {
                        let nul = body[pos..].iter().position(|&b| b == 0).unwrap();
                        let name = String::from_utf8(body[pos..pos + nul].to_vec()).unwrap();
                        pos += nul + 1;
                        // table_oid(4) + attr_num(2) + type_oid(4) + type_size(2) + type_mod(4) + fmt(2)
                        let type_oid =
                            u32::from_be_bytes(body[pos + 6..pos + 10].try_into().unwrap());
                        pos += 18;
                        cols.push((name, type_oid));
                    }
                }
                b'D' => {
                    let count = u16::from_be_bytes([body[0], body[1]]) as usize;
                    let mut pos = 2;
                    let mut row = Vec::with_capacity(count);
                    for _ in 0..count {
                        let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
                        pos += 4;
                        if len < 0 {
                            row.push(None);
                        } else {
                            let len = usize::try_from(len).unwrap();
                            row.push(Some(
                                String::from_utf8(body[pos..pos + len].to_vec()).unwrap(),
                            ));
                            pos += len;
                        }
                    }
                    rows.push(row);
                }
                _ => {}
            }
        }
        (cols, rows)
    }

    fn close(mut self) {
        self.send(&pg_frontend(b'X', b""));
        let _ = self.recv();
    }
}

// -----------------------------------------------------------------------------
// Minimal HTTP/1.1 client for `/metrics`, `/healthz`, `/readyz`
// -----------------------------------------------------------------------------

fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
) -> (u16, BTreeMap<String, String>, String) {
    let mut stream = StdTcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    stream.flush().unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8(raw).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").expect("valid HTTP response");
    let mut lines = head.lines();
    let status_line = lines.next().unwrap();
    let code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    (code, headers, body.to_owned())
}

// -----------------------------------------------------------------------------
// Certificate Authority helper (via rcgen)
// -----------------------------------------------------------------------------

struct TestCa {
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    ca_pem: String,
}

impl TestCa {
    fn new() -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let ca_pem = params.self_signed(&key).unwrap().pem();
        Self {
            issuer: rcgen::Issuer::new(params, key),
            ca_pem,
        }
    }

    fn issue(&self, dir: &Path, stem: &str) -> (TlsPaths, Vec<u8>) {
        let params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_owned()]).unwrap();
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        let der = cert.der().to_vec();
        let cert_path = dir.join(format!("{stem}.pem"));
        let key_path = dir.join(format!("{stem}.key"));
        let roots_path = dir.join(format!("{stem}-roots.pem"));
        std::fs::write(&cert_path, cert.pem()).unwrap();
        std::fs::write(&key_path, key.serialize_pem()).unwrap();
        std::fs::write(&roots_path, &self.ca_pem).unwrap();
        (
            TlsPaths {
                cert: cert_path,
                key: key_path,
                roots: Some(roots_path),
            },
            der,
        )
    }
}

fn st(sql: &str, params: Vec<Value>) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params,
    }
}

// =============================================================================
// S11.1.1 — Simultaneous Multi-Protocol Per-Dialect Convergence
// =============================================================================

#[test]
fn s11_1_1_simultaneous_multi_protocol_convergence() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(base_spec(dir.path())).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    let native_addr = daemon.native_addr().unwrap();
    let local_path = daemon.local_path().unwrap().to_path_buf();

    let mut pg1 = PgClient::connect_plain(pg_addr);
    pg1.log_in();
    let mut pg2 = PgClient::connect_plain(pg_addr);
    pg2.log_in();
    let keys = Keys::plain(secret_bytes());
    let mut native_sql =
        SqlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(10)).unwrap();
    let mut native_ctl =
        NativeControlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(10))
            .unwrap();
    let mut local = LocalOwnerClient::connect(&local_path, Duration::from_secs(10)).unwrap();

    // 1. PostgreSQL 19 real-executor convergence on `<data_dir>/postgres.db` across simultaneous
    // PG wire clients (simple query + extended protocol `$1, $2` + concurrent writes).
    let created =
        pg1.query("CREATE TABLE pg_items (id int not null, val text not null, src text not null)");
    assert!(created.iter().all(|(tag, _)| *tag != b'E'), "{created:?}");
    assert_eq!(created.last().unwrap().0, b'Z');
    pg1.query("INSERT INTO pg_items (id, val, src) VALUES (1, 'pg-1', 'pg')");

    let mut parse = vec![0];
    parse.extend_from_slice(b"INSERT INTO pg_items (id, val, src) VALUES ($1, $2, 'pg-ext')\0");
    parse.extend_from_slice(&[0, 0]);
    let mut bind = vec![0, 0, 0, 0];
    bind.extend_from_slice(&2u16.to_be_bytes());
    for p in ["2", "pg-2"] {
        bind.extend_from_slice(&u32::try_from(p.len()).unwrap().to_be_bytes());
        bind.extend_from_slice(p.as_bytes());
    }
    bind.extend_from_slice(&0u16.to_be_bytes());
    let mut ext = pg_frontend(b'P', &parse);
    ext.extend(pg_frontend(b'B', &bind));
    ext.extend(pg_frontend(b'E', &[0, 0, 0, 0, 0]));
    ext.extend(pg_frontend(b'S', b""));
    pg1.send(&ext);
    loop {
        let (tag, body) = pg1.recv().unwrap();
        assert_ne!(
            tag,
            b'E',
            "extended PG write failed: {:?}",
            pg_error_fields(&body)
        );
        if tag == b'Z' {
            break;
        }
    }

    let (_, pg_seen) = pg2.query_rows("SELECT id, val, src FROM pg_items ORDER BY id");
    assert_eq!(
        pg_seen,
        vec![
            vec![Some("1".into()), Some("pg-1".into()), Some("pg".into())],
            vec![Some("2".into()), Some("pg-2".into()), Some("pg-ext".into()),],
        ]
    );

    // 2. Native `Q`, native `C`, `LocalOwnerClient`, and `Records` convergence on `<data_dir>/state.db`
    // running simultaneously inside the exact same daemon and `hyper-rt` runtime.
    native_sql
        .write(vec![
            st(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT, src TEXT)",
                vec![],
            ),
            st(
                "INSERT INTO items (id, val, src) VALUES (?1, ?2, 'native')",
                vec![Value::Integer(1), Value::Text("native-1".into())],
            ),
        ])
        .unwrap();

    local
        .write(vec![st(
            "INSERT INTO items (id, val, src) VALUES (2, 'local-2', 'local')",
            vec![],
        )])
        .unwrap();

    let seen_by_native = native_sql
        .read(st("SELECT id, val, src FROM items ORDER BY id", vec![]))
        .unwrap();
    assert_eq!(
        seen_by_native.rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("native-1".into()),
                Value::Text("native".into()),
            ],
            vec![
                Value::Integer(2),
                Value::Text("local-2".into()),
                Value::Text("local".into()),
            ],
        ]
    );
    assert_eq!(
        native_ctl.ask("count SELECT count(*) FROM items").unwrap(),
        "2"
    );

    let ns = daemon.database().namespace("conv").unwrap();
    ns.commit(
        Tx {
            conds: vec![],
            writes: vec![RecordWrite::Put {
                family: "items".into(),
                key: b"k1".to_vec(),
                value: b"v1".to_vec(),
            }],
        },
        until(),
    )
    .unwrap();
    let rec = ns
        .get("items", b"k1", Consistency::Linearizable, until())
        .unwrap()
        .unwrap();
    assert_eq!(rec.value, b"v1");

    // 3. Concurrent interleaved writes across PG wire (2 clients), native Q, and local owner.
    let pg1_t = std::thread::spawn(move || {
        for i in 100..120 {
            let ans = pg1.query(&format!(
                "INSERT INTO pg_items (id, val, src) VALUES ({i}, 'p1-{i}', 'pg1')"
            ));
            assert!(
                ans.iter().all(|(tag, _)| *tag != b'E'),
                "pg1 concurrent insert failed: {ans:?}"
            );
        }
        pg1.close();
    });
    let pg2_t = std::thread::spawn(move || {
        for i in 150..170 {
            let ans = pg2.query(&format!(
                "INSERT INTO pg_items (id, val, src) VALUES ({i}, 'p2-{i}', 'pg2')"
            ));
            assert!(
                ans.iter().all(|(tag, _)| *tag != b'E'),
                "pg2 concurrent insert failed: {ans:?}"
            );
        }
        pg2.close();
    });
    let native_t = std::thread::spawn(move || {
        for i in 200..220 {
            native_sql
                .write(vec![st(
                    "INSERT INTO items (id, val, src) VALUES (?1, ?2, 'native')",
                    vec![Value::Integer(i), Value::Text(format!("n-{i}"))],
                )])
                .unwrap();
        }
    });
    let local_path_t = local_path.to_path_buf();
    let local_t = std::thread::spawn(move || {
        let mut local_conn =
            LocalOwnerClient::connect(&local_path_t, Duration::from_secs(10)).unwrap();
        for i in 300..320 {
            local_conn
                .write(vec![st(
                    "INSERT INTO items (id, val, src) VALUES (?1, ?2, 'local')",
                    vec![Value::Integer(i), Value::Text(format!("l-{i}"))],
                )])
                .unwrap();
        }
    });
    pg1_t.join().unwrap();
    pg2_t.join().unwrap();
    native_t.join().unwrap();
    local_t.join().unwrap();
    drop(local);

    let mut verify_pg = PgClient::connect_plain(pg_addr);
    verify_pg.log_in();
    let (_, pg_count) = verify_pg.query_rows("SELECT count(*) FROM pg_items");
    assert_eq!(pg_count, vec![vec![Some("42".into())]]);
    verify_pg.close();

    assert_eq!(
        native_ctl.ask("count SELECT count(*) FROM items").unwrap(),
        "42"
    );

    daemon.shutdown().unwrap();
}

// =============================================================================
// S11.1.2 — Session Budget Enforcement (`53300` / `Refused::Full`) & O(cores)
// =============================================================================

#[test]
fn s11_1_2_session_budget_enforcement_and_bounded_threads() {
    let dir = tempfile::tempdir().unwrap();
    // First verify CoreIngress learns a positive bound from live descriptor + memory budgets.
    let learned = CoreIngress::learned(0, 2, &amphora::memory::process()).unwrap();
    assert!(
        learned.max_sessions() > 0,
        "learned max_sessions must be positive"
    );

    let mut spec = base_spec(dir.path());
    spec.cores = Some(2);
    spec.session_budget_override = Some(4);
    let daemon = Daemon::start(spec).unwrap();
    assert_eq!(daemon.shard_count(), 2);

    let pg_addr = daemon.pg_addr().unwrap();
    let native_addr = daemon.native_addr().unwrap();
    let keys = Keys::plain(secret_bytes());

    // Occupy all 4 session slots (2 PG + 2 native Q).
    let mut pg1 = PgClient::connect_plain(pg_addr);
    pg1.log_in();
    let mut pg2 = PgClient::connect_plain(pg_addr);
    pg2.log_in();
    let mut n1 =
        SqlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(10)).unwrap();
    let n2 = SqlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(10)).unwrap();

    // 5th PG connection receives typed FATAL 53300 (too_many_connections).
    let mut pg_over = PgClient::connect_plain(pg_addr);
    let err = pg_over
        .try_log_in(PG_USER, PG_PASS)
        .expect_err("5th PG connection must be refused 53300");
    assert!(err.contains(&(b'S', "FATAL".to_owned())), "{err:?}");
    assert!(err.contains(&(b'C', "53300".to_owned())), "{err:?}");

    // 5th native Q connection receives typed Refusal::Full.
    let native_over = SqlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(5));
    let err = native_over
        .err()
        .expect("5th native Q connection must be refused Full");
    assert!(
        matches!(err.downcast_ref::<Refusal>(), Some(Refusal::Full { .. })),
        "expected Refusal::Full, got: {err:#}"
    );

    // Active sessions keep working cleanly.
    let (_, rows) = pg1.query_rows("SELECT 42");
    assert_eq!(rows, vec![vec![Some("42".into())]]);
    let t = n1.read(st("SELECT 99", vec![])).unwrap();
    assert_eq!(t.rows, vec![vec![Value::Integer(99)]]);

    // Release 1 slot -> new session is immediately admitted!
    pg2.close();
    drop(n2);
    let mut pg3 = PgClient::connect_plain(pg_addr);
    pg3.log_in();
    let (_, rows) = pg3.query_rows("SELECT 7");
    assert_eq!(rows, vec![vec![Some("7".into())]]);

    // Open and close 32 sessions sequentially without changing shard count (0 thread-per-conn).
    pg3.close();
    for _ in 0..32 {
        let mut c = PgClient::connect_plain(pg_addr);
        c.log_in();
        let (_, r) = c.query_rows("SELECT 1");
        assert_eq!(r, vec![vec![Some("1".into())]]);
        c.close();
    }
    assert_eq!(daemon.shard_count(), 2);

    pg1.close();
    drop(n1);
    daemon.shutdown().unwrap();
}

// =============================================================================
// S11.1.3 — Embedded <-> Binary Interoperability
// =============================================================================

#[test]
fn s11_1_3_embedded_binary_interoperability() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("state.db");
    let pg_db_path = dir.path().join("postgres.db");

    // 1. Populate `<dir>/state.db` directly via embedded Rust API (zero daemon) AND
    // populate `<dir>/postgres.db` directly via embedded `amphora sql --dialect postgres`!
    {
        let db = Database::open(&db_path, until()).unwrap();
        db.call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch(
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL, balance REAL);
                 INSERT INTO accounts VALUES (1, 'alice', 100.5);
                 INSERT INTO accounts VALUES (2, 'bob', 250.25);",
            )?;
            Ok(())
        })
        .unwrap();
    }
    let pg_seed_cli = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            pg_db_path.to_str().unwrap(),
            "--dialect",
            "postgres",
            "CREATE TABLE accounts (id int not null, acct_name text not null, balance bigint not null);
             INSERT INTO accounts (id, acct_name, balance) VALUES (1, 'alice', 100);
             INSERT INTO accounts (id, acct_name, balance) VALUES (2, 'bob', 250);",
        ])
        .output()
        .unwrap();
    assert_eq!(
        pg_seed_cli.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&pg_seed_cli.stderr)
    );

    // 2. Start unified daemon over the exact same directory.
    let daemon = Daemon::start(base_spec(dir.path())).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    let local_path = daemon.local_path().unwrap().to_path_buf();

    // Verify identical rows, PG 19 catalog metadata, and exact PG 19 OIDs over PG wire.
    let mut pg = PgClient::connect_plain(pg_addr);
    pg.log_in();
    let (cols, rows) = pg.query_rows("SELECT id, acct_name, balance FROM accounts ORDER BY id");
    assert_eq!(
        cols,
        vec![
            ("id".to_owned(), 23),        // INT4OID
            ("acct_name".to_owned(), 25), // TEXTOID
            ("balance".to_owned(), 20),   // INT8OID
        ]
    );
    assert_eq!(
        rows,
        vec![
            vec![Some("1".into()), Some("alice".into()), Some("100".into())],
            vec![Some("2".into()), Some("bob".into()), Some("250".into())],
        ]
    );
    let (_, catalog_rows) =
        pg.query_rows("SELECT relname FROM pg_class WHERE relname = 'accounts'");
    assert_eq!(catalog_rows, vec![vec![Some("accounts".into())]]);

    // Query SQLite `state.db` via `amphora sql` CLI against the running daemon's local socket.
    let cli_live = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            local_path.to_str().unwrap(),
            "SELECT id, name FROM accounts ORDER BY id",
        ])
        .output()
        .unwrap();
    assert_eq!(
        cli_live.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&cli_live.stderr)
    );
    let live_out = String::from_utf8(cli_live.stdout).unwrap();
    assert!(
        live_out.contains("alice") && live_out.contains("bob"),
        "{live_out}"
    );

    // Write a third row through PG wire AND a third row through local owner, then shut down cleanly.
    pg.query("INSERT INTO accounts (id, acct_name, balance) VALUES (3, 'carol', 500)");
    pg.close();
    let mut local = LocalOwnerClient::connect(&local_path, Duration::from_secs(10)).unwrap();
    local
        .write(vec![st(
            "INSERT INTO accounts VALUES (3, 'carol', 500.0)",
            vec![],
        )])
        .unwrap();
    drop(local);
    daemon.shutdown().unwrap();

    // 3. Query BOTH `state.db` (SQLite) AND `postgres.db` (PostgreSQL 19) directly via embedded CLI
    // and embedded Rust API (zero daemon!).
    let cli_embedded_sqlite = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            db_path.to_str().unwrap(),
            "--dialect",
            "sqlite",
            "SELECT count(*) FROM accounts",
        ])
        .output()
        .unwrap();
    assert_eq!(
        cli_embedded_sqlite.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&cli_embedded_sqlite.stderr)
    );
    let emb_sqlite_out = String::from_utf8(cli_embedded_sqlite.stdout).unwrap();
    assert!(emb_sqlite_out.contains('3'), "{emb_sqlite_out}");

    let cli_embedded_pg = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            pg_db_path.to_str().unwrap(),
            "--dialect",
            "postgres",
            "SELECT count(*) FROM accounts",
        ])
        .output()
        .unwrap();
    assert_eq!(
        cli_embedded_pg.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&cli_embedded_pg.stderr)
    );
    let emb_pg_out = String::from_utf8(cli_embedded_pg.stdout).unwrap();
    assert!(emb_pg_out.contains('3'), "{emb_pg_out}");

    let reopened = Database::open(&db_path, until()).unwrap();
    let count: i64 = reopened
        .query_local(until(), |c| {
            Ok(c.query_row("SELECT count(*) FROM accounts", [], |r| r.get(0usize))?)
        })
        .unwrap();
    assert_eq!(count, 3);
}

// =============================================================================
// S11.1.4 — Local Owner Handoff over `hyper_rt::local`
// =============================================================================

#[test]
fn s11_1_4_local_owner_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut spec = base_spec(dir.path());
    spec.pg_listen = None;
    spec.native_listen = None;
    spec.metrics_listen = None;
    let daemon = Daemon::start(spec).unwrap();
    let sock_path = daemon.local_path().unwrap().to_path_buf();

    // Owner writes directly on the canonical Database.
    daemon
        .database()
        .call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch(
                "CREATE TABLE handoff (id INTEGER PRIMARY KEY, who TEXT);
                 INSERT INTO handoff VALUES (1, 'owner');",
            )?;
            Ok(())
        })
        .unwrap();

    // Second client attaches via hyper_rt::local without opening a second conflicting engine.
    let mut client = LocalOwnerClient::connect(&sock_path, Duration::from_secs(10)).unwrap();
    let read = client
        .read(st("SELECT id, who FROM handoff ORDER BY id", vec![]))
        .unwrap();
    assert_eq!(
        read.rows,
        vec![vec![Value::Integer(1), Value::Text("owner".into())]]
    );

    // Client writes through the owner; owner immediately observes it.
    client
        .write(vec![st(
            "INSERT INTO handoff VALUES (2, 'local-client')",
            vec![],
        )])
        .unwrap();

    let seen_by_owner: i64 = daemon
        .database()
        .query_local(until(), |c| {
            Ok(c.query_row("SELECT count(*) FROM handoff", [], |r| r.get(0usize))?)
        })
        .unwrap();
    assert_eq!(seen_by_owner, 2);

    // CLI `amphora sql <data_dir>` auto-detects `<data_dir>/amphora.sock` and hands off cleanly!
    let cli = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            dir.path().to_str().unwrap(),
            "SELECT who FROM handoff ORDER BY id",
        ])
        .output()
        .unwrap();
    assert_eq!(
        cli.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&cli.stderr)
    );
    let out = String::from_utf8(cli.stdout).unwrap();
    assert!(
        out.contains("owner") && out.contains("local-client"),
        "{out}"
    );

    // Connecting to a missing local endpoint returns a clean error, never panics.
    assert!(
        LocalOwnerClient::connect(&dir.path().join("missing.sock"), Duration::from_secs(1))
            .is_err()
    );

    drop(client);
    daemon.shutdown().unwrap();
}

// =============================================================================
// S11.2.2 — Live PG TLS & Peer/Native mTLS Certificate Rotation
// =============================================================================

#[test]
fn s11_2_2_live_pg_and_peer_tls_cert_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let ca = TestCa::new();
    let (tls1, cert1_der) = ca.issue(dir.path(), "server");
    let (client_tls, _) = ca.issue(dir.path(), "client");

    let mut spec = base_spec(dir.path());
    spec.tls = Some(tls1.clone());
    let daemon = Daemon::start(spec).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    let native_addr = daemon.native_addr().unwrap();
    let metrics_addr = daemon.metrics_addr().unwrap();

    // Open active connections BEFORE rotation:
    // 0. Plaintext PG login MUST be refused with FATAL 28000 when TLS is configured (PgTlsMode::Require).
    let mut pg_plain = PgClient::connect_plain(pg_addr);
    let plain_err = pg_plain
        .try_log_in(PG_USER, PG_PASS)
        .expect_err("plaintext PG login must be refused when TLS is required");
    assert!(
        plain_err.contains(&(b'S', "FATAL".to_owned())),
        "{plain_err:?}"
    );
    assert!(
        plain_err.contains(&(b'C', "28000".to_owned())),
        "{plain_err:?}"
    );

    // 1. PG SSLRequest + SCRAM-SHA-256-PLUS
    let mut pg_ssl = PgClient::connect_ssl_request(pg_addr, &ca.ca_pem);
    assert_eq!(
        pg_ssl.server_cert_der.as_deref(),
        Some(cert1_der.as_slice())
    );
    pg_ssl.log_in();
    pg_ssl.query("CREATE TABLE rot (id int not null, phase text not null)");
    pg_ssl.query("INSERT INTO rot (id, phase) VALUES (1, 'before')");

    // 2. PG Direct TLS (ALPN postgresql) + SCRAM-SHA-256-PLUS
    let mut pg_direct = PgClient::connect_direct_tls(pg_addr, &ca.ca_pem);
    assert_eq!(
        pg_direct.server_cert_der.as_deref(),
        Some(cert1_der.as_slice())
    );
    pg_direct.log_in();

    // 3. Native mTLS connection (ALPN amphora-serve) on `state.db`
    let client_keys = Keys::from_tls_files(
        secret_bytes(),
        &serve::TlsFiles {
            cert: client_tls.cert.clone(),
            key: client_tls.key.clone(),
            roots: client_tls.roots.clone().unwrap(),
        },
    )
    .unwrap();
    let mut native_active = NativeControlClient::connect(
        &native_addr.to_string(),
        &client_keys,
        Duration::from_secs(10),
    )
    .unwrap();
    native_active
        .ask("exec CREATE TABLE rot_native (id INTEGER PRIMARY KEY, phase TEXT); INSERT INTO rot_native VALUES (1, 'before');")
        .unwrap();
    assert_eq!(
        native_active
            .ask("count SELECT count(*) FROM rot_native")
            .unwrap(),
        "1"
    );

    // Failed reload (corrupt cert file) must fail closed and keep cert #1 active!
    let backup_pem = std::fs::read(&tls1.cert).unwrap();
    std::fs::write(&tls1.cert, b"not a valid PEM certificate").unwrap();
    assert!(daemon.reload_tls().is_err());
    std::fs::write(&tls1.cert, &backup_pem).unwrap();

    // Rotate server cert+key files in place to cert #2 (same CA, distinct leaf cert/key).
    let (tls2_tmp, cert2_der) = ca.issue(dir.path(), "server-next");
    assert_ne!(cert1_der, cert2_der);
    std::fs::copy(&tls2_tmp.cert, &tls1.cert).unwrap();
    std::fs::copy(&tls2_tmp.key, &tls1.key).unwrap();

    // Trigger live zero-downtime reload!
    daemon.reload_tls().unwrap();

    // Existing active connections stay alive uninterrupted!
    pg_ssl.query("INSERT INTO rot (id, phase) VALUES (2, 'active-after-rotate')");
    let (_, direct_rows) = pg_direct.query_rows("SELECT count(*) FROM rot");
    assert_eq!(direct_rows, vec![vec![Some("2".into())]]);
    native_active
        .ask("exec INSERT INTO rot_native VALUES (2, 'active-after-rotate');")
        .unwrap();
    assert_eq!(
        native_active
            .ask("count SELECT count(*) FROM rot_native")
            .unwrap(),
        "2"
    );

    // New PG SSLRequest & Direct TLS connections IMMEDIATELY present cert #2 and pass SCRAM-PLUS!
    let mut pg_new_ssl = PgClient::connect_ssl_request(pg_addr, &ca.ca_pem);
    assert_eq!(
        pg_new_ssl.server_cert_der.as_deref(),
        Some(cert2_der.as_slice()),
        "new SSLRequest handshake must serve rotated cert #2"
    );
    pg_new_ssl.log_in();
    let (_, rows) = pg_new_ssl.query_rows("SELECT count(*) FROM rot");
    assert_eq!(rows, vec![vec![Some("2".into())]]);

    let mut pg_new_direct = PgClient::connect_direct_tls(pg_addr, &ca.ca_pem);
    assert_eq!(
        pg_new_direct.server_cert_der.as_deref(),
        Some(cert2_der.as_slice()),
        "new Direct TLS handshake must serve rotated cert #2"
    );
    pg_new_direct.log_in();
    let (_, rows2) = pg_new_direct.query_rows("SELECT count(*) FROM rot");
    assert_eq!(rows2, vec![vec![Some("2".into())]]);

    // New native mTLS connection succeeds against rotated server cert too!
    let mut native_new = NativeControlClient::connect(
        &native_addr.to_string(),
        &client_keys,
        Duration::from_secs(10),
    )
    .unwrap();
    assert_eq!(
        native_new
            .ask("count SELECT count(*) FROM rot_native")
            .unwrap(),
        "2"
    );

    // Verify /metrics recorded both ok and error reload attempts.
    let (code, _, body) = http_request(metrics_addr, "GET", "/metrics");
    assert_eq!(code, 200);
    assert!(
        body.contains("amphora_daemon_tls_reloads_total{outcome=\"ok\"} 1"),
        "{body}"
    );
    assert!(
        body.contains("amphora_daemon_tls_reloads_total{outcome=\"error\"} 1"),
        "{body}"
    );

    // Also test standalone `postgres::listener::Listener::with_tls` directly with live reload!
    let standalone_dir = tempfile::tempdir().unwrap();
    let pg_tls = PgTls::from_pem_files(&tls1.cert, &tls1.key).unwrap();
    let db = amphora::postgres::execute::Database::open(
        standalone_dir
            .path()
            .join("standalone.db")
            .to_str()
            .unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    struct Unlimited;
    impl Readings for Unlimited {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(u64::MAX),
                resident: None,
            }
        }
    }
    let listener = Listener::new(pg_roles(), db, Budget::new(Box::new(Unlimited)), 4)
        .unwrap()
        .with_tls(pg_tls.clone());
    assert_eq!(pg_tls.generation(), 0);
    pg_tls.reload().unwrap();
    assert_eq!(pg_tls.generation(), 1);
    drop(listener);

    pg_ssl.close();
    pg_direct.close();
    pg_new_ssl.close();
    pg_new_direct.close();
    drop(native_active);
    drop(native_new);
    daemon.shutdown().unwrap();
}

/// Requirement citations: `AC-PG.1.4`, `T-PG.1.4`. PostgreSQL 19 `ProcessStartupPacket`
/// (`src/backend/tcop/backend_startup.c`): bytes a client sends together with its `SSLRequest`
/// precede the handshake unencrypted, so the connection ends FATAL 08P01 and they are never read
/// as protocol; a client that waits for the answer still upgrades and logs in.
#[test]
fn pg_plaintext_pipelined_after_ssl_request_is_refused_08p01() {
    let dir = tempfile::tempdir().unwrap();
    let ca = TestCa::new();
    let (tls, _) = ca.issue(dir.path(), "server");
    let mut spec = base_spec(dir.path());
    spec.tls = Some(tls);
    let daemon = Daemon::start(spec).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();

    let mut tcp = StdTcpStream::connect_timeout(&pg_addr, Duration::from_secs(5)).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut sent = 8u32.to_be_bytes().to_vec();
    sent.extend_from_slice(&80_877_103u32.to_be_bytes());
    sent.extend_from_slice(&pg_startup_packet(PG_USER));
    tcp.write_all(&sent).unwrap();
    let mut answered = Vec::new();
    let mut chunk = [0u8; 4096];
    let ended = loop {
        match tcp.read(&mut chunk) {
            Ok(0) => break Ok(()),
            Ok(n) => answered.extend_from_slice(&chunk[..n]),
            Err(error) => break Err(error.kind()),
        }
    };
    assert_eq!(answered.first(), Some(&b'E'), "answer: {answered:?}");
    assert_eq!(ended, Ok(()), "the refusal ends in a close, not a reset");
    let len = usize::try_from(u32::from_be_bytes(answered[1..5].try_into().unwrap())).unwrap();
    assert_eq!(answered.len(), len + 1, "nothing follows the refusal");
    let fields = pg_error_fields(&answered[5..]);
    assert!(fields.contains(&(b'S', "FATAL".to_owned())), "{fields:?}");
    assert!(fields.contains(&(b'C', "08P01".to_owned())), "{fields:?}");

    let mut waited = PgClient::connect_ssl_request(pg_addr, &ca.ca_pem);
    waited.log_in();
    drop(waited);
    daemon.shutdown().unwrap();
}

/// What a daemon at `pg_addr` answers an encryption request (`code`: 80877103 `SSLRequest`, 80877104
/// `GSSENCRequest`) sent together with a StartupMessage and a Query: every byte it wrote, and how
/// the connection ended.
fn answer_to_pipelined_negotiation(
    pg_addr: SocketAddr,
    code: u32,
    padding: usize,
) -> (Vec<u8>, Result<(), std::io::ErrorKind>) {
    let mut tcp = StdTcpStream::connect_timeout(&pg_addr, Duration::from_secs(5)).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut sent = 8u32.to_be_bytes().to_vec();
    sent.extend_from_slice(&code.to_be_bytes());
    sent.extend_from_slice(&pg_startup_packet(PG_USER));
    let mut query = b"SELECT 1".to_vec();
    if padding > 0 {
        query.extend_from_slice(b" --");
        query.resize(query.len() + padding, b'x');
    }
    query.push(0);
    sent.push(b'Q');
    sent.extend_from_slice(&u32::try_from(4 + query.len()).unwrap().to_be_bytes());
    sent.extend_from_slice(&query);
    tcp.write_all(&sent).unwrap();
    let mut answered = Vec::new();
    let mut chunk = [0u8; 4096];
    let ended = loop {
        match tcp.read(&mut chunk) {
            Ok(0) => break Ok(()),
            Ok(n) => answered.extend_from_slice(&chunk[..n]),
            Err(error) => break Err(error.kind()),
        }
    };
    (answered, ended)
}

/// `answer_to_pipelined_negotiation`'s `padding`: bytes of a comment in the Query, so what came
/// with the request is more than PostgreSQL's one read takes (`PQ_RECV_BUFFER_SIZE`, 8192 bytes,
/// REL_19_0 src/backend/libpq/pqcomm.c) and less than two.
const PAST_ONE_READ: usize = 12 * 1024;

/// The answer of [`answer_to_pipelined_negotiation`] is PostgreSQL 19's refusal alone: one FATAL
/// 08P01 ErrorResponse (never `N`, `S` or `G`, nothing of the StartupMessage or the Query), then a
/// close, not a reset.
fn assert_refused_08p01(answered: &[u8], ended: Result<(), std::io::ErrorKind>) {
    assert_eq!(answered.first(), Some(&b'E'), "answer: {answered:?}");
    assert_eq!(ended, Ok(()), "the refusal ends in a close, not a reset");
    let len = usize::try_from(u32::from_be_bytes(answered[1..5].try_into().unwrap())).unwrap();
    assert_eq!(answered.len(), len + 1, "nothing follows the refusal");
    let fields = pg_error_fields(&answered[5..]);
    assert!(fields.contains(&(b'S', "FATAL".to_owned())), "{fields:?}");
    assert!(fields.contains(&(b'C', "08P01".to_owned())), "{fields:?}");
}

/// Requirement citations: `AC-PG.1.4`, `T-PG.1.4`. PostgreSQL 19 `ProcessStartupPacket`
/// (`src/backend/tcop/backend_startup.c`) refuses bytes that came with an encryption request
/// FATAL 08P01 whatever it answers the request: `N` to an `SSLRequest` on a server without TLS
/// too, and to every `GSSENCRequest` (no GSSAPI here). Do: on a daemon without TLS, send each
/// request pipelined with a StartupMessage and `SELECT 1`, and again with more than PostgreSQL's one
/// read of bytes (REV-PG-W1B-R2 #6). Expect: the refusal alone, closed, never reset. Do: send the
/// `SSLRequest` alone, wait for its `N`, then log in. Expect: a session.
#[test]
fn pg_plaintext_pipelined_after_ssl_or_gssenc_request_without_tls_is_refused_08p01() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(base_spec(dir.path())).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    for code in [80_877_103u32, 80_877_104] {
        for padding in [0, PAST_ONE_READ] {
            let (answered, ended) = answer_to_pipelined_negotiation(pg_addr, code, padding);
            assert_refused_08p01(&answered, ended);
        }
    }

    let mut waited = StdTcpStream::connect_timeout(&pg_addr, Duration::from_secs(5)).unwrap();
    waited
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut request = 8u32.to_be_bytes().to_vec();
    request.extend_from_slice(&80_877_103u32.to_be_bytes());
    waited.write_all(&request).unwrap();
    let mut answer = [0u8; 1];
    waited.read_exact(&mut answer).unwrap();
    assert_eq!(answer, [b'N']);
    drop(waited);
    let mut plain = PgClient::connect_plain(pg_addr);
    plain.log_in();
    drop(plain);
    daemon.shutdown().unwrap();
}

/// Requirement citations: `AC-PG.1.4`, `T-PG.1.4`. As
/// [`pg_plaintext_pipelined_after_ssl_or_gssenc_request_without_tls_is_refused_08p01`], on a
/// daemon with TLS: a `GSSENCRequest` is answered `N` there too, and bytes that came with it are
/// refused FATAL 08P01; so are more than one read of bytes sent with an `SSLRequest`, never reset.
#[test]
fn pg_plaintext_pipelined_after_gssenc_request_with_tls_is_refused_08p01() {
    let dir = tempfile::tempdir().unwrap();
    let ca = TestCa::new();
    let (tls, _) = ca.issue(dir.path(), "server");
    let mut spec = base_spec(dir.path());
    spec.tls = Some(tls);
    let daemon = Daemon::start(spec).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    for code in [80_877_104u32, 80_877_103] {
        for padding in [0, PAST_ONE_READ] {
            let (answered, ended) = answer_to_pipelined_negotiation(pg_addr, code, padding);
            assert_refused_08p01(&answered, ended);
        }
    }
    daemon.shutdown().unwrap();
}

// =============================================================================
// S11.2.3 — Graceful Stop, Drain, /readyz 503, Leadership Transfer & Crash Drill
// =============================================================================

#[test]
fn s11_2_3_graceful_stop_and_abrupt_kill_recovery() {
    // Part A: Graceful drain transitions /readyz -> 503 and refuses new sessions with 57P01 / ShuttingDown.
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(base_spec(dir.path())).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    let native_addr = daemon.native_addr().unwrap();
    let metrics_addr = daemon.metrics_addr().unwrap();

    let (hz, _, _) = http_request(metrics_addr, "GET", "/healthz");
    let (rz, _, _) = http_request(metrics_addr, "GET", "/readyz");
    assert_eq!((hz, rz), (200, 200));

    let mut pg = PgClient::connect_plain(pg_addr);
    pg.log_in();
    pg.query("CREATE TABLE durable_t (id int not null, v text not null)");
    for i in 1..=10 {
        pg.query(&format!(
            "INSERT INTO durable_t (id, v) VALUES ({i}, 'row-{i}')"
        ));
    }
    pg.close();

    let keys_pre = Keys::plain(secret_bytes());
    let mut native_pre =
        SqlClient::connect(&native_addr.to_string(), &keys_pre, Duration::from_secs(10)).unwrap();
    let mut pre_stmts = vec![st(
        "CREATE TABLE durable_t (id INTEGER PRIMARY KEY, v TEXT)",
        vec![],
    )];
    for i in 1..=10 {
        pre_stmts.push(st(
            "INSERT INTO durable_t (id, v) VALUES (?1, ?2)",
            vec![Value::Integer(i), Value::Text(format!("row-{i}"))],
        ));
    }
    native_pre.write(pre_stmts).unwrap();
    drop(native_pre);

    // Hold an explicit in-flight guard and trigger draining.
    let guard = daemon.lifecycle().enter_in_flight().unwrap();
    assert!(daemon.lifecycle().begin_shutdown());
    assert_eq!(daemon.lifecycle().state(), LifecycleState::Draining);
    assert_eq!(
        daemon.lifecycle().enter_in_flight().unwrap_err(),
        Refused::ShuttingDown
    );

    // During drain: /healthz stays 200, /readyz flips immediately to 503!
    let (hz_drain, _, _) = http_request(metrics_addr, "GET", "/healthz");
    let (rz_drain, _, rz_body) = http_request(metrics_addr, "GET", "/readyz");
    assert_eq!(hz_drain, 200);
    assert_eq!(rz_drain, 503);
    assert!(rz_body.contains("draining"), "{rz_body}");

    // New PG connection during drain receives typed FATAL 57P01.
    let mut refused_pg = PgClient::connect_plain(pg_addr);
    let err = refused_pg
        .try_log_in(PG_USER, PG_PASS)
        .expect_err("draining daemon must refuse new PG login with 57P01");
    assert!(err.contains(&(b'C', "57P01".to_owned())), "{err:?}");

    // New native Q connection during drain is refused cleanly.
    let keys = Keys::plain(secret_bytes());
    let refused_native =
        SqlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(5));
    assert!(refused_native.is_err());

    // Release in-flight guard and finish clean shutdown.
    drop(guard);
    daemon.shutdown().unwrap();

    // Reopen embedded (`state.db` AND `postgres.db`) and verify all 10 commits survived in both!
    {
        let db = Database::open(&dir.path().join("state.db"), until()).unwrap();
        let n: i64 = db
            .query_local(until(), |c| {
                Ok(c.query_row("SELECT count(*) FROM durable_t", [], |r| r.get(0usize))?)
            })
            .unwrap();
        assert_eq!(n, 10);

        let pg_check = Command::new(env!("CARGO_BIN_EXE_amphora"))
            .args([
                "sql",
                dir.path().join("postgres.db").to_str().unwrap(),
                "--dialect",
                "postgres",
                "SELECT count(*) FROM durable_t",
            ])
            .output()
            .unwrap();
        assert_eq!(pg_check.status.code(), Some(0));
        assert!(
            String::from_utf8(pg_check.stdout).unwrap().contains("10"),
            "all 10 PG rows must survive clean shutdown"
        );
    }

    // Part B: Replicated 3-node graceful leadership transfer via ReplicaHandle::transfer_any
    // AND learned outgoing_limits() (proving OUTGOING_MESSAGES = 4096 is retired).
    let cluster_dir = tempfile::tempdir().unwrap();
    let secret_file = cluster_dir.path().join("secret");
    std::fs::write(
        &secret_file,
        "0123456789abcdef0123456789abcdef-cluster-secret\n",
    )
    .unwrap();
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let members: Vec<serve::Member> = (1..=3)
        .map(|id| serve::Member {
            node: id,
            addr: format!("127.0.0.1:{}", free_port()),
        })
        .collect();
    let mut nodes = Vec::new();
    for m in &members {
        let mut s = base_spec(&cluster_dir.path().join(format!("n{}", m.node)));
        s.pg_listen = None;
        s.local_owner = None;
        s.metrics_listen = None;
        s.native_listen = Some(m.addr.parse().unwrap());
        s.cluster = ClusterMode::Replicated {
            node_id: m.node,
            voters: vec![1, 2, 3],
            peers: members.clone(),
            region: None,
            durability: amphora_api::replication::Durability::Persisted,
            quorum_guard: false,
        };
        s.cores = Some(1);
        nodes.push(Daemon::start(s).unwrap());
    }
    let leader_status = nodes[0]
        .database()
        .replica()
        .unwrap()
        .wait_leader(0, until())
        .unwrap();
    let leader_idx = usize::try_from(leader_status.leader - 1).unwrap();
    let leader_replica = nodes[leader_idx].database().replica().unwrap();
    // Learned outgoing_limits() is live and positive.
    let limits = leader_replica.outgoing_limits().unwrap();
    assert!(limits.messages >= 1 && limits.bytes > 0, "{limits:?}");

    // Write on leader, then gracefully shut down the leader -> triggers transfer_any!
    nodes[leader_idx]
        .database()
        .call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch(
                "CREATE TABLE repl (id INTEGER PRIMARY KEY); INSERT INTO repl VALUES (1);",
            )?;
            Ok(())
        })
        .unwrap();
    let old_leader = leader_status.leader;
    let leader_node = nodes.remove(leader_idx);
    leader_node.shutdown().unwrap();

    // Remaining two nodes elect a new leader != old_leader and hold the committed row.
    let new_status = nodes[0]
        .database()
        .replica()
        .unwrap()
        .wait_leader(leader_status.term, until())
        .unwrap();
    assert_ne!(new_status.leader, old_leader);
    let new_leader_idx = nodes
        .iter()
        .position(|n| {
            n.database().replica().unwrap().status().unwrap().node_id == new_status.leader
        })
        .unwrap();
    let survived: i64 = nodes[new_leader_idx]
        .database()
        .query(until(), AnswerMax::fixed(), |c| {
            Ok(c.query_row("SELECT count(*) FROM repl", [], |r| r.get(0usize))?)
        })
        .unwrap();
    assert_eq!(survived, 1);
    for node in nodes {
        node.shutdown().unwrap();
    }

    // Part C: Real binary abrupt kill (`kill -9`) recovery + graceful `SIGTERM` exit 0!
    // Explicit `--sqlite-engine store` because this leg reopens `state.db` via legacy
    // `Database::open` (the default standalone `Versioned` path is verified separately below).
    let bin_dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "start",
            "--data",
            bin_dir.path().to_str().unwrap(),
            "--sqlite-engine",
            "store",
            "--pg",
            "127.0.0.1:0",
            "--listen",
            "127.0.0.1:0",
            "--metrics",
            "127.0.0.1:0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut ready_line = String::new();
    stderr.read_line(&mut ready_line).unwrap();
    assert!(
        ready_line.contains("amphora: serving"),
        "expected startup banner, got: {ready_line:?}"
    );
    let local_sock = bin_dir.path().join("amphora.sock");
    let mut local = LocalOwnerClient::connect(&local_sock, Duration::from_secs(10)).unwrap();
    local
        .write(vec![
            st("CREATE TABLE crash_t (id INTEGER PRIMARY KEY)", vec![]),
            st("INSERT INTO crash_t VALUES (101)", vec![]),
            st("INSERT INTO crash_t VALUES (102)", vec![]),
        ])
        .unwrap();
    drop(local);

    // Abrupt kill (SIGKILL / TerminateProcess)!
    child.kill().unwrap();
    let _ = child.wait().unwrap();

    // Reopen after abrupt kill: every acknowledged commit must survive!
    {
        let db = Database::open(&bin_dir.path().join("state.db"), until()).unwrap();
        let rows: Vec<i64> = db
            .query_local(until(), |c| {
                let mut stmt = c.prepare("SELECT id FROM crash_t ORDER BY id")?;
                let mut out = Vec::new();
                stmt.each([], |vals| {
                    if let Some(Value::Integer(id)) = vals.first() {
                        out.push(*id);
                    }
                    Ok(true)
                })?;
                Ok(out)
            })
            .unwrap();
        assert_eq!(rows, vec![101, 102]);
    }

    // Real binary graceful SIGTERM -> exit code 0 (Unix).
    #[cfg(unix)]
    {
        let mut child2 = Command::new(env!("CARGO_BIN_EXE_amphora"))
            .args([
                "start",
                "--data",
                bin_dir.path().to_str().unwrap(),
                "--pg",
                "127.0.0.1:0",
                "--listen",
                "127.0.0.1:0",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr2 = BufReader::new(child2.stderr.take().unwrap());
        let mut line2 = String::new();
        stderr2.read_line(&mut line2).unwrap();
        assert!(line2.contains("amphora: serving"), "{line2:?}");
        let pid = child2.id();
        let kill_status = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .unwrap();
        assert!(kill_status.success());
        let exit = child2.wait().unwrap();
        assert_eq!(exit.code(), Some(0), "SIGTERM must exit cleanly with 0");
    }
}

/// REV-MAIN-L134-L136 P1 (AC-T1.8.5; docs/design/replication.md, "A planned stop"): a whole
/// replicated cluster stopped together serves again at once. Do: three daemons in the replicated
/// class, each its own fate; on `state` and on `postgres`, write until a held quorum, some member's
/// memory counted, committed at the leader, so that the followers' promises stand; stop all three
/// together at once, and start them again on their folders. Expect: every stop clean, a leader for
/// both groups, and on every node every row written to each.
#[test]
fn a_replicated_cluster_stopped_together_serves_every_row_once_started_again() {
    let dir = tempfile::tempdir().unwrap();
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let members: Vec<serve::Member> = (1..=3)
        .map(|node| serve::Member {
            node,
            addr: format!("127.0.0.1:{}", free_port()),
        })
        .collect();
    let start = || -> Vec<Daemon> {
        let nodes: Vec<Daemon> = members
            .iter()
            .map(|member| {
                let mut spec = base_spec(&dir.path().join(format!("n{}", member.node)));
                spec.local_owner = None;
                spec.metrics_listen = None;
                spec.native_listen = Some(member.addr.parse().unwrap());
                spec.cluster = ClusterMode::Replicated {
                    node_id: member.node,
                    voters: vec![1, 2, 3],
                    peers: members.clone(),
                    region: None,
                    durability: amphora_api::replication::Durability::Replicated(
                        amphora_api::replication::Fates {
                            of: vec![(1, 1), (2, 2), (3, 3)],
                            spanning: 2,
                        },
                    ),
                    quorum_guard: false,
                };
                spec.cores = Some(1);
                Daemon::start(spec).unwrap()
            })
            .collect();
        for node in &nodes {
            for replica in [node.database().replica(), node.pg_replica()] {
                replica.unwrap().wait_leader(0, until()).unwrap();
            }
        }
        nodes
    };
    let pg = |node: &Daemon| {
        let mut client = PgClient::connect_plain(node.pg_addr().unwrap());
        client.log_in();
        client
    };

    let nodes = start();
    let leads = |of: &dyn Fn(&Daemon) -> amphora::replication::ReplicaHandle| {
        let deadline = until();
        let leader = of(&nodes[0]).wait_leader(0, deadline).unwrap().leader;
        &nodes[usize::try_from(leader - 1).unwrap()]
    };
    let state_leader = leads(&|node| node.database().replica().unwrap());
    let pg_leader = leads(&|node| node.pg_replica().unwrap());
    let mut on_pg = pg(pg_leader);
    on_pg.query_rows("CREATE TABLE kept (id bigint NOT NULL)");
    let held = |node: &Daemon, postgres: bool| {
        let replica = if postgres {
            node.pg_replica()
        } else {
            node.database().replica()
        };
        replica.unwrap().counters().commits_held
    };
    state_leader
        .database()
        .call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch("CREATE TABLE kept (id INTEGER PRIMARY KEY)")?;
            Ok(())
        })
        .unwrap();
    let deadline = until();
    let mut rows = 0_i64;
    while held(state_leader, false) == 0 || held(pg_leader, true) == 0 {
        assert!(Instant::now() < deadline, "no held commit in {rows} writes");
        rows += 1;
        let id = rows;
        state_leader
            .database()
            .call(until(), AnswerMax::fixed(), move |c| {
                c.execute_batch(&format!("INSERT INTO kept VALUES ({id})"))?;
                Ok(())
            })
            .unwrap();
        on_pg.query_rows(&format!("INSERT INTO kept VALUES ({id})"));
    }
    on_pg.close();

    let stopping: Vec<_> = nodes
        .into_iter()
        .map(|node| std::thread::spawn(move || node.shutdown().map(drop)))
        .collect();
    for stopped in stopping {
        stopped.join().unwrap().unwrap();
    }

    let nodes = start();
    for node in &nodes {
        let on_state: i64 = node
            .database()
            .query(until(), AnswerMax::fixed(), |c| {
                Ok(c.query_row("SELECT count(*) FROM kept", [], |r| r.get(0usize))?)
            })
            .unwrap();
        assert_eq!(on_state, rows);
        let mut client = pg(node);
        assert_eq!(
            client.query_rows("SELECT count(*) FROM kept").1,
            vec![vec![Some(rows.to_string())]]
        );
        client.close();
    }
    for node in nodes {
        node.shutdown().unwrap();
    }
}

/// AC-T1.1.1 (a commit `amphora start --pg` acknowledges is durable: its daemon sessions fence
/// every answer on the group-commit flush; REV-W2-4C-GEMINI P0). Do: on a real daemon, seed a
/// row and stop cleanly; start again and change it by a Query and by a prepared UPDATE's Bind,
/// Execute and Sync, reading it back by a prepared point SELECT's; kill the daemon (`SIGKILL`) as
/// soon as the last answer is read. Expect: each change acknowledged, the paired read answering
/// the first, and after a restart both changes there.
#[cfg(unix)]
#[test]
fn an_acknowledged_pg_commit_survives_an_abrupt_kill_of_the_daemon() {
    let data = tempfile::tempdir().unwrap();
    let start = || {
        let port = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let pg = format!("127.0.0.1:{port}");
        let mut child = Command::new(env!("CARGO_BIN_EXE_amphora"))
            .args([
                "start",
                "--data",
                data.path().to_str().unwrap(),
                "--pg",
                pg.as_str(),
                "--listen",
                "off",
                "--local",
                "off",
                "--metrics",
                "off",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // The daemon's stderr stays open while it runs: a closed pipe would fail its writes.
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut banner = String::new();
        stderr.read_line(&mut banner).unwrap();
        assert!(banner.contains("amphora: serving"), "{banner:?}");
        let mut client = PgClient::connect_plain(SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
        client.try_log_in("amphora", "amphora").unwrap();
        (child, client, stderr)
    };
    let balance = |client: &mut PgClient| -> Vec<Vec<Option<String>>> {
        client
            .query_rows("SELECT balance FROM accounts WHERE id = 1")
            .1
    };

    let (mut child, mut client, _stderr) = start();
    client.query("CREATE TABLE accounts(id int NOT NULL, balance int NOT NULL)");
    client.query("INSERT INTO accounts(id, balance) VALUES (1, 100)");
    client.close();
    let stopped = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(stopped.success());
    assert_eq!(child.wait().unwrap().code(), Some(0));

    let (mut child, mut client, _stderr) = start();
    assert_eq!(balance(&mut client), vec![vec![Some("100".to_owned())]]);
    let ack = client.query("UPDATE accounts SET balance = 999 WHERE id = 1");
    assert!(
        ack.iter()
            .any(|(tag, body)| *tag == b'C' && body == b"UPDATE 1\0"),
        "{ack:?}"
    );
    let mut prepare = pg_frontend(
        b'P',
        b"upd\0UPDATE accounts SET balance = balance + 1 WHERE id = 1\0\0\0",
    );
    prepare.extend(pg_frontend(
        b'P',
        b"sel\0SELECT balance FROM accounts WHERE id = 1\0\0\0",
    ));
    prepare.extend(pg_frontend(b'S', b""));
    client.send(&prepare);
    while client.recv().expect("Parse answered").0 != b'Z' {}
    let unit = |name: &[u8]| {
        let mut bind = vec![0];
        bind.extend_from_slice(name);
        bind.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0]);
        let mut unit = pg_frontend(b'B', &bind);
        unit.extend(pg_frontend(b'E', &[0, 0, 0, 0, 0]));
        unit.extend(pg_frontend(b'S', b""));
        unit
    };
    client.send(&[unit(b"sel"), unit(b"upd")].concat());
    let mut answers = Vec::new();
    let mut ready = 0;
    while ready < 2 {
        let message = client.recv().expect("the units answered");
        ready += usize::from(message.0 == b'Z');
        answers.push(message);
    }
    let tags: Vec<u8> = answers.iter().map(|(tag, _)| *tag).collect();
    assert_eq!(tags, b"2DCZ2CZ".to_vec(), "{answers:?}");
    assert_eq!(answers[1].1, [&[0u8, 1, 0, 0, 0, 3][..], b"999"].concat());
    assert_eq!(answers[5].1, b"UPDATE 1\0".to_vec());
    child.kill().unwrap();
    let _ = child.wait().unwrap();

    let (mut child, mut client, _stderr) = start();
    assert_eq!(
        balance(&mut client),
        vec![vec![Some("1000".to_owned())]],
        "every acknowledged commit survives the kill"
    );
    client.close();
    child.kill().unwrap();
    let _ = child.wait().unwrap();
}

// =============================================================================
// `/metrics`, `/healthz`, `/readyz` Contract + Built-in CLI (`bench`, `backup`/`restore`, `status`)
// =============================================================================

#[test]
fn metrics_healthz_readyz_contract_and_cli_commands() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(base_spec(dir.path())).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    let native_addr = daemon.native_addr().unwrap();
    let metrics_addr = daemon.metrics_addr().unwrap();
    let local_path = daemon.local_path().unwrap().to_path_buf();

    // 1. Check /healthz, /readyz, 404, 405.
    let (code, _, body) = http_request(metrics_addr, "GET", "/healthz");
    assert_eq!(code, 200);
    assert_eq!(body.trim(), "ok");

    let (code, _, body) = http_request(metrics_addr, "GET", "/readyz");
    assert_eq!(code, 200);
    assert_eq!(body.trim(), "ready");

    let (code, _, _) = http_request(metrics_addr, "GET", "/does-not-exist");
    assert_eq!(code, 404);

    let (code, _, _) = http_request(metrics_addr, "POST", "/metrics");
    assert_eq!(code, 405);

    // 2. Drive real PG + native queries and verify counter increments + OpenMetrics contract.
    let mut pg = PgClient::connect_plain(pg_addr);
    pg.log_in();
    let (_, _) = pg.query_rows("SELECT 1");
    let (_, _) = pg.query_rows("SELECT 2");
    pg.close();

    let keys = Keys::plain(secret_bytes());
    let mut native =
        SqlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(10)).unwrap();
    native.read(st("SELECT 3", vec![])).unwrap();
    drop(native);

    let (code, headers, body) = http_request(metrics_addr, "GET", "/metrics");
    assert_eq!(code, 200);
    assert!(
        headers
            .get("content-type")
            .is_some_and(|ct| ct.contains("text/plain")),
        "{headers:?}"
    );

    // Independent OpenMetrics / Prometheus validator.
    let mut help_seen = BTreeSet::new();
    let mut type_seen = BTreeSet::new();
    let mut series: BTreeMap<String, f64> = BTreeMap::new();
    let forbidden_labels = [
        "user",
        "client",
        "ip",
        "addr",
        "query",
        "sql",
        "session_id",
        "id",
    ];

    for line in body.lines().filter(|l| !l.trim().is_empty()) {
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split_whitespace().next().unwrap();
            assert!(name.starts_with("amphora_"), "non-amphora metric: {name}");
            help_seen.insert(name.to_owned());
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let mut parts = rest.split_whitespace();
            let name = parts.next().unwrap();
            let kind = parts.next().unwrap();
            assert!(matches!(kind, "counter" | "gauge" | "histogram"), "{line}");
            type_seen.insert(name.to_owned());
        } else if line.starts_with('#') {
            panic!("unexpected comment line: {line}");
        } else {
            let (metric_part, val_str) = line.rsplit_once(' ').expect("metric value pair");
            let val: f64 = val_str.parse().expect("numeric sample value");
            assert!(val.is_finite(), "non-finite metric: {line}");
            let base_name = metric_part.split('{').next().unwrap();
            assert!(base_name.starts_with("amphora_"), "{line}");
            assert!(
                help_seen.contains(base_name),
                "missing HELP for {base_name}"
            );
            assert!(
                type_seen.contains(base_name),
                "missing TYPE for {base_name}"
            );
            // Verify zero high-cardinality label keys.
            if let Some(lbls) = metric_part
                .strip_prefix(base_name)
                .and_then(|s| s.strip_prefix('{'))
                .and_then(|s| s.strip_suffix('}'))
            {
                for pair in lbls.split(',') {
                    let (k, _) = pair.split_once('=').expect("label k=v");
                    assert!(
                        !forbidden_labels.contains(&k),
                        "high-cardinality label {k:?} in {line}"
                    );
                }
            }
            series.insert(metric_part.to_owned(), val);
        }
    }

    assert!(
        *series
            .get("amphora_daemon_queries_total{protocol=\"pg\",outcome=\"ok\"}")
            .unwrap_or(&0.0)
            >= 2.0,
        "{body}"
    );
    assert!(
        *series
            .get("amphora_daemon_queries_total{protocol=\"native\",outcome=\"ok\"}")
            .unwrap_or(&0.0)
            >= 1.0,
        "{body}"
    );
    assert_eq!(series.get("amphora_daemon_up"), Some(&1.0));
    assert_eq!(series.get("amphora_daemon_ready"), Some(&1.0));
    assert!(series.contains_key("amphora_daemon_memory_held_bytes{use=\"caches\"}"));
    assert!(series.contains_key("amphora_daemon_query_duration_seconds_total{protocol=\"pg\"}"));

    // 3. CLI `amphora status <local_sock>` works against running daemon!
    let status_out = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args(["status", local_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(
        status_out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_txt = String::from_utf8(status_out.stdout).unwrap();
    assert!(status_txt.contains("ready=true"), "{status_txt}");

    daemon.shutdown().unwrap();

    // 4. Built-in `amphora bench` works standalone without `bench/` crate!
    let bench_dir = tempfile::tempdir().unwrap();
    let bench_out = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "bench",
            "--data",
            bench_dir.path().to_str().unwrap(),
            "--rows",
            "64",
        ])
        .output()
        .unwrap();
    assert_eq!(
        bench_out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&bench_out.stderr)
    );
    let bench_txt = String::from_utf8(bench_out.stdout).unwrap();
    assert!(bench_txt.contains("verified: 64/64"), "{bench_txt}");

    // 5. CLI `amphora sql --dialect postgres` works embedded without a daemon!
    let pg_emb_dir = tempfile::tempdir().unwrap();
    let pg_emb_db = pg_emb_dir.path().join("pg.db");
    let pg_sql_out = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            pg_emb_db.to_str().unwrap(),
            "--dialect",
            "postgres",
            "SELECT 1 + 2",
        ])
        .output()
        .unwrap();
    assert_eq!(
        pg_sql_out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&pg_sql_out.stderr)
    );
    assert!(String::from_utf8(pg_sql_out.stdout).unwrap().contains('3'));

    // 6. CLI `amphora backup` + `amphora restore` round-trip!
    let bk_dir = tempfile::tempdir().unwrap();
    let src_db = bk_dir.path().join("src.db");
    let archive = bk_dir.path().join("archive");
    let dst_db = bk_dir.path().join("dst.db");
    {
        let db = Database::open(&src_db, until()).unwrap();
        db.call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch(
                "CREATE TABLE bk(k INTEGER PRIMARY KEY); INSERT INTO bk VALUES (777);",
            )?;
            Ok(())
        })
        .unwrap();
    }
    let bk_out = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "backup",
            src_db.to_str().unwrap(),
            archive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        bk_out.status.code(),
        Some(0),
        "backup stderr: {}",
        String::from_utf8_lossy(&bk_out.stderr)
    );
    let rst_out = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            archive.to_str().unwrap(),
            dst_db.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        rst_out.status.code(),
        Some(0),
        "restore stderr: {}",
        String::from_utf8_lossy(&rst_out.stderr)
    );
    let restored = Database::open(&dst_db, until()).unwrap();
    let val: i64 = restored
        .query_local(until(), |c| {
            Ok(c.query_row("SELECT k FROM bk", [], |r| r.get(0usize))?)
        })
        .unwrap();
    assert_eq!(val, 777);
}

// =============================================================================
// Real PostgreSQL 19 Executor Semantics (RYW, Rollback, Extended Describe, Casts, SQLSTATE)
// =============================================================================

#[test]
fn daemon_pg_real_executor_semantics_and_extended_protocol() {
    let dir = tempfile::tempdir().unwrap();
    let daemon = Daemon::start(base_spec(dir.path())).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();

    let mut pg = PgClient::connect_plain(pg_addr);
    pg.log_in();

    // 1. Read-your-own-writes inside an open transaction + clean ROLLBACK undo.
    pg.query("CREATE TABLE tx_t (x int)");
    let begin_ans = pg.query("BEGIN");
    assert!(begin_ans.iter().all(|(tag, _)| *tag != b'E'));
    let ins_ans = pg.query("INSERT INTO tx_t (x) VALUES (10)");
    assert!(ins_ans.iter().all(|(tag, _)| *tag != b'E'));
    let (_, ryw_rows) = pg.query_rows("SELECT count(*) FROM tx_t");
    assert_eq!(
        ryw_rows,
        vec![vec![Some("1".into())]],
        "read-your-own-writes inside BEGIN must observe uncommitted insert"
    );
    let rb_ans = pg.query("ROLLBACK");
    assert!(rb_ans.iter().all(|(tag, _)| *tag != b'E'));
    let (_, after_rb) = pg.query_rows("SELECT count(*) FROM tx_t");
    assert_eq!(
        after_rb,
        vec![vec![Some("0".into())]],
        "ROLLBACK must undo uncommitted writes"
    );

    // 2. SAVEPOINT is safely refused with SQLSTATE 0A000 (matching `amphora postgres`),
    // aborting the transaction cleanly with zero silent data loss.
    pg.query("BEGIN");
    pg.query("INSERT INTO tx_t (x) VALUES (10)");
    let sp_ans = pg.query("SAVEPOINT s");
    let sp_err = sp_ans
        .iter()
        .find(|(tag, _)| *tag == b'E')
        .map(|(_, body)| pg_error_fields(body))
        .expect("SAVEPOINT must return typed error response");
    assert!(
        sp_err.contains(&(b'C', "0A000".to_owned())),
        "expected SQLSTATE 0A000 for SAVEPOINT, got {sp_err:?}"
    );
    pg.query("COMMIT");
    let (_, after_sp) = pg.query_rows("SELECT count(*) FROM tx_t");
    assert_eq!(
        after_sp,
        vec![vec![Some("0".into())]],
        "aborted transaction after SAVEPOINT refusal must leave zero rows"
    );

    // 3. Extended protocol Parse + Describe(Statement) + Bind + Describe(Portal) + Execute + Sync
    // on `SELECT $1::int + 1` must emit real ParameterDescription (1 x INT4OID=23),
    // real RowDescription (1 x INT4OID=23), and DataRow("42").
    let mut parse = vec![0]; // unnamed statement
    parse.extend_from_slice(b"SELECT $1::int + 1\0");
    parse.extend_from_slice(&0i16.to_be_bytes());
    let mut bind = vec![0, 0]; // unnamed portal, unnamed statement
    bind.extend_from_slice(&0i16.to_be_bytes()); // 0 param format codes
    bind.extend_from_slice(&1i16.to_be_bytes()); // 1 parameter value
    bind.extend_from_slice(&2i32.to_be_bytes());
    bind.extend_from_slice(b"41");
    bind.extend_from_slice(&0i16.to_be_bytes()); // default text result format
    let mut ext = pg_frontend(b'P', &parse);
    ext.extend(pg_frontend(b'D', b"S\0")); // Describe Statement
    ext.extend(pg_frontend(b'B', &bind));
    ext.extend(pg_frontend(b'D', b"P\0")); // Describe Portal
    ext.extend(pg_frontend(b'E', &[0, 0, 0, 0, 0])); // Execute unnamed portal, unlimited rows
    ext.extend(pg_frontend(b'S', b"")); // Sync
    pg.send(&ext);

    let mut saw_param_desc = None;
    let mut saw_row_descs = 0usize;
    let mut saw_data = Vec::new();
    loop {
        let (tag, body) = pg.recv().unwrap();
        assert_ne!(
            tag,
            b'E',
            "extended PG $1::int + 1 failed: {:?}",
            pg_error_fields(&body)
        );
        match tag {
            b't' => {
                let count = i16::from_be_bytes([body[0], body[1]]);
                assert_eq!(count, 1, "ParameterDescription must report 1 parameter");
                let oid = u32::from_be_bytes([body[2], body[3], body[4], body[5]]);
                saw_param_desc = Some(oid);
            }
            b'T' => {
                saw_row_descs += 1;
            }
            b'D' => {
                let count = i16::from_be_bytes([body[0], body[1]]);
                assert_eq!(count, 1);
                let len = i32::from_be_bytes([body[2], body[3], body[4], body[5]]);
                assert_eq!(len, 2);
                saw_data.push(String::from_utf8(body[6..8].to_vec()).unwrap());
            }
            b'Z' => break,
            _ => {}
        }
    }
    assert_eq!(saw_param_desc, Some(23), "expected INT4OID (23) parameter");
    assert_eq!(
        saw_row_descs, 2,
        "expected RowDescription from both Describe(Statement) and Describe(Portal)"
    );
    assert_eq!(saw_data, vec!["42".to_owned()]);

    // 4. PG 19 syntax: CURRENT_TIMESTAMP, dollar-quoted `$$cost $1$$`, and exact SQLSTATE 42601.
    let (_, pg_syntax) =
        pg.query_rows("SELECT CURRENT_TIMESTAMP IS NOT NULL, $$cost $1$$, 41::int + 1");
    assert_eq!(
        pg_syntax,
        vec![vec![
            Some("t".into()),
            Some("cost $1".into()),
            Some("42".into()),
        ]]
    );
    let syn_ans = pg.query("SELEC 1");
    let syn_err = syn_ans
        .iter()
        .find(|(tag, _)| *tag == b'E')
        .map(|(_, body)| pg_error_fields(body))
        .expect("syntax error must emit ErrorResponse");
    assert!(
        syn_err.contains(&(b'C', "42601".to_owned())),
        "expected SQLSTATE 42601, got {syn_err:?}"
    );

    pg.close();
    let pg_db_path = daemon.pg_database_path().unwrap().to_path_buf();
    daemon.shutdown().unwrap();

    // 5. Embedded `amphora sql --dialect postgres` uses the exact same PG 19 executor.
    let cli_pg = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            pg_db_path.to_str().unwrap(),
            "--dialect",
            "postgres",
            "SELECT 41::int + 1, $$cost $1$$",
        ])
        .output()
        .unwrap();
    assert_eq!(
        cli_pg.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&cli_pg.stderr)
    );
    let cli_out = String::from_utf8(cli_pg.stdout).unwrap();
    assert!(
        cli_out.contains("42") && cli_out.contains("cost $1"),
        "{cli_out}"
    );

    // 6. `amphora backup` + `amphora restore` round-trip versioned `postgres.db` cleanly.
    let pg_backup_archive = dir.path().join("pg-backup-archive");
    let bk_ok = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "backup",
            pg_db_path.to_str().unwrap(),
            pg_backup_archive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        bk_ok.status.code(),
        Some(0),
        "backup of versioned postgres.db failed: {}",
        String::from_utf8_lossy(&bk_ok.stderr)
    );
    let restored_pg_db = dir.path().join("pg-restored/postgres.db");
    let rst_ok = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            pg_backup_archive.to_str().unwrap(),
            restored_pg_db.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        rst_ok.status.code(),
        Some(0),
        "restore of versioned postgres.db failed: {}",
        String::from_utf8_lossy(&rst_ok.stderr)
    );
    let restored_check = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            restored_pg_db.to_str().unwrap(),
            "--dialect",
            "postgres",
            "SELECT count(*) FROM tx_t",
        ])
        .output()
        .unwrap();
    assert_eq!(
        restored_check.status.code(),
        Some(0),
        "restored PG query failed: {}",
        String::from_utf8_lossy(&restored_check.stderr)
    );
    assert!(
        String::from_utf8(restored_check.stdout)
            .unwrap()
            .lines()
            .any(|line| line.trim() == "0"),
        "expected restored tx_t count 0"
    );
}

// =============================================================================
// Hardening: /metrics Timeout & Bare LF, Exclusive --data Lock, Pre-Auth Squatters, Non-Loopback Auth
// =============================================================================

#[test]
fn daemon_hardening_metrics_timeout_exclusive_lock_preauth_and_non_loopback() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Non-loopback PG bind without `--roles` is refused at Daemon::start.
    let mut non_loopback = base_spec(&dir.path().join("non-loopback"));
    non_loopback.pg_listen = Some(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)));
    non_loopback.pg_roles = None;
    let err = Daemon::start(non_loopback)
        .err()
        .expect("non-loopback PG listener without roles must be refused");
    assert!(
        matches!(
            err.downcast_ref::<DaemonStartError>(),
            Some(DaemonStartError::NonLoopbackPostgresWithoutRoles { .. })
        ),
        "unexpected error type: {err:#}"
    );
    assert!(
        format!("{err:#}").contains("--roles"),
        "unexpected error: {err:#}"
    );

    // 2. Start daemon with short deadline (400ms) and `--max-connections 2`.
    let data_dir = dir.path().join("hardened");
    let mut spec = base_spec(&data_dir);
    spec.deadline = Duration::from_millis(400);
    spec.session_budget_override = Some(2);
    spec.cores = Some(2);
    let daemon = Daemon::start(spec).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    let metrics_addr = daemon.metrics_addr().unwrap();

    // 3. Duplicate Daemon::start on the SAME data_dir (even with different ports and local_owner=None)
    // MUST fail fast with an exclusive lock error!
    let mut dup_spec = base_spec(&data_dir);
    dup_spec.local_owner = None;
    let dup_err = Daemon::start(dup_spec)
        .err()
        .expect("duplicate daemon on same data_dir must be refused");
    assert!(
        format!("{dup_err:#}").contains("already owned"),
        "unexpected duplicate lock error: {dup_err:#}"
    );

    // 4. `/metrics` rejects bare `\n\n` immediately with 400 Bad Request.
    {
        let mut s = StdTcpStream::connect(metrics_addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        s.write_all(b"GET /metrics HTTP/1.1\n\n").unwrap();
        s.flush().unwrap();
        let mut resp = String::new();
        let _ = s.read_to_string(&mut resp);
        assert!(
            resp.starts_with("HTTP/1.1 400"),
            "bare LF terminator must be rejected with 400, got: {resp:?}"
        );
    }

    // 5. `/metrics` slowloris/idle socket is closed promptly after `spec.deadline` (400ms).
    {
        let mut slow = StdTcpStream::connect(metrics_addr).unwrap();
        slow.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        slow.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n")
            .unwrap();
        slow.flush().unwrap();
        let started = Instant::now();
        let mut buf = [0u8; 64];
        let n = slow.read(&mut buf).unwrap();
        assert_eq!(n, 0, "slowloris /metrics socket must be closed cleanly");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "slowloris /metrics socket took too long to close: {:?}",
            started.elapsed()
        );
    }

    // 6. Pre-auth silent TCP squatters (2 sockets against max-connections=2) MUST NOT lock out a
    // legitimate PG client, AND must be closed by `auth_deadline`!
    let mut squatter1 = StdTcpStream::connect(pg_addr).unwrap();
    let mut squatter2 = StdTcpStream::connect(pg_addr).unwrap();
    squatter1
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    squatter2
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();

    let mut legit = PgClient::connect_plain(pg_addr);
    legit.log_in();
    let (_, rows) = legit.query_rows("SELECT 1");
    assert_eq!(rows, vec![vec![Some("1".into())]]);
    legit.close();

    let mut probe = [0u8; 16];
    assert_eq!(
        squatter1.read(&mut probe).unwrap(),
        0,
        "silent PG squatter 1 must be closed after auth deadline"
    );
    assert_eq!(
        squatter2.read(&mut probe).unwrap(),
        0,
        "silent PG squatter 2 must be closed after auth deadline"
    );

    // 7. After clean shutdown releases `daemon.lock`, a fresh daemon starts cleanly on `data_dir`.
    daemon.shutdown().unwrap();
    let restarted = Daemon::start(base_spec(&data_dir)).unwrap();
    restarted.shutdown().unwrap();
}

// =============================================================================
// RAFT-V7-S2b: Replicated PostgreSQL 19 on Unified Versioned Raft Engine
// =============================================================================

#[test]
fn replicated_mode_supports_pg_listener_and_cli_peers_defaults_pg_off() {
    let dir = tempfile::tempdir().unwrap();
    let free_port = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };

    // (a) Library boundary: `Daemon::start` starts a 3-node `ClusterMode::Replicated` cluster with
    // `pg_listen: Some(_)` cleanly, creates `postgres.db-versioned/` + `postgres-raft.log`, and
    // replicates PG writes across all 3 nodes through Raft quorum.
    let secret = vec![0x42u8; 32];
    let p1 = free_port();
    let p2 = free_port();
    let p3 = free_port();
    let members = vec![
        serve::Member {
            node: 1,
            addr: format!("127.0.0.1:{p1}"),
        },
        serve::Member {
            node: 2,
            addr: format!("127.0.0.1:{p2}"),
        },
        serve::Member {
            node: 3,
            addr: format!("127.0.0.1:{p3}"),
        },
    ];
    let mut nodes = Vec::new();
    for (idx, port) in [(1u64, p1), (2u64, p2), (3u64, p3)] {
        let node_dir = dir.path().join(format!("repl-pg-{idx}"));
        let mut spec = base_spec(&node_dir);
        spec.pg_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)));
        spec.native_listen = Some(SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
        spec.local_owner = None;
        spec.metrics_listen = None;
        spec.cluster_secret = Some(secret.clone());
        spec.cluster = ClusterMode::Replicated {
            node_id: idx,
            voters: vec![1, 2, 3],
            peers: members.clone(),
            region: None,
            durability: amphora_api::replication::Durability::Persisted,
            quorum_guard: false,
        };
        nodes.push(Daemon::start(spec).expect("replicated PG 19 node must start cleanly"));
    }
    let election_deadline = Instant::now() + Duration::from_secs(15);
    for node in &nodes {
        let pg_rep = node
            .pg_replica()
            .expect("replicated PG daemon must expose pg_replica()");
        pg_rep
            .wait_leader(0, election_deadline)
            .expect("replicated PG Raft group must elect a leader");
    }
    for idx in 1..=3 {
        let node_dir = dir.path().join(format!("repl-pg-{idx}"));
        assert!(
            node_dir.join("postgres-raft.log").exists()
                && node_dir.join("postgres.db-versioned").exists(),
            "replicated PG node {idx} must persist postgres.db-versioned and postgres-raft.log"
        );
    }
    let mut leader_idx = 0usize;
    let mut leader_term = 0u64;
    for (idx, node) in nodes.iter().enumerate() {
        let status = node
            .pg_replica()
            .expect("replicated PG daemon must expose pg_replica()")
            .status()
            .expect("pg_replica status");
        if status.leader == (idx as u64) + 1 {
            leader_idx = idx;
            leader_term = status.term;
        }
    }
    let follower_idx = (leader_idx + 1) % nodes.len();

    let mut pg_leader = PgClient::connect_plain(nodes[leader_idx].pg_addr().unwrap());
    pg_leader.log_in();
    let _ = pg_leader.query_rows("CREATE TABLE repl_smoke (id integer NOT NULL, val text); ALTER TABLE repl_smoke ADD PRIMARY KEY (id)");
    let _ = pg_leader.query_rows("INSERT INTO repl_smoke VALUES (1, 'leader-quorum-ok')");

    let mut pg_follower = PgClient::connect_plain(nodes[follower_idx].pg_addr().unwrap());
    pg_follower.log_in();
    let _ = pg_follower.query_rows("INSERT INTO repl_smoke VALUES (2, 'follower-quorum-ok')");

    for (idx, node) in nodes.iter().enumerate() {
        let mut client = PgClient::connect_plain(node.pg_addr().unwrap());
        client.log_in();
        let (_, rows) = client.query_rows("SELECT id, val FROM repl_smoke ORDER BY id");
        assert_eq!(
            rows,
            vec![
                vec![Some("1".to_owned()), Some("leader-quorum-ok".to_owned())],
                vec![Some("2".to_owned()), Some("follower-quorum-ok".to_owned())],
            ],
            "node {} must see both leader and follower replicated PG rows via ReadIndex",
            idx + 1
        );
    }

    // Fail over the PG leader via graceful shutdown and verify surviving quorum elects a new
    // leader and commits a new row cleanly (`D0 S2b`).
    drop(pg_leader);
    drop(pg_follower);
    let mut remaining: Vec<Option<Daemon>> = nodes.into_iter().map(Some).collect();
    let shutdown_report = remaining[leader_idx].take().unwrap().shutdown().unwrap();
    assert!(
        shutdown_report.drained,
        "replicated PG leader shutdown must drain cleanly: {shutdown_report:?}"
    );
    let failover_deadline = Instant::now() + Duration::from_secs(20);
    let mut new_leader_idx = None;
    while Instant::now() < failover_deadline && new_leader_idx.is_none() {
        for (idx, slot) in remaining.iter().enumerate() {
            if let Some(node) = slot
                && let Ok(status) = node.pg_replica().unwrap().status()
                && status.leader != 0
                && status.leader != (leader_idx as u64) + 1
                && status.term >= leader_term
            {
                new_leader_idx = Some(idx);
                break;
            }
        }
        if new_leader_idx.is_none() {
            std::thread::park_timeout(Duration::from_millis(50));
        }
    }
    let survivor_idx = new_leader_idx.expect("surviving PG Raft nodes must elect a new leader");
    let mut pg_survivor =
        PgClient::connect_plain(remaining[survivor_idx].as_ref().unwrap().pg_addr().unwrap());
    pg_survivor.log_in();
    let _ = pg_survivor.query_rows("INSERT INTO repl_smoke VALUES (3, 'post-failover-ok')");
    let (_, rows) = pg_survivor.query_rows("SELECT id, val FROM repl_smoke ORDER BY id");
    assert_eq!(
        rows,
        vec![
            vec![Some("1".to_owned()), Some("leader-quorum-ok".to_owned())],
            vec![Some("2".to_owned()), Some("follower-quorum-ok".to_owned())],
            vec![Some("3".to_owned()), Some("post-failover-ok".to_owned())],
        ],
        "surviving cluster must preserve prior rows and commit post-failover writes"
    );
    for node in remaining.into_iter().flatten() {
        node.shutdown().unwrap();
    }

    // (b) CLI explicit `--peers` + `--pg <addr>` starts replicated PG 19 cleanly and advertises `pg=`.
    let cli_pg_dir = dir.path().join("cli-repl-pg");
    let bp1 = free_port();
    let bad_peers = format!("1@127.0.0.1:{bp1}");
    let mut cli_pg = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "start",
            "--data",
            cli_pg_dir.to_str().unwrap(),
            "--peers",
            &bad_peers,
            "--node",
            "1",
            "--listen",
            &format!("127.0.0.1:{bp1}"),
            "--pg",
            "127.0.0.1:0",
            "--local",
            "off",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr_pg = BufReader::new(cli_pg.stderr.take().unwrap());
    let mut banner_pg = String::new();
    stderr_pg.read_line(&mut banner_pg).unwrap();
    assert!(
        banner_pg.contains("amphora: serving")
            && banner_pg.contains("native=")
            && banner_pg.contains("pg="),
        "expected clean serving banner for --peers --pg <addr>, got: {banner_pg:?}"
    );
    assert!(
        cli_pg_dir.join("postgres-raft.log").exists()
            && cli_pg_dir.join("postgres.db-versioned").exists(),
        "replicated CLI --peers --pg must create postgres.db-versioned and postgres-raft.log"
    );
    let _ = cli_pg.kill();
    let _ = cli_pg.wait();

    // (c) CLI `--peers` WITHOUT `--pg` defaults `pg_listen = None` and starts cleanly.
    let cli_ok_dir = dir.path().join("cli-ok-default");
    let ok_port = free_port();
    let ok_peers = format!("1@127.0.0.1:{ok_port}");
    let mut child = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "start",
            "--data",
            cli_ok_dir.to_str().unwrap(),
            "--peers",
            &ok_peers,
            "--node",
            "1",
            "--listen",
            &format!("127.0.0.1:{ok_port}"),
            "--local",
            "off",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut banner = String::new();
    stderr.read_line(&mut banner).unwrap();
    assert!(
        banner.contains("amphora: serving") && banner.contains("native="),
        "expected clean serving banner for --peers without --pg, got: {banner:?}"
    );
    assert!(
        !banner.contains("pg="),
        "CLI --peers without --pg must default pg_listen=None, got: {banner:?}"
    );
    assert!(
        !cli_ok_dir.join("postgres.db").exists()
            && !cli_ok_dir.join("postgres.db-versioned").exists(),
        "replicated node without PG must not create postgres.db"
    );
    let _ = child.kill();
    let _ = child.wait();

    // (d) CLI `--peers` WITH explicit `--pg off` also starts cleanly without PG.
    let cli_off_dir = dir.path().join("cli-ok-off");
    let off_port = free_port();
    let off_peers = format!("1@127.0.0.1:{off_port}");
    let mut child_off = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "start",
            "--data",
            cli_off_dir.to_str().unwrap(),
            "--peers",
            &off_peers,
            "--node",
            "1",
            "--listen",
            &format!("127.0.0.1:{off_port}"),
            "--pg",
            "off",
            "--local",
            "off",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr_off = BufReader::new(child_off.stderr.take().unwrap());
    let mut banner_off = String::new();
    stderr_off.read_line(&mut banner_off).unwrap();
    assert!(
        banner_off.contains("amphora: serving")
            && banner_off.contains("native=")
            && !banner_off.contains("pg="),
        "expected clean serving banner for --peers --pg off, got: {banner_off:?}"
    );
    let _ = child_off.kill();
    let _ = child_off.wait();
}

/// A member started from the command line, killed as it drops.
struct Member {
    child: std::process::Child,
    stderr: BufReader<std::process::ChildStderr>,
    pg: SocketAddr,
}

impl Member {
    /// `amphora start` with `args`, once it says what it serves; its PostgreSQL address from that.
    fn start(args: &[String]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_amphora"))
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut banner = String::new();
        stderr.read_line(&mut banner).unwrap();
        let pg = banner
            .split_whitespace()
            .find_map(|part| part.strip_prefix("pg="));
        let Some(pg) = pg else {
            let _ = child.kill();
            panic!("the member did not serve: {banner:?}, {:?}", child.wait());
        };
        Self {
            pg: pg.parse().unwrap(),
            child,
            stderr,
        }
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = self.stderr.read_to_end(&mut Vec::new());
    }
}

/// A PostgreSQL statement's rows at `addr`, asked again until the member's group answers it: one
/// just started has no leader yet.
fn pg_rows_once_led(addr: SocketAddr, sql: &str) -> Vec<Vec<Option<String>>> {
    let until = until();
    loop {
        let mut pg = PgClient::connect_plain(addr);
        pg.try_log_in("amphora", "amphora").unwrap();
        let answer = pg.query(sql);
        match answer.iter().find(|(tag, _)| *tag == b'E') {
            None => return pg.query_rows("SELECT id FROM kept ORDER BY id").1,
            Some((_, why)) => assert!(Instant::now() < until, "{:?}", pg_error_fields(why)),
        }
    }
}

/// CP-T1.8 (AC-T1.8.1), docs/design/daemon.md section 2: a member that stopped starts again on the
/// folder it left. Do: three members from the command line, a table in each group (SQLite's and
/// PostgreSQL's); then, for each way to stop (SIGTERM on Unix, SIGKILL), a row written to both, every
/// member stopped that way and started again by the same command. Expect: each serves again, and
/// reads every row of both groups.
#[test]
fn members_start_again_on_the_folders_they_left() {
    let dir = tempfile::tempdir().unwrap();
    let ports: Vec<u16> = (0..3)
        .map(|_| {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        })
        .collect();
    let peers: Vec<String> = (1..)
        .zip(&ports)
        .map(|(id, port)| format!("{id}@127.0.0.1:{port}"))
        .collect();
    let commands: Vec<Vec<String>> = (1..)
        .zip(&ports)
        .map(|(id, port)| {
            let data = dir.path().join(format!("member-{id}"));
            std::fs::create_dir_all(&data).unwrap();
            std::fs::write(data.join("secret"), secret_bytes()).unwrap();
            [
                "start",
                "--data",
                data.to_str().unwrap(),
                "--peers",
                &peers.join(","),
                "--node",
                &id.to_string(),
                "--listen",
                &format!("127.0.0.1:{port}"),
                "--pg",
                "127.0.0.1:0",
                "--local",
                "off",
            ]
            .map(str::to_owned)
            .to_vec()
        })
        .collect();
    let keys = Keys::plain(secret_bytes());
    let native = |at: usize| {
        SqlClient::connect(
            &format!("127.0.0.1:{}", ports[at]),
            &keys,
            Duration::from_secs(60),
        )
        .unwrap()
    };
    let mut members: Vec<Member> = commands.iter().map(|args| Member::start(args)).collect();
    native(0)
        .write(vec![st(
            "CREATE TABLE kept (id INTEGER PRIMARY KEY)",
            vec![],
        )])
        .unwrap();
    pg_rows_once_led(members[0].pg, "CREATE TABLE kept (id integer NOT NULL)");

    let stops: &[&str] = if cfg!(unix) {
        &["TERM", "KILL"]
    } else {
        &["KILL"]
    };
    for (id, stop) in (1..).zip(stops) {
        native(0)
            .write(vec![st(
                "INSERT INTO kept VALUES (?1)",
                vec![Value::Integer(id)],
            )])
            .unwrap();
        pg_rows_once_led(members[0].pg, &format!("INSERT INTO kept VALUES ({id})"));
        for member in &mut members {
            if *stop == "TERM" {
                let sent = Command::new("kill")
                    .args(["-TERM", &member.child.id().to_string()])
                    .status()
                    .unwrap();
                assert!(sent.success());
            } else {
                member.child.kill().unwrap();
            }
        }
        for member in &mut members {
            member.child.wait().unwrap();
        }
        members = commands.iter().map(|args| Member::start(args)).collect();
        for (at, member) in members.iter().enumerate() {
            let table = native(at)
                .read(st("SELECT id FROM kept ORDER BY id", vec![]))
                .unwrap();
            assert_eq!(
                table.rows,
                (1..=id)
                    .map(|id| vec![Value::Integer(id)])
                    .collect::<Vec<_>>(),
                "member {at} after SIG{stop}"
            );
            assert_eq!(
                pg_rows_once_led(member.pg, "SELECT 1"),
                (1..=id)
                    .map(|id| vec![Some(id.to_string())])
                    .collect::<Vec<_>>(),
                "member {at}'s PostgreSQL after SIG{stop}"
            );
        }
    }
}

/// CP-T1.8, docs/design/daemon.md section 2: the records that commit a member's writes need none of
/// the workers those writes wait on. Do: three members of two workers each; sixteen connections to
/// their leader, each writing eight rows one after another. Expect: every write answered, and every
/// row there.
#[test]
fn writers_past_a_members_workers_hold_back_none_of_the_records_that_commit_them() {
    const WRITERS: i64 = 16;
    const ROWS: i64 = 8;
    let dir = tempfile::tempdir().unwrap();
    let members: Vec<serve::Member> = (1..=3)
        .map(|node| {
            let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            serve::Member {
                node,
                addr: free.local_addr().unwrap().to_string(),
            }
        })
        .collect();
    let nodes: Vec<Daemon> = members
        .iter()
        .map(|member| {
            let mut spec = base_spec(&dir.path().join(format!("member-{}", member.node)));
            spec.pg_listen = None;
            spec.local_owner = None;
            spec.metrics_listen = None;
            spec.native_listen = Some(member.addr.parse().unwrap());
            spec.cluster = ClusterMode::Replicated {
                node_id: member.node,
                voters: vec![1, 2, 3],
                peers: members.clone(),
                region: None,
                durability: amphora_api::replication::Durability::Persisted,
                quorum_guard: false,
            };
            Daemon::start(spec).unwrap()
        })
        .collect();
    let leader = nodes[0]
        .database()
        .replica()
        .unwrap()
        .wait_leader(0, until())
        .unwrap()
        .leader;
    let addr = &members[usize::try_from(leader).unwrap() - 1].addr;
    let keys = Keys::plain(secret_bytes());
    let connect = || SqlClient::connect(addr, &keys, Duration::from_secs(60)).unwrap();
    connect()
        .write(vec![st(
            "CREATE TABLE kept (id INTEGER PRIMARY KEY)",
            vec![],
        )])
        .unwrap();
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let mut client = connect();
            scope.spawn(move || {
                for row in 0..ROWS {
                    client
                        .write(vec![st(
                            "INSERT INTO kept VALUES (?1)",
                            vec![Value::Integer(writer * ROWS + row)],
                        )])
                        .unwrap();
                }
            });
        }
    });
    let table = connect()
        .read(st("SELECT count(*) FROM kept", vec![]))
        .unwrap();
    assert_eq!(table.rows, vec![vec![Value::Integer(WRITERS * ROWS)]]);
    for node in nodes {
        node.shutdown().unwrap();
    }
}

// =============================================================================
// Wave-2 P2: Crash-Consistent Checksummed Backup & Restore of Versioned `postgres.db`
// =============================================================================

fn copy_dir_iterative(src: &Path, dst: &Path) {
    let mut stack = vec![(src.to_path_buf(), dst.to_path_buf())];
    while let Some((from, to)) = stack.pop() {
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(&from).unwrap() {
            let entry = entry.unwrap();
            let src_path = entry.path();
            let dst_path = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                stack.push((src_path, dst_path));
            } else {
                std::fs::copy(&src_path, &dst_path).unwrap();
            }
        }
    }
}

#[test]
fn versioned_pg_backup_and_restore_roundtrip_integrity_and_state_db_notice() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("live-data");
    let daemon = Daemon::start(base_spec(&data_dir)).unwrap();
    let pg_addr = daemon.pg_addr().unwrap();
    let native_addr = daemon.native_addr().unwrap();

    // Populate real PG tables over PG wire (autocommit + explicit transaction + index).
    let mut pg = PgClient::connect_plain(pg_addr);
    pg.log_in();
    let assert_pg_ok = |pg: &mut PgClient, sql: &str| {
        let msgs = pg.query(sql);
        assert!(
            msgs.iter().all(|(tag, _)| *tag != b'E'),
            "PG statement {sql:?} failed: {:?}",
            msgs.iter()
                .filter(|(t, _)| *t == b'E')
                .map(|(_, b)| pg_error_fields(b))
                .collect::<Vec<_>>()
        );
    };
    assert_pg_ok(
        &mut pg,
        "CREATE TABLE orders (id bigint not null, customer text not null, amount bigint not null)",
    );
    assert_pg_ok(
        &mut pg,
        "CREATE TABLE notes (k int not null, body text not null)",
    );
    assert_pg_ok(
        &mut pg,
        "INSERT INTO orders (id, customer, amount) VALUES (42, 'alice', 9900)",
    );
    assert_pg_ok(&mut pg, "BEGIN");
    assert_pg_ok(
        &mut pg,
        "INSERT INTO orders (id, customer, amount) VALUES (43, 'bob', 1200)",
    );
    assert_pg_ok(
        &mut pg,
        "INSERT INTO notes (k, body) VALUES (7, 'pg-backup-sentinel')",
    );
    assert_pg_ok(&mut pg, "COMMIT");
    let (_, pre_rows) = pg.query_rows("SELECT id, customer, amount FROM orders ORDER BY id");
    assert_eq!(
        pre_rows,
        vec![
            vec![Some("42".into()), Some("alice".into()), Some("9900".into())],
            vec![Some("43".into()), Some("bob".into()), Some("1200".into())],
        ]
    );
    pg.close();

    // Populate a native table in `state.db` too.
    let keys = Keys::plain(secret_bytes());
    let mut native =
        SqlClient::connect(&native_addr.to_string(), &keys, Duration::from_secs(10)).unwrap();
    native
        .write(vec![
            st("CREATE TABLE native_only (id INTEGER PRIMARY KEY)", vec![]),
            st("INSERT INTO native_only VALUES (99)", vec![]),
        ])
        .unwrap();
    drop(native);

    let pg_db_path = data_dir.join("postgres.db");
    let state_db_path = data_dir.join("state.db");

    // 1. Live backup while daemon holds `postgres.db` must fail closed (respect exclusive lock)
    // and never emit a valid manifest.json.
    let live_archive = dir.path().join("live-locked-archive");
    let live_bk = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "backup",
            pg_db_path.to_str().unwrap(),
            live_archive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(
        live_bk.status.code(),
        Some(0),
        "backing up a live daemon-locked postgres.db must fail closed"
    );
    assert!(
        !live_archive.join("manifest.json").exists(),
        "failed backup must not write manifest.json"
    );

    daemon.shutdown().unwrap();

    // 2. Backing up `state.db` beside sibling `postgres.db-versioned` emits a clear notice.
    let state_archive = dir.path().join("state-archive");
    let state_bk = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "backup",
            state_db_path.to_str().unwrap(),
            state_archive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        state_bk.status.code(),
        Some(0),
        "state.db backup stderr: {}",
        String::from_utf8_lossy(&state_bk.stderr)
    );
    let state_stdout = String::from_utf8(state_bk.stdout).unwrap();
    assert!(
        state_stdout.contains("backup complete:") && state_stdout.contains("postgres.db"),
        "backing up state.db beside postgres.db-versioned must warn operator: {state_stdout:?}"
    );

    // 3. Backing up `postgres.db` produces an atomic checksummed `versioned-pg` archive.
    let pg_archive = dir.path().join("pg-archive");
    let pg_bk = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "backup",
            pg_db_path.to_str().unwrap(),
            pg_archive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        pg_bk.status.code(),
        Some(0),
        "postgres.db backup stderr: {}",
        String::from_utf8_lossy(&pg_bk.stderr)
    );
    let pg_bk_out = String::from_utf8(pg_bk.stdout).unwrap();
    assert!(
        pg_bk_out.contains("versioned-pg"),
        "expected versioned-pg summary, got: {pg_bk_out:?}"
    );
    let manifest_text = std::fs::read_to_string(pg_archive.join("manifest.json")).unwrap();
    assert!(
        manifest_text.contains("\"kind\": \"versioned-pg\"")
            && manifest_text.contains("\"sha256\""),
        "unexpected manifest: {manifest_text}"
    );

    // Re-running backup onto an already-finalized archive refuses without clobbering it.
    let dup_bk = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "backup",
            pg_db_path.to_str().unwrap(),
            pg_archive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(dup_bk.status.code(), Some(0));

    // 4. Restore `pg-archive` to a fresh data dir and verify EVERY table/row via CLI AND live Daemon!
    let restored_dir = dir.path().join("restored-data");
    let restored_pg = restored_dir.join("postgres.db");
    let pg_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            pg_archive.to_str().unwrap(),
            restored_pg.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        pg_rst.status.code(),
        Some(0),
        "postgres.db restore stderr: {}",
        String::from_utf8_lossy(&pg_rst.stderr)
    );

    let sql_orders = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "sql",
            "--dialect",
            "postgres",
            restored_pg.to_str().unwrap(),
            "SELECT id, customer, amount FROM orders ORDER BY id",
        ])
        .output()
        .unwrap();
    assert_eq!(
        sql_orders.status.code(),
        Some(0),
        "restored sql stderr: {}",
        String::from_utf8_lossy(&sql_orders.stderr)
    );
    let orders_out = String::from_utf8(sql_orders.stdout).unwrap();
    assert!(
        orders_out.contains("42\talice\t9900") && orders_out.contains("43\tbob\t1200"),
        "restored orders mismatch: {orders_out:?}"
    );

    // Boot a live Daemon on the restored directory and verify PG wire reads + new writes work!
    let restored_daemon = Daemon::start(base_spec(&restored_dir)).unwrap();
    let mut rpg = PgClient::connect_plain(restored_daemon.pg_addr().unwrap());
    rpg.log_in();
    let (_, live_orders) = rpg.query_rows("SELECT id, customer, amount FROM orders ORDER BY id");
    assert_eq!(
        live_orders,
        vec![
            vec![Some("42".into()), Some("alice".into()), Some("9900".into())],
            vec![Some("43".into()), Some("bob".into()), Some("1200".into())],
        ]
    );
    let (_, live_notes) = rpg.query_rows("SELECT k, body FROM notes ORDER BY k");
    assert_eq!(
        live_notes,
        vec![vec![Some("7".into()), Some("pg-backup-sentinel".into())]]
    );
    let _ = rpg.query("INSERT INTO orders (id, customer, amount) VALUES (44, 'carol', 500)");
    let (_, after_insert) = rpg.query_rows("SELECT count(*) FROM orders");
    assert_eq!(after_insert, vec![vec![Some("3".into())]]);
    rpg.close();
    restored_daemon.shutdown().unwrap();

    // 5. Restore refuses existing destination OR non-empty existing `<dest>-versioned`.
    let existing_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            pg_archive.to_str().unwrap(),
            restored_pg.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(existing_rst.status.code(), Some(0));

    let nonempty_dir = dir.path().join("nonempty-dest");
    let nonempty_dest = nonempty_dir.join("postgres.db");
    let nonempty_ver = nonempty_dir.join("postgres.db-versioned");
    std::fs::create_dir_all(&nonempty_ver).unwrap();
    std::fs::write(nonempty_ver.join("stray"), b"occupied").unwrap();
    let nonempty_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            pg_archive.to_str().unwrap(),
            nonempty_dest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(nonempty_rst.status.code(), Some(0));
    assert!(!nonempty_dest.exists());

    // 6. Corrupt archive refusal: bit-flip in `pg-files/versioned/data`, missing file, bad manifest,
    // incomplete archive (no manifest), and path-traversal manifest all fail closed with dest untouched!
    let corrupt_archive = dir.path().join("corrupt-data-archive");
    copy_dir_iterative(&pg_archive, &corrupt_archive);
    let corrupt_data = corrupt_archive.join("pg-files/versioned/data");
    let mut bytes = std::fs::read(&corrupt_data).unwrap();
    assert!(!bytes.is_empty());
    bytes[0] ^= 0xff;
    std::fs::write(&corrupt_data, &bytes).unwrap();
    let corrupt_dest = dir.path().join("corrupt-out/postgres.db");
    let corrupt_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            corrupt_archive.to_str().unwrap(),
            corrupt_dest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(corrupt_rst.status.code(), Some(0));
    assert!(
        !corrupt_dest.exists()
            && !dir
                .path()
                .join("corrupt-out/postgres.db-versioned")
                .exists(),
        "corrupt restore must not leave destination files behind"
    );

    let missing_archive = dir.path().join("missing-file-archive");
    copy_dir_iterative(&pg_archive, &missing_archive);
    std::fs::remove_file(missing_archive.join("pg-files/versioned/journal")).unwrap();
    let missing_dest = dir.path().join("missing-out/postgres.db");
    let missing_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            missing_archive.to_str().unwrap(),
            missing_dest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(missing_rst.status.code(), Some(0));
    assert!(!missing_dest.exists());

    let partial_archive = dir.path().join("partial-no-manifest");
    copy_dir_iterative(&pg_archive, &partial_archive);
    std::fs::remove_file(partial_archive.join("manifest.json")).unwrap();
    let partial_dest = dir.path().join("partial-out/postgres.db");
    let partial_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            partial_archive.to_str().unwrap(),
            partial_dest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(partial_rst.status.code(), Some(0));
    assert!(!partial_dest.exists());

    let trav_archive = dir.path().join("traversal-archive");
    copy_dir_iterative(&pg_archive, &trav_archive);
    let bad_manifest = manifest_text.replace("\"name\": \"data\"", "\"name\": \"../escape\"");
    std::fs::write(trav_archive.join("manifest.json"), bad_manifest).unwrap();
    let trav_dest = dir.path().join("trav-out/postgres.db");
    let trav_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            trav_archive.to_str().unwrap(),
            trav_dest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_ne!(trav_rst.status.code(), Some(0));
    assert!(!trav_dest.exists());

    let wrong_sec_dest = dir.path().join("wrong-sec/postgres.db");
    let wrong_sec_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            pg_archive.to_str().unwrap(),
            wrong_sec_dest.to_str().unwrap(),
            "--at-second",
            "1",
        ])
        .output()
        .unwrap();
    assert_ne!(wrong_sec_rst.status.code(), Some(0));
    assert!(!wrong_sec_dest.exists());

    // 7. Crash-rerun idempotency: leftover `.stage-*` / `.manifest-*.tmp` without `manifest.json`
    // is cleaned and replaced cleanly by a fresh backup run.
    let rerun_archive = dir.path().join("rerun-after-crash");
    std::fs::create_dir_all(rerun_archive.join(".stage-deadbeef")).unwrap();
    std::fs::write(rerun_archive.join(".stage-deadbeef/partial"), b"junk").unwrap();
    std::fs::write(rerun_archive.join(".manifest-deadbeef.tmp"), b"{broken").unwrap();
    let rerun_bk = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "backup",
            pg_db_path.to_str().unwrap(),
            rerun_archive.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        rerun_bk.status.code(),
        Some(0),
        "rerun backup stderr: {}",
        String::from_utf8_lossy(&rerun_bk.stderr)
    );
    let rerun_dest = dir.path().join("rerun-restored/postgres.db");
    let rerun_rst = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args([
            "restore",
            rerun_archive.to_str().unwrap(),
            rerun_dest.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        rerun_rst.status.code(),
        Some(0),
        "rerun restore stderr: {}",
        String::from_utf8_lossy(&rerun_rst.stderr)
    );
}

/// `amphora` run with `args` in `folder`: its exit code, stdout and stderr.
fn amphora(folder: &Path, args: &[&str]) -> (Option<i32>, String, String) {
    let ran = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args(args)
        .current_dir(folder)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    (
        ran.status.code(),
        String::from_utf8(ran.stdout).unwrap(),
        String::from_utf8(ran.stderr).unwrap(),
    )
}

/// The names in `folder`, in order.
fn names(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// REV-MAIN-L140-L142 P2: `amphora backup` takes every database `amphora sql` makes. Do: make one
/// with the SQL shell, which leaves no main file; back it up while a shell has it open, then closed;
/// restore it. Expect: refused while it is open, with no archive made; then archived, and restored
/// to the same rows and the same files.
#[test]
fn a_database_the_sql_shell_made_is_backed_up_and_restored() {
    const ROWS: &str = "SELECT id, body FROM notes ORDER BY id";
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let sql = |file: &str, query: &str| {
        let (code, out, err) = amphora(root, &["sql", file, "--dialect", "postgres", query]);
        assert_eq!(code, Some(0), "{query}: {err}");
        out
    };
    sql(
        "a.db",
        "CREATE TABLE notes (id bigint NOT NULL, body text NOT NULL)",
    );
    let notes: Vec<String> = (0..50).map(|id| format!("({id}, 'note {id}')")).collect();
    sql(
        "a.db",
        &format!("INSERT INTO notes VALUES {}", notes.join(", ")),
    );
    let rows = sql("a.db", ROWS);
    assert_eq!(rows.lines().count(), 51, "{rows}");
    assert_eq!(names(root), ["a.db-versioned", "a.db-wal"]);

    let mut shell = Command::new(env!("CARGO_BIN_EXE_amphora"))
        .args(["sql", "a.db", "--dialect", "postgres"])
        .current_dir(root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut asked = shell.stdin.take().unwrap();
    asked.write_all(b"SELECT count(*) FROM notes;\n").unwrap();
    let mut answered = String::new();
    BufReader::new(shell.stdout.take().unwrap())
        .read_line(&mut answered)
        .unwrap();
    assert_eq!(answered, "count\n");
    let (code, _, err) = amphora(root, &["backup", "a.db", "held"]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("locked"), "{err}");
    drop(asked);
    assert!(shell.wait().unwrap().success());
    assert_eq!(names(root), ["a.db-versioned", "a.db-wal"]);

    let (code, _, err) = amphora(root, &["backup", "a.db", "archive"]);
    assert_eq!(code, Some(0), "{err}");
    let (code, _, err) = amphora(root, &["restore", "archive", "b.db"]);
    assert_eq!(code, Some(0), "{err}");
    assert_eq!(
        names(root),
        ["a.db-versioned", "a.db-wal", "archive", "b.db-versioned"]
    );
    assert_eq!(sql("b.db", ROWS), rows);
    assert_eq!(sql("a.db", ROWS), rows);
}

/// REV-MAIN-L140-L142 P2 (CLAUDE.md section 3). Do: back up a path that names nothing, and one
/// whose `-versioned` folder holds no database. Expect: each refused, with nothing made.
#[test]
fn a_backup_of_no_database_is_refused_and_makes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("empty.db-versioned")).unwrap();
    for file in ["missing.db", "empty.db"] {
        let (code, _, err) = amphora(dir.path(), &["backup", file, "archive"]);
        assert_eq!(code, Some(2), "{file}: {err}");
        assert_eq!(names(dir.path()), ["empty.db-versioned"], "{file}");
        assert!(
            names(&dir.path().join("empty.db-versioned")).is_empty(),
            "{file}"
        );
    }
}

/// REV-MAIN-L140-L142 P2 (docs/CONFIGURATION_AND_TUNING.md, `--local`): a daemon that starts where
/// its socket goes can start there again. Do: start and SIGTERM a daemon twice with its socket in a
/// folder of its owner's, and, under a umask that masks nothing, in the data folder it makes itself;
/// then start one with its socket in a folder its group may write. Expect: the first four end in 0
/// and leave no socket; the last is refused with 2 before it makes anything.
#[cfg(unix)]
#[test]
fn a_daemon_starts_again_wherever_it_started() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let start = |data: &str, socket: &str| {
        // The shell becomes the daemon, so its PID is the daemon's.
        let mut command = Command::new("sh");
        command
            .args([
                "-c",
                "umask 000; exec \"$0\" \"$@\"",
                env!("CARGO_BIN_EXE_amphora"),
            ])
            .args(["start", "--data", data, "--pg", "off", "--listen", "off"])
            .args(["--metrics", "off", "--local", socket])
            .current_dir(dir.path())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        command.spawn().unwrap()
    };
    let folder = |name: &str, mode: u32| {
        let path = dir.path().join(name);
        std::fs::create_dir(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    folder("private", 0o700);
    folder("shared", 0o770);
    for (data, socket) in [("one", "private/s"), ("two", "two/s")] {
        for time in 1..=2 {
            let mut daemon = start(data, socket);
            let mut said = Vec::new();
            for line in BufReader::new(daemon.stderr.take().unwrap()).lines() {
                said.push(line.unwrap());
                if said
                    .last()
                    .is_some_and(|line| line.contains("amphora: serving"))
                {
                    let pid = daemon.id().to_string();
                    assert!(
                        Command::new("kill")
                            .args(["-TERM", &pid])
                            .status()
                            .unwrap()
                            .success()
                    );
                }
            }
            let code = daemon.wait().unwrap().code();
            assert_eq!(code, Some(0), "{socket}, start {time}: {said:?}");
            assert!(!dir.path().join(socket).exists(), "{socket}, start {time}");
        }
    }
    let before = names(dir.path());
    let refused = start("three", "shared/s").wait_with_output().unwrap();
    let why = String::from_utf8(refused.stderr).unwrap();
    assert_eq!(refused.status.code(), Some(2), "{why}");
    assert!(why.contains("group- or world-writable"), "{why}");
    assert_eq!(names(dir.path()), before);
    assert!(names(&dir.path().join("shared")).is_empty());
}

/// AC-T1.1.1 (docs/design/daemon.md section 2): `amphora start` serves its local owner socket on
/// every shard, as it serves TCP. Do: start a daemon on 4 cores, open 8 local-owner connections in
/// turn, each answering a read before the next opens. Expect: all 8 sessions are admitted, and on
/// more than one core.
#[test]
fn local_owner_sessions_are_served_on_more_than_one_shard() {
    let dir = tempfile::tempdir().unwrap();
    let mut spec = base_spec(dir.path());
    spec.pg_listen = None;
    spec.native_listen = None;
    spec.metrics_listen = None;
    spec.cores = Some(4);
    let daemon = Daemon::start(spec).unwrap();
    let sock = daemon.local_path().unwrap().to_path_buf();
    daemon
        .database()
        .call(until(), AnswerMax::fixed(), |c| {
            c.execute_batch(
                "CREATE TABLE spread (id INTEGER PRIMARY KEY);
                 INSERT INTO spread VALUES (1);",
            )?;
            Ok(())
        })
        .unwrap();
    let mut clients = Vec::new();
    for _ in 0..8 {
        let mut client = LocalOwnerClient::connect(&sock, Duration::from_secs(10)).unwrap();
        let read = client.read(st("SELECT id FROM spread", vec![])).unwrap();
        assert_eq!(read.rows, vec![vec![Value::Integer(1)]]);
        clients.push(client);
    }
    let active: Vec<u32> = daemon
        .ingress()
        .iter()
        .map(|core| core.active_sessions())
        .collect();
    assert_eq!(
        active.iter().sum::<u32>(),
        8,
        "sessions by core: {active:?}"
    );
    assert!(
        active.iter().filter(|n| **n > 0).count() > 1,
        "every local session ran on one core: {active:?}"
    );
    drop(clients);
    daemon.shutdown().unwrap();
}

/// AC-T1.1.1, T-PG.10.1 (docs/design/daemon.md section 3): a pipelined burst is answered in at most
/// two writes, in order, each answer after its commit is durable. Do: over TLS, send 64 Bind,
/// Execute and Sync triples of a prepared INSERT in one write. Expect: 64 BindComplete,
/// `INSERT 0 1` and ReadyForQuery answers in order, carried by at most 2 TLS records (one a server
/// write), and all 64 rows there after.
#[test]
fn a_pipelined_burst_is_answered_in_order_in_at_most_two_writes() {
    let dir = tempfile::tempdir().unwrap();
    let ca = TestCa::new();
    let (mut paths, _) = ca.issue(dir.path(), "pg");
    paths.roots = None;
    let mut spec = base_spec(dir.path());
    spec.native_listen = None;
    spec.metrics_listen = None;
    spec.local_owner = None;
    spec.tls = Some(paths);
    spec.pg_tls_mode = PgTlsMode::Require;
    let daemon = Daemon::start(spec).unwrap();
    let addr = daemon.pg_addr().unwrap();
    let mut client = PgClient::connect_ssl_request(addr, &ca.ca_pem);
    client.log_in();
    let created = client.query("CREATE TABLE burst (v int not null)");
    assert!(
        created.iter().all(|(tag, _)| *tag != b'E'),
        "{:?}",
        created
            .iter()
            .filter(|(tag, _)| *tag == b'E')
            .map(|(_, body)| pg_error_fields(body))
            .collect::<Vec<_>>()
    );
    let mut parse = b"ins\0INSERT INTO burst (v) VALUES ($1)\0".to_vec();
    parse.extend_from_slice(&0i16.to_be_bytes());
    let mut prepare = pg_frontend(b'P', &parse);
    prepare.extend(pg_frontend(b'S', b""));
    client.send(&prepare);
    let (tag, body) = client.recv().unwrap();
    assert_eq!(tag, b'1', "{:?}", pg_error_fields(&body));
    assert_eq!(client.recv().unwrap().0, b'Z');

    let mut burst = Vec::new();
    for v in 0..64u32 {
        let value = v.to_string();
        let mut bind = b"\0ins\0".to_vec();
        bind.extend_from_slice(&0i16.to_be_bytes());
        bind.extend_from_slice(&1i16.to_be_bytes());
        bind.extend_from_slice(&i32::try_from(value.len()).unwrap().to_be_bytes());
        bind.extend_from_slice(value.as_bytes());
        bind.extend_from_slice(&0i16.to_be_bytes());
        burst.extend(pg_frontend(b'B', &bind));
        let mut execute = b"\0".to_vec();
        execute.extend_from_slice(&0i32.to_be_bytes());
        burst.extend(pg_frontend(b'E', &execute));
        burst.extend(pg_frontend(b'S', b""));
    }
    let before = client.records();
    client.send(&burst);
    for v in 0..64 {
        assert_eq!(client.recv().unwrap().0, b'2', "BindComplete of insert {v}");
        assert_eq!(
            client.recv().unwrap(),
            (b'C', b"INSERT 0 1\0".to_vec()),
            "CommandComplete of insert {v}"
        );
        assert_eq!(
            client.recv().unwrap().0,
            b'Z',
            "ReadyForQuery of insert {v}"
        );
    }
    let writes = client.records() - before;
    assert!(
        writes <= 2,
        "a 64-statement burst took {writes} server writes"
    );
    let (_, rows) = client.query_rows("SELECT count(*) FROM burst");
    assert_eq!(rows, vec![vec![Some("64".to_owned())]]);
    let (_, rows) = client.query_rows("SELECT count(*) FROM burst WHERE v = 63");
    assert_eq!(rows, vec![vec![Some("1".to_owned())]]);
    client.close();
    daemon.shutdown().unwrap();
}

/// BUG-CP25-2a (T-T1.3.1, docs/design/daemon.md): a fresh standalone `amphora start` with NO
/// `--sqlite-engine` flag defaults to `Versioned` (`state.db-versioned/`), accepts native local
/// writes, and recovers every acknowledged write across abrupt kill (`SIGKILL`) and restart.
#[test]
fn fresh_standalone_amphora_start_defaults_to_versioned_engine() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("fresh-default");
    let spawn_default = || {
        let mut child = Command::new(env!("CARGO_BIN_EXE_amphora"))
            .args([
                "start",
                "--data",
                data.to_str().unwrap(),
                "--pg",
                "off",
                "--listen",
                "127.0.0.1:0",
                "--metrics",
                "127.0.0.1:0",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut banner = String::new();
        stderr.read_line(&mut banner).unwrap();
        assert!(
            banner.contains("amphora: serving"),
            "expected startup banner, got: {banner:?}"
        );
        (child, stderr)
    };

    let (mut child, _stderr) = spawn_default();
    assert!(
        data.join("state.db-versioned").is_dir(),
        "fresh standalone amphora start must create state.db-versioned/ by default"
    );
    let sock = data.join("amphora.sock");
    let mut client = LocalOwnerClient::connect(&sock, Duration::from_secs(10)).unwrap();
    client
        .write(vec![
            st("CREATE TABLE v_crash (id INTEGER PRIMARY KEY)", vec![]),
            st("INSERT INTO v_crash VALUES (11)", vec![]),
            st("INSERT INTO v_crash VALUES (22)", vec![]),
        ])
        .unwrap();
    drop(client);

    child.kill().unwrap();
    let _ = child.wait().unwrap();

    let (mut restarted, _stderr2) = spawn_default();
    let mut client2 = LocalOwnerClient::connect(&sock, Duration::from_secs(10)).unwrap();
    let table = client2
        .read(st("SELECT id FROM v_crash ORDER BY id", vec![]))
        .unwrap();
    assert_eq!(
        table.rows,
        vec![vec![Value::Integer(11)], vec![Value::Integer(22)]]
    );
    drop(client2);
    restarted.kill().unwrap();
    let _ = restarted.wait().unwrap();
}
