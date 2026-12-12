//! One PostgreSQL connection as a state machine: the opening (direct TLS, SSLRequest,
//! GSSENCRequest, CancelRequest, StartupMessage), SCRAM, the session's parameters, and the loop of the
//! simple and the extended query protocols. [`Session::step`] reads at most one frame from the bytes the caller holds,
//! or the whole messages of one [`Paired`] Bind and Execute, and appends its answer to the
//! caller's buffer; it allocates nothing the frames' length didn't bound, and the caller charges
//! a frame's length before holding it ([`Next::Need`]).

use super::extended::{Message, Paired, text};
use super::scram::{self, Binding, ScramSecret, ScramServer};
use super::wire::{self, Frame, PROTOCOL_3_2, PgError, Reader, SqlState};
use amphora_engine::storage::versioned::switch::DurableFence;
use std::cell::Cell;
use std::task::{Context, Poll};
use std::time::Duration;

/// What PostgreSQL 19 reports as `server_version`.
pub const SERVER_VERSION: &str = "19.0";
/// The longest name PostgreSQL keeps, in bytes: `NAMEDATALEN - 1` (`src/include/pg_config_manual.h:39`).
const NAME_MAX: usize = 63;
/// A cancel key's bytes in a CancelRequest (`src/backend/tcop/backend_startup.c:63`, `:960`).
const CANCEL_KEY_MAX: usize = 256;

/// The server's side of a connection, fixed for its life.
#[derive(Debug, Clone)]
pub struct Config {
    /// What a TLS handshake would bind SCRAM to; `None` answers SSLRequest `N` and refuses direct TLS.
    pub tls: Option<Binding>,
    /// The session's `TimeZone` before any SET (PostgreSQL's comes from initdb).
    pub time_zone: String,
    /// A per-server secret for the mock verifier of a role that doesn't exist.
    pub mock_nonce: [u8; 32],
}

/// What this connection draws from the caller's randomness: its process id and cancel key for
/// BackendKeyData, and the SCRAM server nonce's raw bytes.
#[derive(Clone)]
pub struct Seed {
    pub process_id: i32,
    pub cancel_key: [u8; 32],
    pub scram_nonce: [u8; scram::RAW_NONCE_LEN],
}

/// A role that may log in.
#[derive(Debug, Clone)]
pub struct Role {
    pub secret: ScramSecret,
    pub superuser: bool,
}

/// The roles, as the catalog keeps them.
pub trait Roles {
    fn role(&self, user: &str) -> Option<Role>;
}

/// What the caller does after a step.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    /// Step again with the rest of the input.
    Continue,
    /// The next frame is this many bytes long in all: charge them, hold them, step again.
    Need(usize),
    /// Send what was written, then take the TLS handshake (answered `S`).
    StartTls,
    /// The first byte opened a TLS handshake: take it, then refuse it unless its ALPN is
    /// `postgresql` ([`direct_tls_alpn`]).
    StartDirectTls,
    /// A CancelRequest for another session; this connection then ends with no reply.
    Cancel { process_id: i32, key: Vec<u8> },
    /// Send what was written, then step again with the rest of the input.
    Flush,
    /// A statement waits for another session's transaction ([`Session::poll_wait`]): when it has
    /// ended, [`Session::resume`] the Query or the Execute.
    Wait,
    /// A transaction commit is running off the event loop ([`Session::poll_commit`]): wait for it
    /// to finish without arming `lock_timeout` or `deadlock_timeout`, then call
    /// [`Session::finish_commit`].
    WaitCommit,
    /// Send what was written, then close.
    Close,
    /// Close with nothing sent, and log why: PostgreSQL's COMMERROR, which goes to the server's log
    /// and never to the client (`src/backend/tcop/backend_startup.c:566-571`).
    CloseLogged(PgError),
}

/// A step's result: the input bytes it used and what comes next.
#[derive(Debug, PartialEq, Eq)]
pub struct Step {
    pub consumed: usize,
    pub next: Next,
}

/// Direct TLS is taken only with ALPN `postgresql` (`src/include/libpq/pqcomm.h:189`); without it
/// PostgreSQL closes the connection (`backend_startup.c:470-477`).
pub fn direct_tls_alpn(alpn: Option<&[u8]>) -> Result<(), PgError> {
    if alpn == Some(b"postgresql".as_slice()) {
        Ok(())
    } else {
        Err(PgError::violation(
            "received direct SSL connection request without ALPN protocol negotiation extension",
        ))
    }
}

/// The startup packet's settings that outlive authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Startup {
    /// The version the session speaks: the client's, capped at 3.2 (`backend_startup.c:755-763`).
    pub version: u32,
    pub user: String,
    pub database: String,
    pub application_name: String,
    pub client_encoding: &'static str,
    /// Other settings, kept as sent until the session applies them as SET does.
    pub options: Vec<(String, String)>,
}

enum Phase {
    Opening {
        first: bool,
        ssl_done: bool,
        gss_done: bool,
    },
    SaslInitial {
        startup: Startup,
        role: Option<Role>,
        binding: Binding,
    },
    SaslFinal {
        startup: Startup,
        superuser: bool,
        exchange: ScramServer,
    },
    /// Ready for queries, COPY, row-lock waits, or off-thread commits.
    /// Startup metadata lives in [`Session::startup`] so steady-state steps never copy `Startup`.
    Ready {
        skip_to_sync: bool,
        activity: Activity,
    },
    Closed,
}

/// Which protocol command suspended the session on a row lock or off-thread commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// Simple Query (`Q`): emits `ReadyForQuery` once complete.
    Query,
    /// Extended Execute (`E`): emits no `ReadyForQuery`; refusal skips to `Sync`.
    Execute,
    /// Extended Flush (`H`): emits no `ReadyForQuery`; flushes wire output once complete.
    Flush,
    /// Extended Sync (`S`): emits `ReadyForQuery` and clears `skip_to_sync` once complete.
    Sync,
}

/// Explicit sub-state inside [`Phase::Ready`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Activity {
    Idle,
    CopyIn { extended: bool },
    Waiting(Origin),
    Committing(Origin),
}

/// A transaction block's state, what ReadyForQuery reports (`src/backend/tcop/postgres.c`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxStatus {
    Idle,
    InTransaction,
    Failed,
}

impl TxStatus {
    fn byte(self) -> u8 {
        match self {
            Self::Idle => b'I',
            Self::InTransaction => b'T',
            Self::Failed => b'E',
        }
    }
}

/// What runs a session's statements: the shell that has a database, or a test's.
pub trait Statements: Send {
    fn status(&self) -> TxStatus;
    /// Runs a Query message's statements and appends the messages that answer them, all but the
    /// ReadyForQuery that ends them. A statement's refusal is an ErrorResponse in `out`; `Err` is a
    /// message that can't be written. [`Flow::Waiting`] when a statement waits for another session's
    /// transaction (docs/design/postgres.md section 8): the rest is [`Statements::resume`]'s.
    fn simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError>;
    /// Ready once the transaction the stopped Query waits for has ended: the task's waker is called
    /// by that end, never by a timer.
    fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()>;
    /// How long the wait that just began may go on.
    fn wait_limits(&self) -> WaitLimits;
    /// `deadlock_timeout` has passed since the wait began: whether the wait is part of a ring of
    /// waits, which refuses its statement (`40P01`) when it is resumed.
    fn check_deadlock(&mut self) -> bool;
    /// `lock_timeout` has passed since the wait began: its statement is refused (`55P03`) when it is
    /// resumed.
    fn lock_timed_out(&mut self);
    /// Runs the rest of the Query or the Execute a wait stopped.
    fn resume(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError>;
    /// Ready once the off-thread commit that returned [`Flow::Committing`] has finished: the
    /// task's waker is called by that completion, never by a timer.
    fn poll_commit(&mut self, cx: &mut Context<'_>) -> Poll<()>;
    /// Emits the answer for the completed commit and continues any remaining statements in a Query.
    /// If the commit is still pending, preserves the in-flight commit without writing to `out` and
    /// returns [`Flow::Committing`].
    fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError>;
    /// Runs a message of the extended protocol and appends what answers it; [`Flow::Refused`] when that
    /// is an ErrorResponse, after which every message until Sync is skipped.
    fn extended(&mut self, message: Message<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError>;
    /// The Bind, Describe and Execute of `unit` run as one, answered exactly as
    /// [`Statements::extended`] answers each in turn; `None`, having done and written nothing,
    /// where they are to be run one at a time.
    fn bind_execute(
        &mut self,
        unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError>;
    /// A message of the COPY that [`Flow::CopyIn`] began: that again while it goes on, [`Flow::Done`] once it has
    /// ended, or (of an Execute's) [`Flow::Refused`] once it is refused.
    fn copy(&mut self, message: Copy<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError>;
    /// Flush (`H`): flushes any buffered pipelined work before sending output to the client.
    /// Returns [`Flow::Refused`] or [`Flow::Waiting`] identically to [`Statements::extended`].
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError>;
    /// Sync: ends the transaction of the messages before it that no BEGIN made the client's.
    /// Returns [`Flow::Committing`] when the commit is running off the event loop.
    fn sync(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError>;
    /// Answers with `error` a message that can't be read, and ends what a statement's refusal ends.
    fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError>;
    /// Like [`Self::refuse`], returning [`Flow::Committing`] when an aborted replicated DDL must
    /// commit its `spent_pg_next_oid` floor to Raft quorum before emitting `ErrorResponse`.
    fn refuse_flow(
        &mut self,
        error: &PgError,
        flow_on_done: Flow,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        self.refuse(error, out)?;
        Ok(flow_on_done)
    }
    /// The newest commit this session's answers depend on, taken before a message so
    /// [`Statements::fence`] sees the commits the message made or read.
    fn mark(&self) -> DurableFence;
    /// The commit fence the answers written since `mark` was taken wait on to be durable before
    /// they may leave (a commit made since, or one they read or were refused by): none when they
    /// may leave now.
    fn fence(&self, mark: DurableFence) -> Option<DurableFence>;
    /// The newest commit fence durable on disk.
    fn durable(&self) -> DurableFence;
    /// Ready once `fence` is durable (or superseded by a newer durable generation), its waker
    /// called by the flush or generation swap that settled it (never a timer), or with the refusal
    /// of a flush that failed.
    fn poll_durable(
        &mut self,
        fence: DurableFence,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), PgError>>;
    /// Releases idle spare session lease bytes before the transport parks waiting for I/O or a
    /// lock/commit completion (`AC-MB.1.2`).
    fn park(&mut self) {}
    /// Whether the database replays a log another server leads, PostgreSQL's
    /// `RecoveryInProgress()` (REL_19_0 src/backend/access/transam/xlog.c): what `in_hot_standby`
    /// reports at startup and before each ReadyForQuery once it changed (guc.c:2467, :2512). A
    /// database no other server writes never does.
    fn in_recovery(&self) -> bool {
        false
    }
    /// Whether the backend statement state is clean and idle for cross-shard migration: no open or
    /// failed transaction, no open portals, no buffered batch, no active `COPY`, no row-lock wait
    /// or off-thread commit, and no unsettled durable fence.
    fn can_migrate(&self) -> bool {
        let mark = self.mark();
        self.status() == TxStatus::Idle
            && (mark.ts == 0 || mark <= self.durable())
            && self.fence(mark).is_none()
    }
}

/// PostgreSQL's deadlines of one wait for a lock, from when it began (`ProcSleep`, REL_19_0
/// src/backend/storage/lmgr/proc.c): neither is a poll, and the wait ends by its holder's end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitLimits {
    /// `deadlock_timeout`: when the session looks once for a ring of waits.
    pub deadlock: Duration,
    /// `lock_timeout`, none when it is 0.
    pub lock: Option<Duration>,
}

/// How far a Query's statements, or a message of the extended protocol, got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Flow {
    Done,
    Waiting,
    /// A transaction commit is running off the event loop ([`Statements::poll_commit`],
    /// [`Statements::finish_commit`]). Never cancelled by `lock_timeout` or `deadlock_timeout`.
    Committing,
    /// The message of the extended protocol was refused.
    Refused,
    /// A COPY FROM STDIN began or goes on: the client's data comes next.
    CopyIn,
    /// The backend connection was retired after a fatal error: flush the written `FATAL`
    /// `ErrorResponse` and close the session with no `ReadyForQuery`.
    Fatal,
}

/// A message of a COPY FROM STDIN under way (doc/src/sgml/protocol.sgml, "COPY Operations").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Copy<'a> {
    Data(&'a [u8]),
    Done,
    Fail(&'a str),
}

/// What opens a session's database once its role is authenticated, as PostgreSQL's InitPostgres opens
/// it (`src/backend/utils/init/postinit.c`): a refusal ends the connection (FATAL).
pub type Open = Box<dyn FnOnce(&Startup) -> Result<Box<dyn Statements>, PgError> + Send>;

/// One connection.
pub struct Session {
    config: Config,
    seed: Seed,
    phase: Phase,
    /// Authenticated startup settings once [`Phase::Ready`] is entered (kept outside `Phase` so
    /// steady-state [`Self::step`] never moves `Startup` out and back).
    startup: Option<Box<Startup>>,
    /// Why the server can't take this session, answered once its StartupMessage is read.
    refused: Option<PgError>,
    open: Option<Open>,
    /// What runs its statements: none refuses each with `0A000`.
    statements: Option<Box<dyn Statements>>,
    /// The `in_hot_standby` the client was last told ([`Statements::in_recovery`]).
    hot_standby_reported: Cell<bool>,
    /// The last step began while the session skipped to Sync, or resumed a wait
    /// [`Session::refuse_held`] had ended: it ran nothing, and the ErrorResponse that refused the
    /// cycle answered it, so what it wrote (the ReadyForQuery of the Sync that ends the skip, or
    /// nothing) waits on no commit ([`Session::fence`]).
    skipped: bool,
}

fn fatal(out: &mut Vec<u8>, consumed: usize, error: &PgError) -> Result<Step, PgError> {
    wire::error_response(out, error)?;
    Ok(Step {
        consumed,
        next: Next::Close,
    })
}

/// PostgreSQL keeps a name's first `NAMEDATALEN - 1` bytes, cut at a character boundary.
fn clip_name(name: &str) -> String {
    let mut end = name.len().min(NAME_MAX);
    while !name.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    name.get(..end).unwrap_or_default().to_owned()
}

/// `application_name` as PostgreSQL keeps it: printable ASCII, other bytes as `\xNN`
/// (`src/common/string.c`, `pg_clean_ascii`).
fn clean_ascii(value: &[u8]) -> String {
    let mut out = String::with_capacity(value.len());
    for &b in value {
        if (32..=126).contains(&b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("\\x{b:02x}"));
        }
    }
    out
}

fn utf8(bytes: &[u8]) -> Result<&str, PgError> {
    std::str::from_utf8(bytes).map_err(|_| {
        PgError::fatal(
            SqlState::CHARACTER_NOT_IN_REPERTOIRE,
            "invalid byte sequence for encoding \"UTF8\"",
        )
    })
}

/// The client encodings a UTF8 server takes without converting: UTF8, and SQL_ASCII, which passes
/// bytes through as they are.
fn client_encoding(value: &str) -> Option<&'static str> {
    let folded: String = value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>()
        .to_ascii_lowercase();
    match folded.as_str() {
        "utf8" | "unicode" => Some("UTF8"),
        "sqlascii" => Some("SQL_ASCII"),
        _ => None,
    }
}

/// Reads a StartupMessage body after its version word (`backend_startup.c:780-890`). Returns the
/// settings and the `_pq_.` options PostgreSQL doesn't know.
fn read_startup(version: u32, body: &mut Reader<'_>) -> Result<(Startup, Vec<String>), PgError> {
    let layout =
        || PgError::violation("invalid startup packet layout: expected terminator as last byte");
    let mut user = None;
    let mut database = None;
    let mut application_name = String::new();
    let mut encoding = "UTF8";
    let mut options = Vec::new();
    let mut unknown = Vec::new();
    loop {
        let name = body.cstr().map_err(|_| layout())?;
        if name.is_empty() {
            body.end().map_err(|_| layout())?;
            break;
        }
        let value = body.cstr().map_err(|_| layout())?;
        let name = utf8(name)?;
        match name {
            "user" => user = Some(clip_name(utf8(value)?)),
            "database" => database = Some(clip_name(utf8(value)?)),
            "application_name" => application_name = clean_ascii(value),
            "client_encoding" => {
                let value = utf8(value)?;
                encoding = client_encoding(value).ok_or_else(|| {
                    PgError::fatal(SqlState::FEATURE_NOT_SUPPORTED, format!("client_encoding \"{value}\" is not supported: Amphora serves UTF8 and SQL_ASCII"))
                })?;
            }
            "replication" => {
                return Err(PgError::fatal(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "replication connections are not supported",
                ));
            }
            _ if name.starts_with("_pq_.") => unknown.push(name.to_owned()),
            _ => options.push((name.to_owned(), utf8(value)?.to_owned())),
        }
    }
    let user = user.filter(|u| !u.is_empty()).ok_or_else(|| {
        PgError::fatal(
            SqlState::INVALID_AUTHORIZATION_SPECIFICATION,
            "no PostgreSQL user name specified in startup packet",
        )
    })?;
    let database = database
        .filter(|d| !d.is_empty())
        .unwrap_or_else(|| user.clone());
    Ok((
        Startup {
            version,
            user,
            database,
            application_name,
            client_encoding: encoding,
            options,
        },
        unknown,
    ))
}

/// The empty query: nothing but whitespace, semicolons and comments (`src/backend/parser/scan.l`,
/// `space`, `comment`, `xc`). An unterminated block comment is a syntax error, as there.
fn empty_query(sql: &[u8]) -> Result<bool, PgError> {
    let mut i = 0usize;
    while let Some(&b) = sql.get(i) {
        match b {
            b' ' | b'\t' | b'\n' | b'\r' | b'\x0b' | b'\x0c' | b';' => i = i.saturating_add(1),
            b'-' if sql.get(i.saturating_add(1)) == Some(&b'-') => {
                i = sql
                    .iter()
                    .skip(i)
                    .position(|&c| c == b'\n' || c == b'\r')
                    .map_or(sql.len(), |p| i.saturating_add(p));
            }
            b'/' if sql.get(i.saturating_add(1)) == Some(&b'*') => {
                let mut depth = 1usize;
                i = i.saturating_add(2);
                while depth > 0 {
                    match (sql.get(i), sql.get(i.saturating_add(1))) {
                        (Some(b'/'), Some(b'*')) => {
                            depth = depth.saturating_add(1);
                            i = i.saturating_add(2);
                        }
                        (Some(b'*'), Some(b'/')) => {
                            depth = depth.saturating_sub(1);
                            i = i.saturating_add(2);
                        }
                        (Some(_), _) => i = i.saturating_add(1),
                        (None, _) => {
                            return Err(PgError::error(
                                SqlState::SYNTAX_ERROR,
                                "unterminated /* comment",
                            ));
                        }
                    }
                }
            }
            _ => return Ok(false),
        }
    }
    Ok(true)
}

fn parameter_status(out: &mut Vec<u8>, name: &str, value: &str) -> Result<(), PgError> {
    wire::message(out, b'S', |out| {
        wire::put_cstr(out, name.as_bytes());
        wire::put_cstr(out, value.as_bytes());
    })
}

fn on_off(b: bool) -> &'static str {
    if b { "on" } else { "off" }
}

#[inline]
fn ready_for_query(out: &mut Vec<u8>, status: TxStatus) {
    out.extend_from_slice(&[b'Z', 0, 0, 0, 5, status.byte()]);
}

fn authentication(out: &mut Vec<u8>, code: i32, data: &[u8]) -> Result<(), PgError> {
    wire::message(out, b'R', |out| {
        out.extend_from_slice(&code.to_be_bytes());
        out.extend_from_slice(data);
    })
}

/// The SASL message at the head of `input` (`src/backend/libpq/auth-sasl.c:85-100`): its body, or
/// the step that waits for it or ends the connection.
fn sasl_frame<'a>(
    input: &'a [u8],
    out: &mut Vec<u8>,
) -> Result<Result<(&'a [u8], usize), Step>, PgError> {
    match wire::message_frame(input, |_| Some(wire::AUTH_TOKEN_LIMIT)) {
        Ok(Frame::Whole {
            tag: Some(b'p'),
            body,
            len,
        }) => Ok(Ok((body, len))),
        Ok(Frame::Whole { tag, len, .. }) => {
            let tag = tag.unwrap_or_default();
            Ok(Err(fatal(
                out,
                len,
                &PgError::violation(format!("expected SASL response, got message type {tag}")),
            )?))
        }
        Ok(Frame::Need(total)) => Ok(Err(Step {
            consumed: 0,
            next: Next::Need(total),
        })),
        Err(error) => Ok(Err(fatal(out, 0, &error)?)),
    }
}

/// SASLInitialResponse: the mechanism, then the client-first-message behind its length word.
fn read_sasl_initial(body: &[u8]) -> Result<(&str, &[u8]), PgError> {
    let mut reader = Reader::new(body);
    let mechanism = utf8(reader.cstr()?)?;
    let length = reader.i32()?;
    let data = reader.rest();
    if usize::try_from(length).ok() != Some(data.len()) {
        return Err(PgError::violation("invalid message format"));
    }
    Ok((mechanism, data))
}

/// The whole message `input` begins with, as [`Session::ready`] reads one; `None` for a partial
/// or malformed one.
pub(super) fn whole(input: &[u8]) -> Option<(u8, &[u8], usize)> {
    match wire::message_frame(input, ready_limit) {
        Ok(Frame::Whole {
            tag: Some(tag),
            body,
            len,
        }) => Some((tag, body, len)),
        _ => None,
    }
}

/// The longest body each message type may have in the ready phase, `None` for a type PostgreSQL
/// doesn't take from a client (`postgres.c:404-470`).
fn ready_limit(tag: u8) -> Option<usize> {
    match tag {
        b'Q' | b'F' | b'P' | b'B' | b'd' => Some(wire::LARGE_MESSAGE_LIMIT),
        b'X' | b'C' | b'D' | b'E' | b'H' | b'S' | b'c' | b'f' => Some(wire::SMALL_MESSAGE_LIMIT),
        _ => None,
    }
}

impl Session {
    #[must_use]
    pub fn new(config: Config, seed: Seed) -> Self {
        Self {
            config,
            seed,
            phase: Phase::Opening {
                first: true,
                ssl_done: false,
                gss_done: false,
            },
            startup: None,
            refused: None,
            open: None,
            statements: None,
            hot_standby_reported: Cell::new(false),
            skipped: false,
        }
    }

    /// The session whose statements run on what `open` gives it once its role is authenticated.
    #[must_use]
    pub fn with_database(mut self, open: Open) -> Self {
        self.open = Some(open);
        self
    }

    /// What ReadyForQuery reports.
    fn tx_status(&self) -> TxStatus {
        self.statements
            .as_ref()
            .map_or(TxStatus::Idle, |s| s.status())
    }

    fn in_recovery(&self) -> bool {
        self.statements.as_ref().is_some_and(|s| s.in_recovery())
    }

    /// ReadyForQuery reporting `status`, after the `in_hot_standby` that changed since the client
    /// was last told it (`ReportChangedGUCOptions`, REL_19_0 src/backend/tcop/postgres.c:4844).
    fn report_and_ready(&self, out: &mut Vec<u8>, status: TxStatus) -> Result<(), PgError> {
        let in_recovery = self.in_recovery();
        if self.hot_standby_reported.replace(in_recovery) != in_recovery {
            parameter_status(out, "in_hot_standby", on_off(in_recovery))?;
        }
        ready_for_query(out, status);
        Ok(())
    }

    /// Refuses the session with `error` (FATAL) once its StartupMessage is read, where PostgreSQL
    /// refuses a connection it has no room for (`src/backend/tcop/backend_startup.c:313-360`), so
    /// the client sees what PostgreSQL's would.
    pub fn refuse(&mut self, error: PgError) {
        self.refused = Some(error);
    }

    /// The startup settings, once a StartupMessage has been read.
    #[must_use]
    pub fn startup(&self) -> Option<&Startup> {
        match &self.phase {
            Phase::SaslInitial { startup, .. } | Phase::SaslFinal { startup, .. } => Some(startup),
            Phase::Ready { .. } => self.startup.as_deref(),
            Phase::Opening { .. } | Phase::Closed => None,
        }
    }

    /// Whether authentication completed and the session is in [`Phase::Ready`].
    #[must_use]
    pub fn is_ready(&self) -> bool {
        matches!(self.phase, Phase::Ready { .. })
    }

    /// Whether this session is in a clean idle state and safe to move to another shard.
    ///
    /// Returns `true` only when authentication has finished, the protocol state is
    /// [`Phase::Ready`] with `skip_to_sync == false` and [`Activity::Idle`], no transaction
    /// (explicit, implicit, or failed) is open, no portals, fused batches, `COPY` streams,
    /// row-lock waits, or off-thread commits are active, and no durable commit fence remains
    /// unsettled.
    ///
    /// Transport callers (`listener.rs`) must additionally verify that both the connection inbox
    /// (no unread or partial frame bytes) and outbox (no unsent reply bytes or pending wire
    /// fences) are empty before migrating the socket and session to another shard.
    #[must_use]
    pub fn can_migrate(&self) -> bool {
        match &self.phase {
            Phase::Ready {
                skip_to_sync,
                activity,
                ..
            } => match (*skip_to_sync, *activity) {
                (false, Activity::Idle) => self
                    .statements
                    .as_ref()
                    .is_none_or(|s| s.status() == TxStatus::Idle && s.can_migrate()),
                (true, _)
                | (_, Activity::CopyIn { .. } | Activity::Waiting(_) | Activity::Committing(_)) => {
                    false
                }
            },
            Phase::Opening { .. }
            | Phase::SaslInitial { .. }
            | Phase::SaslFinal { .. }
            | Phase::Closed => false,
        }
    }

    /// Reads at most one frame from the head of `input` and appends the answer to `out`. Bad input
    /// is answered with ErrorResponse (FATAL ones then [`Next::Close`]); only a message that can't
    /// be written is an `Err`.
    pub fn step(
        &mut self,
        input: &[u8],
        roles: &impl Roles,
        out: &mut Vec<u8>,
    ) -> Result<Step, PgError> {
        self.skipped = false;
        if let Phase::Ready {
            skip_to_sync,
            activity,
        } = self.phase
        {
            return self.ready(skip_to_sync, activity, input, out);
        }
        let phase = std::mem::replace(&mut self.phase, Phase::Closed);
        // Each arm puts the phase back when the connection goes on; one that ends it leaves Closed.
        match phase {
            Phase::Opening {
                first,
                ssl_done,
                gss_done,
            } => self.opening(first, ssl_done, gss_done, input, roles, out),
            Phase::SaslInitial {
                startup,
                role,
                binding,
            } => self.sasl_initial(startup, role, binding, input, out),
            Phase::SaslFinal {
                startup,
                superuser,
                exchange,
            } => self.sasl_final(startup, superuser, exchange, input, out),
            Phase::Ready {
                skip_to_sync,
                activity,
            } => self.ready(skip_to_sync, activity, input, out),
            Phase::Closed => Ok(Step {
                consumed: 0,
                next: Next::Close,
            }),
        }
    }

    fn opening(
        &mut self,
        first: bool,
        ssl_done: bool,
        gss_done: bool,
        input: &[u8],
        roles: &impl Roles,
        out: &mut Vec<u8>,
    ) -> Result<Step, PgError> {
        if first && input.first() == Some(&0x16) {
            // A TLS ClientHello's record type: no startup length starts with it
            // (`backend_startup.c:418-450`).
            if self.config.tls.is_none() {
                return Ok(Step {
                    consumed: 0,
                    next: Next::Close,
                });
            }
            self.phase = Phase::Opening {
                first: false,
                ssl_done: true,
                gss_done,
            };
            return Ok(Step {
                consumed: 0,
                next: Next::StartDirectTls,
            });
        }
        let (body, len) = match wire::startup_frame(input) {
            Ok(Frame::Whole { body, len, .. }) => (body, len),
            Ok(Frame::Need(total)) => {
                self.phase = Phase::Opening {
                    first,
                    ssl_done,
                    gss_done,
                };
                return Ok(Step {
                    consumed: 0,
                    next: Next::Need(total),
                });
            }
            Err(error) => {
                return Ok(Step {
                    consumed: 0,
                    next: Next::CloseLogged(error),
                });
            }
        };
        let mut reader = Reader::new(body);
        let code = reader.u32()?;
        let after = input.len() > len;
        match code {
            wire::SSL_REQUEST_CODE if !ssl_done => {
                if after {
                    return fatal(out, len, &PgError::violation("received unencrypted data after SSL request")
                        .with_detail("This could be either a client-software bug or evidence of an attempted man-in-the-middle attack."));
                }
                let tls = self.config.tls.is_some();
                out.push(if tls { b'S' } else { b'N' });
                self.phase = Phase::Opening {
                    first: false,
                    ssl_done: true,
                    gss_done,
                };
                Ok(Step {
                    consumed: len,
                    next: if tls { Next::StartTls } else { Next::Continue },
                })
            }
            wire::GSS_REQUEST_CODE if !gss_done => {
                if after {
                    return fatal(out, len, &PgError::violation("received unencrypted data after GSSAPI encryption request")
                        .with_detail("This could be either a client-software bug or evidence of an attempted man-in-the-middle attack."));
                }
                out.push(b'N');
                self.phase = Phase::Opening {
                    first: false,
                    ssl_done,
                    gss_done: true,
                };
                Ok(Step {
                    consumed: len,
                    next: Next::Continue,
                })
            }
            wire::CANCEL_REQUEST_CODE => {
                let process_id = reader.i32();
                let key = reader.rest();
                match process_id {
                    Ok(process_id) if (1..=CANCEL_KEY_MAX).contains(&key.len()) => Ok(Step {
                        consumed: len,
                        next: Next::Cancel {
                            process_id,
                            key: key.to_vec(),
                        },
                    }),
                    _ => Ok(Step {
                        consumed: len,
                        next: Next::Close,
                    }),
                }
            }
            version => {
                // SCRAM binds to TLS only on a connection that took it: SSLRequest answered `S` or
                // direct TLS, both only with TLS configured.
                let binding = if ssl_done {
                    self.config.tls.clone().unwrap_or(Binding::None)
                } else {
                    Binding::None
                };
                self.startup_message(version, &mut reader, len, binding, roles, out)
            }
        }
    }

    fn startup_message(
        &mut self,
        requested: u32,
        body: &mut Reader<'_>,
        len: usize,
        binding: Binding,
        roles: &impl Roles,
        out: &mut Vec<u8>,
    ) -> Result<Step, PgError> {
        let (major, minor) = (requested >> 16, requested & 0xffff);
        if major != 3 {
            return fatal(
                out,
                len,
                &PgError::fatal(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    format!(
                        "unsupported frontend protocol {major}.{minor}: server supports 3.0 to 3.2"
                    ),
                ),
            );
        }
        let version = requested.min(PROTOCOL_3_2);
        let (startup, unknown) = match read_startup(version, body) {
            Ok(read) => read,
            Err(error) => return fatal(out, len, &error),
        };
        if requested > PROTOCOL_3_2 || !unknown.is_empty() {
            // NegotiateProtocolVersion, then carry on (`backend_startup.c:877-883`, `:992-1006`).
            let count = i32::try_from(unknown.len())
                .map_err(|_| PgError::violation("invalid length of startup packet"))?;
            wire::message(out, b'v', |out| {
                out.extend_from_slice(&version.to_be_bytes());
                out.extend_from_slice(&count.to_be_bytes());
                for option in &unknown {
                    wire::put_cstr(out, option.as_bytes());
                }
            })?;
        }
        if let Some(error) = self.refused.take() {
            return fatal(out, len, &error);
        }
        let role = roles.role(&startup.user);
        let mechanisms = binding.mechanisms();
        wire::message(out, b'R', |out| {
            out.extend_from_slice(&10i32.to_be_bytes());
            for mechanism in mechanisms {
                wire::put_cstr(out, mechanism.as_bytes());
            }
            out.push(0);
        })?;
        self.phase = Phase::SaslInitial {
            startup,
            role,
            binding,
        };
        Ok(Step {
            consumed: len,
            next: Next::Continue,
        })
    }

    fn sasl_initial(
        &mut self,
        startup: Startup,
        role: Option<Role>,
        binding: Binding,
        input: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<Step, PgError> {
        let (body, len) = match sasl_frame(input, out)? {
            Ok(frame) => frame,
            Err(step) => {
                if step.next != Next::Close {
                    self.phase = Phase::SaslInitial {
                        startup,
                        role,
                        binding,
                    };
                }
                return Ok(step);
            }
        };
        let (mechanism, data) = match read_sasl_initial(body) {
            Ok(parsed) => parsed,
            Err(error) => return fatal(out, len, &error),
        };
        let (secret, superuser, doomed) = match role {
            Some(role) => (role.secret, role.superuser, false),
            None => (
                ScramSecret::mock(startup.user.as_bytes(), &self.config.mock_nonce)?,
                false,
                true,
            ),
        };
        let nonce = scram::base64_encode(&self.seed.scram_nonce);
        match ScramServer::first(secret, doomed, &binding, mechanism, &nonce, data) {
            Ok((exchange, server_first)) => {
                authentication(out, 11, server_first.as_bytes())?;
                self.phase = Phase::SaslFinal {
                    startup,
                    superuser,
                    exchange,
                };
                Ok(Step {
                    consumed: len,
                    next: Next::Continue,
                })
            }
            Err(error) => fatal(out, len, &error),
        }
    }

    fn sasl_final(
        &mut self,
        startup: Startup,
        superuser: bool,
        exchange: ScramServer,
        input: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<Step, PgError> {
        let (body, len) = match sasl_frame(input, out)? {
            Ok(frame) => frame,
            Err(step) => {
                if step.next != Next::Close {
                    self.phase = Phase::SaslFinal {
                        startup,
                        superuser,
                        exchange,
                    };
                }
                return Ok(step);
            }
        };
        let server_final = match exchange.last(body) {
            Ok(Some(server_final)) => server_final,
            Ok(None) => {
                let message = format!(
                    "password authentication failed for user \"{}\"",
                    startup.user
                );
                return fatal(
                    out,
                    len,
                    &PgError::fatal(SqlState::INVALID_PASSWORD, message),
                );
            }
            Err(error) => return fatal(out, len, &error),
        };
        authentication(out, 12, server_final.as_bytes())?;
        authentication(out, 0, &[])?;
        if let Some(open) = self.open.take() {
            match open(&startup) {
                Ok(statements) => self.statements = Some(statements),
                Err(error) => return fatal(out, len, &error),
            }
        }
        self.report(&startup, superuser, out)?;
        let key_len = if startup.version >= PROTOCOL_3_2 {
            self.seed.cancel_key.len()
        } else {
            4
        };
        let key = self.seed.cancel_key.get(..key_len).unwrap_or_default();
        let process_id = self.seed.process_id;
        wire::message(out, b'K', |out| {
            out.extend_from_slice(&process_id.to_be_bytes());
            out.extend_from_slice(key);
        })?;
        self.report_and_ready(out, self.tx_status())?;
        self.startup = Some(Box::new(startup));
        self.phase = Phase::Ready {
            skip_to_sync: false,
            activity: Activity::Idle,
        };
        Ok(Step {
            consumed: len,
            next: Next::Continue,
        })
    }

    /// The 15 settings PostgreSQL 19 reports (`GUC_REPORT` in
    /// `src/backend/utils/misc/guc_parameters.dat`), at their defaults until SET exists, but for
    /// `in_hot_standby`: whether the database is in recovery ([`Statements::in_recovery`]).
    fn report(&self, startup: &Startup, superuser: bool, out: &mut Vec<u8>) -> Result<(), PgError> {
        let iterations = scram::DEFAULT_ITERATIONS.to_string();
        let in_recovery = self.in_recovery();
        self.hot_standby_reported.set(in_recovery);
        for (name, value) in [
            ("application_name", startup.application_name.as_str()),
            ("client_encoding", startup.client_encoding),
            ("DateStyle", "ISO, MDY"),
            ("default_transaction_read_only", "off"),
            ("in_hot_standby", on_off(in_recovery)),
            ("integer_datetimes", "on"),
            ("IntervalStyle", "postgres"),
            ("is_superuser", on_off(superuser)),
            ("scram_iterations", iterations.as_str()),
            ("search_path", "\"$user\", public"),
            ("server_encoding", "UTF8"),
            ("server_version", SERVER_VERSION),
            ("session_authorization", startup.user.as_str()),
            ("standard_conforming_strings", "on"),
            ("TimeZone", self.config.time_zone.as_str()),
        ] {
            parameter_status(out, name, value)?;
        }
        Ok(())
    }

    fn settle(
        &self,
        origin: Origin,
        flow: Flow,
        skip: &mut bool,
        activity: &mut Activity,
        out: &mut Vec<u8>,
    ) -> Result<Next, PgError> {
        match flow {
            Flow::Waiting => {
                *activity = Activity::Waiting(origin);
                Ok(Next::Wait)
            }
            Flow::Committing => {
                *activity = Activity::Committing(origin);
                Ok(Next::WaitCommit)
            }
            Flow::CopyIn => {
                *activity = Activity::CopyIn {
                    extended: origin != Origin::Query,
                };
                Ok(Next::Continue)
            }
            Flow::Done => {
                *activity = Activity::Idle;
                match origin {
                    Origin::Query => {
                        self.report_and_ready(out, self.tx_status())?;
                        Ok(Next::Continue)
                    }
                    Origin::Execute => Ok(Next::Continue),
                    Origin::Flush => Ok(Next::Flush),
                    Origin::Sync => {
                        self.report_and_ready(out, self.tx_status())?;
                        *skip = false;
                        Ok(Next::Continue)
                    }
                }
            }
            Flow::Refused => {
                *activity = Activity::Idle;
                match origin {
                    Origin::Query | Origin::Execute => {
                        *skip = true;
                        Ok(Next::Continue)
                    }
                    Origin::Flush => {
                        *skip = true;
                        Ok(Next::Flush)
                    }
                    Origin::Sync => {
                        self.report_and_ready(out, self.tx_status())?;
                        *skip = false;
                        Ok(Next::Continue)
                    }
                }
            }
            Flow::Fatal => {
                *activity = Activity::Idle;
                Ok(Next::Close)
            }
        }
    }

    /// Flushes any buffered pipelined work before answering a malformed frame or legacy
    /// FunctionCall. Returns `Some(Step { consumed: 0, next })` when flushing fails, suspends, or
    /// closes the connection, leaving the incoming frame unconsumed for `skip_to_sync` or `resume`.
    fn flush_before_barrier(
        &mut self,
        skip: &mut bool,
        next_activity: &mut Activity,
        out: &mut Vec<u8>,
    ) -> Result<Option<Step>, PgError> {
        let Some(statements) = &mut self.statements else {
            return Ok(None);
        };
        let flow = statements.flush(out)?;
        if flow == Flow::Done {
            return Ok(None);
        }
        let next = self.settle(Origin::Execute, flow, skip, next_activity, out)?;
        if next == Next::Close {
            self.phase = Phase::Closed;
            self.startup = None;
        } else {
            self.phase = Phase::Ready {
                skip_to_sync: *skip,
                activity: *next_activity,
            };
        }
        Ok(Some(Step { consumed: 0, next }))
    }

    fn ready(
        &mut self,
        skip_to_sync: bool,
        activity: Activity,
        input: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<Step, PgError> {
        self.skipped = skip_to_sync;
        match activity {
            Activity::Waiting(_) => {
                return Ok(Step {
                    consumed: 0,
                    next: Next::Wait,
                });
            }
            Activity::Committing(_) => {
                return Ok(Step {
                    consumed: 0,
                    next: Next::WaitCommit,
                });
            }
            Activity::CopyIn { extended } => {
                return self.copy_frame(extended, input, out);
            }
            Activity::Idle => {}
        }
        let (tag, body, len) = match wire::message_frame(input, ready_limit) {
            Ok(Frame::Whole { tag, body, len }) => (tag.unwrap_or_default(), body, len),
            Ok(Frame::Need(total)) => {
                return Ok(Step {
                    consumed: 0,
                    next: Next::Need(total),
                });
            }
            Err(error) => {
                self.phase = Phase::Closed;
                self.startup = None;
                return fatal(out, 0, &error);
            }
        };
        let mut skip = skip_to_sync;
        let mut next_activity = Activity::Idle;
        let mut next = Next::Continue;
        if tag == b'B'
            && !skip
            && let Some(statements) = &mut self.statements
            && self.hot_standby_reported.get() == statements.in_recovery()
            && let Some(mut unit) = Paired::read(body, input.get(len..).unwrap_or_default(), whole)
            && let Some(consumed_base) = len.checked_add(unit.then)
        {
            let extra_consumed = Cell::new(0usize);
            let tail = input.get(consumed_base..).unwrap_or_default();
            unit.attach_pipeline(tail, &extra_consumed);
            if let Some(flow) = statements.bind_execute(unit, out)? {
                let consumed = consumed_base.saturating_add(extra_consumed.get());
                let next =
                    self.settle(Origin::Execute, flow, &mut skip, &mut next_activity, out)?;
                if next == Next::Close {
                    self.phase = Phase::Closed;
                    self.startup = None;
                } else {
                    self.phase = Phase::Ready {
                        skip_to_sync: skip,
                        activity: next_activity,
                    };
                }
                return Ok(Step { consumed, next });
            }
        }
        match tag {
            // Terminate and Sync end a skip to Sync; everything else waits it out
            // (`postgres.c:420-443`, `:4839`).
            b'X' => {
                self.phase = Phase::Closed;
                self.startup = None;
                return Ok(Step {
                    consumed: len,
                    next: Next::Close,
                });
            }
            _ if skip && tag != b'S' => {}
            b'Q' => {
                let mut reader = Reader::new(body);
                let sql = match reader.cstr().and_then(|sql| reader.end().map(|()| sql)) {
                    Ok(sql) => sql,
                    Err(error) => {
                        self.phase = Phase::Closed;
                        self.startup = None;
                        return fatal(out, len, &error);
                    }
                };
                let flow = match text(sql) {
                    Ok(sql) => match &mut self.statements {
                        Some(statements) => statements.simple_query(sql, out)?,
                        None => {
                            match empty_query(sql.as_bytes()) {
                                Ok(true) => wire::message(out, b'I', |_| {})?,
                                Ok(false) => wire::error_response(out, &not_yet())?,
                                Err(error) => wire::error_response(out, &error)?,
                            }
                            Flow::Done
                        }
                    },
                    Err(error) => {
                        if let Some(step) =
                            self.flush_before_barrier(&mut skip, &mut next_activity, out)?
                        {
                            return Ok(step);
                        }
                        match &mut self.statements {
                            Some(statements) => statements.refuse_flow(&error, Flow::Done, out)?,
                            None => {
                                wire::error_response(out, &error)?;
                                Flow::Done
                            }
                        }
                    }
                };
                next = self.settle(Origin::Query, flow, &mut skip, &mut next_activity, out)?;
            }
            b'F' => {
                if let Some(step) = self.flush_before_barrier(&mut skip, &mut next_activity, out)? {
                    return Ok(step);
                }
                wire::error_response(out, &not_yet())?;
                self.report_and_ready(out, self.tx_status())?;
            }
            b'P' | b'B' | b'D' | b'E' | b'C' => {
                let flow = match Message::read(tag, body) {
                    Ok(message) => match &mut self.statements {
                        Some(statements) => statements.extended(message, out)?,
                        None => {
                            wire::error_response(out, &not_yet())?;
                            Flow::Refused
                        }
                    },
                    Err(error) => {
                        if let Some(step) =
                            self.flush_before_barrier(&mut skip, &mut next_activity, out)?
                        {
                            return Ok(step);
                        }
                        match &mut self.statements {
                            Some(statements) => {
                                statements.refuse_flow(&error, Flow::Refused, out)?
                            }
                            None => {
                                wire::error_response(out, &not_yet())?;
                                Flow::Refused
                            }
                        }
                    }
                };
                next = self.settle(Origin::Execute, flow, &mut skip, &mut next_activity, out)?;
            }
            b'S' => {
                let flow = match Reader::new(body).end() {
                    Ok(()) => match &mut self.statements {
                        Some(statements) => statements.sync(out)?,
                        None => Flow::Done,
                    },
                    Err(error) => {
                        if let Some(step) =
                            self.flush_before_barrier(&mut skip, &mut next_activity, out)?
                        {
                            return Ok(step);
                        }
                        let error = error.of_statement();
                        match &mut self.statements {
                            Some(statements) => statements.refuse_flow(&error, Flow::Done, out)?,
                            None => {
                                wire::error_response(out, &error)?;
                                Flow::Done
                            }
                        }
                    }
                };
                next = self.settle(Origin::Sync, flow, &mut skip, &mut next_activity, out)?;
            }
            b'H' => match Reader::new(body).end() {
                Ok(()) => {
                    let flow = match &mut self.statements {
                        Some(statements) => statements.flush(out)?,
                        None => Flow::Done,
                    };
                    next = self.settle(Origin::Flush, flow, &mut skip, &mut next_activity, out)?;
                }
                Err(error) => {
                    if let Some(step) =
                        self.flush_before_barrier(&mut skip, &mut next_activity, out)?
                    {
                        return Ok(step);
                    }
                    let error = error.of_statement();
                    let flow = match &mut self.statements {
                        Some(statements) => statements.refuse_flow(&error, Flow::Refused, out)?,
                        None => {
                            wire::error_response(out, &error)?;
                            Flow::Refused
                        }
                    };
                    next = self.settle(Origin::Flush, flow, &mut skip, &mut next_activity, out)?;
                }
            },
            // Copy messages outside a COPY, which PostgreSQL also ignores (`postgres.c:5098-5108`).
            _ => {}
        }
        if next == Next::Close {
            self.phase = Phase::Closed;
            self.startup = None;
        } else {
            self.phase = Phase::Ready {
                skip_to_sync: skip,
                activity: next_activity,
            };
        }
        Ok(Step {
            consumed: len,
            next,
        })
    }
}

impl Session {
    /// A frame while a COPY FROM STDIN goes on (`CopyGetData`, src/backend/commands/copyfromparse.c:246): CopyData,
    /// CopyDone and CopyFail are its data's, Flush and Sync are ignored, and another type loses the protocol's sync.
    fn copy_frame(
        &mut self,
        extended: bool,
        input: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<Step, PgError> {
        if let Some(tag) = input.first().filter(|tag| !b"dcfHS".contains(*tag)) {
            let error = PgError::error(
                SqlState::PROTOCOL_VIOLATION,
                format!("unexpected message type 0x{tag:02X} during COPY from stdin"),
            );
            wire::error_response(out, &error)?;
            self.phase = Phase::Closed;
            self.startup = None;
            return fatal(
                out,
                input.len(),
                &PgError::fatal(
                    SqlState::PROTOCOL_VIOLATION,
                    "terminating connection because protocol synchronization was lost",
                ),
            );
        }
        let (tag, body, len) = match wire::message_frame(input, ready_limit) {
            Ok(Frame::Whole { tag, body, len }) => (tag.unwrap_or_default(), body, len),
            Ok(Frame::Need(total)) => {
                return Ok(Step {
                    consumed: 0,
                    next: Next::Need(total),
                });
            }
            Err(error) => {
                self.phase = Phase::Closed;
                self.startup = None;
                return fatal(out, 0, &error);
            }
        };
        let reason;
        let message = match tag {
            b'd' => Some(Copy::Data(body)),
            b'c' => Some(Copy::Done),
            b'f' => {
                reason = Reader::new(body).cstr().and_then(text);
                match &reason {
                    Ok(reason) => Some(Copy::Fail(reason)),
                    Err(error) => {
                        self.phase = Phase::Closed;
                        self.startup = None;
                        return fatal(out, len, error);
                    }
                }
            }
            _ => None,
        };
        let Some(message) = message else {
            return Ok(Step {
                consumed: len,
                next: Next::Continue,
            });
        };
        let flow = match &mut self.statements {
            Some(statements) => statements.copy(message, out)?,
            None => Flow::Done,
        };
        let origin = if extended {
            Origin::Execute
        } else {
            Origin::Query
        };
        let mut skip = false;
        let mut next_activity = Activity::CopyIn { extended };
        let next = self.settle(origin, flow, &mut skip, &mut next_activity, out)?;
        if next == Next::Close {
            self.phase = Phase::Closed;
            self.startup = None;
        } else {
            self.phase = Phase::Ready {
                skip_to_sync: skip,
                activity: next_activity,
            };
        }
        Ok(Step {
            consumed: len,
            next,
        })
    }

    /// Ready once the statement the Query or the Execute stopped at ([`Next::Wait`]) can run again.
    pub fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if !matches!(
            self.phase,
            Phase::Ready {
                activity: Activity::Waiting(_),
                ..
            }
        ) {
            return Poll::Ready(());
        }
        match &mut self.statements {
            Some(statements) => statements.poll_wait(cx),
            None => Poll::Ready(()),
        }
    }

    /// [`Statements::wait_limits`] of the row-lock wait that just began; `None` outside [`Next::Wait`].
    pub fn wait_limits(&self) -> Option<WaitLimits> {
        if !matches!(
            self.phase,
            Phase::Ready {
                activity: Activity::Waiting(_),
                ..
            }
        ) {
            return None;
        }
        self.statements.as_ref().map(|s| s.wait_limits())
    }

    /// [`Statements::check_deadlock`]; ignored outside [`Next::Wait`].
    pub fn check_deadlock(&mut self) -> bool {
        if !matches!(
            self.phase,
            Phase::Ready {
                activity: Activity::Waiting(_),
                ..
            }
        ) {
            return false;
        }
        self.statements.as_mut().is_some_and(|s| s.check_deadlock())
    }

    /// [`Statements::lock_timed_out`]; ignored outside [`Next::Wait`].
    pub fn lock_timed_out(&mut self) {
        if !matches!(
            self.phase,
            Phase::Ready {
                activity: Activity::Waiting(_),
                ..
            }
        ) {
            return;
        }
        if let Some(statements) = &mut self.statements {
            statements.lock_timed_out();
        }
    }

    /// Goes on with the Query or the Execute a row-lock wait stopped.
    pub fn resume(&mut self, out: &mut Vec<u8>) -> Result<Step, PgError> {
        let Phase::Ready {
            mut skip_to_sync,
            activity: Activity::Waiting(origin),
        } = self.phase
        else {
            // [`Session::refuse_held`] already ended the wait and answered its cycle.
            self.skipped = true;
            return Ok(Step {
                consumed: 0,
                next: Next::Continue,
            });
        };
        self.skipped = false;
        let flow = match &mut self.statements {
            Some(statements) => statements.resume(out)?,
            None => Flow::Done,
        };
        let mut next_activity = Activity::Idle;
        let next = self.settle(origin, flow, &mut skip_to_sync, &mut next_activity, out)?;
        if next == Next::Close {
            self.phase = Phase::Closed;
            self.startup = None;
        } else {
            self.phase = Phase::Ready {
                skip_to_sync,
                activity: next_activity,
            };
        }
        Ok(Step { consumed: 0, next })
    }

    /// The newest commit the session's answers depend on ([`Statements::mark`]).
    #[must_use]
    pub fn mark(&self) -> DurableFence {
        self.statements
            .as_ref()
            .map_or(DurableFence::ZERO, |s| s.mark())
    }

    /// The commit fence the answers written since `mark` wait on ([`Statements::fence`]). None for
    /// a step begun while skipping to Sync that committed nothing: it ran nothing, and 19 answers
    /// the Sync ending the skip with ReadyForQuery alone (REL_19_0 `postgres.c:440-443`, `:4839`,
    /// `:5054-5065`), so a refusal of what the session's earlier answers waited on, already
    /// answered by the skip's ErrorResponse, is not answered again.
    #[must_use]
    pub fn fence(&self, mark: DurableFence) -> Option<DurableFence> {
        let statements = self.statements.as_ref()?;
        if self.skipped {
            let cur = statements.mark();
            if cur.ts == 0 || cur <= mark {
                return None;
            }
        }
        statements.fence(mark)
    }

    /// The newest commit fence durable on disk ([`Statements::durable`]).
    #[must_use]
    pub fn durable(&self) -> DurableFence {
        self.statements
            .as_ref()
            .map_or(DurableFence::MAX, |s| s.durable())
    }

    /// Ready once `fence` is durable ([`Statements::poll_durable`]).
    pub fn poll_durable(
        &mut self,
        fence: DurableFence,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), PgError>> {
        match &mut self.statements {
            Some(statements) => statements.poll_durable(fence, cx),
            None => Poll::Ready(Ok(())),
        }
    }

    /// Releases idle spare session lease bytes before the listener parks (`AC-MB.1.2`).
    pub fn park(&mut self) {
        if let Some(statements) = &mut self.statements {
            statements.park();
        }
    }

    /// The answers `out` holds back on a commit whose flush failed, answered instead as refused
    /// by `error`, as a commit the engine refuses is (docs/design/postgres.md section 12): what
    /// acknowledges or answers on the strength of that commit (a row, CommandComplete,
    /// EmptyQueryResponse, PortalSuspended, CopyInResponse, an earlier refusal) never leaves; what
    /// only says a message was read (ParseComplete, BindComplete, CloseComplete, a description)
    /// leaves in its place up to the first answer dropped, the refusal answering that message and
    /// every later one up to the Sync ignored, as after any ErrorResponse (REL_19_0
    /// `postgres.c:4839`); a cycle none of whose answers is dropped, ended by a Sync or sent by a
    /// Flush, is answered by the refusal alone, so no message is answered twice. Each
    /// ReadyForQuery held follows the refusal and reports `E` where it reported a transaction
    /// block; the last reports the block the session is now in, the refusal ending its statement
    /// as any refusal does ([`Statements::refuse`]). Answers after it, of extended messages whose
    /// Sync is still to come, are refused so, and the messages up to that Sync are skipped, so a
    /// client that sent Flush reads the ErrorResponse. A COPY FROM STDIN whose CopyInResponse is
    /// dropped ends: a Query's with ReadyForQuery, an Execute's skipping to the Sync
    /// (`protocol.sgml`, "COPY Operations"). So does a statement a row-lock wait stopped, a Sync's
    /// as a Query's and a Flush's as an Execute's, here rather than when it is resumed, so its
    /// cycle is refused once; one stopped inside the block the last ReadyForQuery held reported
    /// is that block's statement, so its refusal, not that cycle's, ends it.
    pub fn refuse_held(&mut self, out: &mut Vec<u8>, error: &PgError) -> Result<(), PgError> {
        let held = std::mem::take(out);
        let mut frames = Vec::new();
        let mut at = 0usize;
        while let Some(len) = held
            .get(at.saturating_add(1)..at.saturating_add(5))
            .and_then(|len| <[u8; 4]>::try_from(len).ok())
            .and_then(|len| usize::try_from(u32::from_be_bytes(len)).ok())
        {
            let end = at.saturating_add(1).saturating_add(len);
            let Some(message) = held.get(at..end) else {
                break;
            };
            frames.push(message);
            at = end;
        }
        let last_ready = frames.iter().rposition(|m| m.first() == Some(&b'Z'));
        let unsynced = last_ready.map_or(!frames.is_empty(), |last| {
            last.saturating_add(1) < frames.len()
        });
        let ends_in_block = !unsynced
            && last_ready
                .and_then(|last| frames.get(last))
                .and_then(|m| m.last())
                == Some(&b'T');
        let waiting_in_block = ends_in_block
            && matches!(
                self.phase,
                Phase::Ready {
                    activity: Activity::Waiting(_),
                    ..
                }
            );
        let mut cycle_start = out.len();
        let mut dropped = false;
        for (index, message) in frames.iter().enumerate() {
            match message.first() {
                Some(b'Z') => {}
                Some(b'1' | b'2' | b'3' | b't' | b'T' | b'n' | b'S' | b'N') => {
                    if !dropped {
                        out.extend_from_slice(message);
                    }
                    continue;
                }
                _ => {
                    dropped = true;
                    continue;
                }
            }
            if !dropped {
                out.truncate(cycle_start);
            }
            let held_status = message.last().copied().unwrap_or(b'I');
            let status = if Some(index) == last_ready && ends_in_block && !waiting_in_block {
                self.refuse_statement(error, out)?;
                self.tx_status()
            } else {
                wire::error_response(out, error)?;
                match held_status {
                    b'T' | b'E' => TxStatus::Failed,
                    _ => TxStatus::Idle,
                }
            };
            self.report_and_ready(out, status)?;
            dropped = false;
            cycle_start = out.len();
        }
        if unsynced || last_ready.is_none() || waiting_in_block {
            if !dropped {
                out.truncate(cycle_start);
            }
            self.refuse_statement(error, out)?;
            let ends_cycle = match &mut self.phase {
                Phase::Ready {
                    skip_to_sync,
                    activity,
                    ..
                } => match *activity {
                    Activity::CopyIn { extended: true }
                    | Activity::Waiting(Origin::Execute | Origin::Flush) => {
                        *activity = Activity::Idle;
                        *skip_to_sync = true;
                        false
                    }
                    Activity::CopyIn { extended: false }
                    | Activity::Waiting(Origin::Query | Origin::Sync) => {
                        *activity = Activity::Idle;
                        *skip_to_sync = false;
                        true
                    }
                    Activity::Idle | Activity::Committing(_) => {
                        *skip_to_sync |= unsynced;
                        false
                    }
                },
                Phase::Opening { .. }
                | Phase::SaslInitial { .. }
                | Phase::SaslFinal { .. }
                | Phase::Closed => false,
            };
            if ends_cycle {
                self.report_and_ready(out, self.tx_status())?;
            }
        }
        Ok(())
    }

    /// Answers `error` as the refusal of the statement the session is in ([`Statements::refuse`]).
    fn refuse_statement(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
        match &mut self.statements {
            Some(statements) => statements.refuse(error, out),
            None => wire::error_response(out, error),
        }
    }

    /// Ready once the off-thread commit ([`Next::WaitCommit`]) has finished.
    pub fn poll_commit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if !matches!(
            self.phase,
            Phase::Ready {
                activity: Activity::Committing(_),
                ..
            }
        ) {
            return Poll::Ready(());
        }
        match &mut self.statements {
            Some(statements) => statements.poll_commit(cx),
            None => Poll::Ready(()),
        }
    }

    /// Finishes the off-thread commit ([`Next::WaitCommit`]), emitting `CommandComplete` /
    /// `ErrorResponse` and `ReadyForQuery` (for Simple Query / `Sync`) or resuming remaining
    /// statements in a multi-statement Query.
    pub fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Step, PgError> {
        self.skipped = false;
        let Phase::Ready {
            mut skip_to_sync,
            activity: Activity::Committing(origin),
        } = self.phase
        else {
            return Ok(Step {
                consumed: 0,
                next: Next::Continue,
            });
        };
        let flow = match &mut self.statements {
            Some(statements) => statements.finish_commit(out)?,
            None => Flow::Done,
        };
        let mut next_activity = Activity::Idle;
        let next = self.settle(origin, flow, &mut skip_to_sync, &mut next_activity, out)?;
        if next == Next::Close {
            self.phase = Phase::Closed;
            self.startup = None;
        } else {
            self.phase = Phase::Ready {
                skip_to_sync,
                activity: next_activity,
            };
        }
        Ok(Step { consumed: 0, next })
    }
}

/// Every statement, until Amphora runs PostgreSQL's SQL (docs/design/postgres.md, section 11).
fn not_yet() -> PgError {
    PgError::error(
        SqlState::FEATURE_NOT_SUPPORTED,
        "Amphora does not yet run PostgreSQL statements",
    )
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<Session>();
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn t_pg_1_6_empty_queries_are_whitespace_semicolons_and_comments() {
        assert!(empty_query(b"").unwrap());
        assert!(empty_query(b" ;\n\t; -- note\n /* a /* nested */ one */ ;").unwrap());
        assert!(!empty_query(b"-- note\nSELECT 1").unwrap());
        assert!(!empty_query(b"/* x */ SELECT").unwrap());
        assert_eq!(
            empty_query(b"/* /* */").unwrap_err().code,
            SqlState::SYNTAX_ERROR
        );
    }

    #[test]
    fn t_pg_1_3_names_clip_at_namedatalen_on_a_character_boundary() {
        assert_eq!(clip_name(&"a".repeat(80)).len(), 63);
        let name = format!("{}é", "a".repeat(62));
        assert_eq!(clip_name(&name), "a".repeat(62));
        assert_eq!(clean_ascii(b"app\xff\n"), "app\\xff\\x0a");
    }

    #[test]
    fn t_pg_1_3_client_encodings_a_utf8_server_takes() {
        assert_eq!(client_encoding("UTF-8"), Some("UTF8"));
        assert_eq!(client_encoding("unicode"), Some("UTF8"));
        assert_eq!(client_encoding("SQL_ASCII"), Some("SQL_ASCII"));
        assert_eq!(client_encoding("LATIN1"), None);
    }

    struct StubRoles;

    impl Roles for StubRoles {
        fn role(&self, _user: &str) -> Option<Role> {
            None
        }
    }

    /// Minimal `Statements` test double driving explicit `Flow::Committing` / `Flow::Waiting`
    /// transitions without an engine or OS threads.
    struct StubStatements {
        status: TxStatus,
        next_query: Flow,
        next_extended: Flow,
        next_flush: Flow,
        next_sync: Flow,
        next_copy: Flow,
        next_resume: Flow,
        next_finish_commit: Flow,
        commit_ready: std::sync::Arc<std::sync::atomic::AtomicBool>,
        flush_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        extended_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        bind_execute_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        bind_execute_self_rfq: bool,
        deadlock_calls: usize,
        lock_timeout_calls: usize,
        /// The commit fence not yet durable its answers wait on ([`Statements::fence`]).
        pending: Option<DurableFence>,
        /// What [`Statements::in_recovery`] answers.
        in_recovery: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl Default for StubStatements {
        fn default() -> Self {
            Self {
                status: TxStatus::Idle,
                next_query: Flow::Done,
                next_extended: Flow::Done,
                next_flush: Flow::Done,
                next_sync: Flow::Done,
                next_copy: Flow::Done,
                next_resume: Flow::Done,
                next_finish_commit: Flow::Done,
                commit_ready: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true)),
                flush_calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                extended_calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                bind_execute_calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                bind_execute_self_rfq: false,
                deadlock_calls: 0,
                lock_timeout_calls: 0,
                pending: None,
                in_recovery: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }
    }

    impl Statements for StubStatements {
        fn status(&self) -> TxStatus {
            self.status
        }

        fn in_recovery(&self) -> bool {
            self.in_recovery.load(std::sync::atomic::Ordering::Acquire)
        }

        fn simple_query(&mut self, _sql: &str, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
            Ok(self.next_query)
        }

        fn poll_wait(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
            Poll::Pending
        }

        fn wait_limits(&self) -> WaitLimits {
            WaitLimits {
                deadlock: Duration::from_millis(1),
                lock: Some(Duration::from_millis(1)),
            }
        }

        fn check_deadlock(&mut self) -> bool {
            self.deadlock_calls += 1;
            true
        }

        fn lock_timed_out(&mut self) {
            self.lock_timeout_calls += 1;
        }

        fn resume(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
            Ok(self.next_resume)
        }

        fn poll_commit(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
            if self.commit_ready.load(std::sync::atomic::Ordering::SeqCst) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }

        fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
            if !self.commit_ready.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(Flow::Committing);
            }
            if self.next_finish_commit == Flow::Fatal {
                wire::error_response(
                    out,
                    &PgError::fatal(SqlState::INTERNAL_ERROR, "worker unwound"),
                )?;
                return Ok(Flow::Fatal);
            }
            wire::message(out, b'C', |buf| wire::put_cstr(buf, b"COMMIT"))?;
            Ok(self.next_finish_commit)
        }

        fn extended(&mut self, _message: Message<'_>, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
            self.extended_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self.next_extended)
        }

        fn copy(&mut self, _message: Copy<'_>, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
            Ok(self.next_copy)
        }

        fn flush(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
            self.flush_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.next_flush == Flow::Done {
                wire::message(out, b'C', |buf| wire::put_cstr(buf, b"INSERT 0 1"))?;
            }
            Ok(self.next_flush)
        }

        fn sync(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
            Ok(self.next_sync)
        }

        fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
            wire::error_response(out, error)
        }

        fn bind_execute(
            &mut self,
            unit: Paired<'_>,
            out: &mut Vec<u8>,
        ) -> Result<Option<Flow>, PgError> {
            self.bind_execute_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if !self.bind_execute_self_rfq {
                return Ok(None);
            }
            out.extend_from_slice(&wire::BIND_COMPLETE);
            out.extend_from_slice(&wire::COMPLETE_SELECT_1_AND_RFQ);
            let _ = unit;
            Ok(Some(Flow::Done))
        }

        fn mark(&self) -> DurableFence {
            DurableFence::ZERO
        }

        fn fence(&self, _mark: DurableFence) -> Option<DurableFence> {
            self.pending
        }

        fn durable(&self) -> DurableFence {
            DurableFence::MAX
        }

        fn poll_durable(
            &mut self,
            _fence: DurableFence,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), PgError>> {
            Poll::Ready(Ok(()))
        }
    }

    /// AC-T1.1.1 (a commit whose flush failed is never acknowledged; REV-W2-4C-GEMINI P0/P1). Do:
    /// hold two Syncs' answers (BindComplete, CommandComplete, ReadyForQuery `I` then `T`) and
    /// then an Execute's BindComplete and DataRow with no Sync yet, on a flush that fails. Expect:
    /// each BindComplete kept, no CommandComplete or row; each ReadyForQuery after a `58030`
    /// refusal, the open block reported failed; the unsynced answers refused once and the
    /// session skipping to the Sync.
    #[test]
    fn answers_held_on_a_failed_flush_are_refused_never_acknowledged() {
        let error = PgError::error(SqlState::new("58030"), "could not make a commit durable");
        let mut refusal = Vec::new();
        wire::error_response(&mut refusal, &error).unwrap();
        let mut session = ready_session(StubStatements::default());
        let mut out = Vec::new();
        for status in [b"I", b"T"] {
            out.extend(frame(b'2', b""));
            out.extend(frame(b'C', b"UPDATE 1\0"));
            out.extend(frame(b'Z', status));
        }
        out.extend(frame(b'2', b""));
        out.extend(frame(b'D', &[0, 0]));
        session.refuse_held(&mut out, &error).unwrap();
        let want = [
            frame(b'2', b""),
            refusal.clone(),
            frame(b'Z', b"I"),
            frame(b'2', b""),
            refusal.clone(),
            frame(b'Z', b"E"),
            frame(b'2', b""),
            refusal.clone(),
        ]
        .concat();
        assert_eq!(out, want);
        assert!(matches!(
            session.phase,
            Phase::Ready {
                skip_to_sync: true,
                ..
            }
        ));

        let mut session = ready_session(StubStatements::default());
        let mut out = frame(b'C', b"COMMIT\0");
        session.refuse_held(&mut out, &error).unwrap();
        assert_eq!(out, refusal);
    }

    /// AC-T1.1.1, T-PG.10.1 (REV-W2-4C-R2-GEMINI P1 #1, P1 #2, P2; REV-W2-4C-R3-GEMINI P1). Do:
    /// on a flush that fails, refuse answers held for two Executes before one Sync, with and
    /// without a Describe of each portal; for a Parse, or a Parse, Bind and Describe, sent with
    /// Flush after a Sync, and the same ended by a Sync, or a Close ended by a Sync; for a Parse
    /// and Sync alone, in and out of a transaction block, and a Sync alone; and for a Query's and
    /// an Execute's COPY FROM STDIN. Expect: each message answered at most once, the refusal
    /// answering the first Execute and nothing after it up to the Sync; a Flush tail or a Sync's
    /// cycle that answered nothing on the commit answered by the refusal alone, the tail skipping
    /// to the Sync, the cycle's ReadyForQuery after the refusal; a Query's COPY ended by
    /// ReadyForQuery with no skip, an Execute's skipping to the Sync, the session copying neither.
    #[test]
    fn a_refusal_of_held_answers_answers_each_message_once() {
        let error = PgError::error(SqlState::new("58030"), "could not make a commit durable");
        let mut refusal = Vec::new();
        wire::error_response(&mut refusal, &error).unwrap();
        let refused = |held: &[Vec<u8>], activity: Activity| {
            let mut session = ready_session(StubStatements::default());
            if let Phase::Ready { activity: now, .. } = &mut session.phase {
                *now = activity;
            }
            let mut out = held.concat();
            session.refuse_held(&mut out, &error).unwrap();
            let Phase::Ready {
                skip_to_sync,
                activity,
                ..
            } = session.phase
            else {
                panic!("the session stays ready");
            };
            (out, skip_to_sync, activity)
        };
        let done = || frame(b'C', b"UPDATE 1\0");
        let ready = || frame(b'Z', b"I");

        let two_executes = [frame(b'2', b""), done(), frame(b'2', b""), done(), ready()];
        let want = [frame(b'2', b""), refusal.clone(), ready()].concat();
        assert_eq!(
            refused(&two_executes, Activity::Idle),
            (want, false, Activity::Idle)
        );

        let described = [
            frame(b'2', b""),
            frame(b'n', b""),
            done(),
            frame(b'2', b""),
            frame(b'n', b""),
            done(),
            ready(),
        ];
        let want = [frame(b'2', b""), frame(b'n', b""), refusal.clone(), ready()].concat();
        assert_eq!(
            refused(&described, Activity::Idle),
            (want, false, Activity::Idle)
        );

        let want = [frame(b'2', b""), refusal.clone(), ready(), refusal.clone()].concat();
        let parse_flush = [frame(b'2', b""), done(), ready(), frame(b'1', b"")];
        assert_eq!(
            refused(&parse_flush, Activity::Idle),
            (want.clone(), true, Activity::Idle)
        );
        let parse_bind_describe = [
            frame(b'2', b""),
            done(),
            ready(),
            frame(b'1', b""),
            frame(b'2', b""),
            frame(b'n', b""),
        ];
        assert_eq!(
            refused(&parse_bind_describe, Activity::Idle),
            (want, true, Activity::Idle)
        );

        let copy_in = || frame(b'G', &[0, 0, 0]);
        let query_copy = [done(), ready(), copy_in()];
        let want = [refusal.clone(), ready(), refusal.clone(), ready()].concat();
        assert_eq!(
            refused(&query_copy, Activity::CopyIn { extended: false }),
            (want, false, Activity::Idle)
        );
        let execute_copy = [frame(b'2', b""), copy_in()];
        let want = [frame(b'2', b""), refusal.clone()].concat();
        assert_eq!(
            refused(&execute_copy, Activity::CopyIn { extended: true }),
            (want, true, Activity::Idle)
        );

        let after_execute = [refusal.clone(), ready(), refusal.clone(), ready()].concat();
        let parse_sync = [frame(b'2', b""), done(), ready(), frame(b'1', b""), ready()];
        let close_sync = [frame(b'2', b""), done(), ready(), frame(b'3', b""), ready()];
        let parse_bind_describe_sync = [
            frame(b'2', b""),
            done(),
            ready(),
            frame(b'1', b""),
            frame(b'2', b""),
            frame(b'T', b""),
            ready(),
        ];
        for held in [
            &parse_sync[..],
            &close_sync[..],
            &parse_bind_describe_sync[..],
        ] {
            let want = [frame(b'2', b""), after_execute.clone()].concat();
            assert_eq!(refused(held, Activity::Idle), (want, false, Activity::Idle));
        }
        let want = [refusal.clone(), ready()].concat();
        assert_eq!(
            refused(&[frame(b'1', b""), ready()], Activity::Idle),
            (want.clone(), false, Activity::Idle)
        );
        assert_eq!(
            refused(&[ready()], Activity::Idle),
            (want, false, Activity::Idle)
        );

        let mut session = ready_session(StubStatements {
            status: TxStatus::Failed,
            ..StubStatements::default()
        });
        let mut out = [frame(b'1', b""), frame(b'Z', b"T")].concat();
        session.refuse_held(&mut out, &error).unwrap();
        assert_eq!(out, [refusal.clone(), frame(b'Z', b"E")].concat());
    }

    fn ready_session(statements: StubStatements) -> Session {
        let mut session = Session::new(
            Config {
                tls: None,
                time_zone: "UTC".to_owned(),
                mock_nonce: [0; 32],
            },
            Seed {
                process_id: 1,
                cancel_key: [1; 32],
                scram_nonce: [2; scram::RAW_NONCE_LEN],
            },
        );
        session.statements = Some(Box::new(statements));
        session.startup = Some(Box::new(Startup {
            version: PROTOCOL_3_2,
            user: "ada".to_owned(),
            database: "ada".to_owned(),
            application_name: String::new(),
            client_encoding: "UTF8",
            options: Vec::new(),
        }));
        session.phase = Phase::Ready {
            skip_to_sync: false,
            activity: Activity::Idle,
        };
        session
    }

    fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut buf = vec![tag];
        buf.extend_from_slice(&u32::try_from(body.len() + 4).unwrap().to_be_bytes());
        buf.extend_from_slice(body);
        buf
    }

    /// AC-PG.1.3 (PostgreSQL 19 reports `in_hot_standby` at startup, guc.c:2467-2476, and again
    /// before the ReadyForQuery after it changed, guc.c:2512-2519 and postgres.c:4844): a session
    /// whose database replays another server's log reports `on` among its startup settings; once
    /// that changes, the next ReadyForQuery is preceded by one ParameterStatus with the new value,
    /// in either direction, and an unchanged value is never reported again.
    #[test]
    fn in_hot_standby_is_reported_at_startup_and_before_the_ready_for_query_after_it_changed() {
        let recovering = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut session = ready_session(StubStatements {
            in_recovery: std::sync::Arc::clone(&recovering),
            ..StubStatements::default()
        });
        let startup = session.startup.take().map(|startup| *startup).unwrap();
        let mut out = Vec::new();
        session.report(&startup, false, &mut out).unwrap();
        let on = frame(b'S', b"in_hot_standby\0on\0");
        let off = frame(b'S', b"in_hot_standby\0off\0");
        let reported = out
            .windows(on.len())
            .filter(|w| *w == on.as_slice())
            .count();
        assert_eq!(reported, 1, "startup reports in_hot_standby on once");
        assert!(!out.windows(off.len()).any(|w| w == off.as_slice()));
        session.startup = Some(Box::new(startup));
        let ready = frame(b'Z', b"I");
        let query = |session: &mut Session| {
            let mut out = Vec::new();
            let q = frame(b'Q', b"SELECT 1\0");
            let step = session.step(&q, &StubRoles, &mut out).unwrap();
            assert_eq!(step.consumed, q.len());
            out
        };
        assert_eq!(query(&mut session), ready, "unchanged: no report");
        recovering.store(false, std::sync::atomic::Ordering::Release);
        assert_eq!(query(&mut session), [off.clone(), ready.clone()].concat());
        assert_eq!(query(&mut session), ready, "reported once");
        recovering.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(query(&mut session), [on.clone(), ready.clone()].concat());
        assert_eq!(query(&mut session), ready);
    }

    /// AC-PG.1.3 (REV-L114-L116 Blocker #2): after a role change flips `in_recovery`,
    /// `Session::ready` bypasses `bind_execute`'s self-RFQ fast path once so `Sync` emits
    /// `ParameterStatus(in_hot_standby)` via `report_and_ready`, then immediately resumes
    /// `bind_execute` on the very next pipelined or single `Bind+Execute+Sync`.
    #[test]
    fn in_hot_standby_change_bypasses_self_rfq_bind_execute_once_then_resumes_fast_path() {
        let recovering = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let bind_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut session = ready_session(StubStatements {
            in_recovery: std::sync::Arc::clone(&recovering),
            bind_execute_calls: std::sync::Arc::clone(&bind_calls),
            bind_execute_self_rfq: true,
            ..StubStatements::default()
        });
        let startup = session.startup.take().map(|startup| *startup).unwrap();
        let mut startup_out = Vec::new();
        session.report(&startup, false, &mut startup_out).unwrap();
        session.startup = Some(Box::new(startup));

        let bind_body = b"\0pt\0\0\0\0\0\0\0";
        let exec_body = b"\0\0\0\0\0";
        let one_bes = [
            frame(b'B', bind_body),
            frame(b'E', exec_body),
            frame(b'S', b""),
        ]
        .concat();
        let run_all = |session: &mut Session, input: &[u8]| {
            let mut at = 0usize;
            let mut out = Vec::new();
            while at < input.len() {
                let step = session.step(&input[at..], &StubRoles, &mut out).unwrap();
                assert!(step.consumed > 0);
                at += step.consumed;
            }
            out
        };

        let off = frame(b'S', b"in_hot_standby\0off\0");
        let on = frame(b'S', b"in_hot_standby\0on\0");
        let ready = frame(b'Z', b"I");

        // Steady state while in recovery: fast path runs directly with zero ParameterStatus.
        let steady = run_all(&mut session, &one_bes);
        assert_eq!(bind_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(!steady.windows(off.len()).any(|w| w == off.as_slice()));
        assert!(!steady.windows(on.len()).any(|w| w == on.as_slice()));

        // Promotion (on -> off) followed by a 2-op pipelined Bind+Execute+Sync batch:
        // op 1 bypasses bind_execute and reports in_hot_standby=off before ReadyForQuery;
        // op 2 in the same pipeline buffer immediately resumes bind_execute.
        recovering.store(false, std::sync::atomic::Ordering::Release);
        let pipeline = [one_bes.clone(), one_bes.clone()].concat();
        let batch_out = run_all(&mut session, &pipeline);
        assert_eq!(
            batch_out
                .windows(off.len())
                .filter(|w| *w == off.as_slice())
                .count(),
            1,
            "promoted pipeline must emit ParameterStatus(in_hot_standby=off) exactly once"
        );
        assert!(
            batch_out
                .windows(off.len() + ready.len())
                .any(|w| w == [off.as_slice(), ready.as_slice()].concat().as_slice()),
            "ParameterStatus(in_hot_standby=off) must immediately precede ReadyForQuery"
        );
        assert_eq!(
            bind_calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "second op in pipeline must resume bind_execute fast path"
        );

        // Subsequent single Bind+Execute+Sync stays on bind_execute with no duplicate report.
        let after = run_all(&mut session, &one_bes);
        assert_eq!(bind_calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert!(!after.windows(off.len()).any(|w| w == off.as_slice()));

        // Demotion (off -> on) followed by single Bind+Execute+Sync: reports once, then resumes.
        recovering.store(true, std::sync::atomic::Ordering::Release);
        let demoted = run_all(&mut session, &one_bes);
        assert_eq!(
            demoted
                .windows(on.len())
                .filter(|w| *w == on.as_slice())
                .count(),
            1,
            "demotion must emit ParameterStatus(in_hot_standby=on) once"
        );
        assert_eq!(bind_calls.load(std::sync::atomic::Ordering::SeqCst), 3);
        let steady_again = run_all(&mut session, &one_bes);
        assert_eq!(bind_calls.load(std::sync::atomic::Ordering::SeqCst), 4);
        assert!(!steady_again.windows(on.len()).any(|w| w == on.as_slice()));
    }

    #[test]
    fn wait_commit_isolates_lock_timers_and_defers_ready_for_query() {
        let commit_ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut session = ready_session(StubStatements {
            next_query: Flow::Committing,
            next_sync: Flow::Committing,
            next_extended: Flow::Committing,
            commit_ready: std::sync::Arc::clone(&commit_ready),
            ..StubStatements::default()
        });
        let mut out = Vec::new();
        let query = frame(b'Q', b"COMMIT\0");
        let step = session.step(&query, &StubRoles, &mut out).unwrap();
        assert_eq!(step.consumed, query.len());
        assert_eq!(step.next, Next::WaitCommit);
        assert!(out.is_empty(), "ReadyForQuery must wait for finish_commit");

        // Lock and deadlock timers must never inspect or cancel a WaitCommit state.
        assert_eq!(session.wait_limits(), None);
        assert!(!session.check_deadlock());
        session.lock_timed_out();

        // Premature step() during WaitCommit must consume nothing and remain in WaitCommit.
        let again = session
            .step(&frame(b'Q', b"SELECT 1\0"), &StubRoles, &mut out)
            .unwrap();
        assert_eq!(again.consumed, 0);
        assert_eq!(again.next, Next::WaitCommit);

        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert_eq!(session.poll_commit(&mut cx), Poll::Pending);

        // Premature finish_commit while Pending must preserve WaitCommit with empty output.
        let premature = session.finish_commit(&mut out).unwrap();
        assert_eq!(premature.consumed, 0);
        assert_eq!(premature.next, Next::WaitCommit);
        assert!(
            out.is_empty(),
            "premature finish_commit must emit no frames"
        );

        // Once the worker completes, poll_commit is Ready and finish_commit emits completion + Z.
        commit_ready.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(session.poll_commit(&mut cx), Poll::Ready(()));

        let finished = session.finish_commit(&mut out).unwrap();
        assert_eq!(finished.next, Next::Continue);
        assert_eq!(out[0], b'C');
        assert_eq!(&out[out.len() - 6..], b"Z\x00\x00\x00\x05I");

        // Extended Sync suspending on Flow::Committing defers ReadyForQuery until finish_commit.
        out.clear();
        let sync = frame(b'S', b"");
        let step = session.step(&sync, &StubRoles, &mut out).unwrap();
        assert_eq!(step.next, Next::WaitCommit);
        assert!(out.is_empty());
        let finished = session.finish_commit(&mut out).unwrap();
        assert_eq!(finished.next, Next::Continue);
        assert_eq!(&out[out.len() - 6..], b"Z\x00\x00\x00\x05I");

        // Extended Execute committing emits no ReadyForQuery after finish_commit.
        out.clear();
        let exec = frame(b'E', &[0, 0, 0, 0, 0]);
        let step = session.step(&exec, &StubRoles, &mut out).unwrap();
        assert_eq!(step.next, Next::WaitCommit);
        let finished = session.finish_commit(&mut out).unwrap();
        assert_eq!(finished.next, Next::Continue);
        assert!(!out.windows(6).any(|w| w == b"Z\x00\x00\x00\x05I"));
    }

    #[test]
    fn fatal_finish_commit_closes_session_without_ready_for_query() {
        let mut session = ready_session(StubStatements {
            next_query: Flow::Committing,
            next_finish_commit: Flow::Fatal,
            ..StubStatements::default()
        });
        let mut out = Vec::new();
        let step = session
            .step(&frame(b'Q', b"COMMIT\0"), &StubRoles, &mut out)
            .unwrap();
        assert_eq!(step.next, Next::WaitCommit);
        let closed = session.finish_commit(&mut out).unwrap();
        assert_eq!(closed.next, Next::Close);
        assert_eq!(out[0], b'E');
        assert!(!out.windows(6).any(|w| w == b"Z\x00\x00\x00\x05I"));
        assert!(session.startup().is_none(), "session phase must be Closed");
        assert_eq!(
            session
                .step(&frame(b'Q', b"SELECT 1\0"), &StubRoles, &mut out)
                .unwrap()
                .next,
            Next::Close
        );
    }

    #[test]
    fn session_transitions_cleanly_between_wait_and_wait_commit() {
        // Wait -> resume -> WaitCommit -> finish_commit -> Waiting -> resume -> Done.
        let mut session = ready_session(StubStatements {
            next_query: Flow::Waiting,
            next_resume: Flow::Committing,
            next_finish_commit: Flow::Waiting,
            ..StubStatements::default()
        });
        let mut out = Vec::new();
        let query = frame(b'Q', b"UPDATE t SET v = 1; COMMIT; UPDATE t SET v = 2\0");
        assert_eq!(
            session.step(&query, &StubRoles, &mut out).unwrap().next,
            Next::Wait
        );
        assert!(session.wait_limits().is_some());
        assert_eq!(session.resume(&mut out).unwrap().next, Next::WaitCommit);
        assert_eq!(session.wait_limits(), None);
        assert_eq!(session.finish_commit(&mut out).unwrap().next, Next::Wait);
        assert!(session.wait_limits().is_some());

        // Calling finish_commit out of state must not close the session.
        let noop = session.finish_commit(&mut out).unwrap();
        assert_eq!(noop.next, Next::Continue);
        assert!(session.startup().is_some());
        assert!(session.wait_limits().is_some());
    }

    /// AC-T1.1.1 (19 answers the Sync that ends a skip to Sync with ReadyForQuery alone,
    /// `postgres.c:420-443`, `:4839`; REV-W2-4C-GEMINI P1). Do: in a session whose answers wait on
    /// a commit not yet durable, refuse a Flush so the session skips to Sync, step a Sync, then
    /// another Sync. Expect: the first ReadyForQuery waits on no commit, so a refusal of that
    /// commit already answered is not answered again; the second, not ending a skip, waits on it.
    #[test]
    fn a_sync_ending_a_skip_to_sync_waits_on_no_commit() {
        let mut session = ready_session(StubStatements {
            next_flush: Flow::Refused,
            pending: Some(DurableFence::new(0, 7)),
            ..StubStatements::default()
        });
        let mut out = Vec::new();
        let step = session
            .step(&frame(b'H', b""), &StubRoles, &mut out)
            .unwrap();
        assert_eq!(step.next, Next::Flush);
        assert_eq!(
            session.fence(DurableFence::ZERO),
            Some(DurableFence::new(0, 7)),
            "the refused Flush's answers wait"
        );
        let sync = frame(b'S', b"");
        out.clear();
        assert_eq!(
            session.step(&sync, &StubRoles, &mut out).unwrap().next,
            Next::Continue
        );
        assert_eq!(out, b"Z\x00\x00\x00\x05I");
        assert_eq!(
            session.fence(DurableFence::ZERO),
            None,
            "the skip's ErrorResponse answered"
        );
        out.clear();
        session.step(&sync, &StubRoles, &mut out).unwrap();
        assert_eq!(out, b"Z\x00\x00\x00\x05I");
        assert_eq!(
            session.fence(DurableFence::ZERO),
            Some(DurableFence::new(0, 7)),
            "a Sync ending no skip waits"
        );
    }

    #[test]
    fn flush_invokes_statements_flush_and_preserves_waiting_and_skip_to_sync() {
        let flush_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let extended_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut session = ready_session(StubStatements {
            next_flush: Flow::Done,
            flush_calls: std::sync::Arc::clone(&flush_calls),
            extended_calls: std::sync::Arc::clone(&extended_calls),
            ..StubStatements::default()
        });
        let mut out = Vec::new();
        let flush = frame(b'H', b"");
        let step = session.step(&flush, &StubRoles, &mut out).unwrap();
        assert_eq!(step.consumed, flush.len());
        assert_eq!(step.next, Next::Flush);
        assert_eq!(flush_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            out[0], b'C',
            "Flush must emit flushed frames before returning Next::Flush"
        );

        // Flush returning Flow::Refused sets skip_to_sync, skips trailing messages (including
        // another Flush) until Sync, and returns Next::Flush so the client receives the error.
        let flush_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let extended_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut session = ready_session(StubStatements {
            next_flush: Flow::Refused,
            flush_calls: std::sync::Arc::clone(&flush_calls),
            extended_calls: std::sync::Arc::clone(&extended_calls),
            ..StubStatements::default()
        });
        out.clear();
        let step = session.step(&flush, &StubRoles, &mut out).unwrap();
        assert_eq!(step.consumed, flush.len());
        assert_eq!(step.next, Next::Flush);
        assert_eq!(flush_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Subsequent Execute and Flush must be skipped while skip_to_sync is active.
        let exec = frame(b'E', &[0, 0, 0, 0, 0]);
        assert_eq!(
            session.step(&exec, &StubRoles, &mut out).unwrap().next,
            Next::Continue
        );
        assert_eq!(
            session.step(&flush, &StubRoles, &mut out).unwrap().next,
            Next::Continue
        );
        assert_eq!(extended_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(flush_calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        // Sync clears skip_to_sync and emits ReadyForQuery.
        let sync = frame(b'S', b"");
        assert_eq!(
            session.step(&sync, &StubRoles, &mut out).unwrap().next,
            Next::Continue
        );
        assert_eq!(&out[out.len() - 6..], b"Z\x00\x00\x00\x05I");

        // Flush returning Flow::Waiting suspends in Wait and emits Next::Flush upon resume.
        let mut session = ready_session(StubStatements {
            next_flush: Flow::Waiting,
            next_resume: Flow::Done,
            ..StubStatements::default()
        });
        out.clear();
        let step = session.step(&flush, &StubRoles, &mut out).unwrap();
        assert_eq!(step.consumed, flush.len());
        assert_eq!(step.next, Next::Wait);
        assert!(session.wait_limits().is_some());
        let resumed = session.resume(&mut out).unwrap();
        assert_eq!(resumed.consumed, 0);
        assert_eq!(resumed.next, Next::Flush);
    }

    #[test]
    fn can_migrate_is_true_only_when_ready_idle_and_settled() {
        // Fresh Opening session cannot migrate.
        let mut opening = Session::new(
            Config {
                tls: None,
                time_zone: "UTC".to_owned(),
                mock_nonce: [0; 32],
            },
            Seed {
                process_id: 1,
                cancel_key: [1; 32],
                scram_nonce: [2; scram::RAW_NONCE_LEN],
            },
        );
        assert!(!opening.can_migrate());
        assert!(!opening.is_ready());

        // StartupMessage moves Opening -> SaslInitial: still cannot migrate.
        let mut body = PROTOCOL_3_2.to_be_bytes().to_vec();
        body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
        let mut startup_pkt = u32::try_from(body.len() + 4)
            .unwrap()
            .to_be_bytes()
            .to_vec();
        startup_pkt.extend_from_slice(&body);
        let mut out = Vec::new();
        let step = opening.step(&startup_pkt, &StubRoles, &mut out).unwrap();
        assert_eq!(step.consumed, startup_pkt.len());
        assert!(matches!(opening.phase, Phase::SaslInitial { .. }));
        assert!(!opening.can_migrate());
        assert!(!opening.is_ready());

        // SASLInitialResponse moves SaslInitial -> SaslFinal: still cannot migrate.
        let client_first = b"n,,n=,r=rOprNGfwEbeRWgbNEkqO";
        let mut initial = scram::MECHANISM.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&i32::try_from(client_first.len()).unwrap().to_be_bytes());
        initial.extend_from_slice(client_first);
        let sasl_init = frame(b'p', &initial);
        out.clear();
        let step = opening.step(&sasl_init, &StubRoles, &mut out).unwrap();
        assert_eq!(step.consumed, sasl_init.len());
        assert!(matches!(opening.phase, Phase::SaslFinal { .. }));
        assert!(!opening.can_migrate());
        assert!(!opening.is_ready());

        // Ready + Idle + TxStatus::Idle + settled fence => can migrate.
        let mut session = ready_session(StubStatements::default());
        assert!(session.is_ready());
        assert!(session.can_migrate());

        // Non-idle TxStatus blocks migration.
        assert!(
            !ready_session(StubStatements {
                status: TxStatus::InTransaction,
                ..StubStatements::default()
            })
            .can_migrate()
        );
        assert!(
            !ready_session(StubStatements {
                status: TxStatus::Failed,
                ..StubStatements::default()
            })
            .can_migrate()
        );

        // Unsettled durable fence blocks migration.
        assert!(
            !ready_session(StubStatements {
                pending: Some(DurableFence::new(0, 9)),
                ..StubStatements::default()
            })
            .can_migrate()
        );

        // Every non-Idle Activity and skip_to_sync blocks migration.
        for (skip, activity) in [
            (true, Activity::Idle),
            (false, Activity::CopyIn { extended: false }),
            (false, Activity::CopyIn { extended: true }),
            (false, Activity::Waiting(Origin::Query)),
            (false, Activity::Waiting(Origin::Execute)),
            (false, Activity::Committing(Origin::Query)),
            (false, Activity::Committing(Origin::Sync)),
        ] {
            if let Phase::Ready {
                skip_to_sync,
                activity: slot,
                ..
            } = &mut session.phase
            {
                *skip_to_sync = skip;
                *slot = activity;
            }
            assert!(
                !session.can_migrate(),
                "must not migrate when skip_to_sync={skip}, activity={activity:?}"
            );
        }

        // Closed session cannot migrate.
        session.phase = Phase::Closed;
        assert!(!session.is_ready());
        assert!(!session.can_migrate());
    }
}
