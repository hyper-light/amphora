//! Amphora on its own (CP-T1.13; AC-T1.13.1, AC-T1.13.5, T-T1.13.1): one member of a replicated
//! database as a long-running server, its peers and its clients over TCP, set up on each machine by
//! `scripts/cluster.sh` (docs/runbook.md).
//!
//! - `amphora serve CONFIG`: runs the member CONFIG describes, on its data. It reopens from what it
//!   kept, so a member killed and started again by its service manager rejoins on its own data; a
//!   replica that fences (its outgoing queue full, its log refused) ends the process with the reason,
//!   and the service manager starts it again from durable state.
//! - `amphora health CONFIG`: asks every member for its status; healthy when every member answers,
//!   all name the same leader, each holds the configured voters and none is fenced.
//! - `amphora ask CONFIG NODE REQUEST`: one request to one member (`status`, `exec SQL`,
//!   `count SQL`, `cut on|off` and `disk cut|hang|held|back` (`held`: wait until the hung disk
//!   holds an operation) where the member's config says
//!   `drills = on`, `member …`, `reload` (its TLS files read again, for the links made from then
//!   on: a certificate renewed), and
//!   `leader WAIT_MS`: wait until the member knows its group's leader, at most WAIT_MS, and answer
//!   `leader=ID addr=HOST:PORT term=T`; woken by the election's step, never by polling).
//! - `amphora drill load|check`: the fire drills' writers and their loss count ([`load`], [`check`]).
//!
//! The config, one per member (`key = value` lines, `#` comments; every key below but `drills`,
//! `quorum_guard`, `spanning`, `voters` and the TLS files required, none defaulted, an unknown key
//! refused):
//!
//! ```text
//! node = 1                                   # this member's ID
//! members = 1@a:7401,2@b:7401,3@c:7401       # every member's ID and address, as its peers reach it
//! data = /home/me/.local/share/amphora/1     # this member's database and log
//! class = persisted                          # or replicated (then spanning = N)
//! secret_file = /home/me/.config/amphora/secret
//! deadline_ms = 5000                         # how long one request, connect or open may take
//! drills = off                               # on: the member takes `cut` (a split at its transport)
//!                                            # and `disk` (its log's disk cut or hung)
//! quorum_guard = off                         # on: forbid even-quorum shrink and guard voter evictions
//! cert_file = /home/me/.config/amphora/member-1.pem   # with key_file and roots_file, or none
//! key_file = /home/me/.config/amphora/member-1.key
//! roots_file = /home/me/.config/amphora/roots.pem
//! ```
//!
//! With `cert_file`, `key_file` and `roots_file` (PEM: this member's certificate chain, its own
//! first; its private key; the deployment's authority), every link runs inside mutual TLS 1.3 under
//! the owner transport's rules ([`crate::transport::network`]): each side presents its chain and
//! verifies the other's under the roots, a member's certificate naming the host its peers and
//! clients reach it by, and the protocol agreed is [`ALPN`]. A client (`amphora ask`, `health`,
//! `drill`) presents the chain of the config it reads. Without them the link is not encrypted.
//!
//! A connection's first byte says what it carries: `R` (a peer's Raft records that carry its log:
//! appends and snapshots), `H` (a peer's other Raft records: heartbeats, votes and every answer),
//! `C` (a client's requests) or `Q` (a client's SQL). The member answers with a challenge (32 random bytes) and the
//! other side proves it holds the cluster's secret with HMAC-SHA256(secret, challenge || kind)
//! (RFC 2104); the secret never crosses the link.
//! Then `R` and `H`: the sender's node ID (u64, little endian) and records, each its length (u32, little
//! endian, at most the replica's own record bound) and its bytes; `C`: requests, one line each,
//! each answered by one line, `ok …` or `err …`, a line at most the API's request bound; `Q`:
//! frames, each its length (u32, little endian) and a postcard value, a request at most the API's
//! request bound and an answer's frames each at most its result bound: statements with bound
//! parameters, answered with typed rows and their columns' names, an answer past one frame in
//! several from version 2 ([`SqlClient`]; docs/design/client-protocol.md, decision 2).
//!
//! Bounds: one connection of each records kind per peer (a new one of that kind from the same
//! peer closes the old); each
//! client connection takes a descriptor from the process's budget ([`crate::descriptors`]) and is
//! refused when there is none; each peer's queue holds at most the replica's own outgoing bound, past
//! which records are lost as a congested link loses them, and Raft sends again what it needs.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, IoSlice, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(test)]
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use amphora_api::replication::{
    Durability, Fates, MemberChange, Outbound, QuorumPolicy, ReplicaConfig, Route,
};
use amphora_api::{Refusal, Statement, Value};
use anyhow::{Context, anyhow, bail, ensure};
use hmac::{Hmac, Mac};
#[cfg(feature = "cli")]
use hyper_rt::runtime::LocalRuntime;
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::OutgoingBound;
use crate::daemon::DaemonStopError;
#[cfg(feature = "cli")]
use crate::daemon::runtime_config;
use crate::database::replicated::{
    CONTROL_RECORD_BYTES, DirectPush, MuxIntake, OutboundSink, PeerDrainSample,
};
use crate::database::{Database, LogDisk};
use crate::lifecycle::{Lifecycle, LifecycleState, graceful_shutdown};
#[cfg(feature = "cli")]
use crate::lifecycle::{run_signal_loop, subscribe_signals};
use crate::memory::{self, Use};
use crate::replication::ReplicaHandle;
use crate::reshard::GroupId;
use crate::transport::network::{self, Credentials};

pub(crate) const RECORDS: u8 = b'R';
pub(crate) const CLIENT: u8 = b'C';
pub(crate) const SQL: u8 = b'Q';
/// A peer's control records (`Route::Control`), on a connection of their own beside its
/// `RECORDS` (CP-T1.13, replication.md "Decision (lane P9)"): a heartbeat, a vote and their answers
/// are never written, read or stepped behind an append. A kind appended; framed as `RECORDS` is.
pub(crate) const CONTROL: u8 = b'H';
/// Legacy peer log replication connection for `postgres.db`, still accepted on receive for rolling
/// upgrades (`R48 §4.5`).
pub(crate) const PG_RECORDS: u8 = b'P';
/// Legacy peer control connection for `postgres.db`, still accepted on receive for rolling
/// upgrades (`R48 §4.5`).
pub(crate) const PG_CONTROL: u8 = b'G';
/// Multiplexed peer log appends (`Route::Log`) for all Raft groups on a node (`R48 §4.5`).
/// Frame layout: `u32` BE payload length (`8 + record.len()`) + `u64` BE `group_id` + record bytes.
pub(crate) const MUX_RECORDS: u8 = b'M';
/// Multiplexed peer control records (`Route::Control`: heartbeats, votes, `ReadIndex`, leases,
/// snapshot `Ack`/`Abort`) for all Raft groups on a node (`R48 §4.5`).
pub(crate) const MUX_CONTROL: u8 = b'N';
/// Multiplexed peer bulk snapshot transfers (`Route::Snapshot`: `MsgSnapshot` / `snap_wire`
/// `Start`/`Data` chunks) for all Raft groups on a node (`R48 §4.5`), isolated from appends and
/// control links.
pub(crate) const MUX_SNAPSHOT: u8 = b'S';
/// Multiplexed peer stateful PostgreSQL remote execution stream (`R48 §5.4`, `AC-T1.14.3`).
/// Uses `b'X'` because `b'Q'` is already allocated to [`SQL`] for native SQLite wire clients.
/// Frame layout matches `MUX_*`: `u32` BE payload length (`8 + payload.len()`) + `u64` BE `group_id`
/// + `postcard`-encoded `RemotePgFrame`.
pub(crate) const MUX_PG_REMOTE: u8 = b'X';
/// Raft group ID of `<data_dir>/state.db` (`R48 §4.1`).
pub(crate) const STATE_GROUP_ID: GroupId = GroupId(0);
/// Size of the `u64` big-endian group ID prefix inside every multiplexed peer frame payload.
pub(crate) const MUX_GROUP_ID_BYTES: usize = 8;
/// Size of the multiplexed peer frame header (`u32` BE payload length + `u64` BE group ID).
pub(crate) const MUX_FRAME_HEADER_BYTES: usize = 4 + MUX_GROUP_ID_BYTES;
/// The newest version of a `Q` connection's frames this side speaks. A variant appended to
/// [`SqlRequest`] or [`SqlAnswer`] raises it and is sent only at a version agreed that takes it
/// (docs/design/client-protocol.md, decision 2). A format value. 3: Refusal gained
/// Serialization ([`SQL_VERSION_SERIALIZATION`]). 4: prepared statements run by id
/// ([`SQL_VERSION_PREPARED`]). 5: native prepared batch reads/writes ([`SQL_VERSION_BATCH`]).
pub const SQL_VERSION: u32 = 5;
/// The oldest version of a `Q` connection's frames this side speaks. A format value.
pub(crate) const SQL_VERSION_MIN: u32 = 1;
/// The first `Q` version whose clients take [`Refusal::Serialization`]; an older one is sent the
/// `Invalid` it was (local-owner-transport.md, "Version 10").
pub(crate) const SQL_VERSION_SERIALIZATION: u32 = 3;
/// The first `Q` version whose clients prepare a statement once and run it by its id
/// ([`SqlRequest::Prepare`] through [`SqlRequest::ClosePrepared`]); an older one is refused them.
pub(crate) const SQL_VERSION_PREPARED: u32 = 4;
/// The first `Q` version whose clients send native prepared batch frames
/// ([`SqlRequest::ExecReadBatch`], [`SqlRequest::ExecWriteBatch`]); an older one is refused them.
pub(crate) const SQL_VERSION_BATCH: u32 = 5;
/// The challenge's length: SHA-256's output length (FIPS 180-4), HMAC-SHA256's block of proof.
pub(crate) const NONCE: usize = 32;
/// HMAC-SHA256's tag length (RFC 2104 with SHA-256: 32 bytes).
pub(crate) const TAG: usize = 32;
/// The shortest secret taken: RFC 2104 §3 asks a key of at least the hash's output length.
pub(crate) const SECRET_MIN: usize = 32;
/// A request or answer line's most bytes: the API's request bound.
pub(crate) const LINE_MAX: usize = amphora_api::REQUEST_MAX;
/// The protocol a member's links agree inside mutual TLS (RFC 7301), this one's own name: a peer
/// that speaks another, the owner transport's included, is refused at the handshake. A format value.
pub const ALPN: &[u8] = b"amphora-serve";

/// One member as the config names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub node: u64,
    pub addr: String,
}

/// One member's config ([`Config::parse`]).
#[derive(Clone)]
pub struct Config {
    pub node: u64,
    pub members: Vec<Member>,
    pub data: PathBuf,
    pub class: Durability,
    pub secret_file: PathBuf,
    pub deadline: Duration,
    pub drills: bool,
    /// Enable strict membership safety (`QuorumPolicy::strict()`, default `false`).
    pub quorum_guard: bool,
    /// The members that vote from the start; the others named in `members` are spares, known by
    /// address and started as learners, for `amphora member` to add (default: every member).
    pub voters: BTreeSet<u64>,
    /// The files mutual TLS takes on every link, or none: the links unencrypted.
    pub tls: Option<TlsFiles>,
}

/// A member's mutual TLS files, PEM each ([`Config`]'s `cert_file`, `key_file`, `roots_file`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsFiles {
    /// This member's certificate chain, its own first.
    pub cert: PathBuf,
    /// Its private key.
    pub key: PathBuf,
    /// The deployment's authority: the roots every member's chain is verified under.
    pub roots: PathBuf,
}

const KEYS: [&str; 13] = [
    "node",
    "members",
    "data",
    "class",
    "spanning",
    "secret_file",
    "deadline_ms",
    "drills",
    "voters",
    "quorum_guard",
    "cert_file",
    "key_file",
    "roots_file",
];

impl Config {
    /// The config's text read, every value checked: refused with the line and the reason.
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let mut keys: BTreeMap<&str, &str> = BTreeMap::new();
        for (n, line) in text.lines().enumerate() {
            let at = n.saturating_add(1);
            let line = line.split_once('#').map_or(line, |(kept, _)| kept).trim();
            if line.is_empty() {
                continue;
            }
            let (k, v) = line
                .split_once('=')
                .ok_or_else(|| anyhow!("line {at}: not `key = value`"))?;
            let (k, v) = (k.trim(), v.trim());
            ensure!(
                KEYS.contains(&k),
                "line {at}: unknown key {k} (keys: {})",
                KEYS.join(", ")
            );
            ensure!(keys.insert(k, v).is_none(), "line {at}: {k} given twice");
        }
        let take = |k: &str| {
            keys.get(k)
                .copied()
                .ok_or_else(|| anyhow!("the config names no {k}"))
        };
        let node: u64 = take("node")?.parse().context("node")?;
        let mut members = Vec::new();
        for m in take("members")?.split(',') {
            let m = m.trim();
            let (id, addr) = m
                .split_once('@')
                .ok_or_else(|| anyhow!("member {m}: not ID@HOST:PORT"))?;
            let id: u64 = id.parse().with_context(|| format!("member {m}"))?;
            ensure!(id > 0, "member {m}: IDs start at 1");
            ensure!(
                addr.rsplit_once(':')
                    .is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok()),
                "member {m}: not ID@HOST:PORT"
            );
            members.push(Member {
                node: id,
                addr: addr.to_owned(),
            });
        }
        let ids: BTreeSet<u64> = members.iter().map(|m| m.node).collect();
        ensure!(ids.len() == members.len(), "members: an ID given twice");
        ensure!(ids.contains(&node), "node {node} isn't among the members");
        let voters: BTreeSet<u64> = match keys.get("voters").copied() {
            None => ids.clone(),
            Some(v) => v
                .split(',')
                .map(|n| {
                    n.trim()
                        .parse::<u64>()
                        .with_context(|| format!("voters: {n}"))
                })
                .collect::<anyhow::Result<_>>()?,
        };
        ensure!(!voters.is_empty(), "voters names none");
        ensure!(
            voters.is_subset(&ids),
            "voters names a node that isn't among the members"
        );
        let class = match take("class")? {
            "persisted" => {
                ensure!(
                    !keys.contains_key("spanning"),
                    "spanning is the replicated class's"
                );
                Durability::Persisted
            }
            // Each member its own fate: each on a machine of its own (docs/runbook.md).
            "replicated" => Durability::Replicated(Fates {
                of: members.iter().map(|m| (m.node, m.node)).collect(),
                spanning: take("spanning")?.parse().context("spanning")?,
            }),
            other => bail!("class {other}: persisted or replicated"),
        };
        let deadline_ms: u64 = take("deadline_ms")?.parse().context("deadline_ms")?;
        ensure!(deadline_ms > 0, "deadline_ms takes at least 1");
        let drills = match keys.get("drills").copied() {
            None | Some("off") => false,
            Some("on") => true,
            Some(other) => bail!("drills {other}: on or off"),
        };
        let quorum_guard = match keys.get("quorum_guard").copied() {
            None | Some("off") => false,
            Some("on") => true,
            Some(other) => bail!("quorum_guard {other}: on or off"),
        };
        let tls = match (
            keys.get("cert_file").copied(),
            keys.get("key_file").copied(),
            keys.get("roots_file").copied(),
        ) {
            (None, None, None) => None,
            (Some(cert), Some(key), Some(roots)) => Some(TlsFiles {
                cert: PathBuf::from(cert),
                key: PathBuf::from(key),
                roots: PathBuf::from(roots),
            }),
            _ => bail!("cert_file, key_file and roots_file go together: all three or none"),
        };
        Ok(Self {
            node,
            members,
            data: PathBuf::from(take("data")?),
            class,
            secret_file: PathBuf::from(take("secret_file")?),
            deadline: Duration::from_millis(deadline_ms),
            drills,
            quorum_guard,
            voters,
            tls,
        })
    }

    /// The config at `path`.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("in {}", path.display()))
    }

    /// The cluster's secret, its trailing whitespace dropped.
    pub fn secret(&self) -> anyhow::Result<Vec<u8>> {
        let mut bytes = std::fs::read(&self.secret_file)
            .with_context(|| format!("reading {}", self.secret_file.display()))?;
        while bytes.last().is_some_and(u8::is_ascii_whitespace) {
            bytes.pop();
        }
        ensure!(
            bytes.len() >= SECRET_MIN,
            "{}: a secret of at least {SECRET_MIN} bytes (RFC 2104 §3)",
            self.secret_file.display()
        );
        Ok(bytes)
    }

    /// What this config's links prove: the cluster's secret, inside mutual TLS from its files when
    /// it names them, each file read and checked here.
    pub fn keys(&self) -> anyhow::Result<Keys> {
        let secret = self.secret()?;
        let Some(files) = &self.tls else {
            return Ok(Keys::plain(secret));
        };
        Keys::from_tls_files(secret, files)
    }

    fn member(&self, node: u64) -> anyhow::Result<&Member> {
        self.members
            .iter()
            .find(|m| m.node == node)
            .ok_or_else(|| anyhow!("no member {node}"))
    }
}

fn resolve(addr: &str) -> anyhow::Result<SocketAddr> {
    addr.to_socket_addrs()
        .with_context(|| format!("resolving {addr}"))?
        .next()
        .ok_or_else(|| anyhow!("{addr} names no address"))
}

/// What a link to a member proves ([`Config::keys`]): the cluster's secret, and mutual TLS when
/// the config names its files.
#[derive(Clone)]
pub struct Keys {
    secret: Vec<u8>,
    tls: Option<Arc<Renewable>>,
}

/// A member's mutual TLS as its files hold it now, read again by [`Keys::reload`]: links made
/// after a reload use what it read; links already made keep the session they agreed.
struct Renewable {
    files: TlsFiles,
    generation: AtomicU64,
    now: std::sync::RwLock<Arc<Tls>>,
}

impl Renewable {
    fn now(&self) -> anyhow::Result<Arc<Tls>> {
        Ok(Arc::clone(
            &*self.now.read().map_err(|_| anyhow!("TLS keys poisoned"))?,
        ))
    }
}

/// Both sides of a member's mutual TLS.
struct Tls {
    listener: network::Listener,
    dialer: network::Dialer,
}

impl Tls {
    /// `files` read and checked: the chain, its key and the roots, each PEM.
    fn read(files: &TlsFiles) -> anyhow::Result<Self> {
        let refused = |e: amphora_api::Refusal| anyhow!("mutual TLS: {e:?}");
        let credentials = Credentials::from_pem_files(&files.cert, &files.key, &files.roots)
            .map_err(refused)
            .with_context(|| {
                format!(
                    "reading {}, {} and {}",
                    files.cert.display(),
                    files.key.display(),
                    files.roots.display()
                )
            })?;
        Ok(Self {
            listener: credentials.listener(ALPN).map_err(refused)?,
            dialer: credentials.dialer(ALPN).map_err(refused)?,
        })
    }
}

impl Keys {
    /// The secret alone: the links of a cluster whose configs name no TLS files.
    pub fn plain(secret: Vec<u8>) -> Self {
        Self { secret, tls: None }
    }

    /// Secret plus mutual TLS loaded and verified immediately from PEM `files`.
    pub fn from_tls_files(secret: Vec<u8>, files: &TlsFiles) -> anyhow::Result<Self> {
        Ok(Self {
            secret,
            tls: Some(Arc::new(Renewable {
                files: files.clone(),
                generation: AtomicU64::new(0),
                now: std::sync::RwLock::new(Arc::new(Tls::read(files)?)),
            })),
        })
    }

    /// The monotonic TLS reload generation (0 when plain or before the first reload).
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.tls
            .as_ref()
            .map_or(0, |tls| tls.generation.load(Ordering::Acquire))
    }

    pub(crate) fn secret_bytes(&self) -> &[u8] {
        &self.secret
    }

    pub(crate) fn tls_files(&self) -> Option<&TlsFiles> {
        self.tls.as_ref().map(|tls| &tls.files)
    }

    /// Reads the TLS files again (CP-T1.13: a certificate renewed, `scripts/cluster.sh renew`):
    /// links made from now on present the new chain and verify under the new roots; links already
    /// made keep theirs. Files that don't read or don't check are refused, and the keys held stay.
    /// Woken by the request that asks for it, sent once the new files are in place: never a
    /// poll of the files.
    pub fn reload(&self) -> anyhow::Result<()> {
        let Some(tls) = &self.tls else {
            bail!("this config names no TLS files: nothing to reload");
        };
        let fresh = Arc::new(Tls::read(&tls.files)?);
        *tls.now.write().map_err(|_| anyhow!("TLS keys poisoned"))? = fresh;
        tls.generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// `s`, accepted, inside mutual TLS by `until` when these keys hold it.
    fn accepted(&self, s: TcpStream, until: Instant) -> anyhow::Result<Link> {
        match &self.tls {
            None => Ok(Link::Plain(s)),
            Some(tls) => Ok(Link::Accepted(Box::new(
                tls.now()?
                    .listener
                    .accept(s, until)
                    .map_err(|e| anyhow!("mutual TLS: {e:?}"))?,
            ))),
        }
    }

    /// `s`, connected to `addr`, inside mutual TLS by `until` when these keys hold it: the
    /// member's certificate must name `addr`'s host.
    fn dialed(&self, s: TcpStream, addr: &str, until: Instant) -> anyhow::Result<Link> {
        match &self.tls {
            None => Ok(Link::Plain(s)),
            Some(tls) => {
                let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
                // An IPv6 address in a member's address is bracketed ([::1]:7401).
                let host = host.trim_start_matches('[').trim_end_matches(']');
                Ok(Link::Dialed(Box::new(
                    tls.now()?
                        .dialer
                        .connect(s, host, until)
                        .map_err(|e| anyhow!("mutual TLS with {addr}: {e:?}"))?,
                )))
            }
        }
    }
}

/// POSIX.1-2008 `_XOPEN_IOV_MAX` (minimum guaranteed iovec slots per `writev(2)` call across
/// POSIX platforms, and well within Linux `UIO_MAXIOV` / macOS `IOV_MAX` = 1024 and Windows
/// `WSASend`). Each framed Raft record uses 2 slices (4-byte LE length prefix + payload), bounding
/// one zero-allocation stack vectored batch to 8 records.
const PEER_IOV_SLOTS: usize = 16;
const PEER_IOV_RECORDS: usize = PEER_IOV_SLOTS / 2;

fn write_all_vectored<W: Write>(
    writer: &mut W,
    mut slices: &mut [IoSlice<'_>],
) -> std::io::Result<()> {
    while !slices.is_empty() {
        match writer.write_vectored(slices) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole vectored peer batch",
                ));
            }
            Ok(n) => IoSlice::advance_slices(&mut slices, n),
            Err(ref err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

/// One link's stream: the socket, or the socket inside mutual TLS.
enum Link {
    Plain(TcpStream),
    Accepted(Box<network::Accepted>),
    Dialed(Box<network::Dialed>),
}

impl Link {
    /// Writes a batch of multiplexed `(payload_len, group_id, record)` frames (`u32` BE
    /// `8 + record.len()` + `u64` BE `group_id` + `record`), coalescing headers and payloads across
    /// groups into a single stack `IoSlice` vectored write on plaintext TCP (`writev`/`WSASend`) or
    /// one coalesced TLS record write on mutual TLS (`R48 §4.5`).
    fn write_mux_batch(
        &mut self,
        frames: &[(u32, u64, &[u8])],
        staging: &mut Vec<u8>,
    ) -> std::io::Result<()> {
        if frames.is_empty() {
            return Ok(());
        }
        match self {
            Self::Plain(s) => {
                for chunk in frames.chunks(PEER_IOV_RECORDS) {
                    let mut headers = [[0u8; MUX_FRAME_HEADER_BYTES]; PEER_IOV_RECORDS];
                    for (slot, (len, group_id, _)) in headers.iter_mut().zip(chunk.iter()) {
                        let (len_dst, gid_dst) = slot.split_at_mut(4);
                        len_dst.copy_from_slice(&len.to_be_bytes());
                        gid_dst.copy_from_slice(&group_id.to_be_bytes());
                    }
                    let mut slices = [IoSlice::new(&[]); PEER_IOV_SLOTS];
                    let mut slice_count = 0usize;
                    for (hdr_bytes, (_, _, payload)) in headers.iter().zip(chunk.iter()) {
                        if let Some(dst) = slices.get_mut(slice_count) {
                            *dst = IoSlice::new(hdr_bytes);
                            slice_count = slice_count.saturating_add(1);
                        }
                        if !payload.is_empty()
                            && let Some(dst) = slices.get_mut(slice_count)
                        {
                            *dst = IoSlice::new(payload);
                            slice_count = slice_count.saturating_add(1);
                        }
                    }
                    if let Some(active) = slices.get_mut(..slice_count) {
                        write_all_vectored(s, active)?;
                    }
                }
                s.flush()
            }
            Self::Accepted(_) | Self::Dialed(_) => {
                staging.clear();
                let mut total = 0usize;
                for (_, _, payload) in frames {
                    total = total
                        .saturating_add(MUX_FRAME_HEADER_BYTES)
                        .saturating_add(payload.len());
                }
                staging.reserve(total);
                for (len, group_id, payload) in frames {
                    staging.extend_from_slice(&len.to_be_bytes());
                    staging.extend_from_slice(&group_id.to_be_bytes());
                    staging.extend_from_slice(payload);
                }
                let res = self.write_all(staging).and_then(|()| self.flush());
                if staging.capacity() > amphora_api::REQUEST_MAX {
                    staging.clear();
                    staging.shrink_to(amphora_api::REQUEST_MAX);
                }
                res
            }
        }
    }
}

impl Read for Link {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.read(buf),
            Self::Accepted(s) => s.read(buf),
            Self::Dialed(s) => s.read(buf),
        }
    }
}

impl Write for Link {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(s) => s.write(buf),
            Self::Accepted(s) => s.write(buf),
            Self::Dialed(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(s) => s.flush(),
            Self::Accepted(s) => s.flush(),
            Self::Dialed(s) => s.flush(),
        }
    }
}

fn keyed(secret: &[u8]) -> anyhow::Result<Hmac<Sha256>> {
    <Hmac<Sha256> as Mac>::new_from_slice(secret).map_err(|e| anyhow!("the secret as a key: {e}"))
}

fn after(deadline: Duration) -> anyhow::Result<Instant> {
    Instant::now()
        .checked_add(deadline)
        .ok_or_else(|| anyhow!("a deadline past the clock's range"))
}

/// What one member's connections share.
/// The connections a node refused for not proving the cluster's secret. A node started with a secret
/// of its own looks like this from every other, and its group answers nothing until they share one,
/// so the operator is told, on standard error too: the shipped binary subscribes to no events. Told
/// at the first and then whenever the count has doubled, for a refused peer dials again for ever.
#[derive(Default)]
pub(crate) struct SecretRefusals(AtomicU64);

impl SecretRefusals {
    pub(crate) fn refused(&self, from: Option<std::net::SocketAddr>) {
        let count = self.0.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        if !count.is_power_of_two() {
            return;
        }
        let from = from.map_or_else(|| "an unknown address".to_owned(), |from| from.to_string());
        tracing::warn!(
            target: "amphora.daemon",
            event = "cluster_secret_refused",
            %from,
            count,
            "refused a connection that doesn't hold the cluster's secret"
        );
        let _ = writeln!(
            std::io::stderr().lock(),
            "amphora: refused a connection from {from}: it doesn't hold this cluster's secret. Every node needs the same `secret` file in its data folder ({count} refused so far)"
        );
    }
}

struct Shared {
    node: u64,
    ids: BTreeSet<u64>,
    db: Database,
    cut: Arc<AtomicBool>,
    deadline: Duration,
    keys: Keys,
    drills: bool,
    /// This member's raft log, whose disk `disk` cuts or hangs.
    log: PathBuf,
    /// Each member's address as the config names it, for the `leader` request's answer.
    addrs: BTreeMap<u64, String>,
    /// Monotonic identifier assigned to each accepted peer link to avoid connection-replacement ABA
    /// races on `peer_disconnected`.
    next_link_id: AtomicU64,
    /// Each peer's active connection of each kind (`RECORDS`, `CONTROL`), keyed with its monotonic
    /// `conn_id`, to close it when the peer opens another of that kind.
    links: Mutex<BTreeMap<(u64, u8), (u64, TcpStream)>>,
    secret_refusals: SecretRefusals,
    /// Admits each request while the member serves, and counts those running for its stop to drain.
    lifecycle: Arc<Lifecycle>,
}

struct QueuedPeerRecord {
    bytes: Vec<u8>,
    sheddable: bool,
}

/// Result of pushing one outbound Raft record into a [`PeerQueue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerPushOutcome {
    /// Enqueued; `evicted` counts older sheddable records displaced to make room for a non-sheddable
    /// record (`MsgReadIndex`, `MsgPropose`, votes, hand-offs).
    Queued { evicted: u64 },
    /// Sheddable record (`MsgAppend`, heartbeats, bulk snapshot chunks) dropped because the route
    /// queue reached its learned drain bound; Raft resends it.
    Shed,
    /// Non-sheddable record refused because even the hard `MemoryBudget` queue room was full, though
    /// `evicted` older sheddable records were dropped for it.
    Full { evicted: u64 },
    /// Queue was closed or its lock was poisoned.
    Closed,
}

/// Node-wide outbound peer queue byte counter shared across every Raft group on the node
/// (`R48 §4.5`, MB.1). Eliminates the `1 / replica_count` memory division that broke from 3+
/// replicas while bounding aggregate outbound bytes and guaranteeing every group can always hold at
/// least one record of any wire-legal size.
#[derive(Default)]
pub(crate) struct PeerRoom(AtomicU64);

impl PeerRoom {
    /// Takes `bytes` more if they `fit` beside what is held, and answers whether they did.
    fn take(&self, bytes: u64, fit: impl Fn(u64) -> bool) -> bool {
        self.0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                fit(held).then(|| held.saturating_add(bytes))
            })
            .is_ok()
    }

    /// Unconditionally accounts `bytes` for a group's guaranteed single-record reservation.
    fn take_guaranteed(&self, bytes: u64) {
        let _ = self
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_add(bytes))
            });
    }

    fn give(&self, bytes: u64) {
        let _ = self
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_sub(bytes))
            });
    }

    pub(crate) fn held(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }
}

/// Pairs the node-wide [`PeerRoom`] with one group's own live outbound byte counter so every
/// reservation and release keeps node and per-group accounting strictly in lockstep.
#[derive(Clone, Default)]
struct GroupRoom {
    node: Arc<PeerRoom>,
    group: Arc<AtomicU64>,
}

impl GroupRoom {
    fn new(node: &Arc<PeerRoom>) -> Self {
        Self {
            node: Arc::clone(node),
            group: Arc::new(AtomicU64::new(0)),
        }
    }

    fn take_if(&self, bytes: u64, fit: impl Fn(u64) -> bool) -> bool {
        if self.node.take(bytes, fit) {
            let _ = self
                .group
                .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                    Some(held.saturating_add(bytes))
                });
            true
        } else {
            false
        }
    }

    fn take_guaranteed(&self, bytes: u64) {
        self.node.take_guaranteed(bytes);
        let _ = self
            .group
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_add(bytes))
            });
    }

    fn give(&self, bytes: u64) {
        self.node.give(bytes);
        let _ = self
            .group
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_sub(bytes))
            });
    }

    fn node_held(&self) -> u64 {
        self.node.held()
    }

    fn group_held(&self) -> u64 {
        self.group.load(Ordering::Acquire)
    }
}

/// Event-driven outbound peer queue dynamically bounded by the replica's learned drain limits
/// ([`OutgoingBound`]) and process queue memory room, replacing any fixed message constant.
#[derive(Default)]
struct PeerQueueState {
    messages: VecDeque<QueuedPeerRecord>,
    bytes: u64,
    /// Bytes and records its sender took and is not done with yet.
    sending: (u64, u64),
    /// The owner is to be rung when the sender is next done with a batch.
    resend_armed: bool,
    busy_since: Option<Instant>,
    /// Bytes and records written to the peer's socket since the owner last looked.
    drained_bytes: u64,
    drained_messages: u64,
    drained_busy_ns: u64,
}

impl PeerQueueState {
    /// The bytes and records held, waiting or with the sender.
    fn held(&self) -> (u64, u64) {
        let waiting = u64::try_from(self.messages.len()).unwrap_or(u64::MAX);
        (
            self.bytes.saturating_add(self.sending.0),
            waiting.saturating_add(self.sending.1),
        )
    }

    /// Drops the oldest waiting record raft sends again, its bytes given back to `room`; whether
    /// there was one.
    fn evict(&mut self, room: &GroupRoom) -> bool {
        let oldest = self.messages.iter().position(|rec| rec.sheddable);
        let Some(evicted) = oldest.and_then(|at| self.messages.remove(at)) else {
            return false;
        };
        let len = u64::try_from(evicted.bytes.len()).unwrap_or(u64::MAX);
        self.bytes = self.bytes.saturating_sub(len);
        room.give(len);
        self.resend_armed = true;
        true
    }
}

struct GroupQueue {
    queue: PeerQueueState,
    group_room: GroupRoom,
    on_resend: Arc<dyn Fn() + Send + Sync>,
    queued_in_turn: bool,
}

#[derive(Default)]
struct LinkState {
    groups: BTreeMap<GroupId, GroupQueue>,
    turn: VecDeque<GroupId>,
    closed: bool,
}

struct BatchGroup {
    group: GroupId,
    group_room: GroupRoom,
    bytes: u64,
    messages: u64,
}

/// One coalesced batch popped from a shared [`PeerLink`] across one or more groups.
#[derive(Default)]
pub(crate) struct MuxBatch {
    frames: Vec<(GroupId, Vec<u8>)>,
    groups: Vec<BatchGroup>,
}

impl MuxBatch {
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self {
            frames: Vec::with_capacity(cap),
            groups: Vec::with_capacity(cap),
        }
    }

    fn clear(&mut self) {
        self.frames.clear();
        self.groups.clear();
    }

    fn record_group(&mut self, group: GroupId, group_room: &GroupRoom, bytes: u64) {
        if let Some(entry) = self.groups.iter_mut().find(|g| g.group == group) {
            entry.bytes = entry.bytes.saturating_add(bytes);
            entry.messages = entry.messages.saturating_add(1);
        } else {
            self.groups.push(BatchGroup {
                group,
                group_room: group_room.clone(),
                bytes,
                messages: 1,
            });
        }
    }
}

/// One `(peer, route)` shared outbound link multiplexing every registered group's records onto a
/// single sender thread and TCP connection (`R48 §4.5`).
pub(crate) struct PeerLink {
    state: Mutex<LinkState>,
    ready: Condvar,
}

impl PeerLink {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(LinkState::default()),
            ready: Condvar::new(),
        })
    }

    fn register_group(
        &self,
        group_id: GroupId,
        group_room: GroupRoom,
        on_resend: Arc<dyn Fn() + Send + Sync>,
    ) {
        if let Ok(mut guard) = self.state.lock()
            && let Some(old) = guard.groups.insert(
                group_id,
                GroupQueue {
                    queue: PeerQueueState::default(),
                    group_room,
                    on_resend,
                    queued_in_turn: false,
                },
            )
        {
            if old.queued_in_turn {
                guard.turn.retain(|&id| id != group_id);
            }
            if old.queue.bytes > 0 {
                old.group_room.give(old.queue.bytes);
            }
        }
    }

    fn unregister_group(&self, group_id: GroupId) {
        if let Ok(mut guard) = self.state.lock()
            && let Some(old) = guard.groups.remove(&group_id)
        {
            if old.queued_in_turn {
                guard.turn.retain(|&id| id != group_id);
            }
            if old.queue.bytes > 0 {
                old.group_room.give(old.queue.bytes);
            }
        }
    }

    /// Rings `group_id`'s owner when the sender is next done with a batch containing that group.
    pub(crate) fn arm_resend_wake(&self, group_id: GroupId) {
        if let Ok(mut guard) = self.state.lock()
            && let Some(gq) = guard.groups.get_mut(&group_id)
        {
            gq.queue.resend_armed = true;
        }
    }

    /// Drops waiting sheddable records belonging to `group_id`, oldest first, until `enough`; how
    /// many.
    fn evict_until(&self, group_id: GroupId, enough: impl Fn() -> bool) -> u64 {
        let Ok(mut guard) = self.state.lock() else {
            return 0;
        };
        let Some(gq) = guard.groups.get_mut(&group_id) else {
            return 0;
        };
        let mut evicted = 0u64;
        while !enough() && gq.queue.evict(&gq.group_room) {
            evicted = evicted.saturating_add(1);
        }
        evicted
    }

    /// Enqueues `bytes` for `group_id` using Raft's `sheddable` classification:
    /// - `sheddable == true`: held to `bound`, shed on congestion because Raft resends them.
    /// - `sheddable == false`: evicts older sheddable records of `group_id` first and admits up to
    ///   `hard_bytes` (or unconditionally when `group_id`'s queue on this link is empty).
    pub(crate) fn try_push_classified(
        &self,
        group_id: GroupId,
        bytes: Vec<u8>,
        sheddable: bool,
        bound: OutgoingBound,
        hard_bytes: u64,
    ) -> PeerPushOutcome {
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let Ok(mut guard) = self.state.lock() else {
            return PeerPushOutcome::Closed;
        };
        if guard.closed {
            return PeerPushOutcome::Closed;
        }
        let Some(gq) = guard.groups.get_mut(&group_id) else {
            return PeerPushOutcome::Closed;
        };
        let msg_limit = bound.messages.max(1);
        let byte_limit = bound.bytes.max(1);
        if sheddable {
            let within_messages = gq.queue.messages.len() < msg_limit;
            let within_bytes =
                gq.queue.messages.is_empty() || gq.queue.bytes.saturating_add(len) <= byte_limit;
            if !within_messages || !within_bytes {
                gq.queue.resend_armed = true;
                return PeerPushOutcome::Shed;
            }
            if gq.queue.busy_since.is_none() {
                gq.queue.busy_since = Some(Instant::now());
            }
            gq.queue.bytes = gq.queue.bytes.saturating_add(len);
            gq.queue.messages.push_back(QueuedPeerRecord {
                bytes,
                sheddable: true,
            });
            let enqueue_turn = !gq.queued_in_turn;
            if enqueue_turn {
                gq.queued_in_turn = true;
            }
            if enqueue_turn {
                guard.turn.push_back(group_id);
            }
            self.ready.notify_one();
            return PeerPushOutcome::Queued { evicted: 0 };
        }
        let mut evicted = 0u64;
        while gq.queue.messages.len() >= msg_limit
            || gq.queue.bytes.saturating_add(len) > byte_limit
        {
            if !gq.queue.evict(&gq.group_room) {
                break;
            }
            evicted = evicted.saturating_add(1);
        }
        let hard_limit = hard_bytes.max(byte_limit);
        if !gq.queue.messages.is_empty() && gq.queue.bytes.saturating_add(len) > hard_limit {
            return PeerPushOutcome::Full { evicted };
        }
        if gq.queue.busy_since.is_none() {
            gq.queue.busy_since = Some(Instant::now());
        }
        gq.queue.bytes = gq.queue.bytes.saturating_add(len);
        gq.queue.messages.push_back(QueuedPeerRecord {
            bytes,
            sheddable: false,
        });
        let enqueue_turn = !gq.queued_in_turn;
        if enqueue_turn {
            gq.queued_in_turn = true;
        }
        if enqueue_turn {
            guard.turn.push_back(group_id);
        }
        self.ready.notify_one();
        PeerPushOutcome::Queued { evicted }
    }

    /// Waits event-driven for up to `max_records` queued frames across waiting groups in fair
    /// round-robin `turn` order (draining a full batch from the sole active group when uncontended,
    /// or one record per turn per group when multiple groups are active so no busy group starves a
    /// quiet one), returning `false` once closed and drained (or poisoned).
    pub(crate) fn pop_batch(&self, out: &mut MuxBatch, max_records: usize) -> bool {
        out.clear();
        let take_limit = max_records.max(1);
        let Ok(mut guard) = self.state.lock() else {
            return false;
        };
        loop {
            while out.frames.len() < take_limit {
                let Some(gid) = guard.turn.pop_front() else {
                    break;
                };
                let contended = !guard.turn.is_empty();
                let mut re_enqueue = false;
                if let Some(gq) = guard.groups.get_mut(&gid) {
                    gq.queued_in_turn = false;
                    let slice_cap = if contended {
                        1
                    } else {
                        take_limit.saturating_sub(out.frames.len())
                    };
                    let mut taken = 0usize;
                    while taken < slice_cap {
                        let Some(rec) = gq.queue.messages.pop_front() else {
                            break;
                        };
                        let len = u64::try_from(rec.bytes.len()).unwrap_or(u64::MAX);
                        gq.queue.bytes = gq.queue.bytes.saturating_sub(len);
                        gq.queue.sending.0 = gq.queue.sending.0.saturating_add(len);
                        gq.queue.sending.1 = gq.queue.sending.1.saturating_add(1);
                        out.record_group(gid, &gq.group_room, len);
                        out.frames.push((gid, rec.bytes));
                        taken = taken.saturating_add(1);
                    }
                    if !gq.queue.messages.is_empty() {
                        gq.queued_in_turn = true;
                        re_enqueue = true;
                    }
                }
                if re_enqueue {
                    guard.turn.push_back(gid);
                }
            }
            if !out.frames.is_empty() {
                return true;
            }
            for gq in guard.groups.values_mut() {
                if gq.queue.messages.is_empty()
                    && gq.queue.sending.1 == 0
                    && let Some(since) = gq.queue.busy_since.take()
                {
                    let elapsed = u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    gq.queue.drained_busy_ns = gq.queue.drained_busy_ns.saturating_add(elapsed);
                }
            }
            if guard.closed {
                return false;
            }
            let Ok(next) = self.ready.wait(guard) else {
                return false;
            };
            guard = next;
        }
    }

    /// Releases a completed `batch`'s bytes back to each group's [`GroupRoom`] (and the node-wide
    /// [`PeerRoom`]), records socket-drained counters when `sent`, closes per-group busy intervals
    /// once dry, and rings any group owner that armed a resend wake.
    pub(crate) fn finish_batch(&self, batch: &mut MuxBatch, sent: bool) {
        let mut wakes: Vec<Arc<dyn Fn() + Send + Sync>> = Vec::new();
        {
            let Ok(mut guard) = self.state.lock() else {
                for bg in &batch.groups {
                    bg.group_room.give(bg.bytes);
                }
                batch.clear();
                return;
            };
            for bg in &batch.groups {
                bg.group_room.give(bg.bytes);
                if let Some(gq) = guard.groups.get_mut(&bg.group) {
                    gq.queue.sending.0 = gq.queue.sending.0.saturating_sub(bg.bytes);
                    gq.queue.sending.1 = gq.queue.sending.1.saturating_sub(bg.messages);
                    if sent {
                        gq.queue.drained_bytes = gq.queue.drained_bytes.saturating_add(bg.bytes);
                        gq.queue.drained_messages =
                            gq.queue.drained_messages.saturating_add(bg.messages);
                    }
                    if gq.queue.messages.is_empty()
                        && gq.queue.sending.1 == 0
                        && let Some(since) = gq.queue.busy_since.take()
                    {
                        let elapsed = u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX);
                        gq.queue.drained_busy_ns = gq.queue.drained_busy_ns.saturating_add(elapsed);
                    }
                    if std::mem::take(&mut gq.queue.resend_armed) {
                        wakes.push(Arc::clone(&gq.on_resend));
                    }
                }
            }
        }
        batch.clear();
        for wake in wakes {
            wake();
        }
    }

    /// Reads and resets drained byte/message/busy-time counters plus current held bytes/messages
    /// for `group_id`.
    pub(crate) fn take_drain_sample(&self, group_id: GroupId) -> (u64, u64, u64, u64, u64) {
        let Ok(mut guard) = self.state.lock() else {
            return (0, 0, 0, 0, 0);
        };
        let Some(gq) = guard.groups.get_mut(&group_id) else {
            return (0, 0, 0, 0, 0);
        };
        if let Some(since) = gq.queue.busy_since {
            let now = Instant::now();
            let elapsed =
                u64::try_from(now.saturating_duration_since(since).as_nanos()).unwrap_or(u64::MAX);
            gq.queue.drained_busy_ns = gq.queue.drained_busy_ns.saturating_add(elapsed);
            gq.queue.busy_since = Some(now);
        }
        let bytes = std::mem::take(&mut gq.queue.drained_bytes);
        let msgs = std::mem::take(&mut gq.queue.drained_messages);
        let busy_ns = std::mem::take(&mut gq.queue.drained_busy_ns);
        let (held_bytes, held_msgs) = gq.queue.held();
        (bytes, msgs, busy_ns, held_bytes, held_msgs)
    }

    /// The bytes and records held for `group_id`, waiting or with this link's sender.
    pub(crate) fn held(&self, group_id: GroupId) -> (u64, u64) {
        self.state
            .lock()
            .ok()
            .and_then(|guard| guard.groups.get(&group_id).map(|gq| gq.queue.held()))
            .unwrap_or((0, 0))
    }

    pub(crate) fn close(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.closed = true;
            self.ready.notify_all();
        }
    }
}

/// Shared policies attached to a [`MuxPeerHub`] and its per-group [`MuxGroupSink`]s.
#[derive(Clone)]
pub(crate) struct MuxHubPolicy {
    pub(crate) cut: Option<Arc<AtomicBool>>,
    pub(crate) log_target: &'static str,
    pub(crate) on_shed: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Direct owner-to-shared-[`PeerLink`] outbound sink for one Raft group (`R48 §4.5`).
pub(crate) struct MuxGroupSink {
    group_id: GroupId,
    links: BTreeMap<(u64, Route), Arc<PeerLink>>,
    group_room: GroupRoom,
    peer_ids: Vec<u64>,
    policy: MuxHubPolicy,
    hub: Weak<MuxPeerHub>,
    ended: AtomicBool,
    on_ended_cb: Box<dyn Fn(&Refusal) + Send + Sync>,
}

impl MuxGroupSink {
    fn new(
        group_id: GroupId,
        links: BTreeMap<(u64, Route), Arc<PeerLink>>,
        group_room: GroupRoom,
        policy: MuxHubPolicy,
        hub: Weak<MuxPeerHub>,
        on_ended_cb: impl Fn(&Refusal) + Send + Sync + 'static,
    ) -> Self {
        let mut peer_ids: Vec<u64> = links.keys().map(|(id, _)| *id).collect();
        peer_ids.dedup();
        Self {
            group_id,
            links,
            group_room,
            peer_ids,
            policy,
            hub,
            ended: AtomicBool::new(false),
            on_ended_cb: Box::new(on_ended_cb),
        }
    }

    /// Reserves `len` bytes from the node-wide [`PeerRoom`] while guaranteeing every group can
    /// always hold at least one record of any wire-legal size (`<= room_limit`), regardless of
    /// group count (`R48 §4.5`). Non-sheddable (`kept`) records evict only this group's waiting
    /// sheddable records first.
    fn reserve(
        &self,
        len: u64,
        room_limit: u64,
        kept: bool,
        lost: &mut Vec<u64>,
        evicted: &mut u64,
    ) -> bool {
        let control = u64::try_from(CONTROL_RECORD_BYTES).unwrap_or(u64::MAX);
        let link_count = u64::try_from(self.links.len().max(1)).unwrap_or(u64::MAX);
        let control_reserve = control.saturating_mul(link_count);
        let most = if len <= control {
            room_limit
        } else {
            room_limit.saturating_sub(control_reserve)
        };
        let fit_global = |held: u64| held.saturating_add(len) <= most;
        if self.group_room.take_if(len, fit_global) {
            return true;
        }
        let group_held = self.group_room.group_held();
        if (group_held == 0 && len <= room_limit)
            || (group_held <= control_reserve && group_held.saturating_add(len) <= room_limit)
        {
            self.group_room.take_guaranteed(len);
            return true;
        }
        // Armed before looking again: what a sender gives back later rings this group's owner.
        self.arm_resend_wake();
        if kept && len <= room_limit {
            for ((peer, _), link) in &self.links {
                let gone = link.evict_until(self.group_id, || {
                    fit_global(self.group_room.node_held()) || self.group_room.group_held() == 0
                });
                *evicted = evicted.saturating_add(gone);
                if gone > 0 && !lost.contains(peer) {
                    lost.push(*peer);
                }
            }
        }
        if self.group_room.take_if(len, fit_global) {
            return true;
        }
        let group_held = self.group_room.group_held();
        if (group_held == 0 && len <= room_limit)
            || (group_held <= control_reserve && group_held.saturating_add(len) <= room_limit)
        {
            self.group_room.take_guaranteed(len);
            return true;
        }
        false
    }

    fn shed(&self, records: u64) {
        if let Some(on_shed) = &self.policy.on_shed {
            for _ in 0..records {
                on_shed();
            }
        }
    }
}

impl OutboundSink for MuxGroupSink {
    fn deliver(
        &self,
        record: Outbound,
        sheddable: bool,
        bound: OutgoingBound,
        room: u64,
        lost: &mut Vec<u64>,
    ) -> DirectPush {
        if self
            .policy
            .cut
            .as_ref()
            .is_some_and(|cut| cut.load(Ordering::Relaxed))
        {
            return DirectPush::Queued { evicted: 0 };
        }
        let Outbound { to, bytes, route } = record;
        let Some(link) = self.links.get(&(to, route)) else {
            return DirectPush::Closed;
        };
        let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        if !sheddable && len > room {
            return DirectPush::PastRoom;
        }
        let group_routes = self.links.len().max(1);
        let bound = OutgoingBound {
            bytes: bound.bytes.min(room),
            ..bound
        };
        let peer_limit = per_peer_bound(bound, group_routes);
        let per_route_hard = room
            .checked_div(u64::try_from(group_routes).unwrap_or(1).max(1))
            .unwrap_or(room)
            .max(1);
        let mut evicted = 0;
        let taken = self.reserve(len, room, !sheddable, lost, &mut evicted);
        let pushed = if taken {
            link.try_push_classified(self.group_id, bytes, sheddable, peer_limit, per_route_hard)
        } else if sheddable {
            PeerPushOutcome::Shed
        } else {
            PeerPushOutcome::Full { evicted: 0 }
        };
        if taken && !matches!(pushed, PeerPushOutcome::Queued { .. }) {
            self.group_room.give(len);
        }
        let lose = |lost: &mut Vec<u64>| {
            if !lost.contains(&to) {
                lost.push(to);
            }
        };
        match pushed {
            PeerPushOutcome::Queued { evicted: here } => {
                if here > 0 {
                    lose(lost);
                }
                let evicted = evicted.saturating_add(here);
                self.shed(evicted);
                DirectPush::Queued { evicted }
            }
            PeerPushOutcome::Shed => {
                lose(lost);
                self.shed(1);
                DirectPush::Shed
            }
            PeerPushOutcome::Full { evicted: here } => {
                if here > 0 {
                    lose(lost);
                }
                let evicted = evicted.saturating_add(here);
                self.shed(evicted.saturating_add(1));
                tracing::warn!(
                    target: "amphora.serve",
                    component = self.policy.log_target,
                    event = "peer_non_sheddable_queue_full",
                    group = self.group_id.0,
                    to,
                    route = ?route,
                    "non-sheddable Raft record refused at hard queue memory room"
                );
                DirectPush::Full { evicted }
            }
            PeerPushOutcome::Closed => DirectPush::Closed,
        }
    }

    fn take_drain_samples(&self, out: &mut Vec<PeerDrainSample>) {
        out.clear();
        out.reserve(self.peer_ids.len());
        for &peer in &self.peer_ids {
            let mut sample = PeerDrainSample {
                peer,
                ..PeerDrainSample::default()
            };
            for route in [Route::Log, Route::Control, Route::Snapshot] {
                if let Some(link) = self.links.get(&(peer, route)) {
                    let (b, m, busy_ns, hb, hm) = link.take_drain_sample(self.group_id);
                    sample.drained_bytes = sample.drained_bytes.saturating_add(b);
                    sample.drained_messages = sample.drained_messages.saturating_add(m);
                    sample.busy_ns = sample.busy_ns.max(busy_ns);
                    sample.held_bytes = sample.held_bytes.saturating_add(hb);
                    sample.held_messages = sample.held_messages.saturating_add(hm);
                }
            }
            out.push(sample);
        }
    }

    fn held_totals(&self) -> (u64, u64) {
        let mut bytes = 0u64;
        let mut msgs = 0u64;
        for link in self.links.values() {
            let (b, m) = link.held(self.group_id);
            bytes = bytes.saturating_add(b);
            msgs = msgs.saturating_add(m);
        }
        (bytes, msgs)
    }

    fn arm_resend_wake(&self) {
        for link in self.links.values() {
            link.arm_resend_wake(self.group_id);
        }
    }

    fn on_ended(&self, reason: &Refusal) {
        if self.ended.swap(true, Ordering::AcqRel) {
            return;
        }
        // Unregister ONLY this group; never close shared links serving other live groups.
        if let Some(hub) = self.hub.upgrade() {
            hub.unregister_group(self.group_id);
        } else {
            for link in self.links.values() {
                link.unregister_group(self.group_id);
            }
        }
        (self.on_ended_cb)(reason);
    }
}

struct PgRemoteQueueState {
    frames: VecDeque<(GroupId, Vec<u8>)>,
    queued_bytes: usize,
    closed: bool,
}

struct PgRemoteOutbound {
    state: Mutex<PgRemoteQueueState>,
    cv: Condvar,
    max_bytes: usize,
    reset_gen: AtomicU64,
}

impl PgRemoteOutbound {
    fn new(max_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(PgRemoteQueueState {
                frames: VecDeque::new(),
                queued_bytes: 0,
                closed: false,
            }),
            cv: Condvar::new(),
            max_bytes: max_bytes.max(amphora_api::REQUEST_MAX),
            reset_gen: AtomicU64::new(0),
        })
    }

    fn bump_reset(&self) {
        self.reset_gen.fetch_add(1, Ordering::Release);
    }

    fn current_reset(&self) -> u64 {
        self.reset_gen.load(Ordering::Acquire)
    }

    fn push(&self, group: GroupId, payload: Vec<u8>) -> Result<(), Refusal> {
        let len = payload.len();
        let mut guard = self
            .state
            .lock()
            .map_err(|_| Refusal::Unavailable("pg remote outbound queue poisoned".into()))?;
        if guard.closed {
            return Err(Refusal::Unavailable(
                "pg remote outbound peer link closed".into(),
            ));
        }
        let next = guard.queued_bytes.saturating_add(len);
        if next > self.max_bytes && !guard.frames.is_empty() {
            return Err(Refusal::Unavailable(format!(
                "pg remote outbound queue full ({next} > {} bytes)",
                self.max_bytes
            )));
        }
        guard.queued_bytes = next;
        guard.frames.push_back((group, payload));
        self.cv.notify_one();
        Ok(())
    }

    fn pop_batch(&self, out: &mut Vec<(GroupId, Vec<u8>)>, limit: usize) -> bool {
        out.clear();
        let mut guard = match self.state.lock() {
            Ok(g) => g,
            Err(_) => return false,
        };
        while guard.frames.is_empty() && !guard.closed {
            guard = match self.cv.wait(guard) {
                Ok(g) => g,
                Err(_) => return false,
            };
        }
        if guard.frames.is_empty() && guard.closed {
            return false;
        }
        while out.len() < limit {
            let Some((g, bytes)) = guard.frames.pop_front() else {
                break;
            };
            guard.queued_bytes = guard.queued_bytes.saturating_sub(bytes.len());
            out.push((g, bytes));
        }
        !out.is_empty()
    }

    fn close(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.closed = true;
            guard.frames.clear();
            guard.queued_bytes = 0;
            self.cv.notify_all();
        }
    }
}

fn to_peer_pg_remote(
    node: u64,
    addr: &str,
    keys: &Keys,
    deadline: Duration,
    outbound: &PgRemoteOutbound,
) {
    let Ok(mut sender) = PeerSender::<BufReader<Link>>::new(deadline) else {
        return;
    };
    let mut last_gen = outbound.current_reset();
    let mut batch: Vec<(GroupId, Vec<u8>)> = Vec::with_capacity(PEER_IOV_RECORDS);
    let mut staging: Vec<u8> = Vec::new();
    while outbound.pop_batch(&mut batch, PEER_IOV_RECORDS) {
        let cur_gen = outbound.current_reset();
        if cur_gen != last_gen {
            last_gen = cur_gen;
            if let Ok(fresh) = PeerSender::<BufReader<Link>>::new(deadline) {
                sender = fresh;
            }
        }
        let had_conn = sender.conn.is_some();
        let outcome = sender.send_mux_batch(
            &batch,
            Instant::now,
            rand_u64,
            || {
                let (mut s, _) = open(addr, keys, deadline, MUX_PG_REMOTE)?;
                s.get_mut().write_all(&node.to_le_bytes())?;
                Ok(s)
            },
            |s, frames| s.get_mut().write_mux_batch(frames, &mut staging),
        );
        // If writing onto an existing (stale/half-closed) TCP socket failed after peer restart,
        // immediately redial once so the RPC request/reply is never silently dropped (`CLAUDE.md §3`).
        if had_conn && matches!(outcome, PeerOutcome::Failed) {
            if let Ok(fresh) = PeerSender::<BufReader<Link>>::new(deadline) {
                sender = fresh;
            }
            let _ = sender.send_mux_batch(
                &batch,
                Instant::now,
                rand_u64,
                || {
                    let (mut s, _) = open(addr, keys, deadline, MUX_PG_REMOTE)?;
                    s.get_mut().write_all(&node.to_le_bytes())?;
                    Ok(s)
                },
                |s, frames| s.get_mut().write_mux_batch(frames, &mut staging),
            );
        }
    }
}

/// Node-wide multiplexed peer transport owning ONE shared [`PeerRoom`], ONE inbound group
/// registry, a constant `3 * remote_peer_count` Raft sender threads (`MUX_RECORDS`, `MUX_CONTROL`,
/// `MUX_SNAPSHOT` — 6 threads & 12 sockets for a 3-node cluster at any group count; `R48 §4.5`),
/// and lazily spawned per-peer `MUX_PG_REMOTE` links for multi-range PG execution (`AC-T1.14.3`).
pub(crate) struct MuxPeerHub {
    node_id: u64,
    member_addrs: BTreeMap<u64, String>,
    keys: Keys,
    deadline: Duration,
    thread_prefix: String,
    room: Arc<PeerRoom>,
    links: BTreeMap<(u64, Route), Arc<PeerLink>>,
    inbound: RwLock<BTreeMap<GroupId, ReplicaHandle>>,
    policy: MuxHubPolicy,
    sender_threads: usize,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    pg_remote_links: Mutex<BTreeMap<u64, Arc<PgRemoteOutbound>>>,
    pg_remote_threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    closed: AtomicBool,
}

impl MuxPeerHub {
    /// Starts the node-wide shared peer links (`3 * remote_peers` sender threads). Groups attach
    /// dynamically via [`Self::register_group`] with zero additional threads or sockets.
    pub(crate) fn start(
        node_id: u64,
        members: &[Member],
        keys: &Keys,
        deadline: Duration,
        thread_prefix: &str,
        policy: MuxHubPolicy,
    ) -> anyhow::Result<Arc<Self>> {
        let room = Arc::new(PeerRoom::default());
        let mut links: BTreeMap<(u64, Route), Arc<PeerLink>> = BTreeMap::new();
        let mut member_addrs: BTreeMap<u64, String> = BTreeMap::new();
        let mut threads = Vec::new();
        for m in members.iter().filter(|m| m.node != node_id) {
            member_addrs.insert(m.node, m.addr.clone());
            for (route, kind, label) in [
                (Route::Log, MUX_RECORDS, "mux-records"),
                (Route::Control, MUX_CONTROL, "mux-control"),
                (Route::Snapshot, MUX_SNAPSHOT, "mux-snapshot"),
            ] {
                let link = PeerLink::new();
                let rx = Arc::clone(&link);
                let (addr, peer_keys) = (m.addr.clone(), keys.clone());
                let th = std::thread::Builder::new()
                    .name(format!("{thread_prefix}-{label}-{}", m.node))
                    .spawn(move || to_peer_mux(node_id, &addr, &peer_keys, deadline, kind, &rx))?;
                threads.push(th);
                links.insert((m.node, route), link);
            }
        }
        let sender_threads = threads.len();
        Ok(Arc::new(Self {
            node_id,
            member_addrs,
            keys: keys.clone(),
            deadline,
            thread_prefix: thread_prefix.to_owned(),
            room,
            links,
            inbound: RwLock::new(BTreeMap::new()),
            policy,
            sender_threads,
            threads: Mutex::new(threads),
            pg_remote_links: Mutex::new(BTreeMap::new()),
            pg_remote_threads: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
        }))
    }

    /// Sends one multiplexed `MUX_PG_REMOTE` frame to `peer` for `group`, lazily starting the
    /// per-peer sender link on first use so unsplit Option A databases spawn zero extra threads.
    pub(crate) fn send_pg_remote(
        &self,
        peer: u64,
        group: GroupId,
        payload: Vec<u8>,
    ) -> Result<(), Refusal> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Refusal::Unavailable("peer hub is closed".into()));
        }
        let outbound = {
            let mut links = self
                .pg_remote_links
                .lock()
                .map_err(|_| Refusal::Unavailable("pg_remote_links poisoned".into()))?;
            if let Some(existing) = links.get(&peer) {
                Arc::clone(existing)
            } else {
                let addr =
                    self.member_addrs.get(&peer).cloned().ok_or_else(|| {
                        Refusal::Unavailable(format!("unknown remote peer {peer}"))
                    })?;
                let peers_count = self.member_addrs.len().max(1);
                let queue_budget = memory::process()
                    .room(Use::Queues)
                    .ok()
                    .and_then(|room| usize::try_from(room).ok())
                    .and_then(|room| room.checked_div(peers_count.saturating_mul(2)))
                    .unwrap_or(amphora_api::REQUEST_MAX)
                    .max(amphora_api::REQUEST_MAX);
                let link = PgRemoteOutbound::new(queue_budget);
                let rx = Arc::clone(&link);
                let node_id = self.node_id;
                let keys = self.keys.clone();
                let deadline = self.deadline;
                let th = std::thread::Builder::new()
                    .name(format!("{}-mux-pg-remote-{peer}", self.thread_prefix))
                    .spawn(move || to_peer_pg_remote(node_id, &addr, &keys, deadline, &rx))
                    .map_err(|e| {
                        Refusal::Unavailable(format!("spawning pg-remote sender thread: {e}"))
                    })?;
                if let Ok(mut ts) = self.pg_remote_threads.lock() {
                    ts.push(th);
                }
                links.insert(peer, Arc::clone(&link));
                link
            }
        };
        outbound.push(group, payload)
    }

    /// Registers `group_id` onto every shared outbound [`PeerLink`] and the inbound dispatch table
    /// without creating any new threads or sockets, returning its [`OutboundSink`].
    pub(crate) fn register_group(
        self: &Arc<Self>,
        group_id: GroupId,
        replica: ReplicaHandle,
        on_ended: impl Fn(&Refusal) + Send + Sync + 'static,
    ) -> Arc<dyn OutboundSink> {
        let wake = replica.owner_bell();
        let group_room = GroupRoom::new(&self.room);
        for link in self.links.values() {
            link.register_group(group_id, group_room.clone(), Arc::clone(&wake));
        }
        if let Ok(mut inbound) = self.inbound.write() {
            inbound.insert(group_id, replica);
        }
        Arc::new(MuxGroupSink::new(
            group_id,
            self.links.clone(),
            group_room,
            self.policy.clone(),
            Arc::downgrade(self),
            on_ended,
        ))
    }

    /// Detaches `group_id` from the inbound table and all outbound [`PeerLink`]s, returning any
    /// queued bytes to the node-wide [`PeerRoom`] while keeping all shared sender threads live.
    pub(crate) fn unregister_group(&self, group_id: GroupId) {
        if let Ok(mut inbound) = self.inbound.write() {
            inbound.remove(&group_id);
        }
        for link in self.links.values() {
            link.unregister_group(group_id);
        }
    }

    /// Looks up the active replica for `group_id` without blocking other groups.
    pub(crate) fn lookup_group(&self, group_id: GroupId) -> Option<ReplicaHandle> {
        self.inbound
            .read()
            .ok()
            .and_then(|guard| guard.get(&group_id).cloned())
    }

    /// Upper frame bound across currently registered groups for framing sanity checks on inbound
    /// multiplexed links.
    pub(crate) fn max_wire_bytes(&self) -> usize {
        let max_registered = self
            .inbound
            .read()
            .ok()
            .map(|guard| {
                guard
                    .values()
                    .map(ReplicaHandle::wire_bytes)
                    .max()
                    .unwrap_or(0)
            })
            .unwrap_or(0);
        if max_registered > 0 {
            return max_registered;
        }
        memory::process()
            .room(Use::Queues)
            .ok()
            .and_then(|room| usize::try_from(room.checked_div(2).unwrap_or(room)).ok())
            .unwrap_or(CONTROL_RECORD_BYTES)
            .max(CONTROL_RECORD_BYTES)
    }

    /// Notifies every currently registered group that peer `from`'s shared link disconnected.
    pub(crate) fn peer_disconnected_all(&self, from: u64) {
        let handles: Vec<ReplicaHandle> = self
            .inbound
            .read()
            .ok()
            .map(|guard| guard.values().cloned().collect())
            .unwrap_or_default();
        for handle in handles {
            let _ = handle.peer_disconnected(from);
        }
    }

    /// Signals the lazy `MUX_PG_REMOTE` outbound sender for `peer` to drop any cached TCP socket
    /// and redial cleanly (invoked on peer disconnect or fresh inbound reconnect after restart).
    pub(crate) fn reset_pg_remote_peer(&self, peer: u64) {
        if let Ok(links) = self.pg_remote_links.lock()
            && let Some(outbound) = links.get(&peer)
        {
            outbound.bump_reset();
        }
    }

    /// Closes every shared [`PeerLink`], releases all inbound [`ReplicaHandle`] references, and
    /// joins every sender thread cleanly.
    pub(crate) fn close_and_join(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut inbound) = self.inbound.write() {
            inbound.clear();
        }
        if let Ok(mut pg_links) = self.pg_remote_links.lock() {
            for link in pg_links.values() {
                link.close();
            }
            pg_links.clear();
        }
        for link in self.links.values() {
            link.close();
        }
        let threads = self
            .threads
            .lock()
            .map(|mut guard| std::mem::take(&mut *guard))
            .unwrap_or_default();
        for th in threads {
            let _ = th.join();
        }
        let pg_threads = self
            .pg_remote_threads
            .lock()
            .map(|mut guard| std::mem::take(&mut *guard))
            .unwrap_or_default();
        for th in pg_threads {
            let _ = th.join();
        }
    }

    pub(crate) fn sender_thread_count(&self) -> usize {
        self.sender_threads
    }

    pub(crate) fn peer_ids(&self) -> Vec<u64> {
        self.member_addrs
            .keys()
            .copied()
            .filter(|&id| id != self.node_id)
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn registered_group_count(&self) -> usize {
        self.inbound.read().map_or(0, |guard| guard.len())
    }
}

impl Drop for MuxPeerHub {
    fn drop(&mut self) {
        self.close_and_join();
    }
}

/// Divides the replica's learned outgoing bound evenly across active peer route queues.
pub(crate) fn per_peer_bound(total: OutgoingBound, routes: usize) -> OutgoingBound {
    let divisor_u64 = u64::try_from(routes.max(1)).unwrap_or(1);
    let divisor_usize = routes.max(1);
    OutgoingBound {
        bytes: total
            .bytes
            .checked_div(divisor_u64)
            .unwrap_or(total.bytes)
            .max(1),
        messages: total
            .messages
            .checked_div(divisor_usize)
            .unwrap_or(total.messages)
            .max(1),
    }
}

/// Runs the member `config` describes until its replica stops; `ready` is told its address once
/// it listens.
pub fn serve(config: &Config, ready: impl FnOnce(&str)) -> anyhow::Result<()> {
    serve_until(config, config.keys()?, &Arc::new(Lifecycle::new()), ready)
}

/// [`serve`] as a process of its own: a stop signal ends it as planned ([`serve_until`]), and
/// `SIGHUP` has it read its TLS files again, as its `reload` request does.
#[cfg(feature = "cli")]
fn serve_process(config: &Config, ready: impl FnOnce(&str)) -> anyhow::Result<()> {
    let keys = config.keys()?;
    let lifecycle = Arc::new(Lifecycle::new());
    let signals = subscribe_signals().map_err(|e| anyhow!("subscribing to OS signals: {e}"))?;
    let one_task = runtime_config(1, 1)?;
    let (stopping, reloaded) = (Arc::clone(&lifecycle), keys.clone());
    std::thread::Builder::new()
        .name("amphora-signals".into())
        .spawn(move || {
            let heard = LocalRuntime::new(&one_task).and_then(|mut runtime| {
                runtime.block_on(run_signal_loop(signals, stopping, move || {
                    reloaded.reload()
                }))
            });
            // The signals are let go here, so the next ends the process as if none were subscribed.
            if let Err(error) = heard {
                tracing::error!(target: "amphora.serve", event = "signals_unheard", %error);
            }
        })?;
    serve_until(config, keys, &lifecycle, ready)
}

/// Runs the member until its replica stops, the reason its error, or `lifecycle` begins a planned
/// stop: its requests drained and its lead handed off, it settles what it answered for in memory
/// ([`crate::replication::ReplicaHandle::settle`]) while its links to its peers are still up, so a
/// group stopped together elects again. Refused [`DaemonStopError::Unsettled`] when it did not
/// settle within the config's deadline.
fn serve_until(
    config: &Config,
    keys: Keys,
    lifecycle: &Arc<Lifecycle>,
    ready: impl FnOnce(&str),
) -> anyhow::Result<()> {
    let me = config.member(config.node)?.clone();
    std::fs::create_dir_all(&config.data)
        .with_context(|| format!("creating {}", config.data.display()))?;
    let ids: BTreeSet<u64> = config.members.iter().map(|m| m.node).collect();
    let replica = ReplicaConfig {
        node_id: config.node,
        voters: config.voters.iter().copied().collect(),
        // A spare starts as a learner: the group's configuration in its log decides from there.
        learners: if config.voters.contains(&config.node) {
            Vec::new()
        } else {
            vec![config.node]
        },
        bootstrap: None,
    };
    let policy = if config.quorum_guard {
        QuorumPolicy::strict()
    } else {
        QuorumPolicy::default()
    };
    let db = Database::open_replicated_with_policy(
        &config.data.join("state.db"),
        &config.data.join("raft.log"),
        replica,
        config.class.clone(),
        policy,
        after(config.deadline)?,
    )
    .map_err(|e| anyhow!("member {}: {e:?}", config.node))?;
    let handle = db
        .replica()
        .ok_or_else(|| anyhow!("member {} has no replica", config.node))?;
    let listener = TcpListener::bind(resolve(&me.addr)?)
        .with_context(|| format!("listening on {}", me.addr))?;
    let shared = Arc::new(Shared {
        node: config.node,
        ids,
        db,
        cut: Arc::new(AtomicBool::new(false)),
        deadline: config.deadline,
        keys,
        drills: config.drills,
        log: config.data.join("raft.log"),
        addrs: config
            .members
            .iter()
            .map(|m| (m.node, m.addr.clone()))
            .collect(),
        next_link_id: AtomicU64::new(1),
        links: Mutex::new(BTreeMap::new()),
        secret_refusals: SecretRefusals::default(),
        lifecycle: Arc::clone(lifecycle),
    });
    // Shared multiplexed peer links (`MUX_RECORDS`, `MUX_CONTROL`, `MUX_SNAPSHOT`).
    let hub = MuxPeerHub::start(
        config.node,
        &config.members,
        &shared.keys,
        config.deadline,
        "amphora",
        MuxHubPolicy {
            cut: Some(Arc::clone(&shared.cut)),
            log_target: "amphora.serve",
            on_shed: None,
        },
    )?;
    let ended_reason: Arc<Mutex<Option<Refusal>>> = Arc::new(Mutex::new(None));
    let sink_lifecycle = Arc::clone(lifecycle);
    let sink_ended = Arc::clone(&ended_reason);
    let sink = hub.register_group(STATE_GROUP_ID, handle.clone(), move |why| {
        if let Ok(mut slot) = sink_ended.lock()
            && slot.is_none()
        {
            *slot = Some(why.clone());
        }
        sink_lifecycle.mark_fenced();
    });
    handle.attach_outbound(sink).map_err(|e| {
        anyhow!(
            "attaching peer outbound sink on member {}: {e:?}",
            config.node
        )
    })?;
    lifecycle.mark_ready();
    {
        let shared = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("amphora-accept".into())
            .spawn(move || accept(&shared, &listener))?;
    }
    ready(&me.addr);
    lifecycle.wait_for_shutdown();
    if lifecycle.state() == LifecycleState::Fenced {
        hub.close_and_join();
        let why = ended_reason
            .lock()
            .ok()
            .and_then(|g| g.clone())
            .unwrap_or_else(|| Refusal::Unavailable("replica stopped".into()));
        return Err(anyhow!("member {}'s replica stopped: {why:?}", config.node));
    }
    graceful_shutdown(lifecycle, Some(&handle), after(config.deadline)?);
    let settled = handle
        .settle(after(config.deadline)?)
        .map_err(|why| DaemonStopError::Unsettled(vec![("state", why)]).into());
    hub.close_and_join();
    settled
}

fn accept(shared: &Arc<Shared>, listener: &TcpListener) {
    for s in listener.incoming() {
        let Ok(s) = s else { continue };
        let held = match crate::descriptors::process().and_then(|d| d.take("server connections", 1))
        {
            Ok(held) => held,
            Err(_) => continue,
        };
        let shared = Arc::clone(shared);
        let _ = std::thread::Builder::new()
            .name("amphora-conn".into())
            .spawn(move || {
                let _held = held;
                let _ = connection(&shared, s);
            });
    }
}

/// One connection, as its first byte says, once it has proved the secret (inside mutual TLS when
/// the member's keys hold it).
fn connection(shared: &Shared, s: TcpStream) -> anyhow::Result<()> {
    s.set_nodelay(true)?;
    // The socket under the link, for its timeouts and to close it.
    let socket = s.try_clone()?;
    let link = shared.keys.accepted(s, after(shared.deadline)?)?;
    socket.set_read_timeout(Some(shared.deadline))?;
    socket.set_write_timeout(Some(shared.deadline))?;
    let mut r = BufReader::new(link);
    let mut kind = [0u8; 1];
    r.read_exact(&mut kind)?;
    let mut nonce = [0u8; NONCE];
    getrandom::fill(&mut nonce).map_err(|e| anyhow!("no randomness for a challenge: {e}"))?;
    r.get_mut().write_all(&nonce)?;
    r.get_mut().flush()?;
    let mut tag = [0u8; TAG];
    r.read_exact(&mut tag)?;
    let mut check = keyed(&shared.keys.secret)?;
    check.update(&nonce);
    check.update(&kind);
    if check.verify_slice(&tag).is_err() {
        shared.secret_refusals.refused(socket.peer_addr().ok());
        bail!("a connection without the cluster's secret");
    }
    // Past the proof, a link waits as long as its other side is quiet: a peer between heartbeats, a
    // pooled client between requests. A dead peer's link is closed when it opens its next.
    socket.set_read_timeout(None)?;
    match kind {
        [kind @ (MUX_RECORDS | MUX_CONTROL | MUX_SNAPSHOT)] => {
            let mut from = [0u8; 8];
            r.read_exact(&mut from)?;
            let from = u64::from_le_bytes(from);
            ensure!(
                from != shared.node && shared.ids.contains(&from),
                "records from {from}, not a peer"
            );
            let handle = shared.db.replica().ok_or_else(|| anyhow!("no replica"))?;
            let link = socket.try_clone()?;
            let conn_id = shared.next_link_id.fetch_add(1, Ordering::Relaxed);
            if let Some((_, old)) = shared
                .links
                .lock()
                .map_err(|_| anyhow!("links poisoned"))?
                .insert((from, kind), (conn_id, link))
            {
                let _ = old.shutdown(std::net::Shutdown::Both);
            }
            struct MuxPeerLinkGuard<'a> {
                shared: &'a Shared,
                handle: &'a crate::replication::ReplicaHandle,
                from: u64,
                kind: u8,
                conn_id: u64,
            }
            impl Drop for MuxPeerLinkGuard<'_> {
                fn drop(&mut self) {
                    let notify_disconnect =
                        self.shared.links.lock().ok().is_some_and(|mut links| {
                            if links
                                .get(&(self.from, self.kind))
                                .is_some_and(|(id, _)| *id == self.conn_id)
                            {
                                links.remove(&(self.from, self.kind));
                                self.kind == MUX_RECORDS
                                    || (self.kind == MUX_SNAPSHOT
                                        && !links.contains_key(&(self.from, MUX_RECORDS))
                                        && !links.contains_key(&(self.from, MUX_CONTROL)))
                            } else {
                                false
                            }
                        });
                    if notify_disconnect {
                        let _ = self.handle.peer_disconnected(self.from);
                    }
                }
            }
            let _link_guard = MuxPeerLinkGuard {
                shared,
                handle: &handle,
                from,
                kind,
                conn_id,
            };
            let mut discard_buf = [0u8; 4096];
            loop {
                let wire = handle.wire_bytes().max(CONTROL_RECORD_BYTES);
                let mut hdr = [0u8; MUX_FRAME_HEADER_BYTES];
                r.read_exact(&mut hdr)?;
                let (len_bytes, gid_bytes) = hdr.split_at(4);
                let payload_len = usize::try_from(u32::from_be_bytes([
                    len_bytes.first().copied().unwrap_or(0),
                    len_bytes.get(1).copied().unwrap_or(0),
                    len_bytes.get(2).copied().unwrap_or(0),
                    len_bytes.get(3).copied().unwrap_or(0),
                ]))?;
                let record_len = payload_len
                    .checked_sub(MUX_GROUP_ID_BYTES)
                    .ok_or_else(|| anyhow!("mux frame length {payload_len} below group header"))?;
                if record_len > wire {
                    return Err(anyhow!(
                        "a mux record of {record_len} bytes, past the replica's {wire}"
                    ));
                }
                let group_id = GroupId(u64::from_be_bytes([
                    gid_bytes.first().copied().unwrap_or(0),
                    gid_bytes.get(1).copied().unwrap_or(0),
                    gid_bytes.get(2).copied().unwrap_or(0),
                    gid_bytes.get(3).copied().unwrap_or(0),
                    gid_bytes.get(4).copied().unwrap_or(0),
                    gid_bytes.get(5).copied().unwrap_or(0),
                    gid_bytes.get(6).copied().unwrap_or(0),
                    gid_bytes.get(7).copied().unwrap_or(0),
                ]));
                if group_id != STATE_GROUP_ID {
                    let mut left = record_len;
                    while left > 0 {
                        let chunk = left.min(discard_buf.len());
                        if let Some(dst) = discard_buf.get_mut(..chunk) {
                            r.read_exact(dst)?;
                        }
                        left = left.saturating_sub(chunk);
                    }
                    continue;
                }
                let mut bytes = vec![0u8; record_len];
                r.read_exact(&mut bytes)?;
                if !shared.cut.load(Ordering::Relaxed) {
                    match handle.try_queue_mux_record(from, bytes, after(shared.deadline)?) {
                        MuxIntake::Queued { .. }
                        | MuxIntake::Shed
                        | MuxIntake::Full { .. }
                        | MuxIntake::PastWireBound
                        | MuxIntake::Closed => (),
                    }
                }
            }
        }
        [kind @ (RECORDS | CONTROL)] => {
            let mut from = [0u8; 8];
            r.read_exact(&mut from)?;
            let from = u64::from_le_bytes(from);
            ensure!(
                from != shared.node && shared.ids.contains(&from),
                "records from {from}, not a peer"
            );
            let handle = shared.db.replica().ok_or_else(|| anyhow!("no replica"))?;
            let link = socket.try_clone()?;
            let conn_id = shared.next_link_id.fetch_add(1, Ordering::Relaxed);
            if let Some((_, old)) = shared
                .links
                .lock()
                .map_err(|_| anyhow!("links poisoned"))?
                .insert((from, kind), (conn_id, link))
            {
                let _ = old.shutdown(std::net::Shutdown::Both);
            }
            struct PeerLinkGuard<'a> {
                shared: &'a Shared,
                handle: &'a crate::replication::ReplicaHandle,
                from: u64,
                kind: u8,
                conn_id: u64,
            }
            impl Drop for PeerLinkGuard<'_> {
                fn drop(&mut self) {
                    let still_current = self.shared.links.lock().ok().is_some_and(|mut links| {
                        if links
                            .get(&(self.from, self.kind))
                            .is_some_and(|(id, _)| *id == self.conn_id)
                        {
                            links.remove(&(self.from, self.kind));
                            true
                        } else {
                            false
                        }
                    });
                    if self.kind == RECORDS && still_current {
                        let _ = self.handle.peer_disconnected(self.from);
                    }
                }
            }
            let _link_guard = PeerLinkGuard {
                shared,
                handle: &handle,
                from,
                kind,
                conn_id,
            };
            loop {
                // The replica's wire record bound in force (QB.1), read at each record.
                let wire = handle.wire_bytes();
                let mut len = [0u8; 4];
                r.read_exact(&mut len)?;
                let len = usize::try_from(u32::from_le_bytes(len))?;
                if len > wire {
                    return Err(anyhow!(
                        "a record of {len} bytes, past the replica's {wire}"
                    ));
                }
                let mut bytes = vec![0u8; len];
                r.read_exact(&mut bytes)?;
                if !shared.cut.load(Ordering::Relaxed) {
                    let _ = handle.receive(from, bytes, after(shared.deadline)?);
                }
            }
        }
        [CLIENT] => loop {
            let Some(line) = read_line(&mut r)? else {
                return Ok(());
            };
            let mut answer = shared.answer(&line);
            answer.push('\n');
            r.get_mut().write_all(answer.as_bytes())?;
            r.get_mut().flush()?;
        },
        [SQL] => {
            let answering = Arc::new(Answering {
                link: Mutex::new(r),
                socket,
                timed: AtomicBool::new(false),
            });
            let mut agreed = None;
            let mut prepared = PreparedSql::default();
            let replica = shared.db.replica().ok_or_else(|| anyhow!("no replica"))?;
            loop {
                let frame = read_frame(
                    &mut *answering.lock()?,
                    amphora_api::REQUEST_MAX,
                    shared.deadline,
                    replica.ending(),
                )?;
                let answer = match frame {
                    None => return Ok(()),
                    Some(Frame::Refused(refusal)) => Frames::one(refused_frame(refusal)?),
                    Some(Frame::Held(bytes, _charge, until)) => {
                        match crate::sqlite_wire::decode_request_tag(&bytes) {
                            Err(refusal) => Frames::one(refused_frame(refusal)?),
                            Ok(
                                crate::sqlite_wire::EXEC_READ_BATCH_TAG
                                | crate::sqlite_wire::EXEC_WRITE_BATCH_TAG,
                            ) => {
                                if agreed.is_none() {
                                    Frames::one(refused_frame(amphora_api::invalid(
                                        "SQL request",
                                        "asked before Hello",
                                    ))?)
                                } else if agreed.is_some_and(|v| v < SQL_VERSION_BATCH) {
                                    Frames::one(refused_frame(unagreed_version(SQL_VERSION_BATCH))?)
                                } else {
                                    let mut decoded_charge = Charged::new();
                                    match crate::sqlite_wire::decode_prepared_batch(
                                        &bytes,
                                        None,
                                        |need| decoded_charge.cover(need),
                                    ) {
                                        Some(Ok(
                                            crate::sqlite_wire::DecodedBatch::ReadGeneral {
                                                id,
                                                batch,
                                            },
                                        )) => shared.sql(
                                            SqlRequest::ExecReadBatch { id, batch },
                                            until,
                                            &mut agreed,
                                            &mut prepared,
                                            &answering,
                                        )?,
                                        Some(Ok(crate::sqlite_wire::DecodedBatch::Write {
                                            id,
                                            batch,
                                        })) => shared.sql(
                                            SqlRequest::ExecWriteBatch { id, batch },
                                            until,
                                            &mut agreed,
                                            &mut prepared,
                                            &answering,
                                        )?,
                                        Some(Ok(
                                            crate::sqlite_wire::DecodedBatch::ReadPoints { .. },
                                        )) => {
                                            drop(decoded_charge);
                                            Frames::one(refused_frame(amphora_api::invalid(
                                                "SQL request",
                                                "unexpected point batch without scratch",
                                            ))?)
                                        }
                                        Some(Err(err)) => {
                                            drop(decoded_charge);
                                            Frames::one(refused_frame(err.into_refusal())?)
                                        }
                                        None => {
                                            drop(decoded_charge);
                                            Frames::one(refused_frame(amphora_api::invalid(
                                                "SQL request",
                                                "invalid request variant tag",
                                            ))?)
                                        }
                                    }
                                }
                            }
                            Ok(_) => match crate::sqlite_wire::decode_strict_request(&bytes) {
                                Ok(request) => {
                                    match request_charge(&request, until, replica.ending()) {
                                        Ok(_decoded) => shared.sql(
                                            request,
                                            until,
                                            &mut agreed,
                                            &mut prepared,
                                            &answering,
                                        )?,
                                        Err(refusal) => Frames::one(refused_frame(refusal)?),
                                    }
                                }
                                Err(e) => Frames::one(refused_frame(amphora_api::invalid(
                                    "SQL request",
                                    &format!(
                                        "{e}: this member speaks versions {SQL_VERSION_MIN} to {SQL_VERSION}"
                                    ),
                                ))?),
                            },
                        }
                    }
                };
                let mut link = answering.lock()?;
                if answering.timed.swap(false, Ordering::Relaxed) {
                    answering.socket.set_write_timeout(Some(shared.deadline))?;
                }
                for frame in &answer {
                    write_frame(link.get_mut(), &frame.bytes)?;
                }
            }
        }
        _ => bail!("a connection opened with {kind:?}"),
    }
}

/// What a `Q` connection asks (docs/design/client-protocol.md, decision 2). Postcard encodes a
/// variant by its index: variants are only appended, each with the version that brought it.
/// A connection may send requests before their answers come (pipelining): each is answered in
/// the order asked.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SqlRequest {
    /// The versions the client speaks, oldest and newest: answered [`SqlAnswer::Agreed`], the
    /// newest both speak, before any other request.
    Hello { oldest: u32, newest: u32 },
    /// Statements run in order as one transaction on the group's writer: all of them, or none.
    Write(#[serde(deserialize_with = "crate::transport::bounded::statements")] Vec<Statement>),
    /// One statement run on this member's own state, asking no leader, as `count` reads.
    Read(#[serde(deserialize_with = "crate::transport::bounded::statement")] Statement),
    /// Version 4: `sql` validated and compiled once for this connection, answered
    /// [`SqlAnswer::Prepared`] with the id later requests run it by, until it is closed or the
    /// connection ends. Its memory is charged to the connection's sessions while it is held.
    Prepare {
        #[serde(deserialize_with = "crate::transport::bounded::sql")]
        sql: String,
    },
    /// Version 4: prepared statement `id` run with `params` as [`SqlRequest::Read`] runs one.
    ExecRead {
        id: u32,
        #[serde(deserialize_with = "bounded_params")]
        params: Vec<Value>,
    },
    /// Version 4: prepared statement `id` run with `params` as a one-statement
    /// [`SqlRequest::Write`].
    ExecWrite {
        id: u32,
        #[serde(deserialize_with = "bounded_params")]
        params: Vec<Value>,
    },
    /// Version 4: prepared statements run in order with their parameters as one transaction, as
    /// [`SqlRequest::Write`] runs its statements: all of them, or none.
    ExecWriteTx {
        #[serde(deserialize_with = "bounded_ops")]
        ops: Vec<(u32, Vec<Value>)>,
    },
    /// Version 4: prepared statement `id` dropped, its memory given back: answered
    /// [`SqlAnswer::Closed`].
    ClosePrepared { id: u32 },
    /// Version 5: prepared read `id` run once per parameter list in `batch`, answered in order
    /// with [`SqlAnswer::Batch`].
    ExecReadBatch {
        id: u32,
        #[serde(deserialize_with = "bounded_batch")]
        batch: Vec<Vec<Value>>,
    },
    /// Version 5: prepared write `id` run once per parameter list in `batch` (each item its own
    /// autocommit statement with independent error isolation), answered in order with
    /// [`SqlAnswer::Batch`].
    ExecWriteBatch {
        id: u32,
        #[serde(deserialize_with = "bounded_batch")]
        batch: Vec<Vec<Value>>,
    },
}

impl SqlRequest {
    /// The tables its answer holds when it is not refused.
    pub fn tables(&self) -> usize {
        match self {
            Self::Hello { .. }
            | Self::Prepare { .. }
            | Self::ClosePrepared { .. }
            | Self::ExecReadBatch { .. }
            | Self::ExecWriteBatch { .. } => 0,
            Self::Write(statements) => statements.len(),
            Self::Read(_) | Self::ExecRead { .. } | Self::ExecWrite { .. } => 1,
            Self::ExecWriteTx { ops } => ops.len(),
        }
    }

    /// The oldest version that has it.
    pub(crate) fn version(&self) -> u32 {
        match self {
            Self::Hello { .. } | Self::Write(_) | Self::Read(_) => SQL_VERSION_MIN,
            Self::Prepare { .. }
            | Self::ExecRead { .. }
            | Self::ExecWrite { .. }
            | Self::ExecWriteTx { .. }
            | Self::ClosePrepared { .. } => SQL_VERSION_PREPARED,
            Self::ExecReadBatch { .. } | Self::ExecWriteBatch { .. } => SQL_VERSION_BATCH,
        }
    }
}

/// A prepared statement's parameters: a statement's, as `transport::bounded` counts them.
fn bounded_params<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Value>, D::Error> {
    crate::transport::bounded::vector::<D, Value, { amphora_api::TX_MAX }>(d)
}

/// A prepared transaction's statements, `TX_MAX` at most, each one's parameters bounded as
/// [`bounded_params`] bounds them.
fn bounded_ops<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<(u32, Vec<Value>)>, D::Error> {
    #[derive(Deserialize)]
    struct Op(
        u32,
        #[serde(deserialize_with = "bounded_params")] Vec<Value>,
    );
    Ok(
        crate::transport::bounded::vector::<D, Op, { amphora_api::TX_MAX }>(d)?
            .into_iter()
            .map(|Op(id, params)| (id, params))
            .collect(),
    )
}

/// A prepared batch's parameter lists (`SqlRequest::ExecReadBatch` / `ExecWriteBatch`): at most
/// `TX_MAX` items, each item bounded by `TX_MAX` parameters, and total decoded memory bounded by
/// `REQUEST_MAX` without pre-allocating from untrusted varint counts (`CLAUDE.md §2`).
fn bounded_batch<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Vec<Value>>, D::Error> {
    use serde::de::{self, SeqAccess, Visitor};

    #[derive(Deserialize)]
    struct Item(#[serde(deserialize_with = "bounded_params")] Vec<Value>);

    struct BatchVisitor;
    impl<'de> Visitor<'de> for BatchVisitor {
        type Value = Vec<Vec<Value>>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "at most {} batch items", amphora_api::TX_MAX)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            if seq.size_hint().is_some_and(|n| n > amphora_api::TX_MAX) {
                return Err(de::Error::custom("batch item count exceeds bound"));
            }
            let mut items = Vec::new();
            let mut bytes = 0usize;
            for _ in 0..amphora_api::TX_MAX {
                let Some(Item(params)) = seq.next_element()? else {
                    return Ok(items);
                };
                bytes = bytes
                    .checked_add(std::mem::size_of::<Vec<Value>>())
                    .ok_or_else(|| de::Error::custom("batch size overflow"))?;
                for value in &params {
                    bytes = bytes
                        .checked_add(value_bytes(value))
                        .ok_or_else(|| de::Error::custom("batch size overflow"))?;
                }
                if bytes > amphora_api::REQUEST_MAX {
                    return Err(de::Error::custom("batch decoded bytes exceed bound"));
                }
                items.push(params);
            }
            if seq.next_element::<de::IgnoredAny>()?.is_some() {
                return Err(de::Error::custom("batch item count exceeds bound"));
            }
            Ok(items)
        }
    }

    d.deserialize_seq(BatchVisitor)
}

fn refusal_payload_bytes(refusal: &Refusal) -> usize {
    match refusal {
        Refusal::Conflict { family, key, .. } => family.len().saturating_add(key.len()),
        Refusal::TooLarge { what, .. } => what.len(),
        Refusal::Invalid { what, why } | Refusal::Serialization { what, why } => {
            what.len().saturating_add(why.len())
        }
        Refusal::Unavailable(why) | Refusal::Fenced(why) => why.len(),
        Refusal::Full { .. }
        | Refusal::Compacted { .. }
        | Refusal::Ahead { .. }
        | Refusal::Timeout
        | Refusal::UnknownOutcome
        | Refusal::NotLeader { .. } => 0,
    }
}

/// Decoded byte footprint of one [`SqlAnswer::Batch`] item, matching `bounded_batch_results`.
pub(crate) fn batch_item_decoded_bytes(item: &Result<Table, Refusal>) -> usize {
    let base = std::mem::size_of::<Result<Table, Refusal>>();
    match item {
        Ok(table) => {
            let cols = table.columns.iter().fold(0usize, |acc, col| {
                acc.saturating_add(std::mem::size_of::<String>())
                    .saturating_add(col.len())
            });
            let rows = table.rows.iter().fold(0usize, |acc, row| {
                let r = row.iter().fold(std::mem::size_of::<Vec<Value>>(), |s, v| {
                    s.saturating_add(value_bytes(v))
                });
                acc.saturating_add(r)
            });
            base.saturating_add(cols).saturating_add(rows)
        }
        Err(refusal) => base.saturating_add(refusal_payload_bytes(refusal)),
    }
}

/// A batch answer's per-item results (`SqlAnswer::Batch`): at most `TX_MAX` items and total
/// decoded memory bounded by `RESULT_MAX` without pre-allocating from untrusted varint counts.
fn bounded_batch_results<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Vec<Result<Table, Refusal>>, D::Error> {
    use serde::de::{self, SeqAccess, Visitor};

    struct ResultsVisitor;
    impl<'de> Visitor<'de> for ResultsVisitor {
        type Value = Vec<Result<Table, Refusal>>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "at most {} batch answers", amphora_api::TX_MAX)
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            if seq.size_hint().is_some_and(|n| n > amphora_api::TX_MAX) {
                return Err(de::Error::custom("batch answer count exceeds bound"));
            }
            let mut out = Vec::new();
            let mut bytes = 0usize;
            for _ in 0..amphora_api::TX_MAX {
                let Some(item) = seq.next_element::<Result<Table, Refusal>>()? else {
                    return Ok(out);
                };
                bytes = bytes
                    .checked_add(std::mem::size_of::<Result<Table, Refusal>>())
                    .ok_or_else(|| de::Error::custom("batch answer size overflow"))?;
                match &item {
                    Ok(table) => {
                        for col in &table.columns {
                            bytes = bytes
                                .checked_add(std::mem::size_of::<String>())
                                .and_then(|n| n.checked_add(col.len()))
                                .ok_or_else(|| de::Error::custom("batch answer size overflow"))?;
                        }
                        for row in &table.rows {
                            bytes = bytes
                                .checked_add(std::mem::size_of::<Vec<Value>>())
                                .ok_or_else(|| de::Error::custom("batch answer size overflow"))?;
                            for value in row {
                                bytes = bytes.checked_add(value_bytes(value)).ok_or_else(|| {
                                    de::Error::custom("batch answer size overflow")
                                })?;
                            }
                        }
                    }
                    Err(refusal) => {
                        bytes = bytes
                            .checked_add(refusal_payload_bytes(refusal))
                            .ok_or_else(|| de::Error::custom("batch answer size overflow"))?;
                    }
                }
                if bytes > amphora_api::RESULT_MAX {
                    return Err(de::Error::custom("batch answer allocation exceeds bound"));
                }
                out.push(item);
            }
            if seq.next_element::<de::IgnoredAny>()?.is_some() {
                return Err(de::Error::custom("batch answer count exceeds bound"));
            }
            Ok(out)
        }
    }

    d.deserialize_seq(ResultsVisitor)
}

/// The tables of one answer at most: a request's statements, `TX_MAX` at most.
fn bounded_tables<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Table>, D::Error> {
    crate::transport::bounded::vector::<D, Table, { amphora_api::TX_MAX }>(d)
}

/// A table's column names: a row's values at most, as `transport::bounded` counts them.
fn bounded_columns<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<String>, D::Error> {
    crate::transport::bounded::vector::<D, String, { crate::transport::bounded::VALUE_COUNT }>(d)
}

/// A `Q` connection's answer to one request ([`SqlRequest`]); variants only appended.
#[derive(Debug, Serialize, Deserialize)]
pub enum SqlAnswer {
    Agreed(u32),
    /// Each statement's table, in the order asked: the answer's last frame.
    Tables(#[serde(deserialize_with = "bounded_tables")] Vec<Table>),
    /// The request refused, and why: a write's statements all rolled back, unless the refusal is
    /// `Timeout` or `UnknownOutcome`, whose write may have committed. The answer's last frame, its
    /// rows sent before it dropped. A request's own refusal leaves the connection open; a frame,
    /// admission or commit durability refused ends it once the refusal is sent.
    Refused(Refusal),
    /// Version 2: rows of the request's statement `statement` (counted from 0), ahead of those its
    /// table holds in the last frame. An answer past one frame comes in frames of at most the
    /// API's result bound, so none is refused for its size alone.
    Rows {
        statement: u32,
        #[serde(deserialize_with = "crate::transport::bounded::rows")]
        rows: Vec<Vec<Value>>,
    },
    /// Version 4: [`SqlRequest::Prepare`]'s statement, its id and its columns' names as prepared
    /// (each run's table names them as they are then). The store's engine names a `SELECT`'s
    /// here; a write's (`RETURNING`'s) come with each run's table.
    Prepared {
        id: u32,
        #[serde(deserialize_with = "bounded_columns")]
        columns: Vec<String>,
    },
    /// Version 4: [`SqlRequest::ClosePrepared`]'s statement dropped.
    Closed,
    /// Version 5: per-item outcomes of [`SqlRequest::ExecReadBatch`] or
    /// [`SqlRequest::ExecWriteBatch`], in the order asked: each item either its [`Table`] or its
    /// typed [`Refusal`] (with prior and subsequent items unaffected).
    Batch(#[serde(deserialize_with = "bounded_batch_results")] Vec<Result<Table, Refusal>>),
}

/// A `Q` connection's prepared statements (version 4) where each request compiles its SQL (the
/// store's engine): each id's SQL, validated once, its bytes charged to `Use::Sessions` until it
/// is closed or the connection ends. Ids are slots, reused once closed.
#[derive(Default)]
pub(crate) struct PreparedSql {
    slots: Vec<Option<(String, memory::Charge)>>,
}

impl PreparedSql {
    /// Holds `sql` (validated by the caller) and answers its id; past the budget's room, its
    /// refusal.
    pub(crate) fn hold(
        &mut self,
        budget: &Arc<memory::Budget>,
        sql: String,
    ) -> Result<u32, Refusal> {
        let bytes = sql
            .len()
            .saturating_add(std::mem::size_of::<Option<(String, memory::Charge)>>());
        let charge = budget.try_take(
            Use::Sessions,
            u64::try_from(bytes).map_err(|_| amphora_api::invalid("SQL", "size past u64"))?,
        )?;
        let free = self.slots.iter().position(Option::is_none);
        let at = match free {
            Some(at) => at,
            None => {
                self.slots.push(None);
                self.slots.len().saturating_sub(1)
            }
        };
        let id = u32::try_from(at)
            .map_err(|_| amphora_api::invalid("prepared statements", "more than u32 ids"))?;
        if let Some(slot) = self.slots.get_mut(at) {
            *slot = Some((sql, charge));
        }
        Ok(id)
    }

    /// The SQL prepared as `id`.
    pub(crate) fn sql(&self, id: u32) -> Result<&str, Refusal> {
        usize::try_from(id)
            .ok()
            .and_then(|at| self.slots.get(at))
            .and_then(Option::as_ref)
            .map(|(sql, _)| sql.as_str())
            .ok_or_else(|| unprepared(id))
    }

    /// Drops `id`, its memory given back.
    pub(crate) fn close(&mut self, id: u32) -> Result<(), Refusal> {
        usize::try_from(id)
            .ok()
            .and_then(|at| self.slots.get_mut(at))
            .and_then(Option::take)
            .map(drop)
            .ok_or_else(|| unprepared(id))
    }

    /// `request` with its prepared ids replaced by their SQL: the request the store's engine runs.
    /// Its SQL is bounded as a request sent whole is (`REQUEST_MAX`), counted before any is
    /// copied: ids are a few bytes each, so a request of them must not copy more SQL than the
    /// client could have sent.
    pub(crate) fn resolve(&self, request: SqlRequest) -> Result<SqlRequest, Refusal> {
        let statement = |id: u32, params: Vec<Value>| -> Result<Statement, Refusal> {
            Ok(Statement {
                sql: self.sql(id)?.to_owned(),
                params,
            })
        };
        Ok(match request {
            SqlRequest::ExecRead { id, params } => SqlRequest::Read(statement(id, params)?),
            SqlRequest::ExecWrite { id, params } => SqlRequest::Write(vec![statement(id, params)?]),
            SqlRequest::ExecWriteTx { ops } => {
                let mut bytes = 0usize;
                for (id, _) in &ops {
                    bytes = bytes.saturating_add(self.sql(*id)?.len());
                    amphora_api::bound(
                        "a SQL request's prepared statements",
                        bytes,
                        amphora_api::REQUEST_MAX,
                    )?;
                }
                SqlRequest::Write(
                    ops.into_iter()
                        .map(|(id, params)| statement(id, params))
                        .collect::<Result<_, _>>()?,
                )
            }
            other => other,
        })
    }
}

/// A request of `version` newer than its connection agreed.
pub(crate) fn unagreed_version(version: u32) -> Refusal {
    amphora_api::invalid(
        "SQL request",
        &format!("asked of version {version}, newer than the connection agreed"),
    )
}

/// A request of a version newer than its connection agreed.
pub(crate) fn unagreed(request: &SqlRequest) -> Refusal {
    unagreed_version(request.version())
}

/// The refusal the wire sends for a SQL layer error.
pub(crate) fn sql_refusal(error: crate::sql::Error) -> Refusal {
    match error {
        crate::sql::Error::Refusal(refusal) => refusal,
        other => amphora_api::invalid("SQL", &other.to_string()),
    }
}

/// A request named an id no statement of its connection is prepared as.
pub(crate) fn unprepared(id: u32) -> Refusal {
    amphora_api::invalid(
        "prepared statement",
        &format!("no statement is prepared as {id}"),
    )
}

/// One statement's answer: its columns' names, its rows of SQLite's typed values, and what SQLite
/// counts after it (the rows the last insert, update or delete changed, and the last rowid).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Table {
    #[serde(deserialize_with = "bounded_columns")]
    pub columns: Vec<String>,
    #[serde(deserialize_with = "crate::transport::bounded::rows")]
    pub rows: Vec<Vec<Value>>,
    pub affected: u64,
    pub last_insert_rowid: i64,
}

fn value_answer_bytes(v: &Value) -> usize {
    let heap = match v {
        Value::Null | Value::Integer(_) | Value::Real(_) => 0,
        Value::Text(s) => s.capacity(),
        Value::Blob(b) => b.capacity(),
    };
    std::mem::size_of::<Value>().saturating_add(heap)
}

impl crate::database::AnswerBytes for Table {
    fn answer_bytes(&self) -> usize {
        let cols = self.columns.answer_bytes();
        let rows = self.rows.iter().fold(
            std::mem::size_of::<Vec<Vec<Value>>>().saturating_add(
                self.rows
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Vec<Value>>()),
            ),
            |acc, row| {
                let row_bytes = row.iter().fold(
                    row.capacity().saturating_mul(std::mem::size_of::<Value>()),
                    |r, v| r.saturating_add(value_answer_bytes(v)),
                );
                acc.saturating_add(row_bytes)
            },
        );
        std::mem::size_of::<Self>()
            .saturating_add(cols)
            .saturating_add(rows)
    }
}

/// A frame read: its bytes, charged to the process's memory budget while they are held, and its
/// request's deadline; or the budget's refusal, the frame's bytes read past without being held.
enum Frame {
    Held(Vec<u8>, memory::Charge, Instant),
    Refused(Refusal),
}

/// One frame of at most `max` bytes ([`SqlRequest`], [`SqlAnswer`]); `None` at the end of the
/// stream. Its bytes are charged to the process's memory budget before they are read, waiting
/// for room until its request's deadline, `deadline` from its first byte, woken only by charges
/// given back and by the end of `owner`, the replica the request is for
/// ([`memory::Budget::take_until`]; lanes perf-A19 and perf-A28).
fn read_frame(
    r: &mut impl Read,
    max: usize,
    deadline: Duration,
    owner: &memory::Ending,
) -> anyhow::Result<Option<Frame>> {
    let mut first = [0u8; 1];
    let n = loop {
        match r.read(&mut first) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            read => break read?,
        }
    };
    if n == 0 {
        return Ok(None);
    }
    let mut rest = [0u8; 3];
    r.read_exact(&mut rest)?;
    let ([b0], [b1, b2, b3]) = (first, rest);
    let len = u32::from_le_bytes([b0, b1, b2, b3]);
    let size = usize::try_from(len)?;
    let refusal = match amphora_api::bound("a SQL frame", size, max) {
        Err(refusal) => refusal,
        Ok(()) => match after(deadline) {
            Err(e) => amphora_api::invalid("deadline", &e.to_string()),
            Ok(until) => {
                match memory::process().take_until(Use::Queues, u64::from(len), until, owner, || {})
                {
                    Ok(charge) => {
                        let mut bytes = vec![0u8; size];
                        r.read_exact(&mut bytes)?;
                        return Ok(Some(Frame::Held(bytes, charge, until)));
                    }
                    Err(refusal) => refusal,
                }
            }
        },
    };
    // Read past through a fixed buffer, never held: the refusal is answered, the connection goes on.
    let skipped = std::io::copy(&mut r.by_ref().take(u64::from(len)), &mut std::io::sink())?;
    ensure!(
        skipped == u64::from(len),
        "the connection ended inside a frame"
    );
    Ok(Some(Frame::Refused(refusal)))
}

/// A decoded request's memory, charged while it runs, waiting for room until its deadline `until`
/// or its `owner`'s end as its frame did ([`request_bytes`]).
fn request_charge(
    request: &SqlRequest,
    until: Instant,
    owner: &memory::Ending,
) -> Result<memory::Charge, Refusal> {
    memory::process().take_until(Use::Queues, request_bytes(request)?, until, owner, || {})
}

/// The memory `request` holds once decoded: its frame was charged by its length, but a value
/// decodes to [`Value`]'s size from as little as one byte (bounded in count by
/// `transport::bounded`'s decoders, as `C` connections' requests are).
pub(crate) fn request_bytes(request: &SqlRequest) -> Result<u64, Refusal> {
    let statement = |s: &Statement| {
        s.params.iter().map(value_bytes).fold(
            std::mem::size_of::<Statement>().saturating_add(s.sql.len()),
            usize::saturating_add,
        )
    };
    let params = |params: &[Value]| {
        params
            .iter()
            .map(value_bytes)
            .fold(std::mem::size_of::<Vec<Value>>(), usize::saturating_add)
    };
    let bytes = match request {
        SqlRequest::Hello { .. } | SqlRequest::ClosePrepared { .. } => 0,
        SqlRequest::Write(statements) => statements
            .iter()
            .map(statement)
            .fold(0, usize::saturating_add),
        SqlRequest::Read(s) => statement(s),
        SqlRequest::Prepare { sql } => sql.len(),
        SqlRequest::ExecRead { params: p, .. } | SqlRequest::ExecWrite { params: p, .. } => {
            params(p)
        }
        SqlRequest::ExecWriteTx { ops } => ops
            .iter()
            .map(|(_, p)| params(p))
            .fold(0, usize::saturating_add),
        SqlRequest::ExecReadBatch { batch, .. } | SqlRequest::ExecWriteBatch { batch, .. } => {
            batch.iter().map(|p| params(p)).fold(
                std::mem::size_of::<Vec<Vec<Value>>>(),
                usize::saturating_add,
            )
        }
    };
    u64::try_from(bytes).map_err(|_| amphora_api::invalid("SQL bytes", "past u64"))
}

/// `columns`, a prepared statement's names, within what a client decodes of one answer: refused
/// [`Refusal::TooLarge`] past [`amphora_api::RESULT_MAX`] bytes, each name's `String` and its
/// bytes, as `transport::bounded::rows` counts a row's values.
pub(crate) fn columns_fit(columns: &[String]) -> Result<(), Refusal> {
    let bytes = columns
        .iter()
        .map(|name| name.len().saturating_add(std::mem::size_of::<String>()))
        .fold(0, usize::saturating_add);
    amphora_api::bound(
        "a prepared statement's column names",
        bytes,
        amphora_api::RESULT_MAX,
    )
}

fn write_frame(w: &mut impl Write, bytes: &[u8]) -> anyhow::Result<()> {
    w.write_all(&u32::try_from(bytes.len())?.to_le_bytes())?;
    w.write_all(bytes)?;
    w.flush()?;
    Ok(())
}

/// An answer's frame, encoded, and what it holds of the process's memory budget until written.
struct Encoded {
    bytes: Vec<u8>,
    _held: Option<memory::Charge>,
}

impl Encoded {
    /// Its bytes no charge of its own holds: none for a frame built by [`frame`].
    fn unheld(&self) -> usize {
        if self._held.is_some() {
            0
        } else {
            self.bytes.capacity()
        }
    }
}

/// An answer's frames, in order, the list's own slots charged to the process's memory budget as
/// it grows and each frame holding its own bytes (lane perf-A11, AUDIT §1), so a write's call
/// declares only the list's fixed size ([`Frames::DECLARED`]) however many frames it fills.
struct Frames {
    list: Vec<Encoded>,
    spine: Charged,
}

impl Frames {
    /// What a call answering `Frames` declares ([`crate::database::AnswerMax`]): the list's own
    /// size, everything past it held by a charge.
    const DECLARED: usize = std::mem::size_of::<Self>();

    fn new() -> Self {
        Self {
            list: Vec::new(),
            spine: Charged::new(),
        }
    }

    /// One frame, uncharged: a refusal's or an agreement's, a few bytes written at once.
    fn one(frame: Encoded) -> Self {
        Self {
            list: vec![frame],
            spine: Charged::new(),
        }
    }

    /// `frame` appended, the slots the list grows by charged before they're taken: past the
    /// budget's room, its refusal, typed.
    fn push(&mut self, frame: Encoded) -> anyhow::Result<()> {
        if self.list.len() == self.list.capacity() {
            let grow = self.list.capacity().max(1);
            self.spine
                .hold(grow.saturating_mul(std::mem::size_of::<Encoded>()))?;
            self.list.try_reserve_exact(grow)?;
        }
        self.list.push(frame);
        Ok(())
    }
}

impl std::ops::Deref for Frames {
    type Target = Vec<Encoded>;

    fn deref(&self) -> &Vec<Encoded> {
        &self.list
    }
}

impl<'a> IntoIterator for &'a Frames {
    type Item = &'a Encoded;
    type IntoIter = std::slice::Iter<'a, Encoded>;

    fn into_iter(self) -> Self::IntoIter {
        self.list.iter()
    }
}

/// A call's answer of frames: its own size and any frame's bytes no charge holds.
impl crate::database::AnswerBytes for Frames {
    fn answer_bytes(&self) -> usize {
        self.list
            .iter()
            .map(Encoded::unheld)
            .fold(Self::DECLARED, usize::saturating_add)
    }
}

/// `refusal`'s frame: a few bytes, written at once, uncharged.
fn refused_frame(refusal: Refusal) -> anyhow::Result<Encoded> {
    Ok(Encoded {
        bytes: postcard::to_allocvec(&SqlAnswer::Refused(refusal))?,
        _held: None,
    })
}

/// `answer`'s frame, past the API's result bound TooLarge, its bytes charged to the process's
/// memory budget until written.
fn frame(answer: &SqlAnswer) -> anyhow::Result<Encoded> {
    let bytes = postcard::to_allocvec(answer)?;
    amphora_api::bound("a SQL answer", bytes.len(), amphora_api::RESULT_MAX)?;
    let held = memory::process().take(Use::Queues, u64::try_from(bytes.len())?)?;
    Ok(Encoded {
        bytes,
        _held: Some(held),
    })
}

/// A `Q` connection's link, shared with the read whose answer streams out through it while the
/// connection waits on that read's call.
struct Answering {
    link: Mutex<BufReader<Link>>,
    socket: TcpStream,
    /// A streamed frame set the socket's write timeout to its request's time left: the
    /// connection sets its own back before it writes again.
    timed: AtomicBool,
}

impl Answering {
    fn lock(&self) -> anyhow::Result<std::sync::MutexGuard<'_, BufReader<Link>>> {
        self.link.lock().map_err(|_| anyhow!("a SQL link poisoned"))
    }

    /// `frame` written out ahead of its answer's last, by `until`. The connection holds its link
    /// from the moment the request's call returns, so a session still stepping past then has been
    /// answered already and sends nothing.
    fn send(&self, until: Instant, frame: &Encoded) -> anyhow::Result<()> {
        let left = until
            .checked_duration_since(Instant::now())
            .filter(|left| !left.is_zero())
            .ok_or(Refusal::Timeout)?;
        let mut link = self.link.try_lock().map_err(|_| Refusal::Timeout)?;
        self.timed.store(true, Ordering::Relaxed);
        self.socket.set_write_timeout(Some(left))?;
        if let Err(e) = write_frame(link.get_mut(), &frame.bytes) {
            // A frame cut partway can't be followed by another: the connection ends.
            let _ = self.socket.shutdown(std::net::Shutdown::Both);
            let timed_out = e.downcast_ref::<std::io::Error>().is_some_and(|e| {
                matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                )
            });
            return Err(if timed_out {
                Refusal::Timeout.into()
            } else {
                e
            });
        }
        Ok(())
    }
}

/// Where an answer's frames go before its last. At version 1 there are none, and an answer past
/// one frame is refused TooLarge. From version 2 a read's go out on its link as each fills, and a
/// write's are held until its transaction commits, so no write waits on a client's network.
enum Spill {
    None,
    Held(Frames),
    Sent(Arc<Answering>, Instant),
}

impl Spill {
    /// The rows `tables` hold, out as one frame for each statement that has some, their memory
    /// given back once each frame holds them.
    fn rows(&mut self, tables: &mut [Table], charged: &mut Charged) -> anyhow::Result<()> {
        for (statement, table) in tables.iter_mut().enumerate() {
            if table.rows.is_empty() {
                continue;
            }
            let encoded = frame(&SqlAnswer::Rows {
                statement: u32::try_from(statement)?,
                rows: std::mem::take(&mut table.rows),
            })?;
            match self {
                Self::None => bail!("a version 1 answer spilled rows"),
                Self::Held(frames) => frames.push(encoded)?,
                Self::Sent(link, until) => link.send(*until, &encoded)?,
            }
        }
        charged.spilled();
        Ok(())
    }
}

/// `statements`' tables run on `c`, encoded and charged inside `c`'s session: a write commits only
/// once its answer is encoded and held, so no committed write is answered refused for want of room
/// to answer it. Past the API's result bound, TooLarge, unless `spill` takes the frames before the
/// last; each frame at most that bound.
fn answered(
    c: &crate::sql::Connection<'_>,
    statements: Vec<Statement>,
    mut spill: Spill,
) -> anyhow::Result<Frames> {
    let mut charged = Charged::new();
    let tables = tables(c, statements, &mut charged, &mut spill)?;
    let last = frame(&SqlAnswer::Tables(tables))?;
    let mut frames = match spill {
        Spill::Held(frames) => frames,
        Spill::None | Spill::Sent(..) => Frames::new(),
    };
    frames.push(last)?;
    Ok(frames)
}

/// What a request or an answer's rows hold as they're built: their memory, charged to the
/// process's budget (past its room, its refusal), and the memory the rows not yet in a frame take
/// once a client decodes them, counted against the API's result bound as the transport's decoders
/// count it (past it, a frame's end); the memory given back when it drops.
struct Charged {
    budget: Arc<memory::Budget>,
    held: u64,
    /// What of `held` is rows not yet in a frame.
    rows: u64,
}

impl Charged {
    fn new() -> Self {
        Self {
            budget: memory::process(),
            held: 0,
            rows: 0,
        }
    }

    fn hold(&mut self, bytes: usize) -> Result<u64, Refusal> {
        let bytes =
            u64::try_from(bytes).map_err(|_| amphora_api::invalid("SQL bytes", "past u64"))?;
        let after = self
            .held
            .checked_add(bytes)
            .ok_or_else(|| amphora_api::invalid("SQL bytes", "past u64"))?;
        self.budget.hold(Use::Queues, bytes)?;
        self.held = after;
        Ok(bytes)
    }

    fn cover(&mut self, total: u64) -> Result<(), Refusal> {
        if total <= self.held {
            return Ok(());
        }
        let delta = total.saturating_sub(self.held);
        self.budget.hold(Use::Queues, delta)?;
        self.held = total;
        Ok(())
    }

    /// Whether a row of `bytes` (as [`crate::sql::row_bytes`] counts it) fits the frame beside the
    /// rows not yet in one.
    fn fits(&self, bytes: usize) -> bool {
        u64::try_from(bytes)
            .ok()
            .and_then(|bytes| self.rows.checked_add(bytes))
            .is_some_and(|after| {
                u64::try_from(amphora_api::RESULT_MAX).is_ok_and(|bound| after <= bound)
            })
    }

    /// A row of `bytes` read into an answer: refused before it's kept when it passes the result
    /// bound beside the rows not yet in a frame, or the budget's room.
    fn row(&mut self, bytes: usize) -> Result<(), Refusal> {
        let after = usize::try_from(self.rows)
            .ok()
            .and_then(|rows| rows.checked_add(bytes))
            .ok_or_else(|| amphora_api::invalid("SQL bytes", "past usize"))?;
        amphora_api::bound("a SQL answer", after, amphora_api::RESULT_MAX)?;
        let held = self.hold(bytes)?;
        self.rows = self.rows.saturating_add(held);
        Ok(())
    }

    /// The rows not yet in a frame are in one: their memory given back, the frame holding it.
    fn spilled(&mut self) {
        self.budget.give(Use::Queues, self.rows);
        self.held = self.held.saturating_sub(self.rows);
        self.rows = 0;
    }
}

impl Drop for Charged {
    fn drop(&mut self) {
        self.budget.give(Use::Queues, self.held);
    }
}

/// The bytes `value` takes in memory: the value itself and what it points to.
fn value_bytes(value: &Value) -> usize {
    let held = match value {
        Value::Text(text) => text.len(),
        Value::Blob(bytes) => bytes.len(),
        Value::Null | Value::Integer(_) | Value::Real(_) => 0,
    };
    std::mem::size_of::<Value>().saturating_add(held)
}

/// Why statement `nth` of a request (counted from 0) was refused, naming it: the layers below name
/// what is wrong with a statement, not which one it is.
pub(crate) fn statement_refused(nth: usize, error: crate::sql::Error) -> anyhow::Error {
    let named = format!("statement {nth}");
    match error {
        crate::sql::Error::Refusal(Refusal::Invalid { what, why }) if what == "statement" => {
            Refusal::Invalid { what: named, why }
        }
        crate::sql::Error::Refusal(refusal) => refusal,
        other => amphora_api::invalid(&named, &other.to_string()),
    }
    .into()
}

/// `statements` run in order on `c`, each one's table, each row charged to `charged` as the engine
/// steps it, and the rows past a frame out through `spill`. A statement the engine refuses is
/// refused as `statement N` (counted from 0), typed.
fn tables(
    c: &crate::sql::Connection<'_>,
    statements: Vec<Statement>,
    charged: &mut Charged,
    spill: &mut Spill,
) -> anyhow::Result<Vec<Table>> {
    let mut out = Vec::new();
    for (i, s) in statements.into_iter().enumerate() {
        let refused = |e: crate::sql::Error| statement_refused(i, e);
        let columns = c.column_names(&s.sql).map_err(refused)?;
        charged.hold(
            columns
                .iter()
                .map(|name| name.len().saturating_add(std::mem::size_of::<String>()))
                .fold(std::mem::size_of::<Table>(), usize::saturating_add),
        )?;
        out.push(Table {
            columns,
            rows: Vec::new(),
            affected: 0,
            last_insert_rowid: 0,
        });
        // Why the stream stopped, when not the engine: a frame that couldn't go out.
        let mut stopped = None;
        let mut statement = c.prepare(&s.sql).map_err(refused)?;
        let stepped = statement.each(s.params, |values| {
            let bytes = crate::sql::row_bytes(&values)
                .ok_or_else(|| amphora_api::invalid("SQL row", "size past usize"))?;
            if !charged.fits(bytes)
                && !matches!(spill, Spill::None)
                && let Err(e) = spill.rows(&mut out, charged)
            {
                let refusal = e
                    .downcast_ref::<Refusal>()
                    .cloned()
                    .unwrap_or_else(|| amphora_api::invalid("SQL answer", "its link failed"));
                stopped = Some(e);
                return Err(refusal.into());
            }
            charged.row(bytes)?;
            if let Some(table) = out.last_mut() {
                table.rows.push(values);
            }
            Ok(true)
        });
        drop(statement);
        if let Some(e) = stopped {
            return Err(e);
        }
        stepped.map_err(refused)?;
        if let Some(table) = out.last_mut() {
            table.affected = c.changes();
            table.last_insert_rowid = c.last_insert_rowid();
        }
    }
    Ok(out)
}

/// One line of at most [`LINE_MAX`] bytes, its end dropped; `None` at the end of the stream.
fn read_line(r: &mut BufReader<Link>) -> anyhow::Result<Option<String>> {
    let mut line = String::new();
    let n = r
        .by_ref()
        .take(u64::try_from(LINE_MAX)?.saturating_add(1))
        .read_line(&mut line)?;
    if n == 0 {
        return Ok(None);
    }
    ensure!(n <= LINE_MAX, "a line past {LINE_MAX} bytes");
    Ok(Some(line.trim_end_matches(['\r', '\n']).to_owned()))
}

impl Shared {
    /// One `Q` request's answer ([`SqlRequest`]): its frames to write, in order, each holding its
    /// share of the memory budget; a read's frames before its last already out on `answering`.
    fn sql(
        &self,
        request: SqlRequest,
        until: Instant,
        agreed: &mut Option<u32>,
        prepared: &mut PreparedSql,
        answering: &Arc<Answering>,
    ) -> anyhow::Result<Frames> {
        let _running = match self.lifecycle.enter_in_flight() {
            Ok(running) => running,
            Err(refused) => return Ok(Frames::one(refused_frame(refused.into())?)),
        };
        let streams = agreed.is_some_and(|version| version >= 2);
        let request = match request {
            SqlRequest::Hello { .. } if agreed.is_some() => {
                return Ok(Frames::one(refused_frame(amphora_api::invalid(
                    "SQL request",
                    "Hello asked twice: versions agreed",
                ))?));
            }
            SqlRequest::Hello { .. } => request,
            _ if agreed.is_none() => request,
            request if agreed.is_some_and(|v| v < request.version()) => {
                return Ok(Frames::one(refused_frame(unagreed(&request))?));
            }
            SqlRequest::Prepare { sql } => {
                let answer = match self.prepare(sql, until, prepared) {
                    Ok(answer) => answer,
                    Err(refusal) => SqlAnswer::Refused(refusal),
                };
                return Ok(Frames::one(Encoded {
                    bytes: postcard::to_allocvec(&answer)?,
                    _held: None,
                }));
            }
            SqlRequest::ClosePrepared { id } => {
                let answer = match prepared.close(id) {
                    Ok(()) => SqlAnswer::Closed,
                    Err(refusal) => SqlAnswer::Refused(refusal),
                };
                return Ok(Frames::one(Encoded {
                    bytes: postcard::to_allocvec(&answer)?,
                    _held: None,
                }));
            }
            SqlRequest::ExecReadBatch { id, batch } => {
                let sql = match prepared.sql(id) {
                    Ok(sql) => sql.to_owned(),
                    Err(refusal) => return Ok(Frames::one(refused_frame(refusal)?)),
                };
                match crate::sql::selects(&sql).map_err(sql_refusal) {
                    Ok(true) => {}
                    Ok(false) => {
                        return Ok(Frames::one(refused_frame(amphora_api::invalid(
                            "SQL read",
                            "a read runs no statement that writes",
                        ))?));
                    }
                    Err(refusal) => return Ok(Frames::one(refused_frame(refusal)?)),
                }
                let mut results = Vec::new();
                let mut batch_charged = Charged::new();
                for params in batch {
                    let stmt = Statement {
                        sql: sql.clone(),
                        params,
                    };
                    let item = match self.db.query_local(until, move |c| {
                        let mut charged = Charged::new();
                        let mut spill = Spill::None;
                        tables(c, vec![stmt], &mut charged, &mut spill)
                    }) {
                        Ok(mut list) => match list.pop() {
                            Some(table) => Ok(table),
                            None => Err(Refusal::Unavailable("no table answered".into())),
                        },
                        Err(refusal) => {
                            Err(if agreed.is_some_and(|v| v >= SQL_VERSION_SERIALIZATION) {
                                refusal
                            } else {
                                refusal.without_serialization()
                            })
                        }
                    };
                    let item_bytes = batch_item_decoded_bytes(&item);
                    if let Err(refusal) = batch_charged.row(item_bytes) {
                        return Ok(Frames::one(refused_frame(refusal)?));
                    }
                    results.push(item);
                }
                return match frame(&SqlAnswer::Batch(results)) {
                    Ok(encoded) => Ok(Frames::one(encoded)),
                    Err(err) => match err.downcast::<Refusal>() {
                        Ok(refusal) => Ok(Frames::one(refused_frame(refusal)?)),
                        Err(other) => Err(other),
                    },
                };
            }
            SqlRequest::ExecWriteBatch { id, batch } => {
                if self.cut.load(Ordering::Relaxed) {
                    return Ok(Frames::one(refused_frame(Refusal::Unavailable(
                        "this member is cut off (a drill)".into(),
                    ))?));
                }
                let sql = match prepared.sql(id) {
                    Ok(sql) => sql.to_owned(),
                    Err(refusal) => return Ok(Frames::one(refused_frame(refusal)?)),
                };
                let mut results = Vec::new();
                let mut batch_charged = Charged::new();
                let mut committed_any = false;
                for params in batch {
                    let stmt = Statement {
                        sql: sql.clone(),
                        params,
                    };
                    let item = match self.db.call(
                        until,
                        crate::database::AnswerMax::bytes(amphora_api::RESULT_MAX),
                        move |c| {
                            let mut charged = Charged::new();
                            let mut spill = Spill::None;
                            tables(c, vec![stmt], &mut charged, &mut spill)
                        },
                    ) {
                        Ok(mut list) => {
                            committed_any = true;
                            match list.pop() {
                                Some(table) => Ok(table),
                                None => Err(Refusal::Unavailable("no table answered".into())),
                            }
                        }
                        Err(refusal) => {
                            if matches!(refusal, Refusal::Timeout | Refusal::UnknownOutcome) {
                                committed_any = true;
                            }
                            Err(if agreed.is_some_and(|v| v >= SQL_VERSION_SERIALIZATION) {
                                refusal
                            } else {
                                refusal.without_serialization()
                            })
                        }
                    };
                    let item_bytes = batch_item_decoded_bytes(&item);
                    if let Err(refusal) = batch_charged.row(item_bytes) {
                        return Ok(Frames::one(refused_frame(if committed_any {
                            Refusal::UnknownOutcome
                        } else {
                            refusal
                        })?));
                    }
                    results.push(item);
                }
                return match frame(&SqlAnswer::Batch(results)) {
                    Ok(encoded) => Ok(Frames::one(encoded)),
                    Err(err) => match err.downcast::<Refusal>() {
                        Ok(refusal) => Ok(Frames::one(refused_frame(if committed_any {
                            Refusal::UnknownOutcome
                        } else {
                            refusal
                        })?)),
                        Err(other) => Err(other),
                    },
                };
            }
            request => match prepared.resolve(request) {
                Ok(resolved) => resolved,
                Err(refusal) => return Ok(Frames::one(refused_frame(refusal)?)),
            },
        };
        let result = match request {
            SqlRequest::Hello { oldest, newest } => {
                let both = newest.min(SQL_VERSION);
                if both < oldest.max(SQL_VERSION_MIN) {
                    return Ok(Frames::one(refused_frame(amphora_api::invalid(
                        "SQL versions",
                        &format!(
                            "the client speaks {oldest} to {newest}, this member {SQL_VERSION_MIN} to {SQL_VERSION}"
                        ),
                    ))?));
                }
                *agreed = Some(both);
                return Ok(Frames::one(Encoded {
                    bytes: postcard::to_allocvec(&SqlAnswer::Agreed(both))?,
                    _held: None,
                }));
            }
            _ if agreed.is_none() => Err(amphora_api::invalid("SQL request", "asked before Hello")),
            SqlRequest::Write(_) if self.cut.load(Ordering::Relaxed) => Err(Refusal::Unavailable(
                "this member is cut off (a drill)".into(),
            )),
            SqlRequest::Write(statements) => {
                let spill = if streams {
                    Spill::Held(Frames::new())
                } else {
                    Spill::None
                };
                // Each frame's bytes are charged as it's built (`frame`), and the list's slots as
                // it grows (`Frames::push`): the call declares the list's fixed size alone.
                self.db.call(
                    until,
                    crate::database::AnswerMax::bytes(Frames::DECLARED),
                    move |c| answered(c, statements, spill),
                )
            }
            SqlRequest::Read(statement) => {
                let spill = if streams {
                    Spill::Sent(Arc::clone(answering), until)
                } else {
                    Spill::None
                };
                self.db
                    .query_local(until, move |c| answered(c, vec![statement], spill))
            }
            SqlRequest::Prepare { .. }
            | SqlRequest::ExecRead { .. }
            | SqlRequest::ExecWrite { .. }
            | SqlRequest::ExecWriteTx { .. }
            | SqlRequest::ClosePrepared { .. }
            | SqlRequest::ExecReadBatch { .. }
            | SqlRequest::ExecWriteBatch { .. } => Err(amphora_api::invalid(
                "SQL request",
                "a prepared request reached the store unresolved",
            )),
        };
        match result {
            Ok(frames) => Ok(frames),
            Err(refusal) if agreed.is_some_and(|v| v >= SQL_VERSION_SERIALIZATION) => {
                Ok(Frames::one(refused_frame(refusal)?))
            }
            Err(refusal) => Ok(Frames::one(refused_frame(refusal.without_serialization())?)),
        }
    }

    /// `sql` validated and its columns read on this member's own state, then held as the
    /// connection's next prepared id.
    fn prepare(
        &self,
        sql: String,
        until: Instant,
        prepared: &mut PreparedSql,
    ) -> Result<SqlAnswer, Refusal> {
        crate::sql::validate(&sql, false).map_err(sql_refusal)?;
        let columns = if crate::sql::selects(&sql).map_err(sql_refusal)? {
            let probe = sql.clone();
            self.db.query_local(until, move |c| {
                c.column_names(&probe)
                    .map_err(|e| anyhow::Error::from(sql_refusal(e)))
            })?
        } else {
            Vec::new()
        };
        columns_fit(&columns)?;
        let id = prepared.hold(&memory::process(), sql)?;
        Ok(SqlAnswer::Prepared { id, columns })
    }

    fn answer(&self, line: &str) -> String {
        match self.request(line) {
            Ok(v) if v.is_empty() => "ok".to_owned(),
            Ok(v) => format!("ok {v}"),
            Err(e) => format!("err {}", format!("{e:#}").replace(['\n', '\r'], " ")),
        }
    }

    fn request(&self, line: &str) -> anyhow::Result<String> {
        let _running = self.lifecycle.enter_in_flight()?;
        let (op, rest) = line.split_once(' ').unwrap_or((line, ""));
        let until = after(self.deadline)?;
        match op {
            "status" => {
                let replica = self.db.replica().ok_or_else(|| anyhow!("no replica"))?;
                let s = replica.status().map_err(|e| anyhow!("{e:?}"))?;
                let flapping = replica.flapping().map_err(|e| anyhow!("{e:?}"))?;
                let voters = s
                    .voters
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                let learners = if s.learners.is_empty() {
                    "-".to_owned()
                } else {
                    s.learners
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                };
                let fenced = s
                    .fenced
                    .as_deref()
                    .map_or_else(|| "-".to_owned(), |f| f.replace(' ', "_"));
                Ok(format!(
                    "node={} leader={} term={} applied={} durable={} voters={voters} fenced={fenced} cut={} learners={learners} flapping={}",
                    s.node_id,
                    s.leader,
                    s.term,
                    s.applied,
                    s.durable_commit,
                    self.cut.load(Ordering::Relaxed),
                    flapping.flapping
                ))
            }
            "exec" => {
                ensure!(
                    !self.cut.load(Ordering::Relaxed),
                    "this member is cut off (a drill)"
                );
                let sql = rest.to_owned();
                self.db
                    .call(until, crate::database::AnswerMax::fixed(), move |c| {
                        c.execute_batch(&sql)?;
                        Ok(())
                    })
                    .map_err(|e| anyhow!("refused a write: {e:?}"))?;
                Ok(String::new())
            }
            "count" => {
                let sql = rest.to_owned();
                let n = self
                    .db
                    .query_local(until, move |c| {
                        Ok(c.query_row(&sql, [], |r| r.get::<_, i64>(0usize))?)
                    })
                    .map_err(|e| anyhow!("refused a read: {e:?}"))?;
                Ok(n.to_string())
            }
            "cut" => {
                ensure!(
                    self.drills,
                    "drills are off in this member's config (drills = on takes cut)"
                );
                let to = match rest {
                    "on" => true,
                    "off" => false,
                    other => bail!("cut {other}: on or off"),
                };
                self.cut.store(to, Ordering::Relaxed);
                Ok(String::new())
            }
            // A certificate renewed (CP-T1.13; `scripts/cluster.sh renew` asks once the new files
            // are in place): the TLS files read again, for the links made from now on.
            "reload" => {
                self.keys.reload()?;
                Ok(String::new())
            }
            // A disk cut or hung (T-T1.13.1): cut, every read, write and flush of this member's
            // log fails as a disk gone away fails them, its replica fences on the first and the
            // process ends with the reason; hung, each waits, its network going on, until the
            // disk is back or cut. A member started again finds its disk back.
            "disk" => {
                ensure!(
                    self.drills,
                    "drills are off in this member's config (drills = on takes disk)"
                );
                if rest == "held" {
                    let held = Database::log_disk_held(&self.log, until)
                        .map_err(|e| anyhow!("disk held: {e:?}"))?;
                    return Ok(format!("held={held}"));
                }
                let disk = match rest {
                    "cut" => LogDisk::Cut,
                    "hang" => LogDisk::Hung,
                    "back" => LogDisk::Back,
                    other => bail!("disk {other}: cut, hang, held or back"),
                };
                Database::set_log_disk(&self.log, disk)
                    .map_err(|e| anyhow!("disk {rest}: {e:?}"))?;
                Ok(String::new())
            }
            // A membership change, made by the leader (T-T1.13.1): a spare added as a learner,
            // promoted once it holds the log, a lost member demoted or removed, or a voter replaced
            // atomically by a caught-up learner via one joint configuration.
            "member" => {
                let tokens: Vec<&str> = rest.split_whitespace().collect();
                let change = match tokens.as_slice() {
                    ["replace", add_str, remove_str] => {
                        let add: u64 = add_str.parse().context("member: add node")?;
                        let remove: u64 = remove_str.parse().context("member: remove node")?;
                        ensure!(
                            self.ids.contains(&add),
                            "node {add} isn't in this member's config: name it in members (ID@HOST:PORT) and restart first"
                        );
                        MemberChange::Replace { add, remove }
                    }
                    [what, node_str] if *what != "replace" => {
                        let n: u64 = node_str.parse().context("member: its node")?;
                        match *what {
                            "add" => {
                                ensure!(
                                    self.ids.contains(&n),
                                    "node {n} isn't in this member's config: name it in members (ID@HOST:PORT) and restart first"
                                );
                                MemberChange::AddLearner(n)
                            }
                            "promote" => MemberChange::Promote(n),
                            "demote" => MemberChange::Demote(n),
                            "remove" => MemberChange::Remove(n),
                            other => {
                                bail!("member {other}: add, promote, demote, remove or replace")
                            }
                        }
                    }
                    _ => bail!("member add|promote|demote|remove NODE | member replace ADD REMOVE"),
                };
                let s = self
                    .db
                    .replica()
                    .ok_or_else(|| anyhow!("no replica"))?
                    .change(change, until)
                    .map_err(|e| anyhow!("refused a membership change: {e:?}"))?;
                let list = |v: &[u64]| v.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
                Ok(format!(
                    "voters={} learners={}",
                    list(&s.voters),
                    list(&s.learners)
                ))
            }
            // Waits for a leader (CP-T1.13): a client that must write waits here while its group
            // elects, rather than retrying writes a follower refuses at once. It wakes on the
            // step that names the leader ([`crate::database::replicated::ReplicaHandle::wait_leader`])
            // and gives up at the caller's deadline, WAIT_MS from now.
            "leader" => {
                let wait: u64 = rest
                    .trim()
                    .parse()
                    .context("leader WAIT_MS: how long to wait, in milliseconds")?;
                let s = self
                    .db
                    .replica()
                    .ok_or_else(|| anyhow!("no replica"))?
                    .wait_leader(0, after(Duration::from_millis(wait))?)
                    .map_err(|e| anyhow!("no leader within {wait} ms: {e:?}"))?;
                Ok(format!(
                    "leader={} addr={} term={}",
                    s.leader,
                    self.addrs.get(&s.leader).map_or("-", String::as_str),
                    s.term
                ))
            }
            other => {
                bail!(
                    "unknown request {other:?} (status, exec, count, cut, disk, member, leader, reload)"
                )
            }
        }
    }
}

/// Draws 64 random bits for jittered circuit-breaker and drill backoff without panicking.
fn rand_u64() -> u64 {
    let mut buf = [0u8; 8];
    if getrandom::fill(&mut buf).is_ok() {
        return u64::from_le_bytes(buf);
    }
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u8(0);
    hasher.finish()
}

/// Derived per-peer circuit-breaker parameters (`CLAUDE.md` §5):
/// - `failure_threshold = 3`: Google SRE ch. 22 — tolerates an isolated transient reset while
///   opening promptly on sustained peer outage.
/// - `half_open_probes = 1`, `recovery_threshold = 1`: one serial sender thread owns each
///   `(peer, route)` channel.
/// - `open_base = deadline / 10` clamped to `[1ms, deadline]`, `open_cap = deadline / 2` clamped
///   to `[open_base, deadline]`: RFC 9002 §6.2.1 exponential backoff cap bounded below
///   `deadline / 2` so partition-heal drills recover within `deadline`.
fn peer_breaker_config(deadline: Duration) -> hyper_timing::CircuitBreakerConfig {
    let effective = deadline.max(Duration::from_millis(1));
    let open_base = effective
        .checked_div(10)
        .unwrap_or(Duration::ZERO)
        .max(Duration::from_millis(1))
        .min(effective);
    let open_cap = effective
        .checked_div(2)
        .unwrap_or(Duration::ZERO)
        .max(open_base)
        .min(effective);
    hyper_timing::CircuitBreakerConfig {
        failure_threshold: 3,
        half_open_probes: 1,
        recovery_threshold: 1,
        open_base,
        open_cap,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PeerOutcome {
    Sent,
    OversizeSkipped,
    BreakerOpen,
    Failed,
}

struct PeerSender<C> {
    conn: Option<C>,
    breaker: hyper_timing::CircuitBreaker,
}

impl<C> PeerSender<C> {
    fn new(deadline: Duration) -> anyhow::Result<Self> {
        let breaker = hyper_timing::CircuitBreaker::new(peer_breaker_config(deadline))
            .map_err(|e| anyhow!("invalid peer circuit breaker config: {e}"))?;
        Ok(Self {
            conn: None,
            breaker,
        })
    }

    #[cfg(test)]
    fn send_record(
        &mut self,
        bytes: &[u8],
        now: impl FnMut() -> Instant,
        random: impl FnMut() -> u64,
        dial: impl FnMut() -> anyhow::Result<C>,
        write_frame: impl FnMut(&mut C, u32, &[u8]) -> std::io::Result<()>,
    ) -> PeerOutcome {
        self.send_with_len(bytes.len(), bytes, now, random, dial, write_frame)
    }

    #[cfg(test)]
    fn send_with_len(
        &mut self,
        byte_len: usize,
        bytes: &[u8],
        mut now: impl FnMut() -> Instant,
        mut random: impl FnMut() -> u64,
        mut dial: impl FnMut() -> anyhow::Result<C>,
        mut write_frame: impl FnMut(&mut C, u32, &[u8]) -> std::io::Result<()>,
    ) -> PeerOutcome {
        // Validate local frame length BEFORE consulting breaker so oversize local frames never
        // consume HalfOpen probes or trip the peer's circuit breaker.
        let Ok(len) = u32::try_from(byte_len) else {
            return PeerOutcome::OversizeSkipped;
        };
        if self.conn.is_none() {
            if self.breaker.allow(now()).is_err() {
                return PeerOutcome::BreakerOpen;
            }
            match dial() {
                Ok(s) => self.conn = Some(s),
                Err(_) => {
                    self.breaker.on_failure_jittered(now(), random());
                    return PeerOutcome::Failed;
                }
            }
        }
        let Some(s) = self.conn.as_mut() else {
            return PeerOutcome::Failed;
        };
        if write_frame(s, len, bytes).is_err() {
            self.conn = None;
            self.breaker.on_failure_jittered(now(), random());
            PeerOutcome::Failed
        } else {
            // Close HalfOpen or reset Closed failure streak only after payload delivery + flush.
            self.breaker.on_success();
            PeerOutcome::Sent
        }
    }

    fn send_mux_batch(
        &mut self,
        records: &[(GroupId, Vec<u8>)],
        mut now: impl FnMut() -> Instant,
        mut random: impl FnMut() -> u64,
        mut dial: impl FnMut() -> anyhow::Result<C>,
        mut write_batch: impl FnMut(&mut C, &[(u32, u64, &[u8])]) -> std::io::Result<()>,
    ) -> PeerOutcome {
        let mut frames = [(0u32, 0u64, [].as_slice()); PEER_IOV_RECORDS];
        let mut count = 0usize;
        for (group_id, rec) in records {
            let Some(payload_len) = rec
                .len()
                .checked_add(MUX_GROUP_ID_BYTES)
                .and_then(|n| u32::try_from(n).ok())
            else {
                continue;
            };
            if let Some(slot) = frames.get_mut(count) {
                *slot = (payload_len, group_id.0, rec.as_slice());
                count = count.saturating_add(1);
            }
        }
        if count == 0 {
            return PeerOutcome::OversizeSkipped;
        }
        if self.conn.is_none() {
            if self.breaker.allow(now()).is_err() {
                return PeerOutcome::BreakerOpen;
            }
            match dial() {
                Ok(s) => self.conn = Some(s),
                Err(_) => {
                    self.breaker.on_failure_jittered(now(), random());
                    return PeerOutcome::Failed;
                }
            }
        }
        let Some(s) = self.conn.as_mut() else {
            return PeerOutcome::Failed;
        };
        let Some(active) = frames.get(..count) else {
            return PeerOutcome::OversizeSkipped;
        };
        if write_batch(s, active).is_err() {
            self.conn = None;
            self.breaker.on_failure_jittered(now(), random());
            PeerOutcome::Failed
        } else {
            self.breaker.on_success();
            PeerOutcome::Sent
        }
    }
}

/// One shared `(peer, route)` sender thread carrying every registered group's multiplexed records
/// over one connection of `kind` (`MUX_RECORDS`, `MUX_CONTROL`, or `MUX_SNAPSHOT`). Coalesces
/// frames across groups into bounded stack `IoSlice` vectored writes (`PEER_IOV_RECORDS` =
/// `_XOPEN_IOV_MAX / 2`; `R48 §4.5`).
pub(crate) fn to_peer_mux(
    node: u64,
    addr: &str,
    keys: &Keys,
    deadline: Duration,
    kind: u8,
    link: &PeerLink,
) {
    let Ok(mut sender) = PeerSender::<BufReader<Link>>::new(deadline) else {
        return;
    };
    let mut batch = MuxBatch::with_capacity(PEER_IOV_RECORDS);
    let mut staging: Vec<u8> = Vec::new();
    while link.pop_batch(&mut batch, PEER_IOV_RECORDS) {
        let outcome = sender.send_mux_batch(
            &batch.frames,
            Instant::now,
            rand_u64,
            || {
                let (mut s, _) = open(addr, keys, deadline, kind)?;
                s.get_mut().write_all(&node.to_le_bytes())?;
                Ok(s)
            },
            |s, frames| s.get_mut().write_mux_batch(frames, &mut staging),
        );
        link.finish_batch(&mut batch, outcome == PeerOutcome::Sent);
    }
}

/// A connection to `addr` of `kind`, inside mutual TLS when `keys` hold it, the secret proved; and
/// the socket under it, for its timeouts.
fn open(
    addr: &str,
    keys: &Keys,
    deadline: Duration,
    kind: u8,
) -> anyhow::Result<(BufReader<Link>, TcpStream)> {
    let s = TcpStream::connect_timeout(&resolve(addr)?, deadline)
        .with_context(|| format!("connecting to {addr}"))?;
    s.set_nodelay(true)?;
    let socket = s.try_clone()?;
    let link = keys.dialed(s, addr, after(deadline)?)?;
    socket.set_read_timeout(Some(deadline))?;
    socket.set_write_timeout(Some(deadline))?;
    let mut r = BufReader::new(link);
    r.get_mut().write_all(&[kind])?;
    r.get_mut().flush()?;
    let mut nonce = [0u8; NONCE];
    r.read_exact(&mut nonce)?;
    let mut tag = keyed(&keys.secret)?;
    tag.update(&nonce);
    tag.update(&[kind]);
    r.get_mut().write_all(&tag.finalize().into_bytes())?;
    r.get_mut().flush()?;
    Ok((r, socket))
}

/// A client of one member: requests one line each, answered in order.
pub struct Client {
    r: BufReader<Link>,
    /// The socket under the link, for the read timeout of a request that waits.
    socket: TcpStream,
    deadline: Duration,
}

impl Client {
    /// A client of the member at `addr`, its link proving `keys`.
    pub fn connect(addr: &str, keys: &Keys, deadline: Duration) -> anyhow::Result<Self> {
        let (r, socket) = open(addr, keys, deadline, CLIENT)?;
        Ok(Self {
            r,
            socket,
            deadline,
        })
    }

    /// The member's `leader` request: waits at most `wait` until the member knows its group's
    /// leader and answers its ID and address as the member's config names it (`-` for a leader
    /// it doesn't name). The connection waits `wait` and its own deadline for the answer.
    pub fn leader(&mut self, wait: Duration) -> anyhow::Result<(u64, String)> {
        let millis = u64::try_from(wait.as_millis()).context("a wait past u64 milliseconds")?;
        self.socket
            .set_read_timeout(Some(wait.saturating_add(self.deadline)))?;
        let answer = self.ask(&format!("leader {millis}"));
        self.socket.set_read_timeout(Some(self.deadline))?;
        let f = fields(&answer?);
        let id = f
            .get("leader")
            .ok_or_else(|| anyhow!("a leader answer without its leader"))?
            .parse()
            .context("the leader's ID")?;
        let addr = f
            .get("addr")
            .cloned()
            .ok_or_else(|| anyhow!("a leader answer without its address"))?;
        Ok((id, addr))
    }

    /// The member's answer to `request`, past its `ok`; its `err` as the error.
    pub fn ask(&mut self, request: &str) -> anyhow::Result<String> {
        ensure!(!request.contains(['\n', '\r']), "a request is one line");
        let mut line = request.to_owned();
        line.push('\n');
        self.r.get_mut().write_all(line.as_bytes())?;
        self.r.get_mut().flush()?;
        let back =
            read_line(&mut self.r)?.ok_or_else(|| anyhow!("the member closed the connection"))?;
        if let Some(e) = back.strip_prefix("err ") {
            bail!("{e}");
        }
        Ok(back
            .strip_prefix("ok")
            .unwrap_or(&back)
            .trim_start()
            .to_owned())
    }
}

/// A client of one member's SQL (`Q` connections; docs/design/client-protocol.md, decision 2):
/// statements with bound parameters, answered with SQLite's typed rows and their columns' names,
/// over one connection kept for every request.
pub struct SqlClient {
    r: BufReader<Link>,
    /// The socket under the link: what a pipeline's first write leaves goes out on it from a
    /// second thread while this one reads the answers.
    socket: TcpStream,
    /// An exchange failed partway (a timeout, a cut link, an answer this process couldn't hold):
    /// its answer may still come, so no later request may read it as its own.
    broken: bool,
    /// How long an answer's frame may wait for room in this process's memory budget.
    deadline: Duration,
    /// Protocol version agreed during the `Hello` handshake.
    agreed: u32,
}

impl SqlClient {
    /// A SQL client of the member at `addr`, its link proving `keys`, the versions agreed.
    pub fn connect(addr: &str, keys: &Keys, deadline: Duration) -> anyhow::Result<Self> {
        Self::connect_version(addr, keys, deadline, SQL_VERSION)
    }

    /// Connects like [`Self::connect`], advertising at most `max_version` in `Hello`.
    pub fn connect_version(
        addr: &str,
        keys: &Keys,
        deadline: Duration,
        max_version: u32,
    ) -> anyhow::Result<Self> {
        let (r, socket) = open(addr, keys, deadline, SQL)?;
        let mut client = Self {
            r,
            socket,
            broken: false,
            deadline,
            agreed: 0,
        };
        let agreed = client.ask(&hello_version(max_version))?.into_agreed()?;
        client.agreed = agreed;
        Ok(client)
    }

    /// The SQL wire protocol version agreed with the server during `Hello`.
    #[must_use]
    pub fn agreed_version(&self) -> u32 {
        self.agreed
    }

    /// `statements` run in order as one transaction on the member's group's writer: each one's
    /// table; or the member's refusal (a [`Refusal`] inside the error), every statement rolled back.
    pub fn write(&mut self, statements: Vec<Statement>) -> anyhow::Result<Vec<Table>> {
        self.ask(&SqlRequest::Write(statements))?.into_tables()
    }

    /// `statement` run on the member's own state, asking no leader: its table.
    pub fn read(&mut self, statement: Statement) -> anyhow::Result<Table> {
        self.ask(&SqlRequest::Read(statement))?.into_table()
    }
}

impl SqlPipe for SqlClient {
    /// The member answers while requests still come, and may answer one before reading it whole
    /// (a frame it refuses from its length alone), then end the connection. Over a plain link,
    /// what the socket's send buffer takes at once goes from this thread and the rest from a
    /// second while this one reads the answers, so neither side waits on the other and answers
    /// sent before the member ended the connection are read, not lost with the failed write. A
    /// TLS link's session reads and writes through one state, so its pipeline goes out whole first.
    fn pipeline(&mut self, requests: &[SqlRequest]) -> anyhow::Result<Vec<SqlAnswer>> {
        ensure!(
            !self.broken,
            "an earlier request on this connection failed partway: open another"
        );
        let bytes = pipelined(requests)?;
        self.broken = true;
        let (answers, whole) = match self.r.get_ref() {
            Link::Plain(_) => self.duplex(&bytes, requests)?,
            Link::Accepted(_) | Link::Dialed(_) => {
                let link = self.r.get_mut();
                link.write_all(&bytes)?;
                link.flush()?;
                (answers(&mut self.r, requests, self.deadline)?, true)
            }
        };
        // Answered before its requests all went (the member refused one early and ended the
        // connection), the connection is left part written: no later request goes on it.
        self.broken = !whole;
        Ok(answers)
    }
}

impl SqlClient {
    /// `bytes` sent while `requests`' answers are read: what the socket takes now, from this
    /// thread; the rest, once its send buffer is full, from a second thread on the socket. The
    /// answers, and whether every byte was sent. A write that fails (the member refused a request
    /// early and ended the connection) shuts only the socket's sending side, so the answers the
    /// member sent before it ended are still read; a write's failure is the error only when they
    /// don't come and it failed before reading them did. Reading them failing shuts the socket
    /// whole, so the second thread's write ends too, its failure then the reader's doing.
    fn duplex(
        &mut self,
        bytes: &[u8],
        requests: &[SqlRequest],
    ) -> anyhow::Result<(Vec<SqlAnswer>, bool)> {
        let (sent, failed) = send_now(&self.socket, bytes)?;
        if let Some(write) = failed {
            return match answers(&mut self.r, requests, self.deadline) {
                Ok(answers) => Ok((answers, false)),
                Err(_) => Err(write.into()),
            };
        }
        let rest = bytes.get(sent..).unwrap_or_default();
        if rest.is_empty() {
            return Ok((answers(&mut self.r, requests, self.deadline)?, true));
        }
        let socket = &self.socket;
        let (r, deadline) = (&mut self.r, self.deadline);
        let write_failed = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let writer = std::thread::Builder::new()
                .name("amphora-sql-pipeline".to_owned())
                .spawn_scoped(scope, || {
                    let mut w = socket;
                    let wrote = w.write_all(rest);
                    if wrote.is_err() {
                        write_failed.store(true, Ordering::SeqCst);
                        let _ = socket.shutdown(std::net::Shutdown::Write);
                    }
                    wrote
                })?;
            let answered = answers(r, requests, deadline);
            let failed_first = answered.is_err() && write_failed.load(Ordering::SeqCst);
            if answered.is_err() {
                let _ = socket.shutdown(std::net::Shutdown::Both);
            }
            let wrote = writer
                .join()
                .map_err(|_| anyhow!("a pipeline's writer ended without finishing"))?;
            match (answered, wrote) {
                (Ok(answers), wrote) => Ok((answers, wrote.is_ok())),
                (Err(_), Err(write)) if failed_first => Err(write.into()),
                (Err(error), _) => Err(error),
            }
        })
    }
}

/// As much of `bytes` as `socket`'s send buffer takes without waiting: the bytes sent, and the
/// write's failure if one ended it (the member refused a request early and ended the connection),
/// left for the caller to report once it has read the answers sent before it.
fn send_now(socket: &TcpStream, bytes: &[u8]) -> anyhow::Result<(usize, Option<std::io::Error>)> {
    if bytes.is_empty() {
        return Ok((0, None));
    }
    socket.set_nonblocking(true)?;
    let mut w = socket;
    let mut sent = 0;
    let failed = loop {
        let Some(rest) = bytes.get(sent..).filter(|rest| !rest.is_empty()) else {
            break None;
        };
        match w.write(rest) {
            Ok(0) => break Some(std::io::Error::from(std::io::ErrorKind::WriteZero)),
            Ok(n) => sent = sent.saturating_add(n),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break None,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => break Some(e),
        }
    };
    socket.set_nonblocking(false)?;
    Ok((sent, failed))
}

/// Each of `requests`' answers read from `r`, in order.
fn answers(
    r: &mut BufReader<Link>,
    requests: &[SqlRequest],
    deadline: Duration,
) -> anyhow::Result<Vec<SqlAnswer>> {
    requests
        .iter()
        .map(|request| answer(r, request.tables(), deadline))
        .collect()
}

/// The greeting a client opens a `Q` connection with, advertising up to `newest`.
fn hello_version(newest: u32) -> SqlRequest {
    SqlRequest::Hello {
        oldest: SQL_VERSION_MIN,
        newest,
    }
}

/// `requests` as frames, in order, in one buffer that leaves in one write.
pub(crate) fn pipelined(requests: &[SqlRequest]) -> anyhow::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for request in requests {
        let at = bytes.len();
        bytes.extend_from_slice(&[0u8; 4]);
        bytes = postcard::to_extend(request, bytes)?;
        let size = bytes.len().saturating_sub(at).saturating_sub(4);
        amphora_api::bound("a SQL request", size, amphora_api::REQUEST_MAX)?;
        if let Some(head) = bytes.get_mut(at..at.saturating_add(4)) {
            head.copy_from_slice(&u32::try_from(size)?.to_le_bytes());
        }
    }
    Ok(bytes)
}

/// A `Q` connection's client ([`SqlClient`] over TCP, `daemon::LocalOwnerClient` over the local
/// socket): requests sent together and answered in the order asked, and the version 4 requests
/// built on that.
pub trait SqlPipe {
    /// `requests` sent in one write before any answer is read, then their answers in order.
    fn pipeline(&mut self, requests: &[SqlRequest]) -> anyhow::Result<Vec<SqlAnswer>>;

    /// One request's answer.
    fn ask(&mut self, request: &SqlRequest) -> anyhow::Result<SqlAnswer> {
        self.pipeline(std::slice::from_ref(request))?
            .pop()
            .ok_or_else(|| anyhow!("a request answered nothing"))
    }

    /// `sql` validated and compiled once for this connection: its id and its columns' names.
    fn prepare(&mut self, sql: &str) -> anyhow::Result<(u32, Vec<String>)> {
        self.ask(&SqlRequest::Prepare {
            sql: sql.to_owned(),
        })?
        .into_prepared()
    }

    /// Prepared statement `id` run with `params` as a read: its table.
    fn exec_read(&mut self, id: u32, params: Vec<Value>) -> anyhow::Result<Table> {
        self.ask(&SqlRequest::ExecRead { id, params })?.into_table()
    }

    /// Prepared statement `id` run with `params` as a one-statement write: its table.
    fn exec_write(&mut self, id: u32, params: Vec<Value>) -> anyhow::Result<Table> {
        self.ask(&SqlRequest::ExecWrite { id, params })?
            .into_table()
    }

    /// Prepared statements run in order as one transaction: each one's table.
    fn exec_write_tx(&mut self, ops: Vec<(u32, Vec<Value>)>) -> anyhow::Result<Vec<Table>> {
        self.ask(&SqlRequest::ExecWriteTx { ops })?.into_tables()
    }

    /// Prepared statement `id` dropped.
    fn close_prepared(&mut self, id: u32) -> anyhow::Result<()> {
        self.ask(&SqlRequest::ClosePrepared { id })?.into_closed()
    }

    /// Prepared read `id` run once per parameter list in `batch`: each item's table or refusal.
    fn exec_read_batch(
        &mut self,
        id: u32,
        batch: Vec<Vec<Value>>,
    ) -> anyhow::Result<Vec<Result<Table, Refusal>>> {
        self.ask(&SqlRequest::ExecReadBatch { id, batch })?
            .into_batch()
    }

    /// Prepared write `id` run once per parameter list in `batch` (each item its own autocommit
    /// statement): each item's table or refusal.
    fn exec_write_batch(
        &mut self,
        id: u32,
        batch: Vec<Vec<Value>>,
    ) -> anyhow::Result<Vec<Result<Table, Refusal>>> {
        self.ask(&SqlRequest::ExecWriteBatch { id, batch })?
            .into_batch()
    }
}

impl SqlAnswer {
    /// The answer's batch outcomes; its top-level refusal (a [`Refusal`] inside the error); or an
    /// error naming the answer that came instead.
    pub fn into_batch(self) -> anyhow::Result<Vec<Result<Table, Refusal>>> {
        match self {
            Self::Batch(results) => Ok(results),
            Self::Refused(refusal) => Err(refusal.into()),
            other => bail!("a batch request answered {}", other.kind()),
        }
    }
    /// The answer's tables; its refusal (a [`Refusal`] inside the error); or an error naming the
    /// answer that came instead.
    pub fn into_tables(self) -> anyhow::Result<Vec<Table>> {
        match self {
            Self::Tables(tables) => Ok(tables),
            Self::Refused(refusal) => Err(refusal.into()),
            other => bail!("a request for tables answered {}", other.kind()),
        }
    }

    /// The answer's one table, as [`Self::into_tables`].
    pub fn into_table(self) -> anyhow::Result<Table> {
        let mut tables = self.into_tables()?;
        ensure!(
            tables.len() == 1,
            "{} tables answered one statement",
            tables.len()
        );
        tables.pop().ok_or_else(|| anyhow!("no table answered"))
    }

    /// A prepared statement's id and columns, as [`Self::into_tables`].
    pub fn into_prepared(self) -> anyhow::Result<(u32, Vec<String>)> {
        match self {
            Self::Prepared { id, columns } => Ok((id, columns)),
            Self::Refused(refusal) => Err(refusal.into()),
            other => bail!("a Prepare answered {}", other.kind()),
        }
    }

    /// A closed prepared statement, as [`Self::into_tables`].
    pub fn into_closed(self) -> anyhow::Result<()> {
        match self {
            Self::Closed => Ok(()),
            Self::Refused(refusal) => Err(refusal.into()),
            other => bail!("a ClosePrepared answered {}", other.kind()),
        }
    }

    /// The version agreed, as [`Self::into_tables`].
    pub(crate) fn into_agreed(self) -> anyhow::Result<u32> {
        match self {
            Self::Agreed(version) => Ok(version),
            Self::Refused(refusal) => Err(refusal.into()),
            other => bail!("a greeting answered {}", other.kind()),
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::Agreed(_) => "Agreed",
            Self::Tables(_) => "Tables",
            Self::Refused(_) => "Refused",
            Self::Rows { .. } => "Rows",
            Self::Prepared { .. } => "Prepared",
            Self::Closed => "Closed",
            Self::Batch(_) => "Batch",
        }
    }
}

/// The answer to a request of `statements` statements, read from `r`: its last frame, the rows of
/// the frames before it put ahead of each table's own. Each frame waits for room `deadline` from
/// its first byte: its client's own connection, whose owner no end comes to.
fn answer(r: &mut impl Read, statements: usize, deadline: Duration) -> anyhow::Result<SqlAnswer> {
    let mut early: Vec<Vec<Vec<Value>>> = Vec::new();
    loop {
        let answer = match read_frame(r, amphora_api::RESULT_MAX, deadline, &memory::Ending::new())?
        {
            Some(Frame::Held(bytes, _charge, _)) => postcard::from_bytes(&bytes)?,
            // Not the member's refusal: a write's outcome is unknown here, so no `Refusal` to read
            // as rolled back.
            Some(Frame::Refused(refusal)) => {
                bail!(
                    "this process's memory budget refused the member's answer ({refusal}): its outcome is unknown here"
                )
            }
            None => bail!("the member closed the connection"),
        };
        match answer {
            SqlAnswer::Rows {
                statement,
                mut rows,
            } => {
                let statement = usize::try_from(statement)?;
                ensure!(
                    statement < statements,
                    "rows of statement {statement} answering {statements}"
                );
                if early.len() <= statement {
                    early.resize_with(statement.saturating_add(1), Vec::new);
                }
                if let Some(ahead) = early.get_mut(statement) {
                    ahead.append(&mut rows);
                }
            }
            SqlAnswer::Tables(mut tables) => {
                ensure!(
                    early.len() <= tables.len(),
                    "rows of {} statements before {} tables",
                    early.len(),
                    tables.len()
                );
                for (table, mut ahead) in tables.iter_mut().zip(early) {
                    ahead.append(&mut table.rows);
                    table.rows = ahead;
                }
                return Ok(SqlAnswer::Tables(tables));
            }
            other => return Ok(other),
        }
    }
}

/// `key=value` pairs of a status answer.
fn fields(status: &str) -> BTreeMap<String, String> {
    status
        .split_whitespace()
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

/// Every member's status and the verdict: healthy when every member answers, all name one leader
/// that is a member, each holds the configured voters and none is fenced or cut.
pub fn health(config: &Config) -> anyhow::Result<(String, bool)> {
    let keys = config.keys()?;
    // The config's voters are the cluster it wants: a spare, or a lost member removed, isn't asked.
    let mut want = config.voters.iter().map(u64::to_string).collect::<Vec<_>>();
    want.sort();
    let mut out = String::new();
    let mut leaders = BTreeSet::new();
    let mut healthy = true;
    for m in config
        .members
        .iter()
        .filter(|m| config.voters.contains(&m.node))
    {
        match Client::connect(&m.addr, &keys, config.deadline).and_then(|mut c| c.ask("status")) {
            Ok(s) => {
                let f = fields(&s);
                let mut voters: Vec<String> = f
                    .get("voters")
                    .map(|v| v.split(',').map(str::to_owned).collect())
                    .unwrap_or_default();
                voters.sort();
                let leader = f.get("leader").cloned().unwrap_or_default();
                let mut why = Vec::new();
                if voters != want {
                    why.push("voters differ from the config");
                }
                if f.get("fenced").is_none_or(|v| v != "-") {
                    why.push("fenced");
                }
                if f.get("cut").is_none_or(|v| v != "false") {
                    why.push("cut off by a drill");
                }
                if !want.contains(&leader) {
                    why.push("names no leader among the members");
                }
                leaders.insert(leader);
                healthy &= why.is_empty();
                out.push_str(&format!(
                    "member {} at {}: {s}{}{}\n",
                    m.node,
                    m.addr,
                    if why.is_empty() { "" } else { " — " },
                    why.join(", ")
                ));
            }
            Err(e) => {
                healthy = false;
                out.push_str(&format!(
                    "member {} at {}: unreachable: {e:#}\n",
                    m.node, m.addr
                ));
            }
        }
    }
    if leaders.len() > 1 {
        healthy = false;
        out.push_str(&format!(
            "members name different leaders: {}\n",
            leaders.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    out.push_str(if healthy { "healthy\n" } else { "unhealthy\n" });
    Ok((out, healthy))
}

/// One bucket a bit of a u64 of microseconds.
const BUCKETS: usize = 64;

/// Latencies in powers of two of microseconds: bounded whatever the run's length.
#[derive(Clone)]
struct Hist {
    buckets: [u64; BUCKETS],
    n: u64,
}

impl Default for Hist {
    fn default() -> Self {
        Self {
            buckets: [0; BUCKETS],
            n: 0,
        }
    }
}

impl Hist {
    fn add(&mut self, d: Duration) {
        let us = u64::try_from(d.as_micros()).unwrap_or(u64::MAX).max(1);
        let at = usize::try_from(
            u64::BITS
                .saturating_sub(us.leading_zeros())
                .saturating_sub(1),
        )
        .unwrap_or(0);
        if let Some(b) = self.buckets.get_mut(at) {
            *b = b.saturating_add(1);
        }
        self.n = self.n.saturating_add(1);
    }

    fn merge(&mut self, o: &Self) {
        for (a, b) in self.buckets.iter_mut().zip(o.buckets.iter()) {
            *a = a.saturating_add(*b);
        }
        self.n = self.n.saturating_add(o.n);
    }

    /// The bucket's upper bound (µs) at or below which `per_mille` of the samples fall.
    fn at(&self, per_mille: u64) -> u64 {
        let want = self.n.saturating_mul(per_mille).div_ceil(1000).max(1);
        let mut seen = 0u64;
        for (i, b) in self.buckets.iter().enumerate() {
            seen = seen.saturating_add(*b);
            if seen >= want {
                return 1u64
                    .checked_shl(u32::try_from(i).unwrap_or(63).saturating_add(1))
                    .unwrap_or(u64::MAX);
            }
        }
        0
    }
}

fn run_name(run: &str) -> anyhow::Result<&str> {
    ensure!(
        !run.is_empty()
            && run
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
        "--run takes letters, digits, - and _"
    );
    Ok(run)
}

/// Bounded decorrelated-jitter backoff (`hyper_timing::backoff::decorrelated_jitter`, Marc Brooker,
/// AWS Architecture Blog, "Exponential Backoff And Jitter", 2015), capped strictly to the caller's
/// remaining deadline.
///
/// Derived bounds (`CLAUDE.md` §5):
/// - `base = deadline / 100` clamped to `[1ms, deadline]`: gives ~100 retry/poll intervals inside
///   one request deadline without spin-looping.
/// - `cap = deadline / 5` clamped to `[base, deadline]`: bounds maximum wait to one-fifth of the
///   request deadline while staying uniformly spread across `[base, cap]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DrillBackoff {
    base: Duration,
    cap: Duration,
    prev: Duration,
}

impl DrillBackoff {
    fn new(deadline: Duration) -> Self {
        let base = deadline
            .checked_div(100)
            .unwrap_or(Duration::ZERO)
            .max(Duration::from_millis(1))
            .min(deadline);
        let cap = deadline
            .checked_div(5)
            .unwrap_or(Duration::ZERO)
            .max(base)
            .min(deadline);
        Self {
            base,
            cap,
            prev: base,
        }
    }

    fn reset(&mut self) {
        self.prev = self.base;
    }

    fn next_pause(&mut self, until: Instant, now: Instant, random: u64) -> Duration {
        let step =
            hyper_timing::backoff::decorrelated_jitter(self.base, self.prev, self.cap, random);
        self.prev = step;
        until.saturating_duration_since(now).min(step)
    }

    fn pause_until(&mut self, until: Instant) {
        let pause = self.next_pause(until, Instant::now(), rand_u64());
        if !pause.is_zero() {
            std::thread::park_timeout(pause);
        }
    }
}

/// Coordinates rotating peer failover with full-sweep backoff so single-peer failover is
/// immediate while cluster-wide outages back off between full sweeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SweepBackoff {
    peers: usize,
    failures: usize,
    backoff: DrillBackoff,
}

impl SweepBackoff {
    fn new(peers: usize, deadline: Duration) -> Self {
        Self {
            peers: peers.max(1),
            failures: 0,
            backoff: DrillBackoff::new(deadline),
        }
    }

    fn on_success(&mut self) {
        self.failures = 0;
        self.backoff.reset();
    }

    fn on_failure(&mut self, until: Instant, now: Instant, random: u64) -> Option<Duration> {
        self.failures = self.failures.saturating_add(1);
        if self.failures >= self.peers {
            self.failures = 0;
            Some(self.backoff.next_pause(until, now, random))
        } else {
            None
        }
    }

    fn pause_on_failure(&mut self, until: Instant) {
        if let Some(pause) = self.on_failure(until, Instant::now(), rand_u64())
            && !pause.is_zero()
        {
            std::thread::park_timeout(pause);
        }
    }
}

const TABLE: &str = "CREATE TABLE IF NOT EXISTS drill (run TEXT NOT NULL, writer INTEGER NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (run, writer, seq))";

/// A drill's load (AC-T1.13.5): `writers` closed-loop writers for `seconds`, each writing its
/// sequence 1, 2, 3, … one outstanding at a time, through the members in turn when one refuses.
/// A refused or unanswered write is sent again unchanged (`INSERT OR IGNORE`, the same key), so
/// every number up to a writer's last acknowledged one was acknowledged: the ledger keeps each
/// writer's last, and [`check`] counts them on every member. Returns the run's summary line.
pub fn load(
    config: &Config,
    run: &str,
    writers: u64,
    seconds: Duration,
    ledger: &Path,
) -> anyhow::Result<String> {
    let run = run_name(run)?.to_owned();
    ensure!(writers > 0, "--writers takes at least 1");
    let keys = Arc::new(config.keys()?);
    let addrs: Arc<Vec<String>> = Arc::new(config.members.iter().map(|m| m.addr.clone()).collect());
    let made = after(config.deadline)?;
    let mut table_made = false;
    let mut table_backoff = DrillBackoff::new(config.deadline);
    while !table_made && Instant::now() < made {
        for a in addrs.iter() {
            if Client::connect(a, &keys, config.deadline)
                .and_then(|mut c| c.ask(&format!("exec {TABLE}")))
                .is_ok()
            {
                table_made = true;
                break;
            }
            if Instant::now() >= made {
                break;
            }
        }
        if !table_made {
            table_backoff.pause_until(made);
        }
    }
    ensure!(
        table_made,
        "no member made the drill's table within deadline_ms"
    );
    let start = Instant::now();
    let end = start
        .checked_add(seconds)
        .ok_or_else(|| anyhow!("--seconds past the clock's range"))?;
    let retries = Arc::new(AtomicU64::new(0));
    let mut threads = Vec::new();
    for w in 1..=writers {
        let (keys, addrs, retries, run, deadline) = (
            Arc::clone(&keys),
            Arc::clone(&addrs),
            Arc::clone(&retries),
            run.clone(),
            config.deadline,
        );
        threads.push(std::thread::Builder::new().name(format!("drill-writer-{w}")).spawn(move || {
            let n = addrs.len().max(1);
            let mut via = usize::try_from(w).unwrap_or(0).checked_rem(n).unwrap_or(0);
            let (mut seq, mut acked, mut hist) = (1u64, 0u64, Hist::default());
            let mut conn: Option<Client> = None;
            let mut sweep = SweepBackoff::new(n, deadline);
            while Instant::now() < end {
                if conn.is_none() {
                    conn = addrs.get(via).and_then(|a| Client::connect(a, &keys, deadline).ok());
                }
                let Some(c) = conn.as_mut() else {
                    via = via.saturating_add(1).checked_rem(n).unwrap_or(0);
                    retries.fetch_add(1, Ordering::Relaxed);
                    sweep.pause_on_failure(end);
                    continue;
                };
                let t = Instant::now();
                match c.ask(&format!("exec INSERT OR IGNORE INTO drill (run, writer, seq) VALUES ('{run}', {w}, {seq})")) {
                    Ok(_) => {
                        hist.add(t.elapsed());
                        acked = seq;
                        seq = seq.saturating_add(1);
                        sweep.on_success();
                    }
                    Err(_) => {
                        conn = None;
                        retries.fetch_add(1, Ordering::Relaxed);
                        // Sent again where the leader is: the next member asked for it (the
                        // `leader` request, answered once the group has one, woken by the
                        // election), as the bench's client finds it; that member itself when it
                        // can't say.
                        via = via.saturating_add(1).checked_rem(n).unwrap_or(0);
                        let named = addrs
                            .get(via)
                            .and_then(|a| Client::connect(a, &keys, deadline).ok())
                            .and_then(|mut c| c.leader(deadline).ok())
                            .and_then(|(_, at)| addrs.iter().position(|a| *a == at));
                        if let Some(at) = named {
                            via = at;
                        }
                        sweep.pause_on_failure(end);
                    }
                }
            }
            (w, acked, hist)
        })?);
    }
    let (mut lines, mut total, mut hist) = (String::new(), 0u64, Hist::default());
    for t in threads {
        let (w, acked, h) = t.join().map_err(|_| anyhow!("a writer thread failed"))?;
        lines.push_str(&format!("{run} {w} {acked}\n"));
        total = total.saturating_add(acked);
        hist.merge(&h);
    }
    std::fs::write(ledger, &lines).with_context(|| format!("writing {}", ledger.display()))?;
    let secs = start.elapsed().as_secs_f64();
    let rate = if secs > 0.0 { total as f64 / secs } else { 0.0 };
    Ok(format!(
        "run {run}: {total} writes acknowledged by {writers} writers in {secs:.1} s ({rate:.0}/s), {} refused or unanswered and sent again; latency p50 <= {} us, p99 <= {} us, p99.9 <= {} us\n",
        retries.load(Ordering::Relaxed),
        hist.at(500),
        hist.at(990),
        hist.at(999)
    ))
}

/// A drill's loss count (AC-T1.13.5): on every member, each ledger writer's acknowledged writes
/// counted from the member's own copy, asked again until it holds them all or `catch_up` passes.
/// Lost is what a member still lacks then; the verdict holds when every member answered and none
/// lacks any.
pub fn check(config: &Config, ledger: &Path, catch_up: Duration) -> anyhow::Result<(String, bool)> {
    let keys = config.keys()?;
    let text =
        std::fs::read_to_string(ledger).with_context(|| format!("reading {}", ledger.display()))?;
    let mut rows = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let mut it = line.split_whitespace();
        let (Some(run), Some(w), Some(acked), None) = (it.next(), it.next(), it.next(), it.next())
        else {
            bail!("ledger line {line:?}: not RUN WRITER ACKED")
        };
        rows.push((
            run_name(run)?.to_owned(),
            w.parse::<u64>()?,
            acked.parse::<u64>()?,
        ));
    }
    let acked: u64 = rows.iter().map(|r| r.2).fold(0u64, u64::saturating_add);
    let until = Instant::now()
        .checked_add(catch_up)
        .ok_or_else(|| anyhow!("--catch-up-s past the clock's range"))?;
    let (mut out, mut ok) = (String::new(), true);
    // Counted on the voters the config names, as health asks them: a lost member removed isn't.
    for m in config
        .members
        .iter()
        .filter(|m| config.voters.contains(&m.node))
    {
        let mut lost = 0u64;
        let mut failed = None;
        let mut client = None;
        let mut transport_backoff = DrillBackoff::new(config.deadline);
        let mut poll_backoff = DrillBackoff::new(config.deadline);
        for (run, w, want) in &rows {
            let mut have = 0u64;
            poll_backoff.reset();
            loop {
                let mut rpc_err = false;
                if client.is_none() {
                    match Client::connect(&m.addr, &keys, config.deadline) {
                        Ok(c) => client = Some(c),
                        Err(e) => {
                            failed = Some(format!("{e:#}"));
                            rpc_err = true;
                        }
                    }
                }
                if let Some(c) = client.as_mut() {
                    match c.ask(&format!("count SELECT count(*) FROM drill WHERE run = '{run}' AND writer = {w} AND seq <= {want}")) {
                        Ok(n) => {
                            have = n.parse().unwrap_or(0);
                            transport_backoff.reset();
                        }
                        Err(e) => {
                            failed = Some(format!("{e:#}"));
                            client = None;
                            rpc_err = true;
                        }
                    }
                }
                if have >= *want || Instant::now() >= until {
                    break;
                }
                if rpc_err {
                    transport_backoff.pause_until(until);
                } else {
                    poll_backoff.pause_until(until);
                }
            }
            lost = lost.saturating_add(want.saturating_sub(have));
        }
        let answered = client.is_some();
        ok &= answered && lost == 0;
        match (answered, failed) {
            (false, Some(e)) => out.push_str(&format!("member {}: unreachable: {e}\n", m.node)),
            (false, None) => out.push_str(&format!("member {}: unreachable\n", m.node)),
            _ => out.push_str(&format!(
                "member {}: {acked} acknowledged, {lost} lost\n",
                m.node
            )),
        }
    }
    out.push_str(&format!(
        "{}: {acked} acknowledged writes in {}\n",
        if ok { "nothing lost" } else { "FAILED" },
        ledger.display()
    ));
    Ok((out, ok))
}

#[cfg(feature = "cli")]
pub const USAGE: &str = "usage: amphora serve CONFIG
       amphora health CONFIG
       amphora ask CONFIG NODE REQUEST...
       amphora member CONFIG add|promote|demote|remove NODE
       amphora member CONFIG replace ADD REMOVE
       amphora drill load CONFIG --run NAME --writers N --seconds S --ledger FILE
       amphora drill check CONFIG --ledger FILE --catch-up-s S
";

/// Sends a membership request to each voter in turn until the leader executes it.
#[cfg(feature = "cli")]
fn send_member_request(config: &str, request: &str) -> anyhow::Result<(String, bool)> {
    let c = Config::load(Path::new(config))?;
    let keys = c.keys()?;
    let mut refused = Vec::new();
    for m in c.members.iter().filter(|m| c.voters.contains(&m.node)) {
        match Client::connect(&m.addr, &keys, c.deadline).and_then(|mut k| k.ask(request)) {
            Ok(answer) => return Ok((format!("{answer}\n"), true)),
            Err(e) => refused.push(format!("member {}: {e:#}", m.node)),
        }
    }
    bail!("no voter made the change: {}", refused.join("; "))
}

/// The reply to `serve`, `health`, `ask` and `drill`: `None` for any other first argument.
#[cfg(feature = "cli")]
pub fn command(args: &[String], ready: impl FnOnce(&str)) -> Option<crate::Reply> {
    let reply = |r: anyhow::Result<(String, bool)>| match r {
        Ok((text, true)) => crate::Reply {
            text,
            to_stderr: false,
            status: 0,
        },
        Ok((text, false)) => crate::Reply {
            text,
            to_stderr: false,
            status: 1,
        },
        Err(e) => crate::Reply {
            text: format!("amphora: {e:#}\n"),
            to_stderr: true,
            status: 2,
        },
    };
    let flag = |rest: &[String], name: &str| -> anyhow::Result<String> {
        let at = rest
            .iter()
            .position(|a| a == name)
            .ok_or_else(|| anyhow!("{name} is required\n{USAGE}"))?;
        rest.get(at.saturating_add(1))
            .cloned()
            .ok_or_else(|| anyhow!("{name} takes a value"))
    };
    let secs = |v: String| -> anyhow::Result<Duration> {
        Duration::try_from_secs_f64(v.parse::<f64>()?).map_err(|e| anyhow!("{v}: {e}"))
    };
    let (first, rest) = args.split_first()?;
    Some(match (first.as_str(), rest) {
        ("serve", [config]) => reply(
            Config::load(Path::new(config))
                .and_then(|c| serve_process(&c, ready))
                .map(|()| (String::new(), true)),
        ),
        ("health", [config]) => reply(Config::load(Path::new(config)).and_then(|c| health(&c))),
        ("ask", [config, node, request @ ..]) if !request.is_empty() => reply((|| {
            let c = Config::load(Path::new(config))?;
            let m = c.member(node.parse()?)?;
            let mut k = Client::connect(&m.addr, &c.keys()?, c.deadline)?;
            let answer = match request {
                [what, wait] if what == "leader" => {
                    let (id, addr) = k.leader(Duration::from_millis(wait.parse()?))?;
                    format!("leader={id} addr={addr}")
                }
                _ => k.ask(&request.join(" "))?,
            };
            Ok((format!("{answer}\n"), true))
        })()),
        // The change goes to each voter in turn until one, the leader, makes it: a follower
        // refuses it, and a lost member doesn't answer, so a stale idea of the leader costs nothing.
        ("member", [config, what, node]) if what != "replace" => reply(send_member_request(
            config,
            &format!("member {what} {node}"),
        )),
        ("member", [config, what, add, remove]) if what == "replace" => reply(send_member_request(
            config,
            &format!("member replace {add} {remove}"),
        )),
        ("drill", [what, config, flags @ ..]) if what == "load" => reply((|| {
            let c = Config::load(Path::new(config))?;
            let text = load(
                &c,
                &flag(flags, "--run")?,
                flag(flags, "--writers")?.parse()?,
                secs(flag(flags, "--seconds")?)?,
                Path::new(&flag(flags, "--ledger")?),
            )?;
            Ok((text, true))
        })()),
        ("drill", [what, config, flags @ ..]) if what == "check" => reply((|| {
            let c = Config::load(Path::new(config))?;
            check(
                &c,
                Path::new(&flag(flags, "--ledger")?),
                secs(flag(flags, "--catch-up-s")?)?,
            )
        })()),
        ("serve" | "health" | "ask" | "member" | "drill", _) => crate::Reply {
            text: USAGE.to_owned(),
            to_stderr: true,
            status: 2,
        },
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// V2 P1 #5 (CLAUDE.md §2): an `ExecWriteTx` of a few bytes an op naming one prepared
    /// statement of 600 KiB 100 times would copy 60 MB of SQL. Expect it refused `TooLarge` by
    /// the bound a request sent whole meets (`REQUEST_MAX`), and 10 such ops (6 MB) resolved to
    /// 10 statements of that SQL.
    #[test]
    fn resolving_prepared_ids_copies_no_more_sql_than_a_request_holds() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let mut prepared = PreparedSql::default();
        let sql = format!("SELECT '{}'", "x".repeat(600 << 10));
        let id = prepared.hold(&budget, sql.clone()).unwrap();
        let ops = |n: usize| SqlRequest::ExecWriteTx {
            ops: (0..n).map(|_| (id, Vec::new())).collect(),
        };
        assert!(matches!(
            prepared.resolve(ops(100)),
            Err(Refusal::TooLarge { .. })
        ));
        let Ok(SqlRequest::Write(statements)) = prepared.resolve(ops(10)) else {
            panic!("10 ops resolved to no write");
        };
        assert_eq!(statements.len(), 10);
        assert!(statements.iter().all(|statement| statement.sql == sql));
    }

    const GOOD: &str = "node = 2\nmembers = 1@a:7401, 2@b:7401,3@c:7401 # three machines\ndata = /d\nclass = persisted\nsecret_file = /s\ndeadline_ms = 5000\n";

    #[test]
    fn t_t1_13_1_config_reads_every_key_and_refuses_what_it_doesnt_know() {
        let c = Config::parse(GOOD).unwrap();
        assert_eq!(
            c.voters,
            BTreeSet::from([1, 2, 3]),
            "every member votes by default"
        );
        let spare = Config::parse(&format!("{GOOD}voters = 1,2\n")).unwrap();
        assert_eq!(spare.voters, BTreeSet::from([1, 2]));
        assert_eq!(
            (c.node, c.members.len(), c.drills, c.deadline),
            (2, 3, false, Duration::from_millis(5000))
        );
        assert_eq!(
            c.members[1],
            Member {
                node: 2,
                addr: "b:7401".into()
            }
        );
        for (text, why) in [
            (GOOD.replace("node = 2", "node = 4"), "isn't among"),
            (format!("{GOOD}colour = red\n"), "unknown key"),
            (format!("{GOOD}node = 1\n"), "twice"),
            (GOOD.replace("deadline_ms = 5000\n", ""), "no deadline_ms"),
            (GOOD.replace("3@c:7401", "2@c:7401"), "twice"),
            (GOOD.replace("3@c:7401", "3@c"), "ID@HOST:PORT"),
            (GOOD.replace("persisted", "replicated"), "no spanning"),
            (format!("{GOOD}drills = maybe\n"), "on or off"),
            (format!("{GOOD}voters = 1,4\n"), "isn't among the members"),
            (format!("{GOOD}voters = 1,x\n"), "voters: x"),
            (format!("{GOOD}cert_file = /c\n"), "go together"),
            (
                format!("{GOOD}cert_file = /c\nkey_file = /k\n"),
                "go together",
            ),
        ] {
            let e = format!("{:#}", Config::parse(&text).err().unwrap());
            assert!(e.contains(why), "{e} lacks {why}");
        }
        assert!(
            Config::parse(&format!("{GOOD}drills = on\n"))
                .unwrap()
                .drills
        );
        assert_eq!(c.tls, None, "no TLS files: the links unencrypted");
        let tls = Config::parse(&format!(
            "{GOOD}cert_file = /c\nkey_file = /k\nroots_file = /r\n"
        ))
        .unwrap();
        assert_eq!(
            tls.tls,
            Some(TlsFiles {
                cert: "/c".into(),
                key: "/k".into(),
                roots: "/r".into()
            })
        );
    }

    /// CP-T1.13: a config's TLS files are read when its keys are made: a file that isn't there
    /// refuses them, so a member never starts with TLS named and the links bare.
    #[test]
    fn cp_t1_13_keys_read_the_tls_files_or_refuse() {
        let dir = tempfile::tempdir().unwrap();
        let secret = dir.path().join("secret");
        std::fs::write(&secret, "0123456789abcdef0123456789abcdef-test-secret\n").unwrap();
        let text = GOOD.replace("/s", secret.to_str().unwrap());
        assert!(Config::parse(&text).unwrap().keys().unwrap().tls.is_none());
        let missing = dir.path().join("missing.pem");
        let named = Config::parse(&format!(
            "{text}cert_file = {0}\nkey_file = {0}\nroots_file = {0}\n",
            missing.display()
        ))
        .unwrap();
        let e = format!("{:#}", named.keys().err().unwrap());
        assert!(e.contains("missing.pem"), "{e}");
    }

    #[test]
    fn t_t1_13_1_histogram_bounds_hold_whatever_the_samples() {
        let mut h = Hist::default();
        for us in [1u64, 3, 900, 1000, 70_000] {
            h.add(Duration::from_micros(us));
        }
        assert_eq!(h.n, 5);
        assert_eq!(h.at(500), 1024);
        assert_eq!(h.at(999), 131_072);
        assert_eq!(Hist::default().at(500), 0);
    }

    fn statement(sql: &str, params: Vec<Value>) -> Statement {
        Statement {
            sql: sql.to_owned(),
            params,
        }
    }

    fn sql_until() -> Instant {
        Instant::now() + Duration::from_secs(30)
    }

    /// Lane perf-A19 (AUDIT 2026-11-23 §1, MB.1): a request's frame waits for room until its
    /// deadline, never refused at once. Do: with the memory budget's whole limit held by another
    /// charge, read a frame whose deadline is an hour off on another thread; once it waits, give
    /// that charge back. Expect: the frame held with its bytes as sent and charged their length,
    /// and nothing held once it drops.
    #[test]
    fn a19_a_requests_frame_waits_for_room_until_its_deadline() {
        use crate::memory::tests::{BUDGET, Fed, budget};
        let fed = Fed::new(Some(1 << 20), Some(0));
        let (budget, _unset) = budget(&fed);
        let other = budget.take(Use::Queues, 1 << 20).unwrap();
        let mut sent = Vec::new();
        write_frame(&mut sent, b"hello").unwrap();
        let on_reader = Arc::clone(&budget);
        let reader = std::thread::spawn(move || {
            BUDGET.with(|slot| *slot.borrow_mut() = Some(on_reader));
            match read_frame(
                &mut sent.as_slice(),
                amphora_api::REQUEST_MAX,
                Duration::from_secs(3600),
                &memory::Ending::new(),
            ) {
                Ok(Some(Frame::Held(bytes, charge, _))) => Some((bytes, charge.bytes())),
                _ => None,
            }
        });
        while budget.waiting() == 0 && !reader.is_finished() {
            std::thread::yield_now();
        }
        drop(other);
        assert_eq!(reader.join().unwrap(), Some((b"hello".to_vec(), 5)));
        assert_eq!(budget.held(Use::Queues), 0);
    }

    /// A member of one over `dir`, as `serve` opens it, its drills on.
    fn member_of_one(dir: &Path, deadline: Duration) -> Arc<Shared> {
        let replica = ReplicaConfig {
            node_id: 1,
            voters: vec![1],
            learners: Vec::new(),
            bootstrap: None,
        };
        let db = Database::open_replicated_with(
            &dir.join("state.db"),
            &dir.join("raft.log"),
            replica,
            Durability::Persisted,
            sql_until(),
        )
        .unwrap();
        let lifecycle = Arc::new(Lifecycle::new());
        lifecycle.mark_ready();
        Arc::new(Shared {
            node: 1,
            ids: BTreeSet::from([1]),
            db,
            cut: Arc::new(AtomicBool::new(false)),
            deadline,
            keys: Keys {
                secret: vec![7; 32],
                tls: None,
            },
            drills: true,
            log: dir.join("raft.log"),
            addrs: BTreeMap::new(),
            next_link_id: AtomicU64::new(1),
            links: Mutex::new(BTreeMap::new()),
            secret_refusals: SecretRefusals::default(),
            lifecycle,
        })
    }

    /// Do: dial a member three times with another cluster's secret, as a node started with a `secret`
    /// file of its own does. Expect: each refused, and the member's log to name the cause at the first
    /// and the second, not the third: a peer that dials for ever costs a line each time the count doubles.
    #[test]
    fn a_peer_with_another_secret_is_refused_and_the_log_says_why() {
        #[derive(Clone, Default)]
        struct Lines(Arc<Mutex<Vec<u8>>>);
        impl Write for Lines {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().write(bytes)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let shared = member_of_one(dir.path(), crate::transport::HANG);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let lines = Lines::default();
        let sink = lines.clone();
        let log = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish();
        let told = || {
            let lines = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
            lines.matches("cluster_secret_refused").count()
        };
        tracing::subscriber::with_default(log, || {
            for (dials, want) in [(1, 1), (2, 2), (3, 2)] {
                let addr = addr.clone();
                let stranger = std::thread::spawn(move || {
                    let keys = Keys::plain(vec![9; 32]);
                    let _ = open(&addr, &keys, crate::transport::HANG, RECORDS);
                });
                let (dialed, _) = listener.accept().unwrap();
                assert!(connection(&shared, dialed).is_err());
                stranger.join().unwrap();
                assert_eq!(told(), want, "after {dials} dials");
            }
        });
    }

    /// What `waits` ("a frame": a `Q` request's; "its values": decoded, its frame held; "a call" on the
    /// member's replica) does on a member of one while another use holds all but `room` bytes of the
    /// budget it waits for: its log's disk is cut and the next write fences its owner; it is refused
    /// `Fenced` (the request's answer `Refused` with it), none waiting and nothing held after.
    fn hears_its_replicas_end(waits: &'static str, room: u64) {
        use crate::memory::tests::{BUDGET, Fed};
        const LIMIT: u64 = 1 << 20;
        let dir = tempfile::tempdir().unwrap();
        let shared = member_of_one(dir.path(), crate::transport::HANG);
        shared
            .db
            .call(sql_until(), crate::database::AnswerMax::fixed(), |c| {
                c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY)")?;
                Ok(())
            })
            .unwrap();
        let budget = memory::Budget::new(Box::new(Fed::new(Some(LIMIT), Some(0))));
        let began = Instant::now();
        // Its deadline past the member's own, so that the member's answer is what it reads.
        let far = crate::transport::HANG * 2;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let served = {
            let (shared, on_served) = (Arc::clone(&shared), Arc::clone(&budget));
            std::thread::spawn(move || {
                BUDGET.with(|slot| *slot.borrow_mut() = Some(on_served));
                let (s, _) = listener.accept().unwrap();
                connection(&shared, s)
            })
        };
        let mut client = SqlClient::connect(&addr, &shared.keys, far).unwrap();
        let other = budget.take(Use::Images, LIMIT - room).unwrap();
        let on_request = Arc::clone(&budget);
        let called = Arc::clone(&shared);
        let asked = std::thread::spawn(move || -> anyhow::Result<()> {
            if waits == "a call" {
                BUDGET.with(|slot| *slot.borrow_mut() = Some(on_request));
                let until = after(crate::transport::HANG)?;
                called
                    .db
                    .call(until, crate::database::AnswerMax::fixed(), |c| {
                        c.execute_batch("INSERT INTO t VALUES (1)")?;
                        Ok(())
                    })?;
            } else {
                let nulls = vec![Value::Null; amphora_api::TX_MAX];
                client.read(statement("SELECT 1", nulls))?;
            }
            Ok(())
        });
        while budget.waiting() == 0 {
            assert!(!asked.is_finished(), "{waits}: answered");
            assert!(began.elapsed() < crate::transport::HANG, "{waits}: a hang");
            std::thread::yield_now();
        }
        Database::set_log_disk(&shared.log, LogDisk::Cut).unwrap();
        let fenced = shared
            .db
            .call(sql_until(), crate::database::AnswerMax::fixed(), |c| {
                c.execute_batch("INSERT INTO t VALUES (2)")?;
                Ok(())
            });
        assert!(fenced.is_err(), "{waits}: a write on a cut disk");
        while !asked.is_finished() {
            assert!(began.elapsed() < far, "{waits}: a hang");
            std::thread::yield_now();
        }
        let refused = asked.join().unwrap().unwrap_err();
        assert!(
            matches!(refused.downcast_ref::<Refusal>(), Some(Refusal::Fenced(_))),
            "{waits}: {refused:#} after {:?}",
            began.elapsed()
        );
        assert_eq!(budget.waiting(), 0, "{waits}");
        drop(other);
        drop(shared);
        let _ = served;
        assert_eq!(budget.held(Use::Queues), 0, "{waits}");
    }

    /// MB.1 (T-MB.1.7, lane perf-A28): a `Q` request's frame that waits for the memory budget's room
    /// hears its replica end. Do: [`hears_its_replicas_end`]'s frame. Expect: its refusal.
    #[test]
    fn a28_a_frame_waiting_for_room_hears_its_replicas_end_holding_nothing() {
        hears_its_replicas_end("a frame", 0);
    }

    /// MB.1 (T-MB.1.7, lane perf-A28): a request's decoded values that wait for room hear it too.
    #[test]
    fn a28_a_requests_values_waiting_for_room_hear_its_replicas_end_holding_nothing() {
        hears_its_replicas_end("its values", 8 << 10);
    }

    /// MB.1 (T-MB.1.7, lane perf-A28): a call on the replica that waits for room hears it too.
    #[test]
    fn a28_a_call_waiting_for_room_hears_its_replicas_end_holding_nothing() {
        hears_its_replicas_end("a call", 0);
    }

    /// CP-T1.13, AC-T1.2.3 (decision 2's bounds): do decode a `Q` request with one parameter past
    /// the API's transaction bound, as a write and as a read; expect both refused while decoding,
    /// as a `C` connection's are, and the same request at the bound decoded and its memory charged.
    #[test]
    fn cp_t1_13_a_sql_request_past_the_parameter_bound_is_refused_while_decoding() {
        let nulls = |n| vec![Value::Null; n];
        for request in [
            SqlRequest::Write(vec![statement("SELECT 1", nulls(amphora_api::TX_MAX + 1))]),
            SqlRequest::Read(statement("SELECT 1", nulls(amphora_api::TX_MAX + 1))),
            SqlRequest::Write(vec![statement("SELECT 1", vec![]); amphora_api::TX_MAX + 1]),
        ] {
            let bytes = postcard::to_allocvec(&request).unwrap();
            assert!(
                postcard::from_bytes::<SqlRequest>(&bytes).is_err(),
                "decoded {} bytes past the bound",
                bytes.len()
            );
        }
        let at = SqlRequest::Read(statement("SELECT 1", nulls(amphora_api::TX_MAX)));
        let decoded: SqlRequest =
            postcard::from_bytes(&postcard::to_allocvec(&at).unwrap()).unwrap();
        let charged = request_charge(&decoded, sql_until(), &memory::Ending::new()).unwrap();
        assert!(
            charged.bytes()
                >= u64::try_from(amphora_api::TX_MAX * std::mem::size_of::<Value>()).unwrap(),
            "charged {} for {} decoded values",
            charged.bytes(),
            amphora_api::TX_MAX
        );
    }

    /// CP-T1.13, AC-T1.2.3: do read a row of two values, each one byte past half the API's result
    /// bound (its request within the request bound); expect the read refused TooLarge (not
    /// Invalid), and a write whose answer passes the bound refused TooLarge with its insert rolled
    /// back: the answer is held inside the write's transaction.
    #[test]
    fn cp_t1_13_a_sql_answer_past_the_result_bound_is_refused_too_large_and_its_write_rolled_back()
    {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("q.db"), sql_until()).unwrap();
        db.call(
            sql_until(),
            crate::database::AnswerMax::bytes(amphora_api::RESULT_MAX),
            |c| {
                answered(
                    c,
                    vec![statement("CREATE TABLE t (id INTEGER PRIMARY KEY)", vec![])],
                    Spill::None,
                )
            },
        )
        .unwrap();
        let half = || Value::Blob(vec![0; amphora_api::RESULT_MAX / 2 + 1]);
        let read = db.query_local(sql_until(), move |c| {
            answered(
                c,
                vec![statement("SELECT ?1, ?1", vec![half()])],
                Spill::None,
            )
        });
        assert!(
            matches!(read, Err(Refusal::TooLarge { .. })),
            "{:?}",
            read.map(|e| e.len())
        );
        let write = db.call(
            sql_until(),
            crate::database::AnswerMax::bytes(amphora_api::RESULT_MAX),
            move |c| {
                answered(
                    c,
                    vec![
                        statement("INSERT INTO t VALUES (1)", vec![]),
                        statement("SELECT ?1, ?1", vec![half()]),
                    ],
                    Spill::None,
                )
            },
        );
        assert!(
            matches!(write, Err(Refusal::TooLarge { .. })),
            "{:?}",
            write.map(|e| e.len())
        );
        let count = db
            .query_local(sql_until(), |c| {
                answered(
                    c,
                    vec![statement("SELECT count(*) FROM t", vec![])],
                    Spill::None,
                )
            })
            .unwrap();
        let [count] = count.as_slice() else {
            panic!("{} frames", count.len());
        };
        let SqlAnswer::Tables(tables) = postcard::from_bytes::<SqlAnswer>(&count.bytes).unwrap()
        else {
            panic!("not tables");
        };
        assert_eq!(
            tables[0].rows,
            vec![vec![Value::Integer(0)]],
            "the refused write's insert stayed"
        );
    }

    /// CP-T1.13, AC-T1.2.3: do ask a member that takes a request and never answers it, past the
    /// client's deadline; expect that request to fail and the next on the same connection refused
    /// before it is sent, so no later request reads the late answer as its own.
    #[test]
    fn cp_t1_13_a_sql_connection_is_not_reused_after_a_request_times_out() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (done, wait) = mpsc::channel::<()>();
        let member = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut kind = [0u8; 1];
            s.read_exact(&mut kind).unwrap();
            s.write_all(&[0u8; NONCE]).unwrap();
            let mut tag = [0u8; TAG];
            s.read_exact(&mut tag).unwrap();
            let Some(Frame::Held(hello, ..)) = read_frame(
                &mut s,
                amphora_api::REQUEST_MAX,
                Duration::from_secs(30),
                &memory::Ending::new(),
            )
            .unwrap() else {
                panic!("no greeting");
            };
            assert!(matches!(
                postcard::from_bytes::<SqlRequest>(&hello).unwrap(),
                SqlRequest::Hello { .. }
            ));
            write_frame(
                &mut s,
                &postcard::to_allocvec(&SqlAnswer::Agreed(SQL_VERSION)).unwrap(),
            )
            .unwrap();
            assert!(
                read_frame(
                    &mut s,
                    amphora_api::REQUEST_MAX,
                    Duration::from_secs(30),
                    &memory::Ending::new(),
                )
                .unwrap()
                .is_some(),
                "the request"
            );
            wait.recv().unwrap();
            matches!(
                read_frame(
                    &mut s,
                    amphora_api::REQUEST_MAX,
                    Duration::from_secs(30),
                    &memory::Ending::new(),
                ),
                Ok(None)
            )
        });
        let keys = Keys {
            secret: vec![7; 32],
            tls: None,
        };
        let mut client = SqlClient::connect(&addr, &keys, Duration::from_millis(200)).unwrap();
        assert!(
            client.read(statement("SELECT 1", vec![])).is_err(),
            "an unanswered request"
        );
        let again = client.read(statement("SELECT 1", vec![])).unwrap_err();
        assert!(format!("{again:#}").contains("failed partway"), "{again:#}");
        drop(client);
        done.send(()).unwrap();
        assert!(
            member.join().unwrap(),
            "a second request reached the member"
        );
    }
    const MIB: usize = 1 << 20;

    /// A database of `rows` rows `(id, v)`, each `v` a blob of a MiB but the last, of `last` bytes.
    fn blobs(dir: &Path, rows: i64, last: usize) -> Database {
        let db = Database::open(&dir.join("q.db"), sql_until()).unwrap();
        db.call(sql_until(), crate::database::AnswerMax::fixed(), move |c| {
            c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")?;
            for id in 1..=rows {
                let size = if id == rows { last } else { MIB };
                c.execute(
                    "INSERT INTO t VALUES (?1, ?2)",
                    [Value::Integer(id), Value::Blob(vec![7; size])],
                )?;
            }
            Ok(())
        })
        .unwrap();
        db
    }

    /// A served link and its client's socket, as a `Q` connection's past its proof.
    fn link() -> (Arc<Answering>, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (served, _) = listener.accept().unwrap();
        let answering = Arc::new(Answering {
            socket: served.try_clone().unwrap(),
            link: Mutex::new(BufReader::new(Link::Plain(served))),
            timed: AtomicBool::new(false),
        });
        (answering, client)
    }

    /// A read at version 2 on `answering`, its last frame written as a connection writes it.
    fn serve_read(db: &Database, answering: &Arc<Answering>, until: Instant, sql: &str) {
        let spill = Spill::Sent(Arc::clone(answering), until);
        let read = statement(sql, vec![]);
        let frames = db
            .query_local(until, move |c| answered(c, vec![read], spill))
            .unwrap_or_else(|refusal| Frames::one(refused_frame(refusal).unwrap()));
        let mut link = answering.lock().unwrap();
        for frame in &frames {
            let _ = write_frame(link.get_mut(), &frame.bytes);
        }
    }

    /// CP-T1.13, AC-T1.2.3 (decision 2's bounds): do hand the client an answer of Nulls a byte
    /// each whose rows, decoded, pass the result bound, as one table and as rows ahead of one;
    /// expect both refused while decoding, as the transport's decoders refuse them, and the same
    /// rows within the bound read.
    #[test]
    fn cp_t1_13_a_sql_client_decodes_answers_within_the_result_bound() {
        let past = vec![vec![Value::Null]; amphora_api::RESULT_MAX / 32 + 2];
        let table = |rows: Vec<Vec<Value>>| Table {
            columns: vec!["n".into()],
            rows,
            affected: 0,
            last_insert_rowid: 0,
        };
        for frames in [
            vec![SqlAnswer::Tables(vec![table(past.clone())])],
            vec![
                SqlAnswer::Rows {
                    statement: 0,
                    rows: past,
                },
                SqlAnswer::Tables(vec![table(vec![])]),
            ],
        ] {
            let mut wire = Vec::new();
            for frame in &frames {
                write_frame(&mut wire, &postcard::to_allocvec(frame).unwrap()).unwrap();
            }
            assert!(
                answer(&mut wire.as_slice(), 1, Duration::from_secs(30)).is_err(),
                "{} bytes decoded",
                wire.len()
            );
        }
        let within = vec![vec![Value::Null]; 1000];
        let mut wire = Vec::new();
        write_frame(
            &mut wire,
            &postcard::to_allocvec(&SqlAnswer::Tables(vec![table(within.clone())])).unwrap(),
        )
        .unwrap();
        let SqlAnswer::Tables(tables) =
            answer(&mut wire.as_slice(), 1, Duration::from_secs(30)).unwrap()
        else {
            panic!("not tables");
        };
        assert_eq!(tables[0].rows, within);
    }

    /// CP-T1.13, AC-T1.2.3 (decision 2, version 2): do write a row and read back 40 rows of a MiB
    /// each in one write, an answer past one frame; expect it in more than one frame, each within
    /// the result bound, held until the write commits, read by the client as one table of every
    /// row in order, and the write committed. The call declares only the frame list's fixed size
    /// (`Frames::DECLARED`; lane perf-A11): the frames and the list's slots hold their own charges.
    #[test]
    fn cp_t1_13_a_sql_write_answer_past_one_frame_is_held_in_frames_and_commits() {
        let dir = tempfile::tempdir().unwrap();
        let db = blobs(dir.path(), 40, MIB);
        let frames = db
            .call(
                sql_until(),
                crate::database::AnswerMax::bytes(Frames::DECLARED),
                |c| {
                    answered(
                        c,
                        vec![
                            statement("INSERT INTO t VALUES (41, NULL)", vec![]),
                            statement("SELECT id, v FROM t WHERE id <= 40 ORDER BY id", vec![]),
                        ],
                        Spill::Held(Frames::new()),
                    )
                },
            )
            .unwrap();
        assert!(frames.len() > 1, "{} frames", frames.len());
        assert!(
            frames
                .iter()
                .all(|f| f.bytes.len() <= amphora_api::RESULT_MAX)
        );
        let mut wire = Vec::new();
        for frame in &frames {
            write_frame(&mut wire, &frame.bytes).unwrap();
        }
        let SqlAnswer::Tables(tables) =
            answer(&mut wire.as_slice(), 2, Duration::from_secs(30)).unwrap()
        else {
            panic!("not tables");
        };
        assert_eq!(tables[0].affected, 1);
        let ids: Vec<_> = tables[1].rows.iter().map(|row| row[0].clone()).collect();
        assert_eq!(ids, (1..=40).map(Value::Integer).collect::<Vec<_>>());
        assert!(
            tables[1]
                .rows
                .iter()
                .all(|row| row[1] == Value::Blob(vec![7; MIB]))
        );
        let count = db
            .query_local(sql_until(), |c| {
                Ok(c.query_row("SELECT count(*) FROM t", [], |r| r.get::<_, i64>(0))?)
            })
            .unwrap();
        assert_eq!(count, 41, "the write committed");
    }

    /// CP-T1.13, AC-T1.2.3 (decision 2, version 2): do read 40 rows of a MiB each, then rows whose
    /// last passes one frame by itself, on one link; expect the first answer whole in more than
    /// one frame, the second refused TooLarge after its first rows went out, and a third read on
    /// the same link answered: the connection goes on.
    #[test]
    fn cp_t1_13_a_sql_read_streams_past_one_frame_and_a_refusal_midway_ends_its_answer() {
        let dir = tempfile::tempdir().unwrap();
        let db = blobs(dir.path(), 40, amphora_api::RESULT_MAX / 2 + 1);
        let (answering, client) = link();
        let reader = std::thread::spawn(move || {
            let mut r = BufReader::new(client);
            let mut answers = Vec::new();
            for _ in 0..3 {
                answers.push(answer(&mut r, 1, Duration::from_secs(30)).unwrap());
            }
            answers
        });
        let until = sql_until();
        serve_read(
            &db,
            &answering,
            until,
            "SELECT id, v FROM t WHERE id < 40 ORDER BY id",
        );
        serve_read(&db, &answering, until, "SELECT id, v, v FROM t ORDER BY id");
        serve_read(&db, &answering, until, "SELECT count(*) FROM t");
        let answers = reader.join().unwrap();
        let SqlAnswer::Tables(first) = &answers[0] else {
            panic!("{:?}", answers[0]);
        };
        let ids: Vec<_> = first[0].rows.iter().map(|row| row[0].clone()).collect();
        assert_eq!(ids, (1..40).map(Value::Integer).collect::<Vec<_>>());
        assert!(
            matches!(answers[1], SqlAnswer::Refused(Refusal::TooLarge { .. })),
            "{:?}",
            answers[1]
        );
        let SqlAnswer::Tables(third) = &answers[2] else {
            panic!("{:?}", answers[2]);
        };
        assert_eq!(third[0].rows, vec![vec![Value::Integer(40)]]);
    }

    /// CP-T1.13, AC-T1.2.3 (decision 2: a streamed read never runs on the writer): do hold every
    /// reader with a session, stream a 40 MiB read to a client that doesn't read yet, write, let
    /// the readers go, then write again while the read is held on its client; expect both writes
    /// committed within their own deadlines (the read waits for a reader, and a read held on its
    /// client on the writer would hold every write back past them) and the read answered whole
    /// once its client reads.
    #[test]
    fn cp_t1_13_a_streamed_read_waits_for_a_reader_and_never_holds_a_write_back() {
        let dir = tempfile::tempdir().unwrap();
        let db = blobs(dir.path(), 40, MIB);
        let (entered_tx, entered) = std::sync::mpsc::channel();
        let mut releases = Vec::new();
        let mut parked = Vec::new();
        for _ in 0..crate::store::Config::default().readers {
            let (release, wait) = std::sync::mpsc::channel::<()>();
            releases.push(release);
            let (db, entered_tx) = (db.clone(), entered_tx.clone());
            parked.push(std::thread::spawn(move || {
                db.query_local(sql_until(), move |_| {
                    entered_tx.send(()).unwrap();
                    wait.recv().unwrap();
                    Ok(())
                })
            }));
        }
        for _ in &parked {
            entered.recv().unwrap();
        }
        let (answering, mut client) = link();
        // Past every write's deadline here: a read held on the writer would refuse the writes
        // Timeout rather than end before them.
        let reading = Instant::now() + Duration::from_secs(120);
        let streamed = {
            let (db, answering) = (db.clone(), Arc::clone(&answering));
            std::thread::spawn(move || {
                serve_read(&db, &answering, reading, "SELECT id, v FROM t ORDER BY id")
            })
        };
        let write = |id: i64| {
            db.call(sql_until(), crate::database::AnswerMax::fixed(), move |c| {
                c.execute(
                    "INSERT INTO t VALUES (?1, ?2)",
                    [Value::Integer(id), Value::Blob(vec![])],
                )?;
                Ok(())
            })
        };
        let wrote = write(41);
        assert!(
            wrote.is_ok(),
            "a write while every reader is busy and a read waits: {wrote:?}"
        );
        for release in releases {
            release.send(()).unwrap();
        }
        for p in parked {
            p.join().unwrap().unwrap();
        }
        client.peek(&mut [0u8; 1]).unwrap();
        let wrote = write(42);
        assert!(
            wrote.is_ok(),
            "a write while a read is held on its client: {wrote:?}"
        );
        let got = answer(&mut BufReader::new(&mut client), 1, Duration::from_secs(30)).unwrap();
        streamed.join().unwrap();
        let SqlAnswer::Tables(tables) = got else {
            panic!("{got:?}");
        };
        let ids: Vec<_> = tables[0].rows.iter().map(|row| row[0].clone()).collect();
        assert_eq!(
            ids,
            (1..=41).map(Value::Integer).collect::<Vec<_>>(),
            "whole, read once the first write committed"
        );
    }

    #[test]
    fn config_parses_quorum_guard_and_defaults_off() {
        assert!(!Config::parse(GOOD).unwrap().quorum_guard);
        assert!(
            Config::parse(&format!("{GOOD}quorum_guard = on\n"))
                .unwrap()
                .quorum_guard
        );
        assert!(
            !Config::parse(&format!("{GOOD}quorum_guard = off\n"))
                .unwrap()
                .quorum_guard
        );
        let err = format!(
            "{:#}",
            Config::parse(&format!("{GOOD}quorum_guard = maybe\n"))
                .err()
                .unwrap()
        );
        assert!(err.contains("on or off"), "{err}");
    }

    #[test]
    fn peer_sender_circuit_breaker_lifecycle_and_oversize_exclusion() {
        let deadline = Duration::from_millis(1000);
        let cfg = peer_breaker_config(deadline);
        assert_eq!(cfg.failure_threshold, 3);
        assert_eq!(cfg.half_open_probes, 1);
        assert_eq!(cfg.recovery_threshold, 1);
        assert_eq!(cfg.open_base, Duration::from_millis(100));
        assert_eq!(cfg.open_cap, Duration::from_millis(500));

        // Tiny deadline_ms = 1 floors cleanly to 1ms without violating CircuitBreakerConfig.
        let min_cfg = peer_breaker_config(Duration::from_millis(1));
        assert_eq!(min_cfg.open_base, Duration::from_millis(1));
        assert_eq!(min_cfg.open_cap, Duration::from_millis(1));

        let mut sender = PeerSender::<()>::new(deadline).unwrap();
        let t0 = Instant::now();
        let mut now = t0;
        let mut dial_calls = 0usize;
        let mut write_calls = 0usize;

        // Oversize local frame never consults breaker or increments failures.
        if usize::BITS > 32 {
            assert_eq!(
                sender.send_with_len(
                    (u32::MAX as usize) + 1,
                    b"",
                    || now,
                    || 0,
                    || {
                        dial_calls += 1;
                        Ok(())
                    },
                    |_, _, _| {
                        write_calls += 1;
                        Ok(())
                    },
                ),
                PeerOutcome::OversizeSkipped
            );
            assert_eq!(
                (
                    dial_calls,
                    write_calls,
                    sender.breaker.consecutive_failures()
                ),
                (0, 0, 0)
            );
        }

        // Two dial failures stay Closed, then a successful dial+write resets streak to 0.
        for _ in 0..2 {
            assert_eq!(
                sender.send_record(
                    b"a",
                    || now,
                    || 0,
                    || {
                        dial_calls += 1;
                        Err(anyhow!("down"))
                    },
                    |_, _, _| Ok(()),
                ),
                PeerOutcome::Failed
            );
        }
        assert_eq!(sender.breaker.consecutive_failures(), 2);
        assert_eq!(
            sender.send_record(
                b"ok",
                || now,
                || 0,
                || {
                    dial_calls += 1;
                    Ok(())
                },
                |_, _, _| {
                    write_calls += 1;
                    Ok(())
                },
            ),
            PeerOutcome::Sent
        );
        assert_eq!(sender.breaker.consecutive_failures(), 0);

        // 3 consecutive write/dial failures trip Closed -> Open.
        assert_eq!(
            sender.send_record(
                b"w1",
                || now,
                || 0,
                || Ok(()),
                |_, _, _| Err(std::io::Error::other("rst")),
            ),
            PeerOutcome::Failed
        );
        assert_eq!(
            sender.send_record(
                b"d2",
                || now,
                || 0,
                || Err(anyhow!("down")),
                |_, _, _| Ok(()),
            ),
            PeerOutcome::Failed
        );
        // Connect succeeds, write fails -> still does not reset failures on connect alone; trips Open!
        assert_eq!(
            sender.send_record(
                b"w3",
                || now,
                || 0,
                || Ok(()),
                |_, _, _| Err(std::io::Error::other("broken pipe")),
            ),
            PeerOutcome::Failed
        );
        assert_eq!(sender.breaker.trips(), 1);
        let hyper_timing::BreakerState::Open { until } = sender.breaker.state(now) else {
            panic!("expected Open state after 3 failures");
        };

        // While Open, records drop immediately without invoking dial.
        let before_dial = dial_calls;
        assert_eq!(
            sender.send_record(
                b"drop",
                || now,
                || 0,
                || {
                    dial_calls += 1;
                    Ok(())
                },
                |_, _, _| Ok(()),
            ),
            PeerOutcome::BreakerOpen
        );
        assert_eq!(dial_calls, before_dial);

        // Once Open expires -> HalfOpen; probe dial+write failure re-opens immediately on 1 failure!
        now = until;
        assert_eq!(
            sender.send_record(
                b"probe1",
                || now,
                || u64::MAX / 2,
                || {
                    dial_calls += 1;
                    Ok(())
                },
                |_, _, _| Err(std::io::Error::other("still broken")),
            ),
            PeerOutcome::Failed
        );
        assert_eq!(sender.breaker.trips(), 2);
        let hyper_timing::BreakerState::Open { until: until2 } = sender.breaker.state(now) else {
            panic!("expected immediate re-open on failed HalfOpen probe");
        };

        // Oversize frame while HalfOpen ready does NOT consume probe slot!
        now = until2;
        if usize::BITS > 32 {
            assert_eq!(
                sender.send_with_len(
                    (u32::MAX as usize) + 1,
                    b"",
                    || now,
                    || 0,
                    || {
                        dial_calls += 1;
                        Ok(())
                    },
                    |_, _, _| Ok(()),
                ),
                PeerOutcome::OversizeSkipped
            );
        }
        assert!(matches!(
            sender.breaker.state(now),
            hyper_timing::BreakerState::HalfOpen { in_flight: 0, .. }
        ));

        // HalfOpen probe where dial + write + flush succeed closes breaker cleanly.
        assert_eq!(
            sender.send_record(
                b"recover",
                || now,
                || 0,
                || {
                    dial_calls += 1;
                    Ok(())
                },
                |_, _, _| {
                    write_calls += 1;
                    Ok(())
                },
            ),
            PeerOutcome::Sent
        );
        assert_eq!(
            sender.breaker.state(now),
            hyper_timing::BreakerState::Closed
        );
        assert_eq!(sender.breaker.consecutive_failures(), 0);
    }

    #[test]
    fn drill_backoff_respects_bounds_sweep_failover_and_deadline_cap() {
        // deadline_ms = 1 floors cleanly to [1ms, 1ms].
        let min = DrillBackoff::new(Duration::from_millis(1));
        assert_eq!(min.base, Duration::from_millis(1));
        assert_eq!(min.cap, Duration::from_millis(1));

        let mut b = DrillBackoff::new(Duration::from_secs(5));
        assert_eq!(b.base, Duration::from_millis(50));
        assert_eq!(b.cap, Duration::from_millis(1000));
        let now = Instant::now();
        let far_until = now + Duration::from_secs(60);
        let step1 = b.next_pause(far_until, now, u64::MAX);
        assert!(step1 >= b.base && step1 <= Duration::from_millis(150));
        // Strictly capped to remaining deadline when remaining < base.
        let near_until = now + Duration::from_micros(300);
        assert_eq!(
            b.next_pause(near_until, now, u64::MAX),
            Duration::from_micros(300)
        );
        // Past deadline yields ZERO.
        assert_eq!(
            b.next_pause(now, now + Duration::from_millis(1), u64::MAX),
            Duration::ZERO
        );

        // Full-sweep failover: single-peer failures do not pause until all peers fail.
        let mut sweep = SweepBackoff::new(3, Duration::from_secs(5));
        assert_eq!(sweep.on_failure(far_until, now, 0), None);
        assert_eq!(sweep.on_failure(far_until, now, 0), None);
        let pause = sweep.on_failure(far_until, now, u64::MAX).unwrap();
        assert!(pause >= Duration::from_millis(50) && pause <= Duration::from_millis(150));
        // Next single failure does not pause; success resets counter & backoff.
        assert_eq!(sweep.on_failure(far_until, now, 0), None);
        sweep.on_success();
        assert_eq!(sweep.failures, 0);
        assert_eq!(sweep.backoff.prev, sweep.backoff.base);
    }

    #[test]
    fn member_replace_cli_and_request_handling() {
        assert!(USAGE.contains("amphora member CONFIG replace ADD REMOVE"));

        let dir = tempfile::tempdir().unwrap();
        let secret = dir.path().join("secret");
        // Match `member_of_one`'s cluster secret (`[7; 32]`).
        std::fs::write(&secret, [7u8; 32]).unwrap();
        let cfg_path = dir.path().join("member.conf");

        // Incomplete `member CONFIG replace 4` falls through to USAGE with exit status 2.
        std::fs::write(&cfg_path, GOOD.replace("/s", secret.to_str().unwrap())).unwrap();
        let bad_cli = command(
            &[
                "member".into(),
                cfg_path.to_str().unwrap().into(),
                "replace".into(),
                "4".into(),
            ],
            |_| {},
        )
        .unwrap();
        assert_eq!(bad_cli.status, 2);
        assert_eq!(bad_cli.text, USAGE);

        // Shared::request reports `flapping=` in `status` and enforces config membership + Replace dispatch.
        let shared = member_of_one(dir.path(), Duration::from_secs(5));
        shared
            .db
            .replica()
            .unwrap()
            .wait_leader(0, sql_until())
            .unwrap();
        let status_out = shared.request("status").unwrap();
        assert!(status_out.contains("flapping=false"), "{status_out}");

        let unknown_add = shared
            .request("member replace 4 1")
            .unwrap_err()
            .to_string();
        assert!(
            unknown_add.contains("isn't in this member's config"),
            "{unknown_add}"
        );

        // Self-replace passes config check (node 1 in ids) and reaches ReplicaHandle::change(Replace).
        let self_replace = shared
            .request("member replace 1 1")
            .unwrap_err()
            .to_string();
        assert!(
            self_replace.contains("distinct add and remove"),
            "{self_replace}"
        );

        // CLI `member CONFIG replace ADD REMOVE` sends `member replace ADD REMOVE` over the wire.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server_shared = Arc::clone(&shared);
        let server = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            connection(&server_shared, s)
        });
        let live_cfg = format!(
            "node = 1\nmembers = 1@{addr}\ndata = {}\nclass = persisted\nsecret_file = {}\ndeadline_ms = 5000\n",
            dir.path().display(),
            secret.display()
        );
        std::fs::write(&cfg_path, live_cfg).unwrap();
        let cli_res = command(
            &[
                "member".into(),
                cfg_path.to_str().unwrap().into(),
                "replace".into(),
                "1".into(),
                "1".into(),
            ],
            |_| {},
        )
        .unwrap();
        assert_eq!(cli_res.status, 2);
        assert!(
            cli_res.text.contains("distinct add and remove"),
            "CLI must dispatch member replace ADD REMOVE to server: {}",
            cli_res.text
        );
        let _ = server.join();
    }

    /// CP-T1.13, AC-T1.2.3 (decision 2, version 2): do read an answer of 40 MiB through a link
    /// whose client never reads; expect the read refused Timeout at its deadline, never TooLarge
    /// (its frames go out one at a time, none held past the one waiting on the client), and the
    /// link ended: the client reads less than the answer, then the end.
    #[test]
    fn cp_t1_13_a_sql_read_to_a_client_that_stops_reading_ends_at_its_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let db = blobs(dir.path(), 40, MIB);
        let (answering, mut client) = link();
        let until = Instant::now() + Duration::from_secs(2);
        let spill = Spill::Sent(Arc::clone(&answering), until);
        let read = db.query_local(until, move |c| {
            answered(
                c,
                vec![statement("SELECT id, v FROM t ORDER BY id", vec![])],
                spill,
            )
        });
        assert!(
            matches!(read, Err(Refusal::Timeout)),
            "{:?}",
            read.map(|frames| frames.len())
        );
        let mut got = Vec::new();
        let _ = client.read_to_end(&mut got);
        assert!(
            got.len() <= amphora_api::RESULT_MAX + 4,
            "{} bytes",
            got.len()
        );
    }

    /// A member's keys holding mutual TLS for `name` under `pki`, as `Keys::from_tls_files`
    /// makes them from its files.
    fn tls_keys(pki: &crate::transport::network::Pki, name: &str) -> Keys {
        let credentials = pki.credentials(name);
        Keys {
            secret: b"0123456789abcdef0123456789abcdef".to_vec(),
            tls: Some(Arc::new(Renewable {
                files: TlsFiles {
                    cert: "/c".into(),
                    key: "/k".into(),
                    roots: "/r".into(),
                },
                generation: AtomicU64::new(0),
                now: std::sync::RwLock::new(Arc::new(Tls {
                    listener: credentials.listener(ALPN).unwrap(),
                    dialer: credentials.dialer(ALPN).unwrap(),
                })),
            })),
        }
    }

    fn handshake_kind(link: &Link) -> Option<hyper_tls::HandshakeKind> {
        match link {
            Link::Plain(_) => None,
            Link::Accepted(s) => s.conn().unwrap().handshake_kind(),
            Link::Dialed(s) => s.conn().unwrap().handshake_kind(),
        }
    }

    /// REV-P14-5-R2 #6, do: member 2 dials member 1 three times in turn over mutual TLS
    /// (`Keys::dialed`, `Keys::accepted`), a byte echoed on each link, and each side drops its
    /// link as a connection's end does, handing nothing back by hand. Expect: the first link's
    /// handshakes are full and each later one resumes at both ends, its TLS 1.3 session kept; and
    /// neither side ever built a configuration past its first.
    #[test]
    fn a_dropped_links_tls_configuration_comes_back_with_its_sessions() {
        let pki = crate::transport::network::Pki::new();
        let (accepting, dialing) = (tls_keys(&pki, "member-1"), tls_keys(&pki, "member-2"));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let until = || Instant::now() + Duration::from_secs(60);
        let (accepted, dialed) = std::thread::scope(|scope| {
            let served = scope.spawn(|| {
                (0..3)
                    .map(|_| {
                        let (s, _) = listener.accept().unwrap();
                        let mut link = accepting.accepted(s, until()).unwrap();
                        let mut byte = [0u8; 1];
                        link.read_exact(&mut byte).unwrap();
                        link.write_all(&byte).unwrap();
                        link.flush().unwrap();
                        handshake_kind(&link)
                    })
                    .collect::<Vec<_>>()
            });
            let dialed: Vec<_> = (0..3)
                .map(|_| {
                    let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
                    let mut link = dialing
                        .dialed(s, &format!("member-1:{port}"), until())
                        .unwrap();
                    link.write_all(&[7]).unwrap();
                    link.flush().unwrap();
                    let mut byte = [0u8; 1];
                    link.read_exact(&mut byte).unwrap();
                    assert_eq!(byte, [7]);
                    handshake_kind(&link)
                })
                .collect();
            (served.join().unwrap(), dialed)
        });
        let (full, resumed) = (
            Some(hyper_tls::HandshakeKind::Full),
            Some(hyper_tls::HandshakeKind::Resumed),
        );
        assert_eq!(accepted, vec![full, resumed, resumed]);
        assert_eq!(dialed, vec![full, resumed, resumed]);
        let built = |keys: &Keys| {
            let tls = keys.tls.as_ref().unwrap().now().unwrap();
            (
                tls.listener.configurations_built().unwrap(),
                tls.dialer.configurations_built().unwrap(),
            )
        };
        assert_eq!(built(&accepting), (1, 1));
        assert_eq!(built(&dialing), (1, 1));
    }

    /// CLAUDE.md §2 (AC-MB.1.1): a `Prepare`'s SQL is bounded as it decodes. Do: decode a
    /// `Prepare` whose SQL is `SQL_MAX` bytes, then one a byte past it. Expect the first with
    /// exactly its SQL, the second refused by the decoder rather than allocated.
    #[test]
    fn a_prepare_past_the_sql_bound_is_refused_as_it_decodes() {
        let at_bound = "x".repeat(amphora_api::SQL_MAX);
        let bytes = postcard::to_allocvec(&SqlRequest::Prepare {
            sql: at_bound.clone(),
        })
        .unwrap();
        match postcard::from_bytes::<SqlRequest>(&bytes).unwrap() {
            SqlRequest::Prepare { sql } => assert_eq!(sql, at_bound),
            other => panic!("{other:?}"),
        }
        let past = postcard::to_allocvec(&SqlRequest::Prepare {
            sql: "x".repeat(amphora_api::SQL_MAX + 1),
        })
        .unwrap();
        assert!(postcard::from_bytes::<SqlRequest>(&past).is_err());
    }

    /// CLAUDE.md §2/§3 (AC-MB.1.1): a `Prepared` answer's column names are bounded as a client
    /// decodes one answer. Do: bound names whose `String`s and bytes come to exactly
    /// `RESULT_MAX`, then a byte past it. Expect the first to fit and the second refused
    /// `TooLarge`.
    #[test]
    fn w44b_vectored_peer_batch_coalesces_lengths_and_payloads_and_handles_partial_writes() {
        struct PartialWriter {
            limit: usize,
            interrupt_next: bool,
            calls: usize,
            out: Vec<u8>,
        }
        impl Write for PartialWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.write_vectored(&[IoSlice::new(buf)])
            }
            fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> std::io::Result<usize> {
                self.calls += 1;
                if self.interrupt_next {
                    self.interrupt_next = false;
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "eintr",
                    ));
                }
                let mut left = self.limit;
                let mut written = 0usize;
                for slice in bufs {
                    if left == 0 {
                        break;
                    }
                    let take = slice.len().min(left);
                    self.out.extend_from_slice(&slice[..take]);
                    left -= take;
                    written += take;
                }
                Ok(written)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        // Single vectored write takes multiple records (length + payload) in ONE call when room allows.
        let mut full = PartialWriter {
            limit: usize::MAX,
            interrupt_next: false,
            calls: 0,
            out: Vec::new(),
        };
        let p1 = b"alpha";
        let p2 = b"beta-payload";
        let l1 = u32::try_from(p1.len()).unwrap().to_le_bytes();
        let l2 = u32::try_from(p2.len()).unwrap().to_le_bytes();
        let mut slices = [
            IoSlice::new(&l1),
            IoSlice::new(p1),
            IoSlice::new(&l2),
            IoSlice::new(p2),
        ];
        write_all_vectored(&mut full, &mut slices).unwrap();
        assert_eq!(
            full.calls, 1,
            "all 4 slices must land in one write_vectored call"
        );
        let mut expected = Vec::new();
        expected.extend_from_slice(&l1);
        expected.extend_from_slice(p1);
        expected.extend_from_slice(&l2);
        expected.extend_from_slice(p2);
        assert_eq!(full.out, expected);

        // Partial writes + EINTR advance slices cleanly and deliver exact byte stream.
        let mut partial = PartialWriter {
            limit: 3,
            interrupt_next: true,
            calls: 0,
            out: Vec::new(),
        };
        let mut slices2 = [
            IoSlice::new(&l1),
            IoSlice::new(p1),
            IoSlice::new(&l2),
            IoSlice::new(p2),
        ];
        write_all_vectored(&mut partial, &mut slices2).unwrap();
        assert_eq!(partial.out, expected);
        assert!(partial.calls > 2);

        // PeerLink::pop_batch drains queued records in FIFO order up to PEER_IOV_RECORDS and tracks bytes.
        let room = Arc::new(PeerRoom::default());
        let q = PeerLink::new();
        let group = STATE_GROUP_ID;
        q.register_group(group, GroupRoom::new(&room), Arc::new(|| ()));
        let bound = OutgoingBound {
            bytes: 1024 * 1024,
            messages: 64,
        };
        for i in 0u8..10 {
            assert_eq!(
                q.try_push_classified(group, vec![i; 4], true, bound, 1024 * 1024),
                PeerPushOutcome::Queued { evicted: 0 }
            );
        }
        let mut batch = MuxBatch::with_capacity(PEER_IOV_RECORDS);
        assert!(q.pop_batch(&mut batch, PEER_IOV_RECORDS));
        assert_eq!(batch.frames.len(), PEER_IOV_RECORDS);
        assert_eq!(batch.frames[0].1, vec![0u8; 4]);
        assert_eq!(batch.frames[PEER_IOV_RECORDS - 1].1, vec![7u8; 4]);
        q.finish_batch(&mut batch, true);
        assert!(q.pop_batch(&mut batch, PEER_IOV_RECORDS));
        assert_eq!(batch.frames.len(), 2);
        assert_eq!(batch.frames[0].1, vec![8u8; 4]);
        assert_eq!(batch.frames[1].1, vec![9u8; 4]);
        q.finish_batch(&mut batch, true);
        q.close();
        assert!(!q.pop_batch(&mut batch, PEER_IOV_RECORDS));
        let (drained_bytes, drained_msgs, _busy_ns, held_bytes, held_msgs) =
            q.take_drain_sample(group);
        assert_eq!(
            (drained_bytes, drained_msgs, held_bytes, held_msgs),
            (40, 10, 0, 0)
        );
    }

    /// One replica's multiplexed sink into all routes of `peers` peers, and how often its links
    /// rang its owner.
    fn peer_sink(peers: u64) -> (MuxGroupSink, Arc<AtomicU64>) {
        let (room, rung) = (Arc::new(PeerRoom::default()), Arc::new(AtomicU64::new(0)));
        let rings = Arc::clone(&rung);
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            rings.fetch_add(1, Ordering::SeqCst);
        });
        let group = STATE_GROUP_ID;
        let group_room = GroupRoom::new(&room);
        let links: BTreeMap<_, _> = (1..=peers)
            .flat_map(|peer| {
                [
                    (peer, Route::Log),
                    (peer, Route::Control),
                    (peer, Route::Snapshot),
                ]
            })
            .map(|at| {
                let link = PeerLink::new();
                link.register_group(group, group_room.clone(), Arc::clone(&wake));
                (at, link)
            })
            .collect();
        let sink = MuxGroupSink::new(
            group,
            links,
            group_room,
            MuxHubPolicy {
                cut: None,
                log_target: "test",
                on_shed: None,
            },
            Weak::new(),
            |_| {},
        );
        (sink, rung)
    }

    /// REV-MAIN-L143-L145 P2 (MB.1, CP-T1.13): a replica's peer queues never hold more together than
    /// the memory budget's room, though each is empty. Do: offer four peers an append of three
    /// tenths of the room each, then a heartbeat. Expect: three queued and the fourth shed, with
    /// room still for the heartbeat; the fourth queued once a sender is done with one, and not while
    /// it is still writing it.
    #[test]
    fn peer_queues_hold_no_more_together_than_the_memory_budgets_room() {
        let (sink, rung) = peer_sink(4);
        let room = 100_000;
        let bound = OutgoingBound {
            bytes: room,
            messages: 64,
        };
        let mut lost = Vec::new();
        let mut offer = |to, route, len| {
            let record = Outbound {
                to,
                bytes: vec![0; len],
                route,
            };
            sink.deliver(record, true, bound, room, &mut lost)
        };
        let queued = DirectPush::Queued { evicted: 0 };
        let offered: Vec<_> = (1..=4).map(|to| offer(to, Route::Log, 30_000)).collect();
        assert_eq!(offered, [queued, queued, queued, DirectPush::Shed]);
        assert_eq!(sink.held_totals(), (90_000, 3));
        assert_eq!(offer(4, Route::Control, 100), queued);

        let first = &sink.links[&(1, Route::Log)];
        let mut batch = MuxBatch::with_capacity(1);
        assert!(first.pop_batch(&mut batch, 1));
        assert_eq!(offer(4, Route::Log, 30_000), DirectPush::Shed);
        assert_eq!(rung.load(Ordering::SeqCst), 0);
        first.finish_batch(&mut batch, false);
        assert_eq!(rung.load(Ordering::SeqCst), 1);
        assert_eq!(offer(4, Route::Log, 30_000), queued);
        assert_eq!(sink.held_totals(), (90_100, 4));
        assert_eq!(lost, [4]);
    }

    /// REV-MAIN-L143-L145 P2 (MB.1, QB.2): a record raft sends once takes the room of those it sends
    /// again. Do: fill the room with appends to three peers, and offer a fourth a forwarded write;
    /// then take every waiting record as its sender does and offer one more; then one longer than
    /// the whole room. Expect: one append gone for the first, its peer named; the second refused,
    /// nothing waiting being left to drop; the last told from it.
    #[test]
    fn a_record_sent_once_takes_the_room_of_those_raft_sends_again() {
        let (sink, _) = peer_sink(4);
        let room = 100_000;
        let bound = OutgoingBound {
            bytes: room,
            messages: 64,
        };
        let record = |to, len| Outbound {
            to,
            bytes: vec![0; len],
            route: Route::Log,
        };
        let mut lost = Vec::new();
        for to in 1..=3 {
            let pushed = sink.deliver(record(to, 30_000), true, bound, room, &mut lost);
            assert_eq!(pushed, DirectPush::Queued { evicted: 0 });
        }
        let pushed = sink.deliver(record(4, 20_000), false, bound, room, &mut lost);
        assert_eq!(pushed, DirectPush::Queued { evicted: 1 });
        assert_eq!(
            (lost.as_slice(), sink.held_totals()),
            ([1].as_slice(), (80_000, 3))
        );
        for link in sink
            .links
            .values()
            .filter(|link| link.held(STATE_GROUP_ID).1 > 0)
        {
            assert!(link.pop_batch(&mut MuxBatch::with_capacity(1), 1));
        }
        let pushed = sink.deliver(record(1, 30_000), false, bound, room, &mut lost);
        assert_eq!(pushed, DirectPush::Full { evicted: 0 });
        assert_eq!(sink.held_totals(), (80_000, 3));
        let pushed = sink.deliver(record(1, 100_001), false, bound, room, &mut lost);
        assert_eq!(pushed, DirectPush::PastRoom);
    }

    /// REV-MAIN-L143-L145 P3 (QB.1): only what reached a peer's socket says how fast its link
    /// carries. Do: send three records to a peer nobody listens for. Expect: every one let go, and
    /// none counted as drained.
    #[test]
    fn records_lost_to_a_failed_dial_never_count_as_drained() {
        let nobody = TcpListener::bind("127.0.0.1:0").unwrap().local_addr();
        let (keys, deadline) = (Keys::plain(vec![7; 32]), Duration::from_secs(5));
        let bound = OutgoingBound {
            bytes: 1024,
            messages: 64,
        };
        let room = Arc::new(PeerRoom::default());
        let group = STATE_GROUP_ID;
        let group_room = GroupRoom::new(&room);
        let link = PeerLink::new();
        link.register_group(group, group_room.clone(), Arc::new(|| ()));
        for _ in 0..3 {
            group_room.take_guaranteed(4);
            let pushed = link.try_push_classified(group, vec![0; 4], true, bound, 1024);
            assert_eq!(pushed, PeerPushOutcome::Queued { evicted: 0 });
        }
        link.close();
        to_peer_mux(
            1,
            &nobody.unwrap().to_string(),
            &keys,
            deadline,
            MUX_RECORDS,
            &link,
        );
        let (bytes, records, _, held_bytes, held) = link.take_drain_sample(group);
        assert_eq!((bytes, records, held_bytes, held), (0, 0, 0, 0));
        assert_eq!(room.held(), 0);
    }

    /// REV-MAIN-L146-L148 P3 (QB.2): records dropped for one that is then refused are as lost as any.
    /// Do: a route bound to 50,000 bytes holds 40,000 of a record sent once and 10,000 of one sent
    /// again; offer it 20,000 more sent once, which the replica's room would hold. Expect: refused at
    /// the route's bound, the record dropped for it counted with it and its peer named, so that raft
    /// sends it again, and the first record alone left.
    #[test]
    fn w47c_records_dropped_for_one_then_refused_are_counted_and_named() {
        let (room, shed) = (Arc::new(PeerRoom::default()), Arc::new(AtomicU64::new(0)));
        let group = STATE_GROUP_ID;
        let group_room = GroupRoom::new(&room);
        let links: BTreeMap<_, _> = [Route::Log, Route::Control]
            .map(|route| {
                let link = PeerLink::new();
                link.register_group(group, group_room.clone(), Arc::new(|| ()));
                ((1, route), link)
            })
            .into();
        let sheds = Arc::clone(&shed);
        let on_shed: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
            sheds.fetch_add(1, Ordering::SeqCst);
        });
        let sink = MuxGroupSink::new(
            group,
            links,
            group_room,
            MuxHubPolicy {
                cut: None,
                log_target: "test",
                on_shed: Some(on_shed),
            },
            Weak::new(),
            |_| {},
        );
        let bound = OutgoingBound {
            bytes: 100_000,
            messages: 64,
        };
        let mut lost = Vec::new();
        let mut offer = |len, sheddable| {
            let record = Outbound {
                to: 1,
                bytes: vec![0; len],
                route: Route::Log,
            };
            sink.deliver(record, sheddable, bound, 100_000, &mut lost)
        };
        let queued = DirectPush::Queued { evicted: 0 };
        assert_eq!([offer(40_000, false), offer(10_000, true)], [queued; 2]);
        assert_eq!(offer(20_000, false), DirectPush::Full { evicted: 1 });
        assert_eq!(lost, [1]);
        assert_eq!(
            shed.load(Ordering::SeqCst),
            2,
            "the dropped and the refused"
        );
        assert_eq!(sink.held_totals(), (40_000, 1));
    }

    /// REV-MAIN-L143-L145 P3 (QB.2): an owner that asks to be rung and then finds no room is rung
    /// for the room that comes. Do: ask while the one record held is with its sender, so nothing
    /// waits whose drain could ring later. Expect: the record still counted, and one ring as its
    /// sender is done; asked again with nothing held, the room seen at once.
    #[test]
    fn an_owner_that_asked_is_rung_as_the_last_batch_is_finished() {
        let (sink, rung) = peer_sink(1);
        let bound = OutgoingBound {
            bytes: 1024,
            messages: 64,
        };
        let record = Outbound {
            to: 1,
            bytes: vec![0; 400],
            route: Route::Log,
        };
        let pushed = sink.deliver(record, true, bound, 4096, &mut Vec::new());
        assert_eq!(pushed, DirectPush::Queued { evicted: 0 });
        let link = &sink.links[&(1, Route::Log)];
        let mut batch = MuxBatch::with_capacity(PEER_IOV_RECORDS);
        assert!(link.pop_batch(&mut batch, PEER_IOV_RECORDS));
        sink.arm_resend_wake();
        assert_eq!(sink.held_totals(), (400, 1));
        link.finish_batch(&mut batch, true);
        assert_eq!(rung.load(Ordering::SeqCst), 1);
        sink.arm_resend_wake();
        assert_eq!(sink.held_totals(), (0, 0));
    }

    #[test]
    fn prepared_column_names_past_the_result_bound_are_refused() {
        let name = amphora_api::RESULT_MAX - std::mem::size_of::<String>();
        assert!(columns_fit(&["x".repeat(name)]).is_ok());
        assert!(matches!(
            columns_fit(&["x".repeat(name + 1)]),
            Err(Refusal::TooLarge { .. })
        ));
    }

    /// W48A-2 (`R48 §2, §4.5, §4.7`): 8 groups sharing ONE node-wide `PeerRoom` and ONE shared
    /// `PeerLink` each admit a record at the full wire limit (`room / 2`) concurrently without
    /// `1 / replica_count` starvation, drain fairly in round-robin order in one coalesced batch,
    /// and return `PeerRoom` to zero when finished.
    #[test]
    fn w48a_a_record_of_any_size_fits_whatever_the_group_count() {
        let room = Arc::new(PeerRoom::default());
        let links: BTreeMap<_, _> = (1..=2u64)
            .flat_map(|peer| {
                [
                    (peer, Route::Log),
                    (peer, Route::Control),
                    (peer, Route::Snapshot),
                ]
            })
            .map(|at| (at, PeerLink::new()))
            .collect();
        let mut sinks = Vec::new();
        for g in 0..8u64 {
            let gid = GroupId(g);
            let group_room = GroupRoom::new(&room);
            for link in links.values() {
                link.register_group(gid, group_room.clone(), Arc::new(|| ()));
            }
            sinks.push(MuxGroupSink::new(
                gid,
                links.clone(),
                group_room,
                MuxHubPolicy {
                    cut: None,
                    log_target: "test",
                    on_shed: None,
                },
                Weak::new(),
                |_| {},
            ));
        }
        let room_bytes = 100_000u64;
        let wire_limit = room_bytes / 2;
        let bound = OutgoingBound {
            bytes: room_bytes,
            messages: 64,
        };
        for (idx, sink) in sinks.iter().enumerate() {
            let tag = u8::try_from(idx).unwrap();
            let pushed = sink.deliver(
                Outbound {
                    to: 1,
                    bytes: vec![tag; usize::try_from(wire_limit).unwrap()],
                    route: Route::Log,
                },
                true,
                bound,
                room_bytes,
                &mut Vec::new(),
            );
            assert_eq!(
                pushed,
                DirectPush::Queued { evicted: 0 },
                "group {idx} wire-limit record must fit with 8 groups sharing one PeerRoom"
            );
        }
        assert_eq!(room.held(), wire_limit * 8);
        // Once every group holds one record and total held exceeds room_bytes, a second record on
        // group 0 is shed cleanly until senders drain.
        let second = sinks[0].deliver(
            Outbound {
                to: 1,
                bytes: vec![0xFF; usize::try_from(wire_limit).unwrap()],
                route: Route::Log,
            },
            true,
            bound,
            room_bytes,
            &mut Vec::new(),
        );
        assert_eq!(second, DirectPush::Shed);

        // One fair round-robin pop_batch coalesces all 8 groups' frames in turn order.
        let mut batch = MuxBatch::with_capacity(PEER_IOV_RECORDS);
        assert!(links[&(1, Route::Log)].pop_batch(&mut batch, PEER_IOV_RECORDS));
        let popped_groups: Vec<u64> = batch.frames.iter().map(|(gid, _)| gid.0).collect();
        assert_eq!(popped_groups, vec![0, 1, 2, 3, 4, 5, 6, 7]);
        links[&(1, Route::Log)].finish_batch(&mut batch, true);
        assert_eq!(room.held(), 0);
    }

    /// W48A-2 (`R48 §4.5`): bulk snapshot frames (`Route::Snapshot` -> `MUX_SNAPSHOT`) never block
    /// or queue ahead of appends (`Route::Log` -> `MUX_RECORDS`) or heartbeats/votes
    /// (`Route::Control` -> `MUX_CONTROL`) for the same or any other group.
    #[test]
    fn w48a_2_snapshot_link_never_blocks_appends() {
        let room = Arc::new(PeerRoom::default());
        let links: BTreeMap<_, _> = [Route::Log, Route::Control, Route::Snapshot]
            .map(|route| ((2u64, route), PeerLink::new()))
            .into();
        let make_sink = |gid: GroupId| {
            let group_room = GroupRoom::new(&room);
            for link in links.values() {
                link.register_group(gid, group_room.clone(), Arc::new(|| ()));
            }
            MuxGroupSink::new(
                gid,
                links.clone(),
                group_room,
                MuxHubPolicy {
                    cut: None,
                    log_target: "test",
                    on_shed: None,
                },
                Weak::new(),
                |_| {},
            )
        };
        let snap_group = make_sink(GroupId(0));
        let busy_group = make_sink(GroupId(1));
        let room_bytes = 256 * 1024;
        let bound = OutgoingBound {
            bytes: room_bytes,
            messages: 64,
        };

        // Hold a large bulk snapshot chunk mid-send on MUX_SNAPSHOT (simulating slow 32 MiB chunk).
        assert_eq!(
            snap_group.deliver(
                Outbound {
                    to: 2,
                    bytes: vec![0x53; 64 * 1024],
                    route: Route::Snapshot,
                },
                true,
                bound,
                room_bytes,
                &mut Vec::new(),
            ),
            DirectPush::Queued { evicted: 0 }
        );
        let mut stuck_snap = MuxBatch::with_capacity(PEER_IOV_RECORDS);
        assert!(links[&(2, Route::Snapshot)].pop_batch(&mut stuck_snap, 1));
        assert_eq!(stuck_snap.frames.len(), 1);
        assert_eq!(stuck_snap.frames[0].0, GroupId(0));

        // While MUX_SNAPSHOT is held mid-send, appends (Route::Log) and heartbeats (Route::Control)
        // for BOTH groups queue and drain immediately on their own dedicated links.
        assert_eq!(
            busy_group.deliver(
                Outbound {
                    to: 2,
                    bytes: b"append-g1".to_vec(),
                    route: Route::Log,
                },
                true,
                bound,
                room_bytes,
                &mut Vec::new(),
            ),
            DirectPush::Queued { evicted: 0 }
        );
        assert_eq!(
            snap_group.deliver(
                Outbound {
                    to: 2,
                    bytes: b"hb-g0".to_vec(),
                    route: Route::Control,
                },
                true,
                bound,
                room_bytes,
                &mut Vec::new(),
            ),
            DirectPush::Queued { evicted: 0 }
        );

        let mut log_batch = MuxBatch::with_capacity(PEER_IOV_RECORDS);
        assert!(links[&(2, Route::Log)].pop_batch(&mut log_batch, PEER_IOV_RECORDS));
        assert_eq!(log_batch.frames, vec![(GroupId(1), b"append-g1".to_vec())]);
        links[&(2, Route::Log)].finish_batch(&mut log_batch, true);

        let mut ctrl_batch = MuxBatch::with_capacity(PEER_IOV_RECORDS);
        assert!(links[&(2, Route::Control)].pop_batch(&mut ctrl_batch, PEER_IOV_RECORDS));
        assert_eq!(ctrl_batch.frames, vec![(GroupId(0), b"hb-g0".to_vec())]);
        links[&(2, Route::Control)].finish_batch(&mut ctrl_batch, true);

        // Release snapshot batch and verify accounting returns to zero cleanly.
        links[&(2, Route::Snapshot)].finish_batch(&mut stuck_snap, true);
        assert_eq!(room.held(), 0);
    }

    #[test]
    fn w48a_4b_unregister_group_prunes_turn_queue_without_duplicates() {
        let link = PeerLink::new();
        let peer_room = Arc::new(PeerRoom::default());
        let group_room = GroupRoom::new(&peer_room);
        let wake: Arc<dyn Fn() + Send + Sync> = Arc::new(|| {});
        let bound = OutgoingBound {
            messages: 16,
            bytes: 64 * 1024,
        };

        link.register_group(GroupId(2), group_room.clone(), Arc::clone(&wake));
        assert!(matches!(
            link.try_push_classified(GroupId(2), b"one".to_vec(), true, bound, 64 * 1024),
            PeerPushOutcome::Queued { .. }
        ));
        assert_eq!(link.state.lock().unwrap().turn.len(), 1);

        link.unregister_group(GroupId(2));
        assert!(
            link.state.lock().unwrap().turn.is_empty(),
            "unregister_group must prune removed group from LinkState::turn"
        );
        assert_eq!(peer_room.held(), 0);

        link.register_group(GroupId(2), group_room, wake);
        assert!(matches!(
            link.try_push_classified(GroupId(2), b"two".to_vec(), true, bound, 64 * 1024),
            PeerPushOutcome::Queued { .. }
        ));
        assert_eq!(
            link.state.lock().unwrap().turn.len(),
            1,
            "re-registering and queuing must not duplicate GroupId in LinkState::turn"
        );
    }
}
