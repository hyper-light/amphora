//! The transport between nodes over QUIC (docs/design/DISTRIBUTED.md, item 14.5; S14.5.1 to
//! S14.5.4): hyper-transport's exchanges in four priority classes, each message's class decided
//! by its kind and by the role the receiving node's own directory gives the sender's certificate,
//! never by anything the sender claims. A peer the directory does not allow a kind is refused
//! [`AuthRefusal::RoleNotAuthorized`] by the receiver.
//!
//! Nothing here runs in an unreplicated node: it is types and pure functions until a replicated
//! node builds an endpoint from them, so `--role all` makes no socket, thread or transport state.

use super::common::{Wire, remaining};
use super::network::{Accepted, CertificateDer, Credentials, Dialed, Dialer, Listener, Mutual};
use crate::database::replicated::MESSAGE_BYTES;
use crate::replication::{COMMAND_BYTES, image_envelope};
use hyper_transport::congestion::{BbrConfig, Congestion};
use hyper_transport::tls::{ALPN as TRANSPORT_ALPN, Tls};
use hyper_transport::{
    Authenticated, Classes, Config, Directory, Endpoint, Event, Limits, PeerId, REPLY_ACK_DELAY,
    Refusal,
};
use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::time::{Duration, Instant};

/// A class of message between nodes, most urgent first (DISTRIBUTED.md item 14.5, P0 to P3):
/// hyper-transport serves a lower class before a higher one and keeps a credit reserve for the
/// classes above each.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Class {
    /// P0, control and liveness: heartbeats and votes. Rank 0, which hyper-transport's
    /// `LoadShedder` never sheds, so an election is neither queued behind the classes below nor
    /// refused while a node sheds load.
    Control,
    /// P1, interactive OLTP: a client's request and its result.
    Query,
    /// P2, the replication stream: appends; a commit rides its append.
    Replication,
    /// P3, bulk: snapshots and repair.
    Bulk,
}

/// A kind of message between nodes. Its wire code ([`Amphora::kind_code`]) is a format value:
/// codes are only ever appended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Kind {
    Heartbeat,
    Vote,
    Append,
    Query,
    Snapshot,
    Repair,
}

/// A sender's role, as the receiving node's directory names its certificate: the two item 14.5's
/// transport tells apart. The other roles of DISTRIBUTED.md's topology (`--role resolver`, `log`,
/// `cache`, `chunk`) join as the items that build them add the kinds they send.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Role {
    /// A voting member of a group: every kind.
    Member,
    /// A gateway that serves clients: queries alone.
    Gateway,
}

/// Amphora's messages as hyper-transport classes them.
#[derive(Clone, Copy, Debug)]
pub struct Amphora;

/// The longest head a message carries: the control plane's largest message, a heartbeat
/// (hyper-liveness `MAX_BYTES`). What is larger travels as a body.
pub const HEAD_MAX: usize = hyper_liveness::MAX_BYTES;

/// Format (hyper-raft `wire.rs`): a vote's record, the longest a vote or its answer is: a message
/// record's fixed bytes, its incarnation and end, and the one context a vote carries, the
/// leadership transfer's (`proto::CAMPAIGN_TRANSFER`). A vote carries no entry and no image.
const VOTE_BYTES: usize = hyper_raft::wire::MESSAGE_RECORD_FIXED_BYTES
    .saturating_add(hyper_raft::wire::MESSAGE_TOLD_BYTES)
    .saturating_add(hyper_raft::proto::CAMPAIGN_TRANSFER.len());

const fn larger(a: usize, b: usize) -> usize {
    if a > b { a } else { b }
}

/// The largest body of a class, from what that class carries.
const fn body_max(class: Class) -> usize {
    match class {
        Class::Control => larger(hyper_liveness::MAX_BYTES, VOTE_BYTES),
        Class::Query => larger(amphora_api::REQUEST_MAX, amphora_api::RESULT_MAX),
        Class::Replication => MESSAGE_BYTES,
        // P3: a snapshot or a repair moves as pieces of one command's pages each, in an image's
        // envelope (replication.rs `image_envelope`: what an image's encoding adds to its pages).
        // A piece's Raft wire record adds its framing past that (replicated.rs `image_framing`,
        // which grows with the group's members), not counted here: a record carrying it takes
        // pages cut to the room its framing leaves (replicated.rs `image_within`), as the
        // replicated owner cuts an image to its own wire bound.
        Class::Bulk => COMMAND_BYTES.saturating_add(image_envelope(COMMAND_BYTES)),
    }
}

impl Classes for Amphora {
    type Class = Class;
    type Kind = Kind;
    type Role = Role;
    const RANKS: u8 = 4;

    fn rank(class: Class) -> u8 {
        match class {
            Class::Control => 0,
            Class::Query => 1,
            Class::Replication => 2,
            Class::Bulk => 3,
        }
    }

    fn class_of(kind: Kind, role: Role) -> Option<Class> {
        match (kind, role) {
            (Kind::Heartbeat | Kind::Vote, Role::Member) => Some(Class::Control),
            (Kind::Query, Role::Member | Role::Gateway) => Some(Class::Query),
            (Kind::Append, Role::Member) => Some(Class::Replication),
            (Kind::Snapshot | Kind::Repair, Role::Member) => Some(Class::Bulk),
            (
                Kind::Heartbeat | Kind::Vote | Kind::Append | Kind::Snapshot | Kind::Repair,
                Role::Gateway,
            ) => None,
        }
    }

    fn frame_bound(class: Class) -> u64 {
        u64::try_from(body_max(class).saturating_add(HEAD_MAX)).unwrap_or(u64::MAX)
    }

    fn kind_code(kind: Kind) -> u16 {
        match kind {
            Kind::Heartbeat => 1,
            Kind::Vote => 2,
            Kind::Append => 3,
            Kind::Query => 4,
            Kind::Snapshot => 5,
            Kind::Repair => 6,
        }
    }

    fn kind_of(code: u16) -> Option<Kind> {
        match code {
            1 => Some(Kind::Heartbeat),
            2 => Some(Kind::Vote),
            3 => Some(Kind::Append),
            4 => Some(Kind::Query),
            5 => Some(Kind::Snapshot),
            6 => Some(Kind::Repair),
            _ => None,
        }
    }
}

/// Why the transport refused a peer: the authorization half of hyper-transport's refusals.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AuthRefusal {
    /// The sender's role, as the receiver's directory names its certificate, may not send this
    /// kind (hyper-transport's [`Refusal::Kind`]).
    #[error("the sender's directory role may not send this kind of message")]
    RoleNotAuthorized,
    /// No member of the directory holds the peer's certificate ([`Refusal::Identity`]).
    #[error("the peer's certificate names no member of the directory")]
    UnknownPeer,
}

impl AuthRefusal {
    /// The authorization refusal `refusal` is, or `None` for one about something else.
    pub fn of(refusal: Refusal) -> Option<Self> {
        match refusal {
            Refusal::Kind => Some(Self::RoleNotAuthorized),
            Refusal::Identity => Some(Self::UnknownPeer),
            _ => None,
        }
    }
}

/// A node the directory knows: its certificate (DER), its peer id, its role, and the name its
/// certificate is checked against when it is dialed.
#[derive(Clone, Debug)]
pub struct Member {
    pub certificate: Vec<u8>,
    pub peer: PeerId,
    pub role: Role,
    pub name: String,
}

/// Why a directory could not be made.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DirectoryError {
    #[error("two members hold one certificate")]
    DuplicateCertificate,
    #[error("two members have peer id {0}")]
    DuplicatePeer(PeerId),
}

/// The nodes this node knows, each by its certificate: the role a sender has is the one named
/// here, on either path ([`Path`]). Its size is its membership's: a member is added or its
/// certificate rotated by [`Members::upsert`] and revoked by [`Members::remove`], which hold for
/// every connection identified after (a connection's peer is named once, at its handshake).
#[derive(Debug)]
pub struct Members {
    by_certificate: BTreeMap<Vec<u8>, (PeerId, Role)>,
    names: BTreeMap<PeerId, String>,
}

impl Members {
    /// The directory of `members`; two members with one certificate or one peer id are refused.
    pub fn new(members: impl IntoIterator<Item = Member>) -> Result<Self, DirectoryError> {
        let mut directory = Self {
            by_certificate: BTreeMap::new(),
            names: BTreeMap::new(),
        };
        for member in members {
            if directory.names.contains_key(&member.peer) {
                return Err(DirectoryError::DuplicatePeer(member.peer));
            }
            directory.upsert(member)?;
        }
        Ok(directory)
    }

    /// Adds `member`, or replaces the member of its peer id, whose old certificate then names no
    /// one: a rotation. A certificate another peer holds is refused, the directory unchanged.
    pub fn upsert(&mut self, member: Member) -> Result<(), DirectoryError> {
        if self
            .by_certificate
            .get(&member.certificate)
            .is_some_and(|(peer, _)| *peer != member.peer)
        {
            return Err(DirectoryError::DuplicateCertificate);
        }
        if self.names.contains_key(&member.peer) {
            self.remove(member.peer);
        }
        self.by_certificate
            .insert(member.certificate, (member.peer, member.role));
        self.names.insert(member.peer, member.name);
        Ok(())
    }

    /// Revokes the member of `peer`: its certificate names no one after. Whether it was a member.
    pub fn remove(&mut self, peer: PeerId) -> bool {
        self.by_certificate.retain(|_, (held, _)| *held != peer);
        self.names.remove(&peer).is_some()
    }

    /// The peer a TCP fallback connection this node accepted is from, and its role, by the rule
    /// QUIC's connections are admitted by ([`Members::admit`]); TLS verified its certificate under
    /// the roots, and the directory decides who holds it.
    fn accepted(&self, accepted: &Accepted) -> Result<(PeerId, Role), AuthRefusal> {
        let conn = accepted.conn().ok();
        self.admit(&Authenticated {
            certificate: leaf(conn.and_then(|conn| conn.peer_certificates())),
            protocol: conn
                .and_then(|conn| conn.alpn_protocol())
                .unwrap_or_default(),
            dialed: None,
        })
    }

    /// The role of the peer a TCP fallback connection this node dialed reached: the directory must
    /// name its certificate as `peer`, the one dialed ([`Members::admit`]).
    fn dialed(&self, dialed: &Dialed, peer: PeerId) -> Result<Role, AuthRefusal> {
        let conn = dialed.conn().ok();
        self.admit(&Authenticated {
            certificate: leaf(conn.and_then(|conn| conn.peer_certificates())),
            protocol: conn
                .and_then(|conn| conn.alpn_protocol())
                .unwrap_or_default(),
            dialed: Some(peer),
        })
        .map(|(_, role)| role)
    }

    /// A connection's peer and role as hyper-transport admits a QUIC connection (its
    /// `endpoint.rs`: [`Directory::identify`], then a dialed connection only as the peer dialed),
    /// or [`AuthRefusal::UnknownPeer`]: one rule for both paths.
    fn admit(&self, authenticated: &Authenticated<'_>) -> Result<(PeerId, Role), AuthRefusal> {
        self.holder(authenticated)
            .filter(|(peer, _)| authenticated.dialed.is_none_or(|dialed| dialed == *peer))
            .ok_or(AuthRefusal::UnknownPeer)
    }

    /// The member holding the certificate, for a connection on the transport's protocol alone: a
    /// peer that agreed another protocol with this node's TLS names no member here.
    fn holder(&self, authenticated: &Authenticated<'_>) -> Option<(PeerId, Role)> {
        if authenticated.protocol != TRANSPORT_ALPN {
            return None;
        }
        self.by_certificate.get(authenticated.certificate?).copied()
    }
}

/// A TLS peer's end-entity certificate: the first of its chain (RFC 8446 §4.4.2).
fn leaf<'a>(chain: Option<&'a [CertificateDer<'static>]>) -> Option<&'a [u8]> {
    chain.and_then(<[_]>::first).map(|leaf| leaf.as_ref())
}

/// The class `role` sends `kind` in, on either path, or the role refusal: the table QUIC's
/// receiver applies ([`Amphora::class_of`]), for a message the TCP fallback carries.
pub fn authorize(kind: Kind, role: Role) -> Result<Class, AuthRefusal> {
    Amphora::class_of(kind, role).ok_or(AuthRefusal::RoleNotAuthorized)
}

/// Why the TCP fallback refused a connection or a message.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TcpRefusal {
    /// The socket or the TLS handshake failed, or TLS refused the peer's certificate.
    #[error("the TCP fallback's connection: {0:?}")]
    Connection(amphora_api::Refusal),
    /// The directory names no member holding the peer's certificate, or the peer may not send
    /// the kind it opened.
    #[error(transparent)]
    Auth(#[from] AuthRefusal),
    /// A message opened with a code that names no kind ([`Amphora::kind_of`]).
    #[error("a message opened with kind code {0}, which names no kind")]
    UnknownKind(u16),
    /// A message's body is longer than its class's frame bound ([`Amphora::frame_bound`]),
    /// refused before a byte of it is read.
    #[error("a message's body of {length} bytes is past its class's frame bound of {bound}")]
    TooLarge { length: u64, bound: u64 },
    /// The connection was left mid-message: by a refusal or a failure on it, by a received
    /// message's body left unread, or by a read of the peer's end of it after a sent message.
    /// What it holds next is no message's start, so nothing more is read from it or written to
    /// it.
    #[error("the TCP fallback's connection was left mid-message")]
    Closed,
}

fn io_refusal(error: std::io::Error) -> TcpRefusal {
    TcpRefusal::Connection(match error.kind() {
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
            amphora_api::Refusal::Timeout
        }
        _ => amphora_api::Refusal::Unavailable(error.to_string()),
    })
}

/// The TCP fallback's listening side ([`Path::Tcp`]): mutual TLS on the transport's own protocol
/// name (hyper-transport's `tls::ALPN`), a connection kept only from a peer the directory names.
pub struct TcpListener(Listener);

/// The TCP fallback's dialing side ([`TcpListener`]).
pub struct TcpDialer(Dialer);

/// The TCP fallback's listening side for `credentials`.
pub fn tcp_listener(credentials: &Credentials) -> Result<TcpListener, amphora_api::Refusal> {
    credentials.listener(TRANSPORT_ALPN).map(TcpListener)
}

/// The TCP fallback's dialing side for `credentials`.
pub fn tcp_dialer(credentials: &Credentials) -> Result<TcpDialer, amphora_api::Refusal> {
    credentials.dialer(TRANSPORT_ALPN).map(TcpDialer)
}

impl TcpListener {
    /// `socket`, accepted, inside mutual TLS by `until`, from the peer `members` names holding
    /// its certificate, by the rule QUIC's connections are admitted by: a peer the directory
    /// does not name is refused [`AuthRefusal::UnknownPeer`] before a byte of its is read, and
    /// its connection's configuration goes back to the listener.
    pub fn accept(
        &self,
        members: &Members,
        socket: std::net::TcpStream,
        until: Instant,
    ) -> Result<TcpPeer<Accepted>, TcpRefusal> {
        let stream = self
            .0
            .accept(socket, until)
            .map_err(TcpRefusal::Connection)?;
        let (peer, role) = members.accepted(&stream)?;
        Ok(TcpPeer {
            stream,
            peer,
            role,
            broken: false,
        })
    }
}

impl TcpDialer {
    /// `socket`, connected to `peer`, inside mutual TLS by `until`: the server's certificate
    /// verified as naming `peer`'s name in `members` and held by `peer` there, as QUIC dials.
    /// A peer `members` does not name is refused [`AuthRefusal::UnknownPeer`] before the
    /// handshake.
    pub fn connect(
        &self,
        members: &Members,
        socket: std::net::TcpStream,
        peer: PeerId,
        until: Instant,
    ) -> Result<TcpPeer<Dialed>, TcpRefusal> {
        let server = members.server_name(peer).ok_or(AuthRefusal::UnknownPeer)?;
        let stream = self
            .0
            .connect(socket, server, until)
            .map_err(TcpRefusal::Connection)?;
        let role = members.dialed(&stream, peer)?;
        Ok(TcpPeer {
            stream,
            peer,
            role,
            broken: false,
        })
    }
}

/// A TCP fallback connection to a peer the directory named at its handshake, with the role it
/// gave it. A message opens with its kind's wire code ([`Amphora::kind_code`], two bytes
/// big-endian, as QUIC's head carries it) and its body's length (eight bytes big-endian), no more
/// than its class's frame bound ([`Amphora::frame_bound`]); its body follows.
pub struct TcpPeer<S> {
    stream: S,
    peer: PeerId,
    role: Role,
    /// Whether the connection was left mid-message ([`TcpRefusal::Closed`]).
    broken: bool,
}

impl<S> TcpPeer<S> {
    /// The peer, as the directory names its certificate.
    pub fn peer(&self) -> PeerId {
        self.peer
    }

    /// The peer's role, as the directory names its certificate.
    pub fn role(&self) -> Role {
        self.role
    }

    /// The connection, for how its handshake went.
    pub fn stream(&self) -> &S {
        &self.stream
    }
}

impl<C, F> TcpPeer<Mutual<C, F>>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    /// Sends a message of `kind` with `body` to the peer by `until`, each write and the flush held
    /// to what is left of it: the exchange its answer is read from and more is written on, each
    /// read and write held to `until` as well. A connection left mid-message is refused
    /// [`TcpRefusal::Closed`]. A failure sending leaves it so, as does the exchange after a failed
    /// read or write or a read of the peer's end of the connection.
    pub fn send(
        &mut self,
        kind: Kind,
        body: &[u8],
        until: Instant,
    ) -> Result<Sent<'_, Mutual<C, F>>, TcpRefusal> {
        if self.broken {
            return Err(TcpRefusal::Closed);
        }
        self.broken = true;
        // A length past u64's reads as its largest, which every class's bound refuses.
        let length = u64::try_from(body.len()).unwrap_or(u64::MAX).to_be_bytes();
        let code = Amphora::kind_code(kind).to_be_bytes();
        for bytes in [code.as_slice(), length.as_slice(), body] {
            write_all_within(&mut self.stream, bytes, until)?;
        }
        flush_within(&mut self.stream, until)?;
        Ok(Sent(Exchange {
            peer: self,
            until,
            failed: false,
        }))
    }

    /// The next message the peer opens by `until`, each read of its head held to what is left of
    /// it, its kind authorized for the peer's role ([`authorize`]) and its length held to its
    /// class's frame bound before a byte of its body is read: a kind the role may not send is
    /// refused [`AuthRefusal::RoleNotAuthorized`], as QUIC's receiver refuses it, and a longer body
    /// [`TcpRefusal::TooLarge`]. A refusal or a failure leaves the connection mid-message, as does
    /// the message's body left unread or a failed read or write on it: what comes next is refused
    /// [`TcpRefusal::Closed`], never read as a message.
    pub fn receive(&mut self, until: Instant) -> Result<Received<'_, Mutual<C, F>>, TcpRefusal> {
        if self.broken {
            return Err(TcpRefusal::Closed);
        }
        self.broken = true;
        let mut code = [0u8; 2];
        read_exact_within(&mut self.stream, &mut code, until)?;
        let code = u16::from_be_bytes(code);
        let kind = Amphora::kind_of(code).ok_or(TcpRefusal::UnknownKind(code))?;
        let class = authorize(kind, self.role)?;
        let mut length = [0u8; 8];
        read_exact_within(&mut self.stream, &mut length, until)?;
        let length = u64::from_be_bytes(length);
        let bound = Amphora::frame_bound(class);
        if length > bound {
            return Err(TcpRefusal::TooLarge { length, bound });
        }
        Ok(Received {
            kind,
            class,
            exchange: Exchange {
                peer: self,
                until,
                failed: false,
            },
            unread: length,
        })
    }
}

/// Each read and write on `stream` held to what is left of `until`.
fn within<C, F>(stream: &mut Mutual<C, F>, until: Instant) -> Result<(), TcpRefusal>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    let left = remaining(until).map_err(TcpRefusal::Connection)?;
    stream.read_within(left).map_err(io_refusal)?;
    stream.write_within(left).map_err(io_refusal)
}

/// `bytes` filled from `stream`, each read held to what is left of `until`.
fn read_exact_within<C, F>(
    stream: &mut Mutual<C, F>,
    bytes: &mut [u8],
    until: Instant,
) -> Result<(), TcpRefusal>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    let mut rest = bytes;
    while !rest.is_empty() {
        within(stream, until)?;
        let read = match stream.read(rest) {
            Ok(read) => read,
            // As `common::transfer` reads again: a read with a timeout installed ends EINTR,
            // having read nothing, after a signal's handler or a stop (signal(7)).
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(io_refusal(error)),
        };
        if read == 0 {
            return Err(io_refusal(std::io::ErrorKind::UnexpectedEof.into()));
        }
        rest = std::mem::take(&mut rest)
            .get_mut(read..)
            .ok_or_else(|| io_refusal(std::io::ErrorKind::InvalidData.into()))?;
    }
    Ok(())
}

/// `bytes` written whole to `stream`, each write held to what is left of `until`.
fn write_all_within<C, F>(
    stream: &mut Mutual<C, F>,
    bytes: &[u8],
    until: Instant,
) -> Result<(), TcpRefusal>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    let mut rest = bytes;
    while !rest.is_empty() {
        within(stream, until)?;
        let written = match stream.write(rest) {
            Ok(written) => written,
            // As `read_exact_within` reads again, a write interrupted having written nothing.
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(io_refusal(error)),
        };
        if written == 0 {
            return Err(io_refusal(std::io::ErrorKind::WriteZero.into()));
        }
        rest = rest
            .get(written..)
            .ok_or_else(|| io_refusal(std::io::ErrorKind::InvalidData.into()))?;
    }
    Ok(())
}

/// `stream` flushed, the flush held to what is left of `until`.
fn flush_within<C, F>(stream: &mut Mutual<C, F>, until: Instant) -> Result<(), TcpRefusal>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    loop {
        within(stream, until)?;
        match stream.flush() {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            flushed => return flushed.map_err(io_refusal),
        }
    }
}

/// A connection's stream past a message's head, each read and write held to `until`, and
/// whether one failed.
struct Exchange<'a, S> {
    peer: &'a mut TcpPeer<S>,
    until: Instant,
    failed: bool,
}

impl<C, F> Exchange<'_, Mutual<C, F>>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    /// `result`, marking the exchange failed when it is an error other than an interruption.
    fn noted<T>(&mut self, result: std::io::Result<T>) -> std::io::Result<T> {
        if let Err(error) = &result
            && error.kind() != std::io::ErrorKind::Interrupted
        {
            self.failed = true;
        }
        result
    }

    fn held(&mut self) -> std::io::Result<()> {
        let left =
            remaining(self.until).map_err(|_| std::io::Error::from(std::io::ErrorKind::TimedOut));
        let left = self.noted(left)?;
        let held = self.peer.stream.read_within(left);
        self.noted(held)?;
        let held = self.peer.stream.write_within(left);
        self.noted(held)
    }

    /// A read into `buf`; one that finds the peer's end of the connection fails the exchange.
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.held()?;
        let read = self.peer.stream.read(buf);
        let read = self.noted(read)?;
        if read == 0 {
            self.failed = true;
        }
        Ok(read)
    }

    /// A write of `buf`; one of nothing is done at once, as TLS's write of nothing waits on a
    /// read of the peer, and one that writes nothing of more fails the exchange.
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.held()?;
        let written = self.peer.stream.write(buf);
        let written = self.noted(written)?;
        if written == 0 {
            self.failed = true;
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.held()?;
        let flushed = self.peer.stream.flush();
        self.noted(flushed)
    }
}

/// A message a TCP fallback peer opened, authorized: its kind, the class it is served in, and
/// its body, read to its length and no further, with the stream it is answered on, each read and
/// write held to the deadline it was received by. Dropped with its body unread or after a failed
/// read or write, it leaves its connection mid-message ([`TcpRefusal::Closed`]).
pub struct Received<'a, S> {
    pub kind: Kind,
    pub class: Class,
    exchange: Exchange<'a, S>,
    unread: u64,
}

impl<C, F> std::io::Read for Received<'_, Mutual<C, F>>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let room = usize::try_from(self.unread)
            .unwrap_or(usize::MAX)
            .min(buf.len());
        let Some(buf) = buf.get_mut(..room) else {
            return Ok(0);
        };
        if buf.is_empty() {
            return Ok(0);
        }
        let read = self.exchange.read(buf)?;
        if read == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        self.unread = self
            .unread
            .saturating_sub(u64::try_from(read).unwrap_or(u64::MAX));
        Ok(read)
    }
}

impl<C, F> std::io::Write for Received<'_, Mutual<C, F>>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.exchange.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.exchange.flush()
    }
}

impl<S> Drop for Received<'_, S> {
    fn drop(&mut self) {
        self.exchange.peer.broken = self.unread != 0 || self.exchange.failed;
    }
}

/// A message sent to a TCP fallback peer: the stream its answer is read from and more is written
/// on, each read and write held to the deadline it was sent by. Dropped after a failed read or
/// write, or after a read of the peer's end of the connection, it leaves its connection
/// mid-message ([`TcpRefusal::Closed`]). An answer carries no head of its own, so a caller that
/// sends on the connection again reads the whole answer it expects before letting this go.
pub struct Sent<'a, S>(Exchange<'a, S>);

impl<C, F> std::io::Read for Sent<'_, Mutual<C, F>>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl<C, F> std::io::Write for Sent<'_, Mutual<C, F>>
where
    Mutual<C, F>: std::io::Read + std::io::Write,
{
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

impl<S> Drop for Sent<'_, S> {
    fn drop(&mut self) {
        self.0.peer.broken = self.0.failed;
    }
}

impl Directory for Members {
    type Role = Role;

    fn identify(&mut self, authenticated: &Authenticated<'_>) -> Option<(PeerId, Role)> {
        self.holder(authenticated)
    }

    fn server_name(&self, peer: PeerId) -> Option<&str> {
        self.names.get(&peer).map(String::as_str)
    }
}

/// A node's endpoint between nodes, over a budget `B`.
pub type Node<B> = Endpoint<Amphora, B, Members>;

/// RFC 9002 §6.2.2: "the initial RTT SHOULD be set to 333 milliseconds".
const INITIAL_RTT: Duration = Duration::from_millis(333);

/// QUIC's idle timeout: three probe timeouts (RFC 9000 §10.1) of a path with no round trip
/// measured yet. RFC 9002 §6.2.1: PTO = smoothed_rtt + max(4 × rttvar, kGranularity) +
/// max_ack_delay; before a sample, smoothed_rtt is kInitialRtt and rttvar half of it (§6.2.2,
/// §5.3), so 4 × rttvar is twice kInitialRtt and dwarfs kGranularity's 1 ms; max_ack_delay is
/// RFC 9000 §18.2's default (hyper-transport's [`REPLY_ACK_DELAY`]). A dial nothing answers ends
/// here, and its peer moves to TCP ([`path_of`]).
pub const IDLE_TIMEOUT: Duration = INITIAL_PTO.saturating_mul(3);

/// RFC 9002 §6.2.1's probe timeout of a path with no round trip measured yet (see
/// [`IDLE_TIMEOUT`]).
const INITIAL_PTO: Duration = INITIAL_RTT
    .saturating_add(INITIAL_RTT.saturating_mul(2))
    .saturating_add(REPLY_ACK_DELAY);

/// How long a quiet connection waits to ping: one of the idle timeout's three initial probe
/// timeouts, so a live path's peer hears this side twice before its idle timeout passes, and on a
/// dead path this side's own unacknowledged ping arms the probe timeouts the path-degrading
/// detection counts, an idle acceptor's as a dialer's (RFC 9000 §10.1.2: an endpoint keeping a
/// quiet connection open sends ack-eliciting packets before its idle timeout).
pub const KEEP_ALIVE: Duration = INITIAL_PTO;

/// The congestion controller between nodes: BBR, which keeps a bulk flood's standing queue off a
/// vote's path where CUBIC fills the bottleneck's buffer (S14.5.1, measured in hyper-sim on a
/// shaped 1 Gbps link under 16 bulk flows of 8 MiB: vote p99 1.12–1.13× idle under BBR with
/// BBRv3's ProbeBW, hyper-raft's vendor patch 0014, the flood's goodput 977 Mbit/s; 1.24–1.29×
/// under BBRv1's, 3.97× under CUBIC, 1,006× under Copa; reports/swarm-p14-0b-5-quic,
/// reports/swarm-p14-5-bbrv3-s1451).
pub fn congestion() -> Congestion {
    Congestion::Bbr(BbrConfig::default())
}

/// The configuration of a node's endpoint: `tls` (hyper-transport's endpoint holds early data off
/// on both sides of it, `max_early_data_size` 0, so a resumed session never replays a request),
/// the node's `role`, `limits` with the idle timeout [`IDLE_TIMEOUT`], the keep-alive
/// [`KEEP_ALIVE`] and the head bound [`HEAD_MAX`] (a longer head is refused,
/// `Refusal::FrameBound`; what is longer travels as a body), and [`congestion`].
pub fn config(tls: Tls, role: Role, limits: Limits) -> Config<Role> {
    Config {
        tls,
        role,
        limits: Limits {
            idle_timeout: IDLE_TIMEOUT,
            keep_alive: Some(KEEP_ALIVE),
            max_head: u32::try_from(HEAD_MAX).unwrap_or(u32::MAX),
            ..limits
        },
        congestion: congestion(),
    }
}

/// Which path carries a peer's exchanges.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Path {
    /// QUIC, over UDP.
    Quic,
    /// Mutual TLS over TCP (`transport::network`), with the same post-quantum groups and suites.
    Tcp,
}

/// The path an endpoint event moves its peer to, or `None` for an event that says nothing of the
/// path. A dial nothing answered ([`Event::Unreachable`] with no refusal: the path, a timeout or a
/// reset; RFC 9000 §10.1), or a connection none of whose sends were acknowledged for four probe
/// timeouts or that timed out or was reset with neither side closing it ([`Event::Degrading`],
/// RFC 9002 §6.2, hyper-transport's `path_lost`), moves to TCP; a connection up or acknowledging
/// again moves back. A refusal either side said, of an identity or a bound, moves nothing: TCP
/// would be refused the same.
pub fn path_of<C: Classes>(event: &Event<C>) -> Option<(PeerId, Path)> {
    match event {
        Event::Unreachable {
            peer,
            refusal: None,
        }
        | Event::Degrading { peer, .. } => Some((*peer, Path::Tcp)),
        Event::Connected { peer, .. } | Event::Progressing { peer, .. } => {
            Some((*peer, Path::Quic))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KINDS: [Kind; 6] = [
        Kind::Heartbeat,
        Kind::Vote,
        Kind::Append,
        Kind::Query,
        Kind::Snapshot,
        Kind::Repair,
    ];

    /// S14.5.4: each kind's wire code reads back as the kind, and no other code names one.
    #[test]
    fn s14_5_4_kind_codes_round_trip_and_unknown_codes_name_nothing() {
        for kind in KINDS {
            assert_eq!(Amphora::kind_of(Amphora::kind_code(kind)), Some(kind));
        }
        assert_eq!(Amphora::kind_of(0), None);
        assert_eq!(Amphora::kind_of(7), None);
    }

    /// S14.5.4 and DISTRIBUTED.md item 14.5's classes: a gateway sends queries alone, at P1; a
    /// member's heartbeats and votes are P0, its queries P1, its appends P2, its snapshots and
    /// repairs P3.
    #[test]
    fn s14_5_4_the_class_table() {
        let gateway: Vec<_> = KINDS
            .iter()
            .map(|k| Amphora::class_of(*k, Role::Gateway))
            .collect();
        assert_eq!(
            gateway,
            vec![None, None, None, Some(Class::Query), None, None]
        );
        let member: Vec<_> = KINDS
            .iter()
            .map(|k| Amphora::class_of(*k, Role::Member))
            .collect();
        assert_eq!(
            member,
            vec![
                Some(Class::Control),
                Some(Class::Control),
                Some(Class::Replication),
                Some(Class::Query),
                Some(Class::Bulk),
                Some(Class::Bulk),
            ]
        );
        let ranks: Vec<_> = [
            Class::Control,
            Class::Query,
            Class::Replication,
            Class::Bulk,
        ]
        .map(Amphora::rank)
        .to_vec();
        assert_eq!(ranks, vec![0, 1, 2, 3]);
    }

    /// Each class's frame bound holds the largest message it carries, and the control class's no
    /// more than a vote or a heartbeat: a P0 frame fits QUIC's smallest datagram, 1,200 bytes
    /// (RFC 9000 §14), so an append's 32 MiB is never P0.
    #[test]
    fn s14_5_4_frame_bounds_hold_each_class_message() {
        let bound = |class| usize::try_from(Amphora::frame_bound(class)).unwrap();
        assert!(bound(Class::Control) >= hyper_liveness::MAX_BYTES);
        assert!(bound(Class::Control) >= VOTE_BYTES);
        assert!(bound(Class::Control) < 1_200, "{}", bound(Class::Control));
        assert!(bound(Class::Replication) >= MESSAGE_BYTES);
        assert!(bound(Class::Query) >= amphora_api::REQUEST_MAX);
        assert!(bound(Class::Query) >= amphora_api::RESULT_MAX);
        assert!(bound(Class::Bulk) >= COMMAND_BYTES);
    }

    /// RFC 9000 §10.1 and RFC 9002 §6.2: three probe timeouts of 333 + 666 + 25 ms.
    #[test]
    fn s14_5_3_idle_timeout_is_three_initial_probe_timeouts() {
        assert_eq!(IDLE_TIMEOUT, Duration::from_millis(3 * (333 + 666 + 25)));
    }

    /// S14.5.4: a refused kind is the role refusal; an unknown certificate is the identity one.
    #[test]
    fn s14_5_4_refusals_map_to_auth_refusals() {
        assert_eq!(
            AuthRefusal::of(Refusal::Kind),
            Some(AuthRefusal::RoleNotAuthorized)
        );
        assert_eq!(
            AuthRefusal::of(Refusal::Identity),
            Some(AuthRefusal::UnknownPeer)
        );
        assert_eq!(AuthRefusal::of(Refusal::NotConnected), None);
    }

    /// A directory with a repeated peer id or certificate is refused, not silently merged.
    #[test]
    fn a_directory_refuses_duplicates() {
        let member = |certificate: &[u8], peer| Member {
            certificate: certificate.to_vec(),
            peer,
            role: Role::Member,
            name: format!("node-{peer}"),
        };
        assert_eq!(
            Members::new([member(b"a", 1), member(b"b", 1)]).err(),
            Some(DirectoryError::DuplicatePeer(1))
        );
        assert_eq!(
            Members::new([member(b"a", 1), member(b"a", 2)]).err(),
            Some(DirectoryError::DuplicateCertificate)
        );
    }

    fn member(certificate: &[u8], peer: PeerId, role: Role) -> Member {
        Member {
            certificate: certificate.to_vec(),
            peer,
            role,
            name: format!("node-{peer}"),
        }
    }

    fn on<'a>(protocol: &'a [u8], certificate: &'a [u8]) -> Authenticated<'a> {
        Authenticated {
            certificate: Some(certificate),
            protocol,
            dialed: None,
        }
    }

    /// S14.5.4: a member's certificate names it on the transport's protocol alone; on another
    /// protocol, or with a certificate no member holds, it names no one.
    #[test]
    fn s14_5_4_a_certificate_names_a_member_on_the_transports_protocol_alone() {
        let mut members = Members::new([member(b"a", 1, Role::Member)]).unwrap();
        assert_eq!(
            members.identify(&on(TRANSPORT_ALPN, b"a")),
            Some((1, Role::Member))
        );
        assert_eq!(members.identify(&on(b"amphora-owner", b"a")), None);
        assert_eq!(members.identify(&on(TRANSPORT_ALPN, b"z")), None);
    }

    /// A rotation replaces a member's certificate, the old one naming no one after; a revocation
    /// leaves its certificate naming no one; a certificate another peer holds is refused, the
    /// directory unchanged.
    #[test]
    fn a_member_is_rotated_and_revoked() {
        let mut members = Members::new([
            member(b"a", 1, Role::Member),
            member(b"b", 2, Role::Gateway),
        ])
        .unwrap();
        members.upsert(member(b"a2", 1, Role::Member)).unwrap();
        assert_eq!(members.identify(&on(TRANSPORT_ALPN, b"a")), None);
        assert_eq!(
            members.identify(&on(TRANSPORT_ALPN, b"a2")),
            Some((1, Role::Member))
        );
        assert_eq!(
            members.upsert(member(b"b", 3, Role::Member)),
            Err(DirectoryError::DuplicateCertificate)
        );
        assert_eq!(
            members.identify(&on(TRANSPORT_ALPN, b"b")),
            Some((2, Role::Gateway))
        );
        assert!(members.remove(2));
        assert!(!members.remove(2));
        assert_eq!(members.identify(&on(TRANSPORT_ALPN, b"b")), None);
        assert_eq!(members.server_name(2), None);
        assert_eq!(members.server_name(1), Some("node-1"));
    }

    /// S14.5.4: on the TCP fallback a gateway may send queries alone, at P1, and a member votes
    /// at P0.
    #[test]
    fn s14_5_4_authorize_holds_a_gateway_to_queries() {
        assert_eq!(authorize(Kind::Vote, Role::Member), Ok(Class::Control));
        assert_eq!(authorize(Kind::Query, Role::Gateway), Ok(Class::Query));
        assert_eq!(
            authorize(Kind::Vote, Role::Gateway),
            Err(AuthRefusal::RoleNotAuthorized)
        );
    }

    /// REV-P14-5-R2 #3 and #6, do: a node the authority certified but node 2's directory does
    /// not name dials node 2's TCP fallback and opens a query; then node 1, a member, does three
    /// times in turn, each connection dropped once its query is answered. Expect: the stranger
    /// refused `UnknownPeer` and its query never answered; node 1 answered each time; and neither
    /// node 2's listener nor node 1's dialer ever built a configuration past its first, the
    /// refused connection's having come back to the listener.
    #[test]
    fn a_refused_tcp_fallback_peer_costs_its_side_no_configuration() {
        use std::io::{Read, Write};
        let pki = crate::transport::network::Pki::new();
        let (one, two, three) = (
            pki.credentials("node-1"),
            pki.credentials("node-2"),
            pki.credentials("node-3"),
        );
        let named = |credentials: &Credentials, peer| Member {
            certificate: credentials.chain.first().unwrap().to_vec(),
            peer,
            role: Role::Member,
            name: format!("node-{peer}"),
        };
        let members = Members::new([named(&one, 1), named(&two, 2)]).unwrap();
        let listener = tcp_listener(&two).unwrap();
        let (dialer, stranger) = (tcp_dialer(&one).unwrap(), tcp_dialer(&three).unwrap());
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap();
        let until = || Instant::now() + Duration::from_secs(60);
        let ask = |dialing: &TcpDialer| -> Result<u8, TcpRefusal> {
            let socket = std::net::TcpStream::connect(address).unwrap();
            let mut peer = dialing.connect(&members, socket, 2, until())?;
            let mut stream = peer.send(Kind::Query, &[7], until())?;
            let io = |e: std::io::Error| {
                TcpRefusal::Connection(amphora_api::Refusal::Unavailable(e.to_string()))
            };
            let mut byte = [0u8; 1];
            stream.read_exact(&mut byte).map_err(io)?;
            Ok(byte[0])
        };
        let served = std::thread::scope(|scope| {
            let served = scope.spawn(|| {
                (0..4)
                    .map(|_| -> Result<PeerId, TcpRefusal> {
                        let (accepted, _) = socket.accept().unwrap();
                        let mut peer = listener.accept(&members, accepted, until())?;
                        let mut received = peer.receive(until())?;
                        let mut byte = [0u8; 1];
                        received.read_exact(&mut byte).unwrap();
                        received.write_all(&byte).unwrap();
                        received.flush().unwrap();
                        drop(received);
                        Ok(peer.peer())
                    })
                    .collect::<Vec<_>>()
            });
            assert!(ask(&stranger).is_err());
            for _ in 0..3 {
                assert_eq!(ask(&dialer), Ok(7));
            }
            served.join().unwrap()
        });
        assert_eq!(
            served,
            vec![
                Err(TcpRefusal::Auth(AuthRefusal::UnknownPeer)),
                Ok(1),
                Ok(1),
                Ok(1)
            ]
        );
        assert_eq!(listener.0.configurations_built(), Ok(1));
        assert_eq!(dialer.0.configurations_built(), Ok(1));
    }

    /// S14.5.3: only a path that answered nothing moves a peer to TCP; a refusal moves nothing.
    #[test]
    fn s14_5_3_only_silence_moves_a_peer_to_tcp() {
        let silent: Event<Amphora> = Event::Unreachable {
            peer: 2,
            refusal: None,
        };
        let refused: Event<Amphora> = Event::Unreachable {
            peer: 2,
            refusal: Some(Refusal::Identity),
        };
        let degrading: Event<Amphora> = Event::Degrading { peer: 3, epoch: 1 };
        let progressing: Event<Amphora> = Event::Progressing { peer: 3, epoch: 1 };
        assert_eq!(path_of(&silent), Some((2, Path::Tcp)));
        assert_eq!(path_of(&refused), None);
        assert_eq!(path_of(&degrading), Some((3, Path::Tcp)));
        assert_eq!(path_of(&progressing), Some((3, Path::Quic)));
    }
}
