//! The owner transport between machines (CP-T1.9, T-T1.9.R18; docs/design/reshard.md, decision
//! "The transport between machines"): a node's endpoint on a network address, for the pulls of a
//! move's new group and the steps of a transaction across groups on another machine.
//!
//! Authentication is the replicated transport's (hyper-transport's `Tls::mutual`): mutual TLS 1.3,
//! each side presenting a certificate from the deployment's authority and verifying the other's
//! against its roots, with the node provider's groups and suites and no early data. Nothing rests
//! on a shared file. The owner protocol then runs inside the TLS stream unchanged, its greeting's
//! capability exported from the TLS session (RFC 8446 §7.5; RFC 5705), so each connection's
//! proofs bind it to that session and the same greeting serves the loopback endpoint and this one.
//! A network endpoint answers only a node's requests: a pull, a step, or a probe.
use super::{
    Error,
    common::{self, Owner, Pulls, Wire, remaining, unavailable},
    endpoint::{self, Stream},
    wire::{Answer, GREETING_MAX, Request},
};
use amphora_api::{self as api, Refusal};
use hyper_tls::{
    self as tls, ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection,
    StreamOwned,
    pki_types::ServerName,
    server::{NoServerSessionStorage, StoresServerSessions, WebPkiClientVerifier},
};
use std::{
    io::{Read, Write},
    net::SocketAddr,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, Instant},
};

pub use hyper_tls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

/// The application protocol both sides negotiate (RFC 7301), the owner protocol's own name: a peer
/// that speaks another is refused at the handshake. A format value.
pub const ALPN: &[u8] = b"amphora-owner";

/// The exporter label the greeting's capability is derived under (RFC 8446 §7.5): a format value.
const EXPORTER: &[u8] = b"EXPORTER-amphora-owner-capability";

/// A node's credentials, as the replicated transport takes them: its certificate chain (its own
/// first), its private key, and the authority's roots its peers' certificates chain to.
pub struct Credentials {
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    pub roots: Vec<CertificateDer<'static>>,
}

/// The key exchange groups between nodes: the hybrid post-quantum ones only, as hyper-quic's
/// `node_provider` names them for the replicated transport (hyper-raft docs/seal.md §10).
static KX_GROUPS: [&dyn tls::crypto::SupportedKxGroup; 3] = [
    tls::crypto::aws_lc_rs::kx_group::SECP384R1MLKEM1024,
    tls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
    tls::crypto::aws_lc_rs::kx_group::SECP256R1MLKEM768,
];

/// The TLS 1.3 suites between nodes, as hyper-quic's `node_provider` names them: 256-bit keys only,
/// AES-256-GCM first, then ChaCha20-Poly1305 (RFC 8446 §B.4).
static CIPHER_SUITES: [tls::SupportedCipherSuite; 2] = [
    tls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384,
    tls::crypto::aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
];

static PROVIDER: LazyLock<tls::crypto::CryptoProvider> =
    LazyLock::new(|| tls::crypto::CryptoProvider {
        cipher_suites: CIPHER_SUITES.to_vec(),
        kx_groups: KX_GROUPS.to_vec(),
        ..tls::crypto::aws_lc_rs::default_provider()
    });

fn refused(what: impl std::fmt::Display) -> Refusal {
    api::invalid("network credentials", &what.to_string())
}

impl Credentials {
    /// Credentials from PEM files: the chain (its own certificate first), the private key, and
    /// the roots.
    pub fn from_pem_files(
        chain: &std::path::Path,
        key: &std::path::Path,
        roots: &std::path::Path,
    ) -> Result<Self, Refusal> {
        use hyper_tls::pki_types::pem::PemObject;
        let certificates = |path: &std::path::Path| {
            CertificateDer::pem_file_iter(path)
                .map_err(refused)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(refused)
        };
        Ok(Self {
            chain: certificates(chain)?,
            key: PrivateKeyDer::from_pem_file(key).map_err(refused)?,
            roots: certificates(roots)?,
        })
    }

    fn roots(&self) -> Result<RootCertStore, Refusal> {
        let mut roots = RootCertStore::empty();
        for root in &self.roots {
            roots.add(root.clone()).map_err(refused)?;
        }
        if roots.is_empty() {
            return Err(refused("no roots"));
        }
        Ok(roots)
    }

    /// The listening side for the protocol `alpn`: its chain presented, a client's required under
    /// the roots.
    fn server(&self, alpn: &[u8]) -> Result<ServerConfig, Refusal> {
        let verifier = WebPkiClientVerifier::builder_with_provider(self.roots()?, &PROVIDER)
            .build()
            .map_err(refused)?;
        let mut config = ServerConfig::builder_with_provider(&PROVIDER)
            .with_protocol_versions(&[&tls::version::TLS13])
            .map_err(refused)?
            .with_client_cert_verifier(verifier)
            .with_single_cert(self.chain.clone(), self.key.clone_key())
            .map_err(refused)?;
        config.alpn_protocols = vec![alpn.to_vec()];
        config.max_early_data_size = 0;
        Ok(config)
    }

    /// The dialing side for the protocol `alpn`: the server verified under the roots, this node's
    /// chain presented.
    fn client(&self, alpn: &[u8]) -> Result<ClientConfig, Refusal> {
        let mut config = ClientConfig::builder_with_provider(&PROVIDER)
            .with_protocol_versions(&[&tls::version::TLS13])
            .map_err(refused)?
            .with_root_certificates(self.roots()?)
            .with_client_auth_cert(self.chain.clone(), self.key.clone_key())
            .map_err(refused)?;
        config.alpn_protocols = vec![alpn.to_vec()];
        config.enable_early_data = false;
        Ok(config)
    }
}

impl Credentials {
    fn duplicate(&self) -> Self {
        Self {
            chain: self.chain.clone(),
            key: self.key.clone_key(),
            roots: self.roots.clone(),
        }
    }
}

/// The sessions every configuration of a listening side shares (RFC 8446 §2.2, §4.6.1): hyper-tls
/// keeps a configuration's sessions in the configuration and drives a connection with its
/// configuration borrowed mutably, so connections accepted at once, each under its own
/// configuration, resume whatever ticket their clients offer only through a store their
/// configurations share. A poisoned lock keeps and gives no session, which costs a later
/// connection a full handshake and never gives one session to two. A dialing side's
/// configurations keep their own: hyper-tls resumes a ticket only under the verifier and
/// credentials of the configuration it was made under, and drops one offered under another.
#[derive(Debug)]
struct Shared(Arc<Mutex<Box<dyn StoresServerSessions>>>);

impl Shared {
    fn new(store: Box<dyn StoresServerSessions>) -> Self {
        Self(Arc::new(Mutex::new(store)))
    }

    /// Another configuration's hold on the same store.
    fn handle(&self) -> Self {
        Self(Arc::clone(&self.0))
    }

    fn with<R>(&self, use_store: impl FnOnce(&mut dyn StoresServerSessions) -> R) -> Option<R> {
        let mut store = self.0.lock().ok()?;
        Some(use_store(store.as_mut()))
    }
}

impl StoresServerSessions for Shared {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> bool {
        self.with(|store| store.put(key, value)).unwrap_or(false)
    }

    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.with(|store| store.get(key)).flatten()
    }

    fn take(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        self.with(|store| store.take(key)).flatten()
    }

    fn can_cache(&self) -> bool {
        self.with(|store| store.can_cache()).unwrap_or(false)
    }
}

/// The TLS configurations one side's ended connections handed back, each for a later
/// connection: a connection holds its configuration mutably until it ends ([`Mutual`]), and
/// building one parses the side's key and builds its verifier. A dial resumes in one round trip,
/// its handshake without the certificate chain, with the tickets of the configuration it takes,
/// and a listener resumes any ticket it issued ([`Shared`]), so connections made at once each
/// resume once their side has had as many at once before. Every connection hands its
/// configuration back when it ends, however it ends, and a configuration is built only when none
/// is kept, that is when every one built is with an open connection: so `built` never passes the
/// most connections the side has had open at once, each holding a descriptor of the process's
/// budget, and `kept` never passes `built`. Early data stays off in every configuration
/// (`max_early_data_size` 0), so a resumed session replays nothing.
struct Spare<T>(Mutex<Configs<T>>);

struct Configs<T> {
    kept: Vec<T>,
    built: usize,
}

impl<T> Spare<T> {
    /// Keeping `first`, the side's first configuration, built as its credentials were checked.
    fn holding(first: T) -> Self {
        Self(Mutex::new(Configs {
            kept: vec![first],
            built: 1,
        }))
    }

    fn configs(&self) -> Result<std::sync::MutexGuard<'_, Configs<T>>, Refusal> {
        self.0
            .lock()
            .map_err(|_| unavailable("the kept TLS configurations' lock is poisoned"))
    }

    /// A kept configuration, or one `build` makes when none is kept.
    fn take(&self, build: impl FnOnce() -> Result<T, Refusal>) -> Result<T, Refusal> {
        if let Some(config) = self.configs()?.kept.pop() {
            return Ok(config);
        }
        let config = build()?;
        let mut configs = self.configs()?;
        configs.built = configs
            .built
            .checked_add(1)
            .ok_or_else(|| unavailable("the TLS configurations built overflow their count"))?;
        Ok(config)
    }

    /// Keeps `config`, one whose connection could not be made, for a later connection, and gives
    /// `refusal`, the connection's outcome whatever keeping came to ([`Spare::handed_back`]).
    fn kept<R>(&self, config: T, refusal: Refusal) -> Result<R, Refusal> {
        self.handed_back(config);
        Err(refusal)
    }

    /// Keeps `config`, an ended connection's, for a later connection. What keeping came to is
    /// told and never the connection's outcome: a completed answer, or the connection's own
    /// refusal (`Error::UnknownOutcome` among them), is its caller's to act on. Keeping fails
    /// only on the configurations' lock poisoned, which refuses the side's next connection at its
    /// take.
    fn handed_back(&self, config: T) {
        if let Err(error) = self.keep(config) {
            tracing::warn!(target: "amphora.transport", event = "configuration_not_kept", %error);
        }
    }

    fn keep(&self, config: T) -> Result<(), Refusal> {
        let mut configs = self.configs()?;
        if configs.kept.len() < configs.built {
            configs.kept.push(config);
        }
        Ok(())
    }
}

/// A connection inside mutual TLS ([`Listener::accept`], [`Dialer::connect`]): its TLS
/// connection `C`, its configuration `F` and its socket. However it ends (finished, refused
/// after its handshake, or dropped by its owner), it hands its configuration and the sessions
/// that holds back to its side ([`Spare`]), so the side's next connection resumes and builds
/// nothing.
pub struct Mutual<C, F> {
    /// Empty only once the connection has ended, inside its `Drop`.
    stream: Option<StreamOwned<C, Stream, F>>,
    spare: Arc<Spare<F>>,
}

/// An accepted connection inside mutual TLS ([`Listener::accept`]).
pub type Accepted = Mutual<ServerConnection, ServerConfig>;

/// A dialed connection inside mutual TLS ([`Dialer::connect`]).
pub type Dialed = Mutual<ClientConnection, ClientConfig>;

fn ended() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::NotConnected,
        "the mutual TLS connection has ended",
    )
}

impl<C, F> Mutual<C, F> {
    fn new(stream: StreamOwned<C, Stream, F>, spare: &Arc<Spare<F>>) -> Self {
        Self {
            stream: Some(stream),
            spare: Arc::clone(spare),
        }
    }

    fn stream(&mut self) -> std::io::Result<&mut StreamOwned<C, Stream, F>> {
        self.stream.as_mut().ok_or_else(ended)
    }

    /// The TLS connection: its peer's certificates, its protocol, how its handshake went.
    pub fn conn(&self) -> Result<&C, Refusal> {
        self.stream
            .as_ref()
            .map(|stream| &stream.conn)
            .ok_or_else(|| unavailable(ended()))
    }

    /// The configuration the connection was made under.
    pub fn config(&self) -> Result<&F, Refusal> {
        self.stream
            .as_ref()
            .map(|stream| &stream.config)
            .ok_or_else(|| unavailable(ended()))
    }
}

impl<C, F> Drop for Mutual<C, F> {
    fn drop(&mut self) {
        if let Some(stream) = self.stream.take() {
            self.spare.handed_back(stream.config);
        }
    }
}

impl<C, F> Read for Mutual<C, F>
where
    StreamOwned<C, Stream, F>: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.stream()?.read(buf)
    }
}

impl<C, F> Write for Mutual<C, F>
where
    StreamOwned<C, Stream, F>: Write,
{
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.stream()?.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stream()?.flush()
    }
}

impl<C, F> Wire for Mutual<C, F>
where
    Self: Read + Write,
{
    fn read_within(&mut self, within: Duration) -> std::io::Result<()> {
        self.stream()?.sock.set_read_timeout(Some(within))
    }
    fn write_within(&mut self, within: Duration) -> std::io::Result<()> {
        self.stream()?.sock.set_write_timeout(Some(within))
    }
}

/// What a node dials its peers with ([`super::Nodes::network`]): the owner protocol's dialer,
/// its credentials checked once when the peers are made.
pub(super) struct Dial(Dialer);

impl std::fmt::Debug for Dial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Dial")
    }
}

impl Dial {
    pub(super) fn new(credentials: &Credentials) -> Result<Self, Refusal> {
        credentials.dialer(ALPN).map(Self)
    }
}

fn handshake_error(error: std::io::Error) -> Refusal {
    if matches!(
        error.kind(),
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
    ) {
        Refusal::Timeout
    } else {
        unavailable(format_args!("network handshake: {error}"))
    }
}

/// The handshake driven to its end by `until`, then the protocol `alpn` checked: a peer that
/// speaks another is refused.
macro_rules! agreed {
    ($stream:expr, $until:expr, $alpn:expr) => {{
        let stream = $stream;
        while stream.conn.is_handshaking() {
            let within = remaining($until)?;
            stream
                .sock
                .set_read_timeout(Some(within))
                .map_err(unavailable)?;
            stream
                .sock
                .set_write_timeout(Some(within))
                .map_err(unavailable)?;
            stream
                .conn
                .complete_io(&mut stream.sock, &mut stream.config)
                .map_err(handshake_error)?;
        }
        if stream.conn.alpn_protocol() != Some($alpn) {
            return Err(api::invalid(
                "network handshake",
                "the peer speaks another protocol",
            ));
        }
    }};
}

/// The handshake driven to its end by `until`, then the protocol checked and the greeting's
/// capability exported from the session.
macro_rules! handshake {
    ($stream:expr, $until:expr) => {{
        let stream = $stream;
        agreed!(&mut *stream, $until, ALPN);
        stream
            .conn
            .export_keying_material([0u8; 32], EXPORTER, None)
            .map_err(unavailable)?
    }};
}

/// The listening side of mutual TLS for another protocol than the owner's, under this transport's
/// rules (versions, groups, suites, no early data): a member's links in `amphora serve`
/// (CP-T1.13), and the transport between nodes where UDP is lost (transport/quic.rs, `Path::Tcp`).
/// A connection takes a configuration an ended one handed back ([`Mutual`]), and every
/// configuration shares the listener's sessions, so a client that resumes is resumed ([`Spare`]).
pub struct Listener {
    credentials: Credentials,
    alpn: Vec<u8>,
    sessions: Shared,
    spare: Arc<Spare<ServerConfig>>,
}

/// The dialing side of mutual TLS for another protocol than the owner's ([`Listener`]). A dial
/// takes a configuration an ended one handed back ([`Mutual`]), and resumes its session
/// ([`Spare`]).
pub struct Dialer {
    credentials: Credentials,
    alpn: Vec<u8>,
    spare: Arc<Spare<ClientConfig>>,
}

impl Credentials {
    /// The listening side of mutual TLS for the protocol `alpn` (RFC 7301), these credentials
    /// checked once here. Its sessions are kept in the store its first configuration was built
    /// with, hyper-tls's own.
    pub fn listener(&self, alpn: &[u8]) -> Result<Listener, Refusal> {
        let mut first = self.server(alpn)?;
        let sessions = Shared::new(std::mem::replace(
            &mut first.session_storage,
            Box::new(NoServerSessionStorage {}),
        ));
        first.session_storage = Box::new(sessions.handle());
        Ok(Listener {
            credentials: self.duplicate(),
            alpn: alpn.to_vec(),
            sessions,
            spare: Arc::new(Spare::holding(first)),
        })
    }

    /// The dialing side of mutual TLS for the protocol `alpn` (RFC 7301), these credentials
    /// checked once here.
    pub fn dialer(&self, alpn: &[u8]) -> Result<Dialer, Refusal> {
        Ok(Dialer {
            credentials: self.duplicate(),
            alpn: alpn.to_vec(),
            spare: Arc::new(Spare::holding(self.client(alpn)?)),
        })
    }
}

impl Listener {
    /// A configuration for the next connection: one a finished connection handed back, or one
    /// built sharing the listener's sessions.
    fn config(&self) -> Result<ServerConfig, Refusal> {
        self.spare.take(|| {
            let mut config = self.credentials.server(&self.alpn)?;
            config.session_storage = Box::new(self.sessions.handle());
            Ok(config)
        })
    }

    /// `socket`, accepted, inside mutual TLS by `until`: the peer's certificate verified under the
    /// roots and the protocol agreed, or refused.
    pub fn accept(&self, socket: std::net::TcpStream, until: Instant) -> Result<Accepted, Refusal> {
        let config = self.config()?;
        let connection = match ServerConnection::new(&config) {
            Ok(connection) => connection,
            Err(error) => return self.spare.kept(config, unavailable(error)),
        };
        let mut accepted = Mutual::new(StreamOwned::new(connection, config, socket), &self.spare);
        agreed!(
            accepted.stream().map_err(unavailable)?,
            until,
            self.alpn.as_slice()
        );
        Ok(accepted)
    }
}

impl Dialer {
    /// A configuration for the next dial: one an ended dial handed back, or one built.
    fn config(&self) -> Result<ClientConfig, Refusal> {
        self.spare.take(|| self.credentials.client(&self.alpn))
    }

    /// `socket`'s TLS connection to `server`, its handshake not yet begun.
    fn dial(
        &self,
        socket: std::net::TcpStream,
        server: ServerName<'static>,
    ) -> Result<Dialed, Refusal> {
        let mut config = self.config()?;
        match ClientConnection::new(&mut config, server) {
            Ok(connection) => Ok(Mutual::new(
                StreamOwned::new(connection, config, socket),
                &self.spare,
            )),
            Err(error) => self.spare.kept(config, unavailable(error)),
        }
    }

    /// `socket`, connected to the server whose certificate names `server` (a DNS name or an IP
    /// address), inside mutual TLS by `until`: verified under the roots and the protocol agreed,
    /// or refused.
    pub fn connect(
        &self,
        socket: std::net::TcpStream,
        server: &str,
        until: Instant,
    ) -> Result<Dialed, Refusal> {
        let mut dialed = self.dial(socket, name(server)?)?;
        agreed!(
            dialed.stream().map_err(unavailable)?,
            until,
            self.alpn.as_slice()
        );
        Ok(dialed)
    }

    #[cfg(test)]
    pub(crate) fn configurations_built(&self) -> Result<usize, Refusal> {
        Ok(self.spare.configs()?.built)
    }
}

#[cfg(test)]
impl Listener {
    pub(crate) fn configurations_built(&self) -> Result<usize, Refusal> {
        Ok(self.spare.configs()?.built)
    }
}

/// A network endpoint listening at `address` (port 0: the system's choice), its connections
/// authenticated by `credentials`, a step served by `acquire`'s database and a pull by `pulls`.
pub(super) fn listen(
    address: SocketAddr,
    credentials: &Credentials,
    acquire: impl Fn() -> Option<crate::database::Database> + Send + Sync + 'static,
    pulls: Option<Arc<Pulls>>,
) -> Result<(Owner, SocketAddr), Refusal> {
    let tls = credentials.listener(ALPN)?;
    let listener = endpoint::listener(address)?;
    let address = listener.local_addr().map_err(unavailable)?;
    let owner = Owner::accept(
        listener,
        (),
        Arc::new(move |socket, _waits| {
            let started = Instant::now();
            let greeting_until = started.checked_add(GREETING_MAX).ok_or(Refusal::Timeout)?;
            let mut stream = tls.accept(socket, greeting_until)?;
            let token = stream
                .conn()?
                .export_keying_material([0u8; 32], EXPORTER, None)
                .map_err(unavailable)?;
            // The greeting's clock starts once the handshake is done: the client asks for its
            // lifetime after its own handshake, so counted from the accept the owner's deadline
            // would fall a handshake before the client's, and the owner would drop a connection
            // the client still waits on.
            serve(
                &mut stream,
                &token,
                &acquire,
                pulls.as_deref(),
                Instant::now(),
            )
        }),
    )?;
    Ok((owner, address))
}

/// One node's request on an authenticated connection: a pull, a step, or a probe. Anything else is
/// the loopback endpoint's to serve, and is refused here.
fn serve<S: Wire>(
    stream: &mut S,
    token: &[u8; 32],
    acquire: &dyn Fn() -> Option<crate::database::Database>,
    pulls: Option<&Pulls>,
    started: Instant,
) -> Result<(), Refusal> {
    let (until, version) = common::greet_owner(stream, token, started, GREETING_MAX)?;
    let answer = match common::read(stream, until)? {
        Request::Probe => Ok(Answer::Done),
        Request::Pull(pull) => common::pulled(pulls, &pull, until),
        Request::Step {
            here,
            carried,
            envelope,
        } => match acquire() {
            Some(database) => common::stepped(&database, here, carried, envelope, version, until),
            None => Err(unavailable("owner is draining")),
        },
        _ => Err(api::invalid(
            "network request",
            "a network endpoint answers only a node's pulls, steps and probes",
        )),
    };
    common::send(
        stream,
        &common::encode(&answer, super::wire::FRAME_MAX)?,
        until,
    )
}

/// `request` to the endpoint at `address`, whose certificate names `name`: one authenticated
/// connection and one request, as at the loopback endpoint.
pub(super) fn request(
    dial: &Dial,
    address: SocketAddr,
    name: &ServerName<'static>,
    request: Request,
    until: Instant,
    heard: impl FnOnce(u32) -> Result<(), Refusal>,
) -> Result<Answer, Error> {
    remaining(until)?;
    let auth_until = until.min(
        Instant::now()
            .checked_add(GREETING_MAX)
            .ok_or(Refusal::Timeout)?,
    );
    let socket =
        Stream::connect_timeout(&address, remaining(auth_until)?).map_err(handshake_error)?;
    socket.set_nodelay(true).map_err(unavailable)?;
    let Dial(dialer) = dial;
    let mut stream = dialer.dial(socket, name.clone())?;
    let version = (|| -> Result<u32, Refusal> {
        let token = handshake!(stream.stream().map_err(unavailable)?, auth_until);
        let version = common::greet_client(&mut stream, &token, until, auth_until)?;
        heard(version)?;
        Ok(version)
    })()?;
    common::exchange(&mut stream, request, version, until)
}

/// A server name as a certificate carries it: a DNS name or an IP address.
pub(super) fn name(name: &str) -> Result<ServerName<'static>, Refusal> {
    ServerName::try_from(name.to_owned()).map_err(refused)
}

/// The deployment's authority in tests: one root, one certificate per name (Ed25519, as the
/// replicated transport's tests issue them).
#[cfg(test)]
pub(crate) struct Pki {
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
    root: Vec<u8>,
}

#[cfg(test)]
impl Pki {
    pub(crate) fn new() -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let root = params.self_signed(&key).unwrap().der().to_vec();
        Self {
            issuer: rcgen::Issuer::new(params, key),
            root,
        }
    }

    /// A node's credentials for `name` under this authority.
    pub(crate) fn credentials(&self, name: &str) -> Credentials {
        let params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap();
        let certificate = params.signed_by(&key, &self.issuer).unwrap();
        Credentials {
            chain: vec![CertificateDer::from(certificate.der().to_vec())],
            key: PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            roots: vec![CertificateDer::from(self.root.clone())],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::groups::{Peers, Pull, Pulled};
    use crate::reshard::NodeId;
    use crate::transport::{HANG, Node, Nodes};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn any() -> SocketAddr {
        "127.0.0.1:0".parse().unwrap()
    }

    fn until() -> Instant {
        Instant::now() + HANG
    }

    fn pull() -> Pull {
        Pull::Export {
            from: crate::reshard::GroupId(0),
            rest: None,
            first: true,
            positions: 1,
        }
    }

    /// A node endpoint at a network address whose pulls are counted and answered `Changed(None)`.
    fn node(pki: &Pki, name: &str) -> (Node, Arc<AtomicUsize>) {
        let served = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&served);
        let node = Node::listen(any(), &pki.credentials(name), move |_, _, _| {
            counted.fetch_add(1, Ordering::SeqCst);
            Ok(Pulled::Changed(None))
        })
        .unwrap();
        (node, served)
    }

    /// T-T1.9.R18: a pull crosses a network address under mutual TLS from one authority.
    #[test]
    fn t_t1_9_r18_a_pull_crosses_the_network_under_mutual_tls() {
        let pki = Pki::new();
        let (node, served) = node(&pki, "node-1");
        let address = node.address().unwrap();
        let nodes = Nodes::network(
            [(NodeId(1), address, "node-1".to_owned())],
            &pki.credentials("node-0"),
        )
        .unwrap();
        for _ in 0..3 {
            assert_eq!(
                nodes.pull(NodeId(1), &pull(), until()).unwrap(),
                Pulled::Changed(None)
            );
        }
        assert_eq!(served.load(Ordering::SeqCst), 3);
    }

    /// T-T1.9.R18, T-T1.12.X2: an 8 client over mutual TLS carries nanoseconds
    /// into a backed-up 9 owner and reads its nanosecond stamp in the v8 reply.
    #[test]
    fn a_version_8_network_step_keeps_its_clock_units() {
        use super::super::{auth, wire::*};
        use crate::backup::{Archive, CheckPolicy, ChunkGrowth, FolderBlobs};

        let dir = tempfile::tempdir().unwrap();
        let archive = Archive {
            blobs: Arc::new(FolderBlobs::open(&dir.path().join("archive"), 64 * 1024).unwrap()),
            prefix: "group".into(),
            clock: Arc::new(|| 1_000),
            memory: 32 * 1024,
            patience: HANG,
            check: CheckPolicy::Off,
            chunks: ChunkGrowth::Keep,
        };
        let (db, _sink) =
            crate::database::Database::open_backed_up(&dir.path().join("db"), archive, until())
                .unwrap();
        crate::xgroup::sql::prepare(&db, until()).unwrap();
        let pki = Pki::new();
        let owner = db.listen(any(), &pki.credentials("owner")).unwrap();
        let socket = Stream::connect(owner.address().unwrap()).unwrap();
        let dialer = pki.credentials("client").dialer(ALPN).unwrap();
        let mut stream = dialer.connect(socket, "owner", until()).unwrap();
        let token = stream
            .conn()
            .unwrap()
            .export_keying_material([0; 32], EXPORTER, None)
            .unwrap();
        let hello = Hello {
            version: 8,
            nonce: [1; 32],
            millis: SESSION_MAX.as_millis().try_into().unwrap(),
        };
        common::send(
            &mut stream,
            &common::encode(&hello, GREETING_FRAME_MAX).unwrap(),
            until(),
        )
        .unwrap();
        let challenge: Challenge = common::read(&mut stream, until()).unwrap();
        auth::verify(
            &token,
            true,
            &hello,
            &challenge.nonce,
            None,
            &challenge.proof,
        )
        .unwrap();
        let proof = auth::proof(&token, false, &hello, &challenge.nonce, None).unwrap();
        common::send(
            &mut stream,
            &common::encode(&proof, GREETING_FRAME_MAX).unwrap(),
            until(),
        )
        .unwrap();
        assert!(matches!(
            common::read::<Response, _>(&mut stream, until()).unwrap(),
            Ok(Answer::Ready)
        ));

        let ns = 301_001;
        let request = Request::Step {
            here: 0,
            carried: ns,
            envelope: crate::xgroup::Envelope {
                coordinator: 1,
                epoch: 0,
                floor: None,
                step: crate::xgroup::Step::Begin,
            },
        };
        common::send(
            &mut stream,
            &common::encode(&request, FRAME_MAX).unwrap(),
            until(),
        )
        .unwrap();
        let Ok(Answer::Stepped {
            reply: crate::xgroup::Reply::Epoch(1),
            latest: Some(latest),
        }) = common::read::<Response, _>(&mut stream, until()).unwrap()
        else {
            panic!("expected a version-8 step answer");
        };
        let micros = db.cross_clock(until()).unwrap().unwrap();
        assert!(
            micros >= ns.div_ceil(1_000) && micros < ns,
            "owner read {ns} ns as {micros} us"
        );
        assert!(
            latest >= ns && latest <= micros * 1_000,
            "v8 reply carried {latest} ns"
        );
    }

    /// T-T1.9.R18: a client from another authority, a server from another authority, and a
    /// server whose certificate names another node are each refused before any request is served.
    #[test]
    fn t_t1_9_r18_a_peer_outside_the_authority_or_misnamed_is_refused() {
        let pki = Pki::new();
        let other = Pki::new();
        let (listening, served) = node(&pki, "node-1");
        let address = listening.address().unwrap();
        let stranger = Nodes::network(
            [(NodeId(1), address, "node-1".to_owned())],
            &other.credentials("node-0"),
        )
        .unwrap();
        assert!(stranger.pull(NodeId(1), &pull(), until()).is_err());
        let misnamed = Nodes::network(
            [(NodeId(1), address, "node-2".to_owned())],
            &pki.credentials("node-0"),
        )
        .unwrap();
        assert!(misnamed.pull(NodeId(1), &pull(), until()).is_err());
        let (impostor, impostor_served) = node(&other, "node-1");
        let fooled = Nodes::network(
            [(NodeId(1), impostor.address().unwrap(), "node-1".to_owned())],
            &pki.credentials("node-0"),
        )
        .unwrap();
        assert!(fooled.pull(NodeId(1), &pull(), until()).is_err());
        assert_eq!(served.load(Ordering::SeqCst), 0);
        assert_eq!(impostor_served.load(Ordering::SeqCst), 0);
    }

    /// One connection through [`Listener`] and [`Dialer`] for `alpn`s, the listener's side
    /// echoing a byte: what each side ended with.
    fn crossed(
        listening: &Credentials,
        listens: &[u8],
        dialing: &Credentials,
        dials: &[u8],
        server: &str,
    ) -> (Result<(), Refusal>, Result<u8, Refusal>) {
        let listener = listening.listener(listens).unwrap();
        let dialer = dialing.dialer(dials).unwrap();
        let socket = std::net::TcpListener::bind(any()).unwrap();
        let address = socket.local_addr().unwrap();
        let accepted = std::thread::spawn(move || -> Result<(), Refusal> {
            let (accepted, _) = socket.accept().unwrap();
            let mut stream = listener.accept(accepted, until())?;
            let mut byte = [0u8; 1];
            stream.read_exact(&mut byte).map_err(unavailable)?;
            stream.write_all(&byte).map_err(unavailable)?;
            stream.flush().map_err(unavailable)
        });
        let dialed = (|| -> Result<u8, Refusal> {
            let socket = std::net::TcpStream::connect(address).map_err(unavailable)?;
            let mut stream = dialer.connect(socket, server, until())?;
            stream.write_all(&[7]).map_err(unavailable)?;
            stream.flush().map_err(unavailable)?;
            let mut byte = [0u8; 1];
            stream.read_exact(&mut byte).map_err(unavailable)?;
            Ok(byte[0])
        })();
        (accepted.join().unwrap(), dialed)
    }

    /// CP-T1.13: another protocol's mutual TLS under these rules ([`Credentials::listener`],
    /// [`Credentials::dialer`]): one authority's two sides that agree the protocol cross; a
    /// protocol the other side doesn't speak, a client from another authority, and a server
    /// whose certificate names another host are each refused.
    #[test]
    fn cp_t1_13_listener_and_dialer_take_their_protocol_and_the_authority() {
        let pki = Pki::new();
        let other = Pki::new();
        let (server, client) = (pki.credentials("member-1"), pki.credentials("member-2"));
        let serve: &[u8] = b"amphora-serve";
        let (accepted, dialed) = crossed(&server, serve, &client, serve, "member-1");
        assert!(accepted.is_ok(), "{accepted:?}");
        assert_eq!(dialed.unwrap(), 7);
        for (listening, listens, dialing, dials, name) in [
            (&server, serve, &client, ALPN, "member-1"),
            (
                &server,
                serve,
                &other.credentials("member-2"),
                serve,
                "member-1",
            ),
            (&server, serve, &client, serve, "member-3"),
        ] {
            let (accepted, dialed) = crossed(listening, listens, dialing, dials, name);
            assert!(
                accepted.is_err() && dialed.is_err(),
                "{accepted:?} {dialed:?}"
            );
        }
    }

    /// T-T1.9.R18: a network endpoint answers a node's requests only; a database request is the
    /// loopback endpoint's, refused here.
    #[test]
    fn t_t1_9_r18_a_network_endpoint_answers_only_a_nodes_requests() {
        let pki = Pki::new();
        let (node, _served) = node(&pki, "node-1");
        let dial = Dial::new(&pki.credentials("node-0")).unwrap();
        let address = node.address().unwrap();
        let named = name("node-1").unwrap();
        assert!(matches!(
            request(&dial, address, &named, Request::Probe, until(), |_| Ok(())),
            Ok(Answer::Done)
        ));
        assert!(matches!(
            request(&dial, address, &named, Request::Identity, until(), |_| Ok(
                ()
            )),
            Err(Error::Refused(_))
        ));
        assert!(matches!(
            request(
                &dial,
                address,
                &named,
                Request::Session,
                until(),
                |_| Ok(())
            ),
            Err(Error::Refused(_))
        ));
    }

    /// Lane P14-5-fix-r2, do: a node asks a peer twice through one dial; the peer completes each
    /// TLS handshake and closes before the greeting. Expect: each request is refused; the first
    /// handshake is full, and the refusal costs the dial none of its sessions, so the second
    /// resumes, as the peer's side says.
    #[test]
    fn a_request_refused_after_its_handshake_keeps_the_dials_sessions() {
        let pki = Pki::new();
        let listener = pki.credentials("node-1").listener(ALPN).unwrap();
        let socket = std::net::TcpListener::bind(any()).unwrap();
        let address = socket.local_addr().unwrap();
        let accepted = std::thread::spawn(move || {
            (0..2)
                .map(|_| {
                    let (accepted, _) = socket.accept().unwrap();
                    let stream = listener.accept(accepted, until()).unwrap();
                    stream.conn().unwrap().handshake_kind()
                })
                .collect::<Vec<_>>()
        });
        let dial = Dial::new(&pki.credentials("node-0")).unwrap();
        let named = name("node-1").unwrap();
        for _ in 0..2 {
            assert!(request(&dial, address, &named, Request::Probe, until(), |_| Ok(())).is_err());
        }
        assert_eq!(
            accepted.join().unwrap(),
            vec![
                Some(hyper_tls::HandshakeKind::Full),
                Some(hyper_tls::HandshakeKind::Resumed)
            ]
        );
    }

    /// REV-P14-5-R2 #6, do: a node asks a peer a probe, and while it is under way a thread
    /// panics holding the dial's kept configurations' lock. Expect: the probe's answer, as the
    /// peer gave it, never the lock's refusal of the configuration handed back; the dial's next
    /// request is refused, its take reading the poisoned lock.
    #[test]
    fn a_completed_answer_is_the_callers_whatever_handing_its_configuration_back_came_to() {
        let pki = Pki::new();
        let (node, _served) = node(&pki, "node-1");
        let dial = Dial::new(&pki.credentials("node-0")).unwrap();
        let address = node.address().unwrap();
        let named = name("node-1").unwrap();
        let poison = || {
            let Dial(dialer) = &dial;
            std::thread::scope(|scope| {
                let held = scope.spawn(|| {
                    let _configs = dialer.spare.0.lock().unwrap();
                    panic!("a thread panics holding the kept configurations' lock");
                });
                assert!(held.join().is_err());
            });
        };
        let answered = request(&dial, address, &named, Request::Probe, until(), |_| {
            poison();
            Ok(())
        });
        assert!(matches!(answered, Ok(Answer::Done)), "{:?}", answered.err());
        assert!(request(&dial, address, &named, Request::Probe, until(), |_| Ok(())).is_err());
    }
}
