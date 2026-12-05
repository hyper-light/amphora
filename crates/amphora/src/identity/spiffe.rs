//! SPIFFE IDs of the form `spiffe://<trust_domain>/cell/<cell_id>/role/<role>/node/<node_id>`,
//! parsed strictly once, and the trust bundle that turns a presented certificate chain into a
//! [`VerifiedSpiffePeer`] (SPIFFE-ID and X509-SVID standards, github.com/spiffe/spiffe/standards).

use std::fmt;
use std::time::Duration;

use hyper_tls::pki_types::{CertificateDer, UnixTime};
use hyper_tls::server::WebPkiClientVerifier;
use hyper_tls::server::danger::ClientCertVerifier;
use hyper_tls::{CertificateError, RootCertStore};

use super::{IdentityError, der};

/// SPIFFE-ID standard §2.3: implementations support SPIFFE IDs up to 2048 bytes and refuse longer.
const MAX_SPIFFE_ID_BYTES: usize = 2_048;
/// SPIFFE-ID standard §2.3: a trust domain name is at most 255 bytes (a DNS name's limit).
const MAX_TRUST_DOMAIN_BYTES: usize = 255;
const SCHEME: &str = "spiffe://";
/// `cell/<id>/role/<role>/node/<id>`.
const PATH_SEGMENTS: usize = 6;

/// Why a SPIFFE ID was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SpiffeIdError {
    #[error("longer than the SPIFFE-ID standard's 2048 bytes")]
    TooLong,
    #[error("not a spiffe:// URI")]
    Scheme,
    #[error("the trust domain is empty")]
    TrustDomainEmpty,
    #[error("the trust domain is longer than 255 bytes")]
    TrustDomainTooLong,
    #[error("the trust domain holds a byte other than a-z, 0-9, '.', '-' or '_'")]
    TrustDomainChar,
    #[error("an empty path segment (or a trailing slash)")]
    EmptySegment,
    #[error("a '.' or '..' path segment")]
    DotSegment,
    #[error("a path byte other than A-Z, a-z, 0-9, '.', '-' or '_'")]
    SegmentChar,
    #[error("the path is not cell/<id>/role/<role>/node/<id>")]
    Shape,
    #[error("a path label is not cell, role or node in that order")]
    Label,
    #[error("not one of the roles all, gateway, resolver, log, cache or chunk")]
    UnknownRole,
    #[error("an id that is not a canonical decimal in range")]
    Number,
}

/// The six roles one `amphora` binary runs as (DISTRIBUTED.md, item 15.1); `All` is every role
/// in one process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum NodeRole {
    All = 0,
    Gateway = 1,
    Resolver = 2,
    Log = 3,
    Cache = 4,
    Chunk = 5,
}

impl NodeRole {
    /// The role's path segment.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Gateway => "gateway",
            Self::Resolver => "resolver",
            Self::Log => "log",
            Self::Cache => "cache",
            Self::Chunk => "chunk",
        }
    }

    fn from_segment(segment: &str) -> Result<Self, SpiffeIdError> {
        match segment {
            "all" => Ok(Self::All),
            "gateway" => Ok(Self::Gateway),
            "resolver" => Ok(Self::Resolver),
            "log" => Ok(Self::Log),
            "cache" => Ok(Self::Cache),
            "chunk" => Ok(Self::Chunk),
            _ => Err(SpiffeIdError::UnknownRole),
        }
    }
}

/// A trust domain name as the SPIFFE-ID standard §2.1 allows it: lowercase letters, digits, '.',
/// '-' and '_'.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TrustDomain(String);

impl TrustDomain {
    /// # Errors
    /// [`SpiffeIdError`] naming the first rule the name breaks.
    pub fn parse(name: &str) -> Result<Self, SpiffeIdError> {
        if name.is_empty() {
            return Err(SpiffeIdError::TrustDomainEmpty);
        }
        if name.len() > MAX_TRUST_DOMAIN_BYTES {
            return Err(SpiffeIdError::TrustDomainTooLong);
        }
        if !name.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-' | b'_')
        }) {
            return Err(SpiffeIdError::TrustDomainChar);
        }
        Ok(Self(name.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A node's SPIFFE ID.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SpiffeId {
    trust_domain: TrustDomain,
    cell_id: u32,
    role: NodeRole,
    node_id: u64,
}

fn segment(text: &str) -> Result<&str, SpiffeIdError> {
    if text.is_empty() {
        return Err(SpiffeIdError::EmptySegment);
    }
    if text == "." || text == ".." {
        return Err(SpiffeIdError::DotSegment);
    }
    if !text
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(SpiffeIdError::SegmentChar);
    }
    Ok(text)
}

/// A canonical decimal: digits only, no leading zero but "0" itself, in range for `T`.
fn number<T: std::str::FromStr>(text: &str) -> Result<T, SpiffeIdError> {
    let canonical =
        text.bytes().all(|b| b.is_ascii_digit()) && (text == "0" || !text.starts_with('0'));
    if !canonical {
        return Err(SpiffeIdError::Number);
    }
    text.parse().map_err(|_| SpiffeIdError::Number)
}

impl SpiffeId {
    /// Parses `spiffe://<trust_domain>/cell/<cell_id>/role/<role>/node/<node_id>` and nothing else:
    /// no port, user info, query, fragment, percent-encoding, dot segment or trailing slash.
    ///
    /// # Errors
    /// [`SpiffeIdError`] naming the first rule the URI breaks.
    pub fn parse(uri: &str) -> Result<Self, SpiffeIdError> {
        if uri.len() > MAX_SPIFFE_ID_BYTES {
            return Err(SpiffeIdError::TooLong);
        }
        let rest = uri.strip_prefix(SCHEME).ok_or(SpiffeIdError::Scheme)?;
        let (domain, path) = match rest.split_once('/') {
            Some((domain, path)) => (domain, Some(path)),
            None => (rest, None),
        };
        let trust_domain = TrustDomain::parse(domain)?;
        let path = path.ok_or(SpiffeIdError::Shape)?;
        let mut parts: [&str; PATH_SEGMENTS] = [""; PATH_SEGMENTS];
        let mut count = 0_usize;
        for text in path.split('/') {
            let text = segment(text)?;
            let slot = parts.get_mut(count).ok_or(SpiffeIdError::Shape)?;
            *slot = text;
            count = count.checked_add(1).ok_or(SpiffeIdError::Shape)?;
        }
        match (count, parts) {
            (PATH_SEGMENTS, ["cell", cell, "role", role, "node", node]) => Ok(Self {
                trust_domain,
                cell_id: number(cell)?,
                role: NodeRole::from_segment(role)?,
                node_id: number(node)?,
            }),
            (PATH_SEGMENTS, _) => Err(SpiffeIdError::Label),
            _ => Err(SpiffeIdError::Shape),
        }
    }

    #[must_use]
    pub const fn trust_domain(&self) -> &TrustDomain {
        &self.trust_domain
    }

    #[must_use]
    pub const fn cell_id(&self) -> u32 {
        self.cell_id
    }

    #[must_use]
    pub const fn role(&self) -> NodeRole {
        self.role
    }

    #[must_use]
    pub const fn node_id(&self) -> u64 {
        self.node_id
    }

    /// The canonical URI: [`SpiffeId::parse`] of it returns this ID.
    #[must_use]
    pub fn to_uri(&self) -> String {
        self.to_string()
    }
}

impl fmt::Display for SpiffeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{SCHEME}{}/cell/{}/role/{}/node/{}",
            self.trust_domain.as_str(),
            self.cell_id,
            self.role.as_str(),
            self.node_id
        )
    }
}

/// A peer whose chain verified to a trusted root at the verifying clock and whose one URI SAN is
/// a SPIFFE ID in the bundle's trust domain. Only [`TrustBundle::verify`] makes one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VerifiedSpiffePeer {
    id: SpiffeId,
}

impl VerifiedSpiffePeer {
    #[must_use]
    pub const fn id(&self) -> &SpiffeId {
        &self.id
    }

    #[must_use]
    pub const fn trust_domain(&self) -> &TrustDomain {
        &self.id.trust_domain
    }

    #[must_use]
    pub const fn cell_id(&self) -> u32 {
        self.id.cell_id
    }

    #[must_use]
    pub const fn role(&self) -> NodeRole {
        self.id.role
    }

    #[must_use]
    pub const fn node_id(&self) -> u64 {
        self.id.node_id
    }
}

/// The roots a trust domain's peers are verified against, with rustls-webpki under the aws-lc-rs
/// provider's signature algorithms.
#[derive(Debug)]
pub struct TrustBundle {
    trust_domain: TrustDomain,
    verifier: Box<dyn ClientCertVerifier>,
}

impl TrustBundle {
    /// # Errors
    /// [`IdentityError::NoTrustAnchors`] for no roots, or the root rustls refused.
    pub fn new(
        trust_domain: TrustDomain,
        roots: &[CertificateDer<'_>],
    ) -> Result<Self, IdentityError> {
        let mut store = RootCertStore::empty();
        for root in roots {
            store
                .add(root.clone())
                .map_err(IdentityError::CertificateRejected)?;
        }
        if store.is_empty() {
            return Err(IdentityError::NoTrustAnchors);
        }
        let provider = hyper_tls::crypto::aws_lc_rs::default_provider();
        let verifier = WebPkiClientVerifier::builder_with_provider(store, &provider)
            .build()
            .map_err(|_| IdentityError::NoTrustAnchors)?;
        Ok(Self {
            trust_domain,
            verifier,
        })
    }

    /// Verifies `chain` (leaf first, then intermediates) at Unix second `now_secs`: signatures,
    /// validity windows, basic constraints and client-auth usage by rustls-webpki, then the leaf's
    /// one URI SAN as a SPIFFE ID of this bundle's trust domain.
    ///
    /// # Errors
    /// The typed refusal: [`IdentityError::Expired`], [`IdentityError::NotYetValid`],
    /// [`IdentityError::UnknownIssuer`], [`IdentityError::UriSanCount`],
    /// [`IdentityError::SpiffeId`], [`IdentityError::UntrustedDomain`], or rustls's own.
    pub fn verify(
        &self,
        chain: &[CertificateDer<'_>],
        now_secs: u64,
    ) -> Result<VerifiedSpiffePeer, IdentityError> {
        let (leaf, intermediates) = chain.split_first().ok_or(IdentityError::EmptyChain)?;
        let now = UnixTime::since_unix_epoch(Duration::from_secs(now_secs));
        self.verifier
            .verify_client_cert(leaf, intermediates, now)
            .map_err(refusal)?;
        let id = SpiffeId::parse(der::single_uri_san(leaf)?)?;
        if id.trust_domain != self.trust_domain {
            return Err(IdentityError::UntrustedDomain);
        }
        Ok(VerifiedSpiffePeer { id })
    }
}

fn refusal(error: hyper_tls::Error) -> IdentityError {
    match error {
        hyper_tls::Error::InvalidCertificate(
            CertificateError::Expired | CertificateError::ExpiredContext { .. },
        ) => IdentityError::Expired,
        hyper_tls::Error::InvalidCertificate(
            CertificateError::NotValidYet | CertificateError::NotValidYetContext { .. },
        ) => IdentityError::NotYetValid,
        hyper_tls::Error::InvalidCertificate(CertificateError::UnknownIssuer) => {
            IdentityError::UnknownIssuer
        }
        other => IdentityError::CertificateRejected(other),
    }
}
