//! Workload identity between nodes (docs/design/DISTRIBUTED.md, item 14.7): every peer presents a
//! short-lived X.509 SVID naming `spiffe://<trust_domain>/cell/<cell_id>/role/<role>/node/<node_id>`.
//!
//! - [`spiffe`]: the SPIFFE ID parser and the trust bundle that verifies a presented chain with
//!   rustls-webpki at a stated clock, yielding a [`spiffe::VerifiedSpiffePeer`] or a typed refusal.
//! - [`embedded_ca`]: the zero-configuration authority a cell runs itself: a root, a rotating
//!   intermediate, and SVIDs issued deterministically so every replica of the CA issues the same
//!   bytes.
//! - [`workload`]: the SPIFFE Workload API's X.509 SVID response, taken once at the boundary from
//!   whatever shell carries it (a SPIRE agent's socket or named pipe).
//! - [`rbac`]: which role may perform which cluster operation, with no default allow.
//! - [`rotator`]: the live credential slot whose readers see a rotation without taking a lock in
//!   the steady state, counting `amphora_daemon_tls_reloads_total`.
//!
//! Every core here is sans-IO: time is the caller's `now_secs` and key material the caller's seeds.

mod der;
pub mod embedded_ca;
pub mod rbac;
pub mod rotator;
pub mod spiffe;
pub mod workload;

use hyper_tls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};

use spiffe::{SpiffeId, SpiffeIdError};

/// An X.509 SVID and what a node needs to use it: the chain it presents (leaf first), the leaf's
/// private key, the trust anchors it verifies peers against, and the inclusive window in which
/// every certificate of the chain is valid. `Debug` elides the key (`PrivatePkcs8KeyDer`'s own).
#[derive(Debug)]
pub struct Svid {
    pub id: SpiffeId,
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivatePkcs8KeyDer<'static>,
    pub bundle: Vec<CertificateDer<'static>>,
    pub not_before_secs: u64,
    pub not_after_secs: u64,
}

impl Svid {
    /// A copy, private key included (`PrivatePkcs8KeyDer` is deliberately not `Clone`).
    #[must_use]
    pub fn duplicate(&self) -> Self {
        Self {
            id: self.id.clone(),
            chain: self.chain.clone(),
            key: self.key.clone_key(),
            bundle: self.bundle.clone(),
            not_before_secs: self.not_before_secs,
            not_after_secs: self.not_after_secs,
        }
    }
}

/// The identity a node asks for, at the caller's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SvidRequest {
    pub id: SpiffeId,
    pub now_secs: u64,
}

/// Where a node's SVIDs come from: the embedded CA, or an operator's SPIRE through the Workload
/// API. Sans-IO: the caller supplies the clock.
pub trait IdentitySource {
    /// The SVID for `request.id` valid at `request.now_secs`, or why there is none.
    ///
    /// # Errors
    /// The source's typed refusal: no current SVID, a foreign trust domain, or an issuance failure.
    fn svid(&mut self, request: &SvidRequest) -> Result<Svid, IdentityError>;
}

/// Why an identity was refused, issued nothing, or failed to verify.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum IdentityError {
    #[error("SPIFFE ID refused: {0}")]
    SpiffeId(#[from] SpiffeIdError),
    #[error("the peer presented no certificate")]
    EmptyChain,
    #[error("a trust bundle needs at least one root")]
    NoTrustAnchors,
    #[error("the certificate's validity ended before the verifying clock")]
    Expired,
    #[error("the certificate is not valid yet at the verifying clock")]
    NotYetValid,
    #[error("no trusted root issued the presented chain")]
    UnknownIssuer,
    #[error("rustls-webpki refused the certificate: {0}")]
    CertificateRejected(hyper_tls::Error),
    #[error("an X.509 SVID carries exactly one URI SAN; this one carries {found}")]
    UriSanCount { found: usize },
    #[error("the SPIFFE ID's trust domain is not the bundle's")]
    UntrustedDomain,
    #[error("malformed DER")]
    Der,
    #[error("the private key was refused")]
    KeyRejected,
    #[error("the signing key produced no Ed25519 signature")]
    SignFailed,
    #[error("the requested validity is empty or lies outside the issuing certificate's")]
    OutsideIssuerValidity,
    #[error("a time outside what X.509 encodes (1970 to 9999)")]
    TimeOutOfRange,
    #[error("the CA's serial numbers are exhausted")]
    SerialExhausted,
    #[error("no current SVID for the requested identity")]
    NoCurrentSvid,
    #[error("the Workload API's SPIFFE ID is not its certificate's")]
    WorkloadIdMismatch,
}
