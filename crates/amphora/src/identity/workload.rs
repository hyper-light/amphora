//! The SPIFFE Workload API's X.509 SVID, taken at the boundary (SPIFFE Workload API standard,
//! `X509SVID`: `spiffe_id`, `x509_svid` as concatenated DER leaf first, `x509_svid_key` as PKCS#8
//! DER, `bundle` as concatenated DER). The shell that speaks to a SPIRE agent's socket or named
//! pipe hands each update here; this core keeps the newest one that verifies.

use hyper_tls::crypto::aws_lc_rs::sign::any_supported_type;
use hyper_tls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

use super::spiffe::{SpiffeId, TrustBundle, TrustDomain};
use super::{IdentityError, IdentitySource, Svid, SvidRequest, der};

/// One X.509 SVID as the Workload API delivers it.
#[derive(Debug, Clone, Copy)]
pub struct WorkloadUpdate<'a> {
    pub spiffe_id: &'a str,
    pub x509_svid: &'a [u8],
    pub x509_svid_key: &'a [u8],
    pub bundle: &'a [u8],
}

/// The newest verified SVID an operator's SPIRE delivered.
#[derive(Debug)]
pub struct SpiffeWorkloadSource {
    trust_domain: TrustDomain,
    current: Option<Svid>,
}

impl SpiffeWorkloadSource {
    #[must_use]
    pub const fn new(trust_domain: TrustDomain) -> Self {
        Self {
            trust_domain,
            current: None,
        }
    }

    /// Takes `update` if it is whole and consistent at `now_secs`: the chain and bundle split into
    /// certificates, the key loads, the chain verifies against the bundle, and the stated SPIFFE
    /// ID is the leaf's. A refused update leaves the current SVID in place.
    ///
    /// # Errors
    /// [`IdentityError::Der`], [`IdentityError::KeyRejected`], a verification refusal, or
    /// [`IdentityError::WorkloadIdMismatch`].
    pub fn accept(
        &mut self,
        update: &WorkloadUpdate<'_>,
        now_secs: u64,
    ) -> Result<(), IdentityError> {
        let id = SpiffeId::parse(update.spiffe_id)?;
        let chain = der::split_certificates(update.x509_svid)?;
        let roots = der::split_certificates(update.bundle)?;
        let key = PrivatePkcs8KeyDer::from(update.x509_svid_key.to_vec());
        any_supported_type(&PrivateKeyDer::Pkcs8(key.clone_key()))
            .map_err(|_| IdentityError::KeyRejected)?;
        let bundle = TrustBundle::new(self.trust_domain.clone(), &roots)?;
        let peer = bundle.verify(&chain, now_secs)?;
        if peer.id() != &id {
            return Err(IdentityError::WorkloadIdMismatch);
        }
        let leaf = chain.first().ok_or(IdentityError::EmptyChain)?;
        let (_, not_after_secs) = der::validity_secs(leaf)?;
        self.current = Some(Svid {
            id,
            chain,
            key,
            bundle: roots,
            not_after_secs,
        });
        Ok(())
    }
}

impl IdentitySource for SpiffeWorkloadSource {
    /// The newest accepted SVID when it names `request.id` and is unexpired at `request.now_secs`.
    fn svid(&mut self, request: &SvidRequest) -> Result<Svid, IdentityError> {
        match &self.current {
            None => Err(IdentityError::NoCurrentSvid),
            Some(svid) if svid.id != request.id => Err(IdentityError::WorkloadIdMismatch),
            Some(svid) if request.now_secs > svid.not_after_secs => {
                Err(IdentityError::NoCurrentSvid)
            }
            Some(svid) => Ok(svid.duplicate()),
        }
    }
}
