//! The authority a cell runs itself when no SPIRE is there (DISTRIBUTED.md, item 14.7: Amphora's
//! embedded CA): an Ed25519 root, an intermediate that rotates under it, and short-lived X.509
//! SVIDs (X509-SVID standard §4) issued by the intermediate.
//!
//! Issuance is a deterministic function of the CA's state and the request: Ed25519 signatures are
//! deterministic (RFC 8032 §5.1.6), serials count up, and each leaf key is derived from the CA's
//! leaf-key secret, the serial and the SPIFFE ID (HMAC-SHA-256, RFC 2104). Every replica of the
//! CA's state machine therefore issues byte-identical SVIDs for the same requests.

use std::fmt;

use hmac::{Hmac, Mac};
use hyper_tls::SignatureScheme;
use hyper_tls::crypto::aws_lc_rs::sign::any_eddsa_type;
use hyper_tls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
use hyper_tls::sign::SigningKey;
use sha2::{Digest, Sha256};

use super::der::{self, BIT_STRING, BOOLEAN, INTEGER, OCTET_STRING, SEQUENCE, SET, UTF8_STRING};
use super::spiffe::{SpiffeId, TrustBundle, TrustDomain};
use super::{IdentityError, IdentitySource, Svid, SvidRequest};

/// AlgorithmIdentifier for Ed25519, parameters absent (RFC 8410 §3).
const ED25519_ALGORITHM: &[u8] = &[0x30, 0x05, 0x06, 0x03, 0x2B, 0x65, 0x70];
/// OneAsymmetricKey v1 for Ed25519 up to the 32 seed octets (RFC 8410 §7).
const ED25519_PKCS8_PREFIX: &[u8] = &[
    0x30, 0x2E, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2B, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
];
/// `version [0] EXPLICIT INTEGER 2` (v3, RFC 5280 §4.1.2.1).
const VERSION_V3: &[u8] = &[0xA0, 0x03, 0x02, 0x01, 0x02];
const OID_COMMON_NAME: &[u8] = &[0x06, 0x03, 0x55, 0x04, 0x03];
const OID_BASIC_CONSTRAINTS: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x13];
const OID_KEY_USAGE: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x0F];
const OID_EXT_KEY_USAGE: &[u8] = &[0x06, 0x03, 0x55, 0x1D, 0x25];
/// id-kp-serverAuth then id-kp-clientAuth (RFC 5280 §4.2.1.12), as one SEQUENCE.
const EKU_SERVER_AND_CLIENT_AUTH: &[u8] = &[
    0x30, 0x14, 0x06, 0x08, 0x2B, 0x06, 0x01, 0x05, 0x05, 0x07, 0x03, 0x01, 0x06, 0x08, 0x2B, 0x06,
    0x01, 0x05, 0x05, 0x07, 0x03, 0x02,
];
/// BasicConstraints `cA TRUE`, no path length (the root).
const BASIC_CA: &[u8] = &[0x30, 0x03, 0x01, 0x01, 0xFF];
/// BasicConstraints `cA TRUE, pathLenConstraint 0` (the intermediate signs only leaves).
const BASIC_CA_PATH_0: &[u8] = &[0x30, 0x06, 0x01, 0x01, 0xFF, 0x02, 0x01, 0x00];
/// BasicConstraints with `cA` at its DEFAULT FALSE, which DER omits (X509-SVID §4.1).
const BASIC_LEAF: &[u8] = &[0x30, 0x00];
/// KeyUsage keyCertSign | cRLSign (bits 5, 6; one unused bit), X509-SVID §4.3 for signing certs.
const KEY_USAGE_CA: &[u8] = &[0x03, 0x02, 0x01, 0x06];
/// KeyUsage digitalSignature (bit 0; seven unused bits), X509-SVID §4.3 for leaves.
const KEY_USAGE_LEAF: &[u8] = &[0x03, 0x02, 0x07, 0x80];
const CRITICAL: &[u8] = &[BOOLEAN, 0x01, 0xFF];
/// The label the leaf-key derivation is keyed under, so the secret derives nothing else.
const LEAF_KEY_LABEL: &[u8] = b"amphora identity leaf key v1";
/// X.520's upper bound on a commonName's length (RFC 5280 Appendix A, `ub-common-name`).
const UB_COMMON_NAME: usize = 64;

/// 32 bytes of secret key material from the caller's entropy. `Debug` never prints them.
#[derive(Clone)]
pub struct KeySeed([u8; 32]);

impl KeySeed {
    #[must_use]
    pub const fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
}

impl fmt::Debug for KeySeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("KeySeed(..)")
    }
}

/// What a CA is bootstrapped from: its trust domain, its key material, the root's and the first
/// intermediate's validity (Unix seconds, inclusive), and the lifetime of the SVIDs it issues.
#[derive(Debug, Clone)]
pub struct CaConfig {
    pub trust_domain: TrustDomain,
    pub root_seed: KeySeed,
    pub intermediate_seed: KeySeed,
    pub leaf_key_secret: KeySeed,
    pub not_before_secs: u64,
    pub root_not_after_secs: u64,
    pub intermediate_not_after_secs: u64,
    pub svid_ttl_secs: u64,
}

/// A signing certificate the CA holds.
#[derive(Debug)]
struct Authority {
    key: Box<dyn SigningKey>,
    name: Vec<u8>,
    certificate: CertificateDer<'static>,
    not_before_secs: u64,
    not_after_secs: u64,
}

/// The embedded CA's state: what its Raft group would replicate.
#[derive(Debug)]
pub struct EmbeddedCa {
    trust_domain: TrustDomain,
    root: Authority,
    intermediate: Authority,
    leaf_key_secret: KeySeed,
    svid_ttl_secs: u64,
    next_serial: u64,
}

/// What a certificate is for, which decides its extensions.
enum Profile<'a> {
    Root,
    Intermediate,
    Leaf { uri: &'a str },
}

fn pkcs8(seed: &[u8; 32]) -> PrivatePkcs8KeyDer<'static> {
    let mut der = Vec::with_capacity(ED25519_PKCS8_PREFIX.len().saturating_add(seed.len()));
    der.extend_from_slice(ED25519_PKCS8_PREFIX);
    der.extend_from_slice(seed);
    PrivatePkcs8KeyDer::from(der)
}

fn signing_key(seed: &[u8; 32]) -> Result<Box<dyn SigningKey>, IdentityError> {
    any_eddsa_type(&pkcs8(seed)).map_err(|_| IdentityError::KeyRejected)
}

fn public_key(key: &dyn SigningKey) -> Result<Vec<u8>, IdentityError> {
    key.public_key()
        .map(|spki| spki.as_ref().to_vec())
        .ok_or(IdentityError::KeyRejected)
}

/// `Name ::= SEQUENCE { SET { SEQUENCE { commonName, UTF8String } } }`.
fn name(common_name: &str) -> Result<Vec<u8>, IdentityError> {
    let mut attribute = OID_COMMON_NAME.to_vec();
    der::push_tlv(&mut attribute, UTF8_STRING, common_name.as_bytes())?;
    der::tlv(SEQUENCE, &der::tlv(SET, &der::tlv(SEQUENCE, &attribute)?)?)
}

/// A CA certificate's Name: `<what> <hex of its key's SHA-256>`, the hash cut to fit
/// `ub-common-name`. Distinct keys never share a subject, so a foreign CA's chain fails as an
/// unknown issuer, not as a bad signature.
fn ca_name(what: &str, spki: &[u8]) -> Result<Vec<u8>, IdentityError> {
    let digest = Sha256::digest(spki);
    let hex_room = UB_COMMON_NAME
        .checked_sub(what.len())
        .and_then(|room| room.checked_sub(1))
        .ok_or(IdentityError::Der)?;
    let id_bytes = hex_room
        .checked_div(2)
        .ok_or(IdentityError::Der)?
        .min(digest.len());
    let id = digest
        .get(..id_bytes)
        .ok_or(IdentityError::Der)?
        .iter()
        .fold(String::with_capacity(hex_room), |mut hex, byte| {
            hex.push_str(&format!("{byte:02x}"));
            hex
        });
    name(&format!("{what} {id}"))
}

/// A positive DER INTEGER, minimal (X.690 §8.3.2).
fn serial(value: u64) -> Result<Vec<u8>, IdentityError> {
    let octets = value.to_be_bytes();
    let leading = octets.iter().take_while(|octet| **octet == 0).count();
    let significant = octets.get(leading..).ok_or(IdentityError::Der)?;
    let mut contents = Vec::with_capacity(significant.len().saturating_add(1));
    if significant.first().is_none_or(|first| first & 0x80 != 0) {
        contents.push(0);
    }
    contents.extend_from_slice(significant);
    der::tlv(INTEGER, &contents)
}

fn extension(oid: &[u8], critical: bool, value: &[u8]) -> Result<Vec<u8>, IdentityError> {
    let mut contents = oid.to_vec();
    if critical {
        contents.extend_from_slice(CRITICAL);
    }
    der::push_tlv(&mut contents, OCTET_STRING, value)?;
    der::tlv(SEQUENCE, &contents)
}

fn extensions(profile: &Profile<'_>) -> Result<Vec<u8>, IdentityError> {
    let mut list = Vec::new();
    match profile {
        Profile::Root => {
            list.extend(extension(OID_BASIC_CONSTRAINTS, true, BASIC_CA)?);
            list.extend(extension(OID_KEY_USAGE, true, KEY_USAGE_CA)?);
        }
        Profile::Intermediate => {
            list.extend(extension(OID_BASIC_CONSTRAINTS, true, BASIC_CA_PATH_0)?);
            list.extend(extension(OID_KEY_USAGE, true, KEY_USAGE_CA)?);
        }
        Profile::Leaf { uri } => {
            list.extend(extension(OID_BASIC_CONSTRAINTS, true, BASIC_LEAF)?);
            list.extend(extension(OID_KEY_USAGE, true, KEY_USAGE_LEAF)?);
            list.extend(extension(
                OID_EXT_KEY_USAGE,
                false,
                EKU_SERVER_AND_CLIENT_AUTH,
            )?);
            let names = der::tlv(SEQUENCE, &der::tlv(der::URI_NAME, uri.as_bytes())?)?;
            // The leaf's subject is empty, so its SAN is critical (RFC 5280 §4.2.1.6).
            list.extend(extension(der::OID_SUBJECT_ALT_NAME, true, &names)?);
        }
    }
    der::tlv(der::EXTENSIONS, &der::tlv(SEQUENCE, &list)?)
}

/// Who signs a certificate: its key and its DER Name.
struct Issuer<'a> {
    key: &'a dyn SigningKey,
    name: &'a [u8],
}

/// What a certificate certifies: a DER Name and a SubjectPublicKeyInfo.
struct Subject<'a> {
    name: &'a [u8],
    spki: &'a [u8],
}

impl Authority {
    fn issuer(&self) -> Issuer<'_> {
        Issuer {
            key: self.key.as_ref(),
            name: &self.name,
        }
    }
}

/// One certificate: `subject` signed by `issuer` over the inclusive window
/// `[not_before_secs, not_after_secs]`.
fn sign(
    issuer: &Issuer<'_>,
    subject: &Subject<'_>,
    serial_number: u64,
    (not_before_secs, not_after_secs): (u64, u64),
    profile: &Profile<'_>,
) -> Result<CertificateDer<'static>, IdentityError> {
    let mut validity = der::encode_time(not_before_secs)?;
    validity.extend(der::encode_time(not_after_secs)?);
    let mut tbs = VERSION_V3.to_vec();
    tbs.extend(serial(serial_number)?);
    tbs.extend_from_slice(ED25519_ALGORITHM);
    tbs.extend_from_slice(issuer.name);
    der::push_tlv(&mut tbs, SEQUENCE, &validity)?;
    tbs.extend_from_slice(subject.name);
    tbs.extend_from_slice(subject.spki);
    tbs.extend(extensions(profile)?);
    let tbs = der::tlv(SEQUENCE, &tbs)?;
    let signature = issuer
        .key
        .choose_scheme(&[SignatureScheme::ED25519])
        .ok_or(IdentityError::SignFailed)?
        .sign(&tbs)
        .map_err(|_| IdentityError::SignFailed)?;
    let mut bits = Vec::with_capacity(signature.len().saturating_add(1));
    bits.push(0);
    bits.extend(signature);
    let mut certificate = tbs;
    certificate.extend_from_slice(ED25519_ALGORITHM);
    der::push_tlv(&mut certificate, BIT_STRING, &bits)?;
    Ok(CertificateDer::from(der::tlv(SEQUENCE, &certificate)?))
}

/// Whether `[not_before, not_after]` is non-empty and inside `issuer`'s window.
const fn within(issuer: &Authority, not_before: u64, not_after: u64) -> bool {
    not_before <= not_after
        && issuer.not_before_secs <= not_before
        && not_after <= issuer.not_after_secs
}

impl EmbeddedCa {
    /// Mints the self-signed root (serial 1) and the first intermediate (serial 2).
    ///
    /// # Errors
    /// [`IdentityError::OutsideIssuerValidity`] when the intermediate's window is empty or leaves
    /// the root's, or an encoding or key error.
    pub fn bootstrap(config: CaConfig) -> Result<Self, IdentityError> {
        let root_key = signing_key(&config.root_seed.0)?;
        let root_spki = public_key(root_key.as_ref())?;
        let root_name = ca_name("root", &root_spki)?;
        let window = (config.not_before_secs, config.root_not_after_secs);
        if window.0 > window.1 {
            return Err(IdentityError::OutsideIssuerValidity);
        }
        let root_certificate = sign(
            &Issuer {
                key: root_key.as_ref(),
                name: &root_name,
            },
            &Subject {
                name: &root_name,
                spki: &root_spki,
            },
            1,
            window,
            &Profile::Root,
        )?;
        let root = Authority {
            key: root_key,
            name: root_name,
            certificate: root_certificate,
            not_before_secs: window.0,
            not_after_secs: window.1,
        };
        let intermediate = Self::intermediate(
            &root,
            &config.intermediate_seed,
            2,
            (config.not_before_secs, config.intermediate_not_after_secs),
        )?;
        Ok(Self {
            trust_domain: config.trust_domain,
            root,
            intermediate,
            leaf_key_secret: config.leaf_key_secret,
            svid_ttl_secs: config.svid_ttl_secs,
            next_serial: 3,
        })
    }

    fn intermediate(
        root: &Authority,
        seed: &KeySeed,
        serial_number: u64,
        (not_before_secs, not_after_secs): (u64, u64),
    ) -> Result<Authority, IdentityError> {
        if !within(root, not_before_secs, not_after_secs) {
            return Err(IdentityError::OutsideIssuerValidity);
        }
        let key = signing_key(&seed.0)?;
        let spki = public_key(key.as_ref())?;
        let name = ca_name("intermediate", &spki)?;
        let certificate = sign(
            &root.issuer(),
            &Subject {
                name: &name,
                spki: &spki,
            },
            serial_number,
            (not_before_secs, not_after_secs),
            &Profile::Intermediate,
        )?;
        Ok(Authority {
            key,
            name,
            certificate,
            not_before_secs,
            not_after_secs,
        })
    }

    /// Replaces the intermediate with one from `seed` over `[not_before_secs, not_after_secs]`.
    /// SVIDs the old intermediate issued stay valid until they expire: peers trust the root.
    ///
    /// # Errors
    /// [`IdentityError::OutsideIssuerValidity`] when the window leaves the root's;
    /// [`IdentityError::SerialExhausted`].
    pub fn rotate_intermediate(
        &mut self,
        seed: KeySeed,
        not_before_secs: u64,
        not_after_secs: u64,
    ) -> Result<(), IdentityError> {
        let (serial_number, next_serial) = self.serials()?;
        self.intermediate = Self::intermediate(
            &self.root,
            &seed,
            serial_number,
            (not_before_secs, not_after_secs),
        )?;
        self.next_serial = next_serial;
        Ok(())
    }

    /// The bundle that verifies this CA's SVIDs.
    ///
    /// # Errors
    /// rustls's refusal of the root (which this CA minted, so none is expected).
    pub fn trust_bundle(&self) -> Result<TrustBundle, IdentityError> {
        TrustBundle::new(
            self.trust_domain.clone(),
            std::slice::from_ref(&self.root.certificate),
        )
    }

    /// The serial the next certificate takes and the counter after it; the caller commits the
    /// counter only once the certificate is made, so a refused request changes nothing.
    fn serials(&self) -> Result<(u64, u64), IdentityError> {
        let next = self
            .next_serial
            .checked_add(1)
            .ok_or(IdentityError::SerialExhausted)?;
        Ok((self.next_serial, next))
    }

    fn leaf_seed(&self, serial_number: u64, id: &SpiffeId) -> Result<[u8; 32], IdentityError> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.leaf_key_secret.0)
            .map_err(|_| IdentityError::KeyRejected)?;
        mac.update(LEAF_KEY_LABEL);
        mac.update(&serial_number.to_be_bytes());
        mac.update(id.to_uri().as_bytes());
        <[u8; 32]>::try_from(mac.finalize().into_bytes().as_slice())
            .map_err(|_| IdentityError::KeyRejected)
    }
}

impl IdentitySource for EmbeddedCa {
    /// Issues an SVID for `request.id` valid over `[now_secs, now_secs + svid_ttl_secs]`, signed by
    /// the current intermediate.
    fn svid(&mut self, request: &SvidRequest) -> Result<Svid, IdentityError> {
        if request.id.trust_domain() != &self.trust_domain {
            return Err(IdentityError::UntrustedDomain);
        }
        let not_after_secs = request
            .now_secs
            .checked_add(self.svid_ttl_secs)
            .ok_or(IdentityError::OutsideIssuerValidity)?;
        if !within(&self.intermediate, request.now_secs, not_after_secs) {
            return Err(IdentityError::OutsideIssuerValidity);
        }
        let (serial_number, next_serial) = self.serials()?;
        let seed = self.leaf_seed(serial_number, &request.id)?;
        let leaf_key = signing_key(&seed)?;
        let uri = request.id.to_uri();
        let leaf = sign(
            &self.intermediate.issuer(),
            &Subject {
                name: &der::tlv(SEQUENCE, &[])?,
                spki: &public_key(leaf_key.as_ref())?,
            },
            serial_number,
            (request.now_secs, not_after_secs),
            &Profile::Leaf { uri: &uri },
        )?;
        self.next_serial = next_serial;
        Ok(Svid {
            id: request.id.clone(),
            chain: vec![leaf, self.intermediate.certificate.clone()],
            key: pkcs8(&seed),
            bundle: vec![self.root.certificate.clone()],
            not_before_secs: request.now_secs,
            not_after_secs,
        })
    }
}
