//! The transport between nodes over QUIC (docs/design/DISTRIBUTED.md, item 14.5; S14.5.1 to
//! S14.5.4): hyper-transport's exchanges in four priority classes, each message's class decided
//! by its kind and by the role the receiving node's own directory gives the sender's certificate,
//! never by anything the sender claims. A peer the directory does not allow a kind is refused
//! [`AuthRefusal::RoleNotAuthorized`] by the receiver.
//!
//! Nothing here runs in an unreplicated node: it is types and pure functions until a replicated
//! node builds an endpoint from them, so `--role all` makes no socket, thread or transport state.

use crate::database::replicated::MESSAGE_BYTES;
use crate::replication::{COMMAND_BYTES, image_envelope};
use hyper_transport::congestion::{BbrConfig, Congestion};
use hyper_transport::tls::Tls;
use hyper_transport::{
    Authenticated, Classes, Config, Directory, Endpoint, Event, Limits, PeerId, REPLY_ACK_DELAY,
    Refusal,
};
use std::collections::BTreeMap;
use std::time::Duration;

/// A class of message between nodes, most urgent first: hyper-transport serves a lower class
/// before a higher one and keeps a credit reserve for the classes above each.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Class {
    /// P0: liveness heartbeats.
    Control,
    /// P1: consensus, votes and appends; a commit rides its append.
    ConsensusOltp,
    /// P2: a client's request and its result.
    Query,
    /// P3: snapshots and repair.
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

/// A sender's role, as the receiving node's directory names its certificate.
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

/// The largest body of a class, from what that class carries.
const fn body_max(class: Class) -> usize {
    match class {
        Class::Control => hyper_liveness::MAX_BYTES,
        Class::ConsensusOltp => MESSAGE_BYTES,
        Class::Query => {
            if amphora_api::REQUEST_MAX > amphora_api::RESULT_MAX {
                amphora_api::REQUEST_MAX
            } else {
                amphora_api::RESULT_MAX
            }
        }
        // A snapshot or a repair moves as pieces of one command's pages each, in an image's
        // envelope (replication.rs `image_envelope`: what an image's encoding adds to its pages).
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
            Class::ConsensusOltp => 1,
            Class::Query => 2,
            Class::Bulk => 3,
        }
    }

    fn class_of(kind: Kind, role: Role) -> Option<Class> {
        match (kind, role) {
            (Kind::Heartbeat, Role::Member) => Some(Class::Control),
            (Kind::Vote | Kind::Append, Role::Member) => Some(Class::ConsensusOltp),
            (Kind::Query, Role::Member | Role::Gateway) => Some(Class::Query),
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
/// here. Its size is its membership's; nothing is added after it is made.
#[derive(Debug)]
pub struct Members {
    by_certificate: BTreeMap<Vec<u8>, (PeerId, Role)>,
    names: BTreeMap<PeerId, String>,
}

impl Members {
    /// The directory of `members`; two members with one certificate or one peer id are refused.
    pub fn new(members: impl IntoIterator<Item = Member>) -> Result<Self, DirectoryError> {
        let mut by_certificate = BTreeMap::new();
        let mut names = BTreeMap::new();
        for member in members {
            if names.insert(member.peer, member.name).is_some() {
                return Err(DirectoryError::DuplicatePeer(member.peer));
            }
            if by_certificate
                .insert(member.certificate, (member.peer, member.role))
                .is_some()
            {
                return Err(DirectoryError::DuplicateCertificate);
            }
        }
        Ok(Self {
            by_certificate,
            names,
        })
    }
}

impl Directory for Members {
    type Role = Role;

    fn identify(&mut self, authenticated: &Authenticated<'_>) -> Option<(PeerId, Role)> {
        self.by_certificate.get(authenticated.certificate?).copied()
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
pub const IDLE_TIMEOUT: Duration = INITIAL_RTT
    .saturating_add(INITIAL_RTT.saturating_mul(2))
    .saturating_add(REPLY_ACK_DELAY)
    .saturating_mul(3);

/// The congestion controller between nodes: BBR, which keeps a bulk flood's standing queue off a
/// vote's path where CUBIC fills the bottleneck's buffer (S14.5.1, measured in hyper-sim on a
/// shaped 1 Gbps link under 16 bulk flows of 8 MiB: vote p99 1.12–1.13× idle under BBR with
/// BBRv3's ProbeBW, hyper-raft's vendor patch 0011, the flood's goodput 977 Mbit/s; 1.24–1.29×
/// under BBRv1's, 3.97× under CUBIC, 1,006× under Copa; reports/swarm-p14-0b-5-quic,
/// reports/swarm-p14-5-bbrv3-s1451).
pub fn congestion() -> Congestion {
    Congestion::Bbr(BbrConfig::default())
}

/// The configuration of a node's endpoint: `tls` (hyper-transport's endpoint holds early data off
/// on both sides of it, `max_early_data_size` 0, so a resumed session never replays a request),
/// the node's `role`, `limits` with the idle timeout [`IDLE_TIMEOUT`], and [`congestion`].
pub fn config(tls: Tls, role: Role, limits: Limits) -> Config<Role> {
    Config {
        tls,
        role,
        limits: Limits {
            idle_timeout: IDLE_TIMEOUT,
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
/// reset; RFC 9000 §10.1) or a connection none of whose sends were acknowledged for four probe
/// timeouts ([`Event::Degrading`], RFC 9002 §6.2) moves to TCP; a connection up or acknowledging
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

    /// S14.5.4: a gateway sends queries alone, at P2; a member sends every kind in its class.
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
                Some(Class::ConsensusOltp),
                Some(Class::ConsensusOltp),
                Some(Class::Query),
                Some(Class::Bulk),
                Some(Class::Bulk),
            ]
        );
        let ranks: Vec<_> = [
            Class::Control,
            Class::ConsensusOltp,
            Class::Query,
            Class::Bulk,
        ]
        .map(Amphora::rank)
        .to_vec();
        assert_eq!(ranks, vec![0, 1, 2, 3]);
    }

    /// Each class's frame bound holds the largest message it carries.
    #[test]
    fn s14_5_4_frame_bounds_hold_each_class_message() {
        let bound = |class| usize::try_from(Amphora::frame_bound(class)).unwrap();
        assert!(bound(Class::Control) >= hyper_liveness::MAX_BYTES);
        assert!(bound(Class::ConsensusOltp) >= MESSAGE_BYTES);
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
