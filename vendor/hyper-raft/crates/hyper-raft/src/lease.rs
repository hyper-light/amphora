//! Opt-in sans-io bounded-clock leader leases (`LeaseRead`, Ongaro's thesis §6.4.1).
//!
//! Disabled by default (`Config::lease_read == None`), preserving bit-for-bit `raft-rs`
//! parity and zero clock assumptions. When enabled, the caller feeds monotonic timestamps
//! (`now_ns: u64`); the leader anchors each voter's lease strictly at the `request_send_ns` of
//! `MsgHeartbeat` or non-empty `MsgAppend`, advances that anchor only upon receiving a matching
//! current-term acknowledgment, and serves `MsgReadIndex` at 0-RTT while a classic quorum of
//! every voting half holds an unexpired lease.
use std::collections::VecDeque;

use crate::{
    NodeId,
    error::{Error, Result},
    raft::Elections,
    read::ReadOnly,
};

/// Number of bytes used for lease-only heartbeat round tokens: strictly less than
/// `ReadOnly`'s 8-byte round trailer so lease-only tokens never collide with or parse as
/// `ReadOnly` read-index contexts.
const LEASE_TOKEN_BYTES: usize = 7;

/// Bitmask covering the 56 bits encoded in [`LEASE_TOKEN_BYTES`].
const LEASE_TOKEN_MASK: u64 = (1u64 << (LEASE_TOKEN_BYTES * 8)) - 1;

/// Maximum number of distinct lease heartbeat rounds kept in flight per leader term,
/// bounding memory when followers drop or delay heartbeat replies.
const MAX_PENDING_ROUNDS: usize = 16;

/// Maximum number of unacknowledged append ranges tracked per peer, derived from `raft-rs`'s
/// default `max_inflight_msgs` window (`256`, `Config::new`) so bounded memory holds even on
/// deep pipelines.
const MAX_PENDING_APPENDS_PER_PEER: usize = 256;

/// FNV-1a 64-bit offset basis (Fowler, Noll, Vo; non-cryptographic context tag).
const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a 64-bit prime multiplier.
const FNV1A_PRIME: u64 = 0x0100_0000_01b3;

/// Configuration for opt-in bounded-clock leader leases ([`crate::Config::lease_read`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseReadConfig {
    /// Duration in nanoseconds that a quorum-acknowledged send keeps the leader's lease valid.
    ///
    /// Callers must choose a positive duration strictly below the minimum election timeout
    /// (accounting for worst-case clock drift and tick scheduling jitter) so followers'
    /// `check_quorum` election leases cannot expire before the leader's lease does.
    pub lease_duration_ns: u64,
}

/// Validates [`LeaseReadConfig`] against the enclosing Raft configuration.
pub(crate) fn validate_config(
    lease: LeaseReadConfig,
    check_quorum: bool,
    elections: Elections,
) -> Result<()> {
    if lease.lease_duration_ns == 0 {
        return Err(Error::Settings("lease read needs a positive duration"));
    }
    if !check_quorum {
        return Err(Error::Settings("lease read needs check-quorum"));
    }
    if elections != Elections::Ticks {
        return Err(Error::Settings("lease read needs elections on ticks"));
    }
    Ok(())
}

/// Identifies a broadcast heartbeat round for matching `MsgHeartbeatResponse` back to its send
/// timestamp without misattributing stale or reordered responses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HbKey {
    /// Lease-only heartbeat carrying a 7-byte token (`ReadOnly` queue was empty).
    Lease(u64),
    /// Shared `ReadOnly` heartbeat carrying `context || round (8B)`.
    ReadOnly { round: u64, tag: u64 },
}

/// One heartbeat round broadcast by the leader at `send_ns`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct HbRound {
    key: HbKey,
    send_ns: u64,
    /// Sorted list of followers that already acknowledged this round (prevents replay).
    acked: Vec<NodeId>,
}

/// Contiguous range of log entries `[first, last]` sent to a peer in a `MsgAppend` at `send_ns`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AppendRange {
    first: u64,
    last: u64,
    send_ns: u64,
}

/// Per-peer append tracking for lease anchoring.
#[derive(Clone, Debug, Default)]
struct PeerAppends {
    max_sent: u64,
    ranges: VecDeque<AppendRange>,
}

/// Leader lease state behind `Option<Box<LeaseState>>` on [`crate::Raft`].
#[derive(Clone, Debug)]
pub(crate) struct LeaseState {
    pub(crate) duration_ns: u64,
    clock_ns: Option<u64>,
    regressed: bool,
    blocked: bool,
    pub(crate) until_ns: u64,
    next_token: u64,
    hb_rounds: VecDeque<HbRound>,
    peer_appends: Vec<(NodeId, PeerAppends)>,
}

impl LeaseState {
    /// Creates a fresh lease tracker with the configured lease duration.
    pub(crate) fn new(duration_ns: u64) -> Self {
        Self {
            duration_ns,
            clock_ns: None,
            regressed: false,
            blocked: false,
            until_ns: 0,
            next_token: 0,
            hb_rounds: VecDeque::new(),
            peer_appends: Vec::new(),
        }
    }

    /// Updates the monotonic clock from caller-supplied `now_ns`.
    ///
    /// If `now_ns < previous`, immediately revokes all lease state (`until_ns = 0`, clears
    /// pending rounds/appends) and marks `regressed = true` until `now_ns >= previous`.
    /// Returns `true` if lease state was invalidated and the caller should clear peer anchors.
    pub(crate) fn advance_clock(&mut self, now_ns: u64) -> bool {
        if let Some(prev) = self.clock_ns
            && now_ns < prev
        {
            self.regressed = true;
            self.revoke();
            return true;
        }
        self.regressed = false;
        self.clock_ns = Some(now_ns);
        false
    }

    /// Returns the active monotonic clock reading when available and not regressed.
    pub(crate) fn active_clock_ns(&self) -> Option<u64> {
        if self.regressed { None } else { self.clock_ns }
    }

    /// Returns whether the cached quorum lease is valid at `now_ns`, treating non-monotonic
    /// `now_ns`, term-blocked transfers, or `now_ns >= until_ns` as invalid without mutating state.
    pub(crate) fn is_valid_at(&self, now_ns: u64) -> bool {
        !self.blocked && !self.is_clock_regressed_at(now_ns) && now_ns < self.until_ns
    }

    /// Returns whether `now_ns` is non-monotonic relative to observed clock readings.
    pub(crate) fn is_clock_regressed_at(&self, now_ns: u64) -> bool {
        self.regressed || self.clock_ns.is_some_and(|prev| now_ns < prev)
    }

    /// Returns whether the monotonic clock is currently in a regressed state.
    pub(crate) const fn is_regressed(&self) -> bool {
        self.regressed
    }

    /// Returns whether leases are blocked for the remainder of the current term.
    pub(crate) const fn is_blocked(&self) -> bool {
        self.blocked
    }

    /// Returns whether the cached lease is valid at the current recorded clock.
    pub(crate) fn is_valid(&self) -> bool {
        !self.blocked
            && self
                .active_clock_ns()
                .is_some_and(|now_ns| now_ns < self.until_ns)
    }

    /// Clears `until_ns` and all in-flight heartbeat/append send records.
    pub(crate) fn revoke(&mut self) {
        self.until_ns = 0;
        self.hb_rounds.clear();
        self.peer_appends.clear();
    }

    /// Blocks lease grants for the remainder of the current term (used when leadership transfer
    /// starts, because `CAMPAIGN_TRANSFER` bypasses follower `in_lease` guards) and revokes
    /// active lease state.
    pub(crate) fn block_for_term(&mut self) {
        self.blocked = true;
        self.revoke();
    }

    /// Clears the per-term lease block and active lease state on a term change (`Raft::reset`).
    pub(crate) fn clear_term_block(&mut self) {
        self.blocked = false;
        self.revoke();
    }

    /// Starts a lease-only heartbeat round if unblocked and an active monotonic clock reading is
    /// present, returning the 7-byte round token to place in `MsgHeartbeat.context`.
    pub(crate) fn begin_lease_heartbeat(&mut self) -> Option<[u8; LEASE_TOKEN_BYTES]> {
        if self.blocked {
            return None;
        }
        let send_ns = self.active_clock_ns()?;
        let token = self.allocate_token();
        self.push_round(HbKey::Lease(token), send_ns);
        Some(encode_token(token))
    }

    /// Records a `ReadOnly` heartbeat round carrying `read_ctx || round (8B)`.
    pub(crate) fn begin_readonly_heartbeat(&mut self, read_ctx: &[u8], round: u64) {
        if self.blocked {
            return;
        }
        let Some(send_ns) = self.active_clock_ns() else {
            return;
        };
        let key = HbKey::ReadOnly {
            round,
            tag: fnv1a_64(read_ctx),
        };
        self.push_round(key, send_ns);
    }

    fn allocate_token(&mut self) -> u64 {
        let next = self.next_token.wrapping_add(1) & LEASE_TOKEN_MASK;
        let token = if next == 0 { 1 } else { next };
        self.next_token = token;
        token
    }

    fn push_round(&mut self, key: HbKey, send_ns: u64) {
        if self.hb_rounds.len() >= MAX_PENDING_ROUNDS {
            self.hb_rounds.pop_front();
        }
        if self.hb_rounds.try_reserve(1).is_err() {
            return;
        }
        self.hb_rounds.push_back(HbRound {
            key,
            send_ns,
            acked: Vec::new(),
        });
    }

    /// Matches a `MsgHeartbeatResponse` from `from` carrying `context`, returning the
    /// `request_send_ns` of the matched heartbeat round if valid and not already acked by `from`.
    pub(crate) fn ack_heartbeat(&mut self, from: NodeId, context: &[u8]) -> Option<u64> {
        if self.blocked {
            return None;
        }
        let key = match_heartbeat_context(context)?;
        let round = self.hb_rounds.iter_mut().find(|round| round.key == key)?;
        let Err(pos) = round.acked.binary_search(&from) else {
            return None;
        };
        round.acked.try_reserve(1).ok()?;
        round.acked.insert(pos, from);
        Some(round.send_ns)
    }

    /// Records a non-empty `MsgAppend` covering `[first_index, last_index]` sent to `peer`.
    /// Entries previously transmitted keep their earliest `send_ns`.
    pub(crate) fn record_append(&mut self, peer: NodeId, first_index: u64, last_index: u64) {
        if self.blocked {
            return;
        }
        let Some(send_ns) = self.active_clock_ns() else {
            return;
        };
        if first_index > last_index || last_index == 0 {
            return;
        }
        let Some(state) = self.peer_mut(peer) else {
            return;
        };
        if last_index <= state.max_sent {
            return;
        }
        let new_first = first_index.max(state.max_sent.saturating_add(1));
        state.max_sent = last_index;
        if let Some(back) = state.ranges.back_mut()
            && back.send_ns == send_ns
            && back.last.saturating_add(1) == new_first
        {
            back.last = last_index;
            return;
        }
        if state.ranges.len() >= MAX_PENDING_APPENDS_PER_PEER {
            state.ranges.pop_front();
        }
        if state.ranges.try_reserve(1).is_err() {
            return;
        }
        state.ranges.push_back(AppendRange {
            first: new_first,
            last: last_index,
            send_ns,
        });
    }

    /// Consumes pending append ranges for `peer` acknowledged through `acked_index` and returns
    /// the latest `request_send_ns` among the newly acknowledged entries.
    pub(crate) fn ack_append(&mut self, peer: NodeId, acked_index: u64) -> Option<u64> {
        if self.blocked {
            return None;
        }
        let state = self.peer_find_mut(peer)?;
        let mut latest: Option<u64> = None;
        while let Some(front) = state.ranges.front_mut() {
            if front.first > acked_index {
                break;
            }
            latest = Some(latest.map_or(front.send_ns, |prev| prev.max(front.send_ns)));
            if acked_index < front.last {
                front.first = acked_index.saturating_add(1);
                break;
            }
            state.ranges.pop_front();
        }
        latest
    }

    /// Clears pending append ranges for `peer` (e.g., when the peer lost entries or renewed),
    /// retaining `max_sent` so stale pre-crash replies cannot match.
    pub(crate) fn clear_peer_ranges(&mut self, peer: NodeId) {
        if let Some(state) = self.peer_find_mut(peer) {
            state.ranges.clear();
        }
    }

    /// Removes append tracking for peers no longer present in the active configuration.
    pub(crate) fn retain_peers(&mut self, mut keep: impl FnMut(NodeId) -> bool) {
        self.peer_appends.retain(|(id, _)| keep(*id));
    }

    /// Memory held by heap buffers inside [`LeaseState`].
    pub(crate) fn resident_bytes(&self) -> usize {
        let rounds = self
            .hb_rounds
            .capacity()
            .saturating_mul(std::mem::size_of::<HbRound>())
            .saturating_add(self.hb_rounds.iter().fold(0usize, |sum, round| {
                sum.saturating_add(
                    round
                        .acked
                        .capacity()
                        .saturating_mul(std::mem::size_of::<NodeId>()),
                )
            }));
        let peers = self
            .peer_appends
            .capacity()
            .saturating_mul(std::mem::size_of::<(NodeId, PeerAppends)>())
            .saturating_add(self.peer_appends.iter().fold(0usize, |sum, (_, peer)| {
                sum.saturating_add(
                    peer.ranges
                        .capacity()
                        .saturating_mul(std::mem::size_of::<AppendRange>()),
                )
            }));
        std::mem::size_of::<Self>()
            .saturating_add(rounds)
            .saturating_add(peers)
    }

    fn peer_find_mut(&mut self, peer: NodeId) -> Option<&mut PeerAppends> {
        let pos = self
            .peer_appends
            .binary_search_by_key(&peer, |(id, _)| *id)
            .ok()?;
        self.peer_appends.get_mut(pos).map(|(_, state)| state)
    }

    fn peer_mut(&mut self, peer: NodeId) -> Option<&mut PeerAppends> {
        let pos = match self.peer_appends.binary_search_by_key(&peer, |(id, _)| *id) {
            Ok(pos) => pos,
            Err(pos) => {
                self.peer_appends.try_reserve(1).ok()?;
                self.peer_appends
                    .insert(pos, (peer, PeerAppends::default()));
                pos
            }
        };
        self.peer_appends.get_mut(pos).map(|(_, state)| state)
    }
}

fn encode_token(token: u64) -> [u8; LEASE_TOKEN_BYTES] {
    let raw = token.to_le_bytes();
    let mut out = [0u8; LEASE_TOKEN_BYTES];
    if let Some(src) = raw.get(..LEASE_TOKEN_BYTES) {
        out.copy_from_slice(src);
    }
    out
}

fn match_heartbeat_context(context: &[u8]) -> Option<HbKey> {
    if context.len() == LEASE_TOKEN_BYTES {
        let mut buf = [0u8; 8];
        if let Some(dst) = buf.get_mut(..LEASE_TOKEN_BYTES) {
            dst.copy_from_slice(context);
        }
        let token = u64::from_le_bytes(buf);
        return (token != 0).then_some(HbKey::Lease(token));
    }
    let (read_ctx, round) = ReadOnly::of_round(context)?;
    Some(HbKey::ReadOnly {
        round,
        tag: fnv1a_64(read_ctx),
    })
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = FNV1A_OFFSET_BASIS;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV1A_PRIME);
    }
    hash
}
