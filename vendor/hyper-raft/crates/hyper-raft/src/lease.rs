//! Opt-in sans-io read leases a follower grants on a clock of bounded rate (`LeaseRead`,
//! Ongaro's thesis §6.4.1, each voter's grant in place of a duration the leader assumes).
//!
//! Disabled by default (`Config::lease_read == None`), preserving bit-for-bit `raft-rs`
//! parity and zero clock assumptions. When enabled, the caller feeds a monotonic clock that counts
//! through suspend (`now_ns: u64`). A leader asks a lease of [`LeaseReadConfig::lease_duration_ns`]
//! on each heartbeat ([`crate::Message::lease_ns`]); a follower grants at most its own
//! `lease_duration_ns`, from when it hears the heartbeat, and until the grant ends neither votes
//! (but for a leadership transfer) nor campaigns. The leader counts 9/11 of each voter's grant from
//! when it sent the heartbeat, and serves `MsgReadIndex` at 0-RTT while a classic quorum of every
//! voting half holds one unexpired.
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

/// The part of a voter's grant a leader serves, as a fraction: Linux's `adjtimex(2)` refuses a
/// `tick` outside 900000/HZ to 1100000/HZ, so a clock's rate is slewed by at most ±10 %, and 9/11
/// of a grant on a clock up to 10 % fast is never longer than the grant on one up to 10 % slow.
const SERVED_NUMERATOR: u64 = 9;

/// The denominator of the served fraction ([`SERVED_NUMERATOR`]).
const SERVED_DENOMINATOR: u64 = 11;

/// FNV-1a 64-bit offset basis (Fowler, Noll, Vo; non-cryptographic context tag).
const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a 64-bit prime multiplier.
const FNV1A_PRIME: u64 = 0x0100_0000_01b3;

/// Configuration for opt-in bounded-clock leader leases ([`crate::Config::lease_read`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseReadConfig {
    /// The lease in nanoseconds a leader asks on each heartbeat, and the longest a follower
    /// grants: at most the election timeout, so a grant never holds an election back longer than
    /// the timeout would, and the longest a member that opens with a term refuses votes and
    /// campaigns for (a grant it made before it stopped may still hold).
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

/// A follower's read sub-lease (C3, `docs/design/replication.md`): asked only while reads arrive,
/// granted by a leader that holds its own lease, and read at `commit` until `until_ns` on this
/// member's clock. Volatile: a restart opens with none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ReadLease {
    /// A read arrived since the last ask: the next heartbeat's answer asks.
    wanted: bool,
    /// This incarnation's first ask, on this member's clock; zero for none yet.
    first_ask_ns: u64,
    /// This incarnation's latest ask.
    last_ask_ns: u64,
    /// The end of the sub-lease held; zero for none.
    until_ns: u64,
    /// The index read at while it holds.
    commit: u64,
    /// The term its leader revoked read sub-leases in, for a transfer: it asks and holds none in
    /// it; zero for none.
    revoked_term: u64,
}

/// 9/11 of `ns` ([`SERVED_NUMERATOR`]): the part of a span on one clock that is never longer than
/// the span on another whose rate differs by up to ±10 %.
pub(crate) fn served(ns: u64) -> Option<u64> {
    ns.checked_mul(SERVED_NUMERATOR)?
        .checked_div(SERVED_DENOMINATOR)
}

/// Leader lease state behind `Option<Box<LeaseState>>` on [`crate::Raft`].
#[derive(Clone, Debug)]
pub(crate) struct LeaseState {
    pub(crate) duration_ns: u64,
    /// The lease a leader asks on each heartbeat, at most `duration_ns` ([`LeaseState::set_ask`]).
    ask_ns: u64,
    clock_ns: Option<u64>,
    regressed: bool,
    blocked: bool,
    pub(crate) until_ns: u64,
    next_token: u64,
    hb_rounds: VecDeque<HbRound>,
    /// The end, on this member's clock, of the longest lease it granted.
    grant_until_ns: u64,
    /// It opened with a term and has read no clock since: it refuses votes and campaigns, and its
    /// first reading starts a window of `duration_ns`, for a grant it made before it stopped.
    restarted: bool,
    /// The read sub-lease this member holds as a follower.
    read: ReadLease,
}

impl LeaseState {
    /// Creates a lease tracker asking and granting at most `duration_ns`; `restarted` for a member
    /// that opens with a term.
    pub(crate) fn new(duration_ns: u64, restarted: bool) -> Self {
        Self {
            duration_ns,
            ask_ns: duration_ns,
            clock_ns: None,
            regressed: false,
            blocked: false,
            until_ns: 0,
            next_token: 0,
            hb_rounds: VecDeque::new(),
            grant_until_ns: 0,
            restarted,
            read: ReadLease::default(),
        }
    }

    /// A read arrived at this follower: its next heartbeat answer asks a read sub-lease.
    pub(crate) fn want_read(&mut self) {
        self.read.wanted = true;
    }

    /// The ask a heartbeat's answer in `term` carries: this member's clock reading, taken before
    /// the leader hears it, or zero when no read arrived since the last ask, there is no clock, or
    /// its leader revoked sub-leases in `term`.
    pub(crate) fn ask_read(&mut self, term: u64) -> u64 {
        if !self.read.wanted || self.read.revoked_term == term {
            return 0;
        }
        let Some(now_ns) = self.active_clock_ns() else {
            return 0;
        };
        if now_ns == 0 {
            return 0;
        }
        self.read.wanted = false;
        if self.read.first_ask_ns == 0 {
            self.read.first_ask_ns = now_ns;
        }
        self.read.last_ask_ns = now_ns;
        now_ns
    }

    /// Holds a leader's grant in `term` ending at `until_ns` on this member's clock (its ask's
    /// reading plus 9/11 of what was granted), read at `commit`: whether it holds. A grant answers
    /// an ask of this incarnation, so it ends past the first and within 9/11 of this member's own
    /// longest lease after the latest; any other, and any in a term its leader revoked
    /// sub-leases in, is refused.
    pub(crate) fn hold_read(&mut self, until_ns: u64, commit: u64, term: u64) -> bool {
        if self.read.revoked_term == term {
            return false;
        }
        let Some(now_ns) = self.active_clock_ns() else {
            return false;
        };
        let Some(latest_end) =
            served(self.duration_ns).and_then(|longest| self.read.last_ask_ns.checked_add(longest))
        else {
            return false;
        };
        if self.read.first_ask_ns == 0
            || until_ns <= self.read.first_ask_ns
            || until_ns > latest_end
            || until_ns <= now_ns
        {
            return false;
        }
        self.read.until_ns = until_ns;
        self.read.commit = commit;
        true
    }

    /// The index a follower reads at under its sub-lease at `now_ns`, or `None` when it holds
    /// none, it ended, or the clock ran back.
    pub(crate) fn read_index_at(&self, now_ns: u64) -> Option<u64> {
        if self.is_clock_regressed_at(now_ns) || now_ns >= self.read.until_ns {
            return None;
        }
        Some(self.read.commit)
    }

    /// The end of the read sub-lease held, on this member's clock, and the index it reads at.
    pub(crate) fn read_lease(&self) -> Option<(u64, u64)> {
        if self.read.until_ns == 0 {
            None
        } else {
            Some((self.read.until_ns, self.read.commit))
        }
    }

    /// The index a held sub-lease reads at, whatever the clock: what an append past it revokes.
    pub(crate) fn read_commit(&self) -> Option<u64> {
        self.read_lease().map(|(_, commit)| commit)
    }

    /// Drops the read sub-lease held, before this member answers what revoked it.
    pub(crate) fn revoke_read(&mut self) {
        self.read.until_ns = 0;
        self.read.commit = 0;
    }

    /// Its leader revoked read sub-leases in `term`, for a transfer: drops the one held, and
    /// asks and holds none in `term`.
    pub(crate) fn refuse_reads(&mut self, term: u64) {
        self.revoke_read();
        self.read.revoked_term = term;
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
            self.revoke_read();
            return true;
        }
        self.regressed = false;
        self.clock_ns = Some(now_ns);
        if self.restarted {
            self.restarted = false;
            // Saturating: a window past the clock's end holds for as long as the clock runs.
            self.grant_until_ns = self
                .grant_until_ns
                .max(now_ns.saturating_add(self.duration_ns));
        }
        false
    }

    /// The lease a leader asks on a heartbeat: none while blocked or with no clock reading.
    pub(crate) fn ask_ns(&self) -> u64 {
        if self.blocked || self.active_clock_ns().is_none() {
            0
        } else {
            self.ask_ns
        }
    }

    /// Asks `ask_ns` on the heartbeats from now on, at most `duration_ns`: a leader whose
    /// election timeout is shorter than the longest lease asks only that, so a voter it loses
    /// campaigns as soon as its timeout says it would. What is granted, and a restart's window,
    /// stay bounded by `duration_ns`.
    pub(crate) fn set_ask(&mut self, ask_ns: u64) -> Result<()> {
        if ask_ns == 0 {
            return Err(Error::Settings("a lease ask needs a positive duration"));
        }
        self.ask_ns = ask_ns.min(self.duration_ns);
        Ok(())
    }

    /// Grants a leader's heartbeat asking `asked_ns` at most `duration_ns` from now, returning
    /// what was granted: none with no clock reading.
    pub(crate) fn grant(&mut self, asked_ns: u64) -> u64 {
        let Some(now_ns) = self.active_clock_ns() else {
            return 0;
        };
        let granted = asked_ns.min(self.duration_ns);
        if granted != 0 {
            // Saturating: a grant past the clock's end holds for as long as the clock runs.
            self.grant_until_ns = self.grant_until_ns.max(now_ns.saturating_add(granted));
        }
        granted
    }

    /// Whether a lease this member granted (or its restart window) holds: it neither votes, but
    /// for a leadership transfer, nor campaigns. A clock that ran back holds any grant made.
    pub(crate) fn grant_holds(&self) -> bool {
        if self.restarted {
            return true;
        }
        match self.active_clock_ns() {
            Some(now_ns) => now_ns < self.grant_until_ns,
            None => self.grant_until_ns != 0,
        }
    }

    /// The end of the lease a leader serves of a voter's grant of `granted_ns`, for a heartbeat
    /// it sent at `send_ns` asking `duration_ns`: 9/11 of the smaller ([`SERVED_NUMERATOR`]).
    pub(crate) fn served_until(&self, send_ns: u64, granted_ns: u64) -> Option<u64> {
        let served = served(granted_ns.min(self.duration_ns))?;
        if served == 0 {
            return None;
        }
        send_ns.checked_add(served)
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

    /// Clears `until_ns` and all in-flight heartbeat send records. What this member granted holds.
    pub(crate) fn revoke(&mut self) {
        self.until_ns = 0;
        self.hb_rounds.clear();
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
        std::mem::size_of::<Self>().saturating_add(rounds)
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
