//! Closed times (docs/design/replication.md, "Follower reads at a closed time"; CP-T1.10,
//! AC-T1.10.C1 to C3): every entry an owner proposes carries its proposer's clock (a stamp), and
//! every member applies it at a time of the group's own, the larger of its stamp and one past the
//! time before it. Times rise strictly along the committed log whoever leads and whatever their
//! clocks say, so a replica's applied state at time T is the group's state at T: every entry at T
//! or before, none after. That time is the replica's closed time, and a follower read is answered
//! at it. A pure core: the encoding, the rule, the record, and the lag measured.

use crate::db::Db;
use amphora_api::{self as api, Refusal};
use amphora_engine::Value;
use serde::{Deserialize, Serialize};

/// A stamped entry's prefix: a log entry kind of its own, as the class entry's and the seed's.
const PREFIX: &[u8] = b"amphora.time.v1\0";
/// What a stamp adds to an entry: its prefix and the proposer's time, a `u64` of microseconds
/// since the Unix epoch in eight little-endian bytes (a format width).
pub(crate) const STAMP_BYTES: usize = PREFIX.len().saturating_add(8);
pub(crate) const TABLE: &str = "CREATE TABLE IF NOT EXISTS __amphora_closed (id INTEGER PRIMARY KEY CHECK(id = 1), micros INTEGER NOT NULL)";

/// Outer magic tag for strictly-monotonic quorum-committed PITR second closures
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
pub const PITR_V2_MAGIC: &[u8] = b"amphora.pitr.v2\0";
/// Maximum encoded size of a `PitrClose` entry: magic + 2 `u64` varints + `Option<u64>` tag & varint.
const PITR_ENTRY_MAX: usize = PITR_V2_MAGIC
    .len()
    .saturating_add(10)
    .saturating_add(10)
    .saturating_add(1)
    .saturating_add(10);

const PITR_HISTORY_TABLE: &str = "CREATE TABLE IF NOT EXISTS __amphora_pitr (closed_sec INTEGER PRIMARY KEY, up_to_index INTEGER NOT NULL, unknown_from INTEGER)";
const PITR_STATE_TABLE: &str = "CREATE TABLE IF NOT EXISTS __amphora_pitr_state (id INTEGER PRIMARY KEY CHECK(id = 1), closed_index INTEGER NOT NULL, closed_sec INTEGER, observed_causal_sec INTEGER NOT NULL, last_data_index INTEGER NOT NULL)";

/// Strictly-monotonic quorum-committed Raft entry closing PITR second `closed_sec` at exact
/// already-committed Raft prefix `up_to_index` (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PitrClose {
    pub up_to_index: u64,
    pub closed_sec: u64,
    pub unknown_from: Option<u64>,
}

/// Result of resolving a target PITR cut second `T` against committed [`PitrClose`] history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PitrCut {
    /// Target second is cleanly closed: replay strictly through `raft_index <= up_to_index`.
    Exact { up_to_index: u64, closed_sec: u64 },
    /// Target second falls inside a crash-gap ambiguity range (`unknown_from <= T`).
    Inexact { unknown_from: u64, closed_sec: u64 },
    /// Target second is not yet finalized by any quorum-committed [`PitrClose`].
    Unclosed,
}

/// Durable replicated PITR progress state persisted in `__amphora_pitr_state` across restarts,
/// failovers, and snapshots.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PitrState {
    pub(crate) closed_index: u64,
    pub(crate) closed_sec: Option<u64>,
    pub(crate) observed_causal_sec: u64,
    pub(crate) last_data_index: u64,
}

/// Exact PITR restore rule (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5):
/// 1. Find the earliest committed [`PitrClose`] `M` with `M.closed_sec >= target_sec`.
/// 2. If none exists, `target_sec` is not yet final (`PitrCut::Unclosed`).
/// 3. If `M.unknown_from.is_some_and(|u| u <= target_sec)`, refuse as `PitrCut::Inexact`.
/// 4. Otherwise replay strictly through `M.up_to_index`.
#[must_use]
pub fn resolve_pitr_cut(history: &[PitrClose], target_sec: u64) -> PitrCut {
    let Some(mark) = history
        .iter()
        .filter(|m| m.closed_sec >= target_sec)
        .min_by_key(|m| m.closed_sec)
    else {
        return PitrCut::Unclosed;
    };
    if let Some(unknown_from) = mark.unknown_from
        && unknown_from <= target_sec
    {
        return PitrCut::Inexact {
            unknown_from,
            closed_sec: mark.closed_sec,
        };
    }
    PitrCut::Exact {
        up_to_index: mark.up_to_index,
        closed_sec: mark.closed_sec,
    }
}

/// Encodes a [`PitrClose`] entry prefixed with [`PITR_V2_MAGIC`].
pub(crate) fn pitr_entry(close: PitrClose) -> Result<Vec<u8>, Refusal> {
    let mut bytes = PITR_V2_MAGIC.to_vec();
    let payload = postcard::to_allocvec(&close).map_err(|e| Refusal::Unavailable(e.to_string()))?;
    bytes.extend_from_slice(&payload);
    api::bound("pitr close entry", bytes.len(), PITR_ENTRY_MAX)?;
    Ok(bytes)
}

/// Whether a log entry body (past its closed-time stamp) is a `.v2` PITR close entry.
#[must_use]
pub(crate) fn is_pitr(data: &[u8]) -> bool {
    data.starts_with(PITR_V2_MAGIC)
}

/// Decodes and validates a [`PitrClose`] entry body, rejecting trailing garbage or oversized bytes.
pub(crate) fn pitr_decode(data: &[u8]) -> Result<PitrClose, Refusal> {
    api::bound("pitr close entry", data.len(), PITR_ENTRY_MAX)?;
    let payload = data
        .strip_prefix(PITR_V2_MAGIC)
        .ok_or_else(|| api::invalid("pitr close entry", "missing amphora.pitr.v2 magic"))?;
    let (close, rest) = postcard::take_from_bytes::<PitrClose>(payload)
        .map_err(|e| api::invalid("pitr close entry", &e.to_string()))?;
    if !rest.is_empty() {
        return Err(api::invalid(
            "pitr close entry",
            "trailing bytes after PitrClose payload",
        ));
    }
    if let Some(u) = close.unknown_from
        && u > close.closed_sec
    {
        return Err(api::invalid(
            "pitr close entry",
            "unknown_from exceeds closed_sec",
        ));
    }
    Ok(close)
}

/// Creates `__amphora_closed`, `__amphora_pitr`, and `__amphora_pitr_state` with zero rows so
/// subsequent ordinary applies mutate only pre-existing bookkeeping trees without DDL.
pub(crate) fn init_tables(db: &Db) -> anyhow::Result<()> {
    db.exec(TABLE)?;
    db.exec(PITR_HISTORY_TABLE)?;
    db.exec(PITR_STATE_TABLE)?;
    Ok(())
}

fn table_exists(db: &Db, name: &'static str) -> anyhow::Result<bool> {
    let mut present = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1",
        [Value::from_text(name.to_string())],
        |_| {
            present = true;
            Ok(false)
        },
    )?;
    Ok(present)
}

pub(crate) fn pitr_load_state(db: &Db) -> anyhow::Result<PitrState> {
    if !table_exists(db, "__amphora_pitr_state")? {
        return Ok(PitrState::default());
    }
    let mut state = PitrState::default();
    db.query(
        "SELECT closed_index, closed_sec, observed_causal_sec, last_data_index FROM __amphora_pitr_state WHERE id = 1",
        [],
        |row| {
            let closed_index = u64::try_from(row.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?)?;
            let closed_sec = match row.get_value(1) {
                Value::Null => None,
                _ => Some(u64::try_from(
                    row.get::<i64>(1).map_err(|e| anyhow::anyhow!("{e}"))?,
                )?),
            };
            let observed_causal_sec =
                u64::try_from(row.get::<i64>(2).map_err(|e| anyhow::anyhow!("{e}"))?)?;
            let last_data_index =
                u64::try_from(row.get::<i64>(3).map_err(|e| anyhow::anyhow!("{e}"))?)?;
            state = PitrState {
                closed_index,
                closed_sec,
                observed_causal_sec,
                last_data_index,
            };
            Ok(false)
        },
    )?;
    Ok(state)
}

pub(crate) fn pitr_load_history(db: &Db) -> anyhow::Result<Vec<PitrClose>> {
    if !table_exists(db, "__amphora_pitr")? {
        return Ok(Vec::new());
    }
    let mut history = Vec::new();
    db.query(
        "SELECT closed_sec, up_to_index, unknown_from FROM __amphora_pitr ORDER BY closed_sec ASC",
        [],
        |row| {
            let closed_sec = u64::try_from(row.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?)?;
            let up_to_index =
                u64::try_from(row.get::<i64>(1).map_err(|e| anyhow::anyhow!("{e}"))?)?;
            let unknown_from = match row.get_value(2) {
                Value::Null => None,
                _ => Some(u64::try_from(
                    row.get::<i64>(2).map_err(|e| anyhow::anyhow!("{e}"))?,
                )?),
            };
            history.push(PitrClose {
                up_to_index,
                closed_sec,
                unknown_from,
            });
            Ok(true)
        },
    )?;
    Ok(history)
}

pub(crate) fn pitr_save_state(db: &Db, state: PitrState) -> anyhow::Result<()> {
    let closed_sec = match state.closed_sec {
        Some(sec) => Value::from_i64(i64::try_from(sec)?),
        None => Value::Null,
    };
    db.query(
        "INSERT INTO __amphora_pitr_state(id, closed_index, closed_sec, observed_causal_sec, last_data_index) VALUES (1, ?1, ?2, ?3, ?4) ON CONFLICT(id) DO UPDATE SET closed_index = excluded.closed_index, closed_sec = excluded.closed_sec, observed_causal_sec = excluded.observed_causal_sec, last_data_index = excluded.last_data_index",
        [
            Value::from_i64(i64::try_from(state.closed_index)?),
            closed_sec,
            Value::from_i64(i64::try_from(state.observed_causal_sec)?),
            Value::from_i64(i64::try_from(state.last_data_index)?),
        ],
        |_| Ok(true),
    )
}

pub(crate) fn pitr_insert_close(db: &Db, close: PitrClose) -> anyhow::Result<()> {
    let unknown_from = match close.unknown_from {
        Some(u) => Value::from_i64(i64::try_from(u)?),
        None => Value::Null,
    };
    db.query(
        "INSERT OR IGNORE INTO __amphora_pitr(closed_sec, up_to_index, unknown_from) VALUES (?1, ?2, ?3)",
        [
            Value::from_i64(i64::try_from(close.closed_sec)?),
            Value::from_i64(i64::try_from(close.up_to_index)?),
            unknown_from,
        ],
        |_| Ok(true),
    )
}

/// `data` stamped with `micros`, its proposer's clock.
pub(crate) fn stamp(micros: u64, data: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(STAMP_BYTES.saturating_add(data.len()));
    bytes.extend_from_slice(PREFIX);
    bytes.extend_from_slice(&micros.to_le_bytes());
    bytes.extend_from_slice(data);
    bytes
}

/// Writes `micros` into the stamp `stamp` made: an entry copied where it was prepared, off the
/// owner's step, takes its proposer's clock as it is proposed, in place (CP-T1.13, replication.md
/// "Decision (lane P9)", part 3).
pub(crate) fn restamp(micros: u64, stamped: &mut [u8]) -> Result<(), Refusal> {
    if !stamped.starts_with(PREFIX) {
        return Err(api::invalid("stamped entry", "the entry carries no stamp"));
    }
    let (time, _) = stamped
        .get_mut(PREFIX.len()..)
        .and_then(<[u8]>::split_first_chunk_mut::<8>)
        .ok_or_else(|| api::invalid("stamped entry", "the stamp is cut short"))?;
    *time = micros.to_le_bytes();
    Ok(())
}

/// An entry's stamp, if it carries one, and the entry inside it. An entry from before stamps, or
/// one hyper-raft made itself (an election's empty entry), carries none.
pub(crate) fn open(data: &[u8]) -> Result<(Option<u64>, &[u8]), Refusal> {
    let Some(rest) = data.strip_prefix(PREFIX) else {
        return Ok((None, data));
    };
    let (micros, inner) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| api::invalid("stamped entry", "the stamp is cut short"))?;
    Ok((Some(u64::from_le_bytes(*micros)), inner))
}

/// What applying an entry does to its replica's closed time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Next {
    /// The closed time once the entry is applied: none until the first stamped entry.
    pub(crate) time: Option<u64>,
    /// The stamp was at or below the time before it, so the entry's time was lifted past its
    /// proposer's clock: a leader whose clock is behind its predecessor's.
    pub(crate) lifted: bool,
}

/// The closed time after an entry stamped `stamp` (none if unstamped) that `changes` the
/// database's state, the time before it being `before`. A stamped entry takes the larger of its
/// stamp and one past `before`; an unstamped one that changes state takes one past `before`
/// once the group has a time; one that changes nothing (an empty entry, a change of members) keeps
/// it. One microsecond is the time's least step: the stamp's unit.
pub(crate) fn next(
    before: Option<u64>,
    stamp: Option<u64>,
    changes: bool,
) -> Result<Next, Refusal> {
    let past = before
        .map(|time| {
            time.checked_add(1)
                .ok_or_else(|| Refusal::Fenced("the group's closed time overflowed".into()))
        })
        .transpose()?;
    Ok(match (stamp, past) {
        (Some(stamp), Some(past)) => Next {
            time: Some(stamp.max(past)),
            lifted: stamp < past,
        },
        (Some(stamp), None) => Next {
            time: Some(stamp),
            lifted: false,
        },
        (None, Some(past)) if changes => Next {
            time: Some(past),
            lifted: false,
        },
        (None, _) => Next {
            time: before,
            lifted: false,
        },
    })
}

/// Records `time` as the database's closed time in the transaction under way, where it moved from
/// `before`. The table is made where there was no time before (`before` none): by the first stamped
/// entry, at the same index on every member, and again after a seed's image, which has none.
pub(crate) fn record(db: &mut Db, before: Option<u64>, time: Option<u64>) -> anyhow::Result<()> {
    let Some(time) = time else {
        return Ok(());
    };
    if before == Some(time) {
        return Ok(());
    }
    if before.is_none() && !table_exists(db, "__amphora_closed")? {
        db.exec(TABLE)?;
    }
    db.query(
        "INSERT INTO __amphora_closed(id, micros) VALUES (1, ?1) ON CONFLICT(id) DO UPDATE SET micros = excluded.micros",
        [amphora_engine::Value::from_i64(i64::try_from(time)?)],
        |_| Ok(true),
    )
}

/// The closed time this database records, none before its group's first stamped entry. Inside a
/// read transaction, as its first statement, it is the time of the state the transaction reads.
pub(crate) fn recorded(db: &Db) -> anyhow::Result<Option<u64>> {
    let mut table = false;
    db.query(
        "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '__amphora_closed'",
        [],
        |_| {
            table = true;
            Ok(false)
        },
    )?;
    if !table {
        return Ok(None);
    }
    let mut time = None;
    db.query(
        "SELECT micros FROM __amphora_closed WHERE id = 1",
        [],
        |row| {
            time = Some(u64::try_from(
                row.get::<i64>(0).map_err(|e| anyhow::anyhow!("{e}"))?,
            )?);
            Ok(false)
        },
    )?;
    Ok(time)
}

/// Samples the lag keeps: the fewest of which a 99th percentile is one sample short of the
/// largest, 1 / (1 - 0.99). The quantile is AC-T1.10.3's, which states follower reads' latency at
/// p99: a read asked at the lag behind now waits for its time no more often than that. Not a
/// tuning value: the quantile fixes it (fewer samples and the "p99" is their maximum; more only
/// remember older delays longer, a picked trade-off). What is learned is the lag itself, by every
/// replica from its own delays, continuously.
pub(crate) const LAG_SAMPLES: usize = 100;

/// A replica's replication delay as it measures it: how far its closed time stood behind its own
/// clock each time it moved, over the last [`LAG_SAMPLES`] moves (CockroachDB's
/// `follower_read_timestamp` is the same idea with a configured lag; here it is measured).
#[derive(Debug, Default)]
pub(crate) struct Lag {
    samples: std::collections::VecDeque<u64>,
}

impl Lag {
    /// The closed time moved to `time` when this replica's clock read `now`: one sample, the
    /// oldest dropped past [`LAG_SAMPLES`]. A clock behind the time counts as no lag.
    pub(crate) fn moved(&mut self, now: u64, time: u64) {
        if self.samples.len() >= LAG_SAMPLES {
            self.samples.pop_front();
        }
        self.samples.push_back(now.saturating_sub(time));
    }

    /// The 99th percentile of the samples (the nearest-rank one), none before the first.
    pub(crate) fn p99(&self) -> Option<u64> {
        let mut sorted: Vec<u64> = self.samples.iter().copied().collect();
        sorted.sort_unstable();
        // Nearest rank: ceil(0.99 n), one-based.
        let rank = sorted.len().checked_mul(99)?.div_ceil(100);
        sorted.get(rank.checked_sub(1)?).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AC-T1.10.C1: a stamp round-trips, and an entry without one is itself.
    #[test]
    fn a_stamped_entry_opens_to_its_stamp_and_its_entry() {
        let stamped = stamp(1_700_000_000_000_001, b"inner");
        assert_eq!(stamped.len(), STAMP_BYTES + 5);
        assert_eq!(
            open(&stamped).unwrap(),
            (Some(1_700_000_000_000_001), b"inner".as_slice())
        );
        assert_eq!(open(b"plain").unwrap(), (None, b"plain".as_slice()));
        assert_eq!(open(b"").unwrap(), (None, b"".as_slice()));
        assert_eq!(
            open(&stamp(7, b"")).unwrap(),
            (Some(7), b"".as_slice()),
            "an empty entry stamped"
        );
        let cut = &stamped[..PREFIX.len() + 3];
        assert!(matches!(open(cut), Err(Refusal::Invalid { .. })));
    }

    /// AC-T1.10.C1: times rise strictly over the entries that change state, whatever the stamps:
    /// a stamp at or behind the time before it is lifted one past it, and counted.
    #[test]
    fn times_rise_strictly_whatever_the_stamps_say() {
        let first = next(None, Some(100), true).unwrap();
        assert_eq!(
            first,
            Next {
                time: Some(100),
                lifted: false
            }
        );
        let ahead = next(Some(100), Some(250), true).unwrap();
        assert_eq!(
            ahead,
            Next {
                time: Some(250),
                lifted: false
            }
        );
        let behind = next(Some(250), Some(40), true).unwrap();
        assert_eq!(
            behind,
            Next {
                time: Some(251),
                lifted: true
            }
        );
        let equal = next(Some(251), Some(251), true).unwrap();
        assert_eq!(
            equal,
            Next {
                time: Some(252),
                lifted: true
            }
        );
        // An unstamped entry that changes state, once there is a time.
        assert_eq!(next(Some(252), None, true).unwrap().time, Some(253));
        // One that changes nothing, and any before the first stamp.
        assert_eq!(next(Some(253), None, false).unwrap().time, Some(253));
        assert_eq!(next(None, None, true).unwrap().time, None);
        assert!(matches!(
            next(Some(u64::MAX), Some(1), true),
            Err(Refusal::Fenced(_))
        ));
    }

    /// AC-T1.10.C3: the lag is the nearest-rank p99 of the last LAG_SAMPLES delays, and forgets
    /// older ones.
    #[test]
    fn the_lag_is_the_p99_of_the_last_hundred_delays() {
        let mut lag = Lag::default();
        assert_eq!(lag.p99(), None);
        lag.moved(1_000, 990);
        assert_eq!(lag.p99(), Some(10));
        lag.moved(1_000, 2_000);
        assert_eq!(lag.p99(), Some(10), "a clock behind the time is no lag");
        let mut lag = Lag::default();
        for delay in 1..=100u64 {
            lag.moved(10_000, 10_000 - delay);
        }
        assert_eq!(lag.p99(), Some(99), "the 99th of 1..=100");
        for _ in 0..LAG_SAMPLES {
            lag.moved(10_000, 9_995);
        }
        assert_eq!(lag.p99(), Some(5), "the older delays are forgotten");
    }
}
