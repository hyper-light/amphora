//! kiln's conversation schema and statements, as its store has them after its three migrations
//! (kiln `crates/kiln/src/convo/sql.rs`, commit 2062317): every engine the bench drives runs these.

/// The tables and indexes, statement by statement.
pub const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS sessions (id TEXT PRIMARY KEY, info TEXT, meta TEXT, state TEXT, changes TEXT, updated_at INTEGER NOT NULL DEFAULT 0, closed_at INTEGER, epoch INTEGER NOT NULL DEFAULT 0, rev INTEGER NOT NULL DEFAULT 0, machine TEXT)",
    "CREATE TABLE IF NOT EXISTS events (session TEXT NOT NULL, id TEXT NOT NULL, seq INTEGER NOT NULL, at INTEGER NOT NULL, parent TEXT, by TEXT, kind TEXT NOT NULL, level TEXT, tool TEXT, status TEXT, text TEXT NOT NULL, body TEXT NOT NULL, rev INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (session, id))",
    "CREATE INDEX IF NOT EXISTS events_by_seq ON events (session, seq)",
    "CREATE INDEX IF NOT EXISTS events_by_time ON events (at)",
    "CREATE INDEX IF NOT EXISTS sessions_by_rev ON sessions (rev)",
    "CREATE INDEX IF NOT EXISTS events_by_rev ON events (rev)",
];

pub const META_SET: &str = "INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = excluded.value";

pub const SESSION_UPSERT: &str = "INSERT INTO sessions (id, info, meta, state, changes, updated_at, epoch, rev) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
    ON CONFLICT (id) DO UPDATE SET
        info = COALESCE(excluded.info, sessions.info),
        meta = COALESCE(excluded.meta, sessions.meta),
        state = COALESCE(excluded.state, sessions.state),
        changes = COALESCE(excluded.changes, sessions.changes),
        updated_at = excluded.updated_at,
        epoch = MAX(excluded.epoch, sessions.epoch),
        rev = excluded.rev";

pub const EVENT_UPSERT: &str = "INSERT INTO events (session, id, seq, at, parent, by, kind, level, tool, status, text, body, rev) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
    ON CONFLICT (session, id) DO UPDATE SET
        seq = excluded.seq, at = excluded.at, parent = excluded.parent, by = excluded.by, kind = excluded.kind,
        level = excluded.level, tool = excluded.tool, status = excluded.status, text = excluded.text, body = excluded.body,
        rev = excluded.rev";

/// Default `SQLITE_MAX_VARIABLE_NUMBER` since SQLite 3.32.0
/// (<https://www.sqlite.org/limits.html#max_variable_number>).
pub const SQLITE_MAX_VARIABLE_NUMBER: usize = 32_766;

/// Bind parameters per row in [`EVENT_UPSERT`].
pub const EVENT_UPSERT_PARAMS: usize = 13;

/// Maximum rows in one multi-row `EVENT_UPSERT` statement within `SQLITE_MAX_VARIABLE_NUMBER`
/// (`32766 / 13 = 2520`).
pub const MAX_EVENT_UPSERT_ROWS: usize = SQLITE_MAX_VARIABLE_NUMBER / EVENT_UPSERT_PARAMS;

const EVENT_UPSERT_HEAD: &str = "INSERT INTO events (session, id, seq, at, parent, by, kind, level, tool, status, text, body, rev) VALUES ";
const EVENT_UPSERT_TAIL: &str = "
    ON CONFLICT (session, id) DO UPDATE SET
        seq = excluded.seq, at = excluded.at, parent = excluded.parent, by = excluded.by, kind = excluded.kind,
        level = excluded.level, tool = excluded.tool, status = excluded.status, text = excluded.text, body = excluded.body,
        rev = excluded.rev";

/// Exact total ASCII decimal digits across positive integers `1..=n`, computed with checked
/// arithmetic.
fn decimal_digits_1_to(n: usize) -> Option<usize> {
    let mut total: usize = 0;
    let mut start: usize = 1;
    let mut width: usize = 1;
    while start <= n {
        let next_pow10 = start.checked_mul(10);
        let end = match next_pow10 {
            Some(next) => (next - 1).min(n),
            None => n,
        };
        let count = end - start + 1;
        total = total.checked_add(count.checked_mul(width)?)?;
        let Some(next) = next_pow10 else {
            break;
        };
        start = next;
        width = width.checked_add(1)?;
    }
    Some(total)
}

/// Exact UTF-8 byte length of [`write_event_upsert_rows`] for `rows` rows, derived from the SQL
/// literal, tuple and parameter delimiters, `'?'` prefixes, and numbered parameter digit widths
/// using checked arithmetic.
pub fn event_upsert_rows_len(rows: usize) -> Option<usize> {
    let base = EVENT_UPSERT_HEAD
        .len()
        .checked_add(EVENT_UPSERT_TAIL.len())?;
    if rows == 0 {
        return Some(base);
    }
    let total_params = rows.checked_mul(EVENT_UPSERT_PARAMS)?;
    let digits = decimal_digits_1_to(total_params)?;
    let per_row_syntax = "("
        .len()
        .checked_add(")".len())?
        .checked_add((EVENT_UPSERT_PARAMS - 1).checked_mul(", ".len())?)?
        .checked_add(EVENT_UPSERT_PARAMS.checked_mul("?".len())?)?;
    let row_syntax = rows.checked_mul(per_row_syntax)?;
    let row_seps = (rows - 1).checked_mul(", ".len())?;
    base.checked_add(row_syntax)?
        .checked_add(row_seps)?
        .checked_add(digits)
}

/// Writes [`EVENT_UPSERT`] for `rows` events into `out` (row `r`'s columns are `?13r+1` to
/// `?13r+13`) with exact derived capacity reservation and zero intermediate allocations.
pub fn write_event_upsert_rows(out: &mut String, rows: usize) {
    use std::fmt::Write as _;

    out.clear();
    if let Some(exact) = event_upsert_rows_len(rows)
        && out.capacity() < exact
    {
        out.reserve_exact(exact);
    }
    out.push_str(EVENT_UPSERT_HEAD);
    for r in 0..rows {
        if r > 0 {
            out.push_str(", ");
        }
        out.push('(');
        let base = r.saturating_mul(EVENT_UPSERT_PARAMS);
        for c in 1..=EVENT_UPSERT_PARAMS {
            if c > 1 {
                out.push_str(", ");
            }
            let _ = write!(out, "?{}", base.saturating_add(c));
        }
        out.push(')');
    }
    out.push_str(EVENT_UPSERT_TAIL);
}

/// [`EVENT_UPSERT`] for `rows` events in one statement (row `r`'s columns are `?13r+1` to `?13r+13`):
/// a store applying a commit's rows runs one statement for many, its cursors opened once.
#[cfg(test)]
pub fn event_upsert_rows(rows: usize) -> String {
    let mut out = String::new();
    write_event_upsert_rows(&mut out, rows);
    out
}

/// A session's last `?2` events, newest first.
pub const EVENTS_LAST: &str = "SELECT session, id, seq, at, parent, by, kind, level, tool, status, text, body FROM events WHERE session = ?1 ORDER BY seq DESC LIMIT ?2";

/// The columns an event is read from.
pub const EVENT_COLUMNS: usize = 12;

/// Events whose text holds a word, newest first.
pub const SEARCH: &str =
    "SELECT session, id FROM events WHERE text LIKE ?1 ORDER BY at DESC LIMIT ?2";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_upsert_rows_reserves_exact_derived_length_without_over_or_under_allocation() {
        for rows in [0usize, 1, 10, 100, MAX_EVENT_UPSERT_ROWS, 10_000] {
            let expected = event_upsert_rows_len(rows).unwrap();
            let mut buf = String::new();
            write_event_upsert_rows(&mut buf, rows);
            assert_eq!(buf.len(), expected, "exact SQL byte length for rows={rows}");
            assert_eq!(
                buf.capacity(),
                expected,
                "exact single reservation with zero growth for rows={rows}"
            );
            if rows == 1 {
                assert_eq!(buf, EVENT_UPSERT);
            }
        }
        // Reusing a smaller cleared buffer reserves exact target capacity once without growth.
        let mut reused = String::new();
        write_event_upsert_rows(&mut reused, 1);
        let cap_before = reused.capacity();
        write_event_upsert_rows(&mut reused, MAX_EVENT_UPSERT_ROWS);
        let expected_max = event_upsert_rows_len(MAX_EVENT_UPSERT_ROWS).unwrap();
        assert!(cap_before < expected_max);
        assert_eq!(reused.len(), expected_max);
        assert_eq!(reused.capacity(), expected_max);
        // Overflow guard on checked arithmetic.
        assert_eq!(event_upsert_rows_len(usize::MAX), None);
    }
}
