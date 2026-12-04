//! Streaming DBSP continuous reactive view seam (`CLAUDE.md §9`).
//!
//! Aligned with `crates/engine/incremental/streaming.rs`: each committed epoch emits consolidated
//! Z-set delta rows (`weight > 0` insert, `weight < 0` retract; zero-weight entries elided),
//! addressed by a strictly monotonic [`ViewCursor`] `(generation, epoch, seq)` and woken
//! event-driven without polling loops (`event-driven`).

use std::fmt;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::{FAMILY_MAX, KEY_MAX, RESULT_MAX, Refusal, VALUE_MAX, Value, bound, invalid};

/// Maximum reactive view name length in bytes (matches [`FAMILY_MAX`]).
pub const VIEW_NAME_MAX: usize = FAMILY_MAX;

/// Validated reactive view name parsed once at the API boundary.
///
/// Accepts 1 to [`VIEW_NAME_MAX`] ASCII bytes from `a-z`, `A-Z`, `0-9`, `_`, `-`, `.`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ViewName(String);

impl ViewName {
    /// Parses and validates a raw view name at the boundary.
    pub fn parse(raw: &str) -> Result<Self, Refusal> {
        if raw.is_empty() {
            return Err(invalid("view name", "empty"));
        }
        bound("view name", raw.len(), VIEW_NAME_MAX)?;
        if !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return Err(invalid(
                "view name",
                &format!("use 1 to {VIEW_NAME_MAX} ASCII bytes of a-z, A-Z, 0-9, _, -, ."),
            ));
        }
        Ok(Self(raw.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for ViewName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ViewName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<&str> for ViewName {
    type Error = Refusal;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl TryFrom<String> for ViewName {
    type Error = Refusal;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)?;
        Ok(Self(value))
    }
}

impl From<ViewName> for String {
    fn from(name: ViewName) -> Self {
        name.0
    }
}

impl PartialEq<str> for ViewName {
    fn eq(&self, other: &str) -> bool {
        self.0 == other
    }
}

impl PartialEq<&str> for ViewName {
    fn eq(&self, other: &&str) -> bool {
        self.0 == *other
    }
}

impl PartialEq<String> for ViewName {
    fn eq(&self, other: &String) -> bool {
        self.0 == *other
    }
}

fn value_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Integer(_) | Value::Real(_) => std::mem::size_of::<u64>(),
        Value::Text(s) => s.len(),
        Value::Blob(b) => b.len(),
    }
}

/// One Z-set delta entry emitted by a streaming DBSP view.
///
/// `weight > 0` represents insertions and `weight < 0` represents retractions; zero-weight entries
/// are invalid because DBSP consolidates cancelled multiplicities before emission.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ViewDeltaRow {
    pub key: Vec<u8>,
    pub values: Vec<Value>,
    pub weight: i64,
}

impl ViewDeltaRow {
    /// Computes the logical payload byte size of this delta row with checked arithmetic.
    pub fn byte_size(&self) -> Result<usize, Refusal> {
        let mut total = self
            .key
            .len()
            .checked_add(std::mem::size_of::<i64>())
            .ok_or_else(|| invalid("view delta row", "size overflow"))?;
        for value in &self.values {
            total = total
                .checked_add(value_bytes(value))
                .ok_or_else(|| invalid("view delta row", "size overflow"))?;
        }
        Ok(total)
    }

    /// Validates this delta row at the boundary: nonzero weight, key within [`KEY_MAX`], and row
    /// payload within [`VALUE_MAX`].
    pub fn validate(&self) -> Result<(), Refusal> {
        if self.weight == 0 {
            return Err(invalid("view delta weight", "must be nonzero"));
        }
        bound("view delta key", self.key.len(), KEY_MAX)?;
        let bytes = self.byte_size()?;
        bound("view delta row", bytes, VALUE_MAX)?;
        Ok(())
    }
}

/// One committed epoch's Z-set delta batch for a single reactive view.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ViewDeltaBatch {
    pub view: String,
    pub epoch: u64,
    pub rows: Vec<ViewDeltaRow>,
}

impl ViewDeltaBatch {
    /// Parses and returns the validated [`ViewName`] of this batch.
    pub fn view_name(&self) -> Result<ViewName, Refusal> {
        ViewName::parse(&self.view)
    }

    /// Computes total payload bytes of this batch with checked arithmetic.
    pub fn byte_size(&self) -> Result<usize, Refusal> {
        let mut total = self
            .view
            .len()
            .checked_add(std::mem::size_of::<u64>())
            .ok_or_else(|| invalid("view delta batch", "size overflow"))?;
        for row in &self.rows {
            total = total
                .checked_add(row.byte_size()?)
                .ok_or_else(|| invalid("view delta batch", "size overflow"))?;
        }
        Ok(total)
    }

    /// Validates the batch name, nonzero epoch, non-empty rows, each row, and [`RESULT_MAX`].
    pub fn validate(&self) -> Result<(), Refusal> {
        let _ = ViewName::parse(&self.view)?;
        if self.epoch == 0 {
            return Err(invalid("view delta batch", "epoch must be nonzero"));
        }
        if self.rows.is_empty() {
            return Err(invalid("view delta batch", "rows must be non-empty"));
        }
        let mut total = self
            .view
            .len()
            .checked_add(std::mem::size_of::<u64>())
            .ok_or_else(|| invalid("view delta batch", "size overflow"))?;
        for row in &self.rows {
            row.validate()?;
            total = total
                .checked_add(row.byte_size()?)
                .ok_or_else(|| invalid("view delta batch", "size overflow"))?;
        }
        bound("view delta batch", total, RESULT_MAX)?;
        Ok(())
    }
}

/// Monotonic consumer position in a reactive view's delta stream.
///
/// Every view registration receives a monotonically increasing `generation >= 1`.
/// [`ViewCursor::START`] / [`ViewCursor::start()`] (`generation: 0, epoch: 0, seq: 0`) begins
/// before the first emitted delta of the view's current incarnation. Any other cursor with
/// `generation == 0` is invalid and refused with [`Refusal::Invalid`]. Every cursor returned by
/// [`ReactiveViews::poll_view_deltas`] or [`ReactiveViews::wait_view_deltas`] carries the active
/// view's `generation`; presenting a cursor whose `generation` does not match the currently
/// registered view is refused with [`Refusal::Invalid`].
///
/// Within an epoch `e`, rows are numbered `1..=rows_in_epoch`, so cursor `(g, e, k)` records that
/// the consumer has processed all epochs `< e` and the first `k` rows of epoch `e` for view
/// generation `g`.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct ViewCursor {
    pub generation: u64,
    pub epoch: u64,
    pub seq: u64,
}

impl ViewCursor {
    /// Initial cursor before any emitted delta epoch of the active view incarnation.
    pub const START: Self = Self {
        generation: 0,
        epoch: 0,
        seq: 0,
    };

    /// Returns [`ViewCursor::START`], positioning at the beginning of the current view's stream.
    #[must_use]
    pub const fn start() -> Self {
        Self::START
    }

    /// Constructs a boundary-validated cursor bound to a specific nonzero view `generation`,
    /// `epoch`, and `seq`.
    ///
    /// Refuses `generation == 0` (use [`ViewCursor::START`] to start from the beginning of the
    /// active incarnation) and nonzero `seq` at `epoch == 0`.
    pub fn new(generation: u64, epoch: u64, seq: u64) -> Result<Self, Refusal> {
        if generation == 0 {
            return Err(invalid(
                "view cursor",
                "generation must be nonzero; use ViewCursor::START",
            ));
        }
        let cursor = Self {
            generation,
            epoch,
            seq,
        };
        cursor.validate()?;
        Ok(cursor)
    }

    /// Validates cursor invariants at the API boundary: `generation == 0` is only valid for
    /// [`ViewCursor::START`] (`epoch == 0 && seq == 0`), and `epoch == 0` requires `seq == 0`.
    pub fn validate(&self) -> Result<(), Refusal> {
        if self.generation == 0 && (self.epoch != 0 || self.seq != 0) {
            return Err(invalid(
                "view cursor",
                "generation 0 is only valid for ViewCursor::START",
            ));
        }
        if self.epoch == 0 && self.seq > 0 {
            return Err(invalid("view cursor", "nonzero seq at epoch 0"));
        }
        Ok(())
    }
}

/// Consumer seam for streaming DBSP continuous reactive views (`CLAUDE.md §9`).
pub trait ReactiveViews: Send + Sync {
    /// Lists registered reactive view names in deterministic lexicographic order.
    fn list_views(&self, deadline: Instant) -> Result<Vec<String>, Refusal>;

    /// Non-blocking read of committed deltas for `view` strictly after `since`, returning at most
    /// `max_rows` (clamped at [`crate::SCAN_MAX`], `0` refused) across one or more ordered
    /// [`ViewDeltaBatch`]es and the updated monotonic [`ViewCursor`] stamped with the active
    /// view's `generation`.
    ///
    /// Refuses malformed cursors (including any non-start `generation == 0` cursor) and cursors
    /// whose `generation` does not match the currently registered view (`Refusal::Invalid`).
    fn poll_view_deltas(
        &self,
        view: &str,
        since: ViewCursor,
        max_rows: usize,
        deadline: Instant,
    ) -> Result<(Vec<ViewDeltaBatch>, ViewCursor), Refusal>;

    /// Event-driven wait for committed deltas on `view` strictly after `since`.
    ///
    /// Returns immediately when unseen deltas already exist; otherwise parks on the view's event
    /// notification (zero polling loops) until a producer publishes new deltas, the view is
    /// dropped or replaced by a newer generation (`Refusal::Invalid`), or `deadline` elapses
    /// (`Err(Refusal::Timeout)`).
    fn wait_view_deltas(
        &self,
        view: &str,
        since: ViewCursor,
        max_rows: usize,
        deadline: Instant,
    ) -> Result<(Vec<ViewDeltaBatch>, ViewCursor), Refusal>;
}

/// Producer-side control seam for driving reactive view conformance suites against both
/// [`crate::sim::SimRecords`] and live database adapters (`CLAUDE.md §9`).
pub trait ReactiveViewDriver: ReactiveViews {
    /// Registers a named reactive view; refuses invalid or duplicate names and exhausted view
    /// budgets.
    fn register_view(&self, name: &str, deadline: Instant) -> Result<(), Refusal>;

    /// Publishes one committed epoch's Z-set delta rows to `view`, advancing its epoch and waking
    /// any parked [`ReactiveViews::wait_view_deltas`] consumers immediately.
    ///
    /// Publishing an empty `rows` slice emits no delta and does not advance the epoch or wake
    /// consumers, returning the view's current epoch (`streaming.rs` invariant).
    fn publish_view_deltas(
        &self,
        view: &str,
        rows: Vec<ViewDeltaRow>,
        deadline: Instant,
    ) -> Result<u64, Refusal>;

    /// Drops a registered view and wakes any parked waiters with a typed refusal.
    fn drop_view(&self, name: &str, deadline: Instant) -> Result<(), Refusal>;
}

/// Stateful, lifetime-borrowed subscription handle advancing its [`ViewCursor`] monotonically on
/// every batch received from a [`ReactiveViews`] provider (zero `Arc` overhead).
pub struct ViewSubscription<'a, V: ReactiveViews + ?Sized> {
    views: &'a V,
    name: ViewName,
    cursor: ViewCursor,
}

impl<'a, V: ReactiveViews + ?Sized> ViewSubscription<'a, V> {
    /// Creates a subscription for validated `name` starting at `start`.
    #[must_use]
    pub const fn new(views: &'a V, name: ViewName, start: ViewCursor) -> Self {
        Self {
            views,
            name,
            cursor: start,
        }
    }

    #[must_use]
    pub fn name(&self) -> &ViewName {
        &self.name
    }

    #[must_use]
    pub const fn cursor(&self) -> ViewCursor {
        self.cursor
    }

    /// Polls unseen deltas without blocking and advances the cursor monotonically.
    pub fn poll(
        &mut self,
        max_rows: usize,
        deadline: Instant,
    ) -> Result<Vec<ViewDeltaBatch>, Refusal> {
        let (batches, next) =
            self.views
                .poll_view_deltas(self.name.as_str(), self.cursor, max_rows, deadline)?;
        if next < self.cursor {
            return Err(invalid("view cursor", "moved backwards"));
        }
        self.cursor = next;
        Ok(batches)
    }

    /// Waits event-driven for unseen deltas and advances the cursor monotonically.
    pub fn wait(
        &mut self,
        max_rows: usize,
        deadline: Instant,
    ) -> Result<Vec<ViewDeltaBatch>, Refusal> {
        let (batches, next) =
            self.views
                .wait_view_deltas(self.name.as_str(), self.cursor, max_rows, deadline)?;
        if next < self.cursor {
            return Err(invalid("view cursor", "moved backwards"));
        }
        self.cursor = next;
        Ok(batches)
    }
}
