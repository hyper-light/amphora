//! Zero-copy streaming DBSP circuit engine (`docs/CONCURRENCY_DESIGN_PT2.md` §10.2).
//!
//! - Flat topological DAG execution with zero runtime recursion (`CLAUDE.md §11`).
//! - Reusable contiguous [`ZSetDeltaSlab`] buffers between steps.
//! - Per-view byte budgets ([`ViewBudget`]) returning typed [`LimboError::MemoryBudget`] on
//!   runaway/Cartesian state growth without disturbing sibling views (`CLAUDE.md §2–§3`).
//! - Commit-envelope-only ingestion gated on [`CommitBatchHeader::visibility`], pushing
//!   non-empty view deltas via [`EventBell`] (`crates/engine/storage/versioned/resolver.rs`).

use crate::error::{BudgetFull, LimboError};
use crate::incremental::dbsp::{
    decode_borrowed_record, decode_values, encode_borrowed_record_into, encode_borrowed_val_into,
    encode_canonical_key_into, encode_values_into, BorrowedVal, ZSetDeltaSlab,
};
use crate::incremental::filter_operator::{evaluate_predicate_borrowed, FilterPredicate};
use crate::numeric::Numeric;
use crate::storage::versioned::commit_envelope::{EnvelopeOp, EnvelopeSlice};
use crate::storage::versioned::memory::machine_bytes;
use crate::storage::versioned::resolver::{BatchVisibility, CommitBatchHeader, EventBell};
use crate::sync::Arc;
use crate::{Result, Value};
use rustc_hash::{FxHashMap, FxHashSet};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::time::Instant;

/// Identifier for a base table/tree feeding a streaming DBSP circuit (matches `EnvelopeOp::tree`).
pub type TableId = u64;

/// Unique identifier for a registered streaming view inside [`DbspEngine`].
pub type ViewId = u64;

/// Topological node index inside a [`StreamPlan`].
pub type NodeId = usize;

const ENTRY_OVERHEAD_BYTES: usize = std::mem::size_of::<i64>().saturating_mul(2);

/// Per-view memory budget tracker (`CLAUDE.md §2–§3`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewBudget {
    limit_bytes: u64,
    held_bytes: u64,
}

impl ViewBudget {
    /// Creates a new budget capped strictly at `max_view_bytes`.
    #[inline]
    #[must_use]
    pub const fn new(max_view_bytes: u64) -> Self {
        Self {
            limit_bytes: max_view_bytes,
            held_bytes: 0,
        }
    }

    #[inline]
    #[must_use]
    pub const fn limit_bytes(&self) -> u64 {
        self.limit_bytes
    }

    #[inline]
    #[must_use]
    pub const fn held_bytes(&self) -> u64 {
        self.held_bytes
    }

    /// Charges `bytes` to persistent view state or returns [`LimboError::MemoryBudget`].
    #[inline]
    pub fn try_charge(&mut self, what: &'static str, bytes: u64) -> Result<()> {
        let next = self
            .held_bytes
            .checked_add(bytes)
            .ok_or_else(|| self.full_err(what, bytes))?;
        if next > self.limit_bytes {
            return Err(self.full_err(what, bytes));
        }
        self.held_bytes = next;
        Ok(())
    }

    /// Verifies that persistent state plus a transient working delta of `transient_bytes` fits
    /// within `limit_bytes`.
    #[inline]
    pub fn check_transient(&self, what: &'static str, transient_bytes: u64) -> Result<()> {
        let total = self
            .held_bytes
            .checked_add(transient_bytes)
            .ok_or_else(|| self.full_err(what, transient_bytes))?;
        if total > self.limit_bytes {
            return Err(self.full_err(what, transient_bytes));
        }
        Ok(())
    }

    /// Releases previously charged bytes.
    #[inline]
    pub fn release(&mut self, bytes: u64) {
        self.held_bytes = self.held_bytes.saturating_sub(bytes);
    }

    #[inline]
    fn full_err(&self, what: &'static str, asked: u64) -> LimboError {
        LimboError::MemoryBudget(Box::new(BudgetFull {
            what,
            asked,
            held: self.held_bytes,
            limit: self.limit_bytes,
        }))
    }
}

/// Typed fault category for a streaming view fenced out of [`ViewStatus::Active`] after a
/// non-budget step failure (`no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewFault {
    IntegerOverflow,
    TooBig,
    Corrupt,
    InvalidArgument,
    Internal,
}

impl ViewFault {
    #[inline]
    #[must_use]
    fn from_error(err: &LimboError) -> Self {
        match err {
            LimboError::IntegerOverflow => Self::IntegerOverflow,
            LimboError::TooBig => Self::TooBig,
            LimboError::Corrupt(_) => Self::Corrupt,
            LimboError::InvalidArgument(_) => Self::InvalidArgument,
            _ => Self::Internal,
        }
    }

    fn to_error(self) -> LimboError {
        match self {
            Self::IntegerOverflow => LimboError::IntegerOverflow,
            Self::TooBig => LimboError::TooBig,
            Self::Corrupt => LimboError::Corrupt("dbsp view faulted on corrupt state".into()),
            Self::InvalidArgument => {
                LimboError::InvalidArgument("dbsp view faulted on invalid argument".into())
            }
            Self::Internal => LimboError::InternalError("dbsp view faulted during step".into()),
        }
    }
}

/// Explicit lifecycle state of a streaming view (`no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewStatus {
    Active,
    BudgetExceeded { held: u64, limit: u64 },
    Faulted(ViewFault),
}

/// Postfix (RPN) instruction for flat, non-recursive projection evaluation (`CLAUDE.md §11`).
#[derive(Debug, Clone, PartialEq)]
pub enum ProjectOp {
    Column(usize),
    Literal(Value),
    Add,
    Sub,
    Mul,
    Div,
    Neg,
    Coalesce,
}

/// Flat non-recursive projection expression.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectExpr {
    pub ops: Vec<ProjectOp>,
}

impl ProjectExpr {
    #[must_use]
    pub fn col(idx: usize) -> Self {
        Self {
            ops: vec![ProjectOp::Column(idx)],
        }
    }

    #[must_use]
    pub fn lit(val: Value) -> Self {
        Self {
            ops: vec![ProjectOp::Literal(val)],
        }
    }

    #[must_use]
    pub fn from_ops(ops: Vec<ProjectOp>) -> Self {
        Self { ops }
    }

    fn evaluate(&self, row: &[BorrowedVal<'_>], stack: &mut Vec<Value>) -> Result<Value> {
        stack.clear();
        for op in &self.ops {
            match op {
                ProjectOp::Column(idx) => {
                    let val = row
                        .get(*idx)
                        .map_or(Ok(Value::Null), BorrowedVal::to_owned_value)?;
                    stack.push(val);
                }
                ProjectOp::Literal(v) => stack.push(v.clone()),
                ProjectOp::Add => {
                    let rhs = pop_stack(stack)?;
                    let lhs = pop_stack(stack)?;
                    stack.push(sql_binary_arith(&lhs, &rhs, ArithKind::Add)?);
                }
                ProjectOp::Sub => {
                    let rhs = pop_stack(stack)?;
                    let lhs = pop_stack(stack)?;
                    stack.push(sql_binary_arith(&lhs, &rhs, ArithKind::Sub)?);
                }
                ProjectOp::Mul => {
                    let rhs = pop_stack(stack)?;
                    let lhs = pop_stack(stack)?;
                    stack.push(sql_binary_arith(&lhs, &rhs, ArithKind::Mul)?);
                }
                ProjectOp::Div => {
                    let rhs = pop_stack(stack)?;
                    let lhs = pop_stack(stack)?;
                    stack.push(sql_binary_arith(&lhs, &rhs, ArithKind::Div)?);
                }
                ProjectOp::Neg => {
                    let v = pop_stack(stack)?;
                    let negated = match v {
                        Value::Null => Value::Null,
                        Value::Numeric(Numeric::Integer(n)) => match n.checked_neg() {
                            Some(neg) => Value::from_i64(neg),
                            None => Value::from_f64(-(n as f64)),
                        },
                        Value::Numeric(Numeric::Float(f)) => Value::from_f64(-f64::from(f)),
                        _ => Value::Null,
                    };
                    stack.push(negated);
                }
                ProjectOp::Coalesce => {
                    let rhs = pop_stack(stack)?;
                    let lhs = pop_stack(stack)?;
                    if matches!(lhs, Value::Null) {
                        stack.push(rhs);
                    } else {
                        stack.push(lhs);
                    }
                }
            }
        }
        Ok(stack.pop().unwrap_or(Value::Null))
    }
}

#[derive(Clone, Copy)]
enum ArithKind {
    Add,
    Sub,
    Mul,
    Div,
}

fn pop_stack(stack: &mut Vec<Value>) -> Result<Value> {
    stack
        .pop()
        .ok_or_else(|| LimboError::InvalidArgument("malformed ProjectExpr RPN stack".into()))
}

fn sql_binary_arith(lhs: &Value, rhs: &Value, kind: ArithKind) -> Result<Value> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Value::Null);
    }
    let (Some(a), Some(b)) = (
        Numeric::from_value_strict(lhs),
        Numeric::from_value_strict(rhs),
    ) else {
        return Ok(Value::Null);
    };
    let out = match (a, b, kind) {
        (Numeric::Integer(x), Numeric::Integer(y), ArithKind::Add) => match x.checked_add(y) {
            Some(s) => Value::from_i64(s),
            None => Value::from_f64((x as f64) + (y as f64)),
        },
        (Numeric::Integer(x), Numeric::Integer(y), ArithKind::Sub) => match x.checked_sub(y) {
            Some(s) => Value::from_i64(s),
            None => Value::from_f64((x as f64) - (y as f64)),
        },
        (Numeric::Integer(x), Numeric::Integer(y), ArithKind::Mul) => match x.checked_mul(y) {
            Some(s) => Value::from_i64(s),
            None => Value::from_f64((x as f64) * (y as f64)),
        },
        (Numeric::Integer(x), Numeric::Integer(y), ArithKind::Div) => {
            if y == 0 {
                Value::Null
            } else {
                match x.checked_div(y) {
                    Some(q) => Value::from_i64(q),
                    None => Value::from_f64((x as f64) / (y as f64)),
                }
            }
        }
        (x, y, ArithKind::Add) => Value::from_f64(x.to_f64() + y.to_f64()),
        (x, y, ArithKind::Sub) => Value::from_f64(x.to_f64() - y.to_f64()),
        (x, y, ArithKind::Mul) => Value::from_f64(x.to_f64() * y.to_f64()),
        (x, y, ArithKind::Div) => {
            let yf = y.to_f64();
            if yf == 0.0 {
                Value::Null
            } else {
                Value::from_f64(x.to_f64() / yf)
            }
        }
    };
    Ok(out)
}

/// Supported incremental aggregate functions in streaming DBSP circuits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamAgg {
    CountAll,
    CountCol(usize),
    Sum(usize),
    Min(usize),
    Max(usize),
}

/// Sort direction for [`OrderKey`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderDir {
    Asc,
    Desc,
}

/// Sort key specification for incremental [`TopK`](StreamPlanBuilder::top_k).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrderKey {
    pub col: usize,
    pub dir: OrderDir,
}

/// Total-ordered owned SQL value for deterministic `MIN`/`MAX`/`TopK` index keys.
#[derive(Debug, Clone)]
enum OrderedSqlVal {
    Null,
    Integer(i64),
    Float(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl OrderedSqlVal {
    fn from_borrowed(val: BorrowedVal<'_>) -> Self {
        match val {
            BorrowedVal::Null => Self::Null,
            BorrowedVal::Integer(n) => Self::Integer(n),
            BorrowedVal::Float(bits) => Self::Float(bits),
            BorrowedVal::Text(s) => Self::Text(s.to_owned()),
            BorrowedVal::Blob(b) => Self::Blob(b.to_vec()),
        }
    }

    fn as_borrowed(&self) -> BorrowedVal<'_> {
        match self {
            Self::Null => BorrowedVal::Null,
            Self::Integer(n) => BorrowedVal::Integer(*n),
            Self::Float(bits) => BorrowedVal::Float(*bits),
            Self::Text(s) => BorrowedVal::Text(s.as_str()),
            Self::Blob(b) => BorrowedVal::Blob(b.as_slice()),
        }
    }

    fn to_value(&self) -> Result<Value> {
        self.as_borrowed().to_owned_value()
    }

    fn heap_bytes(&self) -> usize {
        let extra = match self {
            Self::Null | Self::Integer(_) | Self::Float(_) => 0,
            Self::Text(s) => s.len(),
            Self::Blob(b) => b.len(),
        };
        std::mem::size_of::<Self>().saturating_add(extra)
    }
}

impl PartialEq for OrderedSqlVal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for OrderedSqlVal {}

impl PartialOrd for OrderedSqlVal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedSqlVal {
    fn cmp(&self, other: &Self) -> Ordering {
        let a = self.as_borrowed();
        let b = other.as_borrowed();
        a.cmp_sql(&b).then_with(|| a.type_tag().cmp(&b.type_tag()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SortItem {
    dir: OrderDir,
    val: OrderedSqlVal,
}

impl PartialOrd for SortItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SortItem {
    fn cmp(&self, other: &Self) -> Ordering {
        let ord = self.val.cmp(&other.val);
        match self.dir {
            OrderDir::Asc => ord,
            OrderDir::Desc => ord.reverse(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TopKKey {
    sort_cols: Vec<SortItem>,
    row_bytes: Vec<u8>,
}

impl TopKKey {
    fn approx_bytes(&self) -> usize {
        let mut total = self
            .row_bytes
            .len()
            .saturating_add(std::mem::size_of::<Self>());
        for item in &self.sort_cols {
            total = total.saturating_add(item.val.heap_bytes());
        }
        total.saturating_add(ENTRY_OVERHEAD_BYTES)
    }
}

/// Validated topological node blueprint inside a [`StreamPlan`].
#[derive(Debug, Clone)]
enum PlanNode {
    Input {
        table: TableId,
    },
    Filter {
        input: NodeId,
        predicate: FilterPredicate,
    },
    Project {
        input: NodeId,
        exprs: Vec<ProjectExpr>,
    },
    InnerJoin {
        left: NodeId,
        right: NodeId,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
    },
    LeftJoin {
        left: NodeId,
        right: NodeId,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        right_arity: usize,
    },
    Aggregate {
        input: NodeId,
        group_by: Vec<usize>,
        aggs: Vec<StreamAgg>,
    },
    Distinct {
        input: NodeId,
    },
    UnionAll {
        left: NodeId,
        right: NodeId,
    },
    TopK {
        input: NodeId,
        order_by: Vec<OrderKey>,
        limit: usize,
    },
    Reachability {
        seeds_input: NodeId,
        edges_input: NodeId,
        seed_col: usize,
        edge_from_col: usize,
        edge_to_col: usize,
        max_hops: Option<usize>,
    },
}

/// Validated, acyclic streaming DBSP circuit plan ready for registration on [`DbspEngine`].
#[derive(Debug, Clone)]
pub struct StreamPlan {
    nodes: Vec<PlanNode>,
    output: NodeId,
    watched_tables: Vec<TableId>,
}

impl StreamPlan {
    /// Returns the deduplicated sorted list of base [`TableId`]s read by this plan.
    #[must_use]
    pub fn watched_tables(&self) -> &[TableId] {
        &self.watched_tables
    }
}

/// Boundary builder constructing a validated topological [`StreamPlan`].
///
/// Every operator edge is validated to point strictly backward (`input < self_idx`), making
/// DAG evaluation a flat single-pass loop with zero recursion.
#[derive(Debug, Default)]
pub struct StreamPlanBuilder {
    nodes: Vec<PlanNode>,
}

impl StreamPlanBuilder {
    #[must_use]
    pub const fn new() -> Self {
        Self { nodes: Vec::new() }
    }

    fn validate_node(&self, id: NodeId) -> Result<()> {
        if id < self.nodes.len() {
            Ok(())
        } else {
            Err(LimboError::InvalidArgument(format!(
                "invalid DBSP node id {id} (only {} nodes defined)",
                self.nodes.len()
            )))
        }
    }

    fn push_node(&mut self, node: PlanNode) -> NodeId {
        let id = self.nodes.len();
        self.nodes.push(node);
        id
    }

    /// Registers a base table input stream.
    pub fn input(&mut self, table: TableId) -> NodeId {
        self.push_node(PlanNode::Input { table })
    }

    /// Adds an incremental `Filter` (`σ`) node.
    pub fn filter(&mut self, input: NodeId, predicate: FilterPredicate) -> Result<NodeId> {
        self.validate_node(input)?;
        Ok(self.push_node(PlanNode::Filter { input, predicate }))
    }

    /// Adds an incremental `Having` filter node (same linear Z-set semantics over aggregates).
    pub fn having(&mut self, input: NodeId, predicate: FilterPredicate) -> Result<NodeId> {
        self.filter(input, predicate)
    }

    /// Adds an incremental `Project` (`π`) node.
    pub fn project(&mut self, input: NodeId, exprs: Vec<ProjectExpr>) -> Result<NodeId> {
        self.validate_node(input)?;
        Ok(self.push_node(PlanNode::Project { input, exprs }))
    }

    /// Adds an incremental `InnerJoin` (`⋈`) node.
    pub fn inner_join(
        &mut self,
        left: NodeId,
        right: NodeId,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
    ) -> Result<NodeId> {
        self.validate_node(left)?;
        self.validate_node(right)?;
        if left_keys.is_empty() || left_keys.len() != right_keys.len() {
            return Err(LimboError::InvalidArgument(
                "inner_join requires non-empty equal-length join key lists".into(),
            ));
        }
        Ok(self.push_node(PlanNode::InnerJoin {
            left,
            right,
            left_keys,
            right_keys,
        }))
    }

    /// Adds an incremental `LeftJoin` (`⟕`) node with `right_arity` NULL padding columns.
    pub fn left_join(
        &mut self,
        left: NodeId,
        right: NodeId,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        right_arity: usize,
    ) -> Result<NodeId> {
        self.validate_node(left)?;
        self.validate_node(right)?;
        if left_keys.is_empty() || left_keys.len() != right_keys.len() {
            return Err(LimboError::InvalidArgument(
                "left_join requires non-empty equal-length join key lists".into(),
            ));
        }
        Ok(self.push_node(PlanNode::LeftJoin {
            left,
            right,
            left_keys,
            right_keys,
            right_arity,
        }))
    }

    /// Adds an incremental `Aggregate` (`γ`) node supporting `COUNT`/`SUM`/`MIN`/`MAX`.
    pub fn aggregate(
        &mut self,
        input: NodeId,
        group_by: Vec<usize>,
        aggs: Vec<StreamAgg>,
    ) -> Result<NodeId> {
        self.validate_node(input)?;
        Ok(self.push_node(PlanNode::Aggregate {
            input,
            group_by,
            aggs,
        }))
    }

    /// Adds an incremental `Distinct` node.
    pub fn distinct(&mut self, input: NodeId) -> Result<NodeId> {
        self.validate_node(input)?;
        Ok(self.push_node(PlanNode::Distinct { input }))
    }

    /// Adds an incremental `Union` (`distinct = true`) or `UnionAll` (`distinct = false`) node.
    pub fn union(&mut self, left: NodeId, right: NodeId, distinct: bool) -> Result<NodeId> {
        self.validate_node(left)?;
        self.validate_node(right)?;
        let merged = self.push_node(PlanNode::UnionAll { left, right });
        if distinct {
            Ok(self.push_node(PlanNode::Distinct { input: merged }))
        } else {
            Ok(merged)
        }
    }

    /// Adds an incremental `TopK` (`ORDER BY ... LIMIT k`) node.
    pub fn top_k(
        &mut self,
        input: NodeId,
        order_by: Vec<OrderKey>,
        limit: usize,
    ) -> Result<NodeId> {
        self.validate_node(input)?;
        Ok(self.push_node(PlanNode::TopK {
            input,
            order_by,
            limit,
        }))
    }

    /// Adds a bounded iterative `Reachability` (recursive CTE transitive closure) node using
    /// flat non-recursive DRed (`Delete-and-Rederive`, `CLAUDE.md §11`).
    pub fn reachability(
        &mut self,
        seeds_input: NodeId,
        edges_input: NodeId,
        seed_col: usize,
        edge_from_col: usize,
        edge_to_col: usize,
        max_hops: Option<usize>,
    ) -> Result<NodeId> {
        self.validate_node(seeds_input)?;
        self.validate_node(edges_input)?;
        Ok(self.push_node(PlanNode::Reachability {
            seeds_input,
            edges_input,
            seed_col,
            edge_from_col,
            edge_to_col,
            max_hops,
        }))
    }

    /// Finalizes the plan with `output` as the root emitted stream.
    pub fn build(self, output: NodeId) -> Result<StreamPlan> {
        self.validate_node(output)?;
        let mut watched_tables = Vec::new();
        for node in &self.nodes {
            if let PlanNode::Input { table } = node {
                watched_tables.push(*table);
            }
        }
        watched_tables.sort_unstable();
        watched_tables.dedup();
        Ok(StreamPlan {
            nodes: self.nodes,
            output,
            watched_tables,
        })
    }
}

/// Push-driven subscription handle backed by [`EventBell`] (`event-driven`).
#[derive(Clone)]
pub struct ViewSubscription {
    view_id: ViewId,
    bell: Arc<EventBell>,
}

impl std::fmt::Debug for ViewSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViewSubscription")
            .field("view_id", &self.view_id)
            .field("epoch", &self.bell.epoch())
            .finish()
    }
}

impl ViewSubscription {
    #[inline]
    #[must_use]
    pub const fn view_id(&self) -> ViewId {
        self.view_id
    }

    #[inline]
    #[must_use]
    pub fn bell(&self) -> &EventBell {
        &self.bell
    }

    /// Returns a cloned handle to the underlying [`EventBell`] for cross-thread consumer parking.
    #[inline]
    #[must_use]
    pub fn bell_arc(&self) -> Arc<EventBell> {
        Arc::clone(&self.bell)
    }

    #[inline]
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.bell.epoch()
    }

    /// Parks event-driven until the view emits a delta advancing its epoch past `seen_epoch`.
    #[inline]
    pub fn wait_since(&self, seen_epoch: u64) -> u64 {
        self.bell.wait_since(seen_epoch)
    }

    /// Parks event-driven until the view advances past `seen_epoch` or `deadline` expires.
    #[inline]
    pub fn wait_until(&self, seen_epoch: u64, deadline: Instant) -> Option<u64> {
        self.bell.wait_until(seen_epoch, deadline)
    }
}

/// Result of feeding a transaction batch or [`CommitEnvelope`](crate::storage::versioned::commit_envelope::CommitEnvelope)
/// into [`DbspEngine`].
#[derive(Debug, Clone)]
pub enum StepOutcome {
    /// Batch was `InFlight` or `Aborted`; zero operators evaluated and zero bells rung.
    Ignored(BatchVisibility),
    /// Committed batch applied across registered views.
    Applied {
        commit_ts: u64,
        views_notified: usize,
        view_errors: Vec<(ViewId, LimboError)>,
    },
}

// --- Stateful Operator Internals ---

#[derive(Default)]
struct JoinIndex {
    buckets: FxHashMap<Vec<u8>, BTreeMap<Vec<u8>, i64>>,
}

impl JoinIndex {
    fn apply_row(
        &mut self,
        key: &[u8],
        row: &[u8],
        delta_w: i64,
        budget: &mut ViewBudget,
        what: &'static str,
    ) -> Result<()> {
        if delta_w == 0 {
            return Ok(());
        }
        if let Some(bucket) = self.buckets.get_mut(key) {
            if let Some(cur) = bucket.get_mut(row) {
                let next = cur
                    .checked_add(delta_w)
                    .ok_or(LimboError::IntegerOverflow)?;
                if next == 0 {
                    bucket.remove(row);
                    let freed = u64::try_from(row.len().saturating_add(ENTRY_OVERHEAD_BYTES))
                        .unwrap_or(u64::MAX);
                    budget.release(freed);
                    if bucket.is_empty() {
                        self.buckets.remove(key);
                        let key_freed =
                            u64::try_from(key.len().saturating_add(ENTRY_OVERHEAD_BYTES))
                                .unwrap_or(u64::MAX);
                        budget.release(key_freed);
                    }
                } else {
                    *cur = next;
                }
                return Ok(());
            }
            let charge =
                u64::try_from(row.len().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
            budget.try_charge(what, charge)?;
            bucket.insert(row.to_vec(), delta_w);
            return Ok(());
        }

        let charge = u64::try_from(
            key.len()
                .saturating_add(row.len())
                .saturating_add(ENTRY_OVERHEAD_BYTES.saturating_mul(2)),
        )
        .unwrap_or(u64::MAX);
        budget.try_charge(what, charge)?;
        let mut bucket = BTreeMap::new();
        bucket.insert(row.to_vec(), delta_w);
        self.buckets.insert(key.to_vec(), bucket);
        Ok(())
    }

    fn is_matched(&self, key: &[u8]) -> bool {
        self.buckets.get(key).is_some_and(|b| !b.is_empty())
    }
}

#[derive(Default)]
struct AggSlotState {
    non_null_count: i64,
    int_sum: i128,
    int_count: i64,
    float_count: i64,
    float_values: BTreeMap<OrderedSqlVal, i64>,
    ordered_values: BTreeMap<OrderedSqlVal, i64>,
}

impl AggSlotState {
    fn update(
        &mut self,
        agg: StreamAgg,
        row: &[BorrowedVal<'_>],
        weight: i64,
        budget: &mut ViewBudget,
    ) -> Result<()> {
        match agg {
            StreamAgg::CountAll => Ok(()),
            StreamAgg::CountCol(col) => {
                let val = row.get(col).copied().unwrap_or(BorrowedVal::Null);
                if !matches!(val, BorrowedVal::Null) {
                    self.non_null_count = self
                        .non_null_count
                        .checked_add(weight)
                        .ok_or(LimboError::IntegerOverflow)?;
                }
                Ok(())
            }
            StreamAgg::Sum(col) => {
                let val = row.get(col).copied().unwrap_or(BorrowedVal::Null);
                match val {
                    BorrowedVal::Null => Ok(()),
                    BorrowedVal::Integer(n) => {
                        let term = i128::from(n)
                            .checked_mul(i128::from(weight))
                            .ok_or(LimboError::IntegerOverflow)?;
                        self.int_sum = self
                            .int_sum
                            .checked_add(term)
                            .ok_or(LimboError::IntegerOverflow)?;
                        self.int_count = self
                            .int_count
                            .checked_add(weight)
                            .ok_or(LimboError::IntegerOverflow)?;
                        Ok(())
                    }
                    BorrowedVal::Float(bits) => {
                        self.float_count = self
                            .float_count
                            .checked_add(weight)
                            .ok_or(LimboError::IntegerOverflow)?;
                        update_ordered_multiset(
                            &mut self.float_values,
                            OrderedSqlVal::Float(bits),
                            weight,
                            budget,
                            "dbsp_agg_sum_float",
                        )
                    }
                    BorrowedVal::Text(_) | BorrowedVal::Blob(_) => Ok(()),
                }
            }
            StreamAgg::Min(col) | StreamAgg::Max(col) => {
                let val = row.get(col).copied().unwrap_or(BorrowedVal::Null);
                if matches!(val, BorrowedVal::Null) {
                    return Ok(());
                }
                update_ordered_multiset(
                    &mut self.ordered_values,
                    OrderedSqlVal::from_borrowed(val),
                    weight,
                    budget,
                    "dbsp_agg_minmax",
                )
            }
        }
    }

    fn current_value(&self, agg: StreamAgg, group_row_count: i64) -> Result<Value> {
        match agg {
            StreamAgg::CountAll => Ok(Value::from_i64(group_row_count)),
            StreamAgg::CountCol(_) => Ok(Value::from_i64(self.non_null_count)),
            StreamAgg::Sum(_) => {
                if self.int_count == 0 && self.float_count == 0 {
                    Ok(Value::Null)
                } else if self.float_count == 0 {
                    let exact =
                        i64::try_from(self.int_sum).map_err(|_| LimboError::IntegerOverflow)?;
                    Ok(Value::from_i64(exact))
                } else {
                    let mut total = self.int_sum as f64;
                    for (val, &w) in &self.float_values {
                        if let OrderedSqlVal::Float(bits) = val {
                            total += f64::from_bits(*bits) * (w as f64);
                        }
                    }
                    Ok(Value::from_f64(total))
                }
            }
            StreamAgg::Min(_) => match self.ordered_values.first_key_value() {
                Some((v, _)) => v.to_value(),
                None => Ok(Value::Null),
            },
            StreamAgg::Max(_) => match self.ordered_values.last_key_value() {
                Some((v, _)) => v.to_value(),
                None => Ok(Value::Null),
            },
        }
    }

    fn release_all(&mut self, budget: &mut ViewBudget) {
        for (val, _) in std::mem::take(&mut self.float_values) {
            let bytes = u64::try_from(val.heap_bytes().saturating_add(ENTRY_OVERHEAD_BYTES))
                .unwrap_or(u64::MAX);
            budget.release(bytes);
        }
        for (val, _) in std::mem::take(&mut self.ordered_values) {
            let bytes = u64::try_from(val.heap_bytes().saturating_add(ENTRY_OVERHEAD_BYTES))
                .unwrap_or(u64::MAX);
            budget.release(bytes);
        }
    }
}

fn update_ordered_multiset(
    map: &mut BTreeMap<OrderedSqlVal, i64>,
    key: OrderedSqlVal,
    delta_w: i64,
    budget: &mut ViewBudget,
    what: &'static str,
) -> Result<()> {
    if delta_w == 0 {
        return Ok(());
    }
    if let Some(cur) = map.get_mut(&key) {
        let next = cur
            .checked_add(delta_w)
            .ok_or(LimboError::IntegerOverflow)?;
        if next == 0 {
            let freed = u64::try_from(key.heap_bytes().saturating_add(ENTRY_OVERHEAD_BYTES))
                .unwrap_or(u64::MAX);
            map.remove(&key);
            budget.release(freed);
        } else {
            *cur = next;
        }
        return Ok(());
    }
    let charge =
        u64::try_from(key.heap_bytes().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
    budget.try_charge(what, charge)?;
    map.insert(key, delta_w);
    Ok(())
}

struct GroupEntry {
    group_values: Vec<Value>,
    row_count: i64,
    slots: Vec<AggSlotState>,
    emitted_row: Option<Vec<u8>>,
    charged_base_bytes: u64,
}

impl GroupEntry {
    fn encode_output(&self, aggs: &[StreamAgg]) -> Result<Vec<u8>> {
        let mut cols = Vec::with_capacity(self.group_values.len().saturating_add(aggs.len()));
        cols.extend(self.group_values.iter().cloned());
        for (idx, &agg) in aggs.iter().enumerate() {
            let slot = self
                .slots
                .get(idx)
                .ok_or_else(|| LimboError::InternalError("missing aggregate slot".into()))?;
            cols.push(slot.current_value(agg, self.row_count)?);
        }
        let mut out = Vec::new();
        encode_values_into(&cols, &mut out)?;
        Ok(out)
    }

    fn release_all(mut self, budget: &mut ViewBudget) {
        for slot in &mut self.slots {
            slot.release_all(budget);
        }
        if let Some(prev) = self.emitted_row.take() {
            budget.release(u64::try_from(prev.len()).unwrap_or(u64::MAX));
        }
        budget.release(self.charged_base_bytes);
    }
}

struct GraphDelta<'a> {
    inserted_seeds: &'a [Vec<u8>],
    deleted_seeds: &'a [Vec<u8>],
    inserted_edges: &'a [(Vec<u8>, Vec<u8>)],
    deleted_edges: &'a [(Vec<u8>, Vec<u8>)],
}

struct ReachabilityState {
    seed_col: usize,
    edge_from_col: usize,
    edge_to_col: usize,
    max_hops: Option<usize>,
    seeds: FxHashMap<Vec<u8>, i64>,
    fwd_edges: FxHashMap<Vec<u8>, BTreeMap<Vec<u8>, i64>>,
    rev_edges: FxHashMap<Vec<u8>, BTreeMap<Vec<u8>, i64>>,
    reachable: FxHashSet<Vec<u8>>,
    hop_dist: FxHashMap<Vec<u8>, usize>,
}

impl ReachabilityState {
    fn new(
        seed_col: usize,
        edge_from_col: usize,
        edge_to_col: usize,
        max_hops: Option<usize>,
    ) -> Self {
        Self {
            seed_col,
            edge_from_col,
            edge_to_col,
            max_hops,
            seeds: FxHashMap::default(),
            fwd_edges: FxHashMap::default(),
            rev_edges: FxHashMap::default(),
            reachable: FxHashSet::default(),
            hop_dist: FxHashMap::default(),
        }
    }

    fn apply_seed(
        &mut self,
        node: Vec<u8>,
        delta_w: i64,
        budget: &mut ViewBudget,
        inserted: &mut Vec<Vec<u8>>,
        deleted: &mut Vec<Vec<u8>>,
    ) -> Result<()> {
        if delta_w == 0 {
            return Ok(());
        }
        let prev = self.seeds.get(&node).copied().unwrap_or(0);
        let next = prev
            .checked_add(delta_w)
            .ok_or(LimboError::IntegerOverflow)?;
        if prev <= 0 && next > 0 {
            let charge =
                u64::try_from(node.len().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
            budget.try_charge("dbsp_reach_seed", charge)?;
            self.seeds.insert(node.clone(), next);
            inserted.push(node);
        } else if prev > 0 && next <= 0 {
            self.seeds.remove(&node);
            let freed =
                u64::try_from(node.len().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
            budget.release(freed);
            deleted.push(node);
        } else if next != 0 {
            self.seeds.insert(node, next);
        }
        Ok(())
    }

    fn apply_edge(
        &mut self,
        from: Vec<u8>,
        to: Vec<u8>,
        delta_w: i64,
        budget: &mut ViewBudget,
        inserted: &mut Vec<(Vec<u8>, Vec<u8>)>,
        deleted: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<()> {
        if delta_w == 0 {
            return Ok(());
        }
        let prev = self
            .fwd_edges
            .get(&from)
            .and_then(|m| m.get(&to))
            .copied()
            .unwrap_or(0);
        let next = prev
            .checked_add(delta_w)
            .ok_or(LimboError::IntegerOverflow)?;
        if prev <= 0 && next > 0 {
            let charge = u64::try_from(
                from.len()
                    .saturating_add(to.len())
                    .saturating_mul(2)
                    .saturating_add(ENTRY_OVERHEAD_BYTES.saturating_mul(2)),
            )
            .unwrap_or(u64::MAX);
            budget.try_charge("dbsp_reach_edge", charge)?;
            self.fwd_edges
                .entry(from.clone())
                .or_default()
                .insert(to.clone(), next);
            self.rev_edges
                .entry(to.clone())
                .or_default()
                .insert(from.clone(), next);
            inserted.push((from, to));
        } else if prev > 0 && next <= 0 {
            if let Some(m) = self.fwd_edges.get_mut(&from) {
                m.remove(&to);
                if m.is_empty() {
                    self.fwd_edges.remove(&from);
                }
            }
            if let Some(m) = self.rev_edges.get_mut(&to) {
                m.remove(&from);
                if m.is_empty() {
                    self.rev_edges.remove(&to);
                }
            }
            let freed = u64::try_from(
                from.len()
                    .saturating_add(to.len())
                    .saturating_mul(2)
                    .saturating_add(ENTRY_OVERHEAD_BYTES.saturating_mul(2)),
            )
            .unwrap_or(u64::MAX);
            budget.release(freed);
            deleted.push((from, to));
        } else if next != 0 {
            if let Some(m) = self.fwd_edges.get_mut(&from) {
                m.insert(to.clone(), next);
            }
            if let Some(m) = self.rev_edges.get_mut(&to) {
                m.insert(from, next);
            }
        }
        Ok(())
    }

    fn step(
        &mut self,
        seeds_delta: &ZSetDeltaSlab,
        edges_delta: &ZSetDeltaSlab,
        out_slab: &mut ZSetDeltaSlab,
        budget: &mut ViewBudget,
    ) -> Result<()> {
        if seeds_delta.is_empty() && edges_delta.is_empty() {
            return Ok(());
        }

        let mut scratch_cols = Vec::new();
        let mut node_buf = Vec::new();
        let mut from_buf = Vec::new();
        let mut to_buf = Vec::new();

        let mut inserted_seeds = Vec::new();
        let mut deleted_seeds = Vec::new();
        let mut inserted_edges = Vec::new();
        let mut deleted_edges = Vec::new();

        for (entry, key_bytes) in seeds_delta.iter() {
            decode_borrowed_record(key_bytes, &mut scratch_cols)?;
            let val = scratch_cols
                .get(self.seed_col)
                .copied()
                .unwrap_or(BorrowedVal::Null);
            if matches!(val, BorrowedVal::Null) {
                continue;
            }
            node_buf.clear();
            encode_borrowed_record_into(&[val], &mut node_buf)?;
            self.apply_seed(
                node_buf.clone(),
                entry.weight,
                budget,
                &mut inserted_seeds,
                &mut deleted_seeds,
            )?;
        }

        for (entry, key_bytes) in edges_delta.iter() {
            decode_borrowed_record(key_bytes, &mut scratch_cols)?;
            let from_v = scratch_cols
                .get(self.edge_from_col)
                .copied()
                .unwrap_or(BorrowedVal::Null);
            let to_v = scratch_cols
                .get(self.edge_to_col)
                .copied()
                .unwrap_or(BorrowedVal::Null);
            if matches!(from_v, BorrowedVal::Null) || matches!(to_v, BorrowedVal::Null) {
                continue;
            }
            from_buf.clear();
            encode_borrowed_record_into(&[from_v], &mut from_buf)?;
            to_buf.clear();
            encode_borrowed_record_into(&[to_v], &mut to_buf)?;
            self.apply_edge(
                from_buf.clone(),
                to_buf.clone(),
                entry.weight,
                budget,
                &mut inserted_edges,
                &mut deleted_edges,
            )?;
        }

        let delta = GraphDelta {
            inserted_seeds: &inserted_seeds,
            deleted_seeds: &deleted_seeds,
            inserted_edges: &inserted_edges,
            deleted_edges: &deleted_edges,
        };

        match self.max_hops {
            None => self.step_unbounded_dred(&delta, out_slab, budget),
            Some(max_h) => self.step_bounded_hops(max_h, &delta, out_slab, budget),
        }
    }

    fn step_unbounded_dred(
        &mut self,
        delta: &GraphDelta<'_>,
        out_slab: &mut ZSetDeltaSlab,
        budget: &mut ViewBudget,
    ) -> Result<()> {
        let GraphDelta {
            inserted_seeds,
            deleted_seeds,
            inserted_edges,
            deleted_edges,
        } = *delta;
        // Phase 1: Iterative over-delete BFS.
        let mut suspect: FxHashSet<Vec<u8>> = FxHashSet::default();
        let mut over_del_q: VecDeque<Vec<u8>> = VecDeque::new();

        for s in deleted_seeds {
            if self.reachable.contains(s) && suspect.insert(s.clone()) {
                over_del_q.push_back(s.clone());
            }
        }
        for (u, v) in deleted_edges {
            if self.reachable.contains(u) && self.reachable.contains(v) && suspect.insert(v.clone())
            {
                over_del_q.push_back(v.clone());
            }
        }

        while let Some(u) = over_del_q.pop_front() {
            if let Some(nbrs) = self.fwd_edges.get(&u) {
                for v in nbrs.keys() {
                    if self.reachable.contains(v) && suspect.insert(v.clone()) {
                        over_del_q.push_back(v.clone());
                    }
                }
            }
        }

        // Phase 2: Iterative re-derivation from surviving seeds and non-suspect reachable parents.
        if !suspect.is_empty() {
            let mut rederive_q: VecDeque<Vec<u8>> = VecDeque::new();
            let mut directly_supported: Vec<Vec<u8>> = Vec::new();

            for x in &suspect {
                let supported = self.seeds.contains_key(x)
                    || self.rev_edges.get(x).is_some_and(|parents| {
                        parents
                            .keys()
                            .any(|p| self.reachable.contains(p) && !suspect.contains(p))
                    });
                if supported {
                    directly_supported.push(x.clone());
                }
            }

            for x in directly_supported {
                if suspect.remove(&x) {
                    rederive_q.push_back(x);
                }
            }

            while let Some(u) = rederive_q.pop_front() {
                if let Some(nbrs) = self.fwd_edges.get(&u) {
                    for v in nbrs.keys() {
                        if suspect.remove(v) {
                            rederive_q.push_back(v.clone());
                        }
                    }
                }
            }

            for dead in suspect {
                if self.reachable.remove(&dead) {
                    let freed = u64::try_from(dead.len().saturating_add(ENTRY_OVERHEAD_BYTES))
                        .unwrap_or(u64::MAX);
                    budget.release(freed);
                    out_slab.push_raw(&dead, -1)?;
                }
            }
        }

        // Phase 3: Iterative semi-naive insert BFS.
        let mut ins_q: VecDeque<Vec<u8>> = VecDeque::new();
        for s in inserted_seeds {
            if !self.reachable.contains(s) {
                let charge =
                    u64::try_from(s.len().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
                budget.try_charge("dbsp_reach_node", charge)?;
                self.reachable.insert(s.clone());
                out_slab.push_raw(s, 1)?;
                ins_q.push_back(s.clone());
            }
        }
        for (u, v) in inserted_edges {
            if self.reachable.contains(u) && !self.reachable.contains(v) {
                let charge =
                    u64::try_from(v.len().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
                budget.try_charge("dbsp_reach_node", charge)?;
                self.reachable.insert(v.clone());
                out_slab.push_raw(v, 1)?;
                ins_q.push_back(v.clone());
            }
        }

        while let Some(u) = ins_q.pop_front() {
            if let Some(nbrs) = self.fwd_edges.get(&u) {
                let next_nodes: Vec<Vec<u8>> = nbrs.keys().cloned().collect();
                for v in next_nodes {
                    if !self.reachable.contains(&v) {
                        let charge = u64::try_from(v.len().saturating_add(ENTRY_OVERHEAD_BYTES))
                            .unwrap_or(u64::MAX);
                        budget.try_charge("dbsp_reach_node", charge)?;
                        self.reachable.insert(v.clone());
                        out_slab.push_raw(&v, 1)?;
                        ins_q.push_back(v);
                    }
                }
            }
        }

        out_slab.consolidate()
    }

    fn step_bounded_hops(
        &mut self,
        max_h: usize,
        delta: &GraphDelta<'_>,
        out_slab: &mut ZSetDeltaSlab,
        budget: &mut ViewBudget,
    ) -> Result<()> {
        let GraphDelta {
            inserted_seeds,
            deleted_seeds,
            inserted_edges,
            deleted_edges,
        } = *delta;
        // Phase 1: Invalidate nodes whose shortest path could have increased.
        let mut suspect: FxHashMap<Vec<u8>, usize> = FxHashMap::default();
        let mut inv_q: VecDeque<(Vec<u8>, usize)> = VecDeque::new();

        for s in deleted_seeds {
            if self.hop_dist.get(s) == Some(&0) && !suspect.contains_key(s) {
                suspect.insert(s.clone(), 0);
                inv_q.push_back((s.clone(), 0));
            }
        }
        for (u, v) in deleted_edges {
            if let (Some(&du), Some(&dv)) = (self.hop_dist.get(u), self.hop_dist.get(v)) {
                if dv == du.saturating_add(1) && !suspect.contains_key(v) {
                    suspect.insert(v.clone(), dv);
                    inv_q.push_back((v.clone(), dv));
                }
            }
        }

        while let Some((u, du)) = inv_q.pop_front() {
            let next_d = du.saturating_add(1);
            if let Some(nbrs) = self.fwd_edges.get(&u) {
                for v in nbrs.keys() {
                    if self.hop_dist.get(v) == Some(&next_d) && !suspect.contains_key(v) {
                        suspect.insert(v.clone(), next_d);
                        inv_q.push_back((v.clone(), next_d));
                    }
                }
            }
        }

        for node in suspect.keys() {
            if self.hop_dist.remove(node).is_some() {
                let freed = u64::try_from(node.len().saturating_add(ENTRY_OVERHEAD_BYTES))
                    .unwrap_or(u64::MAX);
                budget.release(freed);
            }
        }

        // Phase 2: Unified monotonic multi-source shortest-hop relaxation up to `max_h`.
        let mut heap: BinaryHeap<Reverse<(usize, Vec<u8>)>> = BinaryHeap::new();

        for s in inserted_seeds {
            heap.push(Reverse((0, s.clone())));
        }
        for x in suspect.keys() {
            if self.seeds.contains_key(x) {
                heap.push(Reverse((0, x.clone())));
            } else if let Some(parents) = self.rev_edges.get(x) {
                let mut best: Option<usize> = None;
                for p in parents.keys() {
                    if let Some(&dp) = self.hop_dist.get(p) {
                        if dp < max_h {
                            let cand = dp.saturating_add(1);
                            best = Some(best.map_or(cand, |b| b.min(cand)));
                        }
                    }
                }
                if let Some(d) = best {
                    heap.push(Reverse((d, x.clone())));
                }
            }
        }
        for (u, v) in inserted_edges {
            if let Some(&du) = self.hop_dist.get(u) {
                if du < max_h {
                    heap.push(Reverse((du.saturating_add(1), v.clone())));
                }
            }
        }

        let mut newly_added: Vec<Vec<u8>> = Vec::new();
        while let Some(Reverse((d, node))) = heap.pop() {
            if d > max_h {
                continue;
            }
            if self.hop_dist.get(&node).is_some_and(|&cur| cur <= d) {
                continue;
            }
            let was_present_now = self.hop_dist.contains_key(&node);
            if !was_present_now {
                let charge = u64::try_from(node.len().saturating_add(ENTRY_OVERHEAD_BYTES))
                    .unwrap_or(u64::MAX);
                budget.try_charge("dbsp_reach_hop_node", charge)?;
                if !suspect.contains_key(&node) {
                    newly_added.push(node.clone());
                }
            }
            self.hop_dist.insert(node.clone(), d);

            if d < max_h {
                let nd = d.saturating_add(1);
                if let Some(nbrs) = self.fwd_edges.get(&node) {
                    for v in nbrs.keys() {
                        if self.hop_dist.get(v).is_none_or(|&cur| nd < cur) {
                            heap.push(Reverse((nd, v.clone())));
                        }
                    }
                }
            }
        }

        // Phase 3: Emit exact +/-1 set transitions.
        for dead in suspect.keys() {
            if !self.hop_dist.contains_key(dead) {
                out_slab.push_raw(dead, -1)?;
            }
        }
        for added in newly_added {
            out_slab.push_raw(&added, 1)?;
        }

        out_slab.consolidate()
    }
}

struct DistinctEntry {
    emitted_row: Vec<u8>,
    weight: i64,
    charged_bytes: u64,
}

enum RuntimeNode {
    Input {
        table: TableId,
    },
    Filter {
        input: NodeId,
        predicate: FilterPredicate,
    },
    Project {
        input: NodeId,
        exprs: Vec<ProjectExpr>,
    },
    InnerJoin {
        left: NodeId,
        right: NodeId,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        left_state: JoinIndex,
        right_state: JoinIndex,
    },
    LeftJoin {
        left: NodeId,
        right: NodeId,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        right_arity: usize,
        left_state: JoinIndex,
        right_state: JoinIndex,
    },
    Aggregate {
        input: NodeId,
        group_by: Vec<usize>,
        aggs: Vec<StreamAgg>,
        groups: FxHashMap<Vec<u8>, GroupEntry>,
    },
    Distinct {
        input: NodeId,
        counts: FxHashMap<Vec<u8>, DistinctEntry>,
    },
    UnionAll {
        left: NodeId,
        right: NodeId,
    },
    TopK {
        input: NodeId,
        order_by: Vec<OrderKey>,
        limit: usize,
        all_rows: BTreeMap<TopKKey, i64>,
        emitted: BTreeMap<Vec<u8>, i64>,
        total_emitted: i64,
        kth_boundary: Option<TopKKey>,
    },
    Reachability {
        seeds_input: NodeId,
        edges_input: NodeId,
        state: ReachabilityState,
    },
}

fn extract_join_key(
    cols: &[BorrowedVal<'_>],
    key_indices: &[usize],
    buf: &mut Vec<u8>,
) -> Result<bool> {
    buf.clear();
    for &idx in key_indices {
        let val = cols.get(idx).copied().unwrap_or(BorrowedVal::Null);
        if matches!(val, BorrowedVal::Null) {
            return Ok(false);
        }
    }
    let arity = u16::try_from(key_indices.len()).map_err(|_| LimboError::TooBig)?;
    buf.extend_from_slice(&arity.to_le_bytes());
    for &idx in key_indices {
        let val = cols.get(idx).copied().unwrap_or(BorrowedVal::Null);
        if let Err(err) = encode_borrowed_val_into(val.canonical_sql_key(), buf) {
            buf.clear();
            return Err(err);
        }
    }
    Ok(true)
}

fn encode_concat_rows(
    left_cols: &[BorrowedVal<'_>],
    right_cols: &[BorrowedVal<'_>],
    dst: &mut Vec<u8>,
) -> Result<()> {
    dst.clear();
    let total_arity = left_cols
        .len()
        .checked_add(right_cols.len())
        .ok_or(LimboError::TooBig)?;
    let arity = u16::try_from(total_arity).map_err(|_| LimboError::TooBig)?;
    dst.extend_from_slice(&arity.to_le_bytes());
    for &col in left_cols {
        if let Err(err) = encode_borrowed_val_into(col, dst) {
            dst.clear();
            return Err(err);
        }
    }
    for &col in right_cols {
        if let Err(err) = encode_borrowed_val_into(col, dst) {
            dst.clear();
            return Err(err);
        }
    }
    Ok(())
}

fn encode_null_padded_row(
    left_cols: &[BorrowedVal<'_>],
    right_arity: usize,
    dst: &mut Vec<u8>,
) -> Result<()> {
    dst.clear();
    let total_arity = left_cols
        .len()
        .checked_add(right_arity)
        .ok_or(LimboError::TooBig)?;
    let arity = u16::try_from(total_arity).map_err(|_| LimboError::TooBig)?;
    dst.extend_from_slice(&arity.to_le_bytes());
    for &col in left_cols {
        if let Err(err) = encode_borrowed_val_into(col, dst) {
            dst.clear();
            return Err(err);
        }
    }
    for _ in 0..right_arity {
        if let Err(err) = encode_borrowed_val_into(BorrowedVal::Null, dst) {
            dst.clear();
            return Err(err);
        }
    }
    Ok(())
}

struct StreamingView {
    name: String,
    watched_tables: Vec<TableId>,
    nodes: Vec<RuntimeNode>,
    node_outputs: Vec<ZSetDeltaSlab>,
    output_node: NodeId,
    budget: ViewBudget,
    status: ViewStatus,
    fault_error: Option<LimboError>,
    materialized: BTreeMap<Vec<u8>, i64>,
    last_delta: ZSetDeltaSlab,
    delta_events: u64,
    bell: Arc<EventBell>,
}

impl StreamingView {
    fn from_plan(
        id: ViewId,
        name: String,
        plan: StreamPlan,
        max_view_bytes: u64,
    ) -> Result<(Self, ViewSubscription)> {
        let mut nodes = Vec::with_capacity(plan.nodes.len());
        let mut node_outputs = Vec::with_capacity(plan.nodes.len());
        let mut has_global_agg = false;

        for pn in plan.nodes {
            node_outputs.push(ZSetDeltaSlab::new());
            let rn = match pn {
                PlanNode::Input { table } => RuntimeNode::Input { table },
                PlanNode::Filter { input, predicate } => RuntimeNode::Filter { input, predicate },
                PlanNode::Project { input, exprs } => RuntimeNode::Project { input, exprs },
                PlanNode::InnerJoin {
                    left,
                    right,
                    left_keys,
                    right_keys,
                } => RuntimeNode::InnerJoin {
                    left,
                    right,
                    left_keys,
                    right_keys,
                    left_state: JoinIndex::default(),
                    right_state: JoinIndex::default(),
                },
                PlanNode::LeftJoin {
                    left,
                    right,
                    left_keys,
                    right_keys,
                    right_arity,
                } => RuntimeNode::LeftJoin {
                    left,
                    right,
                    left_keys,
                    right_keys,
                    right_arity,
                    left_state: JoinIndex::default(),
                    right_state: JoinIndex::default(),
                },
                PlanNode::Aggregate {
                    input,
                    group_by,
                    aggs,
                } => {
                    if group_by.is_empty() {
                        has_global_agg = true;
                    }
                    RuntimeNode::Aggregate {
                        input,
                        group_by,
                        aggs,
                        groups: FxHashMap::default(),
                    }
                }
                PlanNode::Distinct { input } => RuntimeNode::Distinct {
                    input,
                    counts: FxHashMap::default(),
                },
                PlanNode::UnionAll { left, right } => RuntimeNode::UnionAll { left, right },
                PlanNode::TopK {
                    input,
                    order_by,
                    limit,
                } => RuntimeNode::TopK {
                    input,
                    order_by,
                    limit,
                    all_rows: BTreeMap::new(),
                    emitted: BTreeMap::new(),
                    total_emitted: 0,
                    kth_boundary: None,
                },
                PlanNode::Reachability {
                    seeds_input,
                    edges_input,
                    seed_col,
                    edge_from_col,
                    edge_to_col,
                    max_hops,
                } => RuntimeNode::Reachability {
                    seeds_input,
                    edges_input,
                    state: ReachabilityState::new(seed_col, edge_from_col, edge_to_col, max_hops),
                },
            };
            nodes.push(rn);
        }

        let bell = Arc::new(EventBell::new());
        let sub = ViewSubscription {
            view_id: id,
            bell: Arc::clone(&bell),
        };
        let mut view = Self {
            name,
            watched_tables: plan.watched_tables,
            nodes,
            node_outputs,
            output_node: plan.output,
            budget: ViewBudget::new(max_view_bytes),
            status: ViewStatus::Active,
            fault_error: None,
            materialized: BTreeMap::new(),
            last_delta: ZSetDeltaSlab::new(),
            delta_events: 0,
            bell,
        };

        if has_global_agg {
            view.bootstrap_global_aggregates()?;
        }

        Ok((view, sub))
    }

    fn bootstrap_global_aggregates(&mut self) -> Result<()> {
        let empty = FxHashMap::default();
        self.execute_topological(&empty, true)?;
        let out_idx = self.output_node;
        if let Some(root_slab) = self.node_outputs.get(out_idx) {
            for (entry, key) in root_slab.iter() {
                apply_materialized_row(
                    &mut self.materialized,
                    key,
                    entry.weight,
                    &mut self.budget,
                )?;
            }
        }
        Ok(())
    }

    /// Hydrates a newly registered view from existing base-table rows as an initial positive-weight
    /// batch charged against `self.budget` without advancing `delta_events` or ringing `EventBell`.
    fn hydrate_initial(&mut self, table_deltas: &FxHashMap<TableId, &ZSetDeltaSlab>) -> Result<()> {
        if !self.watches_any(table_deltas) {
            return Ok(());
        }
        self.execute_topological(table_deltas, false)?;
        let mut init_delta = ZSetDeltaSlab::new();
        let out_idx = self.output_node;
        if let Some(root_slab) = self.node_outputs.get(out_idx) {
            init_delta.extend_from_slab(root_slab)?;
        }
        init_delta.consolidate()?;
        for (entry, key) in init_delta.iter() {
            apply_materialized_row(&mut self.materialized, key, entry.weight, &mut self.budget)?;
        }
        Ok(())
    }

    fn watches_any(&self, touched: &FxHashMap<TableId, &ZSetDeltaSlab>) -> bool {
        self.watched_tables
            .iter()
            .any(|t| touched.get(t).is_some_and(|s| !s.is_empty()))
    }

    fn fence_on_error(&mut self, err: &LimboError) {
        match err {
            LimboError::MemoryBudget(_) => {
                self.status = ViewStatus::BudgetExceeded {
                    held: self.budget.held_bytes(),
                    limit: self.budget.limit_bytes(),
                };
                self.fault_error = None;
            }
            other => {
                self.status = ViewStatus::Faulted(ViewFault::from_error(other));
                self.fault_error = Some(other.clone());
            }
        }
    }

    fn fenced_error(&self) -> Option<LimboError> {
        match self.status {
            ViewStatus::Active => None,
            ViewStatus::BudgetExceeded { held, limit } => {
                Some(LimboError::MemoryBudget(Box::new(BudgetFull {
                    what: "dbsp_view_budget_exceeded",
                    asked: 0,
                    held,
                    limit,
                })))
            }
            ViewStatus::Faulted(fault) => {
                Some(self.fault_error.clone().unwrap_or_else(|| fault.to_error()))
            }
        }
    }

    fn step_deltas(&mut self, table_deltas: &FxHashMap<TableId, &ZSetDeltaSlab>) -> Result<bool> {
        if let Some(err) = self.fenced_error() {
            return Err(err);
        }

        if !self.watches_any(table_deltas) {
            return Ok(false);
        }

        if let Err(err) = self.execute_topological(table_deltas, false) {
            self.fence_on_error(&err);
            return Err(err);
        }

        self.last_delta.clear();
        let out_idx = self.output_node;
        if let Some(root_slab) = self.node_outputs.get(out_idx) {
            if let Err(err) = self.last_delta.extend_from_slab(root_slab) {
                self.fence_on_error(&err);
                return Err(err);
            }
        }
        if let Err(err) = self.last_delta.consolidate() {
            self.fence_on_error(&err);
            return Err(err);
        }

        if self.last_delta.is_empty() {
            return Ok(false);
        }

        let mut apply_err = None;
        for (entry, key) in self.last_delta.iter() {
            if let Err(err) =
                apply_materialized_row(&mut self.materialized, key, entry.weight, &mut self.budget)
            {
                apply_err = Some(err);
                break;
            }
        }
        if let Some(err) = apply_err {
            self.fence_on_error(&err);
            return Err(err);
        }

        self.delta_events = self.delta_events.saturating_add(1);
        let _ = self.bell.ring_all();
        Ok(true)
    }

    fn execute_topological(
        &mut self,
        table_deltas: &FxHashMap<TableId, &ZSetDeltaSlab>,
        bootstrap_global_agg: bool,
    ) -> Result<()> {
        let node_count = self.nodes.len();
        let mut scratch_rpn = Vec::new();
        let mut scratch_key = Vec::new();
        let mut scratch_row = Vec::new();

        for idx in 0..node_count {
            let mut scratch_left = Vec::new();
            // Split `node_outputs` at `idx` so earlier node outputs `0..idx` are immutably
            // borrowed while `idx`'s output slab is mutably filled (zero clones, zero unsafe).
            let Some((prev_outputs, rest)) = self.node_outputs.split_at_mut_checked(idx) else {
                return Err(LimboError::InternalError(
                    "dbsp topological output split out of bounds".into(),
                ));
            };
            let Some(out_slab) = rest.first_mut() else {
                return Err(LimboError::InternalError(
                    "dbsp missing current output slab".into(),
                ));
            };
            out_slab.clear();

            let Some(node) = self.nodes.get_mut(idx) else {
                return Err(LimboError::InternalError(
                    "dbsp topological node out of bounds".into(),
                ));
            };

            match node {
                RuntimeNode::Input { table } => {
                    if let Some(in_slab) = table_deltas.get(table) {
                        out_slab.extend_from_slab(in_slab)?;
                    }
                }
                RuntimeNode::Filter { input, predicate } => {
                    let Some(in_slab) = prev_outputs.get(*input) else {
                        return Err(LimboError::InternalError("missing filter input".into()));
                    };
                    for (entry, key) in in_slab.iter() {
                        decode_borrowed_record(key, &mut scratch_left)?;
                        if evaluate_predicate_borrowed(predicate, &scratch_left) {
                            out_slab.push_hashed_raw(entry.hash128, key, entry.weight)?;
                        }
                    }
                }
                RuntimeNode::Project { input, exprs } => {
                    let Some(in_slab) = prev_outputs.get(*input) else {
                        return Err(LimboError::InternalError("missing project input".into()));
                    };
                    let mut proj_vals = Vec::with_capacity(exprs.len());
                    for (entry, key) in in_slab.iter() {
                        decode_borrowed_record(key, &mut scratch_left)?;
                        proj_vals.clear();
                        for expr in exprs.iter() {
                            proj_vals.push(expr.evaluate(&scratch_left, &mut scratch_rpn)?);
                        }
                        out_slab.push_values(&proj_vals, entry.weight)?;
                    }
                    out_slab.consolidate()?;
                }
                RuntimeNode::InnerJoin {
                    left,
                    right,
                    left_keys,
                    right_keys,
                    left_state,
                    right_state,
                } => {
                    let Some(left_delta) = prev_outputs.get(*left) else {
                        return Err(LimboError::InternalError("missing join left input".into()));
                    };
                    let Some(right_delta) = prev_outputs.get(*right) else {
                        return Err(LimboError::InternalError("missing join right input".into()));
                    };
                    if left_delta.is_empty() && right_delta.is_empty() {
                        continue;
                    }
                    // Step 1: δR ⋈ S_prev
                    {
                        let mut scratch_right = Vec::new();
                        for (entry, l_bytes) in left_delta.iter() {
                            decode_borrowed_record(l_bytes, &mut scratch_left)?;
                            if !extract_join_key(&scratch_left, left_keys, &mut scratch_key)? {
                                continue;
                            }
                            if let Some(s_bucket) = right_state.buckets.get(&scratch_key) {
                                for (r_bytes, &rw) in s_bucket {
                                    let w = entry
                                        .weight
                                        .checked_mul(rw)
                                        .ok_or(LimboError::IntegerOverflow)?;
                                    decode_borrowed_record(r_bytes, &mut scratch_right)?;
                                    encode_concat_rows(
                                        &scratch_left,
                                        &scratch_right,
                                        &mut scratch_row,
                                    )?;
                                    let projected_bytes = u64::try_from(
                                        out_slab
                                            .live_bytes()
                                            .saturating_add(scratch_row.len())
                                            .saturating_add(ENTRY_OVERHEAD_BYTES),
                                    )
                                    .unwrap_or(u64::MAX);
                                    self.budget.check_transient(
                                        "dbsp_inner_join_delta",
                                        projected_bytes,
                                    )?;
                                    out_slab.push_raw(&scratch_row, w)?;
                                }
                            }
                        }
                    }
                    // Step 2: R_new = R_prev + δR
                    for (entry, l_bytes) in left_delta.iter() {
                        decode_borrowed_record(l_bytes, &mut scratch_left)?;
                        if !extract_join_key(&scratch_left, left_keys, &mut scratch_key)? {
                            continue;
                        }
                        left_state.apply_row(
                            &scratch_key,
                            l_bytes,
                            entry.weight,
                            &mut self.budget,
                            "dbsp_inner_join_left",
                        )?;
                    }
                    // Step 3: R_new ⋈ δS
                    {
                        let mut scratch_right = Vec::new();
                        let mut scratch_l_row = Vec::new();
                        for (entry, r_bytes) in right_delta.iter() {
                            decode_borrowed_record(r_bytes, &mut scratch_right)?;
                            if !extract_join_key(&scratch_right, right_keys, &mut scratch_key)? {
                                continue;
                            }
                            if let Some(l_bucket) = left_state.buckets.get(&scratch_key) {
                                for (l_bytes, &lw) in l_bucket {
                                    let w = lw
                                        .checked_mul(entry.weight)
                                        .ok_or(LimboError::IntegerOverflow)?;
                                    decode_borrowed_record(l_bytes, &mut scratch_l_row)?;
                                    encode_concat_rows(
                                        &scratch_l_row,
                                        &scratch_right,
                                        &mut scratch_row,
                                    )?;
                                    let projected_bytes = u64::try_from(
                                        out_slab
                                            .live_bytes()
                                            .saturating_add(scratch_row.len())
                                            .saturating_add(ENTRY_OVERHEAD_BYTES),
                                    )
                                    .unwrap_or(u64::MAX);
                                    self.budget.check_transient(
                                        "dbsp_inner_join_delta",
                                        projected_bytes,
                                    )?;
                                    out_slab.push_raw(&scratch_row, w)?;
                                }
                            }
                        }
                    }
                    // Step 4: S_new = S_prev + δS
                    {
                        let mut scratch_right = Vec::new();
                        for (entry, r_bytes) in right_delta.iter() {
                            decode_borrowed_record(r_bytes, &mut scratch_right)?;
                            if !extract_join_key(&scratch_right, right_keys, &mut scratch_key)? {
                                continue;
                            }
                            right_state.apply_row(
                                &scratch_key,
                                r_bytes,
                                entry.weight,
                                &mut self.budget,
                                "dbsp_inner_join_right",
                            )?;
                        }
                    }
                    out_slab.consolidate()?;
                }
                RuntimeNode::LeftJoin {
                    left,
                    right,
                    left_keys,
                    right_keys,
                    right_arity,
                    left_state,
                    right_state,
                } => {
                    let Some(left_delta) = prev_outputs.get(*left) else {
                        return Err(LimboError::InternalError(
                            "missing left_join left input".into(),
                        ));
                    };
                    let Some(right_delta) = prev_outputs.get(*right) else {
                        return Err(LimboError::InternalError(
                            "missing left_join right input".into(),
                        ));
                    };
                    if left_delta.is_empty() && right_delta.is_empty() {
                        continue;
                    }
                    // Record previous match state for keys touched by δS.
                    let mut s_touched_was_matched: FxHashMap<Vec<u8>, bool> = FxHashMap::default();
                    {
                        let mut scratch_right = Vec::new();
                        for (_, r_bytes) in right_delta.iter() {
                            decode_borrowed_record(r_bytes, &mut scratch_right)?;
                            if extract_join_key(&scratch_right, right_keys, &mut scratch_key)? {
                                s_touched_was_matched
                                    .entry(scratch_key.clone())
                                    .or_insert_with(|| right_state.is_matched(&scratch_key));
                            }
                        }
                    }
                    // Step A: Probe δR against S_prev (and emit NULL-pads for unmatched/NULL keys).
                    {
                        let mut scratch_right = Vec::new();
                        for (entry, l_bytes) in left_delta.iter() {
                            decode_borrowed_record(l_bytes, &mut scratch_left)?;
                            if !extract_join_key(&scratch_left, left_keys, &mut scratch_key)? {
                                encode_null_padded_row(
                                    &scratch_left,
                                    *right_arity,
                                    &mut scratch_row,
                                )?;
                                out_slab.push_raw(&scratch_row, entry.weight)?;
                                continue;
                            }
                            if let Some(s_bucket) = right_state.buckets.get(&scratch_key) {
                                for (r_bytes, &rw) in s_bucket {
                                    let w = entry
                                        .weight
                                        .checked_mul(rw)
                                        .ok_or(LimboError::IntegerOverflow)?;
                                    decode_borrowed_record(r_bytes, &mut scratch_right)?;
                                    encode_concat_rows(
                                        &scratch_left,
                                        &scratch_right,
                                        &mut scratch_row,
                                    )?;
                                    let projected_bytes = u64::try_from(
                                        out_slab
                                            .live_bytes()
                                            .saturating_add(scratch_row.len())
                                            .saturating_add(ENTRY_OVERHEAD_BYTES),
                                    )
                                    .unwrap_or(u64::MAX);
                                    self.budget
                                        .check_transient("dbsp_left_join_delta", projected_bytes)?;
                                    out_slab.push_raw(&scratch_row, w)?;
                                }
                            } else {
                                encode_null_padded_row(
                                    &scratch_left,
                                    *right_arity,
                                    &mut scratch_row,
                                )?;
                                out_slab.push_raw(&scratch_row, entry.weight)?;
                            }
                        }
                    }
                    // Step B: Update R_new = R_prev + δR (for non-NULL join keys).
                    for (entry, l_bytes) in left_delta.iter() {
                        decode_borrowed_record(l_bytes, &mut scratch_left)?;
                        if !extract_join_key(&scratch_left, left_keys, &mut scratch_key)? {
                            continue;
                        }
                        left_state.apply_row(
                            &scratch_key,
                            l_bytes,
                            entry.weight,
                            &mut self.budget,
                            "dbsp_left_join_left",
                        )?;
                    }
                    // Step C: Probe R_new against δS.
                    {
                        let mut scratch_right = Vec::new();
                        let mut scratch_l_row = Vec::new();
                        for (entry, r_bytes) in right_delta.iter() {
                            decode_borrowed_record(r_bytes, &mut scratch_right)?;
                            if !extract_join_key(&scratch_right, right_keys, &mut scratch_key)? {
                                continue;
                            }
                            if let Some(l_bucket) = left_state.buckets.get(&scratch_key) {
                                for (l_bytes, &lw) in l_bucket {
                                    let w = lw
                                        .checked_mul(entry.weight)
                                        .ok_or(LimboError::IntegerOverflow)?;
                                    decode_borrowed_record(l_bytes, &mut scratch_l_row)?;
                                    encode_concat_rows(
                                        &scratch_l_row,
                                        &scratch_right,
                                        &mut scratch_row,
                                    )?;
                                    let projected_bytes = u64::try_from(
                                        out_slab
                                            .live_bytes()
                                            .saturating_add(scratch_row.len())
                                            .saturating_add(ENTRY_OVERHEAD_BYTES),
                                    )
                                    .unwrap_or(u64::MAX);
                                    self.budget
                                        .check_transient("dbsp_left_join_delta", projected_bytes)?;
                                    out_slab.push_raw(&scratch_row, w)?;
                                }
                            }
                        }
                    }
                    // Step D: Update S_new = S_prev + δS.
                    {
                        let mut scratch_right = Vec::new();
                        for (entry, r_bytes) in right_delta.iter() {
                            decode_borrowed_record(r_bytes, &mut scratch_right)?;
                            if !extract_join_key(&scratch_right, right_keys, &mut scratch_key)? {
                                continue;
                            }
                            right_state.apply_row(
                                &scratch_key,
                                r_bytes,
                                entry.weight,
                                &mut self.budget,
                                "dbsp_left_join_right",
                            )?;
                        }
                    }
                    // Step E: Adjust NULL-padded rows for keys whose match status flipped.
                    {
                        let mut scratch_l_row = Vec::new();
                        for (key, was_matched) in s_touched_was_matched {
                            let now_matched = right_state.is_matched(&key);
                            if was_matched == now_matched {
                                continue;
                            }
                            if let Some(l_bucket) = left_state.buckets.get(&key) {
                                for (l_bytes, &lw) in l_bucket {
                                    decode_borrowed_record(l_bytes, &mut scratch_l_row)?;
                                    encode_null_padded_row(
                                        &scratch_l_row,
                                        *right_arity,
                                        &mut scratch_row,
                                    )?;
                                    let adj_w = if !was_matched && now_matched {
                                        lw.checked_neg().ok_or(LimboError::IntegerOverflow)?
                                    } else {
                                        lw
                                    };
                                    out_slab.push_raw(&scratch_row, adj_w)?;
                                }
                            }
                        }
                    }
                    out_slab.consolidate()?;
                }
                RuntimeNode::Aggregate {
                    input,
                    group_by,
                    aggs,
                    groups,
                } => {
                    let Some(in_slab) = prev_outputs.get(*input) else {
                        return Err(LimboError::InternalError("missing aggregate input".into()));
                    };

                    if bootstrap_global_agg && group_by.is_empty() && groups.is_empty() {
                        let gkey = Vec::new();
                        let slots = aggs.iter().map(|_| AggSlotState::default()).collect();
                        let base_charge = u64::try_from(
                            std::mem::size_of::<GroupEntry>().saturating_add(
                                aggs.len()
                                    .saturating_mul(std::mem::size_of::<AggSlotState>()),
                            ),
                        )
                        .unwrap_or(u64::MAX);
                        self.budget.try_charge("dbsp_agg_global", base_charge)?;
                        let mut ge = GroupEntry {
                            group_values: Vec::new(),
                            row_count: 0,
                            slots,
                            emitted_row: None,
                            charged_base_bytes: base_charge,
                        };
                        let encoded = ge.encode_output(aggs)?;
                        self.budget.try_charge(
                            "dbsp_agg_emitted",
                            u64::try_from(encoded.len()).unwrap_or(u64::MAX),
                        )?;
                        out_slab.push_raw(&encoded, 1)?;
                        ge.emitted_row = Some(encoded);
                        groups.insert(gkey, ge);
                        continue;
                    }

                    if in_slab.is_empty() {
                        continue;
                    }

                    let mut touched_keys: Vec<Vec<u8>> = Vec::new();
                    let mut touched_set: FxHashSet<Vec<u8>> = FxHashSet::default();

                    for (entry, row_bytes) in in_slab.iter() {
                        decode_borrowed_record(row_bytes, &mut scratch_left)?;
                        scratch_key.clear();
                        let mut g_borrowed = Vec::with_capacity(group_by.len());
                        for &col_idx in group_by.iter() {
                            g_borrowed.push(
                                scratch_left
                                    .get(col_idx)
                                    .copied()
                                    .unwrap_or(BorrowedVal::Null),
                            );
                        }
                        if !group_by.is_empty() {
                            encode_canonical_key_into(&g_borrowed, &mut scratch_key)?;
                        }
                        if !groups.contains_key(&scratch_key) {
                            let mut group_values = Vec::with_capacity(g_borrowed.len());
                            for bv in &g_borrowed {
                                group_values.push(bv.to_owned_value()?);
                            }
                            let base_charge = u64::try_from(
                                scratch_key
                                    .len()
                                    .saturating_add(std::mem::size_of::<GroupEntry>())
                                    .saturating_add(
                                        aggs.len()
                                            .saturating_mul(std::mem::size_of::<AggSlotState>()),
                                    ),
                            )
                            .unwrap_or(u64::MAX);
                            self.budget.try_charge("dbsp_agg_group", base_charge)?;
                            let slots = aggs.iter().map(|_| AggSlotState::default()).collect();
                            groups.insert(
                                scratch_key.clone(),
                                GroupEntry {
                                    group_values,
                                    row_count: 0,
                                    slots,
                                    emitted_row: None,
                                    charged_base_bytes: base_charge,
                                },
                            );
                        }

                        if let Some(ge) = groups.get_mut(&scratch_key) {
                            ge.row_count = ge
                                .row_count
                                .checked_add(entry.weight)
                                .ok_or(LimboError::IntegerOverflow)?;
                            for (slot_idx, &agg) in aggs.iter().enumerate() {
                                if let Some(slot) = ge.slots.get_mut(slot_idx) {
                                    slot.update(
                                        agg,
                                        &scratch_left,
                                        entry.weight,
                                        &mut self.budget,
                                    )?;
                                }
                            }
                        }

                        if touched_set.insert(scratch_key.clone()) {
                            touched_keys.push(scratch_key.clone());
                        }
                    }

                    let is_global = group_by.is_empty();
                    for gkey in touched_keys {
                        let remove_group = groups
                            .get(&gkey)
                            .is_some_and(|ge| !is_global && ge.row_count <= 0);
                        if remove_group {
                            if let Some(ge) = groups.remove(&gkey) {
                                if let Some(prev) = &ge.emitted_row {
                                    out_slab.push_raw(prev, -1)?;
                                }
                                ge.release_all(&mut self.budget);
                            }
                            continue;
                        }
                        if let Some(ge) = groups.get_mut(&gkey) {
                            let next_row = ge.encode_output(aggs)?;
                            let changed = ge.emitted_row.as_ref() != Some(&next_row);
                            if changed {
                                if let Some(prev) = ge.emitted_row.take() {
                                    out_slab.push_raw(&prev, -1)?;
                                    self.budget
                                        .release(u64::try_from(prev.len()).unwrap_or(u64::MAX));
                                }
                                self.budget.try_charge(
                                    "dbsp_agg_emitted",
                                    u64::try_from(next_row.len()).unwrap_or(u64::MAX),
                                )?;
                                out_slab.push_raw(&next_row, 1)?;
                                ge.emitted_row = Some(next_row);
                            }
                        }
                    }
                    out_slab.consolidate()?;
                }
                RuntimeNode::Distinct { input, counts } => {
                    let Some(in_slab) = prev_outputs.get(*input) else {
                        return Err(LimboError::InternalError("missing distinct input".into()));
                    };
                    if in_slab.is_empty() {
                        continue;
                    }
                    let mut touched: Vec<Vec<u8>> = Vec::new();
                    let mut prior_emitted: FxHashMap<Vec<u8>, Option<Vec<u8>>> =
                        FxHashMap::default();

                    for (entry, row_bytes) in in_slab.iter() {
                        decode_borrowed_record(row_bytes, &mut scratch_left)?;
                        scratch_key.clear();
                        encode_canonical_key_into(&scratch_left, &mut scratch_key)?;

                        if !prior_emitted.contains_key(&scratch_key) {
                            let prev = counts.get(&scratch_key).and_then(|e| {
                                if e.weight > 0 {
                                    Some(e.emitted_row.clone())
                                } else {
                                    None
                                }
                            });
                            prior_emitted.insert(scratch_key.clone(), prev);
                            touched.push(scratch_key.clone());
                        }

                        if let Some(slot) = counts.get_mut(&scratch_key) {
                            slot.weight = slot
                                .weight
                                .checked_add(entry.weight)
                                .ok_or(LimboError::IntegerOverflow)?;
                        } else {
                            let charge = u64::try_from(
                                scratch_key
                                    .len()
                                    .saturating_add(row_bytes.len())
                                    .saturating_add(ENTRY_OVERHEAD_BYTES),
                            )
                            .unwrap_or(u64::MAX);
                            self.budget.try_charge("dbsp_distinct", charge)?;
                            counts.insert(
                                scratch_key.clone(),
                                DistinctEntry {
                                    emitted_row: row_bytes.to_vec(),
                                    weight: entry.weight,
                                    charged_bytes: charge,
                                },
                            );
                        }
                    }

                    for canon_key in touched {
                        let prev = prior_emitted.remove(&canon_key).flatten();
                        let cur_weight = counts.get(&canon_key).map_or(0, |e| e.weight);
                        if cur_weight == 0 {
                            if let Some(removed) = counts.remove(&canon_key) {
                                self.budget.release(removed.charged_bytes);
                            }
                            if let Some(old_row) = prev {
                                out_slab.push_raw(&old_row, -1)?;
                            }
                        } else if cur_weight > 0 {
                            if prev.is_none() {
                                if let Some(slot) = counts.get(&canon_key) {
                                    out_slab.push_raw(&slot.emitted_row, 1)?;
                                }
                            }
                        } else {
                            return Err(LimboError::Corrupt(format!(
                                "dbsp distinct multiplicity underflowed to {cur_weight}"
                            )));
                        }
                    }
                    out_slab.consolidate()?;
                }
                RuntimeNode::UnionAll { left, right } => {
                    let Some(l_slab) = prev_outputs.get(*left) else {
                        return Err(LimboError::InternalError("missing union left input".into()));
                    };
                    let Some(r_slab) = prev_outputs.get(*right) else {
                        return Err(LimboError::InternalError(
                            "missing union right input".into(),
                        ));
                    };
                    out_slab.extend_from_slab(l_slab)?;
                    out_slab.extend_from_slab(r_slab)?;
                    out_slab.consolidate()?;
                }
                RuntimeNode::TopK {
                    input,
                    order_by,
                    limit,
                    all_rows,
                    emitted,
                    total_emitted,
                    kth_boundary,
                } => {
                    let Some(in_slab) = prev_outputs.get(*input) else {
                        return Err(LimboError::InternalError("missing top_k input".into()));
                    };
                    if in_slab.is_empty() || *limit == 0 {
                        continue;
                    }

                    let limit_i64 = i64::try_from(*limit).unwrap_or(i64::MAX);
                    let mut may_change_window = *total_emitted < limit_i64;

                    for (entry, row_bytes) in in_slab.iter() {
                        decode_borrowed_record(row_bytes, &mut scratch_left)?;
                        let mut sort_cols = Vec::with_capacity(order_by.len());
                        for key_spec in order_by.iter() {
                            let val = scratch_left
                                .get(key_spec.col)
                                .copied()
                                .unwrap_or(BorrowedVal::Null);
                            sort_cols.push(SortItem {
                                dir: key_spec.dir,
                                val: OrderedSqlVal::from_borrowed(val),
                            });
                        }
                        let tk = TopKKey {
                            sort_cols,
                            row_bytes: row_bytes.to_vec(),
                        };

                        if !may_change_window {
                            if let Some(bound) = kth_boundary.as_ref() {
                                if tk <= *bound {
                                    may_change_window = true;
                                }
                            } else {
                                may_change_window = true;
                            }
                        }

                        if let Some(cur) = all_rows.get_mut(&tk) {
                            let next = cur
                                .checked_add(entry.weight)
                                .ok_or(LimboError::IntegerOverflow)?;
                            if next <= 0 {
                                let freed = u64::try_from(tk.approx_bytes()).unwrap_or(u64::MAX);
                                all_rows.remove(&tk);
                                self.budget.release(freed);
                            } else {
                                *cur = next;
                            }
                        } else if entry.weight > 0 {
                            let charge = u64::try_from(tk.approx_bytes()).unwrap_or(u64::MAX);
                            self.budget.try_charge("dbsp_top_k", charge)?;
                            all_rows.insert(tk, entry.weight);
                        }
                    }

                    if !may_change_window {
                        continue;
                    }

                    let mut new_emitted: BTreeMap<Vec<u8>, i64> = BTreeMap::new();
                    let mut remaining = limit_i64;
                    let mut new_boundary: Option<TopKKey> = None;

                    for (tk, &w) in all_rows.iter() {
                        if remaining <= 0 {
                            break;
                        }
                        if w <= 0 {
                            continue;
                        }
                        let take = w.min(remaining);
                        let entry_w = new_emitted.entry(tk.row_bytes.clone()).or_insert(0);
                        *entry_w = entry_w
                            .checked_add(take)
                            .ok_or(LimboError::IntegerOverflow)?;
                        remaining = remaining.saturating_sub(take);
                        new_boundary = Some(tk.clone());
                    }

                    // Emit exact diff between `emitted` and `new_emitted`.
                    for (row, &old_w) in emitted.iter() {
                        let new_w = new_emitted.get(row).copied().unwrap_or(0);
                        if new_w != old_w {
                            let diff = new_w
                                .checked_sub(old_w)
                                .ok_or(LimboError::IntegerOverflow)?;
                            out_slab.push_raw(row, diff)?;
                        }
                    }
                    for (row, &new_w) in &new_emitted {
                        if !emitted.contains_key(row) && new_w != 0 {
                            out_slab.push_raw(row, new_w)?;
                        }
                    }

                    *total_emitted = limit_i64.saturating_sub(remaining);
                    *kth_boundary = new_boundary;
                    *emitted = new_emitted;
                    out_slab.consolidate()?;
                }
                RuntimeNode::Reachability {
                    seeds_input,
                    edges_input,
                    state,
                } => {
                    let Some(seeds_delta) = prev_outputs.get(*seeds_input) else {
                        return Err(LimboError::InternalError(
                            "missing reachability seeds input".into(),
                        ));
                    };
                    let Some(edges_delta) = prev_outputs.get(*edges_input) else {
                        return Err(LimboError::InternalError(
                            "missing reachability edges input".into(),
                        ));
                    };
                    state.step(seeds_delta, edges_delta, out_slab, &mut self.budget)?;
                }
            }
        }
        Ok(())
    }
}

fn apply_materialized_row(
    materialized: &mut BTreeMap<Vec<u8>, i64>,
    key: &[u8],
    delta_w: i64,
    budget: &mut ViewBudget,
) -> Result<()> {
    if delta_w == 0 {
        return Ok(());
    }
    if let Some(cur) = materialized.get_mut(key) {
        let next = cur
            .checked_add(delta_w)
            .ok_or(LimboError::IntegerOverflow)?;
        if next < 0 {
            return Err(LimboError::Corrupt(format!(
                "dbsp materialized view multiplicity underflowed to {next} (had {cur}, delta {delta_w})"
            )));
        }
        if next == 0 {
            materialized.remove(key);
            let freed =
                u64::try_from(key.len().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
            budget.release(freed);
        } else {
            *cur = next;
        }
        return Ok(());
    }
    if delta_w < 0 {
        return Err(LimboError::Corrupt(format!(
            "dbsp materialized view received negative weight {delta_w} for absent row"
        )));
    }
    let charge = u64::try_from(key.len().saturating_add(ENTRY_OVERHEAD_BYTES)).unwrap_or(u64::MAX);
    budget.try_charge("dbsp_view_materialized", charge)?;
    materialized.insert(key.to_vec(), delta_w);
    Ok(())
}

#[inline]
fn envelope_entry_bytes(key_len: usize, val_len: usize) -> u64 {
    u64::try_from(
        key_len
            .saturating_add(val_len)
            .saturating_add(ENTRY_OVERHEAD_BYTES),
    )
    .unwrap_or(u64::MAX)
}

/// Borrowed primary-keyed base-table row `(key, row)` for initial snapshot hydration of a
/// streaming DBSP view.
///
/// Carrying the storage primary key alongside the canonical encoded row lets [`DbspEngine`] seed
/// its bounded base-table shadow store atomically so subsequent `CommitEnvelope` `Put`/`Remove`
/// updates retract snapshot rows cleanly with zero ghost entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotRow<'a> {
    pub key: &'a [u8],
    pub row: &'a [u8],
}

impl<'a> SnapshotRow<'a> {
    #[inline]
    #[must_use]
    pub const fn new(key: &'a [u8], row: &'a [u8]) -> Self {
        Self { key, row }
    }
}

/// Borrowed primary-keyed initial snapshot for a single base table passed to
/// [`DbspEngine::register_view_with_snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableSnapshot<'a> {
    pub table: TableId,
    pub rows: &'a [SnapshotRow<'a>],
}

impl<'a> TableSnapshot<'a> {
    #[inline]
    #[must_use]
    pub const fn new(table: TableId, rows: &'a [SnapshotRow<'a>]) -> Self {
        Self { table, rows }
    }
}

/// Explicit per-table image tracking state inside [`DbspEngine`] (`no-implicit-states`).
enum TableImageState {
    /// Complete primary-key -> canonical encoded row image tracked under `envelope_budget`.
    Keyed(FxHashMap<Vec<u8>, Vec<u8>>),
    /// Table received unkeyed deltas via [`DbspEngine::step_committed_deltas`]; primary-key
    /// mappings are unknown, so late snapshotless registration and envelope ingestion on this
    /// table fail closed until a keyed snapshot is supplied.
    Unkeyed,
}

/// Multi-view zero-copy streaming DBSP engine.
///
/// Consumes committed [`CommitEnvelope`](crate::storage::versioned::commit_envelope::CommitEnvelope)
/// streams or pre-built [`ZSetDeltaSlab`] deltas, isolates each registered view behind its own
/// [`ViewBudget`], bounds cached base-table envelope images under an explicit byte budget, and
/// delivers push notifications via [`EventBell`].
pub struct DbspEngine {
    next_view_id: ViewId,
    views: BTreeMap<ViewId, StreamingView>,
    watched_table_counts: FxHashMap<TableId, usize>,
    /// Per-watched-table base-table image state bounded by `envelope_budget`.
    table_images: FxHashMap<TableId, TableImageState>,
    /// Explicit memory budget capping keyed rows in `table_images` (`CLAUDE.md §2–§3`).
    envelope_budget: ViewBudget,
    /// Reusable per-table delta slabs for `ingest_commit_envelope` (0 steady-state allocs).
    envelope_delta_slabs: FxHashMap<TableId, ZSetDeltaSlab>,
    /// Highest committed timestamp applied so far; enforces strict monotonicity and gates
    /// snapshotless late view registration on untracked tables.
    last_commit_ts: Option<u64>,
}

impl Default for DbspEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl DbspEngine {
    /// Creates an engine whose base-table envelope shadow budget is derived from the host's
    /// physical memory ([`machine_bytes`]).
    #[must_use]
    pub fn new() -> Self {
        Self::with_envelope_budget(machine_bytes().unwrap_or(0))
    }

    /// Creates an engine with an explicit caller-supplied byte budget for tracked keyed base-table
    /// images (`CLAUDE.md §2–§3`).
    #[must_use]
    pub fn with_envelope_budget(max_envelope_bytes: u64) -> Self {
        Self {
            next_view_id: 0,
            views: BTreeMap::new(),
            watched_table_counts: FxHashMap::default(),
            table_images: FxHashMap::default(),
            envelope_budget: ViewBudget::new(max_envelope_bytes),
            envelope_delta_slabs: FxHashMap::default(),
            last_commit_ts: None,
        }
    }

    /// Bytes currently held by the engine's tracked keyed base-table shadow store.
    #[must_use]
    pub const fn envelope_held_bytes(&self) -> u64 {
        self.envelope_budget.held_bytes()
    }

    /// Maximum byte budget configured for tracked keyed base-table images.
    #[must_use]
    pub const fn envelope_limit_bytes(&self) -> u64 {
        self.envelope_budget.limit_bytes()
    }

    /// Highest committed timestamp applied so far, if any commit has been applied.
    #[must_use]
    pub const fn last_commit_ts(&self) -> Option<u64> {
        self.last_commit_ts
    }

    /// Registers a streaming view bounded strictly by `max_view_bytes`, automatically hydrating it
    /// from currently tracked keyed table images.
    ///
    /// Fails closed with [`LimboError::InvalidArgument`] if commits have already been applied and
    /// any watched table lacks a tracked keyed image (for example, after its last watcher was
    /// unregistered or after unkeyed `step_committed_deltas` writes); callers must supply an
    /// explicit keyed snapshot via [`Self::register_view_with_snapshot`].
    pub fn register_view(
        &mut self,
        name: impl Into<String>,
        plan: StreamPlan,
        max_view_bytes: u64,
    ) -> Result<ViewSubscription> {
        self.register_view_with_snapshot(name, plan, max_view_bytes, &[])
    }

    /// Registers a streaming view bounded strictly by `max_view_bytes`, hydrating watched tables
    /// from keyed `initial_tables` where supplied and from live tracked keyed images for remaining
    /// watched tables.
    ///
    /// Keyed snapshots for untracked tables are seeded into the engine's base-table shadow store
    /// and charged against `envelope_budget`, while view operator/materialized state is charged
    /// against `max_view_bytes`. Any boundary validation, budget, or hydration failure leaves
    /// engine state completely untouched.
    pub fn register_view_with_snapshot(
        &mut self,
        name: impl Into<String>,
        plan: StreamPlan,
        max_view_bytes: u64,
        initial_tables: &[TableSnapshot<'_>],
    ) -> Result<ViewSubscription> {
        let view_id = self
            .next_view_id
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;

        let view_name = name.into();
        let watched = plan.watched_tables.clone();

        let mut caller_snapshots: FxHashMap<TableId, &[SnapshotRow<'_>]> = FxHashMap::default();
        for snap in initial_tables {
            if watched.binary_search(&snap.table).is_err() {
                return Err(LimboError::InvalidArgument(format!(
                    "initial snapshot supplied for unwatched table {} in view '{view_name}'",
                    snap.table
                )));
            }
            if caller_snapshots.insert(snap.table, snap.rows).is_some() {
                return Err(LimboError::InvalidArgument(format!(
                    "duplicate initial snapshot for table {} in view '{view_name}'",
                    snap.table
                )));
            }
        }

        let mut staged_budget = self.envelope_budget;
        let mut staged_new_images: FxHashMap<TableId, FxHashMap<Vec<u8>, Vec<u8>>> =
            FxHashMap::default();
        let mut hydration_slabs: FxHashMap<TableId, ZSetDeltaSlab> = FxHashMap::default();

        for &table in &watched {
            if let Some(&rows) = caller_snapshots.get(&table) {
                match self.table_images.get(&table) {
                    Some(TableImageState::Keyed(existing)) => {
                        let mut seen_keys: FxHashSet<&[u8]> = FxHashSet::default();
                        for snap_row in rows {
                            if !seen_keys.insert(snap_row.key) {
                                return Err(LimboError::InvalidArgument(format!(
                                    "duplicate primary key in initial snapshot for table {table}"
                                )));
                            }
                            let matches_existing = existing
                                .get(snap_row.key)
                                .is_some_and(|cur| cur.as_slice() == snap_row.row);
                            if !matches_existing {
                                return Err(LimboError::InvalidArgument(format!(
                                    "initial snapshot for already-tracked table {table} does not match live tracked image"
                                )));
                            }
                        }
                        if seen_keys.len() != existing.len() {
                            return Err(LimboError::InvalidArgument(format!(
                                "initial snapshot for already-tracked table {table} does not match live tracked image"
                            )));
                        }
                        if !existing.is_empty() {
                            let mut slab = ZSetDeltaSlab::new();
                            for row_bytes in existing.values() {
                                slab.push_raw(row_bytes, 1)?;
                            }
                            slab.consolidate()?;
                            if !slab.is_empty() {
                                hydration_slabs.insert(table, slab);
                            }
                        }
                    }
                    Some(TableImageState::Unkeyed) | None => {
                        let mut seeded: FxHashMap<Vec<u8>, Vec<u8>> = FxHashMap::default();
                        let mut slab = ZSetDeltaSlab::new();
                        for snap_row in rows {
                            if seeded.contains_key(snap_row.key) {
                                return Err(LimboError::InvalidArgument(format!(
                                    "duplicate primary key in initial snapshot for table {table}"
                                )));
                            }
                            staged_budget.try_charge(
                                "dbsp_envelope_table_rows",
                                envelope_entry_bytes(snap_row.key.len(), snap_row.row.len()),
                            )?;
                            seeded.insert(snap_row.key.to_vec(), snap_row.row.to_vec());
                            slab.push_raw(snap_row.row, 1)?;
                        }
                        slab.consolidate()?;
                        if !slab.is_empty() {
                            hydration_slabs.insert(table, slab);
                        }
                        staged_new_images.insert(table, seeded);
                    }
                }
            } else {
                match self.table_images.get(&table) {
                    Some(TableImageState::Keyed(existing)) => {
                        if !existing.is_empty() {
                            let mut slab = ZSetDeltaSlab::new();
                            for row_bytes in existing.values() {
                                slab.push_raw(row_bytes, 1)?;
                            }
                            slab.consolidate()?;
                            if !slab.is_empty() {
                                hydration_slabs.insert(table, slab);
                            }
                        }
                    }
                    Some(TableImageState::Unkeyed) => {
                        return Err(LimboError::InvalidArgument(format!(
                            "cannot register view '{view_name}' on table {table} without an initial snapshot: \
                             table was modified via unkeyed deltas and has no tracked image; \
                             use register_view_with_snapshot"
                        )));
                    }
                    None => {
                        if let Some(ts) = self.last_commit_ts {
                            return Err(LimboError::InvalidArgument(format!(
                                "cannot register view '{view_name}' on untracked table {table} after commits \
                                 have been applied (last_commit_ts={ts}); supply an initial snapshot via \
                                 register_view_with_snapshot"
                            )));
                        }
                        staged_new_images.insert(table, FxHashMap::default());
                    }
                }
            }
        }

        let (mut view, sub) = StreamingView::from_plan(view_id, view_name, plan, max_view_bytes)?;

        if !hydration_slabs.is_empty() {
            let mut hydration_refs: FxHashMap<TableId, &ZSetDeltaSlab> = FxHashMap::default();
            for (&table, slab) in &hydration_slabs {
                hydration_refs.insert(table, slab);
            }
            view.hydrate_initial(&hydration_refs)?;
        }

        self.envelope_budget = staged_budget;
        for (table, seeded) in staged_new_images {
            self.table_images
                .insert(table, TableImageState::Keyed(seeded));
        }
        self.next_view_id = view_id;
        for table in watched {
            let count = self.watched_table_counts.entry(table).or_insert(0);
            *count = count.saturating_add(1);
            self.envelope_delta_slabs.entry(table).or_default();
        }
        self.views.insert(view_id, view);
        Ok(sub)
    }

    /// Unregisters a view and releases its watched-table subscriptions and envelope-image bytes.
    pub fn unregister_view(&mut self, view_id: ViewId) -> bool {
        let Some(view) = self.views.remove(&view_id) else {
            return false;
        };
        for table in view.watched_tables {
            if let Some(count) = self.watched_table_counts.get_mut(&table) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.watched_table_counts.remove(&table);
                    if let Some(TableImageState::Keyed(rows)) = self.table_images.remove(&table) {
                        for (k, v) in rows {
                            self.envelope_budget
                                .release(envelope_entry_bytes(k.len(), v.len()));
                        }
                    }
                    self.envelope_delta_slabs.remove(&table);
                }
            }
        }
        true
    }

    /// Registered name of `view_id`, if present.
    #[must_use]
    pub fn view_name(&self, view_id: ViewId) -> Option<&str> {
        self.views.get(&view_id).map(|v| v.name.as_str())
    }

    /// Current status of `view_id` (`Active`, `BudgetExceeded`, or `Faulted`).
    #[must_use]
    pub fn view_status(&self, view_id: ViewId) -> Option<ViewStatus> {
        self.views.get(&view_id).map(|v| v.status)
    }

    /// Current persistent byte footprint held by `view_id`.
    #[must_use]
    pub fn view_held_bytes(&self, view_id: ViewId) -> Option<u64> {
        self.views.get(&view_id).map(|v| v.budget.held_bytes())
    }

    /// Count of non-empty committed delta events pushed for `view_id`.
    #[must_use]
    pub fn view_delta_events(&self, view_id: ViewId) -> Option<u64> {
        self.views.get(&view_id).map(|v| v.delta_events)
    }

    /// Returns the sorted canonical `(row_bytes, weight)` snapshot of `view_id`, or the typed
    /// fencing error if the view exceeded its budget or faulted.
    pub fn view_materialized_rows(&self, view_id: ViewId) -> Result<Vec<(Vec<u8>, i64)>> {
        let view = self
            .views
            .get(&view_id)
            .ok_or_else(|| LimboError::InvalidArgument(format!("unknown view id {view_id}")))?;
        if let Some(err) = view.fenced_error() {
            return Err(err);
        }
        Ok(view
            .materialized
            .iter()
            .filter(|(_, &w)| w != 0)
            .map(|(k, &w)| (k.clone(), w))
            .collect())
    }

    /// Returns the decoded sorted `(values, weight)` snapshot of `view_id`.
    pub fn view_materialized_values(&self, view_id: ViewId) -> Result<Vec<(Vec<Value>, i64)>> {
        let rows = self.view_materialized_rows(view_id)?;
        let mut out = Vec::with_capacity(rows.len());
        for (bytes, weight) in rows {
            out.push((decode_values(&bytes)?, weight));
        }
        Ok(out)
    }

    /// Borrows the last committed output [`ZSetDeltaSlab`] emitted by `view_id`.
    pub fn view_last_delta(&self, view_id: ViewId) -> Result<&ZSetDeltaSlab> {
        let view = self
            .views
            .get(&view_id)
            .ok_or_else(|| LimboError::InvalidArgument(format!("unknown view id {view_id}")))?;
        if let Some(err) = view.fenced_error() {
            return Err(err);
        }
        Ok(&view.last_delta)
    }

    /// Feeds pre-built table [`ZSetDeltaSlab`]s gated strictly on [`CommitBatchHeader::visibility`].
    ///
    /// `InFlight` and `Aborted` batches are rejected at the boundary with 0 operator work and
    /// 0 [`EventBell`] wakeups (`S10.2.2`). Non-rising `commit_ts <= last_commit_ts` values are
    /// refused with [`LimboError::InvalidArgument`] to prevent duplicate or out-of-order replays.
    /// Non-empty unkeyed deltas invalidate any prior keyed envelope shadow image for the touched
    /// tables (releasing their `envelope_budget` bytes) so subsequent envelope ingestion or
    /// snapshotless late registration fails closed rather than diverging silently.
    pub fn step_committed_deltas(
        &mut self,
        batch: &CommitBatchHeader,
        table_deltas: &[(TableId, &ZSetDeltaSlab)],
    ) -> Result<StepOutcome> {
        let commit_ts = match batch.visibility() {
            BatchVisibility::Committed(ts) => ts,
            other @ (BatchVisibility::InFlight | BatchVisibility::Aborted) => {
                return Ok(StepOutcome::Ignored(other));
            }
        };
        if let Some(prev) = self.last_commit_ts {
            if commit_ts <= prev {
                return Err(LimboError::InvalidArgument(format!(
                    "dbsp commit_ts {commit_ts} must strictly exceed last applied commit_ts {prev}"
                )));
            }
        }

        let mut delta_map: FxHashMap<TableId, &ZSetDeltaSlab> = FxHashMap::default();
        for &(table, slab) in table_deltas {
            if !slab.is_empty() {
                delta_map.insert(table, slab);
            }
        }

        for &table in delta_map.keys() {
            if self.watched_table_counts.contains_key(&table) {
                if let Some(TableImageState::Keyed(rows)) =
                    self.table_images.insert(table, TableImageState::Unkeyed)
                {
                    for (k, v) in rows {
                        self.envelope_budget
                            .release(envelope_entry_bytes(k.len(), v.len()));
                    }
                }
            }
        }
        self.last_commit_ts = Some(commit_ts);

        let mut views_notified = 0usize;
        let mut view_errors = Vec::new();
        for (&view_id, view) in &mut self.views {
            match view.step_deltas(&delta_map) {
                Ok(true) => views_notified = views_notified.saturating_add(1),
                Ok(false) => {}
                Err(err) => view_errors.push((view_id, err)),
            }
        }

        Ok(StepOutcome::Applied {
            commit_ts,
            views_notified,
            view_errors,
        })
    }

    /// Zero-copy [`CommitEnvelope`](crate::storage::versioned::commit_envelope::CommitEnvelope)
    /// ingestion boundary gated on [`CommitBatchHeader::visibility`].
    ///
    /// Only `BatchVisibility::Committed(ts)` envelopes enter the circuit; `InFlight` and `Aborted`
    /// envelopes return [`StepOutcome::Ignored`] immediately with 0 deltas and 0 bell wakeups.
    ///
    /// Atomic refusal contract: validates `commit_ts > envelope.snap_ts()`, strict monotonicity
    /// (`commit_ts > last_commit_ts`), keyed image tracking for every touched watched table, and
    /// `envelope_budget` capacity across all ops before mutating any engine state. If any check or
    /// budget charge fails, `table_images`, `envelope_budget`, `last_commit_ts`, and every view
    /// remain untouched so the caller knows the commit was not applied and may retry at the same
    /// `commit_ts`.
    pub fn ingest_commit_envelope(
        &mut self,
        batch: &CommitBatchHeader,
        envelope: EnvelopeSlice<'_>,
    ) -> Result<StepOutcome> {
        let commit_ts = match batch.visibility() {
            BatchVisibility::Committed(ts) => ts,
            other @ (BatchVisibility::InFlight | BatchVisibility::Aborted) => {
                return Ok(StepOutcome::Ignored(other));
            }
        };

        if commit_ts <= envelope.snap_ts() {
            return Err(LimboError::InvalidArgument(format!(
                "dbsp commit batch header commit_ts ({commit_ts}) must exceed envelope snap_ts ({})",
                envelope.snap_ts()
            )));
        }
        if let Some(prev) = self.last_commit_ts {
            if commit_ts <= prev {
                return Err(LimboError::InvalidArgument(format!(
                    "dbsp commit_ts {commit_ts} must strictly exceed last applied commit_ts {prev}"
                )));
            }
        }

        let mut touched_tables: Vec<TableId> = Vec::new();
        for slab in self.envelope_delta_slabs.values_mut() {
            slab.clear();
        }

        let mut staged_tables: FxHashMap<TableId, FxHashMap<Vec<u8>, Option<Vec<u8>>>> =
            FxHashMap::default();
        let mut staged_budget = self.envelope_budget;

        for op_res in envelope.ops() {
            let op = op_res?;
            match op {
                EnvelopeOp::Put { tree, key, value } => {
                    if !self.watched_table_counts.contains_key(&tree) {
                        continue;
                    }
                    let Some(TableImageState::Keyed(live_rows)) = self.table_images.get(&tree)
                    else {
                        return Err(LimboError::InvalidArgument(format!(
                            "cannot ingest CommitEnvelope into table {tree} without a tracked keyed image; \
                             re-register with a keyed snapshot"
                        )));
                    };
                    let existing_len = match staged_tables.get(&tree).and_then(|m| m.get(key)) {
                        Some(Some(prev)) => Some(prev.len()),
                        Some(None) => None,
                        None => live_rows.get(key).map(Vec::len),
                    };

                    let new_bytes = envelope_entry_bytes(key.len(), value.len());
                    match existing_len {
                        Some(old_len) => {
                            let old_bytes = envelope_entry_bytes(key.len(), old_len);
                            if new_bytes > old_bytes {
                                staged_budget.try_charge(
                                    "dbsp_envelope_table_rows",
                                    new_bytes.saturating_sub(old_bytes),
                                )?;
                            } else {
                                staged_budget.release(old_bytes.saturating_sub(new_bytes));
                            }
                        }
                        None => {
                            staged_budget.try_charge("dbsp_envelope_table_rows", new_bytes)?;
                        }
                    }

                    let slab = self.envelope_delta_slabs.entry(tree).or_default();
                    if slab.is_empty() {
                        touched_tables.push(tree);
                    }
                    match staged_tables.get(&tree).and_then(|m| m.get(key)) {
                        Some(Some(prev)) => slab.push_raw(prev, -1)?,
                        Some(None) => {}
                        None => {
                            if let Some(prev) = live_rows.get(key) {
                                slab.push_raw(prev, -1)?;
                            }
                        }
                    }
                    slab.push_raw(value, 1)?;
                    staged_tables
                        .entry(tree)
                        .or_default()
                        .insert(key.to_vec(), Some(value.to_vec()));
                }
                EnvelopeOp::Remove { tree, key } => {
                    if !self.watched_table_counts.contains_key(&tree) {
                        continue;
                    }
                    let Some(TableImageState::Keyed(live_rows)) = self.table_images.get(&tree)
                    else {
                        return Err(LimboError::InvalidArgument(format!(
                            "cannot ingest CommitEnvelope into table {tree} without a tracked keyed image; \
                             re-register with a keyed snapshot"
                        )));
                    };
                    let prev_present = match staged_tables.get(&tree).and_then(|m| m.get(key)) {
                        Some(Some(prev)) => Some(prev.len()),
                        Some(None) => None,
                        None => live_rows.get(key).map(Vec::len),
                    };
                    if let Some(old_len) = prev_present {
                        staged_budget.release(envelope_entry_bytes(key.len(), old_len));
                        let slab = self.envelope_delta_slabs.entry(tree).or_default();
                        if slab.is_empty() {
                            touched_tables.push(tree);
                        }
                        match staged_tables.get(&tree).and_then(|m| m.get(key)) {
                            Some(Some(prev)) => slab.push_raw(prev, -1)?,
                            Some(None) => {}
                            None => {
                                if let Some(prev) = live_rows.get(key) {
                                    slab.push_raw(prev, -1)?;
                                }
                            }
                        }
                        staged_tables
                            .entry(tree)
                            .or_default()
                            .insert(key.to_vec(), None);
                    }
                }
                EnvelopeOp::Header { .. } | EnvelopeOp::EscrowAdd { .. } => {}
            }
        }

        for &table in &touched_tables {
            if let Some(slab) = self.envelope_delta_slabs.get_mut(&table) {
                slab.consolidate()?;
            }
        }

        // Atomic commit of staged base-table images, envelope budget, and commit watermark.
        for (tree, changes) in staged_tables {
            if let Some(TableImageState::Keyed(table_rows)) = self.table_images.get_mut(&tree) {
                for (key, maybe_val) in changes {
                    match maybe_val {
                        Some(val) => {
                            table_rows.insert(key, val);
                        }
                        None => {
                            table_rows.remove(&key);
                        }
                    }
                }
            }
        }
        self.envelope_budget = staged_budget;
        self.last_commit_ts = Some(commit_ts);

        let mut delta_map: FxHashMap<TableId, &ZSetDeltaSlab> = FxHashMap::default();
        for &table in &touched_tables {
            if let Some(slab) = self.envelope_delta_slabs.get(&table) {
                if !slab.is_empty() {
                    delta_map.insert(table, slab);
                }
            }
        }

        let mut views_notified = 0usize;
        let mut view_errors = Vec::new();
        for (&view_id, view) in &mut self.views {
            match view.step_deltas(&delta_map) {
                Ok(true) => views_notified = views_notified.saturating_add(1),
                Ok(false) => {}
                Err(err) => view_errors.push((view_id, err)),
            }
        }

        Ok(StepOutcome::Applied {
            commit_ts,
            views_notified,
            view_errors,
        })
    }
}
