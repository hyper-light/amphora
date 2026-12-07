//! Statements: `analyze.c`, `parse_clause.c`, `parse_agg.c`, `parse_target.c`, `parse_cte.c` and
//! `parse_relation.c` (REL_19_0 src/backend/parser) for SELECT (with `*`/`t.*`, DISTINCT, FROM
//! tables/CTEs/joins/generate_series/LATERAL subqueries, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT,
//! FOR UPDATE, non-recursive WITH CTEs and EXISTS/IN/scalar SubLinks), multi-column UPDATE, DELETE,
//! and single-/multi-row INSERT with optional ON CONFLICT DO NOTHING / DO UPDATE.
//!
//! All statement and expression walks run on explicit heap stacks (`run_frames`), with zero direct
//! or mutual Rust recursion (CLAUDE.md section 11).

use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::tree::{
    AExprKind, LockStrength, LockWait, Node, NodeId, SelectStmt, Tree, Val,
};

use crate::expr::{
    Analysis, Cast, ExprId, ExprKind, ExprState, ExprYield, Exprs, Form, Place,
    SUBLINK_EXISTS_PROC, SUBLINK_IN_PROC, SUBLINK_SCALAR_PROC, Scope, Table, Visible,
};
use crate::func::Value;
use crate::resolve::Name;
use crate::{Error, Session, coerce, format_type, sqlstate};

/// What a statement does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Select,
    Insert,
    Update,
    Delete,
}

/// A target list entry (TargetEntry): a SELECT's column, or an INSERT's or UPDATE's column and the
/// value assigned to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub name: String,
    /// The assigned column's `attnum`; 0 for a SELECT's.
    pub attnum: usize,
    pub expr: ExprId,
    /// Whether it is only what a SELECT groups or orders by (`resjunk`), or a subsequent row of a
    /// multi-row INSERT VALUES list.
    pub junk: bool,
}

/// A place in a join tree (`RangeTblRef`, `JoinExpr`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Join {
    /// A table, by its place in the range table.
    Table(usize),
    /// An inner join, or a left one where `outer`, of two places in the tree.
    Of {
        left: usize,
        right: usize,
        outer: bool,
        on: Option<ExprId>,
    },
}

/// What a SELECT orders by (`SortGroupClause`): a target, and how.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sort {
    pub target: usize,
    pub descending: bool,
    pub nulls_first: bool,
}

/// What a SELECT's FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE or FOR KEY SHARE clauses lock
/// (`RowMarkClause`): the table, by its place in the range table, the strongest strength and wait
/// policy the clauses name for it (`applyLockingClause`, REL_19_0 src/backend/parser/analyze.c).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Locking {
    pub table: usize,
    pub strength: LockStrength,
    pub wait: LockWait,
}

/// One analyzed SELECT block — used for CTE bodies and SubLink subqueries.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SelectCore {
    pub distinct: bool,
    pub from: Option<usize>,
    pub targets: Vec<Target>,
    pub filter: Option<ExprId>,
    pub group: Vec<usize>,
    pub having: Option<ExprId>,
    pub sort: Vec<Sort>,
    pub limit: Option<ExprId>,
    pub has_aggregates: bool,
    pub query_id: usize,
    /// Indices into `Exprs::ctes` declared directly by this SELECT block's own `WITH` clause.
    pub local_ctes: Vec<usize>,
}

/// One non-recursive `WITH` CTE (`CommonTableExpr`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Cte {
    pub name: String,
    pub explicit_aliases: Vec<String>,
    pub columns: Vec<crate::Column>,
    pub query: SelectCore,
    /// Minimum outer range-table index referenced inside this CTE's body (transitively), if any.
    pub min_outer_table: Option<usize>,
}

/// SubLink flavor supported by analysis and lowering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubQueryKind {
    Exists,
    In,
    Scalar,
}

/// One analyzed `SubLink` subquery.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SubQuery {
    pub kind: SubQueryKind,
    pub query: SelectCore,
    pub correlated: bool,
    /// Minimum referenced range-table index strictly below this subquery's `tables_start`, if any.
    pub min_outer_table: Option<usize>,
}

/// `ON CONFLICT` action (`ONCONFLICT_NOTHING` or `ONCONFLICT_UPDATE`).
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OnConflictAction {
    Nothing,
    Update {
        targets: Vec<Target>,
        where_clause: Option<ExprId>,
    },
}

/// Analyzed `INSERT ... ON CONFLICT` clause.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OnConflict {
    /// Arbiter column names (`ON CONFLICT (c1, c2)` or `ON CONSTRAINT t_pkey`); empty if omitted.
    pub arbiter_cols: Vec<String>,
    pub arbiter_where: Option<ExprId>,
    pub action: OnConflictAction,
}

/// A typed statement (Query).
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub command: Command,
    pub exprs: Exprs,
    /// The range table: what an INSERT or UPDATE assigns to is its first.
    pub tables: Vec<Table>,
    /// The join tree of what a SELECT, or an INSERT's, reads, and its root: none without FROM.
    pub joins: Vec<Join>,
    pub from: Option<usize>,
    pub targets: Vec<Target>,
    pub filter: Option<ExprId>,
    /// What a SELECT groups by: targets, by their places.
    pub group: Vec<usize>,
    pub sort: Vec<Sort>,
    /// A LIMIT, an int8.
    pub limit: Option<ExprId>,
    /// The table a SELECT locks the rows of, and how; none for one that locks nothing.
    pub locking: Option<Locking>,
    /// `$n`'s types, `$1` first.
    pub params: Vec<u32>,
}

/// `parse_analyze_varparams` (analyze.c): a raw statement's typed one. `params` are the types its
/// parameters were given, 0 for one left to be deduced.
pub fn analyze(
    tree: &Tree,
    statement: NodeId,
    session: &Session<'_>,
    params: &[u32],
) -> Result<Query, Error> {
    let mut a = Analysis {
        tree,
        session,
        exprs: Exprs::default(),
        tables: Vec::new(),
        joins: Vec::new(),
        scopes: vec![Scope {
            query_id: 1,
            ..Scope::default()
        }],
        cte_scopes: Vec::new(),
        place: Place::Target,
        next_query_id: 1,
        params: params.to_vec(),
    };
    let Node::RawStmt {
        stmt: Some(stmt), ..
    } = tree.get(statement)?
    else {
        return Err(Error::unsupported("an empty statement"));
    };
    let analyzed = match tree.get(*stmt)? {
        Node::SelectStmt(_) => a.analyze_top_select(*stmt)?,
        Node::InsertStmt {
            relation,
            cols,
            select_stmt,
            on_conflict_clause,
            returning_clause: None,
            with_clause,
            override_kind: 0,
        } => {
            a.analyze_with_clause(*with_clause)?;
            a.insert(*relation, cols, *select_stmt, *on_conflict_clause)?
        }
        Node::UpdateStmt {
            relation,
            target_list,
            where_clause,
            from_clause,
            returning_clause: None,
            with_clause,
        } if from_clause.is_empty() => {
            a.analyze_with_clause(*with_clause)?;
            a.update(*relation, target_list, *where_clause)?
        }
        Node::DeleteStmt {
            relation,
            using_clause,
            where_clause,
            returning_clause: None,
            with_clause,
        } if using_clause.is_empty() => {
            a.analyze_with_clause(*with_clause)?;
            a.delete(*relation, *where_clause)?
        }
        _ => return Err(Error::unsupported("this statement")),
    };
    a.check_params()?;
    Ok(Query {
        command: analyzed.command,
        exprs: a.exprs,
        tables: a.tables,
        joins: a.joins,
        from: analyzed.from,
        targets: analyzed.targets,
        filter: analyzed.filter,
        group: analyzed.group,
        sort: analyzed.sort,
        limit: analyzed.limit,
        locking: analyzed.locking,
        params: a.params,
    })
}

/// A statement's clauses, analyzed.
struct Analyzed {
    command: Command,
    from: Option<usize>,
    targets: Vec<Target>,
    filter: Option<ExprId>,
    group: Vec<usize>,
    sort: Vec<Sort>,
    limit: Option<ExprId>,
    locking: Option<Locking>,
}

impl Analyzed {
    fn of(
        command: Command,
        from: Option<usize>,
        targets: Vec<Target>,
        filter: Option<ExprId>,
    ) -> Self {
        Self {
            command,
            from,
            targets,
            filter,
            group: Vec::new(),
            sort: Vec::new(),
            limit: None,
            locking: None,
        }
    }
}

/// A step of the iterative walk over a FROM item (`transformFromClauseItem`).
enum JoinStep {
    Enter(NodeId),
    Right(NodeId),
    Leave(NodeId, usize),
    /// Wait for `RangeFunction` (`generate_series`) argument expressions.
    FuncArgs {
        node: NodeId,
        call: NodeId,
        raw_args: Vec<NodeId>,
        done: Vec<ExprId>,
    },
    /// Wait for `RangeSubselect` target list expressions.
    SubselectTargets {
        alias: Option<NodeId>,
        raw_targets: Vec<NodeId>,
        done: Vec<Target>,
    },
    /// Wait for `JoinExpr.quals` (`ON ...`) expression.
    JoinOn {
        jointype: i32,
        left: usize,
        right: usize,
        tables: Vec<usize>,
        saved_visible: Vec<Visible>,
    },
}

/// Iterative state for one FROM clause (supporting single item or comma-separated implicit CROSS JOIN).
struct JoinWalk {
    from_items: Vec<NodeId>,
    from_index: usize,
    steps: Vec<JoinStep>,
    made: Vec<(usize, Vec<usize>)>,
    accum: Option<(usize, Vec<usize>)>,
}

impl JoinWalk {
    fn new(from_items: Vec<NodeId>) -> Self {
        Self {
            from_items,
            from_index: 0,
            steps: Vec::new(),
            made: Vec::new(),
            accum: None,
        }
    }
}

/// Result delivered from a popped child `Frame` back to its parent `Frame`.
enum FrameOutput {
    Expr(ExprId),
    WithDone(Vec<usize>),
    Select {
        core: SelectCore,
        locking: Option<Locking>,
        min_outer_table: Option<usize>,
    },
}

/// Pending CTE awaiting its body `SelectFrame` on the iterative `WithFrame` stack.
struct PendingCte {
    name: String,
    aliases: Vec<String>,
    location: i32,
}

/// Non-recursive `WITH` clause frame on the unified iterative stack (top-level or nested).
struct WithFrame {
    ctes: Vec<NodeId>,
    idx: usize,
    pending: Option<PendingCte>,
    declared_ctes: Vec<usize>,
}

/// Pending `SubLink` waiting for its child `SelectFrame` to complete.
struct PendingSubLink {
    kind: SubQueryKind,
    testexpr: Option<ExprId>,
    oper_name: Vec<NodeId>,
    location: i32,
}

/// Expression frame on the unified iterative stack.
struct ExprFrame {
    state: ExprState,
    saved_place: Place,
    pending_sublink: Option<PendingSubLink>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SelectPhase {
    With,
    From,
    Targets,
    Where,
    Sort,
    Group,
    Having,
    Limit,
    Finish,
}

/// SELECT frame on the unified iterative stack (top-level SELECT, CTE body, or SubLink).
struct SelectFrame {
    select_node: NodeId,
    phase: SelectPhase,
    allow_locking: bool,
    has_cte_scope: bool,
    local_ctes: Vec<usize>,
    query_id: usize,
    tables_start: usize,
    joins_start: usize,
    saved_place: Place,
    distinct: bool,
    from: Option<usize>,
    join_walk: Option<JoinWalk>,
    targets: Vec<Target>,
    filter: Option<ExprId>,
    group: Vec<usize>,
    having: Option<ExprId>,
    sort: Vec<Sort>,
    limit: Option<ExprId>,
    item_idx: usize,
    pending_target: Option<(Option<String>, NodeId)>,
    pending_sort: Option<(bool, bool)>,
    pending_group: bool,
}

enum Frame {
    Expr(ExprFrame),
    With(Box<WithFrame>),
    Select(Box<SelectFrame>),
}

impl Analysis<'_> {
    /// Analyze a raw expression iteratively, including any arbitrarily nested `SubLink`s, with
    /// zero Rust call-stack recursion.
    pub(crate) fn eval_expr_iter(&mut self, root: NodeId) -> Result<ExprId, Error> {
        let saved_place = self.place;
        let frame = Frame::Expr(ExprFrame {
            state: ExprState::new(root),
            saved_place,
            pending_sublink: None,
        });
        match self.run_frames(frame)? {
            FrameOutput::Expr(id) => Ok(id),
            FrameOutput::Select { .. } | FrameOutput::WithDone(_) => {
                Err(Error::internal("expression frame returned non-expression"))
            }
        }
    }

    fn alloc_query_id(&mut self) -> usize {
        self.next_query_id = self.next_query_id.saturating_add(1);
        self.next_query_id
    }

    /// Analyze a top-level `SelectStmt` (including any attached non-recursive `WITH` clause).
    fn analyze_top_select(&mut self, stmt_id: NodeId) -> Result<Analyzed, Error> {
        let frame = self.make_select_frame(stmt_id, true)?;
        let FrameOutput::Select { core, locking, .. } = self.run_frames(Frame::Select(frame))?
        else {
            return Err(Error::internal("SELECT frame returned non-SELECT"));
        };
        self.exprs.distinct = core.distinct;
        self.exprs.having = core.having;
        self.exprs.has_aggregates = core.has_aggregates;
        self.exprs.top_query_id = core.query_id;
        self.exprs.top_ctes = core.local_ctes;
        Ok(Analyzed {
            command: Command::Select,
            from: core.from,
            targets: core.targets,
            filter: core.filter,
            group: core.group,
            sort: core.sort,
            limit: core.limit,
            locking,
        })
    }

    /// Validate a `WithClause`, check duplicate CTE names across the clause before analyzing any
    /// body (`transformWithClause`, REL_19_0 `parse_cte.c:125-140`), push a fresh lexical CTE
    /// scope, and build a `WithFrame`.
    fn begin_with_clause(&mut self, with_id: NodeId) -> Result<Box<WithFrame>, Error> {
        let Node::WithClause {
            ctes,
            recursive,
            location,
        } = self.tree.get(with_id)?
        else {
            return Err(Error::internal("with_clause is not a WithClause"));
        };
        if *recursive {
            return Err(Error::unsupported("WITH RECURSIVE").at(*location));
        }
        let mut seen_names: Vec<&str> = Vec::with_capacity(ctes.len());
        for &cte_id in ctes {
            let Node::CommonTableExpr {
                ctename, location, ..
            } = self.tree.get(cte_id)?
            else {
                return Err(Error::unsupported("this CTE"));
            };
            if seen_names.contains(&ctename.as_str()) {
                return Err(Error::new(
                    sqlstate::DUPLICATE_ALIAS,
                    format!("WITH query name \"{ctename}\" specified more than once"),
                )
                .at(*location));
            }
            seen_names.push(ctename.as_str());
        }
        self.cte_scopes.push(Vec::new());
        Ok(Box::new(WithFrame {
            ctes: ctes.clone(),
            idx: 0,
            pending: None,
            declared_ctes: Vec::with_capacity(ctes.len()),
        }))
    }

    /// Analyze a non-recursive `WITH` clause attached to a DML statement (`transformWithClause`,
    /// REL_19_0 `parse_cte.c`).
    fn analyze_with_clause(&mut self, with_clause: Option<NodeId>) -> Result<(), Error> {
        let Some(with_id) = with_clause else {
            return Ok(());
        };
        let wf = self.begin_with_clause(with_id)?;
        match self.run_frames(Frame::With(wf))? {
            FrameOutput::WithDone(ctes) => {
                self.exprs.top_ctes = ctes;
                Ok(())
            }
            _ => Err(Error::internal("WITH frame returned unexpected output")),
        }
    }

    /// Validate a `SelectStmt` node and construct a `SelectFrame` ready for `run_frames`.
    fn make_select_frame(
        &mut self,
        select_node: NodeId,
        allow_locking: bool,
    ) -> Result<Box<SelectFrame>, Error> {
        let Node::SelectStmt(s) = self.tree.get(select_node)? else {
            return Err(Error::unsupported("this SELECT"));
        };
        let plain = SelectStmt {
            distinct_clause: s.distinct_clause.clone(),
            target_list: s.target_list.clone(),
            from_clause: s.from_clause.clone(),
            where_clause: s.where_clause,
            group_clause: s.group_clause.clone(),
            having_clause: s.having_clause,
            sort_clause: s.sort_clause.clone(),
            limit_count: s.limit_count,
            limit_option: s.limit_option,
            locking_clause: if allow_locking {
                s.locking_clause.clone()
            } else {
                Vec::new()
            },
            with_clause: s.with_clause,
            ..SelectStmt::default()
        };
        if plain != **s {
            return Err(Error::unsupported("a clause of this SELECT"));
        }
        let distinct = match s.distinct_clause.as_slice() {
            [] => false,
            [only] => match self.tree.get(*only)? {
                Node::List(items) if items.is_empty() => true,
                _ => return Err(Error::unsupported("SELECT DISTINCT ON")),
            },
            _ => return Err(Error::unsupported("SELECT DISTINCT ON")),
        };
        let join_walk = if s.from_clause.is_empty() {
            None
        } else {
            Some(JoinWalk::new(s.from_clause.clone()))
        };
        let phase = if s.with_clause.is_some() {
            SelectPhase::With
        } else {
            SelectPhase::From
        };
        let query_id = self.scopes.last().map_or(0, |s| s.query_id);
        let saved_place = std::mem::replace(&mut self.place, Place::Target);
        Ok(Box::new(SelectFrame {
            select_node,
            phase,
            allow_locking,
            has_cte_scope: false,
            local_ctes: Vec::new(),
            query_id,
            tables_start: self.tables.len(),
            joins_start: self.joins.len(),
            saved_place,
            distinct,
            from: None,
            join_walk,
            targets: Vec::new(),
            filter: None,
            group: Vec::new(),
            having: None,
            sort: Vec::new(),
            limit: None,
            item_idx: 0,
            pending_target: None,
            pending_sort: None,
            pending_group: false,
        }))
    }

    /// Single non-recursive driver for all nested `ExprFrame`s and `SelectFrame`s.
    fn run_frames(&mut self, initial: Frame) -> Result<FrameOutput, Error> {
        let mut frames = vec![initial];
        let mut delivered: Option<FrameOutput> = None;

        while let Some(mut frame) = frames.pop() {
            match &mut frame {
                Frame::Expr(ef) => {
                    if let Some(output) = delivered.take() {
                        let Some(pending) = ef.pending_sublink.take() else {
                            return Err(Error::internal("unexpected child output in ExprFrame"));
                        };
                        let FrameOutput::Select {
                            core,
                            min_outer_table,
                            ..
                        } = output
                        else {
                            return Err(Error::internal("SubLink expected Select output"));
                        };
                        self.scopes.pop();
                        let expr_id = self.finish_sublink(pending, core, min_outer_table)?;
                        ef.state.push_result(expr_id);
                    }
                    match ef.state.advance(self)? {
                        ExprYield::Done(expr_id) => {
                            self.place = ef.saved_place;
                            delivered = Some(FrameOutput::Expr(expr_id));
                        }
                        ExprYield::SubLink { node, testexpr } => {
                            let Node::SubLink {
                                sub_link_type,
                                oper_name,
                                subselect,
                                location,
                                ..
                            } = self.tree.get(node)?
                            else {
                                return Err(Error::internal("SubLink yield on non-SubLink"));
                            };
                            let (kind, sub_id) = match (*sub_link_type, *subselect) {
                                (0, Some(sub_id)) => (SubQueryKind::Exists, sub_id),
                                (2, Some(sub_id)) => {
                                    let ops = self.strings(oper_name)?;
                                    if !ops.is_empty() && ops.as_slice() != ["="] {
                                        return Err(Error::unsupported(
                                            "quantified subquery operator",
                                        )
                                        .at(*location));
                                    }
                                    if testexpr.is_none() {
                                        return Err(Error::internal("IN subquery missing LHS"));
                                    }
                                    (SubQueryKind::In, sub_id)
                                }
                                (4, Some(sub_id)) => (SubQueryKind::Scalar, sub_id),
                                _ => {
                                    return Err(Error::unsupported("this subquery expression")
                                        .at(*location));
                                }
                            };
                            ef.pending_sublink = Some(PendingSubLink {
                                kind,
                                testexpr,
                                oper_name: oper_name.clone(),
                                location: *location,
                            });
                            let sub_qid = self.alloc_query_id();
                            let parent_place = self.place;
                            self.scopes.push(Scope {
                                visible: Vec::new(),
                                lateral: false,
                                query_id: sub_qid,
                                place_in_parent: Some(parent_place),
                                has_aggregates: false,
                            });
                            let child = self.make_select_frame(sub_id, false)?;
                            frames.push(frame);
                            frames.push(Frame::Select(child));
                        }
                    }
                }
                Frame::With(wf) => {
                    if let Some(output) = delivered.take() {
                        let FrameOutput::Select {
                            core,
                            min_outer_table,
                            ..
                        } = output
                        else {
                            return Err(Error::internal("CTE SELECT frame returned non-SELECT"));
                        };
                        self.scopes.pop();
                        let Some(pending) = wf.pending.take() else {
                            return Err(Error::internal("CTE completion missing pending metadata"));
                        };
                        let non_junk: Vec<&Target> =
                            core.targets.iter().filter(|t| !t.junk).collect();
                        if pending.aliases.len() > non_junk.len() {
                            return Err(Error::new(
                                sqlstate::INVALID_COLUMN_REFERENCE,
                                format!(
                                    "WITH query \"{}\" has {} columns available but {} columns specified",
                                    pending.name,
                                    non_junk.len(),
                                    pending.aliases.len()
                                ),
                            )
                            .at(pending.location));
                        }
                        let mut columns = Vec::with_capacity(non_junk.len());
                        for (i, target) in non_junk.iter().enumerate() {
                            let expr = self.exprs.get(target.expr)?;
                            let col_name = pending
                                .aliases
                                .get(i)
                                .cloned()
                                .unwrap_or_else(|| target.name.clone());
                            columns.push(crate::Column {
                                name: col_name,
                                type_oid: expr.type_oid,
                                typmod: expr.typmod,
                                not_null: false,
                            });
                        }
                        let cte_idx = self.exprs.ctes.len();
                        self.exprs.ctes.push(Cte {
                            name: pending.name.clone(),
                            explicit_aliases: pending.aliases,
                            columns,
                            query: core,
                            min_outer_table,
                        });
                        wf.declared_ctes.push(cte_idx);
                        if let Some(scope) = self.cte_scopes.last_mut() {
                            scope.push((pending.name, cte_idx));
                        }
                    }
                    if let Some(&cte_id) = wf.ctes.get(wf.idx) {
                        wf.idx = wf.idx.saturating_add(1);
                        let Node::CommonTableExpr {
                            ctename,
                            aliascolnames,
                            ctematerialized,
                            ctequery,
                            location,
                        } = self.tree.get(cte_id)?
                        else {
                            return Err(Error::unsupported("this CTE"));
                        };
                        if *ctematerialized != 0 {
                            return Err(Error::unsupported(
                                "WITH ... MATERIALIZED / NOT MATERIALIZED",
                            )
                            .at(*location));
                        }
                        let Some(query_id) = *ctequery else {
                            return Err(Error::unsupported("an empty CTE").at(*location));
                        };
                        if !matches!(self.tree.get(query_id)?, Node::SelectStmt(_)) {
                            return Err(Error::unsupported("a non-SELECT CTE").at(*location));
                        }
                        let aliases = self.strings(aliascolnames)?;
                        let cte_name = ctename.clone();
                        let cte_loc = *location;
                        let cte_qid = self.alloc_query_id();
                        let parent_place = self.scopes.last().and_then(|s| s.place_in_parent);
                        self.scopes.push(Scope {
                            visible: Vec::new(),
                            lateral: false,
                            query_id: cte_qid,
                            place_in_parent: parent_place,
                            has_aggregates: false,
                        });
                        wf.pending = Some(PendingCte {
                            name: cte_name,
                            aliases,
                            location: cte_loc,
                        });
                        let child = self.make_select_frame(query_id, false)?;
                        frames.push(frame);
                        frames.push(Frame::Select(child));
                    } else {
                        delivered =
                            Some(FrameOutput::WithDone(std::mem::take(&mut wf.declared_ctes)));
                    }
                }
                Frame::Select(sf) => {
                    if let Some(child_out) = delivered.take() {
                        match child_out {
                            FrameOutput::Expr(expr_id) => self.receive_select_expr(sf, expr_id)?,
                            FrameOutput::WithDone(ctes) => {
                                sf.local_ctes = ctes;
                                sf.tables_start = self.tables.len();
                                sf.joins_start = self.joins.len();
                                sf.phase = SelectPhase::From;
                            }
                            FrameOutput::Select { .. } => {
                                return Err(Error::internal(
                                    "SelectFrame expected Expr or WithDone output",
                                ));
                            }
                        }
                    }
                    match self.step_select_frame(sf)? {
                        SelectStep::Continue => {
                            frames.push(frame);
                        }
                        SelectStep::PushExpr { node, place } => {
                            let saved_place = std::mem::replace(&mut self.place, place);
                            frames.push(frame);
                            frames.push(Frame::Expr(ExprFrame {
                                state: ExprState::new(node),
                                saved_place,
                                pending_sublink: None,
                            }));
                        }
                        SelectStep::PushWith(wf) => {
                            frames.push(frame);
                            frames.push(Frame::With(wf));
                        }
                        SelectStep::Done(output) => {
                            self.place = sf.saved_place;
                            if sf.has_cte_scope {
                                self.cte_scopes.pop();
                            }
                            delivered = Some(output);
                        }
                    }
                }
            }
        }
        delivered.ok_or_else(|| Error::internal("frame stack produced no result"))
    }

    /// Deliver an evaluated child `ExprId` to the paused phase of `SelectFrame`.
    fn receive_select_expr(&mut self, sf: &mut SelectFrame, expr_id: ExprId) -> Result<(), Error> {
        match sf.phase {
            SelectPhase::With => {
                return Err(Error::internal("With phase cannot receive expr"));
            }
            SelectPhase::From => {
                let walk = sf
                    .join_walk
                    .as_mut()
                    .ok_or_else(|| Error::internal("From expr with no JoinWalk"))?;
                match walk.steps.last_mut() {
                    Some(JoinStep::FuncArgs { done, .. }) => {
                        done.push(expr_id);
                    }
                    Some(JoinStep::SubselectTargets {
                        raw_targets, done, ..
                    }) => {
                        let raw_id = raw_targets
                            .get(done.len())
                            .copied()
                            .ok_or_else(|| Error::internal("subselect target index mismatch"))?;
                        let Node::ResTarget {
                            name,
                            val: Some(val),
                            ..
                        } = self.tree.get(raw_id)?
                        else {
                            return Err(Error::internal("subselect target malformed"));
                        };
                        let col_name = match name {
                            Some(n) => n.clone(),
                            None => self.column_name(*val, Some(expr_id))?,
                        };
                        let mut target = Target {
                            name: col_name,
                            attnum: 0,
                            expr: expr_id,
                            junk: false,
                        };
                        self.resolve_unknown(&mut target)?;
                        done.push(target);
                    }
                    Some(JoinStep::JoinOn { .. }) => {
                        let Some(JoinStep::JoinOn {
                            jointype,
                            left,
                            right,
                            tables,
                            saved_visible,
                        }) = walk.steps.pop()
                        else {
                            return Err(Error::internal("JoinOn step missing"));
                        };
                        let on = self.coerce_to_boolean(expr_id, "JOIN/ON")?;
                        if let Some(scope) = self.scopes.last_mut() {
                            scope.visible = saved_visible;
                        }
                        walk.made.push((self.joins.len(), tables));
                        self.joins.push(Join::Of {
                            left,
                            right,
                            outer: jointype == 1,
                            on: Some(on),
                        });
                    }
                    _ => return Err(Error::internal("unexpected JoinStep for expr")),
                }
            }
            SelectPhase::Targets => {
                let (explicit_name, val_node) = sf
                    .pending_target
                    .take()
                    .ok_or_else(|| Error::internal("missing pending target"))?;
                let name = match explicit_name {
                    Some(n) => n,
                    None => self.column_name(val_node, Some(expr_id))?,
                };
                sf.targets.push(Target {
                    name,
                    attnum: 0,
                    expr: expr_id,
                    junk: false,
                });
            }
            SelectPhase::Where => {
                sf.filter = Some(self.coerce_to_boolean(expr_id, "WHERE")?);
                sf.phase = SelectPhase::Sort;
                sf.item_idx = 0;
            }
            SelectPhase::Sort => {
                let (descending, nulls_first) = sf
                    .pending_sort
                    .take()
                    .ok_or_else(|| Error::internal("missing pending sort"))?;
                let target = self.match_or_add_target(&mut sf.targets, expr_id)?;
                self.ordered(&mut sf.targets, target)?;
                if sf.sort.iter().all(|s| s.target != target) {
                    sf.sort.push(Sort {
                        target,
                        descending,
                        nulls_first,
                    });
                }
            }
            SelectPhase::Group => {
                if !sf.pending_group {
                    return Err(Error::internal("missing pending group"));
                }
                sf.pending_group = false;
                let target = self.match_or_add_target(&mut sf.targets, expr_id)?;
                if !sf.group.contains(&target) {
                    self.ordered(&mut sf.targets, target)?;
                    sf.group.push(target);
                }
            }
            SelectPhase::Having => {
                sf.having = Some(self.coerce_to_boolean(expr_id, "HAVING")?);
                sf.phase = SelectPhase::Limit;
            }
            SelectPhase::Limit => {
                sf.limit = Some(self.finish_limit(expr_id)?);
                sf.phase = SelectPhase::Finish;
            }
            SelectPhase::Finish => {
                return Err(Error::internal("Finish phase cannot receive expr"));
            }
        }
        Ok(())
    }

    /// Advance a `SelectFrame` by one unit of work.
    fn step_select_frame(&mut self, sf: &mut SelectFrame) -> Result<SelectStep, Error> {
        let Node::SelectStmt(s) = self.tree.get(sf.select_node)? else {
            return Err(Error::internal("SelectFrame node is not a SelectStmt"));
        };
        match sf.phase {
            SelectPhase::With => {
                let Some(with_id) = s.with_clause else {
                    sf.phase = SelectPhase::From;
                    return Ok(SelectStep::Continue);
                };
                let wf = self.begin_with_clause(with_id)?;
                sf.has_cte_scope = true;
                Ok(SelectStep::PushWith(wf))
            }
            SelectPhase::From => self.step_from(sf),
            SelectPhase::Targets => {
                let Some(&id) = s.target_list.get(sf.item_idx) else {
                    sf.phase = SelectPhase::Where;
                    return Ok(SelectStep::Continue);
                };
                sf.item_idx = sf.item_idx.saturating_add(1);
                let Node::ResTarget {
                    name,
                    indirection,
                    val: Some(val),
                    ..
                } = self.tree.get(id)?
                else {
                    return Err(Error::unsupported("this target"));
                };
                if !indirection.is_empty() {
                    return Err(Error::unsupported("this target"));
                }
                if let Some(expanded) = self.try_expand_star(*val)? {
                    sf.targets.extend(expanded);
                    return Ok(SelectStep::Continue);
                }
                sf.pending_target = Some((name.clone(), *val));
                Ok(SelectStep::PushExpr {
                    node: *val,
                    place: Place::Target,
                })
            }
            SelectPhase::Where => match s.where_clause {
                Some(w) => Ok(SelectStep::PushExpr {
                    node: w,
                    place: Place::Where,
                }),
                None => {
                    sf.phase = SelectPhase::Sort;
                    sf.item_idx = 0;
                    Ok(SelectStep::Continue)
                }
            },
            SelectPhase::Sort => {
                let Some(&id) = s.sort_clause.get(sf.item_idx) else {
                    sf.phase = SelectPhase::Group;
                    sf.item_idx = 0;
                    return Ok(SelectStep::Continue);
                };
                sf.item_idx = sf.item_idx.saturating_add(1);
                let Node::SortBy {
                    node: Some(node),
                    sortby_dir,
                    sortby_nulls,
                    use_op,
                    ..
                } = self.tree.get(id)?
                else {
                    return Err(Error::unsupported("this ORDER BY"));
                };
                if !use_op.is_empty() {
                    return Err(Error::unsupported("ORDER BY USING"));
                }
                let descending = *sortby_dir == 2;
                let nulls_first = match sortby_nulls {
                    1 => true,
                    2 => false,
                    _ => descending,
                };
                if let Some(target) =
                    self.resolve_sql92_target(*node, &sf.targets, Place::OrderBy)?
                {
                    self.ordered(&mut sf.targets, target)?;
                    if sf.sort.iter().all(|sort| sort.target != target) {
                        sf.sort.push(Sort {
                            target,
                            descending,
                            nulls_first,
                        });
                    }
                    return Ok(SelectStep::Continue);
                }
                sf.pending_sort = Some((descending, nulls_first));
                Ok(SelectStep::PushExpr {
                    node: *node,
                    place: Place::OrderBy,
                })
            }
            SelectPhase::Group => {
                let Some(&id) = s.group_clause.get(sf.item_idx) else {
                    sf.phase = SelectPhase::Having;
                    return Ok(SelectStep::Continue);
                };
                sf.item_idx = sf.item_idx.saturating_add(1);
                if let Some(target) = self.resolve_sql92_target(id, &sf.targets, Place::GroupBy)? {
                    if !sf.group.contains(&target) {
                        self.ordered(&mut sf.targets, target)?;
                        sf.group.push(target);
                    }
                    return Ok(SelectStep::Continue);
                }
                sf.pending_group = true;
                Ok(SelectStep::PushExpr {
                    node: id,
                    place: Place::GroupBy,
                })
            }
            SelectPhase::Having => match s.having_clause {
                Some(h) => Ok(SelectStep::PushExpr {
                    node: h,
                    place: Place::Having,
                }),
                None => {
                    sf.phase = SelectPhase::Limit;
                    Ok(SelectStep::Continue)
                }
            },
            SelectPhase::Limit => match s.limit_count {
                Some(l) => Ok(SelectStep::PushExpr {
                    node: l,
                    place: Place::Limit,
                }),
                None => {
                    sf.phase = SelectPhase::Finish;
                    Ok(SelectStep::Continue)
                }
            },
            SelectPhase::Finish => {
                for target in &mut sf.targets {
                    self.resolve_unknown(target)?;
                }
                if sf.distinct {
                    for i in 0..sf.targets.len() {
                        if sf.targets.get(i).is_some_and(|t| !t.junk) {
                            self.ordered(&mut sf.targets, i)?;
                        }
                    }
                    for sort in &sf.sort {
                        if sf.targets.get(sort.target).is_some_and(|t| t.junk) {
                            let location = sf
                                .targets
                                .get(sort.target)
                                .and_then(|t| self.exprs.get(t.expr).ok())
                                .map_or(-1, |e| e.location);
                            return Err(Error::new(
                                sqlstate::INVALID_COLUMN_REFERENCE,
                                "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
                                    .to_owned(),
                            )
                            .at(location));
                        }
                    }
                }
                let has_aggregates = self.scopes.last().is_some_and(|s| s.has_aggregates);
                let own_tables: Vec<usize> = self
                    .scopes
                    .last()
                    .map(|s| s.visible.iter().map(|v| v.table).collect())
                    .unwrap_or_default();
                if has_aggregates || !sf.group.is_empty() || sf.having.is_some() {
                    self.check_grouping(
                        sf.query_id,
                        &own_tables,
                        &sf.targets,
                        &sf.group,
                        sf.having,
                    )?;
                }
                let locking = if sf.allow_locking {
                    self.locking(&s.locking_clause, sf, has_aggregates)?
                } else {
                    None
                };
                let min_outer_table = self.min_outer_table_in_select(sf)?;
                let core = SelectCore {
                    distinct: sf.distinct,
                    from: sf.from,
                    targets: std::mem::take(&mut sf.targets),
                    filter: sf.filter,
                    group: std::mem::take(&mut sf.group),
                    having: sf.having,
                    sort: std::mem::take(&mut sf.sort),
                    limit: sf.limit,
                    has_aggregates,
                    query_id: sf.query_id,
                    local_ctes: std::mem::take(&mut sf.local_ctes),
                };
                Ok(SelectStep::Done(FrameOutput::Select {
                    core,
                    locking,
                    min_outer_table,
                }))
            }
        }
    }

    /// Advance the iterative `FROM` / `JoinWalk` phase of a `SelectFrame`.
    fn step_from(&mut self, sf: &mut SelectFrame) -> Result<SelectStep, Error> {
        let missing = || Error::internal("a join has no side");
        let Some(walk) = sf.join_walk.as_mut() else {
            sf.phase = SelectPhase::Targets;
            sf.item_idx = 0;
            return Ok(SelectStep::Continue);
        };
        if let Some(step) = walk.steps.pop() {
            match step {
                JoinStep::Enter(id) => match self.tree.get(id)? {
                    Node::JoinExpr {
                        jointype,
                        is_natural,
                        larg,
                        using_clause,
                        join_using_alias,
                        alias,
                        ..
                    } => {
                        let plain = matches!(jointype, 0 | 1)
                            && !is_natural
                            && using_clause.is_empty()
                            && join_using_alias.is_none()
                            && alias.is_none();
                        if !plain {
                            return Err(Error::unsupported("this join"));
                        }
                        walk.steps.push(JoinStep::Right(id));
                        walk.steps.push(JoinStep::Enter(larg.ok_or_else(missing)?));
                        return Ok(SelectStep::Continue);
                    }
                    Node::RangeFunction { .. } => {
                        let (call, raw_args) = self.function_table_args(id)?;
                        self.lateral(true);
                        walk.steps.push(JoinStep::FuncArgs {
                            node: id,
                            call,
                            raw_args,
                            done: Vec::new(),
                        });
                        return Ok(SelectStep::Continue);
                    }
                    Node::RangeSubselect {
                        lateral,
                        subquery,
                        alias,
                    } => {
                        let Some(Node::SelectStmt(sub)) =
                            subquery.map(|nid| self.tree.get(nid)).transpose()?
                        else {
                            return Err(Error::unsupported("this subquery in FROM"));
                        };
                        let plain = SelectStmt {
                            target_list: sub.target_list.clone(),
                            limit_option: sub.limit_option,
                            ..SelectStmt::default()
                        };
                        if plain != **sub || sub.target_list.is_empty() {
                            return Err(Error::unsupported(
                                "a subquery in FROM of more than expressions",
                            ));
                        }
                        self.lateral(*lateral);
                        let sub_qid = self.alloc_query_id();
                        self.scopes.push(Scope {
                            visible: Vec::new(),
                            lateral: false,
                            query_id: sub_qid,
                            place_in_parent: Some(Place::Subselect),
                            has_aggregates: false,
                        });
                        walk.steps.push(JoinStep::SubselectTargets {
                            alias: *alias,
                            raw_targets: sub.target_list.clone(),
                            done: Vec::new(),
                        });
                        return Ok(SelectStep::Continue);
                    }
                    _ => {
                        let table = self.table(id)?;
                        let at = self.tables.len();
                        self.tables.push(table);
                        walk.made.push((self.joins.len(), vec![at]));
                        self.joins.push(Join::Table(at));
                        return Ok(SelectStep::Continue);
                    }
                },
                JoinStep::FuncArgs {
                    node,
                    call,
                    raw_args,
                    done,
                } => {
                    if let Some(&next_arg) = raw_args.get(done.len()) {
                        walk.steps.push(JoinStep::FuncArgs {
                            node,
                            call,
                            raw_args,
                            done,
                        });
                        return Ok(SelectStep::PushExpr {
                            node: next_arg,
                            place: Place::Function,
                        });
                    }
                    self.lateral(false);
                    let table = self.finish_function_table(node, call, done)?;
                    let at = self.tables.len();
                    self.tables.push(table);
                    walk.made.push((self.joins.len(), vec![at]));
                    self.joins.push(Join::Table(at));
                    return Ok(SelectStep::Continue);
                }
                JoinStep::SubselectTargets {
                    alias,
                    raw_targets,
                    done,
                } => {
                    if let Some(&raw_id) = raw_targets.get(done.len()) {
                        let Node::ResTarget {
                            indirection,
                            val: Some(val),
                            ..
                        } = self.tree.get(raw_id)?
                        else {
                            return Err(Error::unsupported("this target"));
                        };
                        if !indirection.is_empty() {
                            return Err(Error::unsupported("this target"));
                        }
                        walk.steps.push(JoinStep::SubselectTargets {
                            alias,
                            raw_targets,
                            done,
                        });
                        return Ok(SelectStep::PushExpr {
                            node: *val,
                            place: Place::Subselect,
                        });
                    }
                    self.scopes.pop();
                    self.lateral(false);
                    let table = self.finish_subselect(alias, done)?;
                    let at = self.tables.len();
                    self.tables.push(table);
                    walk.made.push((self.joins.len(), vec![at]));
                    self.joins.push(Join::Table(at));
                    return Ok(SelectStep::Continue);
                }
                JoinStep::Right(id) => {
                    let Node::JoinExpr { rarg, .. } = self.tree.get(id)? else {
                        return Err(missing());
                    };
                    let (_, left) = walk.made.last().ok_or_else(missing)?;
                    let scope = self.scopes.last_mut().ok_or_else(missing)?;
                    let before = scope.visible.len();
                    scope.visible.extend(left.iter().map(|table| Visible {
                        table: *table,
                        lateral_only: true,
                    }));
                    walk.steps.push(JoinStep::Leave(id, before));
                    walk.steps.push(JoinStep::Enter(rarg.ok_or_else(missing)?));
                    return Ok(SelectStep::Continue);
                }
                JoinStep::Leave(id, before) => {
                    let Node::JoinExpr {
                        jointype, quals, ..
                    } = self.tree.get(id)?
                    else {
                        return Err(missing());
                    };
                    if let Some(scope) = self.scopes.last_mut() {
                        scope.visible.truncate(before);
                    }
                    let (right, right_tables) = walk.made.pop().ok_or_else(missing)?;
                    let (left, mut tables) = walk.made.pop().ok_or_else(missing)?;
                    self.check_conflicts(&tables, &right_tables)?;
                    tables.extend(right_tables);
                    if let Some(q) = *quals {
                        let saved_visible = match self.scopes.last_mut() {
                            Some(scope) => std::mem::replace(&mut scope.visible, visible(&tables)),
                            None => Vec::new(),
                        };
                        walk.steps.push(JoinStep::JoinOn {
                            jointype: *jointype,
                            left,
                            right,
                            tables,
                            saved_visible,
                        });
                        return Ok(SelectStep::PushExpr {
                            node: q,
                            place: Place::JoinOn,
                        });
                    }
                    walk.made.push((self.joins.len(), tables));
                    self.joins.push(Join::Of {
                        left,
                        right,
                        outer: *jointype == 1,
                        on: None,
                    });
                    return Ok(SelectStep::Continue);
                }
                JoinStep::JoinOn { .. } => {
                    return Err(Error::internal("JoinOn step popped without expr"));
                }
            }
        }

        // One FROM item just completed (if `walk.made` has its result).
        if let Some((item_root, item_tables)) = walk.made.pop() {
            if let Some(scope) = self.scopes.last_mut() {
                scope.visible.extend(visible(&item_tables));
            }
            match walk.accum.take() {
                None => walk.accum = Some((item_root, item_tables)),
                Some((prev_root, mut prev_tables)) => {
                    self.check_conflicts(&prev_tables, &item_tables)?;
                    prev_tables.extend(item_tables);
                    let joined = self.joins.len();
                    self.joins.push(Join::Of {
                        left: prev_root,
                        right: item_root,
                        outer: false,
                        on: None,
                    });
                    walk.accum = Some((joined, prev_tables));
                }
            }
        }

        // Start next comma-separated FROM item, if any.
        if let Some(&next_item) = walk.from_items.get(walk.from_index) {
            walk.from_index = walk.from_index.saturating_add(1);
            walk.steps.push(JoinStep::Enter(next_item));
            return Ok(SelectStep::Continue);
        }

        // All FROM items complete.
        sf.from = walk.accum.take().map(|(root, _)| root);
        sf.join_walk = None;
        sf.phase = SelectPhase::Targets;
        sf.item_idx = 0;
        Ok(SelectStep::Continue)
    }

    /// Finish a `RangeSubselect` table once all its target expressions are evaluated.
    fn finish_subselect(
        &self,
        alias: Option<NodeId>,
        targets: Vec<Target>,
    ) -> Result<Table, Error> {
        let (aliasname, colnames) = match alias.map(|id| self.tree.get(id)).transpose()? {
            None => (None, Vec::new()),
            Some(Node::Alias {
                aliasname,
                colnames,
            }) => (Some(aliasname.clone()), self.strings(colnames)?),
            Some(_) => return Err(Error::unsupported("this alias")),
        };
        let mut columns = Vec::with_capacity(targets.len());
        let mut names = colnames.iter();
        for target in &targets {
            let e = self.exprs.get(target.expr)?;
            columns.push(crate::Column {
                name: names.next().unwrap_or(&target.name).clone(),
                type_oid: e.type_oid,
                typmod: e.typmod,
                not_null: false,
            });
        }
        let refname = aliasname
            .clone()
            .unwrap_or_else(|| "unnamed_subquery".to_owned());
        if colnames.len() > columns.len() {
            return Err(Error::new(
                sqlstate::INVALID_COLUMN_REFERENCE,
                format!(
                    "table \"{refname}\" has {} columns available but {} columns specified",
                    columns.len(),
                    colnames.len()
                ),
            ));
        }
        Ok(Table {
            oid: 0,
            refname,
            aliased: aliasname.is_some(),
            columns,
            series: None,
            outputs: Some(targets.iter().map(|target| target.expr).collect()),
        })
    }

    /// Finalize a `SubLink` expression once its child `SelectCore` has finished analyzing.
    fn finish_sublink(
        &mut self,
        pending: PendingSubLink,
        mut core: SelectCore,
        min_outer_table: Option<usize>,
    ) -> Result<ExprId, Error> {
        let correlated = min_outer_table.is_some();
        let non_junk_indices: Vec<usize> = core
            .targets
            .iter()
            .enumerate()
            .filter(|(_, t)| !t.junk)
            .map(|(i, _)| i)
            .collect();

        match pending.kind {
            SubQueryKind::Exists => {
                let idx = self.push_subquery(SubQuery {
                    kind: SubQueryKind::Exists,
                    query: core,
                    correlated,
                    min_outer_table,
                })?;
                let idx_expr = self.exprs.push(
                    ExprKind::Const(Some(Value::Int4(idx))),
                    type_oid::INT4,
                    -1,
                    pending.location,
                )?;
                self.exprs.push(
                    ExprKind::Func {
                        function: &SUBLINK_EXISTS_PROC,
                        args: vec![idx_expr],
                        form: Form::ExplicitCall,
                    },
                    type_oid::BOOL,
                    -1,
                    pending.location,
                )
            }
            SubQueryKind::In => {
                if non_junk_indices.len() > 1 {
                    return Err(Error::new(
                        sqlstate::SYNTAX_ERROR,
                        "subquery has too many columns".to_owned(),
                    )
                    .at(pending.location));
                }
                let Some(&t0_idx) = non_junk_indices.first() else {
                    return Err(Error::new(
                        sqlstate::SYNTAX_ERROR,
                        "subquery must return a column".to_owned(),
                    )
                    .at(pending.location));
                };
                let lhs = pending
                    .testexpr
                    .ok_or_else(|| Error::internal("IN subquery missing LHS"))?;
                let rhs = core
                    .targets
                    .get(t0_idx)
                    .ok_or_else(|| Error::internal("IN subquery target missing"))?
                    .expr;
                let op_name = if pending.oper_name.is_empty() {
                    Name {
                        schema: None,
                        name: "=".to_owned(),
                    }
                } else {
                    self.name(&pending.oper_name)?
                };
                let op_expr = self.make_op(&op_name, Some(lhs), rhs, pending.location)?;
                let ExprKind::Op {
                    function,
                    args: op_args,
                    ..
                } = self.exprs.get(op_expr)?.kind.clone()
                else {
                    return Err(Error::internal("IN subquery operator is not an Op"));
                };
                if self.exprs.get(op_expr)?.type_oid != type_oid::BOOL {
                    return Err(Error::new(
                        sqlstate::WRONG_OBJECT_TYPE,
                        "IN subquery operator must yield boolean".to_owned(),
                    )
                    .at(pending.location));
                }
                if !crate::lower::is_engine_comparison(function.src) {
                    return Err(Error::unsupported(&format!(
                        "IN subquery with operator {}",
                        function.name
                    ))
                    .at(pending.location));
                }
                let [coerced_lhs, coerced_rhs] = op_args.as_slice() else {
                    return Err(Error::internal("IN subquery operator missing args"));
                };
                if let Some(t0) = core.targets.get_mut(t0_idx) {
                    t0.expr = *coerced_rhs;
                }
                let idx = self.push_subquery(SubQuery {
                    kind: SubQueryKind::In,
                    query: core,
                    correlated,
                    min_outer_table,
                })?;
                let idx_expr = self.exprs.push(
                    ExprKind::Const(Some(Value::Int4(idx))),
                    type_oid::INT4,
                    -1,
                    pending.location,
                )?;
                self.exprs.push(
                    ExprKind::Func {
                        function: &SUBLINK_IN_PROC,
                        args: vec![idx_expr, *coerced_lhs],
                        form: Form::ExplicitCall,
                    },
                    type_oid::BOOL,
                    -1,
                    pending.location,
                )
            }
            SubQueryKind::Scalar => {
                if non_junk_indices.len() != 1 {
                    return Err(Error::new(
                        sqlstate::SYNTAX_ERROR,
                        "subquery must return only one column".to_owned(),
                    )
                    .at(pending.location));
                }
                let t0_idx = *non_junk_indices
                    .first()
                    .ok_or_else(|| Error::internal("scalar subquery target missing"))?;
                let t0_expr = core
                    .targets
                    .get(t0_idx)
                    .ok_or_else(|| Error::internal("scalar subquery target missing"))?
                    .expr;
                let (type_oid, typmod) = {
                    let e = self.exprs.get(t0_expr)?;
                    (e.type_oid, e.typmod)
                };
                let idx = self.push_subquery(SubQuery {
                    kind: SubQueryKind::Scalar,
                    query: core,
                    correlated,
                    min_outer_table,
                })?;
                let idx_expr = self.exprs.push(
                    ExprKind::Const(Some(Value::Int4(idx))),
                    type_oid::INT4,
                    -1,
                    pending.location,
                )?;
                self.exprs.push(
                    ExprKind::Func {
                        function: &SUBLINK_SCALAR_PROC,
                        args: vec![idx_expr],
                        form: Form::ExplicitCall,
                    },
                    type_oid,
                    typmod,
                    pending.location,
                )
            }
        }
    }

    fn push_subquery(&mut self, subq: SubQuery) -> Result<i32, Error> {
        let idx = i32::try_from(self.exprs.subqueries.len())
            .map_err(|_| Error::internal("too many subqueries in statement"))?;
        self.exprs.subqueries.push(subq);
        Ok(idx)
    }

    /// Find the smallest outer range-table index (`< sf.tables_start`) referenced anywhere inside
    /// `sf`, including transitively through nested `SubLink`s.
    fn min_outer_table_in_select(&self, sf: &SelectFrame) -> Result<Option<usize>, Error> {
        let mut min_outer: Option<usize> = None;
        let mut roots: Vec<ExprId> = sf.targets.iter().map(|t| t.expr).collect();
        roots.extend(sf.filter);
        roots.extend(sf.having);
        roots.extend(sf.limit);
        for join in self.joins.get(sf.joins_start..).unwrap_or_default() {
            if let Join::Of { on: Some(on), .. } = join {
                roots.push(*on);
            }
        }
        for (offset, table) in self
            .tables
            .get(sf.tables_start..)
            .unwrap_or_default()
            .iter()
            .enumerate()
        {
            let t_idx = sf.tables_start.saturating_add(offset);
            if let Some((_, cte_idx)) = self.exprs.cte_refs.iter().find(|(t, _)| *t == t_idx)
                && let Some(cte) = self.exprs.ctes.get(*cte_idx)
                && let Some(outer) = cte.min_outer_table
                && outer < sf.tables_start
            {
                min_outer = Some(min_outer.map_or(outer, |cur| cur.min(outer)));
            }
            if let Some(series) = &table.series {
                roots.push(series.start);
                roots.push(series.stop);
                roots.extend(series.step);
            }
            if let Some(outputs) = &table.outputs {
                roots.extend(outputs.iter().copied());
            }
        }
        for root in roots {
            let mut found = None;
            let _ = self.exprs.first(
                root,
                |e| match &e.kind {
                    ExprKind::Var { table, .. } if *table < sf.tables_start => {
                        found = Some(found.map_or(*table, |cur: usize| cur.min(*table)));
                        false
                    }
                    ExprKind::Func { function, args, .. }
                        if crate::expr::is_sublink_proc(function) =>
                    {
                        if let Some(&idx_id) = args.first()
                            && let Ok(idx_e) = self.exprs.get(idx_id)
                            && let ExprKind::Const(Some(Value::Int4(idx))) = idx_e.kind
                            && let Ok(u) = usize::try_from(idx)
                            && let Some(child) = self.exprs.subqueries.get(u)
                            && let Some(outer) = child.min_outer_table
                            && outer < sf.tables_start
                        {
                            found = Some(found.map_or(outer, |cur: usize| cur.min(outer)));
                        }
                        false
                    }
                    _ => false,
                },
                |_, _| Ok(false),
            )?;
            if let Some(t) = found {
                min_outer = Some(min_outer.map_or(t, |cur| cur.min(t)));
            }
        }
        Ok(min_outer)
    }

    /// `ExpandColumnRefStar` / `ExpandAllTables` (REL_19_0 `parse_target.c:1165, 1326`): expand
    /// `*`, `t.*`, or `s.t.*` into column `Target`s; returns `Ok(None)` for non-star expressions.
    fn try_expand_star(&mut self, val: NodeId) -> Result<Option<Vec<Target>>, Error> {
        let Node::ColumnRef { fields, location } = self.tree.get(val)? else {
            return Ok(None);
        };
        let Some(&last) = fields.last() else {
            return Ok(None);
        };
        if !matches!(self.tree.get(last)?, Node::AStar) {
            return Ok(None);
        }
        let location = *location;
        let prefix_len = fields.len().saturating_sub(1);
        let tables_to_expand: Vec<usize> = if prefix_len == 0 {
            let visible_tables: Vec<usize> = self
                .scopes
                .last()
                .map(|scope| {
                    scope
                        .visible
                        .iter()
                        .filter(|v| !v.lateral_only || scope.lateral)
                        .map(|v| v.table)
                        .collect()
                })
                .unwrap_or_default();
            if visible_tables.is_empty() {
                return Err(Error::new(
                    sqlstate::SYNTAX_ERROR,
                    "SELECT * with no tables specified is not valid".to_owned(),
                )
                .at(location));
            }
            visible_tables
        } else {
            let prefix_ids = fields.get(..prefix_len).unwrap_or_default();
            let prefix = self.strings(prefix_ids)?;
            let (schema, rel) = match prefix.as_slice() {
                [rel] => (None, rel.as_str()),
                [schema, rel] => (Some(schema.as_str()), rel.as_str()),
                _ => {
                    return Err(Error::unsupported("a qualified * of this many parts").at(location));
                }
            };
            let Some(at) = self.table_named(schema, rel, location)? else {
                return Err(self.no_table(schema, rel).at(location));
            };
            vec![at]
        };
        let mut expanded = Vec::new();
        for table_idx in tables_to_expand {
            let col_names: Vec<String> = self
                .tables
                .get(table_idx)
                .map(|t| t.columns.iter().map(|c| c.name.clone()).collect())
                .unwrap_or_default();
            for (i, col_name) in col_names.into_iter().enumerate() {
                let attnum = i.saturating_add(1);
                let expr = self.var((table_idx, attnum), location)?;
                expanded.push(Target {
                    name: col_name,
                    attnum: 0,
                    expr,
                    junk: false,
                });
            }
        }
        Ok(Some(expanded))
    }

    /// `CheckSelectLocking` and `transformLockingClause` (REL_19_0 `analyze.c`).
    fn locking(
        &self,
        clauses: &[NodeId],
        sf: &SelectFrame,
        has_aggregates: bool,
    ) -> Result<Option<Locking>, Error> {
        let mut locking: Option<Locking> = None;
        for id in clauses {
            let Node::LockingClause {
                locked_rels,
                strength,
                wait_policy,
            } = self.tree.get(*id)?
            else {
                return Err(Error::internal("a locking clause is no LockingClause"));
            };
            let clause = strength.clause();
            let refused = |with: &str| {
                Error::new(
                    sqlstate::FEATURE_NOT_SUPPORTED,
                    format!("{clause} is not allowed with {with}"),
                )
            };
            if sf.distinct {
                return Err(refused("DISTINCT clause"));
            }
            if !sf.group.is_empty() {
                return Err(refused("GROUP BY clause"));
            }
            if sf.having.is_some() {
                return Err(refused("HAVING clause"));
            }
            if has_aggregates {
                return Err(refused("aggregate functions"));
            }
            let table = match sf.from.map(|at| self.joins.get(at)) {
                None => None,
                Some(Some(Join::Table(at))) => Some(*at),
                Some(Some(Join::Of { .. })) => {
                    return Err(Error::unsupported("a locking clause of a join"));
                }
                Some(None) => return Err(Error::internal("the FROM of a SELECT is missing")),
            };
            let table = match table {
                None => None,
                Some(at) => {
                    let read = self
                        .tables
                        .get(at)
                        .ok_or_else(|| Error::internal("a table of the statement's is missing"))?;
                    if read.oid == 0 {
                        None
                    } else {
                        Some((at, read))
                    }
                }
            };
            for rel in locked_rels {
                let Node::RangeVar {
                    schemaname,
                    catalogname,
                    relname,
                    ..
                } = self.tree.get(*rel)?
                else {
                    return Err(Error::internal("a locked relation is no RangeVar"));
                };
                if schemaname.is_some() || catalogname.is_some() {
                    return Err(Error::new(
                        sqlstate::SYNTAX_ERROR,
                        format!("{clause} must specify unqualified relation names"),
                    ));
                }
                if !table.is_some_and(|(_, t)| t.refname == *relname) {
                    return Err(Error::new(
                        sqlstate::UNDEFINED_TABLE,
                        format!(
                            "relation \"{relname}\" in {clause} clause not found in FROM clause"
                        ),
                    ));
                }
            }
            if let Some((at, _)) = table {
                locking = Some(match locking {
                    None => Locking {
                        table: at,
                        strength: *strength,
                        wait: *wait_policy,
                    },
                    Some(held) => Locking {
                        table: at,
                        strength: held.strength.max(*strength),
                        wait: held.wait.max(*wait_policy),
                    },
                });
            }
        }
        Ok(locking)
    }

    /// A target that is an unknown literal is text.
    fn resolve_unknown(&mut self, target: &mut Target) -> Result<(), Error> {
        if self.exprs.get(target.expr)?.type_oid == type_oid::UNKNOWN {
            target.expr = self.coerce_type(target.expr, Cast::implicit(type_oid::TEXT))?;
        }
        Ok(())
    }

    /// `checkNameSpaceConflicts` (parse_relation.c:438).
    fn check_conflicts(&self, left: &[usize], right: &[usize]) -> Result<(), Error> {
        for one in left.iter().filter_map(|at| self.tables.get(*at)) {
            for other in right.iter().filter_map(|at| self.tables.get(*at)) {
                let named = |t: &Table| t.outputs.is_none() || t.aliased;
                let relation = |t: &Table| t.oid != 0 && !t.aliased;
                let apart = one.refname != other.refname
                    || !named(one)
                    || !named(other)
                    || (relation(one) && relation(other) && one.oid != other.oid);
                if !apart {
                    return Err(Error::new(
                        sqlstate::DUPLICATE_ALIAS,
                        format!("table name \"{}\" specified more than once", one.refname),
                    ));
                }
            }
        }
        Ok(())
    }

    /// What `f` analyzes, as part of `place`.
    fn placed<T>(
        &mut self,
        place: Place,
        f: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let outer = std::mem::replace(&mut self.place, place);
        let made = f(self)?;
        self.place = outer;
        Ok(made)
    }

    /// `findTargetlistEntrySQL92` (parse_clause.c:2008): resolves a GROUP BY / ORDER BY item if it
    /// names a target by alias or 1-based position; returns `Ok(None)` if SQL99 expression
    /// evaluation is needed.
    fn resolve_sql92_target(
        &self,
        id: NodeId,
        targets: &[Target],
        place: Place,
    ) -> Result<Option<usize>, Error> {
        let clause = if place == Place::GroupBy {
            "GROUP BY"
        } else {
            "ORDER BY"
        };
        let found = match self.tree.get(id)? {
            Node::ColumnRef { fields, location } => match self.strings(fields)?.as_slice() {
                [name]
                    if place == Place::GroupBy
                        && self.column_named(name, true, *location)?.is_some() =>
                {
                    None
                }
                [name] => {
                    let mut found: Option<usize> = None;
                    for (at, target) in targets.iter().enumerate() {
                        if target.junk || target.name != *name {
                            continue;
                        }
                        let same = match found.and_then(|first| targets.get(first)) {
                            Some(first) => self.exprs.equal(
                                first.expr,
                                target.expr,
                                &self.tables,
                                &self.joins,
                            )?,
                            None => true,
                        };
                        if !same {
                            return Err(Error::new(
                                sqlstate::AMBIGUOUS_COLUMN,
                                format!("{clause} \"{name}\" is ambiguous"),
                            )
                            .at(*location));
                        }
                        found = found.or(Some(at));
                    }
                    found
                }
                _ => None,
            },
            Node::AConst { val, location } => {
                let Val::Integer(position) = val else {
                    return Err(Error::new(
                        sqlstate::SYNTAX_ERROR,
                        format!("non-integer constant in {clause}"),
                    )
                    .at(*location));
                };
                let at = usize::try_from(*position)
                    .ok()
                    .and_then(|position| position.checked_sub(1))
                    .filter(|at| targets.get(*at).is_some_and(|target| !target.junk));
                if at.is_none() {
                    return Err(Error::new(
                        sqlstate::INVALID_COLUMN_REFERENCE,
                        format!("{clause} position {position} is not in select list"),
                    )
                    .at(*location));
                }
                at
            }
            _ => None,
        };
        if let Some(at) = found {
            if place == Place::GroupBy
                && let Some(target) = targets.get(at)
            {
                let cur_qid = self.scopes.last().map_or(0, |s| s.query_id);
                let mut stack = vec![target.expr];
                while let Some(id) = stack.pop() {
                    let e = self.exprs.get(id)?;
                    match &e.kind {
                        ExprKind::Agg { .. } if self.exprs.agg_owner(id) == Some(cur_qid) => {
                            return Err(Error::new(
                                sqlstate::GROUPING_ERROR,
                                "aggregate functions are not allowed in GROUP BY".to_owned(),
                            )
                            .at(e.location));
                        }
                        ExprKind::Func { function, args, .. }
                            if crate::expr::is_sublink_proc(function) =>
                        {
                            if let Some(&lhs) = args.get(1) {
                                stack.push(lhs);
                            }
                            let idx = self.exprs.sublink_index_of(args)?;
                            let sub_roots =
                                self.exprs.subquery_roots(idx, &self.tables, &self.joins)?;
                            stack.extend(sub_roots.into_iter().rev());
                        }
                        _ => {
                            stack.extend(self.exprs.below(id)?.into_iter().rev());
                        }
                    }
                }
            }
            return Ok(Some(at));
        }
        Ok(None)
    }

    /// `findTargetlistEntrySQL99` tail: match an already-present target or append a junk one.
    fn match_or_add_target(&self, targets: &mut Vec<Target>, expr: ExprId) -> Result<usize, Error> {
        for (at, target) in targets.iter().enumerate() {
            if self
                .exprs
                .equal(target.expr, expr, &self.tables, &self.joins)?
            {
                return Ok(at);
            }
        }
        targets.push(Target {
            name: String::new(),
            attnum: 0,
            expr,
            junk: true,
        });
        Ok(targets.len().saturating_sub(1))
    }

    /// `addTargetToSortList` / `addTargetToGroupList`: an unknown literal is text, and its type
    /// has an engine order.
    fn ordered(&mut self, targets: &mut [Target], at: usize) -> Result<(), Error> {
        let target = targets
            .get_mut(at)
            .ok_or_else(|| Error::internal("a target is missing"))?;
        self.resolve_unknown(target)?;
        let e = self.exprs.get(target.expr)?;
        match coerce::base_type(e.type_oid) {
            type_oid::BOOL
            | type_oid::CHAR
            | type_oid::NAME
            | type_oid::INT2
            | type_oid::INT4
            | type_oid::INT8
            | type_oid::OID
            | type_oid::REGCLASS
            | type_oid::TEXT
            | type_oid::VARCHAR
            | type_oid::BPCHAR
            | type_oid::TIMESTAMP
            | type_oid::TIMESTAMPTZ => Ok(()),
            other => Err(
                Error::unsupported(&format!("the order of type {}", format_type(other)))
                    .at(e.location),
            ),
        }
    }

    /// `transformLimitClause` (parse_clause.c:1883) tail after evaluating the expression.
    fn finish_limit(&mut self, given: ExprId) -> Result<ExprId, Error> {
        let e = self.exprs.get(given)?;
        let (type_oid, location) = (e.type_oid, e.location);
        let cast = Cast::assignment(type_oid::INT8, -1);
        let limit = match type_oid {
            type_oid::INT8 => given,
            _ => self.coerce_to_target(given, cast)?.ok_or_else(|| {
                Error::new(
                    sqlstate::DATATYPE_MISMATCH,
                    format!(
                        "argument of LIMIT must be type bigint, not type {}",
                        format_type(type_oid)
                    ),
                )
                .at(location)
            })?,
        };
        let column = |e: &crate::Expr| matches!(e.kind, ExprKind::Var { .. });
        if let Some(column) = self.exprs.first(limit, column, |_, _| Ok(false))? {
            return Err(Error::new(
                sqlstate::INVALID_COLUMN_REFERENCE,
                "argument of LIMIT must not contain variables".to_owned(),
            )
            .at(self.exprs.get(column)?.location));
        }
        Ok(limit)
    }

    /// `parseCheckAggregates` (parse_agg.c:1139) and `substitute_grouped_columns` (:1350): checks
    /// all target expressions and any `HAVING` predicate, descending iteratively into correlated
    /// `SubLink` subqueries to catch ungrouped outer columns.
    fn check_grouping(
        &self,
        query_id: usize,
        own_tables: &[usize],
        targets: &[Target],
        group: &[usize],
        having: Option<ExprId>,
    ) -> Result<(), Error> {
        let grouped: Vec<ExprId> = group
            .iter()
            .filter_map(|at| targets.get(*at))
            .map(|target| target.expr)
            .collect();
        let by_key = |table: usize| {
            let Some(oid) = self
                .tables
                .get(table)
                .map(|t| t.oid)
                .filter(|oid| *oid != 0)
            else {
                return false;
            };
            let key = self.session.relations.primary_key(oid);
            let is_grouped = |attnum: &usize| {
                let kind = ExprKind::Var {
                    table,
                    attnum: *attnum,
                };
                grouped
                    .iter()
                    .any(|id| self.exprs.get(*id).is_ok_and(|e| e.kind == kind))
            };
            !key.is_empty() && key.iter().all(is_grouped)
        };
        let mut stack: Vec<(ExprId, bool)> = Vec::new();
        for root in targets.iter().map(|t| t.expr).chain(having) {
            stack.push((root, false));
            while let Some((id, in_subquery)) = stack.pop() {
                let mut is_grouped_expr = false;
                for one in &grouped {
                    if self.exprs.equal(*one, id, &self.tables, &self.joins)? {
                        is_grouped_expr = true;
                        break;
                    }
                }
                if is_grouped_expr {
                    continue;
                }
                let e = self.exprs.get(id)?;
                match &e.kind {
                    ExprKind::Agg { .. } => {
                        if self.exprs.agg_owner(id) == Some(query_id) {
                            continue;
                        }
                        for child in self.exprs.below(id)?.into_iter().rev() {
                            stack.push((child, in_subquery));
                        }
                    }
                    ExprKind::Var { table, attnum } => {
                        if own_tables.contains(table) && !by_key(*table) {
                            let tbl = self
                                .tables
                                .get(*table)
                                .ok_or_else(|| Error::internal("a table is missing"))?;
                            let name = attnum.checked_sub(1).and_then(|at| tbl.columns.get(at));
                            let col_name = name.map_or("", |c| c.name.as_str());
                            let message = if in_subquery {
                                format!(
                                    "subquery uses ungrouped column \"{}.{col_name}\" from outer query",
                                    tbl.refname
                                )
                            } else {
                                format!(
                                    "column \"{}.{col_name}\" must appear in the GROUP BY clause or be used in an aggregate function",
                                    tbl.refname
                                )
                            };
                            return Err(
                                Error::new(sqlstate::GROUPING_ERROR, message).at(e.location)
                            );
                        }
                    }
                    ExprKind::Func { function, args, .. }
                        if crate::expr::is_sublink_proc(function) =>
                    {
                        if let Some(&lhs) = args.get(1) {
                            stack.push((lhs, in_subquery));
                        }
                        let idx = self.exprs.sublink_index_of(args)?;
                        let sub_roots =
                            self.exprs.subquery_roots(idx, &self.tables, &self.joins)?;
                        for child in sub_roots.into_iter().rev() {
                            stack.push((child, true));
                        }
                    }
                    _ => {
                        for child in self.exprs.below(id)?.into_iter().rev() {
                            stack.push((child, in_subquery));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// `transformWhereClause` (parse_clause.c).
    fn filter(&mut self, clause: Option<NodeId>) -> Result<Option<ExprId>, Error> {
        match clause {
            None => Ok(None),
            Some(id) => self.placed(Place::Where, |a| {
                let filter = a.eval_expr_iter(id)?;
                Ok(Some(a.coerce_to_boolean(filter, "WHERE")?))
            }),
        }
    }

    /// Strip implicit/explicit coercion wrappers from an analyzed expression iteratively.
    fn unwrap_cast_expr(&self, mut id: ExprId) -> ExprId {
        for _ in 0..=self.exprs.iter().count() {
            let Ok(e) = self.exprs.get(id) else {
                break;
            };
            match &e.kind {
                ExprKind::Relabel { arg, .. } | ExprKind::ViaIo { arg, .. } => id = *arg,
                ExprKind::Func {
                    args,
                    form: Form::ImplicitCast | Form::ExplicitCast,
                    ..
                } if args.len() == 1 => {
                    let Some(&arg) = args.first() else {
                        break;
                    };
                    id = arg;
                }
                _ => break,
            }
        }
        id
    }

    /// `FigureColname` / `FigureColnameInternal` (REL_19_0 `parse_target.c:1705`): derives output
    /// column name with PG's name-strength rules (`0` none, `1` weak cast/`case`, `2` strong
    /// column/function/subquery) iteratively with zero recursion.
    fn column_name(&self, root: NodeId, mut analyzed: Option<ExprId>) -> Result<String, Error> {
        enum NameWrap {
            Cast(Option<String>),
            Case,
            SubLink,
        }
        let mut id = root;
        let mut wrappers: Vec<NameWrap> = Vec::new();
        let (mut strength, mut name) = loop {
            match self.tree.get(id)? {
                Node::TypeCast {
                    arg: Some(arg),
                    type_name: Some(type_name),
                    ..
                } => {
                    let cast_name = match self.tree.get(*type_name)? {
                        Node::TypeName { names, .. } => self.strings(names)?.pop(),
                        _ => None,
                    };
                    wrappers.push(NameWrap::Cast(cast_name));
                    id = *arg;
                }
                Node::CaseExpr {
                    defresult: Some(def),
                    ..
                } => {
                    wrappers.push(NameWrap::Case);
                    id = *def;
                    analyzed = analyzed.and_then(|a| {
                        let u = self.unwrap_cast_expr(a);
                        let e = self.exprs.get(u).ok()?;
                        if let ExprKind::Func { function, args, .. } = &e.kind
                            && function.oid == 0
                            && function.src == crate::expr::CASE_SRC
                        {
                            args.last().copied()
                        } else {
                            None
                        }
                    });
                }
                Node::CaseExpr {
                    defresult: None, ..
                } => break (1u8, Some("case".to_owned())),
                Node::ColumnRef { fields, .. } => {
                    let is_star = fields
                        .last()
                        .and_then(|f| self.tree.get(*f).ok())
                        .is_some_and(|n| matches!(n, Node::AStar));
                    if is_star {
                        break (0u8, None);
                    }
                    let col = self.strings(fields)?.pop();
                    break (if col.is_some() { 2 } else { 0 }, col);
                }
                Node::FuncCall(f) => {
                    let func = self.strings(&f.funcname)?.pop();
                    break (if func.is_some() { 2 } else { 0 }, func);
                }
                Node::CoalesceExpr { .. } => break (2u8, Some("coalesce".to_owned())),
                Node::AExpr {
                    kind: AExprKind::NullIf,
                    ..
                } => break (2u8, Some("nullif".to_owned())),
                Node::SubLink {
                    sub_link_type: 0, ..
                } => break (2u8, Some("exists".to_owned())),
                Node::SubLink {
                    sub_link_type: 4,
                    subselect: Some(sub_id),
                    ..
                } => {
                    if let Some(a) = analyzed {
                        let u = self.unwrap_cast_expr(a);
                        if let Ok(e) = self.exprs.get(u)
                            && let ExprKind::Func { function, args, .. } = &e.kind
                            && function.oid == 0
                            && function.src == crate::expr::SUBLINK_SCALAR_SRC
                            && let Ok(idx) = self.exprs.sublink_index_of(args)
                            && let Some(target) = self
                                .exprs
                                .subqueries
                                .get(idx)
                                .and_then(|sq| sq.query.targets.iter().find(|t| !t.junk))
                        {
                            break (2u8, Some(target.name.clone()));
                        }
                    }
                    if let Node::SelectStmt(sub) = self.tree.get(*sub_id)?
                        && let Some(&first_target) = sub.target_list.first()
                        && let Node::ResTarget { name, val, .. } = self.tree.get(first_target)?
                    {
                        if let Some(explicit) = name {
                            break (2u8, Some(explicit.clone()));
                        }
                        if let Some(val_id) = val {
                            wrappers.push(NameWrap::SubLink);
                            analyzed = None;
                            id = *val_id;
                            continue;
                        }
                    }
                    break (0u8, None);
                }
                Node::SqlValueFunction { op: 3, .. } => {
                    break (2u8, Some("current_timestamp".to_owned()));
                }
                _ => break (0u8, None),
            }
        };
        while let Some(wrap) = wrappers.pop() {
            match wrap {
                NameWrap::Cast(Some(tname)) if strength <= 1 => {
                    name = Some(tname);
                    strength = 1;
                }
                NameWrap::Case if strength <= 1 => {
                    name = Some("case".to_owned());
                    strength = 1;
                }
                NameWrap::SubLink => {
                    if name.is_none() {
                        name = Some("?column?".to_owned());
                    }
                    strength = 2;
                }
                _ => {}
            }
        }
        Ok(name.unwrap_or_else(|| "?column?".to_owned()))
    }

    /// `parserOpenTable` (parse_relation.c) and active `WITH` CTE lookup (`scanNameSpaceForCTE`).
    fn table(&mut self, id: NodeId) -> Result<Table, Error> {
        let Node::RangeVar {
            catalogname,
            schemaname,
            relname,
            alias,
            location,
            ..
        } = self.tree.get(id)?
        else {
            return Err(Error::unsupported("this FROM item"));
        };
        if let Some(catalog) = catalogname {
            return Err(Error::unsupported(&format!("a name in database {catalog}")).at(*location));
        }
        let refname = match alias.map(|id| self.tree.get(id)).transpose()? {
            None => relname.clone(),
            Some(Node::Alias {
                aliasname,
                colnames,
            }) if colnames.is_empty() => aliasname.clone(),
            Some(_) => return Err(Error::unsupported("an alias with column names")),
        };
        if schemaname.is_none()
            && let Some(cte_idx) = self
                .cte_scopes
                .iter()
                .rev()
                .find_map(|scope| scope.iter().find(|(n, _)| n == relname).map(|(_, i)| *i))
        {
            let columns = self
                .exprs
                .ctes
                .get(cte_idx)
                .map(|c| c.columns.clone())
                .unwrap_or_default();
            let table_idx = self.tables.len();
            self.exprs.cte_refs.push((table_idx, cte_idx));
            return Ok(Table {
                oid: 0,
                refname,
                aliased: alias.is_some(),
                columns,
                series: None,
                outputs: None,
            });
        }
        let relations = self.session.relations;
        let Some(oid) = self
            .session
            .relation(schemaname.as_deref(), relname)
            .map_err(|e| e.at(*location))?
        else {
            let name = schemaname
                .as_ref()
                .map_or_else(|| relname.clone(), |s| format!("{s}.{relname}"));
            return Err(Error::new(
                sqlstate::UNDEFINED_TABLE,
                format!("relation \"{name}\" does not exist"),
            )
            .at(*location));
        };
        Ok(Table {
            oid,
            refname,
            aliased: alias.is_some(),
            columns: relations.columns(oid),
            series: None,
            outputs: None,
        })
    }

    /// The table an INSERT, UPDATE or DELETE changes, recorded as `exprs.result_relation`.
    fn assigned_table(
        &mut self,
        relation: Option<NodeId>,
        what: &str,
    ) -> Result<(usize, Table), Error> {
        let rel_id = relation.ok_or_else(|| Error::unsupported(what))?;
        let Node::RangeVar {
            catalogname,
            schemaname,
            relname,
            alias,
            location,
            ..
        } = self.tree.get(rel_id)?
        else {
            return Err(Error::unsupported(what));
        };
        if let Some(catalog) = catalogname {
            return Err(Error::unsupported(&format!("a name in database {catalog}")).at(*location));
        }
        let relations = self.session.relations;
        let Some(oid) = self
            .session
            .relation(schemaname.as_deref(), relname)
            .map_err(|e| e.at(*location))?
        else {
            let name = schemaname
                .as_ref()
                .map_or_else(|| relname.clone(), |s| format!("{s}.{relname}"));
            return Err(Error::new(
                sqlstate::UNDEFINED_TABLE,
                format!("relation \"{name}\" does not exist"),
            )
            .at(*location));
        };
        if let Some((namespace, name)) = relations.name(oid)
            && relations.namespace("public") != Some(namespace)
        {
            return Err(Error::new(
                sqlstate::INSUFFICIENT_PRIVILEGE,
                format!("permission denied: \"{name}\" is a system catalog"),
            ));
        }
        let refname = match alias.map(|id| self.tree.get(id)).transpose()? {
            None => relname.clone(),
            Some(Node::Alias {
                aliasname,
                colnames,
            }) if colnames.is_empty() => aliasname.clone(),
            Some(_) => return Err(Error::unsupported("an alias with column names")),
        };
        let table = Table {
            oid,
            refname,
            aliased: alias.is_some(),
            columns: relations.columns(oid),
            series: None,
            outputs: None,
        };
        let idx = self.tables.len();
        self.tables.push(table.clone());
        self.exprs.result_relation = Some(idx);
        Ok((idx, table))
    }

    /// `transformDeleteStmt` (analyze.c): the table, then the WHERE clause over it.
    fn delete(
        &mut self,
        relation: Option<NodeId>,
        where_clause: Option<NodeId>,
    ) -> Result<Analyzed, Error> {
        let (target_idx, _) = self.assigned_table(relation, "this DELETE")?;
        if let Some(scope) = self.scopes.last_mut() {
            scope.visible.extend(visible(&[target_idx]));
        }
        let filter = self.filter(where_clause)?;
        Ok(Analyzed::of(Command::Delete, None, Vec::new(), filter))
    }

    /// `transformUpdateStmt` (analyze.c): the WHERE clause first, then one or more SET assignments.
    fn update(
        &mut self,
        relation: Option<NodeId>,
        target_list: &[NodeId],
        where_clause: Option<NodeId>,
    ) -> Result<Analyzed, Error> {
        let (target_idx, table) = self.assigned_table(relation, "this UPDATE")?;
        if let Some(scope) = self.scopes.last_mut() {
            scope.visible.extend(visible(&[target_idx]));
        }
        let filter = self.filter(where_clause)?;
        let targets = self.update_targets(&table, target_list)?;
        Ok(Analyzed::of(Command::Update, None, targets, filter))
    }

    /// Analyze a `SET col1 = expr1, col2 = expr2, ...` target list (shared by UPDATE and
    /// `ON CONFLICT DO UPDATE`), rejecting duplicate assignments with PG 19's `42601`.
    fn update_targets(
        &mut self,
        table: &Table,
        target_list: &[NodeId],
    ) -> Result<Vec<Target>, Error> {
        if target_list.is_empty() {
            return Err(Error::unsupported("an UPDATE with no assignments"));
        }
        let mut assigned_attnums = Vec::with_capacity(target_list.len());
        let mut targets = Vec::with_capacity(target_list.len());
        for target_id in target_list {
            let Node::ResTarget {
                name: Some(name),
                indirection,
                val: Some(val),
                location,
            } = self.tree.get(*target_id)?
            else {
                return Err(Error::unsupported("this assignment"));
            };
            if !indirection.is_empty() {
                return Err(Error::unsupported("this assignment"));
            }
            let attnum =
                attnum(table, name).ok_or_else(|| undefined_column(table, name).at(*location))?;
            if assigned_attnums.contains(&attnum) {
                return Err(Error::new(
                    sqlstate::SYNTAX_ERROR,
                    format!("multiple assignments to same column \"{name}\""),
                )
                .at(*location));
            }
            assigned_attnums.push(attnum);
            let source = self.placed(Place::Update, |a| a.eval_expr_iter(*val))?;
            targets.push(self.assigned(table, attnum, source)?);
        }
        Ok(targets)
    }

    /// `transformInsertStmt` (analyze.c) for single-/multi-row VALUES or INSERT ... SELECT,
    /// with optional `ON CONFLICT`.
    fn insert(
        &mut self,
        relation: Option<NodeId>,
        cols: &[NodeId],
        select: Option<NodeId>,
        on_conflict: Option<NodeId>,
    ) -> Result<Analyzed, Error> {
        let (target_idx, table) = self.assigned_table(relation, "this INSERT")?;
        let attnums = self.insert_targets(&table, cols)?;
        let Some(select_id) = select else {
            return Err(Error::unsupported("INSERT without VALUES"));
        };
        let Node::SelectStmt(select) = self.tree.get(select_id)? else {
            return Err(Error::unsupported("INSERT without VALUES"));
        };
        let analyzed = if select.values_lists.is_empty() {
            self.insert_of_select(&table, &attnums, cols, select)?
        } else {
            let plain = SelectStmt {
                values_lists: select.values_lists.clone(),
                limit_option: select.limit_option,
                ..SelectStmt::default()
            };
            if plain != **select {
                return Err(Error::unsupported("INSERT of a SELECT"));
            }
            let rows = select.values_lists.clone();
            let mut first_len: Option<usize> = None;
            let mut all_targets = Vec::with_capacity(rows.len().saturating_mul(attnums.len()));
            for (row_idx, row_id) in rows.iter().enumerate() {
                let Node::List(items) = self.tree.get(*row_id)? else {
                    return Err(Error::unsupported("these VALUES"));
                };
                if let Some(expected) = first_len {
                    if items.len() != expected {
                        let location = items
                            .first()
                            .and_then(|opt| *opt)
                            .and_then(|n| match self.tree.get(n).ok()? {
                                Node::AConst { location, .. }
                                | Node::NullConst { location }
                                | Node::ColumnRef { location, .. }
                                | Node::ParamRef { location, .. } => Some(*location),
                                _ => None,
                            })
                            .unwrap_or(-1);
                        return Err(Error::new(
                            sqlstate::SYNTAX_ERROR,
                            "VALUES lists must all be the same length".to_owned(),
                        )
                        .at(location));
                    }
                } else {
                    first_len = Some(items.len());
                }
                let item_nodes: Vec<NodeId> = items.iter().flatten().copied().collect();
                let values = self.placed(Place::Values, |a| {
                    let mut values = Vec::with_capacity(item_nodes.len());
                    for item in item_nodes {
                        values.push(a.eval_expr_iter(item)?);
                    }
                    Ok(values)
                })?;
                let mut row_targets = self.row_targets(&table, &attnums, cols, values)?;
                if row_idx > 0 {
                    for target in &mut row_targets {
                        target.junk = true;
                    }
                }
                all_targets.extend(row_targets);
            }
            if rows.len() > 1 {
                self.exprs.values_width = first_len.unwrap_or(0);
            }
            Analyzed::of(Command::Insert, None, all_targets, None)
        };
        if let Some(oc_id) = on_conflict {
            self.exprs.on_conflict = Some(self.analyze_on_conflict(target_idx, &table, oc_id)?);
        }
        Ok(analyzed)
    }

    /// `transformOnConflictClause` (REL_19_0 `analyze.c:1158`).
    fn analyze_on_conflict(
        &mut self,
        target_idx: usize,
        table: &Table,
        oc_id: NodeId,
    ) -> Result<OnConflict, Error> {
        let Node::OnConflictClause {
            action,
            infer,
            target_list,
            where_clause,
            location,
        } = self.tree.get(oc_id)?
        else {
            return Err(Error::internal("on_conflict_clause is no OnConflictClause"));
        };
        let (action, infer, target_list, where_clause, location) = (
            *action,
            *infer,
            target_list.clone(),
            *where_clause,
            *location,
        );
        if action == 2 && infer.is_none() {
            return Err(Error::new(
                sqlstate::SYNTAX_ERROR,
                "ON CONFLICT DO UPDATE requires inference specification or constraint name"
                    .to_owned(),
            )
            .at(location));
        }
        let mut arbiter_cols = Vec::new();
        let mut arbiter_where = None;
        if let Some(infer_id) = infer {
            let Node::InferClause {
                index_elems,
                where_clause: infer_where,
                conname,
                location: infer_loc,
            } = self.tree.get(infer_id)?
            else {
                return Err(Error::internal("infer is no InferClause"));
            };
            let (index_elems, infer_where, conname, infer_loc) = (
                index_elems.clone(),
                *infer_where,
                conname.clone(),
                *infer_loc,
            );
            if let Some(conname) = conname {
                let (_, relname) = self
                    .session
                    .relations
                    .name(table.oid)
                    .ok_or_else(|| Error::internal("target relation missing"))?;
                let pk_name = format!("{relname}_pkey");
                let pk_attnums = self.session.relations.primary_key(table.oid);
                if conname != pk_name || pk_attnums.is_empty() {
                    return Err(Error::new(
                        sqlstate::UNDEFINED_OBJECT,
                        format!("constraint \"{conname}\" for table \"{relname}\" does not exist"),
                    )
                    .at(infer_loc));
                }
                for pk_att in pk_attnums {
                    let col = pk_att
                        .checked_sub(1)
                        .and_then(|i| table.columns.get(i))
                        .ok_or_else(|| Error::internal("primary key column missing"))?;
                    arbiter_cols.push(col.name.clone());
                }
            } else {
                for elem_id in index_elems {
                    let Node::IndexElem {
                        name,
                        expr,
                        collation,
                        opclass,
                        opclassopts,
                        location: elem_loc,
                        ..
                    } = self.tree.get(elem_id)?
                    else {
                        return Err(Error::unsupported("this ON CONFLICT target"));
                    };
                    if expr.is_some()
                        || !collation.is_empty()
                        || !opclass.is_empty()
                        || !opclassopts.is_empty()
                    {
                        return Err(Error::unsupported(
                            "expression or collated ON CONFLICT target",
                        )
                        .at(*elem_loc));
                    }
                    let Some(col) = name.as_deref() else {
                        return Err(Error::unsupported("this ON CONFLICT target").at(*elem_loc));
                    };
                    if attnum(table, col).is_none() {
                        return Err(undefined_column(table, col).at(*elem_loc));
                    }
                    arbiter_cols.push(col.to_owned());
                }
                if let Some(w_id) = infer_where {
                    self.scopes.push(Scope {
                        visible: visible(&[target_idx]),
                        ..Scope::default()
                    });
                    let w = self.filter(Some(w_id));
                    self.scopes.pop();
                    arbiter_where = w?;
                }
            }
        }
        let action = match action {
            1 => OnConflictAction::Nothing,
            2 => {
                let excluded_idx = self.tables.len();
                self.tables.push(Table {
                    oid: 0,
                    refname: "excluded".to_owned(),
                    aliased: true,
                    columns: table.columns.clone(),
                    series: None,
                    outputs: None,
                });
                self.exprs.excluded_table = Some(excluded_idx);
                // Both target table (`target_idx`) and `excluded` are in varnamespace so bare
                // column refs raise exact PG 19 `42702` ambiguity while `t.col` / `excluded.col`
                // resolve cleanly.
                self.scopes.push(Scope {
                    visible: visible(&[target_idx, excluded_idx]),
                    ..Scope::default()
                });
                let result = (|| -> Result<OnConflictAction, Error> {
                    let targets = self.update_targets(table, &target_list)?;
                    let where_clause = self.filter(where_clause)?;
                    Ok(OnConflictAction::Update {
                        targets,
                        where_clause,
                    })
                })();
                self.scopes.pop();
                result?
            }
            _ => return Err(Error::unsupported("this ON CONFLICT action").at(location)),
        };
        Ok(OnConflict {
            arbiter_cols,
            arbiter_where,
            action,
        })
    }

    /// `transformInsertStmt` of a SELECT whose FROM is one generate_series.
    fn insert_of_select(
        &mut self,
        table: &Table,
        attnums: &[usize],
        cols: &[NodeId],
        select: &SelectStmt,
    ) -> Result<Analyzed, Error> {
        let plain = SelectStmt {
            target_list: select.target_list.clone(),
            from_clause: select.from_clause.clone(),
            where_clause: select.where_clause,
            limit_option: select.limit_option,
            ..SelectStmt::default()
        };
        let [item] = select.from_clause.as_slice() else {
            return Err(Error::unsupported("INSERT of this SELECT"));
        };
        if plain != *select {
            return Err(Error::unsupported("INSERT of this SELECT"));
        }
        let Node::RangeFunction { .. } = self.tree.get(*item)? else {
            return Err(Error::unsupported("INSERT of a SELECT from a table"));
        };
        let (call_id, raw_args) = self.function_table_args(*item)?;
        self.lateral(true);
        let mut func_args = Vec::with_capacity(raw_args.len());
        for arg in raw_args {
            func_args.push(self.placed(Place::Function, |a| a.eval_expr_iter(arg))?);
        }
        self.lateral(false);
        let func_table = self.finish_function_table(*item, call_id, func_args)?;
        let table_idx = self.tables.len();
        self.tables.push(func_table);
        let from = self.joins.len();
        self.joins.push(Join::Table(table_idx));
        if let Some(scope) = self.scopes.last_mut() {
            scope.visible.extend(visible(&[table_idx]));
        }
        let values = self.placed(Place::InsertSelect, |a| {
            let mut values = Vec::with_capacity(select.target_list.len());
            for id in &select.target_list {
                let Node::ResTarget {
                    indirection,
                    val: Some(val),
                    ..
                } = a.tree.get(*id)?
                else {
                    return Err(Error::unsupported("this target"));
                };
                if !indirection.is_empty() {
                    return Err(Error::unsupported("this target"));
                }
                values.push(a.eval_expr_iter(*val)?);
            }
            Ok(values)
        })?;
        let filter = self.filter(select.where_clause)?;
        let targets = self.row_targets(table, attnums, cols, values)?;
        Ok(Analyzed::of(Command::Insert, Some(from), targets, filter))
    }

    /// `transformInsertRow` (analyze.c): the values under an INSERT's columns, each assigned to its own.
    fn row_targets(
        &mut self,
        table: &Table,
        attnums: &[usize],
        cols: &[NodeId],
        values: Vec<ExprId>,
    ) -> Result<Vec<Target>, Error> {
        if let Some(extra) = values.get(attnums.len()) {
            let location = self.exprs.get(*extra)?.location;
            return Err(Error::new(
                sqlstate::SYNTAX_ERROR,
                "INSERT has more expressions than target columns".to_owned(),
            )
            .at(location));
        }
        if values.len() < attnums.len() && !cols.is_empty() {
            let location = match cols.get(values.len()).map(|id| self.tree.get(*id)) {
                Some(Ok(Node::ResTarget { location, .. })) => *location,
                _ => -1,
            };
            return Err(Error::new(
                sqlstate::SYNTAX_ERROR,
                "INSERT has more target columns than expressions".to_owned(),
            )
            .at(location));
        }
        let mut targets = Vec::with_capacity(values.len());
        for (attnum, expr) in attnums.iter().take(values.len()).zip(values) {
            targets.push(self.assigned(table, *attnum, expr)?);
        }
        Ok(targets)
    }

    /// `checkInsertTargets` (parse_target.c:1017): explicit columns, or all table columns in order
    /// when omitted.
    fn insert_targets(&self, table: &Table, cols: &[NodeId]) -> Result<Vec<usize>, Error> {
        if cols.is_empty() {
            return Ok((1..=table.columns.len()).collect());
        }
        let mut attnums = Vec::with_capacity(cols.len());
        for id in cols {
            let Node::ResTarget {
                name: Some(name),
                indirection,
                location,
                ..
            } = self.tree.get(*id)?
            else {
                return Err(Error::unsupported("this column"));
            };
            if !indirection.is_empty() {
                return Err(Error::unsupported("this column"));
            }
            let attnum =
                attnum(table, name).ok_or_else(|| undefined_column(table, name).at(*location))?;
            if attnums.contains(&attnum) {
                return Err(Error::new(
                    sqlstate::DUPLICATE_COLUMN,
                    format!("column \"{name}\" specified more than once"),
                )
                .at(*location));
            }
            attnums.push(attnum);
        }
        Ok(attnums)
    }

    /// `transformAssignedExpr` (parse_target.c:454): the value cast to its column's type and type
    /// modifier as an assignment; 42804 when there is no such cast.
    fn assigned(&mut self, table: &Table, attnum: usize, expr: ExprId) -> Result<Target, Error> {
        let column = attnum
            .checked_sub(1)
            .and_then(|i| table.columns.get(i))
            .ok_or_else(|| Error::unsupported("this column"))?;
        let e = self.exprs.get(expr)?;
        let (type_oid, location) = (e.type_oid, e.location);
        let cast = Cast::assignment(column.type_oid, column.typmod);
        let cast = self.coerce_to_target(expr, cast)?;
        let expr = cast.ok_or_else(|| {
            Error::new(
                sqlstate::DATATYPE_MISMATCH,
                format!(
                    "column \"{}\" is of type {} but expression is of type {}",
                    column.name,
                    format_type(column.type_oid),
                    format_type(type_oid)
                ),
            )
            .at(location)
        })?;
        Ok(Target {
            name: column.name.clone(),
            attnum,
            expr,
            junk: false,
        })
    }

    /// `check_variable_parameters` (parse_param.c), then parameters with unresolved types.
    fn check_params(&self) -> Result<(), Error> {
        for e in self.exprs.iter() {
            if let ExprKind::Param(number) = e.kind {
                let deduced = usize::try_from(number)
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .and_then(|i| self.params.get(i));
                if deduced.is_some_and(|t| *t != e.type_oid) {
                    return Err(Error::new(
                        sqlstate::AMBIGUOUS_PARAMETER,
                        format!("could not determine data type of parameter ${number}"),
                    )
                    .at(e.location));
                }
            }
        }
        for (i, t) in self.params.iter().enumerate() {
            if matches!(*t, 0 | type_oid::UNKNOWN) {
                return Err(Error::new(
                    sqlstate::INDETERMINATE_DATATYPE,
                    format!(
                        "could not determine data type of parameter ${}",
                        i.saturating_add(1)
                    ),
                ));
            }
        }
        Ok(())
    }
}

enum SelectStep {
    Continue,
    PushExpr { node: NodeId, place: Place },
    PushWith(Box<WithFrame>),
    Done(FrameOutput),
}

/// Tables that names can mean, LATERAL or not.
fn visible(tables: &[usize]) -> Vec<Visible> {
    tables
        .iter()
        .map(|table| Visible {
            table: *table,
            lateral_only: false,
        })
        .collect()
}

/// `attnameAttNum` (parse_relation.c) for user columns.
fn attnum(table: &Table, name: &str) -> Option<usize> {
    let at = table.columns.iter().position(|c| c.name == name)?;
    at.checked_add(1)
}

fn undefined_column(table: &Table, name: &str) -> Error {
    Error::new(
        sqlstate::UNDEFINED_COLUMN,
        format!(
            "column \"{name}\" of relation \"{}\" does not exist",
            table.refname
        ),
    )
}
