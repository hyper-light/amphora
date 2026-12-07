//! Expressions: `parse_expr.c`, `parse_node.c`'s constants, `parse_coerce.c`'s coercion nodes and
//! `parse_param.c`'s parameters (REL_19_0 src/backend/parser), as a typed tree in an arena. The walk
//! is a stack of its own, never a recursion (CLAUDE.md section 11).

use amphora_pg_catalog::data::type_oid;
use amphora_pg_catalog::{Kind, Operator, Proc, column_type, proc_by_oid, type_by_oid, type_named};
use amphora_pg_parser::tree::{AExprKind, BoolOp, Node, NodeId, Tree, Val};

use crate::coerce::{self, Context, Path};
use crate::func::{self, Value};
use crate::resolve::{self, Call, Name};
use crate::{Error, Session, format_type, sqlstate};

/// Internal `Proc.src` tags for special expression constructs represented inside `ExprKind::Func`
/// without altering the public `ExprKind` enum matched exhaustively by external crates.
pub(crate) const CASE_SRC: &str = "__pg_case";
pub(crate) const COALESCE_SRC: &str = "__pg_coalesce";
pub(crate) const SUBLINK_EXISTS_SRC: &str = "__pg_sublink_exists";
pub(crate) const SUBLINK_IN_SRC: &str = "__pg_sublink_in";
pub(crate) const SUBLINK_SCALAR_SRC: &str = "__pg_sublink_scalar";

pub(crate) static CASE_PROC: Proc = Proc {
    oid: 0,
    name: "case",
    namespace: 0,
    kind: b'f',
    strict: false,
    retset: false,
    volatile: b'v',
    variadic: 0,
    defaults: 0,
    result: 0,
    args: &[],
    src: CASE_SRC,
};

pub(crate) static COALESCE_PROC: Proc = Proc {
    oid: 0,
    name: "coalesce",
    namespace: 0,
    kind: b'f',
    strict: false,
    retset: false,
    volatile: b'v',
    variadic: 0,
    defaults: 0,
    result: 0,
    args: &[],
    src: COALESCE_SRC,
};

pub(crate) static SUBLINK_EXISTS_PROC: Proc = Proc {
    oid: 0,
    name: "exists",
    namespace: 0,
    kind: b'f',
    strict: false,
    retset: false,
    volatile: b'v',
    variadic: 0,
    defaults: 0,
    result: type_oid::BOOL,
    args: &[],
    src: SUBLINK_EXISTS_SRC,
};

pub(crate) static SUBLINK_IN_PROC: Proc = Proc {
    oid: 0,
    name: "in_subquery",
    namespace: 0,
    kind: b'f',
    strict: false,
    retset: false,
    volatile: b'v',
    variadic: 0,
    defaults: 0,
    result: type_oid::BOOL,
    args: &[],
    src: SUBLINK_IN_SRC,
};

pub(crate) static SUBLINK_SCALAR_PROC: Proc = Proc {
    oid: 0,
    name: "scalar_subquery",
    namespace: 0,
    kind: b'f',
    strict: false,
    retset: false,
    volatile: b'v',
    variadic: 0,
    defaults: 0,
    result: 0,
    args: &[],
    src: SUBLINK_SCALAR_SRC,
};

pub(crate) fn is_conditional_proc(function: &Proc) -> bool {
    function.oid == 0 && matches!(function.src, CASE_SRC | COALESCE_SRC)
}

pub(crate) fn is_sublink_proc(function: &Proc) -> bool {
    function.oid == 0
        && matches!(
            function.src,
            SUBLINK_EXISTS_SRC | SUBLINK_IN_SRC | SUBLINK_SCALAR_SRC
        )
}

/// An expression's place in its [`Exprs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExprId(u32);

impl ExprId {
    /// Its place in its [`Exprs`]' list.
    pub(crate) fn index(self) -> usize {
        usize::try_from(self.0).unwrap_or(usize::MAX)
    }
}

/// `CoercionForm` (src/include/nodes/primnodes.h), for the functions a cast may be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    ExplicitCall,
    ExplicitCast,
    ImplicitCast,
}

/// One node of 19's typed tree (primnodes.h), without its collations.
#[derive(Debug, Clone, PartialEq)]
pub enum ExprKind {
    /// Const: `None` is NULL.
    Const(Option<Value>),
    /// Param of kind PARAM_EXTERN.
    Param(i32),
    /// Var: a column of a table of the statement's range table, by its place there and its `attnum`.
    Var { table: usize, attnum: usize },
    /// Aggref: `count`, `sum`, `min` or `max`, of nothing where `count`'s argument is `*`, over
    /// its arguments' distinct values where `distinct` (`aggdistinct`).
    Agg {
        function: &'static Proc,
        args: Vec<ExprId>,
        distinct: bool,
    },
    /// OpExpr: its operator and that operator's function.
    Op {
        operator: u32,
        function: &'static Proc,
        args: Vec<ExprId>,
    },
    /// ScalarArrayOpExpr: `left op ANY (right)` where `use_or`, `left op ALL (right)` where not.
    ScalarArrayOp {
        operator: u32,
        function: &'static Proc,
        use_or: bool,
        left: ExprId,
        right: ExprId,
    },
    /// ArrayExpr: `ARRAY[...]` of one dimension, its elements of its element type.
    Array { elements: Vec<ExprId> },
    /// FuncExpr.
    Func {
        function: &'static Proc,
        args: Vec<ExprId>,
        form: Form,
    },
    /// RelabelType.
    Relabel { arg: ExprId, form: Form },
    /// CoerceViaIO.
    ViaIo { arg: ExprId, form: Form },
    /// BoolExpr.
    Bool { op: BoolOp, args: Vec<ExprId> },
    /// NullTest: IS NOT NULL when `not`.
    NullTest { arg: ExprId, not: bool },
    /// SQLValueFunction CURRENT_TIMESTAMP (SVFOP_CURRENT_TIMESTAMP).
    CurrentTimestamp,
}

/// A coercion to make (`coerce_to_target_type`'s arguments): the type and type modifier, what asks for
/// it, how it shows, and where.
#[derive(Debug, Clone, Copy)]
pub struct Cast {
    pub target: u32,
    pub typmod: i32,
    pub context: Context,
    pub form: Form,
    pub location: i32,
}

impl Cast {
    /// The coercion an argument's or a result's place asks for.
    pub fn implicit(target: u32) -> Self {
        Self {
            target,
            typmod: -1,
            context: Context::Implicit,
            form: Form::ImplicitCast,
            location: -1,
        }
    }

    /// The coercion an assignment asks for.
    pub fn assignment(target: u32, typmod: i32) -> Self {
        Self {
            typmod,
            context: Context::Assignment,
            ..Self::implicit(target)
        }
    }
}

/// An expression with its type (`exprType`), type modifier (`exprTypmod`) and location.
#[derive(Debug, Clone, PartialEq)]
pub struct Expr {
    pub kind: ExprKind,
    pub type_oid: u32,
    pub typmod: i32,
    pub location: i32,
}

/// The expressions of one statement.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Exprs {
    nodes: Vec<Expr>,
    /// Whether the top-level SELECT has `DISTINCT`.
    pub(crate) distinct: bool,
    /// The top-level SELECT's `HAVING` predicate, if any.
    pub(crate) having: Option<ExprId>,
    /// Whether the top-level SELECT owns any aggregate function call.
    pub(crate) has_aggregates: bool,
    /// `query_id` of the top-level SELECT (0 for non-SELECT commands).
    pub(crate) top_query_id: usize,
    /// Range-table index of an INSERT, UPDATE, or DELETE's target table.
    pub(crate) result_relation: Option<usize>,
    /// Maps each `ExprKind::Agg` expression to the `query_id` of the `SelectFrame` that owns it.
    pub(crate) agg_owners: Vec<(ExprId, usize)>,
    /// Non-recursive `WITH` CTEs attached to the statement, in declaration order.
    pub(crate) ctes: Vec<crate::stmt::Cte>,
    /// Indices into `ctes` declared directly by the top-level statement's own `WITH` clause.
    pub(crate) top_ctes: Vec<usize>,
    /// Range-table index -> CTE index (in `ctes`), for tables referring to a CTE.
    pub(crate) cte_refs: Vec<(usize, usize)>,
    /// Range-table index of `ON CONFLICT ... DO UPDATE`'s `excluded` pseudo-table, if any.
    pub(crate) excluded_table: Option<usize>,
    /// `INSERT ... ON CONFLICT` clause metadata, if any.
    pub(crate) on_conflict: Option<crate::stmt::OnConflict>,
    /// Analyzed `SubLink` subqueries (`EXISTS`, `IN`, scalar), indexed by `SubLink` ID.
    pub(crate) subqueries: Vec<crate::stmt::SubQuery>,
    /// For multi-row `INSERT ... VALUES (...), (...)`, the number of columns per row (0 when
    /// single-row INSERT or other command).
    pub(crate) values_width: usize,
}

/// Scratch state threaded through iterative structural comparison of two `SelectCore` blocks.
struct SelectEqCtx<'a> {
    tables: &'a [Table],
    joins: &'a [crate::stmt::Join],
    pairs: &'a mut Vec<(ExprId, ExprId)>,
    cte_pairs: &'a mut Vec<(usize, usize)>,
    table_map: &'a mut Vec<(usize, usize)>,
    cte_map: &'a mut Vec<(usize, usize)>,
}

impl Exprs {
    pub fn get(&self, id: ExprId) -> Result<&Expr, Error> {
        usize::try_from(id.0)
            .ok()
            .and_then(|i| self.nodes.get(i))
            .ok_or_else(|| Error::internal("an expression is missing"))
    }

    fn get_mut(&mut self, id: ExprId) -> Result<&mut Expr, Error> {
        usize::try_from(id.0)
            .ok()
            .and_then(|i| self.nodes.get_mut(i))
            .ok_or_else(|| Error::internal("an expression is missing"))
    }

    pub fn push(
        &mut self,
        kind: ExprKind,
        type_oid: u32,
        typmod: i32,
        location: i32,
    ) -> Result<ExprId, Error> {
        let id = u32::try_from(self.nodes.len())
            .map_err(|_| Error::internal("a statement has too many expressions"))?;
        self.nodes.push(Expr {
            kind,
            type_oid,
            typmod,
            location,
        });
        Ok(ExprId(id))
    }

    /// For each expression, whether it is computed from constants and parameters alone: there is no
    /// column in it. Analysis makes an expression after its arguments.
    pub(crate) fn constant(&self) -> Vec<bool> {
        self.each(|expr| match &expr.kind {
            ExprKind::Var { .. } | ExprKind::Agg { .. } => false,
            ExprKind::Func { function, .. } => !is_sublink_proc(function),
            _ => true,
        })
    }

    pub(crate) fn agg_owner(&self, id: ExprId) -> Option<usize> {
        self.agg_owners
            .iter()
            .find(|(expr_id, _)| *expr_id == id)
            .map(|(_, owner)| *owner)
    }

    /// `equal` (src/backend/nodes/equalfuncs.c): whether two expressions are the same, their locations
    /// and how their coercions show aside. Compares `SubLink` subqueries and their local `WITH`
    /// CTE declarations structurally by content, iteratively with zero recursion.
    pub(crate) fn equal(
        &self,
        one: ExprId,
        other: ExprId,
        tables: &[Table],
        joins: &[crate::stmt::Join],
    ) -> Result<bool, Error> {
        #[derive(Clone, Copy)]
        enum SelectRef {
            SubQuery(usize),
            Cte(usize),
        }
        enum EqWork {
            Expr(ExprId, ExprId),
            Select(SelectRef, SelectRef),
        }
        let mut work = vec![EqWork::Expr(one, other)];
        let mut table_map: Vec<(usize, usize)> = Vec::new();
        let mut cte_map: Vec<(usize, usize)> = Vec::new();
        while let Some(item) = work.pop() {
            match item {
                EqWork::Expr(one, other) => {
                    if one == other && table_map.is_empty() && cte_map.is_empty() {
                        continue;
                    }
                    let (one, other) = (self.get(one)?, self.get(other)?);
                    let mut below = |one: &[ExprId], other: &[ExprId]| {
                        work.extend(
                            one.iter()
                                .copied()
                                .zip(other.iter().copied())
                                .map(|(a, b)| EqWork::Expr(a, b)),
                        );
                        one.len() == other.len()
                    };
                    let same = match (&one.kind, &other.kind) {
                        (ExprKind::Const(a), ExprKind::Const(b)) => a == b,
                        (ExprKind::Param(a), ExprKind::Param(b)) => a == b,
                        (
                            ExprKind::Var {
                                table: ta,
                                attnum: aa,
                            },
                            ExprKind::Var {
                                table: tb,
                                attnum: ab,
                            },
                        ) => {
                            *aa == *ab
                                && if let Some((_, mapped)) =
                                    table_map.iter().find(|(l, _)| *l == *ta)
                                {
                                    *mapped == *tb
                                } else if table_map.iter().any(|(_, r)| *r == *tb) {
                                    false
                                } else {
                                    *ta == *tb
                                }
                        }
                        (ExprKind::CurrentTimestamp, ExprKind::CurrentTimestamp) => true,
                        (
                            ExprKind::Op { operator, args, .. },
                            ExprKind::Op {
                                operator: b,
                                args: others,
                                ..
                            },
                        ) => operator == b && below(args, others),
                        (
                            ExprKind::Func { function, args, .. },
                            ExprKind::Func {
                                function: b,
                                args: others,
                                ..
                            },
                        ) if function == b && is_sublink_proc(function) => {
                            if args.len() != others.len() {
                                false
                            } else {
                                if let (Some(&lhs_a), Some(&lhs_b)) = (args.get(1), others.get(1)) {
                                    work.push(EqWork::Expr(lhs_a, lhs_b));
                                }
                                let idx_a = self.sublink_index_of(args)?;
                                let idx_b = self.sublink_index_of(others)?;
                                let sa = self
                                    .subqueries
                                    .get(idx_a)
                                    .ok_or_else(|| Error::internal("SubQuery missing"))?;
                                let sb = self
                                    .subqueries
                                    .get(idx_b)
                                    .ok_or_else(|| Error::internal("SubQuery missing"))?;
                                if sa.kind != sb.kind {
                                    false
                                } else {
                                    work.push(EqWork::Select(
                                        SelectRef::SubQuery(idx_a),
                                        SelectRef::SubQuery(idx_b),
                                    ));
                                    true
                                }
                            }
                        }
                        (
                            ExprKind::Func { function, args, .. },
                            ExprKind::Func {
                                function: b,
                                args: others,
                                ..
                            },
                        ) => function == b && below(args, others),
                        (
                            ExprKind::Agg {
                                function,
                                args,
                                distinct,
                            },
                            ExprKind::Agg {
                                function: b,
                                args: others,
                                distinct: other,
                            },
                        ) => function == b && distinct == other && below(args, others),
                        (
                            ExprKind::ScalarArrayOp {
                                operator,
                                use_or,
                                left,
                                right,
                                ..
                            },
                            ExprKind::ScalarArrayOp {
                                operator: b,
                                use_or: other,
                                left: l,
                                right: r,
                                ..
                            },
                        ) => operator == b && use_or == other && below(&[*left, *right], &[*l, *r]),
                        (ExprKind::Array { elements }, ExprKind::Array { elements: others }) => {
                            below(elements, others)
                        }
                        (
                            ExprKind::Bool { op, args },
                            ExprKind::Bool {
                                op: b,
                                args: others,
                            },
                        ) => op == b && below(args, others),
                        (ExprKind::Relabel { arg, .. }, ExprKind::Relabel { arg: b, .. })
                        | (ExprKind::ViaIo { arg, .. }, ExprKind::ViaIo { arg: b, .. }) => {
                            below(std::slice::from_ref(arg), std::slice::from_ref(b))
                        }
                        (
                            ExprKind::NullTest { arg, not },
                            ExprKind::NullTest { arg: b, not: other },
                        ) => {
                            not == other
                                && below(std::slice::from_ref(arg), std::slice::from_ref(b))
                        }
                        _ => false,
                    };
                    if !same || one.type_oid != other.type_oid || one.typmod != other.typmod {
                        return Ok(false);
                    }
                }
                EqWork::Select(ref_a, ref_b) => {
                    let core_a = match ref_a {
                        SelectRef::SubQuery(idx) => {
                            &self
                                .subqueries
                                .get(idx)
                                .ok_or_else(|| Error::internal("SubQuery missing"))?
                                .query
                        }
                        SelectRef::Cte(idx) => {
                            &self
                                .ctes
                                .get(idx)
                                .ok_or_else(|| Error::internal("CTE missing"))?
                                .query
                        }
                    };
                    let core_b = match ref_b {
                        SelectRef::SubQuery(idx) => {
                            &self
                                .subqueries
                                .get(idx)
                                .ok_or_else(|| Error::internal("SubQuery missing"))?
                                .query
                        }
                        SelectRef::Cte(idx) => {
                            &self
                                .ctes
                                .get(idx)
                                .ok_or_else(|| Error::internal("CTE missing"))?
                                .query
                        }
                    };
                    let mut expr_pairs = Vec::new();
                    let mut cte_pairs = Vec::new();
                    let mut eq_ctx = SelectEqCtx {
                        tables,
                        joins,
                        pairs: &mut expr_pairs,
                        cte_pairs: &mut cte_pairs,
                        table_map: &mut table_map,
                        cte_map: &mut cte_map,
                    };
                    if !self.compare_select_cores(core_a, core_b, &mut eq_ctx)? {
                        return Ok(false);
                    }
                    for (ea, eb) in expr_pairs {
                        work.push(EqWork::Expr(ea, eb));
                    }
                    for (ca, cb) in cte_pairs {
                        work.push(EqWork::Select(SelectRef::Cte(ca), SelectRef::Cte(cb)));
                    }
                }
            }
        }
        Ok(true)
    }

    pub(crate) fn sublink_index_of(&self, args: &[ExprId]) -> Result<usize, Error> {
        let Some(&id) = args.first() else {
            return Err(Error::internal("SubLink missing index"));
        };
        match self.get(id)?.kind {
            ExprKind::Const(Some(Value::Int4(idx))) => {
                usize::try_from(idx).map_err(|_| Error::internal("SubLink index out of range"))
            }
            _ => Err(Error::internal("SubLink index is not an int4")),
        }
    }

    fn compare_select_cores(
        &self,
        ca: &crate::stmt::SelectCore,
        cb: &crate::stmt::SelectCore,
        ctx: &mut SelectEqCtx<'_>,
    ) -> Result<bool, Error> {
        let tables = ctx.tables;
        let joins = ctx.joins;
        let pairs = &mut *ctx.pairs;
        let cte_pairs = &mut *ctx.cte_pairs;
        let table_map = &mut *ctx.table_map;
        let cte_map = &mut *ctx.cte_map;
        if ca.distinct != cb.distinct
            || ca.has_aggregates != cb.has_aggregates
            || ca.local_ctes.len() != cb.local_ctes.len()
        {
            return Ok(false);
        }
        for (&cte_a, &cte_b) in ca.local_ctes.iter().zip(&cb.local_ctes) {
            let def_a = self
                .ctes
                .get(cte_a)
                .ok_or_else(|| Error::internal("CTE missing"))?;
            let def_b = self
                .ctes
                .get(cte_b)
                .ok_or_else(|| Error::internal("CTE missing"))?;
            if def_a.name != def_b.name
                || def_a.explicit_aliases != def_b.explicit_aliases
                || def_a.columns != def_b.columns
            {
                return Ok(false);
            }
            cte_map.push((cte_a, cte_b));
            cte_pairs.push((cte_a, cte_b));
        }
        match (ca.from, cb.from) {
            (None, None) => {}
            (Some(ja), Some(jb)) => {
                let mut jpairs = vec![(ja, jb)];
                while let Some((a_id, b_id)) = jpairs.pop() {
                    let ja = joins
                        .get(a_id)
                        .ok_or_else(|| Error::internal("join missing"))?;
                    let jb = joins
                        .get(b_id)
                        .ok_or_else(|| Error::internal("join missing"))?;
                    match (*ja, *jb) {
                        (crate::stmt::Join::Table(ta), crate::stmt::Join::Table(tb)) => {
                            let t_a = tables
                                .get(ta)
                                .ok_or_else(|| Error::internal("table missing"))?;
                            let t_b = tables
                                .get(tb)
                                .ok_or_else(|| Error::internal("table missing"))?;
                            let cte_a = self
                                .cte_refs
                                .iter()
                                .find(|(t, _)| *t == ta)
                                .map(|(_, c)| *c);
                            let cte_b = self
                                .cte_refs
                                .iter()
                                .find(|(t, _)| *t == tb)
                                .map(|(_, c)| *c);
                            let cte_same = match (cte_a, cte_b) {
                                (None, None) => true,
                                (Some(a), Some(b)) => {
                                    if let Some((_, mapped)) = cte_map.iter().find(|(l, _)| *l == a)
                                    {
                                        *mapped == b
                                    } else if cte_map.iter().any(|(_, r)| *r == b) {
                                        false
                                    } else {
                                        a == b
                                    }
                                }
                                _ => false,
                            };
                            if t_a.oid != t_b.oid
                                || !cte_same
                                || t_a.refname != t_b.refname
                                || t_a.aliased != t_b.aliased
                                || t_a.columns.len() != t_b.columns.len()
                                || t_a
                                    .columns
                                    .iter()
                                    .zip(&t_b.columns)
                                    .any(|(col_a, col_b)| col_a.name != col_b.name)
                            {
                                return Ok(false);
                            }
                            match (&t_a.series, &t_b.series) {
                                (None, None) => {}
                                (Some(s_a), Some(s_b)) => {
                                    pairs.push((s_a.start, s_b.start));
                                    pairs.push((s_a.stop, s_b.stop));
                                    match (s_a.step, s_b.step) {
                                        (None, None) => {}
                                        (Some(xa), Some(xb)) => pairs.push((xa, xb)),
                                        _ => return Ok(false),
                                    }
                                }
                                _ => return Ok(false),
                            }
                            match (&t_a.outputs, &t_b.outputs) {
                                (None, None) => {}
                                (Some(oa), Some(ob)) if oa.len() == ob.len() => {
                                    pairs.extend(oa.iter().copied().zip(ob.iter().copied()));
                                }
                                _ => return Ok(false),
                            }
                            table_map.push((ta, tb));
                        }
                        (
                            crate::stmt::Join::Of {
                                left: la,
                                right: ra,
                                outer: oa,
                                on: ona,
                            },
                            crate::stmt::Join::Of {
                                left: lb,
                                right: rb,
                                outer: ob,
                                on: onb,
                            },
                        ) => {
                            if oa != ob {
                                return Ok(false);
                            }
                            match (ona, onb) {
                                (None, None) => {}
                                (Some(xa), Some(xb)) => pairs.push((xa, xb)),
                                _ => return Ok(false),
                            }
                            jpairs.push((ra, rb));
                            jpairs.push((la, lb));
                        }
                        _ => return Ok(false),
                    }
                }
            }
            _ => return Ok(false),
        }
        let non_junk_a: Vec<(&str, ExprId)> = ca
            .targets
            .iter()
            .filter(|t| !t.junk)
            .map(|t| (t.name.as_str(), t.expr))
            .collect();
        let non_junk_b: Vec<(&str, ExprId)> = cb
            .targets
            .iter()
            .filter(|t| !t.junk)
            .map(|t| (t.name.as_str(), t.expr))
            .collect();
        if non_junk_a.len() != non_junk_b.len() {
            return Ok(false);
        }
        for ((na, ea), (nb, eb)) in non_junk_a.into_iter().zip(non_junk_b) {
            if na != nb {
                return Ok(false);
            }
            pairs.push((ea, eb));
        }
        for (opt_a, opt_b) in [
            (ca.filter, cb.filter),
            (ca.having, cb.having),
            (ca.limit, cb.limit),
        ] {
            match (opt_a, opt_b) {
                (None, None) => {}
                (Some(a), Some(b)) => pairs.push((a, b)),
                _ => return Ok(false),
            }
        }
        if ca.group.len() != cb.group.len() || ca.sort.len() != cb.sort.len() {
            return Ok(false);
        }
        for (&ga, &gb) in ca.group.iter().zip(&cb.group) {
            let ta = ca
                .targets
                .get(ga)
                .ok_or_else(|| Error::internal("group target missing"))?;
            let tb = cb
                .targets
                .get(gb)
                .ok_or_else(|| Error::internal("group target missing"))?;
            pairs.push((ta.expr, tb.expr));
        }
        for (soa, sob) in ca.sort.iter().zip(&cb.sort) {
            if soa.descending != sob.descending || soa.nulls_first != sob.nulls_first {
                return Ok(false);
            }
            let ta = ca
                .targets
                .get(soa.target)
                .ok_or_else(|| Error::internal("sort target missing"))?;
            let tb = cb
                .targets
                .get(sob.target)
                .ok_or_else(|| Error::internal("sort target missing"))?;
            pairs.push((ta.expr, tb.expr));
        }
        Ok(true)
    }

    /// Direct expression roots inside `subqueries[idx]` (targets, WHERE, HAVING, LIMIT, JOIN ON,
    /// series bounds, one-row subquery outputs, and local CTEs), gathered iteratively with zero
    /// recursion.
    pub(crate) fn subquery_roots(
        &self,
        idx: usize,
        tables: &[Table],
        joins: &[crate::stmt::Join],
    ) -> Result<Vec<ExprId>, Error> {
        let subq = self
            .subqueries
            .get(idx)
            .ok_or_else(|| Error::internal("SubQuery missing"))?;
        let mut roots = Vec::new();
        let mut cores = vec![&subq.query];
        while let Some(core) = cores.pop() {
            roots.extend(core.targets.iter().map(|t| t.expr));
            roots.extend(core.filter);
            roots.extend(core.having);
            roots.extend(core.limit);
            if let Some(from_root) = core.from {
                let mut jstack = vec![from_root];
                while let Some(jid) = jstack.pop() {
                    let join = joins
                        .get(jid)
                        .ok_or_else(|| Error::internal("join missing"))?;
                    match *join {
                        crate::stmt::Join::Table(t_idx) => {
                            if let Some(tbl) = tables.get(t_idx) {
                                if let Some(series) = &tbl.series {
                                    roots.push(series.start);
                                    roots.push(series.stop);
                                    roots.extend(series.step);
                                }
                                if let Some(outputs) = &tbl.outputs {
                                    roots.extend(outputs.iter().copied());
                                }
                            }
                        }
                        crate::stmt::Join::Of {
                            left, right, on, ..
                        } => {
                            roots.extend(on);
                            jstack.push(right);
                            jstack.push(left);
                        }
                    }
                }
            }
            for &cte_idx in &core.local_ctes {
                if let Some(cte) = self.ctes.get(cte_idx) {
                    cores.push(&cte.query);
                }
            }
        }
        Ok(roots)
    }

    /// What an expression is made of, in order.
    pub(crate) fn below(&self, id: ExprId) -> Result<Vec<ExprId>, Error> {
        Ok(match &self.get(id)?.kind {
            ExprKind::Const(_)
            | ExprKind::CurrentTimestamp
            | ExprKind::Param(_)
            | ExprKind::Var { .. } => Vec::new(),
            ExprKind::Op { args, .. }
            | ExprKind::Func { args, .. }
            | ExprKind::Agg { args, .. }
            | ExprKind::Bool { args, .. }
            | ExprKind::Array { elements: args } => args.clone(),
            ExprKind::ScalarArrayOp { left, right, .. } => vec![*left, *right],
            ExprKind::Relabel { arg, .. }
            | ExprKind::ViaIo { arg, .. }
            | ExprKind::NullTest { arg, .. } => vec![*arg],
        })
    }

    /// The first expression within `root` that `is` so, in the order they were written, and none of those
    /// within one that `past` says to pass over.
    pub(crate) fn first(
        &self,
        root: ExprId,
        mut is: impl FnMut(&Expr) -> bool,
        past: impl Fn(ExprId, &Expr) -> Result<bool, Error>,
    ) -> Result<Option<ExprId>, Error> {
        let mut rest = vec![root];
        while let Some(id) = rest.pop() {
            let expr = self.get(id)?;
            if past(id, expr)? {
                continue;
            }
            if is(expr) {
                return Ok(Some(id));
            }
            rest.extend(self.below(id)?.into_iter().rev());
        }
        Ok(None)
    }

    /// For each expression, whether 19's planner computes it (`eval_const_expressions`, REL_19_0
    /// src/backend/optimizer/util/clauses.c): there is nothing in it but constants, a Bind's parameters
    /// and immutable functions.
    pub(crate) fn folded(&self) -> Vec<bool> {
        let immutable = |function: &Proc| function.volatile == b'i';
        let io = |oid: u32| proc_by_oid(oid).is_some_and(immutable);
        self.each(|expr| match &expr.kind {
            ExprKind::Var { .. } | ExprKind::Agg { .. } | ExprKind::CurrentTimestamp => false,
            ExprKind::Op { function, .. } | ExprKind::ScalarArrayOp { function, .. } => {
                immutable(function)
            }
            ExprKind::Func { function, .. } => immutable(function) || is_conditional_proc(function),
            ExprKind::ViaIo { arg, .. } => {
                let output = self.get(*arg).ok().and_then(|e| type_by_oid(e.type_oid));
                let input = type_by_oid(expr.type_oid);
                output.is_some_and(|t| io(t.output)) && input.is_some_and(|t| io(t.input))
            }
            _ => true,
        })
    }

    /// For each expression, whether `holds` is so of it and of each expression in it.
    fn each(&self, holds: impl Fn(&Expr) -> bool) -> Vec<bool> {
        let mut held: Vec<bool> = Vec::with_capacity(self.nodes.len());
        for expr in &self.nodes {
            let at = held.len();
            let all = |ids: &[ExprId]| {
                ids.iter()
                    .all(|id| id.index() < at && held.get(id.index()) == Some(&true))
            };
            let below = match &expr.kind {
                ExprKind::Const(_)
                | ExprKind::CurrentTimestamp
                | ExprKind::Param(_)
                | ExprKind::Var { .. } => true,
                ExprKind::Op { args, .. }
                | ExprKind::Func { args, .. }
                | ExprKind::Agg { args, .. }
                | ExprKind::Bool { args, .. }
                | ExprKind::Array { elements: args } => all(args),
                ExprKind::ScalarArrayOp { left, right, .. } => all(&[*left, *right]),
                ExprKind::Relabel { arg, .. }
                | ExprKind::ViaIo { arg, .. }
                | ExprKind::NullTest { arg, .. } => all(std::slice::from_ref(arg)),
            };
            held.push(below && holds(expr));
        }
        held
    }

    /// Every expression, in the order analysis made them.
    pub fn iter(&self) -> impl Iterator<Item = &Expr> {
        self.nodes.iter()
    }
}

/// A table of a statement's range table (`RangeTblEntry`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    /// 0 for a function's rows or a subquery's.
    pub oid: u32,
    /// The name its columns are qualified by: its alias, else its own.
    pub refname: String,
    /// Whether that name is an alias.
    pub aliased: bool,
    pub columns: Vec<crate::Column>,
    /// The rows it gives where it is no relation: `generate_series` of integers.
    pub series: Option<Series>,
    /// What its columns are where it is a SELECT of expressions alone, one row of them.
    pub outputs: Option<Vec<ExprId>>,
}

/// A table that names can mean (`ParseNamespaceItem`): only from a LATERAL item of FROM where
/// `lateral_only`. A join's type is INNER or LEFT here, so `p_lateral_ok` always holds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Visible {
    pub table: usize,
    pub lateral_only: bool,
}

/// What the names of one query can mean (`ParseState`'s `p_namespace` and `p_lateral_active`).
#[derive(Debug, Default)]
pub(crate) struct Scope {
    pub visible: Vec<Visible>,
    pub lateral: bool,
    pub query_id: usize,
    pub place_in_parent: Option<Place>,
    pub has_aggregates: bool,
}

/// What an expression is part of (`ParseExprKind`), as far as an aggregate in it is judged by it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Place {
    Target,
    Where,
    Having,
    JoinOn,
    Function,
    Subselect,
    InsertSelect,
    GroupBy,
    OrderBy,
    Limit,
    Update,
    Values,
}

/// `generate_series` of integers: its bounds and step (`generate_series_step_int4` and `_int8`, REL_19_0
/// src/backend/utils/adt/int.c and int8.c).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Series {
    pub start: ExprId,
    pub stop: ExprId,
    /// 1 where there is none.
    pub step: Option<ExprId>,
    pub location: i32,
}

/// A statement's analysis under way (`ParseState`).
pub struct Analysis<'a> {
    pub tree: &'a Tree,
    pub session: &'a Session<'a>,
    pub exprs: Exprs,
    /// The range table, and the join tree over it.
    pub tables: Vec<Table>,
    pub joins: Vec<crate::stmt::Join>,
    /// What names mean, the innermost query's last.
    pub(crate) scopes: Vec<Scope>,
    /// Lexical stack of active `WITH` clauses (`(cte_name, cte_idx)`), innermost last.
    pub(crate) cte_scopes: Vec<Vec<(String, usize)>>,
    pub(crate) place: Place,
    /// Monotonic query-level identifier generator for `Scope.query_id`.
    pub(crate) next_query_id: usize,
    /// `$n`'s types (`VarParamState`): 0 not seen, UNKNOWN not resolved yet.
    pub params: Vec<u32>,
}

/// A step of the walk over a raw expression.
enum Step {
    Enter(NodeId),
    /// Make this node of its arguments' expressions, the last ones made.
    Leave(NodeId),
}

/// Iterative expression walker state that yields whenever a `Node::SubLink` requires analyzing a
/// nested `SelectStmt`, allowing `stmt.rs` to drive arbitrarily nested subqueries on an explicit
/// heap stack with zero Rust call-stack recursion (CLAUDE.md section 11).
pub(crate) struct ExprState {
    steps: Vec<Step>,
    made: Vec<ExprId>,
}

pub(crate) enum ExprYield {
    Done(ExprId),
    SubLink {
        node: NodeId,
        testexpr: Option<ExprId>,
    },
}

impl ExprState {
    pub(crate) fn new(root: NodeId) -> Self {
        Self {
            steps: vec![Step::Enter(root)],
            made: Vec::new(),
        }
    }

    pub(crate) fn push_result(&mut self, id: ExprId) {
        self.made.push(id);
    }

    pub(crate) fn advance(&mut self, a: &mut Analysis<'_>) -> Result<ExprYield, Error> {
        while let Some(step) = self.steps.pop() {
            match step {
                Step::Enter(id) => {
                    if let Some(leaf) = a.leaf(id)? {
                        self.made.push(leaf);
                        continue;
                    }
                    self.steps.push(Step::Leave(id));
                    for child in a.children(id)?.into_iter().rev() {
                        self.steps.push(Step::Enter(child));
                    }
                }
                Step::Leave(id) => {
                    let n = a.children(id)?.len();
                    let at = self.made.len().saturating_sub(n);
                    let args = self.made.split_off(at);
                    if matches!(a.node(id)?, Node::SubLink { .. }) {
                        let testexpr = args.first().copied();
                        return Ok(ExprYield::SubLink { node: id, testexpr });
                    }
                    self.made.push(a.make(id, args)?);
                }
            }
        }
        self.made
            .pop()
            .map(ExprYield::Done)
            .ok_or_else(|| Error::internal("an expression has no value"))
    }
}

/// `MaxAllocSize / sizeof(Oid)` (src/include/utils/memutils.h): the highest parameter number.
const MAX_PARAMS: i32 = 0x3fff_ffff / 4;

impl Analysis<'_> {
    pub fn node(&self, id: NodeId) -> Result<&Node, Error> {
        Ok(self.tree.get(id)?)
    }

    pub(crate) fn type_of(&self, id: ExprId) -> Result<u32, Error> {
        Ok(self.exprs.get(id)?.type_oid)
    }

    /// `transformExprRecurse` (parse_expr.c): a raw expression's typed one.
    pub fn expression(&mut self, root: NodeId) -> Result<ExprId, Error> {
        self.eval_expr_iter(root)
    }

    /// The raw expressions a node's own is made of, in the order 19 transforms them.
    fn children(&self, id: NodeId) -> Result<Vec<NodeId>, Error> {
        Ok(match self.node(id)? {
            Node::AExprOp { lexpr, rexpr, .. }
            | Node::AExpr {
                kind:
                    AExprKind::OpAny
                    | AExprKind::OpAll
                    | AExprKind::Like
                    | AExprKind::ILike
                    | AExprKind::NullIf
                    | AExprKind::Distinct
                    | AExprKind::NotDistinct,
                lexpr,
                rexpr,
                ..
            } => lexpr.iter().chain(rexpr).copied().collect(),
            Node::AExpr {
                kind:
                    AExprKind::Between
                    | AExprKind::NotBetween
                    | AExprKind::BetweenSym
                    | AExprKind::NotBetweenSym
                    | AExprKind::In,
                lexpr,
                rexpr,
                ..
            } => {
                let mut out: Vec<NodeId> = lexpr.iter().copied().collect();
                if let Some(list_id) = rexpr {
                    let Node::List(items) = self.node(*list_id)? else {
                        return Err(Error::internal("BETWEEN/IN right side is not a List"));
                    };
                    for item in items {
                        let Some(node) = item else {
                            return Err(Error::internal("BETWEEN/IN list element is missing"));
                        };
                        out.push(*node);
                    }
                }
                out
            }
            Node::CaseExpr {
                arg,
                args,
                defresult,
                ..
            } => {
                let mut out = Vec::with_capacity(
                    usize::from(arg.is_some())
                        .saturating_add(args.len().saturating_mul(2))
                        .saturating_add(usize::from(defresult.is_some())),
                );
                if let Some(arg) = arg {
                    out.push(*arg);
                }
                for when_id in args {
                    let Node::CaseWhen {
                        expr: Some(expr),
                        result: Some(result),
                        ..
                    } = self.node(*when_id)?
                    else {
                        return Err(Error::internal("a CASE WHEN clause is malformed"));
                    };
                    out.push(*expr);
                    out.push(*result);
                }
                if let Some(defresult) = defresult {
                    out.push(*defresult);
                }
                out
            }
            Node::CoalesceExpr { args, .. } => args.clone(),
            Node::BooleanTest { arg, .. } => arg.iter().copied().collect(),
            Node::SubLink { testexpr, .. } => testexpr.iter().copied().collect(),
            Node::AArrayExpr { elements, .. } => elements.clone(),
            Node::TypeCast { arg, type_name, .. } => match self.array_cast(*arg, *type_name)? {
                Some(cast) => cast.elements,
                None => arg.iter().copied().collect(),
            },
            Node::NullTest { arg, .. } => arg.iter().copied().collect(),
            Node::BoolExpr { args, .. } => args.clone(),
            Node::FuncCall(f) => f.args.clone(),
            _ => Vec::new(),
        })
    }

    /// A node with nothing below it, or the refusal 19 gives before transforming what is below.
    fn leaf(&mut self, id: NodeId) -> Result<Option<ExprId>, Error> {
        let node = self.tree.get(id)?;
        Ok(Some(match node {
            Node::AConst { val, location } => self.constant(val, *location)?,
            Node::NullConst { location } => {
                self.exprs
                    .push(ExprKind::Const(None), type_oid::UNKNOWN, -1, *location)?
            }
            Node::ParamRef { number, location } => self.param(*number, *location)?,
            Node::ColumnRef { fields, location } => {
                let fields = self.strings(fields)?;
                self.column(&fields, *location)?
            }
            // SVFOP_CURRENT_TIMESTAMP (src/include/nodes/primnodes.h); transformSQLValueFunction
            // (parse_expr.c) types it timestamptz.
            Node::SqlValueFunction {
                op: 3, location, ..
            } => self.exprs.push(
                ExprKind::CurrentTimestamp,
                type_oid::TIMESTAMPTZ,
                -1,
                *location,
            )?,
            // transformTypeCast looks its type up before it transforms its argument.
            Node::TypeCast { type_name, .. } => {
                self.type_name(*type_name)?;
                return Ok(None);
            }
            // transformArrayExpr (parse_expr.c) of no type to take: there is no element to give one.
            Node::AArrayExpr {
                elements, location, ..
            } => {
                one_dimension(self.tree, elements, *location)?;
                if elements.is_empty() {
                    return Err(Error::new(
                        sqlstate::INDETERMINATE_DATATYPE,
                        "cannot determine type of empty array".to_owned(),
                    )
                    .at(*location));
                }
                return Ok(None);
            }
            Node::AExprOp { .. }
            | Node::AExpr {
                kind:
                    AExprKind::OpAny
                    | AExprKind::OpAll
                    | AExprKind::Like
                    | AExprKind::ILike
                    | AExprKind::Between
                    | AExprKind::NotBetween
                    | AExprKind::BetweenSym
                    | AExprKind::NotBetweenSym
                    | AExprKind::In
                    | AExprKind::NullIf
                    | AExprKind::Distinct
                    | AExprKind::NotDistinct,
                ..
            }
            | Node::CaseExpr { .. }
            | Node::CoalesceExpr { .. }
            | Node::BooleanTest { .. }
            | Node::SubLink { .. }
            | Node::BoolExpr { .. }
            | Node::NullTest { .. }
            | Node::FuncCall(_) => return Ok(None),
            _ => return Err(Error::unsupported("this expression")),
        }))
    }

    /// `transformTypeCast`'s A_ArrayExpr (parse_expr.c): an `ARRAY[...]` cast to an array type is built
    /// of that type, so its elements, its type, type modifier and location; none for any other cast.
    fn array_cast(
        &self,
        arg: Option<NodeId>,
        type_name: Option<NodeId>,
    ) -> Result<Option<ArrayCast>, Error> {
        let Some(Node::AArrayExpr {
            elements, location, ..
        }) = arg.map(|id| self.tree.get(id)).transpose()?
        else {
            return Ok(None);
        };
        let (target, typmod, _) = self.type_name(type_name)?;
        if coerce::element_type(coerce::base_type(target)) == 0 {
            return Ok(None);
        }
        one_dimension(self.tree, elements, *location)?;
        Ok(Some(ArrayCast {
            elements: elements.clone(),
            target,
            typmod,
            location: *location,
        }))
    }

    fn make(&mut self, id: NodeId, args: Vec<ExprId>) -> Result<ExprId, Error> {
        let tree = self.tree;
        match tree.get(id)? {
            Node::AExprOp {
                name,
                lexpr,
                location,
                ..
            } => {
                let name = self.name(name)?;
                match (lexpr, args.as_slice()) {
                    (None, [right]) => self.make_op(&name, None, *right, *location),
                    (Some(_), [left, right]) => self.make_op(&name, Some(*left), *right, *location),
                    _ => Err(Error::new(
                        sqlstate::SYNTAX_ERROR,
                        "postfix operators are not supported".to_owned(),
                    )),
                }
            }
            // transformAExprOpAny and transformAExprOpAll (parse_expr.c).
            Node::AExpr {
                kind: kind @ (AExprKind::OpAny | AExprKind::OpAll),
                name,
                location,
                ..
            } => {
                let name = self.name(name)?;
                let [left, right] = args.as_slice() else {
                    return Err(Error::internal("op ANY/ALL has no two arguments"));
                };
                let use_or = *kind == AExprKind::OpAny;
                self.scalar_array_op(&name, use_or, *left, *right, *location)
            }
            // LIKE / ILIKE / NOT LIKE / NOT ILIKE (parse_expr.c:1066).
            Node::AExpr {
                kind: AExprKind::Like | AExprKind::ILike,
                name,
                location,
                ..
            } => {
                let name = self.name(name)?;
                let [left, right] = args.as_slice() else {
                    return Err(Error::internal("LIKE/ILIKE has no two arguments"));
                };
                self.make_op(&name, Some(*left), *right, *location)
            }
            // transformAExprBetween (parse_expr.c:1295).
            Node::AExpr {
                kind:
                    kind @ (AExprKind::Between
                    | AExprKind::NotBetween
                    | AExprKind::BetweenSym
                    | AExprKind::NotBetweenSym),
                location,
                ..
            } => {
                let [val, lo, hi] = args.as_slice() else {
                    return Err(Error::internal("BETWEEN has no three arguments"));
                };
                self.make_between(*kind, *val, *lo, *hi, *location)
            }
            // transformAExprIn (parse_expr.c:1126).
            Node::AExpr {
                kind: AExprKind::In,
                name,
                location,
                ..
            } => {
                let op_name = self.name(name)?;
                let Some((&left, rhs)) = args.split_first() else {
                    return Err(Error::internal("IN expression has no left argument"));
                };
                self.make_in_list(&op_name, left, rhs, *location)
            }
            // transformAExprNullIf (parse_expr.c:1080).
            Node::AExpr {
                kind: AExprKind::NullIf,
                name,
                location,
                ..
            } => {
                let op_name = self.name(name)?;
                let [left, right] = args.as_slice() else {
                    return Err(Error::internal("NULLIF has no two arguments"));
                };
                self.make_nullif(&op_name, *left, *right, *location)
            }
            // transformAExprDistinct (parse_expr.c:1032).
            Node::AExpr {
                kind: kind @ (AExprKind::Distinct | AExprKind::NotDistinct),
                name,
                location,
                ..
            } => {
                let op_name = self.name(name)?;
                let [left, right] = args.as_slice() else {
                    return Err(Error::internal("IS DISTINCT FROM has no two arguments"));
                };
                self.make_distinct_from(
                    &op_name,
                    *kind == AExprKind::NotDistinct,
                    *left,
                    *right,
                    *location,
                )
            }
            Node::CaseExpr {
                arg,
                args: whens,
                defresult,
                location,
            } => self.make_case(
                arg.is_some(),
                whens.len(),
                defresult.is_some(),
                args,
                *location,
            ),
            Node::CoalesceExpr { location, .. } => self.make_coalesce(args, *location),
            Node::BooleanTest {
                booltesttype,
                location,
                ..
            } => self.make_boolean_test(single(&args)?, *booltesttype, *location),
            Node::AArrayExpr { location, .. } => self.array(args, None, *location),
            Node::TypeCast {
                arg,
                type_name,
                location,
            } => {
                if let Some(cast) = self.array_cast(*arg, *type_name)? {
                    return self.array(args, Some((cast.target, cast.typmod)), cast.location);
                }
                let (target, typmod, type_location) = self.type_name(*type_name)?;
                let location = if *location < 0 {
                    type_location
                } else {
                    *location
                };
                let arg = single(&args)?;
                let input = self.type_of(arg)?;
                let cast = Cast {
                    target,
                    typmod,
                    context: Context::Explicit,
                    form: Form::ExplicitCast,
                    location,
                };
                self.coerce_to_target(arg, cast)?.ok_or_else(|| {
                    Error::new(
                        sqlstate::CANNOT_COERCE,
                        format!(
                            "cannot cast type {} to {}",
                            format_type(input),
                            format_type(target)
                        ),
                    )
                    .at(location)
                })
            }
            Node::BoolExpr {
                boolop, location, ..
            } => {
                let name = match boolop {
                    BoolOp::And => "AND",
                    BoolOp::Or => "OR",
                    BoolOp::Not => "NOT",
                };
                let mut coerced = Vec::with_capacity(args.len());
                for arg in args {
                    coerced.push(self.coerce_to_boolean(arg, name)?);
                }
                let kind = ExprKind::Bool {
                    op: *boolop,
                    args: coerced,
                };
                self.exprs.push(kind, type_oid::BOOL, -1, *location)
            }
            Node::NullTest {
                nulltesttype,
                location,
                ..
            } => {
                let kind = ExprKind::NullTest {
                    arg: single(&args)?,
                    // NullTestType's IS_NOT_NULL (primnodes.h).
                    not: *nulltesttype == 1,
                };
                self.exprs.push(kind, type_oid::BOOL, -1, *location)
            }
            Node::FuncCall(f) => {
                if f.func_variadic
                    || f.agg_within_group
                    || f.over.is_some()
                    || f.agg_filter.is_some()
                    || !f.agg_order.is_empty()
                {
                    return Err(
                        Error::unsupported("an aggregate or window function call").at(f.location)
                    );
                }
                let name = self.name(&f.funcname)?;
                let call = Called {
                    star: f.agg_star,
                    distinct: f.agg_distinct,
                    location: f.location,
                };
                self.make_call(&name, args, call)
            }
            _ => Err(Error::internal("an expression has no value")),
        }
    }

    /// `make_const` (parse_node.c:345).
    fn constant(&mut self, val: &Val, location: i32) -> Result<ExprId, Error> {
        let (value, type_oid) = match val {
            Val::Integer(i) => (Value::Int4(*i), type_oid::INT4),
            Val::Float(text) => match parse_int64_literal(text) {
                Some(i) => match i32::try_from(i) {
                    Ok(i) => (Value::Int4(i), type_oid::INT4),
                    Err(_) => (Value::Int8(i), type_oid::INT8),
                },
                None => (Value::Numeric(text.clone()), type_oid::NUMERIC),
            },
            Val::Boolean(b) => (Value::Bool(*b), type_oid::BOOL),
            Val::String(s) => (Value::Unknown(s.clone()), type_oid::UNKNOWN),
        };
        self.exprs
            .push(ExprKind::Const(Some(value)), type_oid, -1, location)
    }

    /// `variable_paramref_hook` (parse_param.c).
    fn param(&mut self, number: i32, location: i32) -> Result<ExprId, Error> {
        let index = usize::try_from(number)
            .ok()
            .and_then(|n| n.checked_sub(1))
            .filter(|_| number <= MAX_PARAMS)
            .ok_or_else(|| {
                Error::new(
                    sqlstate::UNDEFINED_PARAMETER,
                    format!("there is no parameter ${number}"),
                )
                .at(location)
            })?;
        if self.params.len() <= index {
            self.params.resize(index.saturating_add(1), 0);
        }
        let slot = self
            .params
            .get_mut(index)
            .ok_or_else(|| Error::internal("a parameter is missing"))?;
        if *slot == 0 {
            *slot = type_oid::UNKNOWN;
        }
        let type_oid = *slot;
        self.exprs
            .push(ExprKind::Param(number), type_oid, -1, location)
    }

    /// `transformColumnRef` (parse_expr.c:510) for `column`, `table.column` and `schema.table.column`.
    fn column(&mut self, fields: &[String], location: i32) -> Result<ExprId, Error> {
        let (schema, table, name) = match fields {
            [name] => {
                let found = match self.column_named(name, false, location)? {
                    Some(found) => found,
                    None if self.table_named(None, name, location)?.is_some() => {
                        return Err(Error::unsupported("a whole-row reference").at(location));
                    }
                    None => return Err(no_column(None, name).at(location)),
                };
                return self.var(found, location);
            }
            [table, name] => (None, table, name),
            [schema, table, name] => (Some(schema.as_str()), table, name),
            _ => {
                return Err(Error::unsupported("a column name of this many parts").at(location));
            }
        };
        let Some(at) = self.table_named(schema, table, location)? else {
            return Err(self.no_table(schema, table).at(location));
        };
        match self.column_of(at, name, location)? {
            Some(attnum) => self.var((at, attnum), location),
            None => Err(no_column(Some(table), name).at(location)),
        }
    }

    pub(crate) fn var(
        &mut self,
        (table, attnum): (usize, usize),
        location: i32,
    ) -> Result<ExprId, Error> {
        let column = self
            .tables
            .get(table)
            .and_then(|t| attnum.checked_sub(1).and_then(|at| t.columns.get(at)))
            .ok_or_else(|| Error::internal("a column is missing"))?;
        let (type_oid, typmod) = (column.type_oid, column.typmod);
        let kind = ExprKind::Var { table, attnum };
        self.exprs.push(kind, type_oid, typmod, location)
    }

    /// `scanNSItemForColumn` (parse_relation.c:716): a table's column of that name.
    fn column_of(&self, table: usize, name: &str, location: i32) -> Result<Option<usize>, Error> {
        let columns = self.tables.get(table).map(|t| t.columns.as_slice());
        let mut named = columns
            .unwrap_or_default()
            .iter()
            .enumerate()
            .filter(|(_, c)| c.name == name);
        let first = named.next();
        if named.next().is_some() {
            return Err(ambiguous(name).at(location));
        }
        Ok(first.map(|(at, _)| at.saturating_add(1)))
    }

    /// `colNameToVar` (parse_relation.c:926): the table and column a bare name means, in the innermost query
    /// that has one, or in the innermost alone.
    pub(crate) fn column_named(
        &self,
        name: &str,
        innermost: bool,
        location: i32,
    ) -> Result<Option<(usize, usize)>, Error> {
        for scope in self.scopes.iter().rev() {
            let mut found = None;
            for item in &scope.visible {
                if item.lateral_only && !scope.lateral {
                    continue;
                }
                let Some(attnum) = self.column_of(item.table, name, location)? else {
                    continue;
                };
                if found.is_some() {
                    return Err(ambiguous(name).at(location));
                }
                found = Some((item.table, attnum));
            }
            if found.is_some() || innermost {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// `refnameNamespaceItem` (parse_relation.c:130): the table a name means.
    pub(crate) fn table_named(
        &self,
        schema: Option<&str>,
        name: &str,
        location: i32,
    ) -> Result<Option<usize>, Error> {
        let oid = match schema {
            None => None,
            Some(schema) => {
                let Some(oid) = self
                    .session
                    .relation(Some(schema), name)
                    .map_err(|e| e.at(location))?
                else {
                    return Ok(None);
                };
                Some(oid)
            }
        };
        for scope in self.scopes.iter().rev() {
            let mut found = None;
            for item in &scope.visible {
                let Some(table) = self.tables.get(item.table) else {
                    continue;
                };
                // A subquery without an alias has no name (addRangeTableEntryForSubquery).
                let named = match oid {
                    Some(oid) => table.oid == oid && !table.aliased,
                    None => table.refname == name && (table.outputs.is_none() || table.aliased),
                };
                if !named || (item.lateral_only && !scope.lateral) {
                    continue;
                }
                if found.is_some() {
                    let name = oid.map_or_else(|| format!("\"{name}\""), |oid| oid.to_string());
                    return Err(Error::new(
                        sqlstate::AMBIGUOUS_ALIAS,
                        format!("table reference {name} is ambiguous"),
                    )
                    .at(location));
                }
                found = Some(item.table);
            }
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    /// `errorMissingRTE` (parse_relation.c:3723).
    pub(crate) fn no_table(&self, schema: Option<&str>, name: &str) -> Error {
        let oid = match self.session.relation(schema, name) {
            Ok(oid) => oid,
            Err(failed) => return failed,
        };
        // searchRangeTableForRel (:360): the tables read so far, whether names can mean them here or not.
        let there = self
            .tables
            .iter()
            .any(|table| (table.oid != 0 && Some(table.oid) == oid) || table.refname == name);
        let what = if there {
            "invalid reference to"
        } else {
            "missing"
        };
        Error::new(
            sqlstate::UNDEFINED_TABLE,
            format!("{what} FROM-clause entry for table \"{name}\""),
        )
    }

    /// A list of String nodes' values.
    pub fn strings(&self, list: &[NodeId]) -> Result<Vec<String>, Error> {
        list.iter()
            .map(|id| match self.node(*id)? {
                Node::String(s) => Ok(s.clone()),
                _ => Err(Error::unsupported("this name")),
            })
            .collect()
    }

    /// `DeconstructQualifiedName` (src/backend/catalog/namespace.c) of a list of String nodes.
    pub(crate) fn name(&self, list: &[NodeId]) -> Result<Name, Error> {
        match <[String; 1]>::try_from(self.strings(list)?) {
            Ok([name]) => Ok(Name { schema: None, name }),
            Err(parts) => match <[String; 2]>::try_from(parts) {
                Ok([schema, name]) => Ok(Name {
                    schema: Some(schema),
                    name,
                }),
                Err(parts) => Err(Error::unsupported(&format!("the name {}", parts.join(".")))),
            },
        }
    }

    /// `typenameTypeIdAndMod` (parse_type.c): a TypeName's type, type modifier and location.
    fn type_name(&self, id: Option<NodeId>) -> Result<(u32, i32, i32), Error> {
        let Some(Node::TypeName {
            names,
            setof,
            pct_type,
            typmods,
            array_bounds,
            location,
            ..
        }) = id.map(|id| self.node(id)).transpose()?
        else {
            return Err(Error::internal("a cast has no type"));
        };
        if *setof || *pct_type {
            return Err(Error::unsupported("this type's name").at(*location));
        }
        let name = self.name(names)?;
        let found = match &name.schema {
            Some(schema) => {
                let namespace = self.session.relations.namespace(schema).ok_or_else(|| {
                    Error::new(
                        sqlstate::INVALID_SCHEMA_NAME,
                        format!("schema \"{schema}\" does not exist"),
                    )
                    .at(*location)
                })?;
                type_named(namespace, &name.name)
            }
            None => self
                .session
                .path
                .resolve(Kind::Type, |namespace| type_named(namespace, &name.name)),
        };
        let undefined = || {
            let brackets = if array_bounds.is_empty() { "" } else { "[]" };
            Error::new(
                sqlstate::UNDEFINED_OBJECT,
                format!("type \"{}{brackets}\" does not exist", name.text()),
            )
            .at(*location)
        };
        let t = found.ok_or_else(undefined)?;
        // LookupTypeNameExtended (parse_type.c): an array's dimensions say nothing of its type.
        let array = |oid: u32| match type_by_oid(oid).map(|t| t.array) {
            _ if array_bounds.is_empty() => Ok(oid),
            Some(array) if array != 0 => Ok(array),
            _ => Err(undefined()),
        };
        if typmods.is_empty() {
            return Ok((array(t.oid)?, -1, *location));
        }
        let mut modifiers = Vec::with_capacity(typmods.len());
        for m in typmods {
            match self.node(*m)? {
                Node::AConst {
                    val: Val::Integer(i),
                    ..
                } => modifiers.push(i64::from(*i)),
                _ => return Err(Error::unsupported("this type modifier").at(*location)),
            }
        }
        let quoted = format!("\"{}\"", t.name);
        let typmod = column_type(&quoted, &modifiers)
            .map_err(|e| {
                Error::new(sqlstate::INVALID_PARAMETER_VALUE, e.to_string()).at(*location)
            })?
            .typmod;
        Ok((array(t.oid)?, typmod, *location))
    }

    /// The functions and operators written so far (section 4): one with no body refuses here.
    fn body(&self, function: &'static Proc, location: i32) -> Result<(), Error> {
        if func::has_body(function) {
            return Ok(());
        }
        let args: Vec<String> = function.args.iter().map(|t| format_type(*t)).collect();
        Err(
            Error::unsupported(&format!("function {}({})", function.name, args.join(", ")))
                .at(location),
        )
    }

    /// `make_op` (parse_oper.c:705).
    pub(crate) fn make_op(
        &mut self,
        name: &Name,
        left: Option<ExprId>,
        right: ExprId,
        location: i32,
    ) -> Result<ExprId, Error> {
        let left_type = left.map(|l| self.type_of(l)).transpose()?;
        let right_type = self.type_of(right)?;
        let operator = resolve::operator(
            self.session.path,
            |schema| self.session.relations.namespace(schema),
            name,
            left_type,
            right_type,
        )
        .map_err(|e| e.at(location))?;
        self.operator(operator, left, right, location)
    }

    fn operator(
        &mut self,
        operator: &'static Operator,
        left: Option<ExprId>,
        right: ExprId,
        location: i32,
    ) -> Result<ExprId, Error> {
        let function = proc_by_oid(operator.code).ok_or_else(|| {
            Error::new(
                sqlstate::UNDEFINED_FUNCTION,
                format!("operator is only a shell: {}", operator.name),
            )
            .at(location)
        })?;
        self.body(function, location)?;
        let declared: Vec<u32> = left
            .map(|_| operator.left)
            .into_iter()
            .chain([operator.right])
            .collect();
        let args = self.arguments(left.into_iter().chain([right]).collect(), &declared)?;
        let kind = ExprKind::Op {
            operator: operator.oid,
            function,
            args,
        };
        self.exprs.push(kind, operator.result, -1, location)
    }

    /// Extract the raw argument `NodeId`s of a `RangeFunction` in FROM (e.g. `generate_series`),
    /// validating its structural shape before evaluating its arguments iteratively.
    pub(crate) fn function_table_args(&self, id: NodeId) -> Result<(NodeId, Vec<NodeId>), Error> {
        let refuse = || Error::unsupported("this function in FROM");
        let Node::RangeFunction {
            lateral: false,
            ordinality: false,
            is_rowsfrom: false,
            functions,
            coldeflist,
            ..
        } = self.tree.get(id)?
        else {
            return Err(refuse());
        };
        let [function] = functions.as_slice() else {
            return Err(refuse());
        };
        let Node::List(items) = self.tree.get(*function)? else {
            return Err(refuse());
        };
        let ([Some(call), None], true) = (items.as_slice(), coldeflist.is_empty()) else {
            return Err(refuse());
        };
        let Node::FuncCall(f) = self.tree.get(*call)? else {
            return Err(refuse());
        };
        if f.agg_star
            || f.agg_distinct
            || f.func_variadic
            || f.agg_within_group
            || f.over.is_some()
            || f.agg_filter.is_some()
            || !f.agg_order.is_empty()
        {
            return Err(refuse().at(f.location));
        }
        Ok((*call, f.args.clone()))
    }

    /// Finish `transformRangeFunction` once its arguments have been evaluated iteratively.
    pub(crate) fn finish_function_table(
        &mut self,
        id: NodeId,
        call_id: NodeId,
        args: Vec<ExprId>,
    ) -> Result<Table, Error> {
        let refuse = || Error::unsupported("this function in FROM");
        let Node::RangeFunction { alias, .. } = self.tree.get(id)? else {
            return Err(refuse());
        };
        let Node::FuncCall(f) = self.tree.get(call_id)? else {
            return Err(refuse());
        };
        let name = self.name(&f.funcname)?;
        let mut inputs = Vec::with_capacity(args.len());
        for arg in &args {
            inputs.push(self.type_of(*arg)?);
        }
        let call = resolve::function(
            self.session.path,
            |schema| self.session.relations.namespace(schema),
            &name,
            &inputs,
            false,
        )
        .map_err(|e| e.at(f.location))?;
        let Call::Function {
            function,
            args: declared,
            variadic: 0,
            defaults: 0,
        } = call
        else {
            return Err(refuse().at(f.location));
        };
        let steps = match function.src {
            "generate_series_int4" | "generate_series_int8" => 2,
            "generate_series_step_int4" | "generate_series_step_int8" => 3,
            _ => return Err(refuse().at(f.location)),
        };
        let args = self.arguments(args, &declared)?;
        let mut bounds = args.into_iter();
        let (Some(start), Some(stop)) = (bounds.next(), bounds.next()) else {
            return Err(refuse().at(f.location));
        };
        let step = bounds.next().filter(|_| steps == 3);
        let own = name.name.clone();
        let (refname, column) = match alias.map(|id| self.tree.get(id)).transpose()? {
            None => (own.clone(), own),
            Some(Node::Alias {
                aliasname,
                colnames,
            }) => match self.strings(colnames)?.as_slice() {
                [] => (aliasname.clone(), aliasname.clone()),
                [column] => (aliasname.clone(), column.clone()),
                _ => return Err(refuse().at(f.location)),
            },
            Some(_) => return Err(refuse().at(f.location)),
        };
        Ok(Table {
            oid: 0,
            refname,
            aliased: alias.is_some(),
            columns: vec![crate::Column {
                name: column,
                type_oid: function.result,
                typmod: -1,
                not_null: false,
            }],
            series: Some(Series {
                start,
                stop,
                step,
                location: f.location,
            }),
            outputs: None,
        })
    }

    /// `p_lateral_active` of the innermost query.
    pub(crate) fn lateral(&mut self, active: bool) {
        if let Some(scope) = self.scopes.last_mut() {
            scope.lateral = active;
        }
    }

    /// `make_fn_arguments` (parse_func.c:2012).
    fn arguments(&mut self, args: Vec<ExprId>, declared: &[u32]) -> Result<Vec<ExprId>, Error> {
        let mut coerced = Vec::with_capacity(args.len());
        for (arg, target) in args.into_iter().zip(declared.iter().copied()) {
            coerced.push(self.coerce_type(arg, Cast::implicit(target))?);
        }
        Ok(coerced)
    }

    /// `ParseFuncOrColumn` (parse_func.c:92) for a plain call of a function, of an aggregate or of a type's name.
    fn make_call(&mut self, name: &Name, args: Vec<ExprId>, call: Called) -> Result<ExprId, Error> {
        let Called {
            star,
            distinct,
            location,
        } = call;
        let mut inputs = Vec::with_capacity(args.len());
        for arg in &args {
            inputs.push(self.type_of(*arg)?);
        }
        let literal = match args.first() {
            Some(arg) => matches!(self.exprs.get(*arg)?.kind, ExprKind::Const(_)),
            None => false,
        };
        let call = resolve::function(
            self.session.path,
            |schema| self.session.relations.namespace(schema),
            name,
            &inputs,
            literal,
        )
        .map_err(|e| e.at(location))?;
        let wrong =
            |message: String| Err(Error::new(sqlstate::WRONG_OBJECT_TYPE, message).at(location));
        let aggregate = matches!(&call, Call::Function { function, .. } if function.kind == b'a');
        if star && !aggregate {
            let name = name.text();
            return wrong(format!(
                "{name}(*) specified, but {name} is not an aggregate function"
            ));
        }
        if distinct && !aggregate {
            return wrong(format!(
                "DISTINCT specified, but {} is not an aggregate function",
                name.text()
            ));
        }
        match call {
            Call::Coercion(target) => {
                let cast = Cast {
                    target,
                    typmod: -1,
                    context: Context::Explicit,
                    form: Form::ExplicitCall,
                    location,
                };
                self.coerce_type(single(&args)?, cast)
            }
            Call::Function {
                function,
                args: declared,
                variadic,
                defaults,
            } => {
                if function.kind == b'p' {
                    return wrong(format!("{} is a procedure", name.text()));
                }
                if aggregate {
                    let args = self.arguments(args, &declared)?;
                    if args.is_empty() && !star {
                        return wrong(format!(
                            "{}(*) must be used to call a parameterless aggregate function",
                            name.text()
                        ));
                    }
                    return self.aggregate(function, args, distinct, location);
                }
                self.body(function, location)?;
                if function.kind != b'f' || function.retset || variadic > 0 || defaults > 0 {
                    return Err(
                        Error::unsupported(&format!("the call of {}", name.text())).at(location)
                    );
                }
                let declared =
                    coerce::resolve_generics(&inputs, declared).map_err(|e| e.at(location))?;
                let args = self.arguments(args, &declared)?;
                let kind = ExprKind::Func {
                    function,
                    args,
                    form: Form::ExplicitCall,
                };
                self.exprs.push(kind, function.result, -1, location)
            }
        }
    }

    /// `transformAggregateCall` (parse_agg.c:113) and `check_agglevels_and_constraints` (:308).
    fn aggregate(
        &mut self,
        function: &'static Proc,
        args: Vec<ExprId>,
        distinct: bool,
        location: i32,
    ) -> Result<ExprId, Error> {
        // Walk `args` iteratively, descending into nested `SubLink` query roots to compute
        // `max_var_scope` and reject nested aggregates at or below this aggregate's owning level
        // (`check_agg_arguments`, REL_19_0 `parse_agg.c:470`).
        let last_scope = self.scopes.len().saturating_sub(1);
        let mut max_var_scope: Option<usize> = None;
        let mut max_active_agg: Option<(usize, i32)> = None;
        let mut stack: Vec<ExprId> = args.iter().copied().rev().collect();
        while let Some(id) = stack.pop() {
            let e = self.exprs.get(id)?;
            match &e.kind {
                ExprKind::Agg { .. } => {
                    if let Some(qid) = self.exprs.agg_owner(id)
                        && let Some(agg_scope) = self.scopes.iter().position(|s| s.query_id == qid)
                    {
                        max_active_agg = Some(match max_active_agg {
                            Some((cur_scope, cur_loc)) if cur_scope >= agg_scope => {
                                (cur_scope, cur_loc)
                            }
                            _ => (agg_scope, e.location),
                        });
                        continue;
                    }
                    stack.extend(self.exprs.below(id)?.into_iter().rev());
                }
                ExprKind::Var { table, .. } => {
                    if let Some(scope_idx) = self
                        .scopes
                        .iter()
                        .rposition(|s| s.visible.iter().any(|v| v.table == *table))
                    {
                        max_var_scope =
                            Some(max_var_scope.map_or(scope_idx, |cur| cur.max(scope_idx)));
                    }
                }
                ExprKind::Func {
                    function: func,
                    args: sub_args,
                    ..
                } if is_sublink_proc(func) => {
                    if let Some(&lhs) = sub_args.get(1) {
                        stack.push(lhs);
                    }
                    let idx = self.exprs.sublink_index_of(sub_args)?;
                    let sub_roots = self.exprs.subquery_roots(idx, &self.tables, &self.joins)?;
                    stack.extend(sub_roots.into_iter().rev());
                }
                _ => {
                    stack.extend(self.exprs.below(id)?.into_iter().rev());
                }
            }
        }
        let target_scope = max_var_scope.unwrap_or(last_scope);
        if let Some((agg_scope, agg_loc)) = max_active_agg
            && agg_scope >= target_scope
        {
            return Err(Error::new(
                sqlstate::GROUPING_ERROR,
                "aggregate function calls cannot be nested".to_owned(),
            )
            .at(agg_loc));
        }
        let lifted = target_scope < last_scope;
        let effective_place = if lifted {
            self.scopes
                .get(target_scope.saturating_add(1))
                .and_then(|s| s.place_in_parent)
                .unwrap_or(self.place)
        } else {
            self.place
        };
        let place = match effective_place {
            Place::Target | Place::OrderBy | Place::Having => None,
            Place::Where => Some("WHERE"),
            Place::JoinOn => Some("JOIN conditions"),
            Place::Function => Some("functions in FROM"),
            Place::GroupBy => Some("GROUP BY"),
            Place::Limit => Some("LIMIT"),
            Place::Update => Some("UPDATE"),
            Place::Values => Some("VALUES"),
            Place::InsertSelect => {
                return Err(Error::unsupported("an aggregate in an INSERT's SELECT").at(location));
            }
            Place::Subselect => {
                if !lifted {
                    return Err(
                        Error::unsupported("an aggregate in a subquery in FROM").at(location)
                    );
                }
                Some("FROM clause of their own query level")
            }
        };
        if let Some(place) = place {
            return Err(Error::new(
                sqlstate::GROUPING_ERROR,
                format!("aggregate functions are not allowed in {place}"),
            )
            .at(location));
        }
        if !engine_aggregate(function) {
            let args: Vec<String> = function.args.iter().map(|t| format_type(*t)).collect();
            return Err(Error::unsupported(&format!(
                "the aggregate {}({})",
                function.name,
                args.join(", ")
            ))
            .at(location));
        }
        let owner_query_id = if let Some(scope) = self.scopes.get_mut(target_scope) {
            scope.has_aggregates = true;
            scope.query_id
        } else {
            0
        };
        let kind = ExprKind::Agg {
            function,
            args,
            distinct,
        };
        let agg_id = self.exprs.push(kind, function.result, -1, location)?;
        self.exprs.agg_owners.push((agg_id, owner_query_id));
        Ok(agg_id)
    }

    /// `make_scalar_array_op` (parse_oper.c:779): `left op ANY (right)` where `use_or`, else `left op ALL
    /// (right)`, the operator resolved against the array's element type.
    fn scalar_array_op(
        &mut self,
        name: &Name,
        use_or: bool,
        left: ExprId,
        right: ExprId,
        location: i32,
    ) -> Result<ExprId, Error> {
        let left_type = self.type_of(left)?;
        let array_type = self.type_of(right)?;
        // An untyped literal on the right stays one, for the operator to resolve.
        let element = if array_type == type_oid::UNKNOWN {
            type_oid::UNKNOWN
        } else {
            match coerce::element_type(coerce::base_type(array_type)) {
                0 => {
                    return Err(Error::new(
                        sqlstate::WRONG_OBJECT_TYPE,
                        "op ANY/ALL (array) requires array on right side".to_owned(),
                    )
                    .at(location));
                }
                element => element,
            }
        };
        let operator = resolve::operator(
            self.session.path,
            |schema| self.session.relations.namespace(schema),
            name,
            Some(left_type),
            element,
        )
        .map_err(|e| e.at(location))?;
        let function = proc_by_oid(operator.code).ok_or_else(|| {
            Error::new(
                sqlstate::UNDEFINED_FUNCTION,
                format!("operator is only a shell: {}", operator.name),
            )
            .at(location)
        })?;
        if operator.result != type_oid::BOOL {
            return Err(Error::new(
                sqlstate::WRONG_OBJECT_TYPE,
                "op ANY/ALL (array) requires operator to yield boolean".to_owned(),
            )
            .at(location));
        }
        if function.retset {
            return Err(Error::new(
                sqlstate::WRONG_OBJECT_TYPE,
                "op ANY/ALL (array) requires operator not to return a set".to_owned(),
            )
            .at(location));
        }
        // The array of the operator's right type, where that type is no polymorphic one.
        let declared_array = if coerce::is_polymorphic(operator.right) {
            array_type
        } else {
            match type_by_oid(operator.right).map_or(0, |t| t.array) {
                0 => {
                    return Err(Error::new(
                        sqlstate::UNDEFINED_OBJECT,
                        format!(
                            "could not find array type for data type {}",
                            format_type(operator.right)
                        ),
                    )
                    .at(location));
                }
                array => array,
            }
        };
        self.body(function, location)?;
        let args = self.arguments(vec![left, right], &[operator.left, declared_array])?;
        let [left, right] = args.as_slice() else {
            return Err(Error::internal("op ANY/ALL has no two arguments"));
        };
        let kind = ExprKind::ScalarArrayOp {
            operator: operator.oid,
            function,
            use_or,
            left: *left,
            right: *right,
        };
        self.exprs.push(kind, type_oid::BOOL, -1, location)
    }

    /// `transformArrayExpr` (parse_expr.c) of one dimension: of `typed`'s array type and type modifier, each
    /// element cast to its element type; else of the array of the elements' common type. An element of
    /// an array type other than `int2vector` and `oidvector` makes 19's array multidimensional
    /// (`multidims`, REL_19_0 parse_expr.c:2077), which is refused: none is built here.
    fn array(
        &mut self,
        elements: Vec<ExprId>,
        typed: Option<(u32, i32)>,
        location: i32,
    ) -> Result<ExprId, Error> {
        for e in &elements {
            let input = self.exprs.get(*e)?.type_oid;
            if coerce::element_type(input) != 0
                && !matches!(input, type_oid::INT2VECTOR | type_oid::OIDVECTOR)
            {
                return Err(Error::unsupported("a multidimensional ARRAY").at(location));
            }
        }
        let (array, element, typmod) = match typed {
            Some((array, typmod)) => (
                array,
                coerce::element_type(coerce::base_type(array)),
                typmod,
            ),
            None => {
                let element = self.common_type(&elements, "ARRAY")?;
                match type_by_oid(element).map_or(0, |t| t.array) {
                    0 => {
                        return Err(Error::new(
                            sqlstate::UNDEFINED_OBJECT,
                            format!(
                                "could not find array type for data type {}",
                                format_type(element)
                            ),
                        )
                        .at(location));
                    }
                    array => (array, element, -1),
                }
            }
        };
        let mut coerced = Vec::with_capacity(elements.len());
        for e in elements {
            let (input, at) = {
                let made = self.exprs.get(e)?;
                (made.type_oid, made.location)
            };
            let made = if typed.is_some() {
                let cast = Cast {
                    target: element,
                    typmod,
                    context: Context::Explicit,
                    form: Form::ExplicitCast,
                    location: -1,
                };
                self.coerce_to_target(e, cast)?.ok_or_else(|| {
                    Error::new(
                        sqlstate::CANNOT_COERCE,
                        format!(
                            "cannot cast type {} to {}",
                            format_type(input),
                            format_type(element)
                        ),
                    )
                    .at(at)
                })?
            } else if input == element {
                e
            } else if coerce::can_coerce(&[input], &[element], Context::Implicit) {
                self.coerce_type(e, Cast::implicit(element))?
            } else {
                // coerce_to_common_type (parse_coerce.c).
                return Err(Error::new(
                    sqlstate::CANNOT_COERCE,
                    format!(
                        "ARRAY could not convert type {} to {}",
                        format_type(input),
                        format_type(element)
                    ),
                )
                .at(at));
            };
            coerced.push(made);
        }
        let kind = ExprKind::Array { elements: coerced };
        self.exprs.push(kind, array, typmod, location)
    }

    /// `coerce_to_common_type` (parse_coerce.c:1566) for ARRAY, CASE, COALESCE.
    fn coerce_to_common_type(
        &mut self,
        id: ExprId,
        target: u32,
        context: &str,
    ) -> Result<ExprId, Error> {
        let (input, at) = {
            let made = self.exprs.get(id)?;
            (made.type_oid, made.location)
        };
        if input == target {
            return Ok(id);
        }
        if coerce::can_coerce(&[input], &[target], Context::Implicit) {
            return self.coerce_type(id, Cast::implicit(target));
        }
        Err(Error::new(
            sqlstate::CANNOT_COERCE,
            format!(
                "{context} could not convert type {} to {}",
                format_type(input),
                format_type(target)
            ),
        )
        .at(at))
    }

    /// `select_common_typmod` (parse_coerce.c:1600): common typmod if every expression agrees.
    fn common_typmod(&self, exprs: &[ExprId], target: u32) -> Result<i32, Error> {
        let Some(&first) = exprs.first() else {
            return Ok(-1);
        };
        let first_expr = self.exprs.get(first)?;
        if first_expr.type_oid != target || first_expr.typmod < 0 {
            return Ok(-1);
        }
        let typmod = first_expr.typmod;
        for &id in exprs.iter().skip(1) {
            let e = self.exprs.get(id)?;
            if e.type_oid != target || e.typmod != typmod {
                return Ok(-1);
            }
        }
        Ok(typmod)
    }

    /// `transformCaseExpr` (REL_19_0 parse_expr.c:1645): searched and simple CASE expressions,
    /// packed as `[cond0, res0, cond1, res1, ..., default]` inside `ExprKind::Func(&CASE_PROC)`.
    fn make_case(
        &mut self,
        has_arg: bool,
        when_count: usize,
        has_default: bool,
        args: Vec<ExprId>,
        location: i32,
    ) -> Result<ExprId, Error> {
        let mut iter = args.into_iter();
        let arg = if has_arg {
            let mut a = iter
                .next()
                .ok_or_else(|| Error::internal("simple CASE arg is missing"))?;
            if self.type_of(a)? == type_oid::UNKNOWN {
                a = self.coerce_type(a, Cast::implicit(type_oid::TEXT))?;
            }
            Some(a)
        } else {
            None
        };
        let eq_name = Name {
            schema: None,
            name: "=".to_owned(),
        };
        let mut conds = Vec::with_capacity(when_count);
        let mut results = Vec::with_capacity(when_count.saturating_add(1));
        for _ in 0..when_count {
            let when_expr = iter
                .next()
                .ok_or_else(|| Error::internal("CASE WHEN expr is missing"))?;
            let result_expr = iter
                .next()
                .ok_or_else(|| Error::internal("CASE THEN expr is missing"))?;
            let cond = match arg {
                Some(a) => {
                    let at = self.exprs.get(when_expr)?.location;
                    let eq = self.make_op(&eq_name, Some(a), when_expr, at)?;
                    self.coerce_to_boolean(eq, "CASE/WHEN")?
                }
                None => self.coerce_to_boolean(when_expr, "CASE/WHEN")?,
            };
            conds.push(cond);
            results.push(result_expr);
        }
        let default = if has_default {
            iter.next()
                .ok_or_else(|| Error::internal("CASE ELSE expr is missing"))?
        } else {
            self.exprs
                .push(ExprKind::Const(None), type_oid::UNKNOWN, -1, location)?
        };
        // REL_19_0 parse_expr.c:1740 (`lcons(newc->defresult, resultexprs)`): ELSE is placed first
        // when determining the common type.
        let mut type_order = Vec::with_capacity(results.len().saturating_add(1));
        type_order.push(default);
        type_order.extend_from_slice(&results);
        let casetype = self.common_type(&type_order, "CASE")?;
        results.push(default);
        let mut coerced_results = Vec::with_capacity(results.len());
        for r in results {
            coerced_results.push(self.coerce_to_common_type(r, casetype, "CASE")?);
        }
        let typmod = self.common_typmod(&coerced_results, casetype)?;
        let mut packed = Vec::with_capacity(when_count.saturating_mul(2).saturating_add(1));
        let mut res_iter = coerced_results.into_iter();
        for cond in conds {
            packed.push(cond);
            packed.push(
                res_iter
                    .next()
                    .ok_or_else(|| Error::internal("CASE result missing"))?,
            );
        }
        packed.push(
            res_iter
                .next()
                .ok_or_else(|| Error::internal("CASE default missing"))?,
        );
        self.exprs.push(
            ExprKind::Func {
                function: &CASE_PROC,
                args: packed,
                form: Form::ExplicitCall,
            },
            casetype,
            typmod,
            location,
        )
    }

    /// `transformCoalesceExpr` (REL_19_0 parse_expr.c:1770).
    fn make_coalesce(&mut self, args: Vec<ExprId>, location: i32) -> Result<ExprId, Error> {
        let common = self.common_type(&args, "COALESCE")?;
        let mut coerced = Vec::with_capacity(args.len());
        for a in args {
            coerced.push(self.coerce_to_common_type(a, common, "COALESCE")?);
        }
        let typmod = self.common_typmod(&coerced, common)?;
        self.exprs.push(
            ExprKind::Func {
                function: &COALESCE_PROC,
                args: coerced,
                form: Form::ExplicitCall,
            },
            common,
            typmod,
            location,
        )
    }

    /// `transformAExprBetween` (REL_19_0 parse_expr.c:1295): expands BETWEEN / NOT BETWEEN /
    /// BETWEEN SYMMETRIC / NOT BETWEEN SYMMETRIC into comparison operators and BoolExpr.
    fn make_between(
        &mut self,
        kind: AExprKind,
        val: ExprId,
        lo: ExprId,
        hi: ExprId,
        location: i32,
    ) -> Result<ExprId, Error> {
        let op = |s: &str| Name {
            schema: None,
            name: s.to_owned(),
        };
        let (cmp_lo, cmp_hi, inner_op, outer_op) = match kind {
            AExprKind::Between => (">=", "<=", BoolOp::And, None),
            AExprKind::NotBetween => ("<", ">", BoolOp::Or, None),
            AExprKind::BetweenSym => (">=", "<=", BoolOp::And, Some(BoolOp::Or)),
            AExprKind::NotBetweenSym => ("<", ">", BoolOp::Or, Some(BoolOp::And)),
            _ => return Err(Error::internal("unexpected BETWEEN kind")),
        };
        let a = self.make_op(&op(cmp_lo), Some(val), lo, location)?;
        let a = self.coerce_to_boolean(a, "BETWEEN")?;
        let b = self.make_op(&op(cmp_hi), Some(val), hi, location)?;
        let b = self.coerce_to_boolean(b, "BETWEEN")?;
        let first = self.exprs.push(
            ExprKind::Bool {
                op: inner_op,
                args: vec![a, b],
            },
            type_oid::BOOL,
            -1,
            location,
        )?;
        let Some(outer) = outer_op else {
            return Ok(first);
        };
        let c = self.make_op(&op(cmp_lo), Some(val), hi, location)?;
        let c = self.coerce_to_boolean(c, "BETWEEN")?;
        let d = self.make_op(&op(cmp_hi), Some(val), lo, location)?;
        let d = self.coerce_to_boolean(d, "BETWEEN")?;
        let second = self.exprs.push(
            ExprKind::Bool {
                op: inner_op,
                args: vec![c, d],
            },
            type_oid::BOOL,
            -1,
            location,
        )?;
        self.exprs.push(
            ExprKind::Bool {
                op: outer,
                args: vec![first, second],
            },
            type_oid::BOOL,
            -1,
            location,
        )
    }

    /// `transformAExprIn` (REL_19_0 parse_expr.c:1126): partitions RHS into non-Var (`rnonvars`)
    /// and Var (`rvars`) items by current-query-level variable references (`contain_vars_of_level`
    /// at level 0, not constancy). When `rnonvars.len() > 1` and a common array type exists, builds
    /// `ScalarArrayOpExpr` FIRST (so all `rnonvars`, including uncorrelated scalar subqueries,
    /// evaluate before `rvars`), then combines with `rvars` in source order via `OR` (`IN`) /
    /// `AND` (`NOT IN`).
    fn make_in_list(
        &mut self,
        op_name: &Name,
        left: ExprId,
        rhs: &[ExprId],
        location: i32,
    ) -> Result<ExprId, Error> {
        let use_or = op_name.name != "<>";
        let constant = self.exprs.constant();
        let left_is_const = constant.get(left.index()) == Some(&true);
        let mut nonvar_indices = Vec::new();
        let mut var_indices = Vec::new();
        for (idx, &r) in rhs.iter().enumerate() {
            if self.has_current_level_var(r)? {
                var_indices.push(idx);
            } else {
                nonvar_indices.push(idx);
            }
        }
        let mut parts = Vec::with_capacity(rhs.len());
        let mut handled_nonvars = false;
        if nonvar_indices.len() > 1 {
            let mut all_types = Vec::with_capacity(nonvar_indices.len().saturating_add(1));
            all_types.push(self.type_of(left)?);
            for &idx in &nonvar_indices {
                let Some(&r) = rhs.get(idx) else {
                    return Err(Error::internal("IN list index out of range"));
                };
                all_types.push(self.type_of(r)?);
            }
            if let Some(common) = coerce::common_type(&all_types) {
                let left_type = self.type_of(left)?;
                let left_ok = left_type == common
                    || coerce::can_coerce(&[left_type], &[common], Context::Implicit);
                let rhs_ok = nonvar_indices.iter().all(|&idx| {
                    rhs.get(idx)
                        .and_then(|&r| self.type_of(r).ok())
                        .is_some_and(|t| {
                            t == common || coerce::can_coerce(&[t], &[common], Context::Implicit)
                        })
                });
                let arr_oid = type_by_oid(common).map_or(0, |t| t.array);
                if left_ok && rhs_ok && arr_oid != 0 {
                    let mut elems = Vec::with_capacity(nonvar_indices.len());
                    for &idx in &nonvar_indices {
                        let Some(&r) = rhs.get(idx) else {
                            return Err(Error::internal("IN list index out of range"));
                        };
                        elems.push(self.coerce_to_common_type(r, common, "IN")?);
                    }
                    let any_nonvar_nonconst = nonvar_indices.iter().any(|&idx| {
                        rhs.get(idx)
                            .is_some_and(|&r| constant.get(r.index()) != Some(&true))
                    });
                    let use_sao = left_is_const
                        || any_nonvar_nonconst
                        || (common != type_oid::BPCHAR
                            && self.can_use_scalar_array_in_left(left)?);
                    if use_sao {
                        let arr = self.exprs.push(
                            ExprKind::Array {
                                elements: elems.clone(),
                            },
                            arr_oid,
                            -1,
                            location,
                        )?;
                        let cmp_name = Name {
                            schema: op_name.schema.clone(),
                            name: op_name.name.clone(),
                        };
                        if let Ok(sao) =
                            self.scalar_array_op(&cmp_name, use_or, left, arr, location)
                        {
                            parts.push(sao);
                            handled_nonvars = true;
                        }
                    }
                    if !handled_nonvars {
                        let coerced_left = self.coerce_to_common_type(left, common, "IN")?;
                        for coerced_item in elems {
                            let cmp =
                                self.make_op(op_name, Some(coerced_left), coerced_item, location)?;
                            parts.push(self.coerce_to_boolean(cmp, "IN")?);
                        }
                        handled_nonvars = true;
                    }
                }
            }
        }
        if handled_nonvars {
            for idx in var_indices {
                let Some(&item) = rhs.get(idx) else {
                    return Err(Error::internal("IN list index out of range"));
                };
                let cmp = self.make_op(op_name, Some(left), item, location)?;
                parts.push(self.coerce_to_boolean(cmp, "IN")?);
            }
        } else {
            for &item in rhs {
                let cmp = self.make_op(op_name, Some(left), item, location)?;
                parts.push(self.coerce_to_boolean(cmp, "IN")?);
            }
        }
        if parts.len() == 1 {
            return parts
                .pop()
                .ok_or_else(|| Error::internal("IN list is empty"));
        }
        self.exprs.push(
            ExprKind::Bool {
                op: if use_or { BoolOp::Or } else { BoolOp::And },
                args: parts,
            },
            type_oid::BOOL,
            -1,
            location,
        )
    }

    /// `contain_vars_of_level(root, 0)` (REL_19_0 `var.c`): iterative check (zero recursion)
    /// whether `root` references any range-table variable belonging to the current query level,
    /// including through correlated subqueries.
    fn has_current_level_var(&self, root: ExprId) -> Result<bool, Error> {
        let Some(scope) = self.scopes.last() else {
            return Ok(false);
        };
        if scope.visible.is_empty() {
            return Ok(false);
        }
        let mut stack = vec![root];
        while let Some(id) = stack.pop() {
            let expr = self.exprs.get(id)?;
            match &expr.kind {
                ExprKind::Var { table, .. } => {
                    if scope.visible.iter().any(|v| v.table == *table) {
                        return Ok(true);
                    }
                }
                ExprKind::Func { function, args, .. } if is_sublink_proc(function) => {
                    if let Some(&lhs) = args.get(1) {
                        stack.push(lhs);
                    }
                    let idx = self.exprs.sublink_index_of(args)?;
                    stack.extend(self.exprs.subquery_roots(idx, &self.tables, &self.joins)?);
                }
                _ => stack.extend(self.exprs.below(id)?),
            }
        }
        Ok(false)
    }

    /// Whether `left` is a table column (or text/varchar relabel of one) of an engine-comparable
    /// type that `lower.rs::scalar_array_op` lowers directly to SQLite `IN`/`NOT IN`.
    fn can_use_scalar_array_in_left(&self, left: ExprId) -> Result<bool, Error> {
        let mut lhs = self.exprs.get(left)?;
        if let ExprKind::Relabel { arg, .. } = lhs.kind {
            let from = self.exprs.get(arg)?;
            if matches!(lhs.type_oid, type_oid::TEXT | type_oid::VARCHAR)
                && matches!(from.type_oid, type_oid::TEXT | type_oid::VARCHAR)
            {
                lhs = from;
            }
        }
        let ExprKind::Var { table, .. } = lhs.kind else {
            return Ok(false);
        };
        if self.tables.get(table).is_none_or(|t| t.outputs.is_some()) {
            return Ok(false);
        }
        Ok(matches!(
            coerce::base_type(lhs.type_oid),
            type_oid::BOOL
                | type_oid::INT4
                | type_oid::INT8
                | type_oid::OID
                | type_oid::REGCLASS
                | type_oid::TEXT
                | type_oid::VARCHAR
                | type_oid::NAME
                | type_oid::TIMESTAMP
        ))
    }

    /// `transformAExprNullIf` (REL_19_0 parse_expr.c:1080): `CASE WHEN a = b THEN NULL ELSE a END`.
    fn make_nullif(
        &mut self,
        op_name: &Name,
        left: ExprId,
        right: ExprId,
        location: i32,
    ) -> Result<ExprId, Error> {
        let eq = self.make_op(op_name, Some(left), right, location)?;
        let cond = self.coerce_to_boolean(eq, "NULLIF")?;
        let left_val = match &self.exprs.get(eq)?.kind {
            ExprKind::Op { args, .. } => *args
                .first()
                .ok_or_else(|| Error::internal("NULLIF operator has no left arg"))?,
            _ => left,
        };
        let res_type = self.type_of(left_val)?;
        let res_typmod = self.exprs.get(left_val)?.typmod;
        let null_val = self
            .exprs
            .push(ExprKind::Const(None), res_type, res_typmod, location)?;
        self.exprs.push(
            ExprKind::Func {
                function: &CASE_PROC,
                args: vec![cond, null_val, left_val],
                form: Form::ExplicitCall,
            },
            res_type,
            res_typmod,
            location,
        )
    }

    /// `transformAExprDistinct` (REL_19_0 parse_expr.c:1032).
    fn make_distinct_from(
        &mut self,
        op_name: &Name,
        not_distinct: bool,
        left: ExprId,
        right: ExprId,
        location: i32,
    ) -> Result<ExprId, Error> {
        let is_untyped_null = |id: ExprId| -> Result<bool, Error> {
            let e = self.exprs.get(id)?;
            Ok(e.type_oid == type_oid::UNKNOWN && matches!(e.kind, ExprKind::Const(None)))
        };
        if is_untyped_null(right)? {
            return self.exprs.push(
                ExprKind::NullTest {
                    arg: left,
                    not: !not_distinct,
                },
                type_oid::BOOL,
                -1,
                location,
            );
        }
        if is_untyped_null(left)? {
            return self.exprs.push(
                ExprKind::NullTest {
                    arg: right,
                    not: !not_distinct,
                },
                type_oid::BOOL,
                -1,
                location,
            );
        }
        let eq = self.make_op(op_name, Some(left), right, location)?;
        let eq = self.coerce_to_boolean(eq, "IS DISTINCT FROM")?;
        let l_null = self.exprs.push(
            ExprKind::NullTest {
                arg: left,
                not: false,
            },
            type_oid::BOOL,
            -1,
            location,
        )?;
        let r_null = self.exprs.push(
            ExprKind::NullTest {
                arg: right,
                not: false,
            },
            type_oid::BOOL,
            -1,
            location,
        )?;
        let both_null = self.exprs.push(
            ExprKind::Bool {
                op: BoolOp::And,
                args: vec![l_null, r_null],
            },
            type_oid::BOOL,
            -1,
            location,
        )?;
        let either_null = self.exprs.push(
            ExprKind::Bool {
                op: BoolOp::Or,
                args: vec![l_null, r_null],
            },
            type_oid::BOOL,
            -1,
            location,
        )?;
        let t = self.exprs.push(
            ExprKind::Const(Some(Value::Bool(true))),
            type_oid::BOOL,
            -1,
            location,
        )?;
        let f = self.exprs.push(
            ExprKind::Const(Some(Value::Bool(false))),
            type_oid::BOOL,
            -1,
            location,
        )?;
        let args = if not_distinct {
            vec![both_null, t, either_null, f, eq]
        } else {
            let neq = self.exprs.push(
                ExprKind::Bool {
                    op: BoolOp::Not,
                    args: vec![eq],
                },
                type_oid::BOOL,
                -1,
                location,
            )?;
            vec![both_null, f, either_null, t, neq]
        };
        self.exprs.push(
            ExprKind::Func {
                function: &CASE_PROC,
                args,
                form: Form::ExplicitCall,
            },
            type_oid::BOOL,
            -1,
            location,
        )
    }

    /// `transformBooleanTest` (REL_19_0 parse_expr.c:1602).
    fn make_boolean_test(
        &mut self,
        arg: ExprId,
        booltesttype: i32,
        location: i32,
    ) -> Result<ExprId, Error> {
        let construct = match booltesttype {
            0 => "IS TRUE",
            1 => "IS NOT TRUE",
            2 => "IS FALSE",
            3 => "IS NOT FALSE",
            4 => "IS UNKNOWN",
            5 => "IS NOT UNKNOWN",
            _ => return Err(Error::internal("unknown BooleanTest type")),
        };
        let b = self.coerce_to_boolean(arg, construct)?;
        if booltesttype == 4 || booltesttype == 5 {
            return self.exprs.push(
                ExprKind::NullTest {
                    arg: b,
                    not: booltesttype == 5,
                },
                type_oid::BOOL,
                -1,
                location,
            );
        }
        let cond = if booltesttype == 2 || booltesttype == 3 {
            self.exprs.push(
                ExprKind::Bool {
                    op: BoolOp::Not,
                    args: vec![b],
                },
                type_oid::BOOL,
                -1,
                location,
            )?
        } else {
            b
        };
        let (then_val, else_val) = if booltesttype == 0 || booltesttype == 2 {
            (true, false)
        } else {
            (false, true)
        };
        let t = self.exprs.push(
            ExprKind::Const(Some(Value::Bool(then_val))),
            type_oid::BOOL,
            -1,
            location,
        )?;
        let e = self.exprs.push(
            ExprKind::Const(Some(Value::Bool(else_val))),
            type_oid::BOOL,
            -1,
            location,
        )?;
        self.exprs.push(
            ExprKind::Func {
                function: &CASE_PROC,
                args: vec![cond, t, e],
                form: Form::ExplicitCall,
            },
            type_oid::BOOL,
            -1,
            location,
        )
    }

    /// `select_common_type` (parse_coerce.c:1336) of expressions, for the construct `context`.
    fn common_type(&self, exprs: &[ExprId], context: &str) -> Result<u32, Error> {
        let mut types = Vec::with_capacity(exprs.len());
        for e in exprs {
            types.push(self.type_of(*e)?);
        }
        if let Some(common) = coerce::common_type(&types) {
            return Ok(common);
        }
        // The categories differ: 19 names the first type, and the first of another category.
        let first = types
            .iter()
            .copied()
            .find(|t| *t != type_oid::UNKNOWN)
            .unwrap_or(type_oid::UNKNOWN);
        let category = coerce::type_category(coerce::base_type(first));
        for (at, t) in types.iter().enumerate() {
            if *t != type_oid::UNKNOWN && coerce::type_category(coerce::base_type(*t)) != category {
                let location = match exprs.get(at) {
                    Some(e) => self.exprs.get(*e)?.location,
                    None => -1,
                };
                return Err(Error::new(
                    sqlstate::DATATYPE_MISMATCH,
                    format!(
                        "{context} types {} and {} cannot be matched",
                        format_type(first),
                        format_type(*t)
                    ),
                )
                .at(location));
            }
        }
        Err(Error::internal(
            "the elements of an ARRAY have no common type",
        ))
    }

    /// `coerce_to_boolean` (parse_coerce.c:1163).
    pub fn coerce_to_boolean(&mut self, id: ExprId, construct: &str) -> Result<ExprId, Error> {
        let e = self.exprs.get(id)?;
        let (type_oid, location) = (e.type_oid, e.location);
        if type_oid == type_oid::BOOL {
            return Ok(id);
        }
        let cast = Cast::assignment(type_oid::BOOL, -1);
        self.coerce_to_target(id, cast)?.ok_or_else(|| {
            Error::new(
                sqlstate::DATATYPE_MISMATCH,
                format!(
                    "argument of {construct} must be type boolean, not type {}",
                    format_type(type_oid)
                ),
            )
            .at(location)
        })
    }

    /// `coerce_to_target_type` (parse_coerce.c:79): none when the cast isn't allowed here.
    pub fn coerce_to_target(&mut self, id: ExprId, cast: Cast) -> Result<Option<ExprId>, Error> {
        let input = self.type_of(id)?;
        if !coerce::can_coerce(&[input], &[cast.target], cast.context) {
            return Ok(None);
        }
        let result = self.coerce_type(id, cast)?;
        Ok(Some(self.coerce_typmod(result, cast)?))
    }

    /// `coerce_type` (parse_coerce.c:158), where `can_coerce` has allowed it.
    pub fn coerce_type(&mut self, id: ExprId, cast: Cast) -> Result<ExprId, Error> {
        let Cast {
            target,
            form,
            location,
            ..
        } = cast;
        let e = self.exprs.get(id)?;
        let input = e.type_oid;
        if input == target || target == type_oid::ANY {
            return Ok(id);
        }
        if coerce::is_polymorphic(target) {
            return Err(
                Error::unsupported(&format!("a value of type {}", format_type(target)))
                    .at(e.location),
            );
        }
        if input == type_oid::UNKNOWN {
            match &e.kind {
                ExprKind::Const(value) => {
                    let at = e.location;
                    let value = match value {
                        Some(Value::Unknown(text)) => {
                            Some(func::input(target, text, self.session).map_err(|e| e.at(at))?)
                        }
                        _ => None,
                    };
                    return self.exprs.push(ExprKind::Const(value), target, -1, at);
                }
                ExprKind::Param(number) => {
                    let number = *number;
                    return self.resolve_param(id, number, target, location);
                }
                _ => {}
            }
        }
        match coerce::pathway(target, input, cast.context) {
            Path::Relabel => {
                self.exprs
                    .push(ExprKind::Relabel { arg: id, form }, target, -1, location)
            }
            Path::None => Err(Error::internal(&format!(
                "failed to find conversion function from {} to {}",
                format_type(input),
                format_type(target)
            ))),
            path => self.coercion(id, path, cast),
        }
    }

    /// `build_coercion_expression` (parse_coerce.c:842).
    fn coercion(&mut self, id: ExprId, path: Path, cast: Cast) -> Result<ExprId, Error> {
        let Cast {
            target,
            typmod,
            context,
            form,
            location,
        } = cast;
        match path {
            Path::Func(oid) => {
                let function = proc_by_oid(oid)
                    .ok_or_else(|| Error::internal("a cast's function is missing"))?;
                self.body(function, location)?;
                let mut args = vec![id];
                // The target's type modifier and whether the cast is explicit, where the function
                // takes them.
                let mut length = -1;
                if function.args.len() >= 2 {
                    let modifier = Some(Value::Int4(typmod));
                    args.push(self.exprs.push(
                        ExprKind::Const(modifier),
                        type_oid::INT4,
                        -1,
                        -1,
                    )?);
                    length = typmod;
                }
                if function.args.len() == 3 {
                    let explicit = Some(Value::Bool(context == Context::Explicit));
                    args.push(self.exprs.push(
                        ExprKind::Const(explicit),
                        type_oid::BOOL,
                        -1,
                        -1,
                    )?);
                }
                let kind = ExprKind::Func {
                    function,
                    args,
                    form,
                };
                // exprTypmod of a length coercion (src/backend/nodes/nodeFuncs.c, exprIsLengthCoercion).
                self.exprs.push(kind, target, length, location)
            }
            Path::ViaIo => {
                let input = self.type_of(id)?;
                for function in [
                    type_by_oid(input).and_then(|t| proc_by_oid(t.output)),
                    type_by_oid(target).and_then(|t| proc_by_oid(t.input)),
                ]
                .into_iter()
                .flatten()
                {
                    self.body(function, location)?;
                }
                self.exprs
                    .push(ExprKind::ViaIo { arg: id, form }, target, -1, location)
            }
            _ => {
                Err(Error::unsupported(&format!("a cast to {}", format_type(target))).at(location))
            }
        }
    }

    /// `coerce_type_typmod` (parse_coerce.c:756).
    fn coerce_typmod(&mut self, id: ExprId, cast: Cast) -> Result<ExprId, Error> {
        let Cast {
            target,
            typmod,
            form,
            location,
            ..
        } = cast;
        let e = self.exprs.get(id)?;
        if e.typmod == typmod {
            return Ok(id);
        }
        let path = if typmod < 0 {
            Path::None
        } else {
            coerce::typmod_function(target)
        };
        match path {
            Path::None => self.exprs.push(
                ExprKind::Relabel { arg: id, form },
                target,
                typmod,
                location,
            ),
            path => self.coercion(id, path, cast),
        }
    }

    /// `variable_coerce_param_hook` (parse_param.c): the type a use gives an untyped parameter.
    fn resolve_param(
        &mut self,
        id: ExprId,
        number: i32,
        target: u32,
        location: i32,
    ) -> Result<ExprId, Error> {
        let at = self.exprs.get(id)?.location;
        let slot = usize::try_from(number)
            .ok()
            .and_then(|n| n.checked_sub(1))
            .and_then(|i| self.params.get_mut(i))
            .ok_or_else(|| Error::internal("a parameter is missing"))?;
        if *slot == type_oid::UNKNOWN {
            *slot = target;
        } else if *slot != target {
            return Err(Error::new(
                sqlstate::AMBIGUOUS_PARAMETER,
                format!("inconsistent types deduced for parameter ${number}"),
            )
            .at(at));
        }
        let param = self.exprs.get_mut(id)?;
        param.type_oid = target;
        if location >= 0 && (param.location < 0 || location < param.location) {
            param.location = location;
        }
        Ok(id)
    }
}

/// `errorMissingColumn` (parse_relation.c:3794).
fn no_column(table: Option<&str>, name: &str) -> Error {
    let message = match table {
        Some(table) => format!("column {table}.{name} does not exist"),
        None => format!("column \"{name}\" does not exist"),
    };
    Error::new(sqlstate::UNDEFINED_COLUMN, message)
}

fn ambiguous(name: &str) -> Error {
    Error::new(
        sqlstate::AMBIGUOUS_COLUMN,
        format!("column reference \"{name}\" is ambiguous"),
    )
}

/// An `ARRAY[...]` cast to an array type (`transformTypeCast`): its elements, the array type, its type
/// modifier, and where the `ARRAY` is.
struct ArrayCast {
    elements: Vec<NodeId>,
    target: u32,
    typmod: i32,
    location: i32,
}

/// What a call's syntax says beside its name and arguments: `f(*)`, `f(DISTINCT ...)`, and where it is.
#[derive(Debug, Clone, Copy)]
struct Called {
    star: bool,
    distinct: bool,
    location: i32,
}

/// Whether the engine computes an aggregate as 19 does, into a value of its result type that section 5
/// stores: `count`; `sum` of `int2` and `int4`, which is `int8` (`int2_sum` and `int4_sum`, REL_19_0
/// src/backend/utils/adt/numeric.c); `min` and `max` of the types whose values the engine stores as they
/// are and compares as 19 does. `avg`, and `sum` of `int8`, are `numeric`, which the engine stores no value
/// of, and `min` and `max` of `bpchar` keep a padding the engine strips.
fn engine_aggregate(function: &Proc) -> bool {
    match function.name {
        "count" => true,
        "sum" => {
            function.result == type_oid::INT8
                && matches!(function.args, [type_oid::INT2 | type_oid::INT4])
        }
        "min" | "max" => matches!(
            function.result,
            type_oid::INT4
                | type_oid::INT8
                | type_oid::TEXT
                | type_oid::OID
                | type_oid::TIMESTAMP
                | type_oid::TIMESTAMPTZ
        ),
        _ => false,
    }
}

/// Refuses an `ARRAY[...]` of `ARRAY[...]`s: a multidimensional array is built of none here.
fn one_dimension(tree: &Tree, elements: &[NodeId], location: i32) -> Result<(), Error> {
    for element in elements {
        if matches!(tree.get(*element)?, Node::AArrayExpr { .. }) {
            return Err(Error::unsupported("a multidimensional ARRAY").at(location));
        }
    }
    Ok(())
}

/// The one argument of a node that has one.
fn single(args: &[ExprId]) -> Result<ExprId, Error> {
    match args {
        [arg] => Ok(*arg),
        _ => Err(Error::internal("an expression has no argument")),
    }
}

/// `pg_strtoint64_safe` (src/backend/utils/adt/numutils.c) on a numeric literal as scan.l reads one:
/// digits with underscores between them, or 0x, 0o or 0b digits; none when it isn't an integer that
/// fits int8.
fn parse_int64_literal(text: &str) -> Option<i64> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let lower = digits.to_ascii_lowercase();
    let (radix, digits) = match lower.get(..2) {
        Some("0x") => (16, lower.get(2..)?),
        Some("0o") => (8, lower.get(2..)?),
        Some("0b") => (2, lower.get(2..)?),
        _ => (10, lower.as_str()),
    };
    let digits = digits.replace('_', "");
    let signed = if negative {
        format!("-{digits}")
    } else {
        digits
    };
    i64::from_str_radix(&signed, radix).ok()
}
