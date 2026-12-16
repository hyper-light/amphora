//! PostgreSQL 19's raw parse tree (parsenodes.h, primnodes.h, value.h) in an arena, and its text form
//! as the oracle prints it (`nodeToStringWithLocations`: outfuncs.c and the outfuncs.funcs.c that
//! gen_node_support.pl writes, fields in struct order). Children are arena indexes, so building,
//! printing and dropping a tree never recurse (CLAUDE.md section 11); the printer walks an explicit
//! stack. Only the nodes ported actions build are here (docs/design/postgres.md section 11's unit 6).

/// A node's place in its [`Tree`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeId(u32);

/// parsenodes.h's TransactionStmtKind, printed as its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionStmtKind {
    Begin = 0,
    Start = 1,
    Commit = 2,
    Rollback = 3,
}

/// LockClauseStrength (src/include/nodes/lockoptions.h), printed as its number; ordered as 19's
/// `Max` of two of them orders them (`applyLockingClause`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockStrength {
    ForKeyShare = 1,
    ForShare = 2,
    ForNoKeyUpdate = 3,
    ForUpdate = 4,
}

impl LockStrength {
    /// The clause as 19's messages name it (`LCS_asString`, src/backend/parser/analyze.c).
    pub const fn clause(self) -> &'static str {
        match self {
            Self::ForKeyShare => "FOR KEY SHARE",
            Self::ForShare => "FOR SHARE",
            Self::ForNoKeyUpdate => "FOR NO KEY UPDATE",
            Self::ForUpdate => "FOR UPDATE",
        }
    }
}

/// LockWaitPolicy (src/include/nodes/lockoptions.h), printed as its number: what a row another
/// transaction holds does to the statement that would lock it. Ordered as 19's `Max` of two of
/// them orders them: NOWAIT over SKIP LOCKED over waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockWait {
    /// Wait for the holder to end.
    Block = 0,
    /// SKIP LOCKED: pass the row by.
    Skip = 1,
    /// NOWAIT: refuse at once.
    Error = 2,
}

/// parsenodes.h's ReturningOptionKind, printed as its number: which row `RETURNING WITH (... AS
/// name)` names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReturningOptionKind {
    Old = 0,
    New = 1,
}

/// value.h's ValUnion as an A_Const holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Val {
    Integer(i32),
    /// A numeric literal's text (FCONST), printed as it is.
    Float(String),
    Boolean(bool),
    String(String),
}

/// One node of 19's raw parse tree. A `List *` field is a `Vec` (NIL is empty, printed `<>`); a
/// `char *` field is an `Option<String>` (NULL is `None`, printed `<>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Node {
    /// value.h's String.
    String(String),
    /// A List of nodes as an element of another list (`valuesLists`, RangeFunction's `functions`);
    /// its own elements may be NULL (`list_make2($1, NIL)`).
    List(Vec<Option<NodeId>>),
    RawStmt {
        stmt: Option<NodeId>,
        stmt_location: i32,
        stmt_len: i32,
    },
    TransactionStmt {
        kind: TransactionStmtKind,
        options: Vec<NodeId>,
        savepoint_name: Option<String>,
        gid: Option<String>,
        chain: bool,
        location: i32,
    },
    UpdateStmt {
        relation: Option<NodeId>,
        target_list: Vec<NodeId>,
        where_clause: Option<NodeId>,
        from_clause: Vec<NodeId>,
        returning_clause: Option<NodeId>,
        with_clause: Option<NodeId>,
    },
    DeleteStmt {
        relation: Option<NodeId>,
        using_clause: Vec<NodeId>,
        where_clause: Option<NodeId>,
        returning_clause: Option<NodeId>,
        with_clause: Option<NodeId>,
    },
    ReturningClause {
        options: Vec<NodeId>,
        exprs: Vec<NodeId>,
    },
    ReturningOption {
        option: ReturningOptionKind,
        value: String,
        location: i32,
    },
    /// primnodes.h's CurrentOfExpr as gram.y makes it: `cvarno` and `cursor_param` are 0 until
    /// analysis.
    CurrentOfExpr {
        cursor_name: String,
    },
    InsertStmt {
        relation: Option<NodeId>,
        cols: Vec<NodeId>,
        select_stmt: Option<NodeId>,
        on_conflict_clause: Option<NodeId>,
        returning_clause: Option<NodeId>,
        with_clause: Option<NodeId>,
        override_kind: i32,
    },
    SelectStmt(Box<SelectStmt>),
    RangeVar {
        catalogname: Option<String>,
        schemaname: Option<String>,
        relname: String,
        inh: bool,
        relpersistence: char,
        alias: Option<NodeId>,
        location: i32,
    },
    ResTarget {
        name: Option<String>,
        indirection: Vec<NodeId>,
        val: Option<NodeId>,
        location: i32,
    },
    /// An A_Expr of kind AEXPR_OP.
    AExprOp {
        name: Vec<NodeId>,
        lexpr: Option<NodeId>,
        rexpr: Option<NodeId>,
        location: i32,
    },
    /// An A_Expr of any other kind; `rexpr_list_start` and `rexpr_list_end` are the parentheses
    /// of an IN list, 0 (makeNode's) for every other kind.
    AExpr {
        kind: AExprKind,
        name: Vec<NodeId>,
        lexpr: Option<NodeId>,
        rexpr: Option<NodeId>,
        rexpr_list_start: i32,
        rexpr_list_end: i32,
        location: i32,
    },
    /// parsenodes.h's A_Star: `*` in a target list, a column reference or an indirection.
    AStar,
    WithClause {
        ctes: Vec<NodeId>,
        recursive: bool,
        location: i32,
    },
    /// parsenodes.h's WindowDef: `frame_options` holds the FRAMEOPTION_* bits.
    WindowDef {
        name: Option<String>,
        refname: Option<String>,
        partition_clause: Vec<NodeId>,
        order_clause: Vec<NodeId>,
        frame_options: i32,
        start_offset: Option<NodeId>,
        end_offset: Option<NodeId>,
        location: i32,
    },
    IndexStmt(Box<IndexStmt>),
    /// parsenodes.h's IndexElem; SortByDir and SortByNulls number their defaults 0.
    IndexElem {
        name: Option<String>,
        expr: Option<NodeId>,
        indexcolname: Option<String>,
        collation: Vec<NodeId>,
        opclass: Vec<NodeId>,
        opclassopts: Vec<NodeId>,
        ordering: i32,
        nulls_ordering: i32,
        location: i32,
    },
    /// parsenodes.h's OnConflictClause: OnConflictAction numbers ONCONFLICT_NOTHING 1 and
    /// ONCONFLICT_UPDATE 2; `lockStrength` is LCS_NONE, 0, for both.
    OnConflictClause {
        action: i32,
        infer: Option<NodeId>,
        target_list: Vec<NodeId>,
        where_clause: Option<NodeId>,
        location: i32,
    },
    InferClause {
        index_elems: Vec<NodeId>,
        where_clause: Option<NodeId>,
        conname: Option<String>,
        location: i32,
    },
    /// parsenodes.h's CommonTableExpr as gram.y makes it without SEARCH or CYCLE: CTEMaterialize
    /// numbers Default 0, Always 1 and Never 2; the fields past `location` are analysis's.
    CommonTableExpr {
        ctename: String,
        aliascolnames: Vec<NodeId>,
        ctematerialized: i32,
        ctequery: Option<NodeId>,
        location: i32,
    },
    /// primnodes.h's BooleanTest; BoolTestType numbers IS_TRUE 0 to IS_NOT_UNKNOWN 5.
    BooleanTest {
        arg: Option<NodeId>,
        booltesttype: i32,
        location: i32,
    },
    /// primnodes.h's CaseExpr as gram.y makes it: `casetype` and `casecollid` are 0 until analysis.
    CaseExpr {
        arg: Option<NodeId>,
        args: Vec<NodeId>,
        defresult: Option<NodeId>,
        location: i32,
    },
    CaseWhen {
        expr: Option<NodeId>,
        result: Option<NodeId>,
        location: i32,
    },
    /// primnodes.h's CoalesceExpr: its type and collation are 0 until analysis.
    CoalesceExpr {
        args: Vec<NodeId>,
        location: i32,
    },
    /// primnodes.h's MinMaxExpr: MinMaxOp numbers IS_GREATEST 0 and IS_LEAST 1; its type and
    /// collations are 0 until analysis.
    MinMaxExpr {
        op: i32,
        args: Vec<NodeId>,
        location: i32,
    },
    /// primnodes.h's RowExpr as gram.y makes it: `row_typeid` 0 and `colnames` NIL until analysis;
    /// CoercionForm numbers ROW(...)'s COERCE_EXPLICIT_CALL 0 and (a, b)'s COERCE_IMPLICIT_CAST 2.
    RowExpr {
        args: Vec<NodeId>,
        row_format: i32,
        location: i32,
    },
    /// parsenodes.h's A_ArrayExpr: `list_start` and `list_end` are its brackets.
    AArrayExpr {
        elements: Vec<NodeId>,
        list_start: i32,
        list_end: i32,
        location: i32,
    },
    /// primnodes.h's SubLink as gram.y makes it: SubLinkType numbers EXISTS_SUBLINK 0, ALL_SUBLINK
    /// 1, ANY_SUBLINK 2, EXPR_SUBLINK 4 and ARRAY_SUBLINK 6; `subLinkId` is 0 until analysis.
    SubLink {
        sub_link_type: i32,
        testexpr: Option<NodeId>,
        oper_name: Vec<NodeId>,
        subselect: Option<NodeId>,
        location: i32,
    },
    ColumnRef {
        fields: Vec<NodeId>,
        location: i32,
    },
    AConst {
        val: Val,
        location: i32,
    },
    /// PG 19's `A_Const` with `isnull = true` (`makeNullAConst`). Kept distinct from `AConst` so
    /// downstream callers matching `Val` exhaustively keep working unchanged.
    NullConst {
        location: i32,
    },
    ParamRef {
        number: i32,
        location: i32,
    },
    SqlValueFunction {
        op: i32,
        typmod: i32,
        location: i32,
    },
    Alias {
        aliasname: String,
        colnames: Vec<NodeId>,
    },
    RangeFunction {
        lateral: bool,
        ordinality: bool,
        is_rowsfrom: bool,
        functions: Vec<NodeId>,
        alias: Option<NodeId>,
        coldeflist: Vec<NodeId>,
    },
    FuncCall(Box<FuncCall>),
    JoinExpr {
        jointype: i32,
        is_natural: bool,
        larg: Option<NodeId>,
        rarg: Option<NodeId>,
        using_clause: Vec<NodeId>,
        join_using_alias: Option<NodeId>,
        quals: Option<NodeId>,
        alias: Option<NodeId>,
        rtindex: i32,
    },
    RangeSubselect {
        lateral: bool,
        subquery: Option<NodeId>,
        alias: Option<NodeId>,
    },
    /// primnodes.h's BoolExpr as the grammar makes it.
    BoolExpr {
        boolop: BoolOp,
        args: Vec<NodeId>,
        location: i32,
    },
    NullTest {
        arg: Option<NodeId>,
        nulltesttype: i32,
        argisrow: bool,
        location: i32,
    },
    SortBy {
        node: Option<NodeId>,
        sortby_dir: i32,
        sortby_nulls: i32,
        use_op: Vec<NodeId>,
        location: i32,
    },
    /// A FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE or FOR KEY SHARE clause.
    LockingClause {
        locked_rels: Vec<NodeId>,
        strength: LockStrength,
        wait_policy: LockWait,
    },
    /// value.h's Integer.
    Integer(i32),
    /// value.h's Float: a numeric literal's text, printed as it is (`_outFloat`).
    Float(String),
    DropStmt {
        objects: Vec<NodeId>,
        remove_type: i32,
        behavior: i32,
        missing_ok: bool,
        concurrent: bool,
    },
    TruncateStmt {
        relations: Vec<NodeId>,
        restart_seqs: bool,
        behavior: i32,
    },
    CreateStmt(Box<CreateStmt>),
    ColumnDef(Box<ColumnDef>),
    TypeName {
        names: Vec<NodeId>,
        type_oid: u32,
        setof: bool,
        pct_type: bool,
        typmods: Vec<NodeId>,
        typemod: i32,
        array_bounds: Vec<NodeId>,
        location: i32,
    },
    Constraint(Box<Constraint>),
    DefElem {
        defnamespace: Option<String>,
        defname: String,
        arg: Option<NodeId>,
        defaction: i32,
        location: i32,
    },
    VacuumStmt {
        options: Vec<NodeId>,
        rels: Vec<NodeId>,
        is_vacuumcmd: bool,
    },
    VacuumRelation {
        relation: Option<NodeId>,
        oid: u32,
        va_cols: Vec<NodeId>,
    },
    AlterTableStmt {
        relation: Option<NodeId>,
        cmds: Vec<NodeId>,
        objtype: i32,
        missing_ok: bool,
    },
    AlterTableCmd {
        subtype: i32,
        name: Option<String>,
        num: i32,
        newowner: Option<NodeId>,
        def: Option<NodeId>,
        behavior: i32,
        missing_ok: bool,
        recurse: bool,
    },
    CopyStmt {
        relation: Option<NodeId>,
        query: Option<NodeId>,
        attlist: Vec<NodeId>,
        is_from: bool,
        is_program: bool,
        filename: Option<String>,
        options: Vec<NodeId>,
        where_clause: Option<NodeId>,
    },
    VariableSetStmt {
        kind: i32,
        name: Option<String>,
        args: Vec<NodeId>,
        jumble_args: bool,
        is_local: bool,
        location: i32,
    },
    VariableShowStmt {
        name: Option<String>,
    },
    /// parsenodes.h's PartitionSpec; its PartitionStrategy is a char, printed as its number.
    PartitionSpec {
        strategy: char,
        part_params: Vec<NodeId>,
        location: i32,
    },
    PartitionElem {
        name: Option<String>,
        expr: Option<NodeId>,
        collation: Vec<NodeId>,
        opclass: Vec<NodeId>,
        location: i32,
    },
    TypeCast {
        arg: Option<NodeId>,
        type_name: Option<NodeId>,
        location: i32,
    },
    /// parsenodes.h's CreatedbStmt (`CREATE DATABASE dbname [WITH] options`).
    CreatedbStmt {
        dbname: String,
        options: Vec<NodeId>,
    },
    /// parsenodes.h's DropdbStmt (`DROP DATABASE [IF EXISTS] dbname [[WITH] (options)]`).
    DropdbStmt {
        dbname: String,
        missing_ok: bool,
        options: Vec<NodeId>,
    },
}

/// parsenodes.h's A_Expr_Kind past AEXPR_OP, each as _outA_Expr names it before the operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AExprKind {
    OpAny,
    OpAll,
    Distinct,
    NotDistinct,
    NullIf,
    In,
    Like,
    ILike,
    Between,
    NotBetween,
    BetweenSym,
    NotBetweenSym,
}

impl AExprKind {
    /// What _outA_Expr writes between `A_EXPR` and ` :name`.
    const fn label(self) -> &'static str {
        match self {
            Self::OpAny => "{A_EXPR ANY :name ",
            Self::OpAll => "{A_EXPR ALL :name ",
            Self::Distinct => "{A_EXPR DISTINCT :name ",
            Self::NotDistinct => "{A_EXPR NOT_DISTINCT :name ",
            Self::NullIf => "{A_EXPR NULLIF :name ",
            Self::In => "{A_EXPR IN :name ",
            Self::Like => "{A_EXPR LIKE :name ",
            Self::ILike => "{A_EXPR ILIKE :name ",
            Self::Between => "{A_EXPR BETWEEN :name ",
            Self::NotBetween => "{A_EXPR NOT_BETWEEN :name ",
            Self::BetweenSym => "{A_EXPR BETWEEN_SYM :name ",
            Self::NotBetweenSym => "{A_EXPR NOT_BETWEEN_SYM :name ",
        }
    }
}

/// primnodes.h's BoolExprType, printed by name as _outBoolExpr prints it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoolOp {
    And,
    Or,
    Not,
}

/// parsenodes.h's FuncCall, fields in struct order; `default()` is makeNode's zeroed node, whose
/// `funcformat` 0 is COERCE_EXPLICIT_CALL and `ignore_nulls` 0 NO_NULLTREATMENT.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FuncCall {
    pub funcname: Vec<NodeId>,
    pub args: Vec<NodeId>,
    pub agg_order: Vec<NodeId>,
    pub agg_filter: Option<NodeId>,
    pub over: Option<NodeId>,
    pub ignore_nulls: i32,
    pub agg_within_group: bool,
    pub agg_star: bool,
    pub agg_distinct: bool,
    pub func_variadic: bool,
    pub funcformat: i32,
    pub location: i32,
}

/// parsenodes.h's SelectStmt, fields in struct order; `default()` is makeNode's zeroed node.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SelectStmt {
    pub distinct_clause: Vec<NodeId>,
    pub into_clause: Option<NodeId>,
    pub target_list: Vec<NodeId>,
    pub from_clause: Vec<NodeId>,
    pub where_clause: Option<NodeId>,
    pub group_clause: Vec<NodeId>,
    pub group_distinct: bool,
    pub having_clause: Option<NodeId>,
    pub window_clause: Vec<NodeId>,
    pub values_lists: Vec<NodeId>,
    pub sort_clause: Vec<NodeId>,
    pub limit_offset: Option<NodeId>,
    pub limit_count: Option<NodeId>,
    pub limit_option: i32,
    pub locking_clause: Vec<NodeId>,
    pub with_clause: Option<NodeId>,
    pub op: i32,
    pub all: bool,
    pub larg: Option<NodeId>,
    pub rarg: Option<NodeId>,
}

/// parsenodes.h's IndexStmt as gram.y's CREATE INDEX makes it, fields in struct order; the OIDs,
/// relfilenumber and subtransaction ids are 0 and the constraint flags false until utility code
/// fills them, so only what the grammar sets is here.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct IndexStmt {
    pub idxname: Option<String>,
    pub relation: Option<NodeId>,
    pub access_method: Option<String>,
    pub table_space: Option<String>,
    pub index_params: Vec<NodeId>,
    pub index_including_params: Vec<NodeId>,
    pub options: Vec<NodeId>,
    pub where_clause: Option<NodeId>,
    pub unique: bool,
    pub nulls_not_distinct: bool,
    pub concurrent: bool,
    pub if_not_exists: bool,
}

/// parsenodes.h's CreateStmt, fields in struct order; `default()` is makeNode's zeroed node.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CreateStmt {
    pub relation: Option<NodeId>,
    pub table_elts: Vec<NodeId>,
    pub inh_relations: Vec<NodeId>,
    pub partbound: Option<NodeId>,
    pub partspec: Option<NodeId>,
    pub of_typename: Option<NodeId>,
    pub constraints: Vec<NodeId>,
    pub nnconstraints: Vec<NodeId>,
    pub options: Vec<NodeId>,
    pub oncommit: i32,
    pub tablespacename: Option<String>,
    pub access_method: Option<String>,
    pub if_not_exists: bool,
}

/// parsenodes.h's ColumnDef, fields in struct order; `default()` is makeNode's zeroed node, whose
/// `'\0'` chars print `<>`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ColumnDef {
    pub colname: Option<String>,
    pub type_name: Option<NodeId>,
    pub compression: Option<String>,
    pub inhcount: i32,
    pub is_local: bool,
    pub is_not_null: bool,
    pub is_from_type: bool,
    pub storage: char,
    pub storage_name: Option<String>,
    pub raw_default: Option<NodeId>,
    pub cooked_default: Option<NodeId>,
    pub identity: char,
    pub identity_sequence: Option<NodeId>,
    pub generated: char,
    pub coll_clause: Option<NodeId>,
    pub coll_oid: u32,
    pub constraints: Vec<NodeId>,
    pub fdwoptions: Vec<NodeId>,
    pub location: i32,
}

/// parsenodes.h's Constraint, fields in struct order; `default()` is makeNode's zeroed node.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Constraint {
    pub contype: i32,
    pub conname: Option<String>,
    pub deferrable: bool,
    pub initdeferred: bool,
    pub is_enforced: bool,
    pub skip_validation: bool,
    pub initially_valid: bool,
    pub is_no_inherit: bool,
    pub raw_expr: Option<NodeId>,
    pub cooked_expr: Option<String>,
    pub generated_when: char,
    pub generated_kind: char,
    pub nulls_not_distinct: bool,
    pub keys: Vec<NodeId>,
    pub without_overlaps: bool,
    pub including: Vec<NodeId>,
    pub exclusions: Vec<NodeId>,
    pub options: Vec<NodeId>,
    pub indexname: Option<String>,
    pub indexspace: Option<String>,
    pub reset_default_tblspc: bool,
    pub access_method: Option<String>,
    pub where_clause: Option<NodeId>,
    pub pktable: Option<NodeId>,
    pub fk_attrs: Vec<NodeId>,
    pub pk_attrs: Vec<NodeId>,
    pub fk_with_period: bool,
    pub pk_with_period: bool,
    pub fk_matchtype: char,
    pub fk_upd_action: char,
    pub fk_del_action: char,
    pub fk_del_set_cols: Vec<NodeId>,
    pub old_conpfeqop: Vec<NodeId>,
    pub old_pktable_oid: u32,
    pub location: i32,
}

/// A tree's arena: a node index that isn't in it, or an arena past `u32` nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TreeFault;

/// The nodes one query string's parse built.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Tree {
    nodes: Vec<Node>,
}

/// One piece of a node's text form, in the order outfuncs.c writes it.
enum Piece<'t> {
    Text(&'static str),
    /// A value's text written as it is (`_outFloat`).
    Raw(&'t str),
    Int(i64),
    /// outToken: `<>` for NULL, `""` for empty, read.c's special characters backslashed.
    Token(Option<&'t str>),
    /// outChar: `<>` for `'\0'`, else the character as outToken writes it.
    Char(char),
    /// outNode on a node pointer: `<>` for NULL.
    Node(Option<NodeId>),
    /// outNode on a List field: `<>` for NIL.
    List(&'t [NodeId]),
    /// outNode on a List whose elements may be NULL.
    Items(&'t [Option<NodeId>]),
}

impl Tree {
    /// The bytes its nodes take, less what the strings in them are.
    pub fn bytes(&self) -> usize {
        self.nodes
            .capacity()
            .saturating_mul(std::mem::size_of::<Node>())
    }

    pub fn push(&mut self, node: Node) -> Result<NodeId, TreeFault> {
        let id = u32::try_from(self.nodes.len()).map_err(|_| TreeFault)?;
        self.nodes.push(node);
        Ok(NodeId(id))
    }

    pub fn get(&self, id: NodeId) -> Result<&Node, TreeFault> {
        usize::try_from(id.0)
            .ok()
            .and_then(|i| self.nodes.get(i))
            .ok_or(TreeFault)
    }

    pub fn get_mut(&mut self, id: NodeId) -> Result<&mut Node, TreeFault> {
        usize::try_from(id.0)
            .ok()
            .and_then(|i| self.nodes.get_mut(i))
            .ok_or(TreeFault)
    }

    /// `nodeToStringWithLocations` of a List of nodes (raw_parser's answer): `<>` when NIL.
    pub fn to_text(&self, list: &[NodeId]) -> Result<String, TreeFault> {
        let mut out = String::new();
        let mut stack = vec![Piece::List(list)];
        while let Some(piece) = stack.pop() {
            match piece {
                Piece::Text(s) => out.push_str(s),
                Piece::Raw(s) => out.push_str(s),
                Piece::Int(n) => out.push_str(&n.to_string()),
                Piece::Token(s) => token(&mut out, s),
                Piece::Char('\0') => out.push_str("<>"),
                Piece::Char(c) => token(&mut out, Some(c.encode_utf8(&mut [0; 4]))),
                Piece::Node(None) => out.push_str("<>"),
                Piece::Node(Some(id)) => {
                    let mut pieces = Vec::new();
                    self.pieces(self.get(id)?, &mut pieces);
                    stack.extend(pieces.into_iter().rev());
                }
                Piece::List([]) | Piece::Items([]) => out.push_str("<>"),
                Piece::Items(items) => {
                    stack.push(Piece::Text(")"));
                    for (i, &item) in items.iter().enumerate().rev() {
                        stack.push(Piece::Node(item));
                        if i > 0 {
                            stack.push(Piece::Text(" "));
                        }
                    }
                    stack.push(Piece::Text("("));
                }
                Piece::List(items) => {
                    stack.push(Piece::Text(")"));
                    for (i, &item) in items.iter().enumerate().rev() {
                        stack.push(Piece::Node(Some(item)));
                        if i > 0 {
                            stack.push(Piece::Text(" "));
                        }
                    }
                    stack.push(Piece::Text("("));
                }
            }
        }
        Ok(out)
    }

    /// A node's pieces, field by field as outfuncs writes them (WRITE_*_FIELD: ` :name value`).
    fn pieces<'t>(&'t self, node: &'t Node, p: &mut Vec<Piece<'t>>) {
        use Piece::{Char, Int, Items, List, Node as N, Raw, Text, Token};
        let truth = |b: bool| if b { "true" } else { "false" };
        let location = |p: &mut Vec<Piece<'t>>, name: &'static str, at: i32| {
            p.push(Text(name));
            p.push(Int(i64::from(at)));
        };
        match node {
            Node::String(s) => {
                p.push(Text("\""));
                if !s.is_empty() {
                    p.push(Token(Some(s)));
                }
                p.push(Text("\""));
            }
            Node::List(items) => p.push(Items(items)),
            Node::RawStmt {
                stmt,
                stmt_location,
                stmt_len,
            } => {
                p.extend([Text("{RAWSTMT :stmt "), N(*stmt)]);
                location(p, " :stmt_location ", *stmt_location);
                location(p, " :stmt_len ", *stmt_len);
                p.push(Text("}"));
            }
            Node::TransactionStmt {
                kind,
                options,
                savepoint_name,
                gid,
                chain,
                location: at,
            } => {
                p.extend([
                    Text("{TRANSACTIONSTMT :kind "),
                    Int(*kind as i64),
                    Text(" :options "),
                    List(options),
                    Text(" :savepoint_name "),
                    Token(savepoint_name.as_deref()),
                    Text(" :gid "),
                    Token(gid.as_deref()),
                    Text(if *chain {
                        " :chain true"
                    } else {
                        " :chain false"
                    }),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::UpdateStmt {
                relation,
                target_list,
                where_clause,
                from_clause,
                returning_clause,
                with_clause,
            } => p.extend([
                Text("{UPDATESTMT :relation "),
                N(*relation),
                Text(" :targetList "),
                List(target_list),
                Text(" :whereClause "),
                N(*where_clause),
                Text(" :fromClause "),
                List(from_clause),
                Text(" :returningClause "),
                N(*returning_clause),
                Text(" :withClause "),
                N(*with_clause),
                Text("}"),
            ]),
            Node::DeleteStmt {
                relation,
                using_clause,
                where_clause,
                returning_clause,
                with_clause,
            } => p.extend([
                Text("{DELETESTMT :relation "),
                N(*relation),
                Text(" :usingClause "),
                List(using_clause),
                Text(" :whereClause "),
                N(*where_clause),
                Text(" :returningClause "),
                N(*returning_clause),
                Text(" :withClause "),
                N(*with_clause),
                Text("}"),
            ]),
            Node::ReturningClause { options, exprs } => p.extend([
                Text("{RETURNINGCLAUSE :options "),
                List(options),
                Text(" :exprs "),
                List(exprs),
                Text("}"),
            ]),
            Node::ReturningOption {
                option,
                value,
                location: at,
            } => {
                p.extend([
                    Text("{RETURNINGOPTION :option "),
                    Int(*option as i64),
                    Text(" :value "),
                    Token(Some(value)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::CurrentOfExpr { cursor_name } => p.extend([
                Text("{CURRENTOFEXPR :cvarno 0 :cursor_name "),
                Token(Some(cursor_name)),
                Text(" :cursor_param 0}"),
            ]),
            Node::InsertStmt {
                relation,
                cols,
                select_stmt,
                on_conflict_clause,
                returning_clause,
                with_clause,
                override_kind,
            } => p.extend([
                Text("{INSERTSTMT :relation "),
                N(*relation),
                Text(" :cols "),
                List(cols),
                Text(" :selectStmt "),
                N(*select_stmt),
                Text(" :onConflictClause "),
                N(*on_conflict_clause),
                Text(" :returningClause "),
                N(*returning_clause),
                Text(" :withClause "),
                N(*with_clause),
                Text(" :override "),
                Int(i64::from(*override_kind)),
                Text("}"),
            ]),
            Node::SelectStmt(n) => {
                p.extend([
                    Text("{SELECTSTMT :distinctClause "),
                    List(&n.distinct_clause),
                    Text(" :intoClause "),
                    N(n.into_clause),
                    Text(" :targetList "),
                    List(&n.target_list),
                    Text(" :fromClause "),
                    List(&n.from_clause),
                    Text(" :whereClause "),
                    N(n.where_clause),
                    Text(" :groupClause "),
                    List(&n.group_clause),
                    Text(" :groupDistinct "),
                    Text(truth(n.group_distinct)),
                    Text(" :havingClause "),
                    N(n.having_clause),
                    Text(" :windowClause "),
                    List(&n.window_clause),
                    Text(" :valuesLists "),
                    List(&n.values_lists),
                    Text(" :sortClause "),
                    List(&n.sort_clause),
                    Text(" :limitOffset "),
                    N(n.limit_offset),
                    Text(" :limitCount "),
                    N(n.limit_count),
                    Text(" :limitOption "),
                    Int(i64::from(n.limit_option)),
                    Text(" :lockingClause "),
                    List(&n.locking_clause),
                    Text(" :withClause "),
                    N(n.with_clause),
                    Text(" :op "),
                    Int(i64::from(n.op)),
                    Text(" :all "),
                    Text(truth(n.all)),
                    Text(" :larg "),
                    N(n.larg),
                    Text(" :rarg "),
                    N(n.rarg),
                    Text("}"),
                ]);
            }
            Node::RangeVar {
                catalogname,
                schemaname,
                relname,
                inh,
                relpersistence,
                alias,
                location: at,
            } => {
                p.extend([
                    Text("{RANGEVAR :catalogname "),
                    Token(catalogname.as_deref()),
                    Text(" :schemaname "),
                    Token(schemaname.as_deref()),
                    Text(" :relname "),
                    Token(Some(relname)),
                    Text(if *inh { " :inh true" } else { " :inh false" }),
                    Text(" :relpersistence "),
                    Char(*relpersistence),
                    Text(" :alias "),
                    N(*alias),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::ResTarget {
                name,
                indirection,
                val,
                location: at,
            } => {
                p.extend([
                    Text("{RESTARGET :name "),
                    Token(name.as_deref()),
                    Text(" :indirection "),
                    List(indirection),
                    Text(" :val "),
                    N(*val),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::AExprOp {
                name,
                lexpr,
                rexpr,
                location: at,
            } => {
                p.extend([
                    Text("{A_EXPR :name "),
                    List(name),
                    Text(" :lexpr "),
                    N(*lexpr),
                    Text(" :rexpr "),
                    N(*rexpr),
                    Text(" :rexpr_list_start 0 :rexpr_list_end 0"),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::AExpr {
                kind,
                name,
                lexpr,
                rexpr,
                rexpr_list_start,
                rexpr_list_end,
                location: at,
            } => {
                p.extend([
                    Text(kind.label()),
                    List(name),
                    Text(" :lexpr "),
                    N(*lexpr),
                    Text(" :rexpr "),
                    N(*rexpr),
                ]);
                location(p, " :rexpr_list_start ", *rexpr_list_start);
                location(p, " :rexpr_list_end ", *rexpr_list_end);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::AStar => p.push(Text("{A_STAR}")),
            Node::WithClause {
                ctes,
                recursive,
                location: at,
            } => {
                p.extend([
                    Text("{WITHCLAUSE :ctes "),
                    List(ctes),
                    Text(" :recursive "),
                    Text(truth(*recursive)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::WindowDef {
                name,
                refname,
                partition_clause,
                order_clause,
                frame_options,
                start_offset,
                end_offset,
                location: at,
            } => {
                p.extend([
                    Text("{WINDOWDEF :name "),
                    Token(name.as_deref()),
                    Text(" :refname "),
                    Token(refname.as_deref()),
                    Text(" :partitionClause "),
                    List(partition_clause),
                    Text(" :orderClause "),
                    List(order_clause),
                    Text(" :frameOptions "),
                    Int(i64::from(*frame_options)),
                    Text(" :startOffset "),
                    N(*start_offset),
                    Text(" :endOffset "),
                    N(*end_offset),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::IndexStmt(n) => p.extend([
                Text("{INDEXSTMT :idxname "),
                Token(n.idxname.as_deref()),
                Text(" :relation "),
                N(n.relation),
                Text(" :accessMethod "),
                Token(n.access_method.as_deref()),
                Text(" :tableSpace "),
                Token(n.table_space.as_deref()),
                Text(" :indexParams "),
                List(&n.index_params),
                Text(" :indexIncludingParams "),
                List(&n.index_including_params),
                Text(" :options "),
                List(&n.options),
                Text(" :whereClause "),
                N(n.where_clause),
                Text(
                    " :excludeOpNames <> :idxcomment <> :indexOid 0 :oldNumber 0 :oldCreateSubid 0 \
                     :oldFirstRelfilelocatorSubid 0 :unique ",
                ),
                Text(truth(n.unique)),
                Text(" :nulls_not_distinct "),
                Text(truth(n.nulls_not_distinct)),
                Text(
                    " :primary false :isconstraint false :iswithoutoverlaps false :deferrable false \
                     :initdeferred false :transformed false :concurrent ",
                ),
                Text(truth(n.concurrent)),
                Text(" :if_not_exists "),
                Text(truth(n.if_not_exists)),
                Text(" :reset_default_tblspc false}"),
            ]),
            Node::IndexElem {
                name,
                expr,
                indexcolname,
                collation,
                opclass,
                opclassopts,
                ordering,
                nulls_ordering,
                location: at,
            } => {
                p.extend([
                    Text("{INDEXELEM :name "),
                    Token(name.as_deref()),
                    Text(" :expr "),
                    N(*expr),
                    Text(" :indexcolname "),
                    Token(indexcolname.as_deref()),
                    Text(" :collation "),
                    List(collation),
                    Text(" :opclass "),
                    List(opclass),
                    Text(" :opclassopts "),
                    List(opclassopts),
                    Text(" :ordering "),
                    Int(i64::from(*ordering)),
                    Text(" :nulls_ordering "),
                    Int(i64::from(*nulls_ordering)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::OnConflictClause {
                action,
                infer,
                target_list,
                where_clause,
                location: at,
            } => {
                p.extend([
                    Text("{ONCONFLICTCLAUSE :action "),
                    Int(i64::from(*action)),
                    Text(" :infer "),
                    N(*infer),
                    Text(" :lockStrength 0 :targetList "),
                    List(target_list),
                    Text(" :whereClause "),
                    N(*where_clause),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::InferClause {
                index_elems,
                where_clause,
                conname,
                location: at,
            } => {
                p.extend([
                    Text("{INFERCLAUSE :indexElems "),
                    List(index_elems),
                    Text(" :whereClause "),
                    N(*where_clause),
                    Text(" :conname "),
                    Token(conname.as_deref()),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::CommonTableExpr {
                ctename,
                aliascolnames,
                ctematerialized,
                ctequery,
                location: at,
            } => {
                p.extend([
                    Text("{COMMONTABLEEXPR :ctename "),
                    Token(Some(ctename)),
                    Text(" :aliascolnames "),
                    List(aliascolnames),
                    Text(" :ctematerialized "),
                    Int(i64::from(*ctematerialized)),
                    Text(" :ctequery "),
                    N(*ctequery),
                    Text(" :search_clause <> :cycle_clause <>"),
                ]);
                location(p, " :location ", *at);
                p.push(Text(
                    " :cterecursive false :cterefcount 0 :ctecolnames <> :ctecoltypes <> \
                     :ctecoltypmods <> :ctecolcollations <>}",
                ));
            }
            Node::BooleanTest {
                arg,
                booltesttype,
                location: at,
            } => {
                p.extend([
                    Text("{BOOLEANTEST :arg "),
                    N(*arg),
                    Text(" :booltesttype "),
                    Int(i64::from(*booltesttype)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::CaseExpr {
                arg,
                args,
                defresult,
                location: at,
            } => {
                p.extend([
                    Text("{CASEEXPR :casetype 0 :casecollid 0 :arg "),
                    N(*arg),
                    Text(" :args "),
                    List(args),
                    Text(" :defresult "),
                    N(*defresult),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::CaseWhen {
                expr,
                result,
                location: at,
            } => {
                p.extend([
                    Text("{CASEWHEN :expr "),
                    N(*expr),
                    Text(" :result "),
                    N(*result),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::CoalesceExpr { args, location: at } => {
                p.extend([
                    Text("{COALESCEEXPR :coalescetype 0 :coalescecollid 0 :args "),
                    List(args),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::MinMaxExpr {
                op,
                args,
                location: at,
            } => {
                p.extend([
                    Text("{MINMAXEXPR :minmaxtype 0 :minmaxcollid 0 :inputcollid 0 :op "),
                    Int(i64::from(*op)),
                    Text(" :args "),
                    List(args),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::RowExpr {
                args,
                row_format,
                location: at,
            } => {
                p.extend([
                    Text("{ROWEXPR :args "),
                    List(args),
                    Text(" :row_typeid 0 :row_format "),
                    Int(i64::from(*row_format)),
                    Text(" :colnames <>"),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::AArrayExpr {
                elements,
                list_start,
                list_end,
                location: at,
            } => {
                p.extend([Text("{A_ARRAYEXPR :elements "), List(elements)]);
                location(p, " :list_start ", *list_start);
                location(p, " :list_end ", *list_end);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::SubLink {
                sub_link_type,
                testexpr,
                oper_name,
                subselect,
                location: at,
            } => {
                p.extend([
                    Text("{SUBLINK :subLinkType "),
                    Int(i64::from(*sub_link_type)),
                    Text(" :subLinkId 0 :testexpr "),
                    N(*testexpr),
                    Text(" :operName "),
                    List(oper_name),
                    Text(" :subselect "),
                    N(*subselect),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::ColumnRef {
                fields,
                location: at,
            } => {
                p.extend([Text("{COLUMNREF :fields "), List(fields)]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::AConst { val, location: at } => {
                p.push(Text("{A_CONST :val "));
                match val {
                    Val::Integer(n) => p.push(Int(i64::from(*n))),
                    Val::Float(s) => p.push(Raw(s)),
                    Val::Boolean(b) => p.push(Text(truth(*b))),
                    Val::String(s) => {
                        p.push(Text("\""));
                        if !s.is_empty() {
                            p.push(Token(Some(s)));
                        }
                        p.push(Text("\""));
                    }
                }
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::NullConst { location: at } => {
                p.push(Text("{A_CONST NULL"));
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::ParamRef {
                number,
                location: at,
            } => {
                p.extend([Text("{PARAMREF :number "), Int(i64::from(*number))]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::SqlValueFunction {
                op,
                typmod,
                location: at,
            } => {
                p.extend([
                    Text("{SQLVALUEFUNCTION :op "),
                    Int(i64::from(*op)),
                    Text(" :type 0 :typmod "),
                    Int(i64::from(*typmod)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::Alias {
                aliasname,
                colnames,
            } => p.extend([
                Text("{ALIAS :aliasname "),
                Token(Some(aliasname)),
                Text(" :colnames "),
                List(colnames),
                Text("}"),
            ]),
            Node::RangeFunction {
                lateral,
                ordinality,
                is_rowsfrom,
                functions,
                alias,
                coldeflist,
            } => p.extend([
                Text("{RANGEFUNCTION :lateral "),
                Text(truth(*lateral)),
                Text(" :ordinality "),
                Text(truth(*ordinality)),
                Text(" :is_rowsfrom "),
                Text(truth(*is_rowsfrom)),
                Text(" :functions "),
                List(functions),
                Text(" :alias "),
                N(*alias),
                Text(" :coldeflist "),
                List(coldeflist),
                Text("}"),
            ]),
            Node::JoinExpr {
                jointype,
                is_natural,
                larg,
                rarg,
                using_clause,
                join_using_alias,
                quals,
                alias,
                rtindex,
            } => p.extend([
                Text("{JOINEXPR :jointype "),
                Int(i64::from(*jointype)),
                Text(" :isNatural "),
                Text(truth(*is_natural)),
                Text(" :larg "),
                N(*larg),
                Text(" :rarg "),
                N(*rarg),
                Text(" :usingClause "),
                List(using_clause),
                Text(" :join_using_alias "),
                N(*join_using_alias),
                Text(" :quals "),
                N(*quals),
                Text(" :alias "),
                N(*alias),
                Text(" :rtindex "),
                Int(i64::from(*rtindex)),
                Text("}"),
            ]),
            Node::RangeSubselect {
                lateral,
                subquery,
                alias,
            } => p.extend([
                Text("{RANGESUBSELECT :lateral "),
                Text(truth(*lateral)),
                Text(" :subquery "),
                N(*subquery),
                Text(" :alias "),
                N(*alias),
                Text("}"),
            ]),
            Node::BoolExpr {
                boolop,
                args,
                location: at,
            } => {
                p.extend([
                    Text(match boolop {
                        BoolOp::And => "{BOOLEXPR :boolop and :args ",
                        BoolOp::Or => "{BOOLEXPR :boolop or :args ",
                        BoolOp::Not => "{BOOLEXPR :boolop not :args ",
                    }),
                    List(args),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::NullTest {
                arg,
                nulltesttype,
                argisrow,
                location: at,
            } => {
                p.extend([
                    Text("{NULLTEST :arg "),
                    N(*arg),
                    Text(" :nulltesttype "),
                    Int(i64::from(*nulltesttype)),
                    Text(" :argisrow "),
                    Text(truth(*argisrow)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::SortBy {
                node,
                sortby_dir,
                sortby_nulls,
                use_op,
                location: at,
            } => {
                p.extend([
                    Text("{SORTBY :node "),
                    N(*node),
                    Text(" :sortby_dir "),
                    Int(i64::from(*sortby_dir)),
                    Text(" :sortby_nulls "),
                    Int(i64::from(*sortby_nulls)),
                    Text(" :useOp "),
                    List(use_op),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::LockingClause {
                locked_rels,
                strength,
                wait_policy,
            } => {
                p.extend([
                    Text("{LOCKINGCLAUSE :lockedRels "),
                    List(locked_rels),
                    Text(" :strength "),
                    Int(*strength as i64),
                    Text(" :waitPolicy "),
                    Int(*wait_policy as i64),
                    Text("}"),
                ]);
            }
            Node::FuncCall(n) => {
                p.extend([
                    Text("{FUNCCALL :funcname "),
                    List(&n.funcname),
                    Text(" :args "),
                    List(&n.args),
                    Text(" :agg_order "),
                    List(&n.agg_order),
                    Text(" :agg_filter "),
                    N(n.agg_filter),
                    Text(" :over "),
                    N(n.over),
                    Text(" :ignore_nulls "),
                    Int(i64::from(n.ignore_nulls)),
                    Text(" :agg_within_group "),
                    Text(truth(n.agg_within_group)),
                    Text(" :agg_star "),
                    Text(truth(n.agg_star)),
                    Text(" :agg_distinct "),
                    Text(truth(n.agg_distinct)),
                    Text(" :func_variadic "),
                    Text(truth(n.func_variadic)),
                    Text(" :funcformat "),
                    Int(i64::from(n.funcformat)),
                ]);
                location(p, " :location ", n.location);
                p.push(Text("}"));
            }
            Node::Integer(n) => p.push(Int(i64::from(*n))),
            Node::Float(s) => p.push(Raw(s)),
            Node::DropStmt {
                objects,
                remove_type,
                behavior,
                missing_ok,
                concurrent,
            } => p.extend([
                Text("{DROPSTMT :objects "),
                List(objects),
                Text(" :removeType "),
                Int(i64::from(*remove_type)),
                Text(" :behavior "),
                Int(i64::from(*behavior)),
                Text(" :missing_ok "),
                Text(truth(*missing_ok)),
                Text(" :concurrent "),
                Text(truth(*concurrent)),
                Text("}"),
            ]),
            Node::TruncateStmt {
                relations,
                restart_seqs,
                behavior,
            } => p.extend([
                Text("{TRUNCATESTMT :relations "),
                List(relations),
                Text(" :restart_seqs "),
                Text(truth(*restart_seqs)),
                Text(" :behavior "),
                Int(i64::from(*behavior)),
                Text("}"),
            ]),
            Node::CreateStmt(n) => p.extend([
                Text("{CREATESTMT :relation "),
                N(n.relation),
                Text(" :tableElts "),
                List(&n.table_elts),
                Text(" :inhRelations "),
                List(&n.inh_relations),
                Text(" :partbound "),
                N(n.partbound),
                Text(" :partspec "),
                N(n.partspec),
                Text(" :ofTypename "),
                N(n.of_typename),
                Text(" :constraints "),
                List(&n.constraints),
                Text(" :nnconstraints "),
                List(&n.nnconstraints),
                Text(" :options "),
                List(&n.options),
                Text(" :oncommit "),
                Int(i64::from(n.oncommit)),
                Text(" :tablespacename "),
                Token(n.tablespacename.as_deref()),
                Text(" :accessMethod "),
                Token(n.access_method.as_deref()),
                Text(" :if_not_exists "),
                Text(truth(n.if_not_exists)),
                Text("}"),
            ]),
            Node::ColumnDef(n) => {
                p.extend([
                    Text("{COLUMNDEF :colname "),
                    Token(n.colname.as_deref()),
                    Text(" :typeName "),
                    N(n.type_name),
                    Text(" :compression "),
                    Token(n.compression.as_deref()),
                    Text(" :inhcount "),
                    Int(i64::from(n.inhcount)),
                    Text(" :is_local "),
                    Text(truth(n.is_local)),
                    Text(" :is_not_null "),
                    Text(truth(n.is_not_null)),
                    Text(" :is_from_type "),
                    Text(truth(n.is_from_type)),
                    Text(" :storage "),
                    Char(n.storage),
                    Text(" :storage_name "),
                    Token(n.storage_name.as_deref()),
                    Text(" :raw_default "),
                    N(n.raw_default),
                    Text(" :cooked_default "),
                    N(n.cooked_default),
                    Text(" :identity "),
                    Char(n.identity),
                    Text(" :identitySequence "),
                    N(n.identity_sequence),
                    Text(" :generated "),
                    Char(n.generated),
                    Text(" :collClause "),
                    N(n.coll_clause),
                    Text(" :collOid "),
                    Int(i64::from(n.coll_oid)),
                    Text(" :constraints "),
                    List(&n.constraints),
                    Text(" :fdwoptions "),
                    List(&n.fdwoptions),
                ]);
                location(p, " :location ", n.location);
                p.push(Text("}"));
            }
            Node::TypeName {
                names,
                type_oid,
                setof,
                pct_type,
                typmods,
                typemod,
                array_bounds,
                location: at,
            } => {
                p.extend([
                    Text("{TYPENAME :names "),
                    List(names),
                    Text(" :typeOid "),
                    Int(i64::from(*type_oid)),
                    Text(" :setof "),
                    Text(truth(*setof)),
                    Text(" :pct_type "),
                    Text(truth(*pct_type)),
                    Text(" :typmods "),
                    List(typmods),
                    Text(" :typemod "),
                    Int(i64::from(*typemod)),
                    Text(" :arrayBounds "),
                    List(array_bounds),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::Constraint(n) => {
                p.extend([
                    Text("{CONSTRAINT :contype "),
                    Int(i64::from(n.contype)),
                    Text(" :conname "),
                    Token(n.conname.as_deref()),
                    Text(" :deferrable "),
                    Text(truth(n.deferrable)),
                    Text(" :initdeferred "),
                    Text(truth(n.initdeferred)),
                    Text(" :is_enforced "),
                    Text(truth(n.is_enforced)),
                    Text(" :skip_validation "),
                    Text(truth(n.skip_validation)),
                    Text(" :initially_valid "),
                    Text(truth(n.initially_valid)),
                    Text(" :is_no_inherit "),
                    Text(truth(n.is_no_inherit)),
                    Text(" :raw_expr "),
                    N(n.raw_expr),
                    Text(" :cooked_expr "),
                    Token(n.cooked_expr.as_deref()),
                    Text(" :generated_when "),
                    Char(n.generated_when),
                    Text(" :generated_kind "),
                    Char(n.generated_kind),
                    Text(" :nulls_not_distinct "),
                    Text(truth(n.nulls_not_distinct)),
                    Text(" :keys "),
                    List(&n.keys),
                    Text(" :without_overlaps "),
                    Text(truth(n.without_overlaps)),
                    Text(" :including "),
                    List(&n.including),
                    Text(" :exclusions "),
                    List(&n.exclusions),
                    Text(" :options "),
                    List(&n.options),
                    Text(" :indexname "),
                    Token(n.indexname.as_deref()),
                    Text(" :indexspace "),
                    Token(n.indexspace.as_deref()),
                    Text(" :reset_default_tblspc "),
                    Text(truth(n.reset_default_tblspc)),
                    Text(" :access_method "),
                    Token(n.access_method.as_deref()),
                    Text(" :where_clause "),
                    N(n.where_clause),
                    Text(" :pktable "),
                    N(n.pktable),
                    Text(" :fk_attrs "),
                    List(&n.fk_attrs),
                    Text(" :pk_attrs "),
                    List(&n.pk_attrs),
                    Text(" :fk_with_period "),
                    Text(truth(n.fk_with_period)),
                    Text(" :pk_with_period "),
                    Text(truth(n.pk_with_period)),
                    Text(" :fk_matchtype "),
                    Char(n.fk_matchtype),
                    Text(" :fk_upd_action "),
                    Char(n.fk_upd_action),
                    Text(" :fk_del_action "),
                    Char(n.fk_del_action),
                    Text(" :fk_del_set_cols "),
                    List(&n.fk_del_set_cols),
                    Text(" :old_conpfeqop "),
                    List(&n.old_conpfeqop),
                    Text(" :old_pktable_oid "),
                    Int(i64::from(n.old_pktable_oid)),
                ]);
                location(p, " :location ", n.location);
                p.push(Text("}"));
            }
            Node::DefElem {
                defnamespace,
                defname,
                arg,
                defaction,
                location: at,
            } => {
                p.extend([
                    Text("{DEFELEM :defnamespace "),
                    Token(defnamespace.as_deref()),
                    Text(" :defname "),
                    Token(Some(defname)),
                    Text(" :arg "),
                    N(*arg),
                    Text(" :defaction "),
                    Int(i64::from(*defaction)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::VacuumStmt {
                options,
                rels,
                is_vacuumcmd,
            } => p.extend([
                Text("{VACUUMSTMT :options "),
                List(options),
                Text(" :rels "),
                List(rels),
                Text(" :is_vacuumcmd "),
                Text(truth(*is_vacuumcmd)),
                Text("}"),
            ]),
            Node::VacuumRelation {
                relation,
                oid,
                va_cols,
            } => p.extend([
                Text("{VACUUMRELATION :relation "),
                N(*relation),
                Text(" :oid "),
                Int(i64::from(*oid)),
                Text(" :va_cols "),
                List(va_cols),
                Text("}"),
            ]),
            Node::AlterTableStmt {
                relation,
                cmds,
                objtype,
                missing_ok,
            } => p.extend([
                Text("{ALTERTABLESTMT :relation "),
                N(*relation),
                Text(" :cmds "),
                List(cmds),
                Text(" :objtype "),
                Int(i64::from(*objtype)),
                Text(" :missing_ok "),
                Text(truth(*missing_ok)),
                Text("}"),
            ]),
            Node::AlterTableCmd {
                subtype,
                name,
                num,
                newowner,
                def,
                behavior,
                missing_ok,
                recurse,
            } => p.extend([
                Text("{ALTERTABLECMD :subtype "),
                Int(i64::from(*subtype)),
                Text(" :name "),
                Token(name.as_deref()),
                Text(" :num "),
                Int(i64::from(*num)),
                Text(" :newowner "),
                N(*newowner),
                Text(" :def "),
                N(*def),
                Text(" :behavior "),
                Int(i64::from(*behavior)),
                Text(" :missing_ok "),
                Text(truth(*missing_ok)),
                Text(" :recurse "),
                Text(truth(*recurse)),
                Text("}"),
            ]),
            Node::CopyStmt {
                relation,
                query,
                attlist,
                is_from,
                is_program,
                filename,
                options,
                where_clause,
            } => p.extend([
                Text("{COPYSTMT :relation "),
                N(*relation),
                Text(" :query "),
                N(*query),
                Text(" :attlist "),
                List(attlist),
                Text(" :is_from "),
                Text(truth(*is_from)),
                Text(" :is_program "),
                Text(truth(*is_program)),
                Text(" :filename "),
                Token(filename.as_deref()),
                Text(" :options "),
                List(options),
                Text(" :whereClause "),
                N(*where_clause),
                Text("}"),
            ]),
            Node::VariableSetStmt {
                kind,
                name,
                args,
                jumble_args,
                is_local,
                location: at,
            } => {
                p.extend([
                    Text("{VARIABLESETSTMT :kind "),
                    Int(i64::from(*kind)),
                    Text(" :name "),
                    Token(name.as_deref()),
                    Text(" :args "),
                    List(args),
                    Text(" :jumble_args "),
                    Text(truth(*jumble_args)),
                    Text(" :is_local "),
                    Text(truth(*is_local)),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::VariableShowStmt { name } => p.extend([
                Text("{VARIABLESHOWSTMT :name "),
                Token(name.as_deref()),
                Text("}"),
            ]),
            Node::PartitionSpec {
                strategy,
                part_params,
                location: at,
            } => {
                p.extend([
                    Text("{PARTITIONSPEC :strategy "),
                    Int(i64::from(u32::from(*strategy))),
                    Text(" :partParams "),
                    List(part_params),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::PartitionElem {
                name,
                expr,
                collation,
                opclass,
                location: at,
            } => {
                p.extend([
                    Text("{PARTITIONELEM :name "),
                    Token(name.as_deref()),
                    Text(" :expr "),
                    N(*expr),
                    Text(" :collation "),
                    List(collation),
                    Text(" :opclass "),
                    List(opclass),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::TypeCast {
                arg,
                type_name,
                location: at,
            } => {
                p.extend([
                    Text("{TYPECAST :arg "),
                    N(*arg),
                    Text(" :typeName "),
                    N(*type_name),
                ]);
                location(p, " :location ", *at);
                p.push(Text("}"));
            }
            Node::CreatedbStmt { dbname, options } => p.extend([
                Text("{CREATEDBSTMT :dbname "),
                Token(Some(dbname.as_str())),
                Text(" :options "),
                List(options),
                Text("}"),
            ]),
            Node::DropdbStmt {
                dbname,
                missing_ok,
                options,
            } => p.extend([
                Text("{DROPDBSTMT :dbname "),
                Token(Some(dbname.as_str())),
                Text(" :missing_ok "),
                Text(truth(*missing_ok)),
                Text(" :options "),
                List(options),
                Text("}"),
            ]),
        }
    }
}

/// outfuncs.c's outToken.
fn token(out: &mut String, s: Option<&str>) {
    let Some(s) = s else {
        out.push_str("<>");
        return;
    };
    let mut chars = s.chars();
    let (first, second) = (chars.next(), chars.next());
    match first {
        None => {
            out.push_str("\"\"");
            return;
        }
        Some('<' | '"') => out.push('\\'),
        Some(c) if c.is_ascii_digit() => out.push('\\'),
        Some('+' | '-') if second.is_some_and(|c| c.is_ascii_digit() || c == '.') => out.push('\\'),
        Some(_) => {}
    }
    for c in s.chars() {
        if matches!(c, ' ' | '\n' | '\t' | '(' | ')' | '{' | '}' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
}

#[cfg(test)]
mod tests {
    use super::{Node, NodeId, TransactionStmtKind, Tree};

    fn string(t: &mut Tree, s: &str) -> NodeId {
        t.push(Node::String(s.into())).unwrap()
    }

    /// T-PG.6.2: BEGIN's tree prints as the oracle printed it for `BEGIN` (lane PG6's capture).
    #[test]
    fn t_pg_6_2_begin_prints_as_19_prints_it() {
        let mut t = Tree::default();
        let stmt = t
            .push(Node::TransactionStmt {
                kind: TransactionStmtKind::Begin,
                options: vec![],
                savepoint_name: None,
                gid: None,
                chain: false,
                location: -1,
            })
            .unwrap();
        let raw = t
            .push(Node::RawStmt {
                stmt: Some(stmt),
                stmt_location: 0,
                stmt_len: 0,
            })
            .unwrap();
        assert_eq!(
            t.to_text(&[raw]).unwrap(),
            "({RAWSTMT :stmt {TRANSACTIONSTMT :kind 0 :options <> :savepoint_name <> :gid <> :chain false :location -1} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(t.to_text(&[]).unwrap(), "<>");
    }

    /// T-PG.6.2: outToken backslashes what read.c treats specially, as outfuncs.c does.
    #[test]
    fn t_pg_6_2_strings_escape_as_out_token_escapes_them() {
        let mut t = Tree::default();
        let ids: Vec<_> = ["a b", "1x", "-1", "-x", "<a", "", "(}\\"]
            .into_iter()
            .map(|s| string(&mut t, s))
            .collect();
        assert_eq!(
            t.to_text(&ids).unwrap(),
            "(\"a\\ b\" \"\\1x\" \"\\-1\" \"-x\" \"\\<a\" \"\" \"\\(\\}\\\\\")"
        );
    }
}
