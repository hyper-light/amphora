//! bison 3.8.2's LR parse loop (its yacc.c skeleton's `yyparse`) over gram.y's tables
//! (crate::gram_tables), fed by parser.c's `base_yylex` (crate::lex::Lexer): a query string is
//! accepted or refused where PostgreSQL 19's `raw_parser` accepts or refuses it, at the same cursor
//! (docs/design/postgres.md section 3; section 11's units 5 and 6). Beside the state stack it keeps
//! yacc.c's value and location stacks, and on each reduce runs the rule's action ported to Rust
//! ([`ported`]), which builds 19's raw parse tree (crate::tree). A statement that reduces a rule
//! whose action isn't ported yet is answered 0A000.

use std::borrow::Cow;

use crate::gram_tables::{
    ACTION_HASH, CHECK, DEFACT, DEFGOTO, FINAL, LAST, MAXUTOK, NTOKENS, PACT, PACT_DEFAULT, PGOTO,
    R1, R2, TABLE, TABLE_ERROR, TRANSLATE,
};
use crate::lex::{self, Lexer, ScanError, cursor};
use crate::tree::{
    AExprKind, BoolOp, ColumnDef, Constraint, CreateStmt, FuncCall, IndexStmt, LockStrength,
    LockWait, Node, NodeId, ReturningOptionKind, SelectStmt, TransactionStmtKind, Tree, TreeFault,
    Val,
};

/// yacc.c's YYMAXDEPTH, 10000 when the grammar doesn't define it (gram.y doesn't): a parse whose
/// stack would hold that many states is refused "memory exhausted", as 19 refuses it.
const MAX_DEPTH: usize = 10_000;

/// yacc.c's YYSYMBOL_YYEOF and YYSYMBOL_YYUNDEF.
const END: i32 = 0;
const UNDEFINED: i32 = 2;

const SYNTAX_ERROR: &str = "42601";
const FEATURE_NOT_SUPPORTED: &str = "0A000";
const INVALID_PARAMETER_VALUE: &str = "22023";

/// gram.y's CAS_* bits: ConstraintAttributeElem's values, which processCASbits reads.
const CAS_NOT_DEFERRABLE: i32 = 0x01;
const CAS_DEFERRABLE: i32 = 0x02;
const CAS_INITIALLY_IMMEDIATE: i32 = 0x04;
const CAS_INITIALLY_DEFERRED: i32 = 0x08;
const CAS_NOT_VALID: i32 = 0x10;
const CAS_NO_INHERIT: i32 = 0x20;
const CAS_NOT_ENFORCED: i32 = 0x40;
const CAS_ENFORCED: i32 = 0x80;

/// 19's refusal: its SQLSTATE, the ErrorResponse cursor (1-based characters, 0 for none) and message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub sqlstate: &'static str,
    pub cursor: usize,
    pub message: Cow<'static, str>,
}

impl From<ScanError> for Refusal {
    fn from(e: ScanError) -> Self {
        Self {
            sqlstate: e.sqlstate,
            cursor: e.cursor,
            message: e.message.into(),
        }
    }
}

impl From<TreeFault> for Refusal {
    fn from(_: TreeFault) -> Self {
        fault()
    }
}

fn fault() -> Refusal {
    Refusal {
        sqlstate: "XX000",
        cursor: 0,
        message: "parser tables fault".into(),
    }
}

/// A name that isn't UTF-8: 19 refuses such bytes when the query arrives (pg_verify_mbstr).
fn not_utf8() -> Refusal {
    Refusal {
        sqlstate: "22021",
        cursor: 0,
        message: "invalid byte sequence for encoding \"UTF8\"".into(),
    }
}

/// A table's entry as an `i32`; an index outside it is a generator fault, never an input's.
fn entry<T: Copy + Into<i32>>(table: &[T], i: i32) -> Result<i32, Refusal> {
    usize::try_from(i)
        .ok()
        .and_then(|i| table.get(i))
        .map(|&v| v.into())
        .ok_or_else(fault)
}

/// yacc.c's reading of `yychar`: any token number at or below 0 is the end of input, then YYTRANSLATE.
fn symbol(token: i32) -> Result<i32, Refusal> {
    match token {
        ..=0 => Ok(END),
        t if t <= MAXUTOK => entry(&TRANSLATE, t),
        _ => Ok(UNDEFINED),
    }
}

/// scanner_yyerror at the last token read (yylloc): 19 says "at end of input" there, else
/// "at or near" the token.
fn syntax_error(sql: &[u8], at: usize, message: impl Into<Cow<'static, str>>) -> Refusal {
    Refusal {
        sqlstate: SYNTAX_ERROR,
        cursor: cursor(sql, at),
        message: message.into(),
    }
}

/// One step of yacc.c's `yybackup`: shift to a state, reduce by a rule, or a syntax error.
enum Step {
    Shift(i32),
    Reduce(i32),
    Error,
}

/// A semantic value on yacc.c's value stack (gram.y's `%union`, as far as ported actions use it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// A token's value from the scanner, or an empty rule's unset `$$`.
    Token(lex::Value),
    /// `Node *`, NULL as `None`.
    Node(Option<NodeId>),
    /// `List *`, NIL as empty.
    List(Vec<NodeId>),
    Bool(bool),
    /// An `int` an action made (`ival`).
    Int(i32),
    /// A `char` an action made (OptTemp's relpersistence).
    Char(char),
    /// func_alias_clause's `list_make2(alias, coldeflist)`.
    FuncAlias {
        alias: Option<NodeId>,
        coldeflist: Vec<NodeId>,
    },
    /// for_locking_strength's LockClauseStrength.
    Strength(LockStrength),
    /// opt_nowait_or_skip's LockWaitPolicy.
    Wait(LockWait),
    /// returning_option_kind's ReturningOptionKind.
    ReturningKind(ReturningOptionKind),
    /// gram.y's SelectLimit, as far as insertSelectOptions stores it.
    Limit {
        offset: Option<NodeId>,
        count: Option<NodeId>,
        option: i32,
    },
    /// gram.y's GroupClause: GROUP BY's list and whether it said DISTINCT.
    Group {
        distinct: bool,
        list: Vec<NodeId>,
    },
    /// opt_column_and_period_list's `list_make2(columnList, optionalPeriodName)`.
    ColumnsAndPeriod {
        columns: Vec<NodeId>,
        period: Option<NodeId>,
    },
    /// key_action's KeyAction.
    KeyAction(KeyAction),
    /// key_actions' KeyActions.
    KeyActions {
        update: KeyAction,
        delete: KeyAction,
    },
    /// A value an unported action would have made: the statement is answered 0A000.
    Unported,
}

/// parsenodes.h's KeyAction: a foreign key's FKCONSTR_ACTION_* and ON DELETE SET NULL / SET
/// DEFAULT's columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyAction {
    pub action: char,
    pub cols: Vec<NodeId>,
}

impl KeyAction {
    /// FKCONSTR_ACTION_NOACTION with no columns, key_actions' default for an action not given.
    fn no_action() -> Self {
        Self {
            action: 'a',
            cols: Vec::new(),
        }
    }
}

/// One reduce: the rule's right-hand side values ($1 at index 0) and locations (@1), the arena, and
/// raw_parser's answer (`pg_yyget_extra(yyscanner)->parsetree`).
struct Reduce<'a> {
    sql: &'a [u8],
    /// The scanner's `yylloc`: where the last token read starts, which parser_yyerror names.
    yylloc: usize,
    rhs: Vec<Value>,
    at: Vec<i32>,
    tree: &'a mut Tree,
    parsetree: &'a mut Option<Vec<NodeId>>,
}

impl Reduce<'_> {
    /// `$n`, taken (each action reads each value once).
    fn take(&mut self, n: usize) -> Value {
        n.checked_sub(1)
            .and_then(|i| self.rhs.get_mut(i))
            .map_or(Value::Token(lex::Value::None), |v| {
                std::mem::replace(v, Value::Token(lex::Value::None))
            })
    }

    /// `@n`.
    fn at(&self, n: usize) -> Result<i32, Refusal> {
        n.checked_sub(1)
            .and_then(|i| self.at.get(i))
            .copied()
            .ok_or_else(fault)
    }

    fn node(&mut self, n: usize) -> Result<Option<NodeId>, Refusal> {
        match self.take(n) {
            Value::Node(node) => Ok(node),
            _ => Err(fault()),
        }
    }

    fn list(&mut self, n: usize) -> Result<Vec<NodeId>, Refusal> {
        match self.take(n) {
            Value::List(list) => Ok(list),
            _ => Err(fault()),
        }
    }

    fn boolean(&mut self, n: usize) -> Result<bool, Refusal> {
        match self.take(n) {
            Value::Bool(b) => Ok(b),
            _ => Err(fault()),
        }
    }

    fn key_action(&mut self, n: usize) -> Result<KeyAction, Refusal> {
        match self.take(n) {
            Value::KeyAction(action) => Ok(action),
            _ => Err(fault()),
        }
    }

    fn group(&mut self, n: usize) -> Result<(bool, Vec<NodeId>), Refusal> {
        match self.take(n) {
            Value::Group { distinct, list } => Ok((distinct, list)),
            _ => Err(fault()),
        }
    }

    /// `char *` from a token: an identifier's or literal's bytes, or a keyword's name.
    fn string(&mut self, n: usize) -> Result<String, Refusal> {
        match self.take(n) {
            Value::Token(lex::Value::Str(bytes)) => {
                String::from_utf8(bytes).map_err(|_| not_utf8())
            }
            Value::Token(lex::Value::Keyword(name)) => Ok(name.to_owned()),
            _ => Err(fault()),
        }
    }

    /// `char *` that may be NULL: an empty rule's `$$ = NULL`, else a token's or action's string.
    fn opt_string(&mut self, n: usize) -> Result<Option<String>, Refusal> {
        match self.take(n) {
            Value::Node(None) => Ok(None),
            Value::Token(lex::Value::Str(bytes)) => {
                String::from_utf8(bytes).map(Some).map_err(|_| not_utf8())
            }
            Value::Token(lex::Value::Keyword(name)) => Ok(Some(name.to_owned())),
            _ => Err(fault()),
        }
    }

    fn char(&mut self, n: usize) -> Result<char, Refusal> {
        match self.take(n) {
            Value::Char(c) => Ok(c),
            _ => Err(fault()),
        }
    }

    /// An `ereport(ERROR, ..., parser_errposition(@n))` in an action: the cursor at `@n`, none
    /// for an empty rule's -1.
    fn refuse(
        &self,
        sqlstate: &'static str,
        n: usize,
        message: impl Into<Cow<'static, str>>,
    ) -> Refusal {
        let cursor = self
            .at(n)
            .ok()
            .and_then(|at| usize::try_from(at).ok())
            .map_or(0, |at| cursor(self.sql, at));
        Refusal {
            sqlstate,
            cursor,
            message: message.into(),
        }
    }

    /// gram.y's parser_yyerror(message): scanner_yyerror at the last token read.
    fn yyerror(&self, message: &str) -> Refusal {
        named_error(self.sql, self.yylloc, message)
    }

    /// `int` from a token (ICONST, PARAM) or an action.
    fn int(&mut self, n: usize) -> Result<i32, Refusal> {
        match self.take(n) {
            Value::Token(lex::Value::Int(v)) | Value::Int(v) => Ok(v),
            _ => Err(fault()),
        }
    }

    fn push(&mut self, node: Node) -> Result<NodeId, Refusal> {
        Ok(self.tree.push(node)?)
    }

    fn make(&mut self, node: Node) -> Result<Value, Refusal> {
        Ok(Value::Node(Some(self.push(node)?)))
    }
}

/// A ported action: what the rule's C action computes as `$$`.
type Action = fn(&mut Reduce<'_>) -> Result<Value, Refusal>;

/// gram.y's actions ported so far, each beside the hash of the C text it was ported from
/// (gram_tables::ACTION_HASH, scripts/postgres-grammar.py). A rule whose hash moved on since is
/// unported again, so a regenerated grammar never runs a stale port (section 3).
fn ported(rule: i32) -> Option<(u64, Action)> {
    Some(match rule {
        // parse_toplevel: stmtmulti
        2 => (0x6fcc_5b58_98c0_15d4, parse_toplevel),
        // stmtmulti: stmtmulti ';' toplevel_stmt
        8 => (0xd79a_009f_fce0_46ba, stmtmulti_next),
        // stmtmulti: toplevel_stmt
        9 => (0x0595_800c_6e6f_2b66, stmtmulti_first),
        // stmt: /*EMPTY*/
        137 => (0xc962_de43_8599_45bc, |_| Ok(Value::Node(None))),
        // TransactionStmtLegacy: BEGIN_P opt_transaction transaction_mode_list_or_empty
        1501 => (0x59de_e058_603f_30b7, begin),
        // TransactionStmtLegacy: END_P opt_transaction opt_transaction_chain
        1502 => (0x88ca_638c_a2a9_d9bb, end),
        // iso_level: READ UNCOMMITTED
        244 => (0xc19a_4cd4_72ff_25cf, |_| Ok(word("read uncommitted"))),
        // iso_level: READ COMMITTED
        245 => (0x0a87_ab85_7b8e_b9da, |_| Ok(word("read committed"))),
        // iso_level: REPEATABLE READ
        246 => (0xebcf_5738_e5ad_bcb9, |_| Ok(word("repeatable read"))),
        // iso_level: SERIALIZABLE
        247 => (0x834e_82ee_a2bc_f55b, |_| Ok(word("serializable"))),
        // TransactionStmt: START TRANSACTION transaction_mode_list_or_empty
        1490 => (0xc00d_e3fe_f182_1598, start),
        // transaction_mode_item: ISOLATION LEVEL iso_level
        1506 => (0x08ac_5dea_e963_9f11, isolation_mode),
        // transaction_mode_item: READ ONLY
        1507 => (0x81c6_b8de_6c7a_c496, |r| {
            transaction_flag(r, "transaction_read_only", true)
        }),
        // transaction_mode_item: READ WRITE
        1508 => (0x222a_a416_d641_1af3, |r| {
            transaction_flag(r, "transaction_read_only", false)
        }),
        // transaction_mode_item: DEFERRABLE
        1509 => (0xeeea_4d2e_4c93_51df, |r| {
            transaction_flag(r, "transaction_deferrable", true)
        }),
        // transaction_mode_item: NOT DEFERRABLE
        1510 => (0x44fd_15e9_6e56_ea8e, |r| {
            transaction_flag(r, "transaction_deferrable", false)
        }),
        // transaction_mode_list: transaction_mode_item
        1511 => (0x28e6_498e_a57f_7c96, list1),
        // transaction_mode_list: transaction_mode_list ',' transaction_mode_item
        1512 => (0x33d4_2538_18d1_c793, append),
        // transaction_mode_list: transaction_mode_list transaction_mode_item
        1513 => (0xf1ce_0b52_dae7_218a, append_second),
        // transaction_mode_list_or_empty: /* EMPTY */
        1515 => (0x2cdf_e4df_9842_f348, |_| Ok(Value::List(Vec::new()))),
        // opt_transaction_chain: AND CHAIN
        1516 => (0xcafd_31ef_0f34_4799, |_| Ok(Value::Bool(true))),
        // opt_transaction_chain: AND NO CHAIN | /* EMPTY */
        1517 | 1518 => (0xc7dd_6751_cbba_2e22, |_| Ok(Value::Bool(false))),
        // CreatedbStmt: CREATE DATABASE name opt_with createdb_opt_list
        1528 => (0x6a00_2620_c5ab_b33e, createdb_stmt),
        // createdb_opt_list: createdb_opt_items
        1529 => (0x1509_2582_214f_28d3, top),
        // createdb_opt_list: /* EMPTY */
        1530 => (0x5195_4352_6e6c_0588, nil),
        // createdb_opt_items: createdb_opt_item
        1531 => (0xeff5_8133_d35b_3656, list1),
        // createdb_opt_items: createdb_opt_items createdb_opt_item
        1532 => (0xdb6e_3f4f_3fbd_94ea, append_second),
        // createdb_opt_item: createdb_opt_name opt_equal NumericOnly
        1533 => (0x2882_ffdf_11ea_5b6a, |r| def_elem(r, 3)),
        // createdb_opt_item: createdb_opt_name opt_equal opt_boolean_or_string
        1534 => (0xa980_3406_4ec1_9ff0, createdb_opt_string),
        // createdb_opt_item: createdb_opt_name opt_equal DEFAULT
        1535 => (0x08d7_a336_d7cf_79ff, |r| def_elem_named(r, None, None)),
        // createdb_opt_name: IDENT
        1536 => (0x2c4d_653c_2123_81fb, top),
        // createdb_opt_name: CONNECTION LIMIT
        1537 => (0x7628_19ec_9420_1115, |_| Ok(word("connection_limit"))),
        // createdb_opt_name: ENCODING | LOCATION | OWNER | TEMPLATE
        1538 | 1539 | 1540 | 1542 => (0x1d4d_f16c_54a7_2564, top),
        // createdb_opt_name: TABLESPACE
        1541 => (0xaa5f_9aed_85fe_5ec4, |_| Ok(word("tablespace"))),
        // DropdbStmt: DROP DATABASE name
        1550 => (0x4273_9bd4_c780_f3ee, |r| dropdb_stmt(r, 3, false, None)),
        // DropdbStmt: DROP DATABASE IF_P EXISTS name
        1551 => (0xbc83_e79e_7f44_82b3, |r| dropdb_stmt(r, 5, true, None)),
        // DropdbStmt: DROP DATABASE name opt_with '(' drop_option_list ')'
        1552 => (0x746c_4b20_4d29_32a6, |r| dropdb_stmt(r, 3, false, Some(6))),
        // DropdbStmt: DROP DATABASE IF_P EXISTS name opt_with '(' drop_option_list ')'
        1553 => (0x9496_f9ff_728c_9649, |r| dropdb_stmt(r, 5, true, Some(8))),
        // drop_option_list: drop_option
        1554 => (0x3aaf_1b80_31e5_626e, list1),
        // drop_option_list: drop_option_list ',' drop_option
        1555 => (0xa3cf_64d0_f940_357f, append),
        // drop_option: FORCE
        1556 => (0x81e3_2883_7364_41dd, |r| {
            def_elem_named(r, Some("force"), None)
        }),
        // opt_qualified_name: /* EMPTY */
        141 => (0x86b3_9e15_ebb4_d128, nil),
        // opt_drop_behavior: /* EMPTY */
        148 => (0x784d_d6d1_0e75_e150, |_| Ok(Value::Int(0))),
        // set_rest: TRANSACTION transaction_mode_list
        218 => (0xb072_946f_10ae_6e3c, set_transaction),
        // VariableSetStmt: SET set_rest
        215 => (0x7e32_ef61_7adc_84a9, |r| set_stmt(r, 2, false)),
        // VariableSetStmt: SET LOCAL set_rest
        216 => (0xe59c_d0d1_bdbb_fdc4, |r| set_stmt(r, 3, true)),
        // VariableSetStmt: SET SESSION set_rest
        217 => (0x7e32_ef61_7adc_84a9, |r| set_stmt(r, 3, false)),
        // generic_set: var_name TO var_list
        221 => (0x3133_3e60_3a82_cdfb, generic_set),
        // generic_set: var_name '=' var_list
        222 => (0x3133_3e60_3a82_cdfb, generic_set),
        // generic_set: var_name TO DEFAULT
        225 => (0x292d_21e5_3b9c_b86e, |r| named_set_kind(r, 1)),
        // generic_set: var_name '=' DEFAULT
        226 => (0x292d_21e5_3b9c_b86e, |r| named_set_kind(r, 1)),
        // set_rest_more: generic_set
        227 => (0xb63c_8f94_4218_f133, top),
        // var_name: ColId
        238 => (0x2c4d_653c_2123_81fb, top),
        // var_name: var_name '.' ColId
        239 => (0x13e3_87cb_b06c_5602, dotted_name),
        // var_list: var_value
        240 => (0x0fda_94aa_d7e7_3ffc, list1),
        // var_list: var_list ',' var_value
        241 => (0x6976_767c_5e07_8201, append),
        // var_value: opt_boolean_or_string
        242 => (0x1721_9ff3_34b4_a393, string_const),
        // var_value: NumericOnly
        243 => (0x3860_77ae_8732_c4e2, numeric_const),
        // opt_boolean_or_string: TRUE_P
        248 => (0xb22a_f767_a16c_1ad4, |_| Ok(word("true"))),
        // opt_boolean_or_string: FALSE_P
        249 => (0x015b_a288_ef4e_5f5b, |_| Ok(word("false"))),
        // opt_boolean_or_string: ON
        250 => (0xbe4d_bf1d_d140_a8e1, |_| Ok(word("on"))),
        // opt_boolean_or_string: NonReservedWord_or_Sconst
        251 => (0x2c4d_653c_2123_81fb, top),
        // NonReservedWord_or_Sconst: NonReservedWord
        262 => (0xa007_892c_3e21_a49b, top),
        // NonReservedWord_or_Sconst: Sconst
        263 => (0x6314_522d_4765_c4bb, top),
        // VariableResetStmt: RESET reset_rest
        264 => (0xc42a_11c7_a7f1_a966, |r| Ok(r.take(2))),
        // reset_rest: generic_reset
        265 => (0x9197_a3d2_c91c_9897, top),
        // generic_reset: var_name
        269 => (0xfdf5_dca3_63d1_242a, |r| named_set_kind(r, 4)),
        // generic_reset: ALL
        270 => (0x03eb_20f3_52f6_bd28, |r| set_kind(r, 5, None)),
        // VariableShowStmt: SHOW var_name
        275 => (0xc00b_e3b1_de12_3e7b, show_stmt),
        // VariableShowStmt: SHOW ALL
        279 => (0xc23e_8a83_7ffd_4aab, show_all),
        // AlterTableStmt: ALTER TABLE relation_expr alter_table_cmds
        291 => (0xdc8a_b7d1_3e26_151c, alter_table),
        // alter_table_cmds: alter_table_cmd
        312 => (0x0fda_94aa_d7e7_3ffc, list1),
        // alter_table_cmds: alter_table_cmds ',' alter_table_cmd
        313 => (0x70d9_d994_219c_97c1, append),
        // alter_table_cmd: ADD_P TableConstraint
        342 => (0x0079_2405_28f5_b05a, add_constraint),
        // reloptions: '(' reloption_list ')'
        390 => (0x1f11_a14d_e2c2_31b7, |r| Ok(r.take(2))),
        // reloption_list: reloption_elem
        393 => (0xeff5_8133_d35b_3656, list1),
        // reloption_list: reloption_list ',' reloption_elem
        394 => (0xfede_40a2_0cf3_8a13, append),
        // reloption_elem: ColLabel '=' def_arg
        395 => (0x7594_b8cb_e382_1389, |r| def_elem(r, 3)),
        // reloption_elem: ColLabel
        396 => (0x1fbd_2483_69fc_6fe1, |r| def_elem_named(r, None, None)),
        // CopyStmt: COPY opt_binary qualified_name opt_column_list
        425 => (0x14df_021f_ed0f_64e0, copy_stmt),
        // copy_from: FROM
        427 => (0xbecc_7a2e_167f_61d9, |_| Ok(Value::Bool(true))),
        // copy_from: TO
        428 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // opt_program: /* EMPTY */
        430 => (0x1ee7_dacd_24a2_c362, |_| Ok(Value::Bool(false))),
        // copy_file_name: STDIN
        432 => (0x8ee1_1e76_ad01_e0db, null),
        // copy_file_name: STDOUT
        433 => (0x8ee1_1e76_ad01_e0db, null),
        // copy_options: copy_opt_list
        434 => (0xd863_0378_0bf9_2833, top),
        // copy_options: '(' copy_generic_opt_list ')'
        435 => (0xa34a_19b2_d9e6_9e97, |r| Ok(r.take(2))),
        // copy_opt_list: /* EMPTY */
        437 => (0x5195_4352_6e6c_0588, nil),
        // opt_binary: /* EMPTY */
        455 => (0x6f70_ddc5_f44b_ac02, null),
        // copy_delimiter: /* EMPTY */
        457 => (0x6f70_ddc5_f44b_ac02, null),
        // copy_generic_opt_list: copy_generic_opt_elem
        460 => (0x8674_90cb_f11d_4ff3, list1),
        // copy_generic_opt_list: copy_generic_opt_list ',' copy_generic_opt_elem
        461 => (0x9819_927b_0c58_6e18, append),
        // copy_generic_opt_elem: ColLabel copy_generic_opt_arg
        462 => (0x85bf_7c1b_879a_9e76, |r| def_elem(r, 2)),
        // copy_generic_opt_elem: FORMAT_LA copy_generic_opt_arg
        463 => (0xe73c_d016_326e_623c, |r| {
            let arg = r.node(2)?;
            def_elem_named(r, Some("format"), arg)
        }),
        // copy_generic_opt_arg: /* EMPTY */
        469 => (0xcc68_207a_5bd2_3fdc, null),
        // copy_generic_opt_arg: opt_boolean_or_string
        464 => (0xdd4e_0b68_a2ec_ef61, make_string),
        // CreateStmt: CREATE OptTemp TABLE qualified_name '(' OptTableElementList ')'
        473 => (0xb66d_16f9_b6f7_b41d, create_stmt),
        // OptTemp: /* EMPTY */
        486 => (0x7f78_a3e9_83b0_f1a8, |_| Ok(Value::Char('p'))),
        // OptTableElementList: TableElementList
        487 => (0xd863_0378_0bf9_2833, top),
        // TableElementList: TableElement
        491 => (0x57a1_7057_3bfa_0539, list1),
        // TableElementList: TableElementList ',' TableElement
        492 => (0x3f88_1f70_44bd_239a, append),
        // TableElement: columnDef
        495 => (0x9113_5026_c13a_e4a7, top),
        // TableElement: TableConstraint
        497 => (0xfd2f_9ec2_19c8_d787, top),
        // columnDef: ColId Typename opt_column_storage opt_column_compression create_generic_options ColQualList
        500 => (0x08a1_38f2_aa0b_2a11, column_def),
        // opt_column_compression: /* EMPTY */
        506 => (0x8ee1_1e76_ad01_e0db, null),
        // opt_column_storage: /* EMPTY */
        510 => (0x8ee1_1e76_ad01_e0db, null),
        // ColQualList: ColQualList ColConstraint
        511 => (0xbcb1_c1ae_81cd_2000, qual_append),
        // ColQualList: /* EMPTY */
        512 => (0x1e2a_fd0a_a524_9ce8, nil),
        // ColConstraint: ColConstraintElem
        514 => (0x9113_5026_c13a_e4a7, top),
        // ColConstraintElem: NOT NULL_P opt_no_inherit
        517 => (0x580c_856a_167c_3fc2, not_null),
        // TableConstraint: CONSTRAINT name ConstraintElem
        554 => (0xba38_2256_3a8c_9924, named_constraint),
        // TableConstraint: ConstraintElem
        555 => (0x9113_5026_c13a_e4a7, top),
        // ConstraintElem: PRIMARY KEY '(' columnList opt_without_overlaps ')' opt_c_include opt_definition OptConsTableSpace
        560 => (0x5cb7_b4ab_11fe_3203, primary_key),
        // ConstraintElem: FOREIGN KEY '(' columnList optionalPeriodName ')' REFERENCES qualified_name
        //     opt_column_and_period_list key_match key_actions ConstraintAttributeSpec
        563 => (0x9e6e_5bdb_b13d_7bfa, foreign_key),
        // opt_no_inherit: /* EMPTY */
        569 => (0x0669_4456_7c57_3476, |_| Ok(Value::Bool(false))),
        // opt_without_overlaps: /* EMPTY */
        571 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // opt_column_list: /* EMPTY */
        // opt_column_list: '(' columnList ')'
        572 => (0xd2b3_15b0_9702_83d7, |r| Ok(Value::List(r.list(2)?))),
        573 => (0x1e2a_fd0a_a524_9ce8, nil),
        // columnList: columnElem
        574 => (0x41fd_9d1b_bdab_ed5c, list1),
        // columnList: columnList ',' columnElem
        575 => (0x6976_767c_5e07_8201, append),
        // optionalPeriodName: ',' PERIOD columnElem
        576 => (0x6822_2462_70b2_809f, |r| Ok(Value::Node(r.node(3)?))),
        // optionalPeriodName: /*EMPTY*/
        577 => (0xed9d_934b_8c0d_7674, null),
        // opt_column_and_period_list: '(' columnList optionalPeriodName ')'
        578 => (0x5e59_ec9e_e55e_b01c, |r| {
            let columns = r.list(2)?;
            let period = r.node(3)?;
            Ok(Value::ColumnsAndPeriod { columns, period })
        }),
        // opt_column_and_period_list: /*EMPTY*/
        579 => (0xad69_e4ab_fa89_5c11, |_| {
            Ok(Value::ColumnsAndPeriod {
                columns: Vec::new(),
                period: None,
            })
        }),
        // columnElem: ColId
        580 => (0x7baf_b980_ab5f_c89c, make_string),
        // opt_c_include: /* EMPTY */
        582 => (0x1e2a_fd0a_a524_9ce8, nil),
        // key_match: MATCH FULL
        583 => (0x79ea_af98_91aa_2dfa, |_| Ok(Value::Char('f'))),
        // key_match: MATCH PARTIAL
        584 => (0x4ac9_8f1f_e8e1_ba90, |r| {
            Err(r.refuse(
                FEATURE_NOT_SUPPORTED,
                1,
                "MATCH PARTIAL not yet implemented",
            ))
        }),
        // key_match: MATCH SIMPLE
        585 => (0x1149_cfc5_3997_ea8d, |_| Ok(Value::Char('s'))),
        // key_match: /*EMPTY*/
        586 => (0x1149_cfc5_3997_ea8d, |_| Ok(Value::Char('s'))),
        // key_actions: key_update
        593 => (0x5d29_ed9a_1bbb_3170, |r| {
            let update = r.key_action(1)?;
            Ok(Value::KeyActions {
                update,
                delete: KeyAction::no_action(),
            })
        }),
        // key_actions: key_delete
        594 => (0x5171_3092_9574_eba6, |r| {
            let delete = r.key_action(1)?;
            Ok(Value::KeyActions {
                update: KeyAction::no_action(),
                delete,
            })
        }),
        // key_actions: key_update key_delete
        595 => (0x49be_65a8_98f3_183b, |r| {
            let update = r.key_action(1)?;
            let delete = r.key_action(2)?;
            Ok(Value::KeyActions { update, delete })
        }),
        // key_actions: key_delete key_update
        596 => (0xbfb4_7ad3_7320_5d1f, |r| {
            let delete = r.key_action(1)?;
            let update = r.key_action(2)?;
            Ok(Value::KeyActions { update, delete })
        }),
        // key_actions: /*EMPTY*/
        597 => (0x4718_69ef_2835_dcaf, |_| {
            Ok(Value::KeyActions {
                update: KeyAction::no_action(),
                delete: KeyAction::no_action(),
            })
        }),
        // key_update: ON UPDATE key_action
        598 => (0x25ac_96fe_605d_867d, key_update),
        // key_delete: ON DELETE_P key_action
        599 => (0x053d_8c8c_d10d_d0b6, |r| Ok(r.take(3))),
        // key_action: NO ACTION
        600 => (0x071f_ef7c_70a1_1de7, |_| Ok(key_action('a', Vec::new()))),
        // key_action: RESTRICT
        601 => (0xe69d_2057_2539_d118, |_| Ok(key_action('r', Vec::new()))),
        // key_action: CASCADE
        602 => (0x6177_f32f_1e5b_61c2, |_| Ok(key_action('c', Vec::new()))),
        // key_action: SET NULL_P opt_column_list
        603 => (0x8abb_0d34_d746_c24c, |r| Ok(key_action('n', r.list(3)?))),
        // key_action: SET DEFAULT opt_column_list
        604 => (0xfd4f_6207_8d3a_1740, |r| Ok(key_action('d', r.list(3)?))),
        // OptInherit: /* EMPTY */
        606 => (0x1e2a_fd0a_a524_9ce8, nil),
        // OptPartitionSpec: PartitionSpec
        607 => (0xc85e_a996_47dc_cd93, top),
        // OptPartitionSpec: /* EMPTY */
        608 => (0x582e_440b_6ba4_80f6, null),
        // PartitionSpec: PARTITION BY ColId '(' part_params ')'
        609 => (0x8fd4_ba17_e148_e5d7, partition_spec),
        // part_params: part_elem
        610 => (0x57ea_2889_6e5b_5822, list1),
        // part_elem: ColId opt_collate opt_qualified_name
        612 => (0xfa06_b422_7cbf_f8b1, part_elem),
        // table_access_method_clause: /* EMPTY */
        616 => (0x9a64_6afd_218c_483b, null),
        // OptWith: WITH reloptions
        617 => (0xb179_ffe1_a274_6173, top),
        // OptWith: /* EMPTY */
        619 => (0xb2e2_4c4d_0c3a_b6c8, nil),
        // OnCommitOption: /* EMPTY */
        623 => (0x181b_b893_5641_aa52, |_| Ok(Value::Int(0))),
        // OptTableSpace: /* EMPTY */
        625 => (0x8ee1_1e76_ad01_e0db, null),
        // OptConsTableSpace: /* EMPTY */
        627 => (0x8ee1_1e76_ad01_e0db, null),
        // NumericOnly: FCONST
        678 => (0x12df_1e0d_616c_3850, |r| float_value(r, 1, false)),
        // NumericOnly: '+' FCONST
        679 => (0xe112_18d7_b2ec_bcb0, |r| float_value(r, 2, false)),
        // NumericOnly: '-' FCONST
        680 => (0xd322_50a9_608f_c449, |r| float_value(r, 2, true)),
        // NumericOnly: SignedIconst
        681 => (0x699b_98a9_71ef_9ef1, integer),
        // create_generic_options: /* EMPTY */
        742 => (0xa50c_a63f_49f4_3a48, nil),
        // ConstraintAttributeSpec: /* EMPTY */
        845 => (0xcc31_e8d4_7f4c_796f, |_| Ok(Value::Int(0))),
        // ConstraintAttributeSpec: ConstraintAttributeSpec ConstraintAttributeElem
        846 => (0xc49d_908b_ac46_c9ab, constraint_attributes),
        // ConstraintAttributeElem: NOT DEFERRABLE
        847 => (0x3e1d_f0af_0cc4_d2e3, |_| {
            Ok(Value::Int(CAS_NOT_DEFERRABLE))
        }),
        // ConstraintAttributeElem: DEFERRABLE
        848 => (0xe1e4_46b2_dd2b_958d, |_| Ok(Value::Int(CAS_DEFERRABLE))),
        // ConstraintAttributeElem: INITIALLY IMMEDIATE
        849 => (0xaab0_a48d_0d88_cbb6, |_| {
            Ok(Value::Int(CAS_INITIALLY_IMMEDIATE))
        }),
        // ConstraintAttributeElem: INITIALLY DEFERRED
        850 => (0x9ce0_c553_f1b0_d44e, |_| {
            Ok(Value::Int(CAS_INITIALLY_DEFERRED))
        }),
        // ConstraintAttributeElem: NOT VALID
        851 => (0x4617_eec1_f822_6845, |_| Ok(Value::Int(CAS_NOT_VALID))),
        // ConstraintAttributeElem: NO INHERIT
        852 => (0x3325_3e86_34cb_ddde, |_| Ok(Value::Int(CAS_NO_INHERIT))),
        // ConstraintAttributeElem: NOT ENFORCED
        853 => (0xff21_1e6e_942d_b0ab, |_| Ok(Value::Int(CAS_NOT_ENFORCED))),
        // ConstraintAttributeElem: ENFORCED
        854 => (0xd6aa_7cef_5c43_87c1, |_| Ok(Value::Int(CAS_ENFORCED))),
        // def_arg: NumericOnly
        892 => (0x9396_22ca_37a3_3dd2, top),
        // DropStmt: DROP object_type_any_name IF_P EXISTS any_name_list opt_drop_behavior
        938 => (0x120f_6e9b_a03b_0c9a, drop_if_exists),
        // object_type_any_name: TABLE
        950 => (0x08cd_40da_a814_1242, |_| Ok(Value::Int(42))),
        // any_name_list: any_name
        979 => (0x1209_f60e_7c8e_69a8, any_name_list),
        // any_name_list: any_name_list ',' any_name
        980 => (0x721c_8e26_0e62_7609, any_name_append),
        // any_name: ColId
        981 => (0xad62_ca6c_ccde_7143, any_name),
        // attrs: '.' attr_name
        983 => (0x2eeb_eadd_6516_86e3, attrs_first),
        // attrs: attrs '.' attr_name
        984 => (0x4e4b_623b_606d_cb78, attrs_append),
        // TruncateStmt: TRUNCATE opt_table relation_expr_list opt_restart_seqs opt_drop_behavior
        987 => (0x1fdb_3a96_2e09_cf75, truncate_stmt),
        // opt_restart_seqs: /* EMPTY */
        990 => (0x2562_84d6_595c_3282, |_| Ok(Value::Bool(false))),
        // opt_collate: /* EMPTY */
        1139 => (0x1e2a_fd0a_a524_9ce8, nil),
        // opt_asc_desc: ASC
        1140 => (0xe77c_326d_e6dc_6368, |_| Ok(Value::Int(1))),
        // opt_asc_desc: DESC
        1141 => (0x8aba_f9a8_de04_4a9e, |_| Ok(Value::Int(2))),
        // opt_asc_desc: /*EMPTY*/
        1142 => (0x75dd_d106_4a3f_bdcc, |_| Ok(Value::Int(0))),
        // opt_nulls_order: /* EMPTY */
        1145 => (0x0b11_90e3_6dba_5283, |_| Ok(Value::Int(0))),
        // opt_definition: /* EMPTY */
        1233 => (0x1e2a_fd0a_a524_9ce8, nil),
        // TransactionStmt: ABORT_P opt_transaction opt_transaction_chain
        1489 => (0xd07f_6118_1eda_3390, rollback),
        // TransactionStmt: COMMIT opt_transaction opt_transaction_chain
        1491 => (0x88ca_638c_a2a9_d9bb, end),
        // TransactionStmt: ROLLBACK opt_transaction opt_transaction_chain
        1492 => (0xd07f_6118_1eda_3390, rollback),
        // VacuumStmt: VACUUM opt_full opt_freeze opt_verbose opt_analyze opt_vacuum_relation_list
        1590 => (0x250c_65d1_45e2_42d6, vacuum_stmt),
        // opt_analyze: analyze_keyword
        1596 => (0x4ab8_280b_bc3a_91b9, |_| Ok(Value::Bool(true))),
        // opt_analyze: /*EMPTY*/
        1597 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // opt_verbose: /* EMPTY */
        1599 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // opt_full: /* EMPTY */
        1601 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // opt_freeze: /* EMPTY */
        1603 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // opt_name_list: /* EMPTY */
        1605 => (0x1e2a_fd0a_a524_9ce8, nil),
        // vacuum_relation: relation_expr opt_name_list
        1606 => (0xcd1d_1c29_89b2_a1c9, vacuum_relation),
        // vacuum_relation_list: vacuum_relation
        1607 => (0x6a0d_9b4a_8e11_133c, list1),
        // opt_vacuum_relation_list: vacuum_relation_list
        1609 => (0xd863_0378_0bf9_2833, top),
        // InsertStmt: opt_with_clause INSERT INTO insert_target insert_rest
        1642 => (0x2105_41e7_4a78_96e0, insert_stmt),
        // insert_target: qualified_name
        1643 => (0x85ed_2683_fbb2_8bba, top),
        // insert_target: qualified_name AS ColId
        1644 => (0x5f27_7801_1a8c_c0c4, |r| relation_alias(r, 3)),
        // insert_rest: SelectStmt
        1645 => (0xfe26_d122_f4d6_740f, insert_rest_all),
        // insert_rest: '(' insert_column_list ')' SelectStmt
        1647 => (0xdb9b_ea3e_cc7b_6905, insert_rest),
        // insert_column_list: insert_column_item
        1652 => (0x971e_4de7_6334_f2bf, list1),
        // insert_column_list: insert_column_list ',' insert_column_item
        1653 => (0x4811_b036_e1ca_20fe, append),
        // insert_column_item: ColId opt_indirection
        1654 => (0x35fc_0e09_2286_8396, column_target),
        // opt_on_conflict: /* EMPTY */
        1658 => (0x0f49_8f67_e462_b676, null),
        // returning_clause: RETURNING returning_with_clause target_list
        1662 => (0x1139_bc17_b965_1b60, returning_clause),
        // returning_clause: /* EMPTY */
        1663 => (0x90e3_6cac_3351_2d39, null),
        // returning_with_clause: WITH '(' returning_options ')'
        1664 => (0xe3de_9162_4ac5_0277, |r| Ok(r.take(3))),
        // returning_with_clause: /* EMPTY */
        1665 => (0x86b3_9e15_ebb4_d128, nil),
        // returning_options: returning_option
        1666 => (0x41fd_9d1b_bdab_ed5c, list1),
        // returning_options: returning_options ',' returning_option
        1667 => (0xa7c8_56c2_e93e_24e1, append),
        // returning_option: returning_option_kind AS ColId
        1668 => (0x8e34_191a_3d45_d5b7, returning_option),
        // returning_option_kind: OLD
        1669 => (0x5921_ee82_6668_2e7d, |_| {
            Ok(Value::ReturningKind(ReturningOptionKind::Old))
        }),
        // returning_option_kind: NEW
        1670 => (0x2afe_d3fd_c69a_b5b4, |_| {
            Ok(Value::ReturningKind(ReturningOptionKind::New))
        }),
        // DeleteStmt: opt_with_clause DELETE_P FROM relation_expr_opt_alias
        1671 => (0x5004_508c_fa55_6eb3, delete_stmt),
        // using_clause: USING from_list
        1672 => (0x1509_2582_214f_28d3, top),
        // using_clause: /*EMPTY*/
        1673 => (0x1e2a_fd0a_a524_9ce8, nil),
        // UpdateStmt: opt_with_clause UPDATE relation_expr_opt_alias
        1690 => (0x3f00_fe1f_c4fc_070d, update_stmt),
        // set_clause_list: set_clause
        1691 => (0x1509_2582_214f_28d3, top),
        // set_clause: set_target '=' a_expr
        1693 => (0x4bef_6d70_91a3_86ad, set_clause),
        // set_target: ColId opt_indirection
        1695 => (0x5914_3a79_afda_e407, column_target),
        // cursor_name: name
        1721 => (0xe3c0_a232_de15_353b, top),
        // select_with_parens: '(' select_no_parens ')'
        1733 => (0x35f8_c5c0_6c96_56bb, |r| Ok(r.take(2))),
        // select_no_parens: simple_select
        1735 => (0xfd2f_9ec2_19c8_d787, top),
        // select_no_parens: select_clause sort_clause
        1736 => (0x0e0f_e89a_dbe8_dab6, |r| {
            insert_select_options(r, None, 1, Some(2), None, None)
        }),
        // select_no_parens: select_clause opt_sort_clause for_locking_clause opt_select_limit
        1737 => (0x3583_fbfb_7f5d_6638, |r| {
            insert_select_options(r, None, 1, Some(2), Some(3), Some(4))
        }),
        // select_no_parens: select_clause opt_sort_clause select_limit opt_for_locking_clause
        1738 => (0xeafc_1cea_3dce_5bd8, |r| {
            insert_select_options(r, None, 1, Some(2), Some(4), Some(3))
        }),
        // select_no_parens: with_clause select_clause
        1739 => (0x5e8f_65a3_f8ca_67e6, |r| {
            insert_select_options(r, Some(1), 2, None, None, None)
        }),
        // select_no_parens: with_clause select_clause sort_clause
        1740 => (0xdc06_1704_88e8_b2e4, |r| {
            insert_select_options(r, Some(1), 2, Some(3), None, None)
        }),
        // select_no_parens: with_clause select_clause opt_sort_clause for_locking_clause
        //     opt_select_limit
        1741 => (0xaddf_d253_59dd_8d74, |r| {
            insert_select_options(r, Some(1), 2, Some(3), Some(4), Some(5))
        }),
        // select_no_parens: with_clause select_clause opt_sort_clause select_limit
        //     opt_for_locking_clause
        1742 => (0x564e_844e_cd1a_f014, |r| {
            insert_select_options(r, Some(1), 2, Some(3), Some(5), Some(4))
        }),
        // select_with_parens: '(' select_with_parens ')'
        1734 => (0x8730_d293_cbb2_0d9b, |r| Ok(r.take(2))),
        // select_clause: select_with_parens
        1744 => (0xfd2f_9ec2_19c8_d787, top),
        // simple_select: SELECT distinct_clause target_list into_clause from_clause where_clause
        //     group_clause having_clause window_clause
        1746 => (0xec15_5725_e703_c75d, |r| simple_select(r, true)),
        // simple_select: select_clause UNION set_quantifier select_clause
        1749 => (0xf834_caa1_6018_54a8, |r| set_operation(r, SETOP_UNION)),
        // simple_select: select_clause INTERSECT set_quantifier select_clause
        1750 => (0x0433_b1ac_ce66_52d2, |r| set_operation(r, SETOP_INTERSECT)),
        // simple_select: select_clause EXCEPT set_quantifier select_clause
        1751 => (0x0161_8205_1451_37b8, |r| set_operation(r, SETOP_EXCEPT)),
        // with_clause: WITH cte_list | WITH_LA cte_list
        1752 | 1753 => (0x6bdd_b182_638f_be1a, |r| with_clause(r, false)),
        // with_clause: WITH RECURSIVE cte_list
        1754 => (0xc5f7_038a_23c8_0960, |r| with_clause(r, true)),
        // cte_list: common_table_expr
        1755 => (0x56e5_8d9d_b26d_d21c, list1),
        // cte_list: cte_list ',' common_table_expr
        1756 => (0x70d9_d994_219c_97c1, append),
        // common_table_expr: name opt_name_list AS opt_materialized '(' PreparableStmt ')'
        //     opt_search_clause opt_cycle_clause
        1757 => (0xf7ab_f56e_6620_3f8b, common_table_expr),
        // opt_materialized: MATERIALIZED
        1758 => (0x966d_9b20_e216_4abf, |_| Ok(Value::Int(1))),
        // opt_materialized: NOT MATERIALIZED
        1759 => (0x7fce_7c86_8710_42ea, |_| Ok(Value::Int(2))),
        // opt_materialized: /*EMPTY*/
        1760 => (0xf17f_a06f_075b_3d37, |_| Ok(Value::Int(0))),
        // opt_search_clause: /*EMPTY*/
        // opt_cycle_clause: /*EMPTY*/
        1763 | 1766 => (0x1d75_bb74_a064_9751, null),
        // opt_with_clause: with_clause
        1767 => (0x2650_84f4_0a49_db63, top),
        // set_quantifier: ALL
        1782 => (0x0064_41e7_fca9_b16e, |_| {
            Ok(Value::Int(SET_QUANTIFIER_ALL))
        }),
        // set_quantifier: DISTINCT
        1783 => (0x7785_ded1_eebf_e0d1, |_| Ok(Value::Int(2))),
        // distinct_clause: DISTINCT
        1785 => (0xed11_c5b9_2517_ecd5, |r| {
            Ok(Value::List(vec![r.push(Node::List(Vec::new()))?]))
        }),
        // distinct_clause: DISTINCT ON '(' expr_list ')'
        1786 => (0xa34a_19b2_d9e6_9e97, |r| Ok(r.take(4))),
        // select_limit: limit_clause offset_clause
        1798 => (0x0b85_e649_9555_a203, |r| limit_and_offset(r, 1, 2)),
        // select_limit: offset_clause limit_clause
        1799 => (0x7c66_f22a_aacb_54a5, |r| limit_and_offset(r, 2, 1)),
        // select_limit: offset_clause
        1801 => (0x29b5_797f_fd73_0e35, |r| {
            Ok(Value::Limit {
                offset: r.node(1)?,
                count: None,
                option: 0,
            })
        }),
        // offset_clause: OFFSET select_offset_value
        1810 => (0xcc48_388e_3a70_ab47, top),
        // select_offset_value: a_expr
        1814 => (0xe963_95cd_c2fd_e247, top),
        // having_clause: HAVING a_expr
        1837 => (0x9113_5026_c13a_e4a7, top),
        // values_clause: values_clause ',' '(' expr_list ')'
        1855 => (0x91d2_d7e1_d4e0_2332, values_row),
        // opt_name_list: '(' name_list ')'
        1604 => (0xd2b3_15b0_9702_83d7, |r| Ok(Value::List(r.list(2)?))),
        // name_list: name_list ',' name
        2467 => (0x4e4b_623b_606d_cb78, attrs_append),
        // select_clause: simple_select
        1743 => (0x9113_5026_c13a_e4a7, top),
        // simple_select: SELECT opt_all_clause opt_target_list
        1745 => (0x5a6d_b6e1_b8fa_52e2, |r| simple_select(r, false)),
        // simple_select: values_clause
        1747 => (0x9113_5026_c13a_e4a7, top),
        // opt_with_clause: /* EMPTY */
        1768 => (0xf8ee_ad8a_b545_1b54, null),
        // into_clause: /* EMPTY */
        1770 => (0xb6f0_5cf7_ff18_9c86, null),
        // set_quantifier: /* EMPTY */
        1784 => (0xb02b_6c1e_060b_daa0, |_| Ok(Value::Int(0))),
        // opt_sort_clause: sort_clause
        1791 => (0x728e_0d00_0e99_dcf3, top),
        // opt_sort_clause: /* EMPTY */
        1792 => (0x1e2a_fd0a_a524_9ce8, nil),
        // sort_clause: ORDER BY sortby_list
        1793 => (0xd863_0378_0bf9_2833, top),
        // sortby_list: sortby
        1794 => (0x6d50_77ee_7de0_e14f, list1),
        // sortby: a_expr opt_asc_desc opt_nulls_order
        1797 => (0x9a8c_51b5_784b_e329, sort_by),
        // select_limit: limit_clause
        1800 => (0x54a2_d13b_0eee_a2ce, top),
        // limit_clause: LIMIT select_limit_value
        1804 => (0x6bde_211d_e6c9_c953, limit),
        // select_limit_value: a_expr
        1812 => (0xe963_95cd_c2fd_e247, top),
        // group_clause: GROUP_P BY set_quantifier group_by_list
        1824 => (0x9266_6d88_fbf4_19a3, group_by),
        // group_clause: /* EMPTY */
        1825 => (0x0321_6edd_97cb_a203, no_group),
        // group_by_list: group_by_item
        1826 => (0x0fda_94aa_d7e7_3ffc, list1),
        // group_by_list: group_by_list ',' group_by_item
        1827 => (0xb1dd_ab8e_1708_cd31, append),
        // group_by_item: a_expr
        1828 => (0xe963_95cd_c2fd_e247, top),
        // having_clause: /* EMPTY */
        1838 => (0x2ef6_8e2d_5a42_4abc, null),
        // opt_nowait_or_skip: NOWAIT
        1687 => (0x3982_fa3a_e6d4_d6c7, |_| Ok(Value::Wait(LockWait::Error))),
        // opt_nowait_or_skip: SKIP LOCKED
        1688 => (0xac62_f9ac_33a3_b982, |_| Ok(Value::Wait(LockWait::Skip))),
        // opt_nowait_or_skip: /*EMPTY*/
        1689 => (0xc3c7_bb04_9b6f_c556, |_| Ok(Value::Wait(LockWait::Block))),
        // opt_select_limit: select_limit
        1802 => (0x183e_a75d_9697_a31b, top),
        // opt_select_limit: /* EMPTY */
        1803 => (0xe8d5_d072_e25b_d677, null),
        // for_locking_clause: for_locking_items
        1839 => (0x1509_2582_214f_28d3, top),
        // for_locking_clause: FOR READ ONLY
        1840 => (0x5195_4352_6e6c_0588, nil),
        // opt_for_locking_clause: for_locking_clause
        1841 => (0x1509_2582_214f_28d3, top),
        // opt_for_locking_clause: /* EMPTY */
        1842 => (0x5195_4352_6e6c_0588, nil),
        // for_locking_items: for_locking_item
        1843 => (0x0fda_94aa_d7e7_3ffc, list1),
        // for_locking_items: for_locking_items for_locking_item
        1844 => (0x9ced_3910_be80_fdc0, append_second),
        // for_locking_item: for_locking_strength locked_rels_list opt_nowait_or_skip
        1845 => (0x0f78_dee3_a451_d908, locking_item),
        // for_locking_strength: FOR UPDATE
        1846 => (0x03dc_9e69_aa3b_5bc6, |_| {
            Ok(Value::Strength(LockStrength::ForUpdate))
        }),
        // for_locking_strength: FOR NO KEY UPDATE
        1847 => (0xcda1_dc5c_91e1_a342, |_| {
            Ok(Value::Strength(LockStrength::ForNoKeyUpdate))
        }),
        // for_locking_strength: FOR SHARE
        1848 => (0x8e85_c491_af99_336a, |_| {
            Ok(Value::Strength(LockStrength::ForShare))
        }),
        // for_locking_strength: FOR KEY SHARE
        1849 => (0x64df_b057_434d_45db, |_| {
            Ok(Value::Strength(LockStrength::ForKeyShare))
        }),
        // locked_rels_list: OF qualified_name_list
        1852 => (0xd863_0378_0bf9_2833, top),
        // locked_rels_list: /* EMPTY */
        1853 => (0x5195_4352_6e6c_0588, nil),
        // values_clause: VALUES '(' expr_list ')'
        1854 => (0x3037_617e_9420_4e91, values_clause),
        // from_clause: FROM from_list
        1856 => (0x1509_2582_214f_28d3, top),
        // from_clause: /* EMPTY */
        1857 => (0x1e2a_fd0a_a524_9ce8, nil),
        // from_list: table_ref
        1858 => (0x41fd_9d1b_bdab_ed5c, list1),
        // from_list: from_list ',' table_ref
        1859 => (0x6976_767c_5e07_8201, append),
        // table_ref: relation_expr opt_alias_clause
        1860 => (0x35dd_dca3_624f_7135, aliased_relation),
        // table_ref: func_table func_alias_clause
        1862 => (0x86e4_091c_e124_8a20, function_table),
        // table_ref: select_with_parens opt_alias_clause
        1866 => (0x3e36_ab5f_8f61_bde7, |r| subselect(r, false, 1, 2)),
        // table_ref: LATERAL_P select_with_parens opt_alias_clause
        1867 => (0xa2b8_3f93_88bc_e040, |r| subselect(r, true, 2, 3)),
        // table_ref: joined_table
        1868 => (0x14fd_3bb9_6f1d_61e0, top),
        // joined_table: table_ref CROSS JOIN table_ref
        1873 => (0xc074_2d9d_5b67_fbca, cross_join),
        // joined_table: table_ref join_type JOIN table_ref join_qual
        1874 => (0x26e2_ab46_39e5_0dab, typed_join),
        // joined_table: table_ref JOIN table_ref join_qual
        1875 => (0xe461_6ad1_6cd3_fe21, inner_join),
        // alias_clause: AS ColId '(' name_list ')'
        1878 => (0xe7be_9fd2_ff3e_ffb5, |r| alias_columns(r, 2, 4)),
        // alias_clause: AS ColId
        1879 => (0x59f2_2c8a_f16a_a2ef, |r| alias(r, 2)),
        // alias_clause: ColId '(' name_list ')'
        1880 => (0xe7be_9fd2_ff3e_ffb5, |r| alias_columns(r, 1, 3)),
        // alias_clause: ColId
        1881 => (0x59f2_2c8a_f16a_a2ef, |r| alias(r, 1)),
        // opt_alias_clause: alias_clause
        1882 => (0x9e57_90c4_a176_5385, top),
        // opt_alias_clause: /* EMPTY */
        1883 => (0xd843_f1a2_034c_c3a2, null),
        // func_alias_clause: alias_clause
        1886 => (0x5fd2_8df3_dcf9_cac1, func_alias),
        // join_type: LEFT opt_outer
        1892 => (0xa884_3c48_4bcd_af3d, |_| Ok(Value::Int(1))),
        // join_qual: ON a_expr
        1898 => (0x0daa_dfab_dabf_50ca, top),
        // relation_expr: qualified_name
        1899 => (0x0f6f_0ebf_dca7_954d, relation_expr),
        // relation_expr: extended_relation_expr
        1900 => (0x85ed_2683_fbb2_8bba, top),
        // extended_relation_expr: qualified_name '*'
        1901 => (0x26d2_afb7_97b0_b31a, |r| inherited(r, 1, true)),
        // extended_relation_expr: ONLY qualified_name
        1902 => (0x34c3_1b39_8084_38b7, |r| inherited(r, 2, false)),
        // extended_relation_expr: ONLY '(' qualified_name ')'
        1903 => (0x8a12_3667_9da8_c012, |r| inherited(r, 3, false)),
        // relation_expr_list: relation_expr
        1904 => (0x90a5_ec2d_34a9_259b, list1),
        // relation_expr_list: relation_expr_list ',' relation_expr
        1905 => (0xfa14_5ca9_09c6_40c8, append),
        // relation_expr_opt_alias: relation_expr
        1906 => (0x85ed_2683_fbb2_8bba, top),
        // relation_expr_opt_alias: relation_expr ColId
        1907 => (0xf8f3_3031_66db_d61c, |r| relation_alias(r, 2)),
        // relation_expr_opt_alias: relation_expr AS ColId
        1908 => (0xbc80_dca6_7913_6132, |r| relation_alias(r, 3)),
        // func_table: func_expr_windowless opt_ordinality
        1912 => (0x4eed_841e_01ab_f3fb, func_table),
        // opt_ordinality: /* EMPTY */
        1920 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // where_clause: WHERE a_expr
        1921 => (0x9113_5026_c13a_e4a7, top),
        // where_clause: /* EMPTY */
        1922 => (0x2ef6_8e2d_5a42_4abc, null),
        // where_or_current_clause: WHERE a_expr
        1923 => (0x9113_5026_c13a_e4a7, top),
        // where_or_current_clause: WHERE CURRENT_P OF cursor_name
        1924 => (0xdc38_ce0a_9533_f945, current_of),
        // where_or_current_clause: /*EMPTY*/
        1925 => (0x2ef6_8e2d_5a42_4abc, null),
        // Typename: SimpleTypename opt_array_bounds
        1964 => (0xc58b_b6eb_3ec8_28bf, typename),
        // opt_array_bounds: opt_array_bounds '[' ']'
        1970 => (0x3fc9_fa1e_7faf_0612, unbounded),
        // opt_array_bounds: /* EMPTY */
        1972 => (0x5be7_5729_4b12_8d74, nil),
        // SimpleTypename: GenericType
        1973 => (0x0cb0_b34c_e5bd_f9f3, top),
        // SimpleTypename: Numeric
        1974 => (0x0cb0_b34c_e5bd_f9f3, top),
        // SimpleTypename: Character
        1976 => (0x0cb0_b34c_e5bd_f9f3, top),
        // SimpleTypename: ConstDatetime
        1977 => (0x54ea_3776_f177_7e53, top),
        // GenericType: type_function_name opt_type_modifiers
        1986 => (0xa0fc_f20c_7374_334f, |r| generic_type(r, false)),
        // GenericType: type_function_name attrs opt_type_modifiers
        1987 => (0x9241_9142_11fe_2eae, |r| generic_type(r, true)),
        // opt_type_modifiers: '(' expr_list ')'
        1988 => (0xe3de_9162_4ac5_0277, |r| Ok(r.take(2))),
        // opt_type_modifiers: /* EMPTY */
        1989 => (0x5195_4352_6e6c_0588, nil),
        // Numeric: INT_P | INTEGER
        1990 | 1991 => (0x7ebf_d128_317b_820d, |r| system_type_at(r, "int4")),
        // Numeric: SMALLINT
        1992 => (0x5368_37ee_4981_2b57, |r| system_type_at(r, "int2")),
        // Numeric: BIGINT
        1993 => (0xc92a_6be6_f04b_95f1, |r| system_type_at(r, "int8")),
        // Numeric: REAL
        1994 => (0x8302_0db1_dbab_865a, |r| system_type_at(r, "float4")),
        // Numeric: FLOAT_P opt_float
        1995 => (0x4200_0292_403b_63d2, float_type),
        // Numeric: DOUBLE_P PRECISION
        1996 => (0x7ba9_7e0c_e6bc_f85c, |r| system_type_at(r, "float8")),
        // Numeric: DECIMAL_P | DEC | NUMERIC opt_type_modifiers
        1997..=1999 => (0x55bf_4d3a_f3d4_4c98, numeric_type),
        // Numeric: BOOLEAN_P
        2000 => (0xc94f_e884_77c5_e130, |r| system_type_at(r, "bool")),
        // opt_float: '(' Iconst ')'
        2001 => (0xe880_1e21_c8b6_510a, opt_float),
        // opt_float: /* EMPTY */
        2002 => (0x8c26_c4e7_1da5_2d7c, |r| {
            system_type(r, "float8".to_owned(), Vec::new(), -1)
        }),
        // Character: CharacterWithLength | CharacterWithoutLength
        2009 | 2010 => (0x23a8_122b_16a8_44c6, top),
        // CharacterWithLength: character '(' Iconst ')'
        2013 => (0x6cd1_8050_a87f_85ea, character_with_length),
        // CharacterWithoutLength: character
        2014 => (0xc45d_9c73_c295_41d2, character_without_length),
        // character: CHARACTER opt_varying | CHAR_P opt_varying
        2015 | 2016 => (0xa771_08d3_389e_366e, character),
        // character: VARCHAR
        2017 => (0x1463_e599_0389_59b1, |_| Ok(word("varchar"))),
        // opt_varying: VARYING
        2021 => (0xbecc_7a2e_167f_61d9, |_| Ok(Value::Bool(true))),
        // opt_varying: /* EMPTY */
        2022 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // ConstDatetime: TIMESTAMP opt_timezone
        2024 => (0x4ef3_5933_9f92_c2dc, timestamp),
        // opt_timezone: /* EMPTY */
        2030 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // a_expr: c_expr
        2048 => (0x9113_5026_c13a_e4a7, top),
        // a_expr: a_expr TYPECAST Typename
        2049 => (0xf291_a789_1854_d33d, type_cast),
        // a_expr: '-' a_expr
        2054 => (0x50eb_9947_0f67_cd77, negate),
        // a_expr: a_expr '+' a_expr
        2055 => (0x34ef_b0cc_0323_8888, |r| a_expr_op(r, "+")),
        // a_expr: a_expr '-' a_expr
        2056 => (0x94b8_110d_a054_53de, |r| a_expr_op(r, "-")),
        // a_expr: a_expr '*' a_expr
        2057 => (0x218d_c77a_5136_8b1d, |r| a_expr_op(r, "*")),
        // a_expr: a_expr '/' a_expr
        2058 => (0x25dc_16de_5219_d95c, |r| a_expr_op(r, "/")),
        // a_expr: a_expr '%' a_expr
        2059 => (0x2b46_abe5_3837_13b6, |r| a_expr_op(r, "%")),
        // a_expr: a_expr '<' a_expr
        2061 => (0x40e8_d732_92b6_8e93, |r| a_expr_op(r, "<")),
        // a_expr: a_expr '>' a_expr
        2062 => (0x03a0_38c5_bbe4_2bc1, |r| a_expr_op(r, ">")),
        // a_expr: a_expr '=' a_expr
        2063 => (0x8a20_32d0_a75b_2e2e, |r| a_expr_op(r, "=")),
        // a_expr: a_expr LESS_EQUALS a_expr
        2064 => (0x49ff_5b50_583e_4358, |r| a_expr_op(r, "<=")),
        // a_expr: a_expr GREATER_EQUALS a_expr
        2065 => (0x0dfb_6c26_8c24_8fa2, |r| a_expr_op(r, ">=")),
        // a_expr: a_expr NOT_EQUALS a_expr
        2066 => (0x9ded_22b4_57b1_9aff, |r| a_expr_op(r, "<>")),
        // a_expr: a_expr AND a_expr
        2069 => (0x9b8b_3cb2_7846_ac2b, and_expr),
        // a_expr: a_expr IS NULL_P
        2085 => (0x474b_94da_45eb_9c68, |r| null_test(r, 0)),
        // a_expr: a_expr IS NOT NULL_P
        2087 => (0x2ce6_900c_856e_049e, |r| null_test(r, 1)),
        // c_expr: columnref
        2140 => (0x9113_5026_c13a_e4a7, top),
        // c_expr: AexprConst
        2141 => (0x9113_5026_c13a_e4a7, top),
        // c_expr: PARAM opt_indirection
        2142 => (0x251d_c253_e0dc_bc54, param),
        // c_expr: '(' a_expr ')' opt_indirection
        2143 => (0x9592_5b42_d849_02b0, parenthesized),
        // c_expr: func_expr
        2145 => (0xcc48_388e_3a70_ab47, top),
        // func_application: func_name '(' ')'
        2154 => (0x299c_3568_049b_5c90, func_no_args),
        // func_application: func_name '(' func_arg_list opt_sort_clause ')'
        2155 => (0x568c_7c1f_de3b_fc0f, func_call),
        // func_application: func_name '(' DISTINCT func_arg_list opt_sort_clause ')'
        2159 => (0x3ec6_6a80_01a4_cbd9, func_distinct),
        // func_application: func_name '(' '*' ')'
        2160 => (0xcf2d_9dd1_bad0_1139, func_star),
        // func_expr: func_application within_group_clause filter_clause null_treatment over_clause
        2161 => (0x7591_e707_3cfc_29c2, func_expr),
        // func_expr: func_expr_common_subexpr
        2163 => (0xcc48_388e_3a70_ab47, top),
        // func_expr_windowless: func_application
        2164 => (0x9113_5026_c13a_e4a7, top),
        // func_expr_common_subexpr: CURRENT_TIMESTAMP
        2171 => (0x0be0_fa0f_61cc_cb63, current_timestamp),
        // within_group_clause: /* EMPTY */
        2256 => (0x1e2a_fd0a_a524_9ce8, nil),
        // filter_clause: /* EMPTY */
        2258 => (0x2ef6_8e2d_5a42_4abc, null),
        // null_treatment: /* EMPTY */
        2261 => (0xedb2_3297_52e7_f668, |_| Ok(Value::Int(0))),
        // window_clause: /* EMPTY */
        2263 => (0x1e2a_fd0a_a524_9ce8, nil),
        // over_clause: /* EMPTY */
        2269 => (0x7ae2_46f7_a59d_d753, null),
        // expr_list: a_expr
        2324 => (0x57a1_7057_3bfa_0539, list1),
        // expr_list: expr_list ',' a_expr
        2325 => (0x3f88_1f70_44bd_239a, append),
        // func_arg_list: func_arg_expr
        2326 => (0x57a1_7057_3bfa_0539, list1),
        // func_arg_list: func_arg_list ',' func_arg_expr
        2327 => (0x3f88_1f70_44bd_239a, append),
        // func_arg_expr: a_expr
        2328 => (0x0daa_dfab_dabf_50ca, top),
        // columnref: ColId
        2372 => (0xe7f0_4492_1ba8_ebf2, columnref),
        // columnref: ColId indirection
        2373 => (0x9b92_967c_258a_d5db, qualified_columnref),
        // indirection_el: '.' attr_name
        2374 => (0x7baf_b980_ab5f_c89c, field),
        // indirection: indirection indirection_el
        2381 => (0x23a9_e08f_dcd7_6a60, append_second),
        // indirection: indirection_el
        2380 => (0x0fda_94aa_d7e7_3ffc, list1),
        // opt_indirection: /* EMPTY */
        2382 => (0x1e2a_fd0a_a524_9ce8, nil),
        // opt_target_list: target_list
        2454 => (0x8af9_73ea_c57a_9113, top),
        // target_list: target_el
        2456 => (0x5aa0_8862_5693_2d5f, list1),
        // target_list: target_list ',' target_el
        2457 => (0xc5c0_8990_2dd2_681e, append),
        // target_el: a_expr AS ColLabel
        2458 => (0x0bea_7f6f_72c6_7f43, aliased_target_el),
        // target_el: a_expr
        2460 => (0xfe9d_afba_fed1_0593, target_el),
        // qualified_name: ColId
        2464 => (0x74ff_14c1_e4b9_74b6, qualified_name),
        // qualified_name_list: qualified_name
        2462 => (0x90a5_ec2d_34a9_259b, list1),
        // qualified_name_list: qualified_name_list ',' qualified_name
        2463 => (0x22a0_b30e_5ee4_da0a, append),
        // qualified_name: ColId indirection
        2465 => (0x1609_9d21_21a1_3cbe, dotted_relation),
        // name_list: name
        2466 => (0x2eeb_eadd_6516_86e3, func_name),
        // name: ColId
        2468 => (0xa007_892c_3e21_a49b, top),
        // attr_name: ColLabel
        2469 => (0xa007_892c_3e21_a49b, top),
        // func_name: type_function_name
        2471 => (0x2eeb_eadd_6516_86e3, func_name),
        // func_name: ColId indirection
        2472 => (0x2898_bc6a_e871_63c8, qualified_func_name),
        // AexprConst: Iconst
        2473 => (0xedd7_3fba_5686_550f, int_const),
        // AexprConst: FCONST
        2474 => (0x38e4_cd19_2237_3ce1, float_const),
        // AexprConst: Sconst
        2475 => (0xeb6d_7390_faf1_1cfe, string_const),
        // AexprConst: TRUE_P
        2483 => (0x8819_5c83_6cd1_1185, |r| bool_const(r, true)),
        // AexprConst: FALSE_P
        2484 => (0xeb1a_c717_bd55_2462, |r| bool_const(r, false)),
        // AexprConst: NULL_P
        2485 => (0x33c6_9495_fd52_87ee, null_const),
        // Iconst: ICONST
        2486 => (0x35a8_92e8_20e5_a06b, top),
        // Sconst: SCONST
        2487 => (0xa007_892c_3e21_a49b, top),
        // SignedIconst: Iconst
        2488 => (0xd710_1847_a287_d2cb, top),
        // SignedIconst: '+' Iconst
        2489 => (0x7192_1f1f_75bd_9188, |r| Ok(Value::Int(r.int(2)?))),
        // SignedIconst: '-' Iconst
        2490 => (0x39c0_f4c2_5e5c_17aa, negative_iconst),
        // ColId: IDENT
        2504 => (0xa007_892c_3e21_a49b, top),
        // ColId: unreserved_keyword
        2505 => (0x1d4d_f16c_54a7_2564, top),
        // ColId: col_name_keyword
        2506 => (0x0f87_a177_22a9_8584, top),
        // type_function_name: IDENT
        2507 => (0x2c4d_653c_2123_81fb, top),
        // type_function_name: unreserved_keyword | type_func_name_keyword
        2508 | 2509 => (0x1d4d_f16c_54a7_2564, top),
        // NonReservedWord: IDENT
        2510 => (0x2c4d_653c_2123_81fb, top),
        // NonReservedWord: unreserved_keyword
        2511 => (0x1d4d_f16c_54a7_2564, top),
        // NonReservedWord: col_name_keyword
        2512 => (0x0f87_a177_22a9_8584, top),
        // NonReservedWord: type_func_name_keyword
        2513 => (0x1d4d_f16c_54a7_2564, top),
        // ColLabel: IDENT
        2514 => (0xa007_892c_3e21_a49b, top),
        // ColLabel: type_func_name_keyword
        // ColLabel: unreserved_keyword
        2515 => (0x1d4d_f16c_54a7_2564, top),
        // ColLabel: col_name_keyword
        2516 => (0x0f87_a177_22a9_8584, top),
        2517 => (0x1d4d_f16c_54a7_2564, top),
        // ColLabel: reserved_keyword
        2518 => (0x0f87_a177_22a9_8584, top),
        // indirection_el: '.' '*'
        2375 => (0xa864_d7c4_008e_5bd6, |r| r.make(Node::AStar)),
        // target_el: '*'
        2461 => (0xc2da_74f3_2f6a_49d1, star_target),
        // a_expr: NOT a_expr | NOT_LA a_expr
        2071 | 2072 => (0xe57c_f45e_5110_04fc, not_expr),
        // a_expr: a_expr LIKE a_expr
        2073 => (0xedc0_00a0_773f_0e0e, |r| {
            pattern(r, AExprKind::Like, "~~", 1, 3, None)
        }),
        // a_expr: a_expr LIKE a_expr ESCAPE a_expr
        2074 => (0xdc32_dfa0_5e14_d7fd, |r| {
            pattern(r, AExprKind::Like, "~~", 1, 3, Some(5))
        }),
        // a_expr: a_expr NOT_LA LIKE a_expr
        2075 => (0x4827_17e9_39ad_bbd9, |r| {
            pattern(r, AExprKind::Like, "!~~", 1, 4, None)
        }),
        // a_expr: a_expr NOT_LA LIKE a_expr ESCAPE a_expr
        2076 => (0x698b_9093_bfb0_d17b, |r| {
            pattern(r, AExprKind::Like, "!~~", 1, 4, Some(6))
        }),
        // a_expr: a_expr ILIKE a_expr
        2077 => (0x02e0_9ca0_8d82_3fd1, |r| {
            pattern(r, AExprKind::ILike, "~~*", 1, 3, None)
        }),
        // a_expr: a_expr ILIKE a_expr ESCAPE a_expr
        2078 => (0x3704_f3b2_f198_9dc4, |r| {
            pattern(r, AExprKind::ILike, "~~*", 1, 3, Some(5))
        }),
        // a_expr: a_expr NOT_LA ILIKE a_expr
        2079 => (0x8db8_a28c_1383_d646, |r| {
            pattern(r, AExprKind::ILike, "!~~*", 1, 4, None)
        }),
        // a_expr: a_expr NOT_LA ILIKE a_expr ESCAPE a_expr
        2080 => (0xbbae_c21d_dd27_4c7e, |r| {
            pattern(r, AExprKind::ILike, "!~~*", 1, 4, Some(6))
        }),
        // a_expr: a_expr IS TRUE_P
        2090 => (0xb19d_da7b_c496_e4d8, |r| boolean_test(r, 0)),
        // a_expr: a_expr IS NOT TRUE_P
        2091 => (0xf441_3155_4bfb_fc1e, |r| boolean_test(r, 1)),
        // a_expr: a_expr IS FALSE_P
        2092 => (0xfa2f_4638_9413_7a53, |r| boolean_test(r, 2)),
        // a_expr: a_expr IS NOT FALSE_P
        2093 => (0xec31_2bd8_51a6_962f, |r| boolean_test(r, 3)),
        // a_expr: a_expr IS UNKNOWN
        2094 => (0x3e2c_f9fe_3d64_6bf4, |r| boolean_test(r, 4)),
        // a_expr: a_expr IS NOT UNKNOWN
        2095 => (0x2319_48aa_1f2f_f5e0, |r| boolean_test(r, 5)),
        // a_expr: a_expr IS DISTINCT FROM a_expr
        // b_expr: b_expr IS DISTINCT FROM b_expr
        2096 | 2136 => (0x7a51_6ad9_bf67_87c4, |r| {
            distinct(r, AExprKind::Distinct, 5)
        }),
        // a_expr: a_expr IS NOT DISTINCT FROM a_expr
        // b_expr: b_expr IS NOT DISTINCT FROM b_expr
        2097 | 2137 => (0x7b5e_aca6_ec6b_b09e, |r| {
            distinct(r, AExprKind::NotDistinct, 6)
        }),
        // a_expr: a_expr BETWEEN opt_asymmetric b_expr AND a_expr
        2098 => (0x5e03_bd17_fc12_1631, |r| {
            between(r, AExprKind::Between, "BETWEEN", 4)
        }),
        // a_expr: a_expr NOT_LA BETWEEN opt_asymmetric b_expr AND a_expr
        2099 => (0xaeca_d748_6ca9_47fe, |r| {
            between(r, AExprKind::NotBetween, "NOT BETWEEN", 5)
        }),
        // a_expr: a_expr BETWEEN SYMMETRIC b_expr AND a_expr
        2100 => (0xdeeb_22dd_507f_1734, |r| {
            between(r, AExprKind::BetweenSym, "BETWEEN SYMMETRIC", 4)
        }),
        // a_expr: a_expr NOT_LA BETWEEN SYMMETRIC b_expr AND a_expr
        2101 => (0x6906_acdd_f8ac_f37b, |r| {
            between(r, AExprKind::NotBetweenSym, "NOT BETWEEN SYMMETRIC", 5)
        }),
        // a_expr: a_expr IN_P select_with_parens
        2102 => (0x9cc9_24bc_857e_36ac, |r| in_subquery(r, 3)),
        // a_expr: a_expr IN_P '(' expr_list ')'
        2103 => (0x4af9_79be_2995_f8b5, |r| in_list(r, "=", 3)),
        // a_expr: a_expr NOT_LA IN_P select_with_parens
        2104 => (0xd001_4c0a_4ada_340f, not_in_subquery),
        // a_expr: a_expr NOT_LA IN_P '(' expr_list ')'
        2105 => (0x8aab_8242_89ae_8e75, |r| in_list(r, "<>", 4)),
        // a_expr: a_expr subquery_Op sub_type select_with_parens
        2106 => (0x33a0_8cdf_80cd_ea1e, quantified_subquery),
        // a_expr: a_expr subquery_Op sub_type '(' a_expr ')'
        2107 => (0x378b_9f1d_73e1_ea7e, quantified_array),
        // b_expr: c_expr
        2118 => (0xcc48_388e_3a70_ab47, top),
        // b_expr: b_expr TYPECAST Typename
        2119 => (0xb48b_5c2f_bd24_b71d, type_cast),
        // b_expr: '-' b_expr
        2121 => (0x50eb_9947_0f67_cd77, negate),
        // b_expr: b_expr '+' b_expr
        2122 => (0x34ef_b0cc_0323_8888, |r| a_expr_op(r, "+")),
        // b_expr: b_expr '-' b_expr
        2123 => (0x94b8_110d_a054_53de, |r| a_expr_op(r, "-")),
        // b_expr: b_expr '*' b_expr
        2124 => (0x218d_c77a_5136_8b1d, |r| a_expr_op(r, "*")),
        // b_expr: b_expr '/' b_expr
        2125 => (0x25dc_16de_5219_d95c, |r| a_expr_op(r, "/")),
        // b_expr: b_expr '%' b_expr
        2126 => (0x2b46_abe5_3837_13b6, |r| a_expr_op(r, "%")),
        // b_expr: b_expr '<' b_expr
        2128 => (0x40e8_d732_92b6_8e93, |r| a_expr_op(r, "<")),
        // b_expr: b_expr '>' b_expr
        2129 => (0x03a0_38c5_bbe4_2bc1, |r| a_expr_op(r, ">")),
        // b_expr: b_expr '=' b_expr
        2130 => (0x8a20_32d0_a75b_2e2e, |r| a_expr_op(r, "=")),
        // b_expr: b_expr LESS_EQUALS b_expr
        2131 => (0x49ff_5b50_583e_4358, |r| a_expr_op(r, "<=")),
        // b_expr: b_expr GREATER_EQUALS b_expr
        2132 => (0x0dfb_6c26_8c24_8fa2, |r| a_expr_op(r, ">=")),
        // b_expr: b_expr NOT_EQUALS b_expr
        2133 => (0x9ded_22b4_57b1_9aff, |r| a_expr_op(r, "<>")),
        // c_expr: case_expr
        2144 => (0xcc48_388e_3a70_ab47, top),
        // c_expr: select_with_parens
        2146 => (0x8ed7_e569_d7f6_39a6, |r| {
            sublink(r, 4, None, Vec::new(), 1)
        }),
        // c_expr: EXISTS select_with_parens
        2148 => (0x20c6_87c8_2aa5_1393, |r| {
            sublink(r, 0, None, Vec::new(), 2)
        }),
        // c_expr: ARRAY array_expr
        2150 => (0x44cf_f9b2_edb4_5aae, array_keyword),
        // c_expr: explicit_row
        2151 => (0x40bd_e38d_a078_a372, |r| row(r, 0)),
        // c_expr: implicit_row
        2152 => (0xf590_84f9_3e56_ad60, |r| row(r, 2)),
        // func_expr_common_subexpr: NULLIF '(' a_expr ',' a_expr ')'
        2198 => (0x6556_b1ce_482c_5a9d, null_if),
        // func_expr_common_subexpr: COALESCE '(' expr_list ')'
        2199 => (0x9c13_af2d_81c3_764f, coalesce),
        // func_expr_common_subexpr: GREATEST '(' expr_list ')'
        2200 => (0x207b_c88a_862a_42d4, |r| min_max(r, 0)),
        // func_expr_common_subexpr: LEAST '(' expr_list ')'
        2201 => (0x3544_18ec_271a_63de, |r| min_max(r, 1)),
        // explicit_row: ROW '(' expr_list ')'
        2294 => (0xe3de_9162_4ac5_0277, |r| Ok(r.take(3))),
        // explicit_row: ROW '(' ')'
        2295 => (0x5195_4352_6e6c_0588, nil),
        // implicit_row: '(' expr_list ',' a_expr ')'
        2296 => (0xb9b5_c8dc_5272_f482, implicit_row),
        // sub_type: ANY | SOME
        2297 | 2298 => (0x9c6d_4f8c_3ccc_f38a, |_| Ok(Value::Int(ANY_SUBLINK))),
        // sub_type: ALL
        2299 => (0xf8af_1203_96f6_0bed, |_| Ok(Value::Int(ALL_SUBLINK))),
        // all_Op: Op | MathOp
        2300 | 2301 => (0x6314_522d_4765_c4bb, top),
        // MathOp: '+'
        2302 => (0x4a3c_90e3_ece4_c231, |_| Ok(word("+"))),
        // MathOp: '-'
        2303 => (0x22c2_c803_3938_cb07, |_| Ok(word("-"))),
        // MathOp: '*'
        2304 => (0xd4da_e7d9_9f7c_db02, |_| Ok(word("*"))),
        // MathOp: '/'
        2305 => (0x090f_8a7a_da4d_945d, |_| Ok(word("/"))),
        // MathOp: '%'
        2306 => (0x47e3_4eaf_9d3d_476f, |_| Ok(word("%"))),
        // MathOp: '^'
        2307 => (0x8b09_5d4c_304a_db4e, |_| Ok(word("^"))),
        // MathOp: '<'
        2308 => (0x1a9c_8069_ae08_58a0, |_| Ok(word("<"))),
        // MathOp: '>'
        2309 => (0x4d72_4087_8780_322e, |_| Ok(word(">"))),
        // MathOp: '='
        2310 => (0x6ad5_5771_8df8_1dd7, |_| Ok(word("="))),
        // MathOp: LESS_EQUALS
        2311 => (0xd9e3_0f36_7978_a473, |_| Ok(word("<="))),
        // MathOp: GREATER_EQUALS
        2312 => (0xd183_4d07_f132_8ff5, |_| Ok(word(">="))),
        // MathOp: NOT_EQUALS
        2313 => (0xdafc_6a5f_3d38_08fa, |_| Ok(word("<>"))),
        // subquery_Op: all_Op
        2318 => (0x2eeb_eadd_6516_86e3, func_name),
        // subquery_Op: LIKE
        2320 => (0x3fa9_6167_5bdc_65a4, |r| operator_name(r, "~~")),
        // subquery_Op: NOT_LA LIKE
        2321 => (0xe3ab_a971_8608_e08f, |r| operator_name(r, "!~~")),
        // subquery_Op: ILIKE
        2322 => (0x11eb_dad1_4822_5b42, |r| operator_name(r, "~~*")),
        // subquery_Op: NOT_LA ILIKE
        2323 => (0x7b0a_c6b0_1689_ac7f, |r| operator_name(r, "!~~*")),
        // array_expr: '[' expr_list ']' | '[' array_expr_list ']'
        2335 | 2336 => (0xb79f_b37d_193d_027b, |r| array_expr(r, 2, 3)),
        // array_expr: '[' ']'
        2337 => (0xd4a3_720b_2bd0_4f1d, |r| array_expr(r, 0, 2)),
        // array_expr_list: array_expr
        2338 => (0x56e5_8d9d_b26d_d21c, list1),
        // array_expr_list: array_expr_list ',' array_expr
        2339 => (0xa7c8_56c2_e93e_24e1, append),
        // case_expr: CASE case_arg when_clause_list case_default END_P
        2364 => (0xd743_6ad9_12ac_4756, case_expr),
        // when_clause_list: when_clause
        2365 => (0x41fd_9d1b_bdab_ed5c, list1),
        // when_clause_list: when_clause_list when_clause
        2366 => (0x23a9_e08f_dcd7_6a60, append_second),
        // when_clause: WHEN a_expr THEN a_expr
        2367 => (0xf45a_2111_329a_fa60, when_clause),
        // case_default: ELSE a_expr
        2368 => (0xe963_95cd_c2fd_e247, top),
        // case_default: /*EMPTY*/
        // case_arg: /*EMPTY*/
        2369 | 2371 => (0x2ef6_8e2d_5a42_4abc, null),
        // case_arg: a_expr
        2370 => (0x9113_5026_c13a_e4a7, top),
        // window_clause: WINDOW window_definition_list
        2262 => (0x8af9_73ea_c57a_9113, top),
        // window_definition_list: window_definition
        2264 => (0xeac8_19b0_b535_df8b, list1),
        // window_definition_list: window_definition_list ',' window_definition
        2265 => (0x6150_09d9_c819_2a9a, append),
        // window_definition: ColId AS window_specification
        2266 => (0x7f2f_fbae_ad60_8dad, window_definition),
        // over_clause: OVER window_specification
        2267 => (0x32d9_9a8e_3f40_0ddb, top),
        // over_clause: OVER ColId
        2268 => (0x25a4_36e1_b37d_1b14, named_window),
        // window_specification: '(' opt_existing_window_name opt_partition_clause
        //     opt_sort_clause opt_frame_clause ')'
        2270 => (0x99f2_4dc4_0ce9_d941, window_specification),
        // opt_existing_window_name: ColId
        2271 => (0x6b50_4466_9c79_ccdb, top),
        // opt_existing_window_name: /*EMPTY*/
        2272 => (0x9a64_6afd_218c_483b, null),
        // opt_partition_clause: PARTITION BY expr_list
        2273 => (0xe048_9286_251e_1d53, |r| Ok(Value::List(r.list(3)?))),
        // opt_partition_clause: /*EMPTY*/
        2274 => (0x1e2a_fd0a_a524_9ce8, nil),
        // opt_frame_clause: /*EMPTY*/
        2278 => (0x35c1_7439_536a_f242, |_| {
            Ok(Value::Int(FRAMEOPTION_DEFAULTS))
        }),
        // IndexStmt: CREATE opt_unique INDEX opt_concurrently opt_single_name ON relation_expr
        //     access_method_clause '(' index_params ')' opt_include opt_unique_null_treatment
        //     opt_reloptions OptTableSpace where_clause
        1121 => (0x6cd7_1692_8d6b_b8a6, |r| index_stmt(r, false)),
        // IndexStmt: CREATE opt_unique INDEX opt_concurrently IF_P NOT EXISTS name ON
        //     relation_expr access_method_clause '(' index_params ')' opt_include
        //     opt_unique_null_treatment opt_reloptions OptTableSpace where_clause
        1122 => (0x437a_4fc8_8973_cd09, |r| index_stmt(r, true)),
        // opt_unique: UNIQUE
        1123 => (0xbecc_7a2e_167f_61d9, |_| Ok(Value::Bool(true))),
        // opt_unique: /*EMPTY*/
        1124 => (0xf9a7_c703_e0b2_bd02, |_| Ok(Value::Bool(false))),
        // opt_concurrently: CONCURRENTLY
        142 => (0x4c9c_028a_ecc7_96f9, |_| Ok(Value::Bool(true))),
        // opt_concurrently: /*EMPTY*/
        143 => (0x7f8f_6cf2_5081_4e42, |_| Ok(Value::Bool(false))),
        // opt_single_name: ColId
        138 => (0x2c4d_653c_2123_81fb, top),
        // opt_single_name: /* EMPTY */
        139 => (0x5c96_7c8f_b6f3_f67b, null),
        // access_method_clause: USING name
        1125 => (0x6314_522d_4765_c4bb, top),
        // access_method_clause: /*EMPTY*/ (DEFAULT_INDEX_TYPE, catalog/index.h)
        1126 => (0x202f_d559_f4ab_9579, |_| Ok(word("btree"))),
        // index_params: index_elem
        1127 => (0x4be8_6064_10a8_ae08, list1),
        // index_params: index_params ',' index_elem
        1128 => (0xc8c7_c20f_1a7c_4bb7, append),
        // index_elem_options: opt_collate opt_qualified_name opt_asc_desc opt_nulls_order
        1129 => (0xc089_d9b9_0004_b4f7, index_elem_options),
        // index_elem: ColId index_elem_options
        1131 => (0xf0ab_bf0d_3d6b_0d6f, index_column),
        // index_elem: func_expr_windowless index_elem_options
        1132 => (0x3685_cdc1_959f_df18, |r| index_expression(r, 1, 2)),
        // index_elem: '(' a_expr ')' index_elem_options
        1133 => (0xabe1_3773_138f_3433, |r| index_expression(r, 2, 4)),
        // opt_include: /* EMPTY */
        1135 => (0x1e2a_fd0a_a524_9ce8, nil),
        // opt_unique_null_treatment: /*EMPTY*/
        528 => (0x8a0b_e732_1a4e_5659, |_| Ok(Value::Bool(true))),
        // opt_reloptions: WITH reloptions
        391 => (0x8af9_73ea_c57a_9113, top),
        // opt_reloptions: /* EMPTY */
        392 => (0x1e2a_fd0a_a524_9ce8, nil),
        // AnalyzeStmt: analyze_keyword opt_utility_option_list opt_vacuum_relation_list
        1592 => (0x27a7_bfe3_9bd7_5470, analyze_stmt),
        // opt_utility_option_list: /* EMPTY */
        150 => (0x0d9c_7917_10b9_f554, nil),
        // vacuum_relation_list: vacuum_relation_list ',' vacuum_relation
        1608 => (0xf064_b863_0b2b_a661, append),
        // opt_vacuum_relation_list: /*EMPTY*/
        1610 => (0x1e2a_fd0a_a524_9ce8, nil),
        // opt_on_conflict: ON CONFLICT opt_conf_expr DO UPDATE SET set_clause_list where_clause
        1656 => (0x6908_bc90_437f_daba, |r| on_conflict(r, ONCONFLICT_UPDATE)),
        // opt_on_conflict: ON CONFLICT opt_conf_expr DO NOTHING
        1657 => (0x5264_107a_79b3_6406, |r| {
            on_conflict(r, ONCONFLICT_NOTHING)
        }),
        // opt_conf_expr: '(' index_params ')' where_clause
        1659 => (0x5923_030b_9217_2304, infer_index),
        // opt_conf_expr: ON CONSTRAINT name
        1660 => (0xf26a_e4af_e956_37d2, infer_constraint),
        // opt_conf_expr: /*EMPTY*/
        1661 => (0x2eb9_2f73_077f_a48f, null),
        // set_clause_list: set_clause_list ',' set_clause
        1692 => (0xd3fc_0cf0_12ea_3646, |r| {
            let mut list = r.list(1)?;
            list.extend(r.list(3)?);
            Ok(Value::List(list))
        }),
        _ => return None,
    })
}

fn parse_toplevel(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let list = r.list(1)?;
    *r.parsetree = Some(list.clone());
    Ok(Value::List(list))
}

/// gram.y's makeRawStmt: `stmt_len` 0 until updateRawStmtEnd.
fn raw_stmt(tree: &mut Tree, stmt: NodeId, stmt_location: i32) -> Result<NodeId, Refusal> {
    Ok(tree.push(Node::RawStmt {
        stmt: Some(stmt),
        stmt_location,
        stmt_len: 0,
    })?)
}

fn stmtmulti_next(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut list = r.list(1)?;
    if let Some(&last) = list.last() {
        // updateRawStmtEnd: a length already set stays ("select foo ;; select bar").
        let end = r.at(2)?;
        if let Node::RawStmt {
            stmt_location,
            stmt_len,
            ..
        } = r.tree.get_mut(last)?
            && *stmt_len <= 0
        {
            *stmt_len = end.checked_sub(*stmt_location).ok_or_else(fault)?;
        }
    }
    if let Some(stmt) = r.node(3)? {
        let at = r.at(3)?;
        list.push(raw_stmt(r.tree, stmt, at)?);
    }
    Ok(Value::List(list))
}

fn stmtmulti_first(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::List(match r.node(1)? {
        Some(stmt) => {
            let at = r.at(1)?;
            vec![raw_stmt(r.tree, stmt, at)?]
        }
        None => Vec::new(),
    }))
}

fn transaction(
    r: &mut Reduce<'_>,
    kind: TransactionStmtKind,
    options: Vec<NodeId>,
    chain: bool,
) -> Result<Value, Refusal> {
    Ok(Value::Node(Some(r.tree.push(Node::TransactionStmt {
        kind,
        options,
        savepoint_name: None,
        gid: None,
        chain,
        location: -1,
    })?)))
}

fn begin(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let options = r.list(3)?;
    transaction(r, TransactionStmtKind::Begin, options, false)
}

/// `START TRANSACTION transaction_mode_list_or_empty`: BEGIN's statement, kind TRANS_STMT_START.
fn start(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let options = r.list(3)?;
    transaction(r, TransactionStmtKind::Start, options, false)
}

/// `transaction_mode_item: ISOLATION LEVEL iso_level`: makeDefElem("transaction_isolation",
/// makeStringConst($3, @3), @1).
fn isolation_mode(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let level = r.string(3)?;
    let at = r.at(3)?;
    let arg = r.push(Node::AConst {
        val: Val::String(level),
        location: at,
    })?;
    let location = r.at(1)?;
    r.make(Node::DefElem {
        defnamespace: None,
        defname: "transaction_isolation".to_owned(),
        arg: Some(arg),
        defaction: 0,
        location,
    })
}

/// `transaction_mode_item: READ ONLY | READ WRITE | DEFERRABLE | NOT DEFERRABLE`:
/// makeDefElem(name, makeIntConst(on, @1), @1).
fn transaction_flag(r: &mut Reduce<'_>, name: &str, on: bool) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    let arg = r.push(Node::AConst {
        val: Val::Integer(i32::from(on)),
        location,
    })?;
    r.make(Node::DefElem {
        defnamespace: None,
        defname: name.to_owned(),
        arg: Some(arg),
        defaction: 0,
        location,
    })
}

/// `for_locking_item: for_locking_strength locked_rels_list opt_nowait_or_skip`.
fn locking_item(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let Value::Strength(strength) = r.take(1) else {
        return Err(fault());
    };
    let locked_rels = r.list(2)?;
    let Value::Wait(wait_policy) = r.take(3) else {
        return Err(fault());
    };
    r.make(Node::LockingClause {
        locked_rels,
        strength,
        wait_policy,
    })
}

/// `lappend($1, $2)`.
fn append_second(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut list = r.list(1)?;
    list.push(r.node(2)?.ok_or_else(fault)?);
    Ok(Value::List(list))
}

/// `set_rest: TRANSACTION transaction_mode_list`: VAR_SET_MULTI, 3, named "TRANSACTION".
fn set_transaction(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let args = r.list(2)?;
    r.make(Node::VariableSetStmt {
        kind: 3,
        name: Some("TRANSACTION".to_owned()),
        args,
        jumble_args: true,
        is_local: false,
        location: -1,
    })
}

fn end(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let chain = r.boolean(3)?;
    transaction(r, TransactionStmtKind::Commit, Vec::new(), chain)
}

fn rollback(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let chain = r.boolean(3)?;
    transaction(r, TransactionStmtKind::Rollback, Vec::new(), chain)
}

/// `$$ = $n` of the rule's last symbol: gram.c reads it as `yyvsp[0]` whatever `n` is, so every
/// rule with that C text shares one hash.
fn top(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(r.rhs.pop().unwrap_or(Value::Token(lex::Value::None)))
}

fn null(_: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::Node(None))
}

fn nil(_: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::List(Vec::new()))
}

fn update_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let with_clause = r.node(1)?;
    let relation = r.node(3)?;
    let target_list = r.list(5)?;
    let from_clause = r.list(6)?;
    let where_clause = r.node(7)?;
    let returning_clause = r.node(8)?;
    r.make(Node::UpdateStmt {
        relation,
        target_list,
        where_clause,
        from_clause,
        returning_clause,
        with_clause,
    })
}

fn delete_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let with_clause = r.node(1)?;
    let relation = r.node(4)?;
    let using_clause = r.list(5)?;
    let where_clause = r.node(6)?;
    let returning_clause = r.node(7)?;
    r.make(Node::DeleteStmt {
        relation,
        using_clause,
        where_clause,
        returning_clause,
        with_clause,
    })
}

fn returning_clause(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let options = r.list(2)?;
    let exprs = r.list(3)?;
    r.make(Node::ReturningClause { options, exprs })
}

fn returning_option(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let Value::ReturningKind(option) = r.take(1) else {
        return Err(fault());
    };
    let value = r.string(3)?;
    let location = r.at(1)?;
    r.make(Node::ReturningOption {
        option,
        value,
        location,
    })
}

/// `where_or_current_clause: WHERE CURRENT_P OF cursor_name`.
fn current_of(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let cursor_name = r.string(4)?;
    r.make(Node::CurrentOfExpr { cursor_name })
}

/// extended_relation_expr: the qualified_name at `n`, inheritance as written, no alias.
fn inherited(r: &mut Reduce<'_>, n: usize, with_children: bool) -> Result<Value, Refusal> {
    let relation = r.node(n)?.ok_or_else(fault)?;
    let Node::RangeVar { inh, alias, .. } = r.tree.get_mut(relation)? else {
        return Err(fault());
    };
    *inh = with_children;
    *alias = None;
    Ok(Value::Node(Some(relation)))
}

/// relation_expr_opt_alias with an alias: the ColId at `n` names the relation_expr.
fn relation_alias(r: &mut Reduce<'_>, n: usize) -> Result<Value, Refusal> {
    let relation = r.node(1)?.ok_or_else(fault)?;
    let aliasname = r.string(n)?;
    let to = r.push(Node::Alias {
        aliasname,
        colnames: Vec::new(),
    })?;
    let Node::RangeVar { alias, .. } = r.tree.get_mut(relation)? else {
        return Err(fault());
    };
    *alias = Some(to);
    Ok(Value::Node(Some(relation)))
}

fn set_clause(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let target = r.node(1)?.ok_or_else(fault)?;
    let value = r.node(3)?;
    let Node::ResTarget { val, .. } = r.tree.get_mut(target)? else {
        return Err(fault());
    };
    *val = value;
    Ok(Value::List(vec![target]))
}

/// set_target and insert_column_item: a ResTarget naming a column, its indirection through
/// check_indirection.
fn column_target(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    let indirection = r.list(2)?;
    check_indirection(r, &indirection)?;
    let location = r.at(1)?;
    r.make(Node::ResTarget {
        name: Some(name),
        indirection,
        val: None,
        location,
    })
}

fn relation_expr(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let relation = r.node(1)?.ok_or_else(fault)?;
    let Node::RangeVar { inh, alias, .. } = r.tree.get_mut(relation)? else {
        return Err(fault());
    };
    *inh = true;
    *alias = None;
    Ok(Value::Node(Some(relation)))
}

/// makeRangeVar.
fn range_var(schemaname: Option<String>, relname: String, location: i32) -> Node {
    Node::RangeVar {
        catalogname: None,
        schemaname,
        relname,
        inh: true,
        relpersistence: 'p',
        alias: None,
        location,
    }
}

fn qualified_name(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let relname = r.string(1)?;
    let location = r.at(1)?;
    r.make(range_var(None, relname, location))
}

/// makeSimpleA_Expr(AEXPR_OP, name, lexpr, rexpr, location).
fn simple_a_expr(
    r: &mut Reduce<'_>,
    name: &str,
    lexpr: Option<NodeId>,
    rexpr: Option<NodeId>,
    location: i32,
) -> Result<Value, Refusal> {
    let name = r.push(Node::String(name.to_owned()))?;
    r.make(Node::AExprOp {
        name: vec![name],
        lexpr,
        rexpr,
        location,
    })
}

/// `a_expr <op> a_expr`: makeSimpleA_Expr at the operator.
fn a_expr_op(r: &mut Reduce<'_>, name: &str) -> Result<Value, Refusal> {
    let lexpr = r.node(1)?;
    let rexpr = r.node(3)?;
    let location = r.at(2)?;
    simple_a_expr(r, name, lexpr, rexpr, location)
}

/// doNegate: a numeric constant takes the minus and the '-' sign's location; any other constant
/// still takes the location, then is negated by a '-' operator, as anything else is.
fn negate(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let n = r.node(2)?.ok_or_else(fault)?;
    let location = r.at(1)?;
    if let Node::AConst { val, location: at } = r.tree.get_mut(n)? {
        *at = location;
        match val {
            Val::Integer(v) => {
                *v = v.checked_neg().ok_or_else(fault)?;
                return Ok(Value::Node(Some(n)));
            }
            // doNegateFloat: past a leading '+', a '-' is stripped, else one is added.
            Val::Float(text) => {
                let digits = text.strip_prefix('+').unwrap_or(text);
                let negated = match digits.strip_prefix('-') {
                    Some(rest) => rest.to_owned(),
                    None => format!("-{digits}"),
                };
                *text = negated;
                return Ok(Value::Node(Some(n)));
            }
            Val::Boolean(_) | Val::String(_) => {}
        }
    }
    simple_a_expr(r, "-", None, Some(n), location)
}

/// `PARAM opt_indirection`: a ParamRef; one with indirection takes A_Indirection, not ported.
fn param(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let number = r.int(1)?;
    if !r.list(2)?.is_empty() {
        return Ok(Value::Unported);
    }
    let location = r.at(1)?;
    r.make(Node::ParamRef { number, location })
}

/// makeColumnRef(colname, NIL, location).
fn columnref(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    let location = r.at(1)?;
    let field = r.push(Node::String(name))?;
    r.make(Node::ColumnRef {
        fields: vec![field],
        location,
    })
}

/// `SELECT opt_all_clause opt_target_list ...` and `SELECT distinct_clause target_list ...`: the
/// distinct_clause's list when `distinct`.
fn simple_select(r: &mut Reduce<'_>, distinct: bool) -> Result<Value, Refusal> {
    let distinct_clause = if distinct { r.list(2)? } else { Vec::new() };
    let target_list = r.list(3)?;
    let into_clause = r.node(4)?;
    let from_clause = r.list(5)?;
    let where_clause = r.node(6)?;
    let (group_distinct, group_clause) = r.group(7)?;
    let having_clause = r.node(8)?;
    let window_clause = r.list(9)?;
    r.make(Node::SelectStmt(Box::new(SelectStmt {
        distinct_clause,
        target_list,
        into_clause,
        from_clause,
        where_clause,
        group_clause,
        group_distinct,
        having_clause,
        window_clause,
        ..SelectStmt::default()
    })))
}

fn no_group(_: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::Group {
        distinct: false,
        list: Vec::new(),
    })
}

/// `VALUES '(' expr_list ')'`: the row as a List node, the one element of valuesLists.
fn values_clause(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let row = r.list(3)?;
    let row = r.push(Node::List(row.into_iter().map(Some).collect()))?;
    r.make(Node::SelectStmt(Box::new(SelectStmt {
        values_lists: vec![row],
        ..SelectStmt::default()
    })))
}

/// `list_make1($1)`.
fn list1(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::List(vec![r.node(1)?.ok_or_else(fault)?]))
}

/// `lappend($1, $3)`.
fn append(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut list = r.list(1)?;
    list.push(r.node(3)?.ok_or_else(fault)?);
    Ok(Value::List(list))
}

/// `table_ref: relation_expr opt_alias_clause`.
fn aliased_relation(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let relation = r.node(1)?.ok_or_else(fault)?;
    let to = r.node(2)?;
    let Node::RangeVar { alias, .. } = r.tree.get_mut(relation)? else {
        return Err(fault());
    };
    *alias = to;
    Ok(Value::Node(Some(relation)))
}

/// `target_el: a_expr AS ColLabel`: a ResTarget named `$3`.
fn aliased_target_el(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let val = r.node(1)?;
    let name = r.string(3)?;
    let location = r.at(1)?;
    r.make(Node::ResTarget {
        name: Some(name),
        indirection: Vec::new(),
        val,
        location,
    })
}

/// `target_el: a_expr`: a ResTarget with no name.
fn target_el(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let val = r.node(1)?;
    let location = r.at(1)?;
    r.make(Node::ResTarget {
        name: None,
        indirection: Vec::new(),
        val,
        location,
    })
}

/// `insert_rest: SelectStmt` (no explicit column list).
fn insert_rest_all(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let select_stmt = r.node(1)?;
    r.make(Node::InsertStmt {
        relation: None,
        cols: Vec::new(),
        select_stmt,
        on_conflict_clause: None,
        returning_clause: None,
        with_clause: None,
        override_kind: 0,
    })
}

/// `insert_rest: '(' insert_column_list ')' SelectStmt`.
fn insert_rest(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let cols = r.list(2)?;
    let select_stmt = r.node(4)?;
    r.make(Node::InsertStmt {
        relation: None,
        cols,
        select_stmt,
        on_conflict_clause: None,
        returning_clause: None,
        with_clause: None,
        override_kind: 0,
    })
}

fn insert_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let with = r.node(1)?;
    let target = r.node(4)?;
    let stmt = r.node(5)?.ok_or_else(fault)?;
    let on_conflict = r.node(6)?;
    let returning = r.node(7)?;
    let Node::InsertStmt {
        relation,
        on_conflict_clause,
        returning_clause,
        with_clause,
        ..
    } = r.tree.get_mut(stmt)?
    else {
        return Err(fault());
    };
    *relation = target;
    *on_conflict_clause = on_conflict;
    *returning_clause = returning;
    *with_clause = with;
    Ok(Value::Node(Some(stmt)))
}

/// makeSQLValueFunction(SVFOP_CURRENT_TIMESTAMP, -1, @1); primnodes.h numbers that op 3.
fn current_timestamp(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    r.make(Node::SqlValueFunction {
        op: 3,
        typmod: -1,
        location,
    })
}

/// `table_ref: func_table func_alias_clause`: the alias and column definitions go on the
/// RangeFunction.
fn function_table(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let function = r.node(1)?.ok_or_else(fault)?;
    let Value::FuncAlias {
        alias: to_alias,
        coldeflist: to_coldeflist,
    } = r.take(2)
    else {
        return Err(fault());
    };
    let Node::RangeFunction {
        alias, coldeflist, ..
    } = r.tree.get_mut(function)?
    else {
        return Err(fault());
    };
    *alias = to_alias;
    *coldeflist = to_coldeflist;
    Ok(Value::Node(Some(function)))
}

/// `func_table: func_expr_windowless opt_ordinality`: one function, as `list_make2($1, NIL)`.
fn func_table(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let call = r.node(1)?;
    let ordinality = r.boolean(2)?;
    let pair = r.push(Node::List(vec![call, None]))?;
    r.make(Node::RangeFunction {
        lateral: false,
        ordinality,
        is_rowsfrom: false,
        functions: vec![pair],
        alias: None,
        coldeflist: Vec::new(),
    })
}

/// `func_application: func_name '(' func_arg_list opt_sort_clause ')'`.
fn func_call(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let funcname = r.list(1)?;
    let args = r.list(3)?;
    let agg_order = r.list(4)?;
    let location = r.at(1)?;
    r.make(Node::FuncCall(Box::new(FuncCall {
        funcname,
        args,
        agg_order,
        location,
        ..FuncCall::default()
    })))
}

/// `func_application: func_name '(' DISTINCT func_arg_list opt_sort_clause ')'`: marked agg_distinct.
fn func_distinct(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let funcname = r.list(1)?;
    let args = r.list(4)?;
    let agg_order = r.list(5)?;
    let location = r.at(1)?;
    r.make(Node::FuncCall(Box::new(FuncCall {
        funcname,
        args,
        agg_order,
        agg_distinct: true,
        location,
        ..FuncCall::default()
    })))
}

/// `func_application: func_name '(' '*' ')'`: no arguments, marked agg_star.
fn func_star(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let funcname = r.list(1)?;
    let location = r.at(1)?;
    r.make(Node::FuncCall(Box::new(FuncCall {
        funcname,
        agg_star: true,
        location,
        ..FuncCall::default()
    })))
}

/// `func_expr: func_application within_group_clause filter_clause null_treatment over_clause`.
/// WITHIN GROUP, with the refusals that check it, isn't ported.
fn func_expr(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let call = r.node(1)?.ok_or_else(fault)?;
    if !r.list(2)?.is_empty() {
        return Ok(Value::Unported);
    }
    let filter = r.node(3)?;
    let nulls = r.int(4)?;
    let window = r.node(5)?;
    let Node::FuncCall(n) = r.tree.get_mut(call)? else {
        return Err(fault());
    };
    n.agg_filter = filter;
    n.ignore_nulls = nulls;
    n.over = window;
    Ok(Value::Node(Some(call)))
}

/// `func_name: type_function_name`: `list_make1(makeString($1))`.
fn func_name(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    Ok(Value::List(vec![r.push(Node::String(name))?]))
}

/// `func_alias_clause: alias_clause`: `list_make2($1, NIL)`.
fn func_alias(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::FuncAlias {
        alias: r.node(1)?,
        coldeflist: Vec::new(),
    })
}

/// `alias_clause: [AS] ColId`, with the alias name at `name_pos`.
fn alias(r: &mut Reduce<'_>, name_pos: usize) -> Result<Value, Refusal> {
    let aliasname = r.string(name_pos)?;
    r.make(Node::Alias {
        aliasname,
        colnames: Vec::new(),
    })
}

/// `c_expr: '(' a_expr ')' opt_indirection`: the expression; with indirection, A_Indirection, not
/// ported.
fn parenthesized(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let expr = r.take(2);
    if !r.list(4)?.is_empty() {
        return Ok(Value::Unported);
    }
    Ok(expr)
}

/// makeStringConst.
fn string_const(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let s = r.string(1)?;
    let location = r.at(1)?;
    r.make(Node::AConst {
        val: Val::String(s),
        location,
    })
}

/// makeFloatConst: the literal's text.
fn float_const(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let s = r.string(1)?;
    let location = r.at(1)?;
    r.make(Node::AConst {
        val: Val::Float(s),
        location,
    })
}

/// select_no_parens' insertSelectOptions on the select_clause at `stmt`, with the with_clause,
/// sort, locking and limit clauses at the places the rule has them. Its refusals (a second ORDER
/// BY, OFFSET, LIMIT or WITH, and WITH TIES) aren't ported: such a statement declines as unported.
fn insert_select_options(
    r: &mut Reduce<'_>,
    with: Option<usize>,
    stmt: usize,
    sort: Option<usize>,
    locking: Option<usize>,
    limit: Option<usize>,
) -> Result<Value, Refusal> {
    let with = match with {
        Some(n) => r.node(n)?,
        None => None,
    };
    let stmt = r.node(stmt)?.ok_or_else(fault)?;
    let sort = match sort {
        Some(n) => r.list(n)?,
        None => Vec::new(),
    };
    let locking = match locking {
        Some(n) => r.list(n)?,
        None => Vec::new(),
    };
    let (offset, count, option) = match limit.map(|n| r.take(n)) {
        Some(Value::Limit {
            offset,
            count,
            option,
        }) => (offset, count, option),
        Some(Value::Node(None)) | None => (None, None, 0),
        Some(_) => return Err(fault()),
    };
    let Node::SelectStmt(n) = r.tree.get_mut(stmt)? else {
        return Err(fault());
    };
    let conflict = (!sort.is_empty() && !n.sort_clause.is_empty())
        || (offset.is_some() && n.limit_offset.is_some())
        || (count.is_some() && n.limit_count.is_some())
        || (with.is_some() && n.with_clause.is_some())
        || option != 0;
    if conflict {
        return Ok(Value::Unported);
    }
    if !sort.is_empty() {
        n.sort_clause = sort;
    }
    n.locking_clause.extend(locking);
    if offset.is_some() {
        n.limit_offset = offset;
    }
    if count.is_some() {
        n.limit_count = count;
    }
    n.limit_option = option;
    if with.is_some() {
        n.with_clause = with;
    }
    Ok(Value::Node(Some(stmt)))
}

/// parsenodes.h's FRAMEOPTION_DEFAULTS: FRAMEOPTION_RANGE | FRAMEOPTION_START_UNBOUNDED_PRECEDING
/// | FRAMEOPTION_END_CURRENT_ROW.
const FRAMEOPTION_DEFAULTS: i32 = 0x0002 | 0x0020 | 0x0400;

/// nodes.h's OnConflictAction.
const ONCONFLICT_NOTHING: i32 = 1;
const ONCONFLICT_UPDATE: i32 = 2;

/// `window_specification: '(' opt_existing_window_name opt_partition_clause opt_sort_clause
/// opt_frame_clause ')'`: a WindowDef at '('. Only the default frame is ported, so the frame is
/// FRAMEOPTION_DEFAULTS with no offsets.
fn window_specification(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let refname = r.opt_string(2)?;
    let partition_clause = r.list(3)?;
    let order_clause = r.list(4)?;
    let frame_options = r.int(5)?;
    let location = r.at(1)?;
    r.make(Node::WindowDef {
        name: None,
        refname,
        partition_clause,
        order_clause,
        frame_options,
        start_offset: None,
        end_offset: None,
        location,
    })
}

/// `over_clause: OVER ColId`: a WindowDef naming a WINDOW clause's window, at the name.
fn named_window(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(2)?;
    let location = r.at(2)?;
    r.make(Node::WindowDef {
        name: Some(name),
        refname: None,
        partition_clause: Vec::new(),
        order_clause: Vec::new(),
        frame_options: FRAMEOPTION_DEFAULTS,
        start_offset: None,
        end_offset: None,
        location,
    })
}

/// `window_definition: ColId AS window_specification`: the specification, named.
fn window_definition(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let to = r.string(1)?;
    let id = r.node(3)?.ok_or_else(fault)?;
    let Node::WindowDef { name, .. } = r.tree.get_mut(id)? else {
        return Err(fault());
    };
    *name = Some(to);
    Ok(Value::Node(Some(id)))
}

/// `CREATE opt_unique INDEX opt_concurrently [IF_P NOT EXISTS name | opt_single_name] ON
/// relation_expr ...`: the IF NOT EXISTS form's symbols sit three further on.
fn index_stmt(r: &mut Reduce<'_>, if_not_exists: bool) -> Result<Value, Refusal> {
    let shift = if if_not_exists { 3 } else { 0 };
    let at = |n: usize| n.checked_add(shift).ok_or_else(fault);
    let unique = r.boolean(2)?;
    let concurrent = r.boolean(4)?;
    let idxname = r.opt_string(at(5)?)?;
    let relation = r.node(at(7)?)?;
    let access_method = r.opt_string(at(8)?)?;
    let index_params = r.list(at(10)?)?;
    let index_including_params = r.list(at(12)?)?;
    let nulls_distinct = r.boolean(at(13)?)?;
    let options = r.list(at(14)?)?;
    let table_space = r.opt_string(at(15)?)?;
    let where_clause = r.node(at(16)?)?;
    r.make(Node::IndexStmt(Box::new(IndexStmt {
        idxname,
        relation,
        access_method,
        table_space,
        index_params,
        index_including_params,
        options,
        where_clause,
        unique,
        nulls_not_distinct: !nulls_distinct,
        concurrent,
        if_not_exists,
    })))
}

/// `index_elem_options: opt_collate opt_qualified_name opt_asc_desc opt_nulls_order`: an
/// IndexElem with no name, expression or location yet.
fn index_elem_options(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let collation = r.list(1)?;
    let opclass = r.list(2)?;
    let ordering = r.int(3)?;
    let nulls_ordering = r.int(4)?;
    r.make(Node::IndexElem {
        name: None,
        expr: None,
        indexcolname: None,
        collation,
        opclass,
        opclassopts: Vec::new(),
        ordering,
        nulls_ordering,
        location: 0,
    })
}

/// `index_elem: ColId index_elem_options`: the options' IndexElem, named, at the name.
fn index_column(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let column = r.string(1)?;
    let at = r.at(1)?;
    let id = r.node(2)?.ok_or_else(fault)?;
    let Node::IndexElem { name, location, .. } = r.tree.get_mut(id)? else {
        return Err(fault());
    };
    *name = Some(column);
    *location = at;
    Ok(Value::Node(Some(id)))
}

/// `index_elem: func_expr_windowless index_elem_options` and `'(' a_expr ')'
/// index_elem_options`: the options' IndexElem over the expression at `expr`, at @1.
fn index_expression(r: &mut Reduce<'_>, expr: usize, options: usize) -> Result<Value, Refusal> {
    let value = r.node(expr)?;
    let at = r.at(1)?;
    let id = r.node(options)?.ok_or_else(fault)?;
    let Node::IndexElem { expr, location, .. } = r.tree.get_mut(id)? else {
        return Err(fault());
    };
    *expr = value;
    *location = at;
    Ok(Value::Node(Some(id)))
}

/// `AnalyzeStmt: analyze_keyword opt_utility_option_list opt_vacuum_relation_list`: a
/// VacuumStmt that isn't VACUUM.
fn analyze_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let options = r.list(2)?;
    let rels = r.list(3)?;
    r.make(Node::VacuumStmt {
        options,
        rels,
        is_vacuumcmd: false,
    })
}

/// `ON CONFLICT opt_conf_expr DO NOTHING` and `... DO UPDATE SET set_clause_list where_clause`,
/// at ON.
fn on_conflict(r: &mut Reduce<'_>, action: i32) -> Result<Value, Refusal> {
    let infer = r.node(3)?;
    let (target_list, where_clause) = if action == ONCONFLICT_UPDATE {
        (r.list(7)?, r.node(8)?)
    } else {
        (Vec::new(), None)
    };
    let location = r.at(1)?;
    r.make(Node::OnConflictClause {
        action,
        infer,
        target_list,
        where_clause,
        location,
    })
}

/// `opt_conf_expr: '(' index_params ')' where_clause`: an InferClause at '('.
fn infer_index(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let index_elems = r.list(2)?;
    let where_clause = r.node(4)?;
    let location = r.at(1)?;
    r.make(Node::InferClause {
        index_elems,
        where_clause,
        conname: None,
        location,
    })
}

/// `opt_conf_expr: ON CONSTRAINT name`: an InferClause naming the constraint, at ON.
fn infer_constraint(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let conname = r.string(3)?;
    let location = r.at(1)?;
    r.make(Node::InferClause {
        index_elems: Vec::new(),
        where_clause: None,
        conname: Some(conname),
        location,
    })
}

/// parsenodes.h's SetOperation past SETOP_NONE, and SetQuantifier's SET_QUANTIFIER_ALL.
const SETOP_UNION: i32 = 1;
const SETOP_INTERSECT: i32 = 2;
const SETOP_EXCEPT: i32 = 3;
const SET_QUANTIFIER_ALL: i32 = 1;

/// `select_clause UNION|INTERSECT|EXCEPT set_quantifier select_clause`: makeSetOp(op, $3 ==
/// SET_QUANTIFIER_ALL, $1, $4).
fn set_operation(r: &mut Reduce<'_>, op: i32) -> Result<Value, Refusal> {
    let larg = r.node(1)?;
    let all = r.int(3)? == SET_QUANTIFIER_ALL;
    let rarg = r.node(4)?;
    r.make(Node::SelectStmt(Box::new(SelectStmt {
        op,
        all,
        larg,
        rarg,
        ..SelectStmt::default()
    })))
}

/// `select_limit: limit_clause offset_clause` and its reverse: the limit_clause's SelectLimit with
/// the OFFSET's value.
fn limit_and_offset(r: &mut Reduce<'_>, limit: usize, offset: usize) -> Result<Value, Refusal> {
    let Value::Limit { count, option, .. } = r.take(limit) else {
        return Err(fault());
    };
    Ok(Value::Limit {
        offset: r.node(offset)?,
        count,
        option,
    })
}

/// `values_clause: values_clause ',' '(' expr_list ')'`: the row appended to valuesLists.
fn values_row(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let stmt = r.node(1)?.ok_or_else(fault)?;
    let row = list_node(r, 4)?;
    let Node::SelectStmt(n) = r.tree.get_mut(stmt)? else {
        return Err(fault());
    };
    n.values_lists.push(row);
    Ok(Value::Node(Some(stmt)))
}

/// `WITH [RECURSIVE] cte_list`, at WITH.
fn with_clause(r: &mut Reduce<'_>, recursive: bool) -> Result<Value, Refusal> {
    let ctes = r.list(if recursive { 3 } else { 2 })?;
    let location = r.at(1)?;
    r.make(Node::WithClause {
        ctes,
        recursive,
        location,
    })
}

/// `name opt_name_list AS opt_materialized '(' PreparableStmt ')' opt_search_clause
/// opt_cycle_clause`; SEARCH and CYCLE aren't ported, so both are NULL here.
fn common_table_expr(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let ctename = r.string(1)?;
    let aliascolnames = r.list(2)?;
    let ctematerialized = r.int(4)?;
    let ctequery = r.node(6)?;
    if r.node(8)?.is_some() || r.node(9)?.is_some() {
        return Err(fault());
    }
    let location = r.at(1)?;
    r.make(Node::CommonTableExpr {
        ctename,
        aliascolnames,
        ctematerialized,
        ctequery,
        location,
    })
}

/// `sortby: a_expr opt_asc_desc opt_nulls_order`.
fn sort_by(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let node = r.node(1)?;
    let sortby_dir = r.int(2)?;
    let sortby_nulls = r.int(3)?;
    r.make(Node::SortBy {
        node,
        sortby_dir,
        sortby_nulls,
        use_op: Vec::new(),
        location: -1,
    })
}

/// `limit_clause: LIMIT select_limit_value`: LIMIT_OPTION_COUNT, 0.
fn limit(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::Limit {
        offset: None,
        count: r.node(2)?,
        option: 0,
    })
}

/// `group_clause: GROUP_P BY set_quantifier group_by_list`; SET_QUANTIFIER_DISTINCT is 2.
fn group_by(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let quantifier = r.int(3)?;
    let list = r.list(4)?;
    Ok(Value::Group {
        distinct: quantifier == 2,
        list,
    })
}

/// `table_ref: [LATERAL_P] select_with_parens opt_alias_clause`.
fn subselect(
    r: &mut Reduce<'_>,
    lateral: bool,
    query_pos: usize,
    alias_pos: usize,
) -> Result<Value, Refusal> {
    let subquery = r.node(query_pos)?;
    let alias = r.node(alias_pos)?;
    r.make(Node::RangeSubselect {
        lateral,
        subquery,
        alias,
    })
}

/// A JoinExpr with no USING (join_qual's USING form isn't ported).
fn join(
    r: &mut Reduce<'_>,
    jointype: i32,
    larg: Option<NodeId>,
    rarg: Option<NodeId>,
    quals: Option<NodeId>,
) -> Result<Value, Refusal> {
    r.make(Node::JoinExpr {
        jointype,
        is_natural: false,
        larg,
        rarg,
        using_clause: Vec::new(),
        join_using_alias: None,
        quals,
        alias: None,
        rtindex: 0,
    })
}

/// `table_ref CROSS JOIN table_ref`: JOIN_INNER, 0.
fn cross_join(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let larg = r.node(1)?;
    let rarg = r.node(4)?;
    join(r, 0, larg, rarg, None)
}

/// `table_ref join_type JOIN table_ref join_qual`.
fn typed_join(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let larg = r.node(1)?;
    let jointype = r.int(2)?;
    let rarg = r.node(4)?;
    let quals = r.node(5)?;
    join(r, jointype, larg, rarg, quals)
}

/// `table_ref JOIN table_ref join_qual`: JOIN_INNER.
fn inner_join(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let larg = r.node(1)?;
    let rarg = r.node(3)?;
    let quals = r.node(4)?;
    join(r, 0, larg, rarg, quals)
}

/// `alias_clause: [AS] ColId '(' name_list ')'`, with the alias at `name_pos` and columns at
/// `cols_pos`.
fn alias_columns(r: &mut Reduce<'_>, name_pos: usize, cols_pos: usize) -> Result<Value, Refusal> {
    let aliasname = r.string(name_pos)?;
    let colnames = r.list(cols_pos)?;
    r.make(Node::Alias {
        aliasname,
        colnames,
    })
}

/// makeAndExpr: an AND joins the BoolExpr of an AND on its left.
fn and_expr(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let left = r.node(1)?.ok_or_else(fault)?;
    let right = r.node(3)?.ok_or_else(fault)?;
    let location = r.at(2)?;
    if let Node::BoolExpr {
        boolop: BoolOp::And,
        args,
        ..
    } = r.tree.get_mut(left)?
    {
        args.push(right);
        return Ok(Value::Node(Some(left)));
    }
    r.make(Node::BoolExpr {
        boolop: BoolOp::And,
        args: vec![left, right],
        location,
    })
}

/// `a_expr IS [NOT] NULL_P`: IS_NULL (0) or IS_NOT_NULL (1).
fn null_test(r: &mut Reduce<'_>, nulltesttype: i32) -> Result<Value, Refusal> {
    let arg = r.node(1)?;
    let location = r.at(2)?;
    r.make(Node::NullTest {
        arg,
        nulltesttype,
        argisrow: false,
        location,
    })
}

/// `ColId indirection` as a name list: the name, then the indirection's elements (field names
/// and `*`; subscripts aren't ported).
fn dotted(r: &mut Reduce<'_>) -> Result<Vec<NodeId>, Refusal> {
    let name = r.string(1)?;
    let rest = r.list(2)?;
    let mut names = vec![r.push(Node::String(name))?];
    names.extend(rest);
    Ok(names)
}

/// `columnref: ColId indirection`: makeColumnRef with field selection, a `*` only last.
fn qualified_columnref(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    let fields = dotted(r)?;
    check_indirection(r, &fields)?;
    r.make(Node::ColumnRef { fields, location })
}

/// `func_name: ColId indirection`: check_func_name(lcons(makeString($1), $2)).
fn qualified_func_name(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let names = dotted(r)?;
    check_names(r, &names)?;
    Ok(Value::List(names))
}

/// `indirection_el: '.' attr_name`: makeString($2).
fn field(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(2)?;
    r.make(Node::String(name))
}

/// `qualified_name: ColId indirection`: makeRangeVarFromQualifiedName, after
/// check_qualified_name. Its refusal of more than three names isn't ported: such a name declines
/// as unported.
fn dotted_relation(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    let rest = r.list(2)?;
    check_names(r, &rest)?;
    let location = r.at(1)?;
    let mut names = Vec::with_capacity(rest.len());
    for id in rest {
        match r.tree.get(id)? {
            Node::String(s) => names.push(s.clone()),
            _ => return Err(fault()),
        }
    }
    let (catalogname, schemaname, relname) = match <[String; 1]>::try_from(names) {
        Ok([relname]) => (None, name, relname),
        Err(names) => match <[String; 2]>::try_from(names) {
            Ok([schema, relname]) => (Some(name), schema, relname),
            Err(_) => return Ok(Value::Unported),
        },
    };
    r.make(Node::RangeVar {
        catalogname,
        schemaname: Some(schemaname),
        relname,
        inh: true,
        relpersistence: 'p',
        alias: None,
        location,
    })
}

/// makeBoolAConst(value, @1).
fn bool_const(r: &mut Reduce<'_>, value: bool) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    r.make(Node::AConst {
        val: Val::Boolean(value),
        location,
    })
}

/// makeNullAConst(@1).
fn null_const(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    r.make(Node::NullConst { location })
}

/// makeIntConst.
fn int_const(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let v = r.int(1)?;
    let location = r.at(1)?;
    r.make(Node::AConst {
        val: Val::Integer(v),
        location,
    })
}

/// A C string constant an action returns (`$$ = "on"`).
fn word(s: &'static str) -> Value {
    Value::Token(lex::Value::Keyword(s))
}

/// `makeString($1)` of a rule's one symbol (columnElem, copy_generic_opt_arg).
fn make_string(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let s = r.string(1)?;
    r.make(Node::String(s))
}

/// `any_name: ColId`: list_make1(makeString($1)).
fn any_name(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    Ok(Value::List(vec![r.push(Node::String(name))?]))
}

/// `$n`, a List, as an element of another List.
fn list_node(r: &mut Reduce<'_>, n: usize) -> Result<NodeId, Refusal> {
    let items = r.list(n)?;
    r.push(Node::List(items.into_iter().map(Some).collect()))
}

/// `any_name_list: any_name`: list_make1 of a name list.
fn any_name_list(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(Value::List(vec![list_node(r, 1)?]))
}

/// `any_name_list: any_name_list ',' any_name`: lappend of a name list.
fn any_name_append(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut list = r.list(1)?;
    list.push(list_node(r, 3)?);
    Ok(Value::List(list))
}

/// `ColQualList: ColQualList ColConstraint`: lappend($1, $2).
fn qual_append(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut list = r.list(1)?;
    list.push(r.node(2)?.ok_or_else(fault)?);
    Ok(Value::List(list))
}

/// `DROP object_type_any_name IF_P EXISTS any_name_list opt_drop_behavior`.
fn drop_if_exists(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let remove_type = r.int(2)?;
    let objects = r.list(5)?;
    let behavior = r.int(6)?;
    r.make(Node::DropStmt {
        objects,
        remove_type,
        behavior,
        missing_ok: true,
        concurrent: false,
    })
}

/// `TRUNCATE opt_table relation_expr_list opt_restart_seqs opt_drop_behavior`.
fn truncate_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let relations = r.list(3)?;
    let restart_seqs = r.boolean(4)?;
    let behavior = r.int(5)?;
    r.make(Node::TruncateStmt {
        relations,
        restart_seqs,
        behavior,
    })
}

/// SystemTypeName (pg_catalog's type `name`) with its typmods, at `location`.
fn system_type(
    r: &mut Reduce<'_>,
    name: String,
    typmods: Vec<NodeId>,
    location: i32,
) -> Result<Value, Refusal> {
    let names = vec![
        r.push(Node::String("pg_catalog".to_owned()))?,
        r.push(Node::String(name))?,
    ];
    r.make(Node::TypeName {
        names,
        type_oid: 0,
        setof: false,
        pct_type: false,
        typmods,
        typemod: -1,
        array_bounds: Vec::new(),
        location,
    })
}

/// SystemTypeName at @1 (`Numeric: INT_P`, `BIGINT`, ConstDatetime).
fn system_type_at(r: &mut Reduce<'_>, name: &str) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    system_type(r, name.to_owned(), Vec::new(), location)
}

/// `ConstDatetime: TIMESTAMP opt_timezone`.
fn timestamp(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = if r.boolean(2)? {
        "timestamptz"
    } else {
        "timestamp"
    };
    system_type_at(r, name)
}

/// `character: CHAR_P opt_varying`.
fn character(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    Ok(word(if r.boolean(2)? { "varchar" } else { "bpchar" }))
}

/// `Numeric: FLOAT_P opt_float`.
fn float_type(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    let id = r.node(2)?.ok_or_else(fault)?;
    let Node::TypeName { location: at, .. } = r.tree.get_mut(id)? else {
        return Err(fault());
    };
    *at = location;
    Ok(Value::Node(Some(id)))
}

/// `opt_float: '(' Iconst ')'`: PG 19 IEEE precision bounds (1..=24 -> float4, 25..=53 -> float8).
fn opt_float(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let precision = r.int(2)?;
    if precision < 1 {
        return Err(r.refuse(
            INVALID_PARAMETER_VALUE,
            2,
            "precision for type float must be at least 1 bit",
        ));
    }
    if precision <= 24 {
        return system_type(r, "float4".to_owned(), Vec::new(), -1);
    }
    if precision <= 53 {
        return system_type(r, "float8".to_owned(), Vec::new(), -1);
    }
    Err(r.refuse(
        INVALID_PARAMETER_VALUE,
        2,
        "precision for type float must be less than 54 bits",
    ))
}

/// `Numeric: DECIMAL_P | DEC | NUMERIC opt_type_modifiers`.
fn numeric_type(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let typmods = r.list(2)?;
    let location = r.at(1)?;
    system_type(r, "numeric".to_owned(), typmods, location)
}

/// `CharacterWithoutLength: character`: char defaults to char(1), varchar has no length limit.
fn character_without_length(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    let location = r.at(1)?;
    let typmods = if name == "bpchar" {
        vec![r.push(Node::AConst {
            val: Val::Integer(1),
            location: -1,
        })?]
    } else {
        Vec::new()
    };
    system_type(r, name, typmods, location)
}

/// `CharacterWithLength: character '(' Iconst ')'`: the length a typmod, makeIntConst at @3.
fn character_with_length(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    let length = r.int(3)?;
    let at = r.at(3)?;
    let location = r.at(1)?;
    let typmod = r.push(Node::AConst {
        val: Val::Integer(length),
        location: at,
    })?;
    system_type(r, name, vec![typmod], location)
}

/// `Typename: SimpleTypename opt_array_bounds`.
fn typename(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let id = r.node(1)?.ok_or_else(fault)?;
    let bounds = r.list(2)?;
    let Node::TypeName { array_bounds, .. } = r.tree.get_mut(id)? else {
        return Err(fault());
    };
    *array_bounds = bounds;
    Ok(Value::Node(Some(id)))
}

/// `opt_array_bounds '[' ']'`: `lappend($1, makeInteger(-1))`.
fn unbounded(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut bounds = r.list(1)?;
    bounds.push(r.push(Node::Integer(-1))?);
    Ok(Value::List(bounds))
}

/// `columnDef`. SplitColQualList keeps the Constraints and takes out a COLLATE clause; only
/// ColConstraintElem's ported rules reach ColQualList, so every element is a Constraint.
fn column_def(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let colname = r.string(1)?;
    let type_name = r.node(2)?;
    let storage_name = r.opt_string(3)?;
    let compression = r.opt_string(4)?;
    let fdwoptions = r.list(5)?;
    let constraints = r.list(6)?;
    let location = r.at(1)?;
    r.make(Node::ColumnDef(Box::new(ColumnDef {
        colname: Some(colname),
        type_name,
        compression,
        is_local: true,
        storage_name,
        constraints,
        fdwoptions,
        location,
        ..ColumnDef::default()
    })))
}

/// `ColConstraintElem: NOT NULL_P opt_no_inherit`; parsenodes.h numbers CONSTR_NOTNULL 1.
fn not_null(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let is_no_inherit = r.boolean(3)?;
    let location = r.at(1)?;
    r.make(Node::Constraint(Box::new(Constraint {
        contype: 1,
        is_no_inherit,
        is_enforced: true,
        initially_valid: true,
        location,
        ..Constraint::default()
    })))
}

/// `ConstraintElem: PRIMARY KEY '(' columnList ...`; CONSTR_PRIMARY is 6.
fn primary_key(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    let keys = r.list(4)?;
    let without_overlaps = r.boolean(5)?;
    let including = r.list(7)?;
    let options = r.list(8)?;
    let indexspace = r.opt_string(9)?;
    let bits = r.int(10)?;
    let cas = cas_bits(r, bits, 10, "PRIMARY KEY", false)?;
    r.make(Node::Constraint(Box::new(Constraint {
        contype: 6,
        deferrable: cas.deferrable,
        initdeferred: cas.initdeferred,
        keys,
        without_overlaps,
        including,
        options,
        indexspace,
        location,
        ..Constraint::default()
    })))
}

/// `ConstraintElem: FOREIGN KEY '(' columnList optionalPeriodName ')' REFERENCES qualified_name
/// opt_column_and_period_list key_match key_actions ConstraintAttributeSpec`; CONSTR_FOREIGN is 9.
fn foreign_key(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    let mut fk_attrs = r.list(4)?;
    let fk_period = r.node(5)?;
    let pktable = r.node(8)?;
    let Value::ColumnsAndPeriod {
        columns: mut pk_attrs,
        period: pk_period,
    } = r.take(9)
    else {
        return Err(fault());
    };
    let fk_matchtype = r.char(10)?;
    let Value::KeyActions { update, delete } = r.take(11) else {
        return Err(fault());
    };
    let bits = r.int(12)?;
    let cas = cas_bits(r, bits, 12, "FOREIGN KEY", true)?;
    let fk_with_period = fk_period.is_some();
    fk_attrs.extend(fk_period);
    let pk_with_period = pk_period.is_some();
    pk_attrs.extend(pk_period);
    r.make(Node::Constraint(Box::new(Constraint {
        contype: 9,
        deferrable: cas.deferrable,
        initdeferred: cas.initdeferred,
        is_enforced: cas.is_enforced,
        skip_validation: cas.not_valid,
        initially_valid: !cas.not_valid,
        pktable,
        fk_attrs,
        pk_attrs,
        fk_with_period,
        pk_with_period,
        fk_matchtype,
        fk_upd_action: update.action,
        fk_del_action: delete.action,
        fk_del_set_cols: delete.cols,
        location,
        ..Constraint::default()
    })))
}

/// `TableConstraint: CONSTRAINT name ConstraintElem`: the element's constraint, named, at CONSTRAINT.
fn named_constraint(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let conname = r.string(2)?;
    let location = r.at(1)?;
    let def = r.node(3)?.ok_or_else(fault)?;
    let Node::Constraint(constraint) = r.tree.get_mut(def)? else {
        return Err(fault());
    };
    constraint.conname = Some(conname);
    constraint.location = location;
    Ok(Value::Node(Some(def)))
}

/// A key_action's KeyAction.
fn key_action(action: char, cols: Vec<NodeId>) -> Value {
    Value::KeyAction(KeyAction { action, cols })
}

/// `key_update: ON UPDATE key_action`: a column list is ON DELETE's alone.
fn key_update(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let action = r.key_action(3)?;
    if action.cols.is_empty() {
        return Ok(Value::KeyAction(action));
    }
    let message = if action.action == 'n' {
        "a column list with SET NULL is only supported for ON DELETE actions"
    } else {
        "a column list with SET DEFAULT is only supported for ON DELETE actions"
    };
    Err(r.refuse(FEATURE_NOT_SUPPORTED, 1, message))
}

/// `ConstraintAttributeSpec: ConstraintAttributeSpec ConstraintAttributeElem`: the bits together,
/// refused 42601 at the element where they conflict.
fn constraint_attributes(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let spec = r.int(1)? | r.int(2)?;
    let both = |a: i32, b: i32| (spec & (a | b)) == (a | b);
    if both(CAS_NOT_DEFERRABLE, CAS_INITIALLY_DEFERRED) {
        return Err(r.refuse(
            SYNTAX_ERROR,
            2,
            "constraint declared INITIALLY DEFERRED must be DEFERRABLE",
        ));
    }
    if both(CAS_NOT_DEFERRABLE, CAS_DEFERRABLE)
        || both(CAS_INITIALLY_IMMEDIATE, CAS_INITIALLY_DEFERRED)
        || both(CAS_NOT_ENFORCED, CAS_ENFORCED)
    {
        return Err(r.refuse(SYNTAX_ERROR, 2, "conflicting constraint properties"));
    }
    Ok(Value::Int(spec))
}

/// The flags processCASbits sets on a constraint.
#[derive(Default)]
struct Cas {
    deferrable: bool,
    initdeferred: bool,
    is_enforced: bool,
    not_valid: bool,
}

/// processCASbits for PRIMARY KEY's and FOREIGN KEY's calls: both pass DEFERRABLE and INITIALLY
/// DEFERRED's flags, FOREIGN KEY's (`validates`) also NOT VALID's and ENFORCED's, neither NO
/// INHERIT's; a bit whose flag the call doesn't pass is refused 0A000 at `@n`.
fn cas_bits(
    r: &Reduce<'_>,
    bits: i32,
    n: usize,
    kind: &str,
    validates: bool,
) -> Result<Cas, Refusal> {
    let refuse = |what: &str| {
        r.refuse(
            FEATURE_NOT_SUPPORTED,
            n,
            format!("{kind} constraints cannot be marked {what}"),
        )
    };
    let mut cas = Cas {
        is_enforced: validates,
        ..Cas::default()
    };
    if (bits & (CAS_DEFERRABLE | CAS_INITIALLY_DEFERRED)) != 0 {
        cas.deferrable = true;
    }
    if (bits & CAS_INITIALLY_DEFERRED) != 0 {
        cas.initdeferred = true;
    }
    if (bits & CAS_NOT_VALID) != 0 {
        if !validates {
            return Err(refuse("NOT VALID"));
        }
        cas.not_valid = true;
    }
    if (bits & CAS_NO_INHERIT) != 0 {
        return Err(refuse("NO INHERIT"));
    }
    if (bits & CAS_NOT_ENFORCED) != 0 {
        if !validates {
            return Err(refuse("NOT ENFORCED"));
        }
        cas.is_enforced = false;
        cas.not_valid = true;
    }
    if (bits & CAS_ENFORCED) != 0 {
        if !validates {
            return Err(refuse("ENFORCED"));
        }
        cas.is_enforced = true;
    }
    Ok(cas)
}

/// `CREATE OptTemp TABLE qualified_name '(' OptTableElementList ')' ...`.
fn create_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let persistence = r.char(2)?;
    let relation = r.node(4)?.ok_or_else(fault)?;
    let table_elts = r.list(6)?;
    let inh_relations = r.list(8)?;
    let partspec = r.node(9)?;
    let access_method = r.opt_string(10)?;
    let options = r.list(11)?;
    let oncommit = r.int(12)?;
    let tablespacename = r.opt_string(13)?;
    let Node::RangeVar { relpersistence, .. } = r.tree.get_mut(relation)? else {
        return Err(fault());
    };
    *relpersistence = persistence;
    r.make(Node::CreateStmt(Box::new(CreateStmt {
        relation: Some(relation),
        table_elts,
        inh_relations,
        partspec,
        options,
        oncommit,
        tablespacename,
        access_method,
        ..CreateStmt::default()
    })))
}

/// `NumericOnly: SignedIconst`: makeInteger.
fn integer(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let v = r.int(1)?;
    r.make(Node::Integer(v))
}

/// makeDefElem($1, $arg, @1) (reloption_elem, copy_generic_opt_elem).
fn def_elem(r: &mut Reduce<'_>, arg: usize) -> Result<Value, Refusal> {
    let defname = r.string(1)?;
    let arg = r.node(arg)?;
    let location = r.at(1)?;
    r.make(Node::DefElem {
        defnamespace: None,
        defname,
        arg,
        defaction: 0,
        location,
    })
}

/// makeDefElem(name, arg, @1): the name its own token, where none is given.
fn def_elem_named(
    r: &mut Reduce<'_>,
    name: Option<&str>,
    arg: Option<NodeId>,
) -> Result<Value, Refusal> {
    let defname = match name {
        Some(name) => name.to_owned(),
        None => r.string(1)?,
    };
    let location = r.at(1)?;
    r.make(Node::DefElem {
        defnamespace: None,
        defname,
        arg,
        defaction: 0,
        location,
    })
}

/// `CreatedbStmt: CREATE DATABASE name opt_with createdb_opt_list`.
fn createdb_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let dbname = r.string(3)?;
    let options = r.list(5)?;
    r.make(Node::CreatedbStmt { dbname, options })
}

/// `createdb_opt_item: createdb_opt_name opt_equal opt_boolean_or_string`.
fn createdb_opt_string(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let defname = r.string(1)?;
    let arg_str = r.string(3)?;
    let location = r.at(1)?;
    let arg = Some(r.push(Node::String(arg_str))?);
    r.make(Node::DefElem {
        defnamespace: None,
        defname,
        arg,
        defaction: 0,
        location,
    })
}

/// `DropdbStmt: DROP DATABASE [IF EXISTS] name [[WITH] (drop_option_list)]`.
fn dropdb_stmt(
    r: &mut Reduce<'_>,
    name_pos: usize,
    missing_ok: bool,
    opts_pos: Option<usize>,
) -> Result<Value, Refusal> {
    let dbname = r.string(name_pos)?;
    let options = match opts_pos {
        Some(pos) => r.list(pos)?,
        None => Vec::new(),
    };
    r.make(Node::DropdbStmt {
        dbname,
        missing_ok,
        options,
    })
}

/// `vacuum_relation: relation_expr opt_name_list`: makeVacuumRelation($1, InvalidOid, $2).
fn vacuum_relation(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let relation = r.node(1)?;
    let va_cols = r.list(2)?;
    r.make(Node::VacuumRelation {
        relation,
        oid: 0,
        va_cols,
    })
}

/// `VACUUM opt_full opt_freeze opt_verbose opt_analyze opt_vacuum_relation_list`.
fn vacuum_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut options = Vec::new();
    for (n, defname) in [(2, "full"), (3, "freeze"), (4, "verbose"), (5, "analyze")] {
        if r.boolean(n)? {
            let location = r.at(n)?;
            options.push(r.push(Node::DefElem {
                defnamespace: None,
                defname: defname.to_owned(),
                arg: None,
                defaction: 0,
                location,
            })?);
        }
    }
    let rels = r.list(6)?;
    r.make(Node::VacuumStmt {
        options,
        rels,
        is_vacuumcmd: true,
    })
}

/// `alter_table_cmd: ADD_P TableConstraint`; AT_AddConstraint is 16.
fn add_constraint(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let def = r.node(2)?;
    r.make(Node::AlterTableCmd {
        subtype: 16,
        name: None,
        num: 0,
        newowner: None,
        def,
        behavior: 0,
        missing_ok: false,
        recurse: false,
    })
}

/// `ALTER TABLE relation_expr alter_table_cmds`; OBJECT_TABLE is 42.
fn alter_table(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let relation = r.node(3)?;
    let cmds = r.list(4)?;
    r.make(Node::AlterTableStmt {
        relation,
        cmds,
        objtype: 42,
        missing_ok: false,
    })
}

/// `COPY opt_binary qualified_name opt_column_list copy_from opt_program copy_file_name
/// copy_delimiter opt_with copy_options where_clause`, with its two refusals.
fn copy_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let binary = r.node(2)?;
    let relation = r.node(3)?;
    let attlist = r.list(4)?;
    let is_from = r.boolean(5)?;
    let is_program = r.boolean(6)?;
    let filename = r.opt_string(7)?;
    let delimiter = r.node(8)?;
    let user = r.list(10)?;
    let where_clause = r.node(11)?;
    if is_program && filename.is_none() {
        return Err(r.refuse(SYNTAX_ERROR, 8, "STDIN/STDOUT not allowed with PROGRAM"));
    }
    if !is_from && where_clause.is_some() {
        return Err(r.refuse(SYNTAX_ERROR, 11, "WHERE clause not allowed with COPY TO"));
    }
    let mut options: Vec<NodeId> = binary.into_iter().chain(delimiter).collect();
    options.extend(user);
    r.make(Node::CopyStmt {
        relation,
        query: None,
        attlist,
        is_from,
        is_program,
        filename,
        options,
        where_clause,
    })
}

/// `generic_set: var_name TO var_list` and `var_name '=' var_list`; VAR_SET_VALUE is 0.
fn generic_set(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    let args = r.list(3)?;
    let location = r.at(3)?;
    r.make(Node::VariableSetStmt {
        kind: 0,
        name: Some(name),
        args,
        jumble_args: false,
        is_local: false,
        location,
    })
}

/// `VariableSetStmt: SET set_rest`, `SET LOCAL set_rest` and `SET SESSION set_rest`: set_rest's
/// statement, `$n`, with is_local as the keyword says.
fn set_stmt(r: &mut Reduce<'_>, n: usize, local: bool) -> Result<Value, Refusal> {
    let stmt = r.node(n)?.ok_or_else(fault)?;
    let Node::VariableSetStmt { is_local, .. } = r.tree.get_mut(stmt)? else {
        return Err(fault());
    };
    *is_local = local;
    Ok(Value::Node(Some(stmt)))
}

/// A VariableSetStmt of VariableSetKind `kind` with no arguments, its location -1: generic_set's
/// DEFAULT (VAR_SET_DEFAULT, 1), generic_reset's var_name (VAR_RESET, 4) and ALL (VAR_RESET_ALL, 5).
fn set_kind(r: &mut Reduce<'_>, kind: i32, name: Option<String>) -> Result<Value, Refusal> {
    r.make(Node::VariableSetStmt {
        kind,
        name,
        args: Vec::new(),
        jumble_args: false,
        is_local: false,
        location: -1,
    })
}

/// `generic_set: var_name TO DEFAULT` and `var_name '=' DEFAULT`, or `generic_reset: var_name`.
fn named_set_kind(r: &mut Reduce<'_>, kind: i32) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    set_kind(r, kind, Some(name))
}

/// `var_name: var_name '.' ColId`: psprintf("%s.%s", $1, $3).
fn dotted_name(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let head = r.string(1)?;
    let tail = r.string(3)?;
    Ok(Value::Token(lex::Value::Str(
        format!("{head}.{tail}").into_bytes(),
    )))
}

/// `NumericOnly: FCONST`, `'+' FCONST` and `'-' FCONST`: makeFloat($n), negated as doNegateFloat
/// negates it (a leading '+' dropped, then a leading '-' stripped or one put in front).
fn float_value(r: &mut Reduce<'_>, n: usize, negate: bool) -> Result<Value, Refusal> {
    let text = r.string(n)?;
    let text = if negate {
        let v = text.strip_prefix('+').unwrap_or(&text);
        v.strip_prefix('-')
            .map_or_else(|| format!("-{v}"), str::to_owned)
    } else {
        text
    };
    r.make(Node::Float(text))
}

/// `SignedIconst: '-' Iconst`: `- $2` (ICONST is at most INT_MAX, so its negation is an int).
fn negative_iconst(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let v = r.int(2)?;
    Ok(Value::Int(v.checked_neg().ok_or_else(fault)?))
}

/// `var_value: NumericOnly`: makeAConst($1, @1), the Integer's or the Float's A_Const.
fn numeric_const(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let id = r.node(1)?.ok_or_else(fault)?;
    let location = r.at(1)?;
    let val = match r.tree.get(id)? {
        Node::Integer(v) => Val::Integer(*v),
        Node::Float(s) => Val::Float(s.clone()),
        _ => return Err(fault()),
    };
    r.make(Node::AConst { val, location })
}

/// `a_expr: a_expr TYPECAST Typename`: makeTypeCast($1, $3, @2).
fn type_cast(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let arg = r.node(1)?;
    let type_name = r.node(3)?;
    let location = r.at(2)?;
    r.make(Node::TypeCast {
        arg,
        type_name,
        location,
    })
}

/// `GenericType: type_function_name opt_type_modifiers` (makeTypeName) and `type_function_name
/// attrs opt_type_modifiers` (makeTypeNameFromNameList of `lcons(makeString($1), $2)`), typmods
/// and location @1 set.
fn generic_type(r: &mut Reduce<'_>, attrs: bool) -> Result<Value, Refusal> {
    let first = r.string(1)?;
    let mut names = vec![r.push(Node::String(first))?];
    let typmods = if attrs {
        names.extend(r.list(2)?);
        r.list(3)?
    } else {
        r.list(2)?
    };
    let location = r.at(1)?;
    r.make(Node::TypeName {
        names,
        type_oid: 0,
        setof: false,
        pct_type: false,
        typmods,
        typemod: -1,
        array_bounds: Vec::new(),
        location,
    })
}

/// `attrs: '.' attr_name`: list_make1(makeString($2)).
fn attrs_first(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(2)?;
    Ok(Value::List(vec![r.push(Node::String(name))?]))
}

/// `attrs: attrs '.' attr_name`: lappend($1, makeString($3)).
fn attrs_append(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut list = r.list(1)?;
    let name = r.string(3)?;
    list.push(r.push(Node::String(name))?);
    Ok(Value::List(list))
}

/// `func_application: func_name '(' ')'`: makeFuncCall($1, NIL, COERCE_EXPLICIT_CALL, @1).
fn func_no_args(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let funcname = r.list(1)?;
    let location = r.at(1)?;
    r.make(Node::FuncCall(Box::new(FuncCall {
        funcname,
        location,
        ..FuncCall::default()
    })))
}

/// `PartitionSpec: PARTITION BY ColId '(' part_params ')'`: parsePartitionStrategy, which refuses
/// a strategy other than list, range or hash (pg_strcasecmp) at @3.
fn partition_spec(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let strategy = match r.string(3)?.to_ascii_lowercase().as_str() {
        "list" => 'l',
        "range" => 'r',
        "hash" => 'h',
        _ => {
            return Err(r.refuse(
                INVALID_PARAMETER_VALUE,
                3,
                "unrecognized partitioning strategy",
            ));
        }
    };
    let part_params = r.list(5)?;
    let location = r.at(1)?;
    r.make(Node::PartitionSpec {
        strategy,
        part_params,
        location,
    })
}

/// `part_elem: ColId opt_collate opt_qualified_name`.
fn part_elem(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(1)?;
    let collation = r.list(2)?;
    let opclass = r.list(3)?;
    let location = r.at(1)?;
    r.make(Node::PartitionElem {
        name: Some(name),
        expr: None,
        collation,
        opclass,
        location,
    })
}

/// `VariableShowStmt: SHOW var_name`.
fn show_stmt(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let name = r.string(2)?;
    r.make(Node::VariableShowStmt { name: Some(name) })
}

/// `VariableShowStmt: SHOW ALL`: the name "all".
fn show_all(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    r.make(Node::VariableShowStmt {
        name: Some("all".to_owned()),
    })
}

/// primnodes.h's SubLinkType: sub_type's values.
const ALL_SUBLINK: i32 = 1;
const ANY_SUBLINK: i32 = 2;

/// `target_el: '*'`: a ResTarget of the ColumnRef `*`, both at the star.
fn star_target(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let location = r.at(1)?;
    let star = r.push(Node::AStar)?;
    let val = r.push(Node::ColumnRef {
        fields: vec![star],
        location,
    })?;
    r.make(Node::ResTarget {
        name: None,
        indirection: Vec::new(),
        val: Some(val),
        location,
    })
}

/// check_indirection: a `*` may only end an indirection, refused by parser_yyerror.
fn check_indirection(r: &Reduce<'_>, indirection: &[NodeId]) -> Result<(), Refusal> {
    let Some((_, before_last)) = indirection.split_last() else {
        return Ok(());
    };
    for &id in before_last {
        if matches!(r.tree.get(id)?, Node::AStar) {
            return Err(r.yyerror("improper use of \"*\""));
        }
    }
    Ok(())
}

/// check_func_name and check_qualified_name: every name a String, else parser_yyerror.
fn check_names(r: &Reduce<'_>, names: &[NodeId]) -> Result<(), Refusal> {
    for &id in names {
        if !matches!(r.tree.get(id)?, Node::String(_)) {
            return Err(r.yyerror("syntax error"));
        }
    }
    Ok(())
}

/// makeNotExpr($2, @1).
fn not_expr(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let arg = r.node(2)?.ok_or_else(fault)?;
    let location = r.at(1)?;
    r.make(Node::BoolExpr {
        boolop: BoolOp::Not,
        args: vec![arg],
        location,
    })
}

/// makeSimpleA_Expr of a kind past AEXPR_OP, its IN list's parentheses at `list` (0 for none).
fn a_expr_kind(
    r: &mut Reduce<'_>,
    kind: AExprKind,
    name: &str,
    lexpr: Option<NodeId>,
    rexpr: Option<NodeId>,
    list: (i32, i32),
    location: i32,
) -> Result<NodeId, Refusal> {
    let name = r.push(Node::String(name.to_owned()))?;
    r.push(Node::AExpr {
        kind,
        name: vec![name],
        lexpr,
        rexpr,
        rexpr_list_start: list.0,
        rexpr_list_end: list.1,
        location,
    })
}

/// `a_expr [NOT_LA] LIKE|ILIKE a_expr [ESCAPE a_expr]`: the pattern at `pattern`; with ESCAPE,
/// the pattern goes through makeFuncCall(SystemFuncName("like_escape"), ..., @2).
fn pattern(
    r: &mut Reduce<'_>,
    kind: AExprKind,
    name: &str,
    left: usize,
    pattern: usize,
    escape: Option<usize>,
) -> Result<Value, Refusal> {
    let lexpr = r.node(left)?;
    let location = r.at(2)?;
    let mut rexpr = r.node(pattern)?;
    if let Some(escape) = escape {
        let escape = r.node(escape)?.ok_or_else(fault)?;
        let funcname = system_func_name(r, "like_escape")?;
        rexpr = Some(r.push(Node::FuncCall(Box::new(FuncCall {
            funcname,
            args: rexpr.into_iter().chain([escape]).collect(),
            location,
            ..FuncCall::default()
        })))?);
    }
    let id = a_expr_kind(r, kind, name, lexpr, rexpr, (0, 0), location)?;
    Ok(Value::Node(Some(id)))
}

/// SystemFuncName: `pg_catalog.name`.
fn system_func_name(r: &mut Reduce<'_>, name: &str) -> Result<Vec<NodeId>, Refusal> {
    Ok(vec![
        r.push(Node::String("pg_catalog".to_owned()))?,
        r.push(Node::String(name.to_owned()))?,
    ])
}

/// `a_expr IS [NOT] TRUE_P|FALSE_P|UNKNOWN`: a BooleanTest at IS.
fn boolean_test(r: &mut Reduce<'_>, booltesttype: i32) -> Result<Value, Refusal> {
    let arg = r.node(1)?;
    let location = r.at(2)?;
    r.make(Node::BooleanTest {
        arg,
        booltesttype,
        location,
    })
}

/// `x IS [NOT] DISTINCT FROM y`, y at `right`: makeSimpleA_Expr(kind, "=", ..., @2).
fn distinct(r: &mut Reduce<'_>, kind: AExprKind, right: usize) -> Result<Value, Refusal> {
    let lexpr = r.node(1)?;
    let rexpr = r.node(right)?;
    let location = r.at(2)?;
    let id = a_expr_kind(r, kind, "=", lexpr, rexpr, (0, 0), location)?;
    Ok(Value::Node(Some(id)))
}

/// `a_expr [NOT_LA] BETWEEN [SYMMETRIC] b_expr AND a_expr`, the low bound at `low` and the high
/// two past it: the bounds as one List, `list_make2(low, high)`.
fn between(r: &mut Reduce<'_>, kind: AExprKind, name: &str, low: usize) -> Result<Value, Refusal> {
    let lexpr = r.node(1)?;
    let bounds = [r.node(low)?, r.node(low.checked_add(2).ok_or_else(fault)?)?];
    let location = r.at(2)?;
    let bounds = r.push(Node::List(bounds.to_vec()))?;
    let id = a_expr_kind(r, kind, name, lexpr, Some(bounds), (0, 0), location)?;
    Ok(Value::Node(Some(id)))
}

/// `a_expr [NOT_LA] IN_P '(' expr_list ')'`, '(' at `open`: AEXPR_IN of `name` over the List, the
/// parentheses its rexpr_list_start and rexpr_list_end.
fn in_list(r: &mut Reduce<'_>, name: &str, open: usize) -> Result<Value, Refusal> {
    let lexpr = r.node(1)?;
    let list = list_node(r, open.checked_add(1).ok_or_else(fault)?)?;
    let start = r.at(open)?;
    let end = r.at(open.checked_add(2).ok_or_else(fault)?)?;
    let location = r.at(2)?;
    let id = a_expr_kind(
        r,
        AExprKind::In,
        name,
        lexpr,
        Some(list),
        (start, end),
        location,
    )?;
    Ok(Value::Node(Some(id)))
}

/// A SubLink as gram.y makes one.
fn make_sublink(
    r: &mut Reduce<'_>,
    sub_link_type: i32,
    testexpr: Option<NodeId>,
    oper_name: Vec<NodeId>,
    subselect: Option<NodeId>,
    location: i32,
) -> Result<NodeId, Refusal> {
    r.push(Node::SubLink {
        sub_link_type,
        testexpr,
        oper_name,
        subselect,
        location,
    })
}

/// c_expr's `select_with_parens` (EXPR_SUBLINK) and `EXISTS select_with_parens`
/// (EXISTS_SUBLINK): the subquery at `select`, the SubLink at @1.
fn sublink(
    r: &mut Reduce<'_>,
    sub_link_type: i32,
    testexpr: Option<NodeId>,
    oper_name: Vec<NodeId>,
    select: usize,
) -> Result<Value, Refusal> {
    let subselect = r.node(select)?;
    let location = r.at(1)?;
    let id = make_sublink(r, sub_link_type, testexpr, oper_name, subselect, location)?;
    Ok(Value::Node(Some(id)))
}

/// `a_expr IN_P select_with_parens`: ANY_SUBLINK with no operator name (IN, not `= ANY`), at IN.
fn in_subquery(r: &mut Reduce<'_>, select: usize) -> Result<Value, Refusal> {
    let testexpr = r.node(1)?;
    let subselect = r.node(select)?;
    let location = r.at(2)?;
    let id = make_sublink(r, ANY_SUBLINK, testexpr, Vec::new(), subselect, location)?;
    Ok(Value::Node(Some(id)))
}

/// `a_expr NOT_LA IN_P select_with_parens`: the IN SubLink under a NOT, both at NOT.
fn not_in_subquery(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let testexpr = r.node(1)?;
    let subselect = r.node(4)?;
    let location = r.at(2)?;
    let link = make_sublink(r, ANY_SUBLINK, testexpr, Vec::new(), subselect, location)?;
    r.make(Node::BoolExpr {
        boolop: BoolOp::Not,
        args: vec![link],
        location,
    })
}

/// `a_expr subquery_Op sub_type select_with_parens`: a SubLink of sub_type's kind at the operator.
fn quantified_subquery(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let testexpr = r.node(1)?;
    let oper_name = r.list(2)?;
    let sub_link_type = r.int(3)?;
    let subselect = r.node(4)?;
    let location = r.at(2)?;
    let id = make_sublink(r, sub_link_type, testexpr, oper_name, subselect, location)?;
    Ok(Value::Node(Some(id)))
}

/// `a_expr subquery_Op sub_type '(' a_expr ')'`: makeA_Expr(AEXPR_OP_ANY or AEXPR_OP_ALL, $2, $1,
/// $5, @2).
fn quantified_array(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let lexpr = r.node(1)?;
    let name = r.list(2)?;
    let kind = if r.int(3)? == ANY_SUBLINK {
        AExprKind::OpAny
    } else {
        AExprKind::OpAll
    };
    let rexpr = r.node(5)?;
    let location = r.at(2)?;
    r.make(Node::AExpr {
        kind,
        name,
        lexpr,
        rexpr,
        rexpr_list_start: 0,
        rexpr_list_end: 0,
        location,
    })
}

/// subquery_Op's `LIKE`-family alternatives: list_make1(makeString(name)).
fn operator_name(r: &mut Reduce<'_>, name: &str) -> Result<Value, Refusal> {
    Ok(Value::List(vec![r.push(Node::String(name.to_owned()))?]))
}

/// makeAArrayExpr($elements, @1, @close): no elements when `elements` is 0.
fn array_expr(r: &mut Reduce<'_>, elements: usize, close: usize) -> Result<Value, Refusal> {
    let elements = if elements == 0 {
        Vec::new()
    } else {
        r.list(elements)?
    };
    let location = r.at(1)?;
    let list_end = r.at(close)?;
    r.make(Node::AArrayExpr {
        elements,
        list_start: location,
        list_end,
        location,
    })
}

/// `c_expr: ARRAY array_expr`: the outermost A_ArrayExpr's location moves to ARRAY.
fn array_keyword(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let id = r.node(2)?.ok_or_else(fault)?;
    let at = r.at(1)?;
    let Node::AArrayExpr { location, .. } = r.tree.get_mut(id)? else {
        return Err(fault());
    };
    *location = at;
    Ok(Value::Node(Some(id)))
}

/// `c_expr: explicit_row | implicit_row`: a RowExpr of the row's list, `row_format` as the
/// syntax gives it.
fn row(r: &mut Reduce<'_>, row_format: i32) -> Result<Value, Refusal> {
    let args = r.list(1)?;
    let location = r.at(1)?;
    r.make(Node::RowExpr {
        args,
        row_format,
        location,
    })
}

/// `implicit_row: '(' expr_list ',' a_expr ')'`: lappend($2, $4).
fn implicit_row(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let mut list = r.list(2)?;
    list.push(r.node(4)?.ok_or_else(fault)?);
    Ok(Value::List(list))
}

/// `NULLIF '(' a_expr ',' a_expr ')'`: makeSimpleA_Expr(AEXPR_NULLIF, "=", $3, $5, @1).
fn null_if(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let lexpr = r.node(3)?;
    let rexpr = r.node(5)?;
    let location = r.at(1)?;
    let id = a_expr_kind(r, AExprKind::NullIf, "=", lexpr, rexpr, (0, 0), location)?;
    Ok(Value::Node(Some(id)))
}

/// `COALESCE '(' expr_list ')'`.
fn coalesce(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let args = r.list(3)?;
    let location = r.at(1)?;
    r.make(Node::CoalesceExpr { args, location })
}

/// `GREATEST|LEAST '(' expr_list ')'`: MinMaxExpr of `op`.
fn min_max(r: &mut Reduce<'_>, op: i32) -> Result<Value, Refusal> {
    let args = r.list(3)?;
    let location = r.at(1)?;
    r.make(Node::MinMaxExpr { op, args, location })
}

/// `CASE case_arg when_clause_list case_default END_P`.
fn case_expr(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let arg = r.node(2)?;
    let args = r.list(3)?;
    let defresult = r.node(4)?;
    let location = r.at(1)?;
    r.make(Node::CaseExpr {
        arg,
        args,
        defresult,
        location,
    })
}

/// `WHEN a_expr THEN a_expr`.
fn when_clause(r: &mut Reduce<'_>) -> Result<Value, Refusal> {
    let expr = r.node(2)?;
    let result = r.node(4)?;
    let location = r.at(1)?;
    r.make(Node::CaseWhen {
        expr,
        result,
        location,
    })
}

/// The rule's `$$`: bison's default (`$$ = $1`, before any action) for a rule with no action, the
/// ported action's otherwise, and [`Value::Unported`] when the action isn't ported (or was ported
/// from a text that has since changed) or a value it reads came from such a rule.
fn act(rule: i32, mut r: Reduce<'_>) -> Result<Value, Refusal> {
    if r.rhs.contains(&Value::Unported) {
        return Ok(Value::Unported);
    }
    let Some(hash) = usize::try_from(rule)
        .ok()
        .and_then(|i| ACTION_HASH.get(i))
        .ok_or_else(fault)?
    else {
        return Ok(r.take(1));
    };
    match ported(rule) {
        Some((from, action)) if from == *hash => action(&mut r),
        _ => Ok(Value::Unported),
    }
}

/// What 19's grammar made of a query string it accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parsed {
    /// raw_parser's List of RawStmt, in its arena.
    Tree { tree: Tree, statements: Vec<NodeId> },
    /// A rule's action that this parse needed isn't ported yet.
    Unported,
}

/// yacc.c's YYLLOC_DEFAULT as gram.y defines it: the first right-hand side location that isn't -1,
/// else -1 (an empty rule's).
fn location(at: &[i32]) -> i32 {
    at.iter().copied().find(|&l| l >= 0).unwrap_or(-1)
}

/// 19's grammar on a query string (`parse_toplevel` as `raw_parser`'s RAW_PARSE_DEFAULT runs it):
/// its tree when it accepts, else 19's refusal from its scanner or its grammar.
pub fn parse_tree(sql: &[u8]) -> Result<Parsed, Refusal> {
    let mut lexer = Lexer::new(sql);
    let mut stack: Vec<i32> = Vec::new();
    let mut values: Vec<Value> = vec![Value::Token(lex::Value::None)];
    let mut locations: Vec<i32> = vec![0];
    let mut tree = Tree::default();
    let mut parsetree: Option<Vec<NodeId>> = None;
    let mut state = 0;
    let mut lookahead: Option<(i32, lex::Value)> = None;
    let mut at = 0usize;
    loop {
        stack.push(state);
        if stack.len() >= MAX_DEPTH {
            return Err(syntax_error(sql, at, "memory exhausted"));
        }
        if state == FINAL {
            return Ok(match parsetree {
                Some(statements) if !values.contains(&Value::Unported) => {
                    Parsed::Tree { tree, statements }
                }
                _ => Parsed::Unported,
            });
        }
        let pact = entry(&PACT, state)?;
        let mut step = None;
        if PACT_DEFAULT != Some(pact) {
            let token = match &lookahead {
                Some((t, _)) => *t,
                None => {
                    let (t, value, offset) = match lexer.next_token()? {
                        Some(t) => (symbol(t.token)?, t.value, t.offset),
                        None => (END, lex::Value::None, sql.len()),
                    };
                    at = offset;
                    lookahead = Some((t, value));
                    t
                }
            };
            let i = pact.checked_add(token).ok_or_else(fault)?;
            if (0..=LAST).contains(&i) && entry(&CHECK, i)? == token {
                let action = entry(&TABLE, i)?;
                step = Some(if action > 0 {
                    Step::Shift(action)
                } else if TABLE_ERROR == Some(action) {
                    Step::Error
                } else {
                    Step::Reduce(action.checked_neg().ok_or_else(fault)?)
                });
            }
        }
        let rule = match step {
            Some(Step::Shift(next)) => {
                state = next;
                let (_, value) = lookahead.take().ok_or_else(fault)?;
                values.push(Value::Token(value));
                locations.push(i32::try_from(at).map_err(|_| fault())?);
                continue;
            }
            Some(Step::Reduce(rule)) => rule,
            Some(Step::Error) => return Err(error_at(sql, at, lookahead.map(|(t, _)| t))),
            None => match entry(&DEFACT, state)? {
                0 => return Err(error_at(sql, at, lookahead.map(|(t, _)| t))),
                rule => rule,
            },
        };
        let len = usize::try_from(entry(&R2, rule)?).map_err(|_| fault())?;
        let base = stack.len().checked_sub(len).ok_or_else(fault)?;
        stack.truncate(base);
        let rhs = values.split_off(values.len().checked_sub(len).ok_or_else(fault)?);
        let rhs_at = locations.split_off(locations.len().checked_sub(len).ok_or_else(fault)?);
        let loc = location(&rhs_at);
        let value = act(
            rule,
            Reduce {
                sql,
                yylloc: at,
                rhs,
                at: rhs_at,
                tree: &mut tree,
                parsetree: &mut parsetree,
            },
        )?;
        values.push(value);
        locations.push(loc);
        let top = stack.last().copied().ok_or_else(fault)?;
        let lhs = entry(&R1, rule)?.checked_sub(NTOKENS).ok_or_else(fault)?;
        let i = entry(&PGOTO, lhs)?.checked_add(top).ok_or_else(fault)?;
        state = if (0..=LAST).contains(&i) && entry(&CHECK, i)? == top {
            entry(&TABLE, i)?
        } else {
            entry(&DEFGOTO, lhs)?
        };
    }
}

/// 19's grammar on a query string: `Ok` when it accepts, else 19's refusal.
pub fn accepts(sql: &[u8]) -> Result<(), Refusal> {
    parse_tree(sql).map(|_| ())
}

/// scanner_yyerror's message (src/backend/parser/scan.l): the token's own text, which is what the
/// scanner holds from the token's start to where it stopped.
fn error_at(sql: &[u8], at: usize, lookahead: Option<i32>) -> Refusal {
    if lookahead == Some(END) {
        return syntax_error(sql, at, "syntax error at end of input");
    }
    named_error(sql, at, "syntax error")
}

/// scanner_yyerror(message) at `at`: "at end of input" past the last byte, else "at or near" the
/// token there.
fn named_error(sql: &[u8], at: usize, message: &str) -> Refusal {
    let Some(rest) = sql.get(at..).filter(|rest| !rest.is_empty()) else {
        return syntax_error(sql, at, format!("{message} at end of input"));
    };
    let token = rest
        .get(..lex::token_len(rest))
        .map(String::from_utf8_lossy)
        .unwrap_or_default();
    syntax_error(sql, at, format!("{message} at or near \"{token}\""))
}

/// A query string's answer: 19's tree, 19's refusal where 19 refuses, and 0A000 for a string 19's
/// grammar accepts through a rule whose action isn't ported yet.
pub fn parse(sql: &[u8]) -> Result<(Tree, Vec<NodeId>), Refusal> {
    match parse_tree(sql)? {
        Parsed::Tree { tree, statements } => Ok((tree, statements)),
        Parsed::Unported => Err(Refusal {
            sqlstate: FEATURE_NOT_SUPPORTED,
            cursor: 0,
            message: "a rule this statement needs has no ported action yet".into(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::{ACTION_HASH, accepts, parse, ported};
    use crate::gram_tables::NRULES;

    fn refused(sql: &str) -> (&'static str, usize) {
        let e = accepts(sql.as_bytes()).unwrap_err();
        (e.sqlstate, e.cursor)
    }

    /// T-PG.5.1: what 19 accepts, the tables accept; a string that needs an unported action is
    /// answered 0A000.
    #[test]
    fn t_pg_5_1_the_grammar_accepts_what_19_accepts() {
        for sql in [
            "SELECT a OR b FROM t UNION SELECT 2",
            "select a, b from t where a not in (1, 2) order by 1 nulls first",
            "BEGIN; MERGE INTO pgbench_accounts a USING t ON a.aid = t.aid WHEN MATCHED THEN DELETE; END;",
            "WITH x AS (SELECT 1) SELECT a[1] FROM x",
        ] {
            assert_eq!(accepts(sql.as_bytes()), Ok(()), "{sql}");
            assert_eq!(
                parse(sql.as_bytes()).unwrap_err().sqlstate,
                "0A000",
                "{sql}"
            );
        }
    }

    /// T-PG.6.3: BEGIN, END and empty statements parse to 19's trees (the oracle's text, lane PG7's
    /// capture on adacachy2), stmt_len set by the semicolon that ends a statement.
    #[test]
    fn t_pg_6_3_begin_and_end_parse_to_19s_trees() {
        let text = |sql: &str| {
            let (tree, statements) = parse(sql.as_bytes()).unwrap();
            tree.to_text(&statements).unwrap()
        };
        assert_eq!(
            text("BEGIN;"),
            "({RAWSTMT :stmt {TRANSACTIONSTMT :kind 0 :options <> :savepoint_name <> :gid <> :chain false :location -1} :stmt_location 0 :stmt_len 5})"
        );
        assert_eq!(
            text("END;"),
            "({RAWSTMT :stmt {TRANSACTIONSTMT :kind 2 :options <> :savepoint_name <> :gid <> :chain false :location -1} :stmt_location 0 :stmt_len 3})"
        );
        assert_eq!(
            text("BEGIN"),
            "({RAWSTMT :stmt {TRANSACTIONSTMT :kind 0 :options <> :savepoint_name <> :gid <> :chain false :location -1} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(text(""), "<>");
        assert_eq!(text(";"), "<>");
        assert_eq!(
            text(" begin ;; end work and chain"),
            "({RAWSTMT :stmt {TRANSACTIONSTMT :kind 0 :options <> :savepoint_name <> :gid <> :chain false :location -1} :stmt_location 1 :stmt_len 6} {RAWSTMT :stmt {TRANSACTIONSTMT :kind 2 :options <> :savepoint_name <> :gid <> :chain true :location -1} :stmt_location 10 :stmt_len 0})"
        );
    }

    /// T-PG.6.1: every ported action names the hash of the C text it was ported from, and that is
    /// the hash the generator recorded for its rule (section 3: a changed action fails here).
    #[test]
    fn t_pg_6_1_each_ported_action_is_current() {
        let mut n = 0;
        for rule in 0..=NRULES {
            if let Some((from, _)) = ported(rule) {
                assert_eq!(
                    ACTION_HASH[usize::try_from(rule).unwrap()],
                    Some(from),
                    "rule {rule}"
                );
                n += 1;
            }
        }
        assert_eq!(n, 602);
    }

    /// T-PG.6.3: DELETE parses to 19's DeleteStmt (parsenodes.h field order, outfuncs' text, byte
    /// locations worked by hand from the query string): TPC-B's keyed delete, and a delete of
    /// every row, which has no WHERE.
    #[test]
    fn t_pg_6_3_delete_parses_to_19s_delete_stmt() {
        assert_eq!(
            text("DELETE FROM pgbench_accounts WHERE aid = $1"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname pgbench_accounts :inh true :relpersistence p :alias <> :location 12} :usingClause <> :whereClause {A_EXPR :name (\"=\") :lexpr {COLUMNREF :fields (\"aid\") :location 35} :rexpr {PARAMREF :number 1 :location 41} :rexpr_list_start 0 :rexpr_list_end 0 :location 39} :returningClause <> :withClause <>} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("delete from s.t;"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname s :relname t :inh true :relpersistence p :alias <> :location 12} :usingClause <> :whereClause <> :returningClause <> :withClause <>} :stmt_location 0 :stmt_len 15})"
        );
    }

    /// T-PG.6.3: DELETE's ONLY, its alias (with and without AS) and USING with several FROM items.
    #[test]
    fn t_pg_6_3_delete_only_alias_and_using_parse_to_19s_tree() {
        assert_eq!(
            text("DELETE FROM ONLY t x USING u, v WHERE x.a = u.a"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh false :relpersistence p :alias {ALIAS :aliasname x :colnames <>} :location 17} :usingClause ({RANGEVAR :catalogname <> :schemaname <> :relname u :inh true :relpersistence p :alias <> :location 27} {RANGEVAR :catalogname <> :schemaname <> :relname v :inh true :relpersistence p :alias <> :location 30}) :whereClause {A_EXPR :name (\"=\") :lexpr {COLUMNREF :fields (\"x\" \"a\") :location 38} :rexpr {COLUMNREF :fields (\"u\" \"a\") :location 44} :rexpr_list_start 0 :rexpr_list_end 0 :location 42} :returningClause <> :withClause <>} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("DELETE FROM ONLY (t) AS x"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh false :relpersistence p :alias {ALIAS :aliasname x :colnames <>} :location 18} :usingClause <> :whereClause <> :returningClause <> :withClause <>} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("DELETE FROM t *"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 12} :usingClause <> :whereClause <> :returningClause <> :withClause <>} :stmt_location 0 :stmt_len 0})"
        );
    }

    /// T-PG.6.3: DELETE's RETURNING: its target list, its `WITH (OLD AS o, NEW AS n)` options
    /// (RETURNING_OPTION_OLD 0, RETURNING_OPTION_NEW 1), and WHERE CURRENT OF a cursor.
    #[test]
    fn t_pg_6_3_delete_returning_and_current_of_parse_to_19s_tree() {
        assert_eq!(
            text("DELETE FROM t RETURNING a, t.b"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 12} :usingClause <> :whereClause <> :returningClause {RETURNINGCLAUSE :options <> :exprs ({RESTARGET :name <> :indirection <> :val {COLUMNREF :fields (\"a\") :location 24} :location 24} {RESTARGET :name <> :indirection <> :val {COLUMNREF :fields (\"t\" \"b\") :location 27} :location 27})} :withClause <>} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("DELETE FROM t RETURNING WITH (OLD AS o, NEW AS n) o.a"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 12} :usingClause <> :whereClause <> :returningClause {RETURNINGCLAUSE :options ({RETURNINGOPTION :option 0 :value o :location 30} {RETURNINGOPTION :option 1 :value n :location 40}) :exprs ({RESTARGET :name <> :indirection <> :val {COLUMNREF :fields (\"o\" \"a\") :location 50} :location 50})} :withClause <>} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("DELETE FROM t WHERE CURRENT OF c"),
            "({RAWSTMT :stmt {DELETESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 12} :usingClause <> :whereClause {CURRENTOFEXPR :cvarno 0 :cursor_name c :cursor_param 0} :returningClause <> :withClause <>} :stmt_location 0 :stmt_len 0})"
        );
    }

    /// T-PG.5.1: a DELETE 19's grammar refuses is 42601 at 19's cursor: no table, no FROM, an empty
    /// USING or RETURNING list, and an alias list (`relation_expr_opt_alias` takes no columns).
    #[test]
    fn t_pg_5_1_malformed_deletes_are_refused_where_19_refuses_them() {
        assert_eq!(refused("DELETE FROM"), ("42601", 12));
        assert_eq!(refused("DELETE t"), ("42601", 8));
        assert_eq!(refused("DELETE FROM t USING"), ("42601", 20));
        assert_eq!(refused("DELETE FROM t RETURNING"), ("42601", 24));
        assert_eq!(refused("DELETE FROM t AS x (a)"), ("42601", 20));
    }

    /// T-PG.5.1: a syntax error is 42601 at the token 19 names (1-based characters), the end of
    /// input at one past the last character.
    #[test]
    fn t_pg_5_1_syntax_errors_point_where_19_points() {
        assert_eq!(refused("SELECT FROM WHERE"), ("42601", 13));
        assert_eq!(refused("SELECT 1 +"), ("42601", 11));
        assert_eq!(refused("NOTIFY ch, $1"), ("42601", 12));
        assert_eq!(refused("SELEC 1"), ("42601", 1));
        assert_eq!(refused("select 'é' from from"), ("42601", 17));
    }

    /// T-PG.5.1: a syntax error names the token as scanner_yyerror (scan.l) does, and a transaction
    /// command or a comparison ported from its rule prints as 19's does.
    #[test]
    fn t_pg_5_1_syntax_errors_name_the_token_19_names() {
        let message = |sql: &str| accepts(sql.as_bytes()).unwrap_err().message.into_owned();
        assert_eq!(
            message("SELECT FROM WHERE"),
            "syntax error at or near \"WHERE\""
        );
        assert_eq!(message("SELEC 1"), "syntax error at or near \"SELEC\"");
        assert_eq!(
            message("select 1 from 'é' where"),
            "syntax error at or near \"'é'\""
        );
        assert_eq!(message("SELECT 1 +"), "syntax error at end of input");
    }

    /// T-PG.5.1: the scanner's refusals come through before the grammar sees the token.
    #[test]
    fn t_pg_5_1_scanner_refusals_come_through() {
        assert_eq!(refused("SELECT $1abc"), ("42601", 8));
        assert_eq!(refused("select 'abc"), ("42601", 8));
    }

    /// T-PG.5.1: nesting past yacc.c's YYMAXDEPTH is refused, never a crash.
    #[test]
    fn t_pg_5_1_deep_nesting_is_refused_memory_exhausted() {
        let sql = format!("SELECT {}1{}", "(".repeat(20_000), ")".repeat(20_000));
        let e = accepts(sql.as_bytes()).unwrap_err();
        assert_eq!(
            (e.sqlstate, e.message.as_ref()),
            ("42601", "memory exhausted")
        );
    }

    fn text(sql: &str) -> String {
        let (tree, statements) = parse(sql.as_bytes()).unwrap();
        tree.to_text(&statements).unwrap()
    }

    /// CC-2.INT-PARSER: each transaction_mode_item is the DefElem 19's action makes
    /// (`transaction_read_only` and `transaction_deferrable` hold makeIntConst(true or false) at the
    /// mode's first token), in the order written, commas or not.
    #[test]
    fn cc_2_int_parser_transaction_modes_parse_to_19s_def_elems() {
        assert_eq!(
            text("BEGIN ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE"),
            "({RAWSTMT :stmt {TRANSACTIONSTMT :kind 0 :options ({DEFELEM :defnamespace <> :defname transaction_isolation :arg {A_CONST :val \"serializable\" :location 22} :defaction 0 :location 6} {DEFELEM :defnamespace <> :defname transaction_read_only :arg {A_CONST :val 1 :location 36} :defaction 0 :location 36} {DEFELEM :defnamespace <> :defname transaction_deferrable :arg {A_CONST :val 1 :location 47} :defaction 0 :location 47}) :savepoint_name <> :gid <> :chain false :location -1} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("START TRANSACTION READ WRITE NOT DEFERRABLE"),
            "({RAWSTMT :stmt {TRANSACTIONSTMT :kind 1 :options ({DEFELEM :defnamespace <> :defname transaction_read_only :arg {A_CONST :val 0 :location 18} :defaction 0 :location 18} {DEFELEM :defnamespace <> :defname transaction_deferrable :arg {A_CONST :val 0 :location 29} :defaction 0 :location 29}) :savepoint_name <> :gid <> :chain false :location -1} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("SET TRANSACTION READ ONLY"),
            "({RAWSTMT :stmt {VARIABLESETSTMT :kind 3 :name TRANSACTION :args ({DEFELEM :defnamespace <> :defname transaction_read_only :arg {A_CONST :val 1 :location 16} :defaction 0 :location 16}) :jumble_args true :is_local false :location -1} :stmt_location 0 :stmt_len 0})"
        );
    }

    /// CC-2.INT-PARSER: FOR UPDATE and its kin parse to 19's LockingClause (strength
    /// LCS_FORKEYSHARE 1 to LCS_FORUPDATE 4, wait policy LockWaitBlock 0, LockWaitSkip 1,
    /// LockWaitError 2), before or after LIMIT, several of them in order; FOR READ ONLY is none.
    #[test]
    fn cc_2_int_parser_locking_clauses_parse_to_19s_locking_clauses() {
        let locking = |sql: &str| {
            let text = text(sql);
            let (_, after) = text.split_once(":lockingClause ").unwrap();
            let (clause, _) = after.split_once(" :withClause").unwrap();
            clause.to_owned()
        };
        assert_eq!(
            locking("SELECT a FROM t WHERE id = 1 FOR UPDATE"),
            "({LOCKINGCLAUSE :lockedRels <> :strength 4 :waitPolicy 0})"
        );
        assert_eq!(
            locking("SELECT a FROM t FOR NO KEY UPDATE NOWAIT"),
            "({LOCKINGCLAUSE :lockedRels <> :strength 3 :waitPolicy 2})"
        );
        assert_eq!(
            locking("SELECT a FROM t ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"),
            "({LOCKINGCLAUSE :lockedRels <> :strength 4 :waitPolicy 1})"
        );
        assert_eq!(
            locking("SELECT a FROM t FOR SHARE LIMIT 1"),
            "({LOCKINGCLAUSE :lockedRels <> :strength 2 :waitPolicy 0})"
        );
        assert_eq!(
            locking("SELECT a FROM t FOR KEY SHARE OF t FOR UPDATE OF t NOWAIT"),
            "({LOCKINGCLAUSE :lockedRels ({RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 33}) :strength 1 :waitPolicy 0} {LOCKINGCLAUSE :lockedRels ({RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 49}) :strength 4 :waitPolicy 2})"
        );
        assert_eq!(locking("SELECT a FROM t FOR READ ONLY"), "<>");
    }

    /// The text of the statement's tree between `from` and the first `to` after it outside any
    /// node or list it opens (outToken backslashes a brace or parenthesis in a name).
    fn clause(sql: &str, from: &str, to: &str) -> String {
        let text = text(sql);
        let (_, after) = text.split_once(from).unwrap();
        let mut depth = 0i32;
        let mut escaped = false;
        for (i, c) in after.char_indices() {
            if escaped {
                escaped = false;
                continue;
            }
            match c {
                '\\' => escaped = true,
                '{' | '(' => depth += 1,
                '}' | ')' => depth -= 1,
                _ if depth == 0 && after.get(i..).unwrap().starts_with(to) => {
                    return after.get(..i).unwrap().to_owned();
                }
                _ => {}
            }
        }
        panic!("{to} not found after {from}: {text}")
    }

    fn where_clause(sql: &str) -> String {
        clause(sql, ":whereClause ", " :groupClause ")
    }

    fn targets(sql: &str) -> String {
        clause(sql, ":targetList ", " :fromClause ")
    }

    /// outfuncs' text of gram.y's SelectStmt for `SELECT <n>`, `n` at `at`.
    fn select_const(n: i32, at: usize) -> String {
        format!(
            "{{SELECTSTMT :distinctClause <> :intoClause <> :targetList ({{RESTARGET :name <> :indirection <> :val {{A_CONST :val {n} :location {at}}} :location {at}}}) :fromClause <> :whereClause <> :groupClause <> :groupDistinct false :havingClause <> :windowClause <> :valuesLists <> :sortClause <> :limitOffset <> :limitCount <> :limitOption 0 :lockingClause <> :withClause <> :op 0 :all false :larg <> :rarg <>}}"
        )
    }

    /// outfuncs' text of makeSetOp's SelectStmt.
    fn set_op(op: i32, all: bool, larg: &str, rarg: &str) -> String {
        format!(
            "{{SELECTSTMT :distinctClause <> :intoClause <> :targetList <> :fromClause <> :whereClause <> :groupClause <> :groupDistinct false :havingClause <> :windowClause <> :valuesLists <> :sortClause <> :limitOffset <> :limitCount <> :limitOption 0 :lockingClause <> :withClause <> :op {op} :all {all} :larg {larg} :rarg {rarg}}}"
        )
    }

    /// T-PG.6.3: `*` is gram.y's A_Star: target_el's ColumnRef of one star, a qualified star
    /// after its name, and count(*)'s agg_star, each at its first token.
    #[test]
    fn t_pg_6_3_stars_parse_to_19s_a_star() {
        assert_eq!(
            targets("SELECT * FROM t"),
            "({RESTARGET :name <> :indirection <> :val {COLUMNREF :fields ({A_STAR}) :location 7} :location 7})"
        );
        assert_eq!(
            targets("SELECT t.*, count(*) FROM t"),
            "({RESTARGET :name <> :indirection <> :val {COLUMNREF :fields (\"t\" {A_STAR}) :location 7} :location 7} {RESTARGET :name <> :indirection <> :val {FUNCCALL :funcname (\"count\") :args <> :agg_order <> :agg_filter <> :over <> :ignore_nulls 0 :agg_within_group false :agg_star true :agg_distinct false :func_variadic false :funcformat 0 :location 12} :location 12})"
        );
    }

    /// T-PG.5.1: a `*` before another field is makeColumnRef's parser_yyerror, and a starred
    /// function name check_func_name's, both at the token read after them.
    #[test]
    fn t_pg_5_1_a_misplaced_star_is_refused_where_19_refuses_it() {
        let e = accepts(b"SELECT t.*.a FROM t").unwrap_err();
        assert_eq!(
            (e.sqlstate, e.cursor, e.message.as_ref()),
            ("42601", 14, "improper use of \"*\" at or near \"FROM\"")
        );
        let e = accepts(b"SELECT t.*() FROM t").unwrap_err();
        assert_eq!(
            (e.sqlstate, e.cursor, e.message.as_ref()),
            ("42601", 11, "syntax error at or near \"(\"")
        );
    }

    /// T-PG.6.3: `= ANY (array)` and `> ALL (array)` are AEXPR_OP_ANY and AEXPR_OP_ALL at the
    /// operator, the array its rexpr (here `$1::int[]`, a TypeCast at `::`).
    #[test]
    fn t_pg_6_3_any_and_all_of_an_array_parse_to_19s_a_expr() {
        assert_eq!(
            where_clause("SELECT a FROM t WHERE aid = ANY($1::int[])"),
            "{A_EXPR ANY :name (\"=\") :lexpr {COLUMNREF :fields (\"aid\") :location 22} :rexpr {TYPECAST :arg {PARAMREF :number 1 :location 32} :typeName {TYPENAME :names (\"pg_catalog\" \"int4\") :typeOid 0 :setof false :pct_type false :typmods <> :typemod -1 :arrayBounds (-1) :location 36} :location 34} :rexpr_list_start 0 :rexpr_list_end 0 :location 26}"
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x > ALL(b)"),
            "{A_EXPR ALL :name (\">\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr {COLUMNREF :fields (\"b\") :location 30} :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
    }

    /// T-PG.6.3: `IN (list)` is AEXPR_IN of "=", `NOT IN (list)` of "<>", the list a List whose
    /// parentheses are rexpr_list_start and rexpr_list_end, at IN or NOT.
    #[test]
    fn t_pg_6_3_in_lists_parse_to_19s_a_expr() {
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x IN (1, 2, 3)"),
            "{A_EXPR IN :name (\"=\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr ({A_CONST :val 1 :location 28} {A_CONST :val 2 :location 31} {A_CONST :val 3 :location 34}) :rexpr_list_start 27 :rexpr_list_end 35 :location 24}"
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x NOT IN (1)"),
            r#"{A_EXPR IN :name ("\<>") :lexpr {COLUMNREF :fields ("x") :location 22} :rexpr ({A_CONST :val 1 :location 32}) :rexpr_list_start 31 :rexpr_list_end 33 :location 24}"#
        );
    }

    /// T-PG.6.3: BETWEEN's four forms name themselves and hold both bounds in one List.
    #[test]
    fn t_pg_6_3_between_parses_to_19s_a_expr() {
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x BETWEEN 1 AND 10"),
            "{A_EXPR BETWEEN :name (\"BETWEEN\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr ({A_CONST :val 1 :location 32} {A_CONST :val 10 :location 38}) :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x NOT BETWEEN SYMMETRIC 1 AND 2"),
            r#"{A_EXPR NOT_BETWEEN_SYM :name ("NOT\ BETWEEN\ SYMMETRIC") :lexpr {COLUMNREF :fields ("x") :location 22} :rexpr ({A_CONST :val 1 :location 46} {A_CONST :val 2 :location 52}) :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"#
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x NOT BETWEEN -1 AND $1"),
            r#"{A_EXPR NOT_BETWEEN :name ("NOT\ BETWEEN") :lexpr {COLUMNREF :fields ("x") :location 22} :rexpr ({A_CONST :val -1 :location 36} {PARAMREF :number 1 :location 43}) :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"#
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x BETWEEN SYMMETRIC 1 AND 2"),
            r#"{A_EXPR BETWEEN_SYM :name ("BETWEEN\ SYMMETRIC") :lexpr {COLUMNREF :fields ("x") :location 22} :rexpr ({A_CONST :val 1 :location 42} {A_CONST :val 2 :location 48}) :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"#
        );
    }

    /// T-PG.6.3: LIKE and ILIKE are their operators' A_Expr kinds; ESCAPE wraps the pattern in
    /// pg_catalog.like_escape at the operator.
    #[test]
    fn t_pg_6_3_like_and_ilike_parse_to_19s_a_expr() {
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x LIKE 'a%'"),
            "{A_EXPR LIKE :name (\"~~\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr {A_CONST :val \"a%\" :location 29} :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x NOT ILIKE 'a' ESCAPE '!'"),
            "{A_EXPR ILIKE :name (\"!~~*\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr {FUNCCALL :funcname (\"pg_catalog\" \"like_escape\") :args ({A_CONST :val \"a\" :location 34} {A_CONST :val \"!\" :location 45}) :agg_order <> :agg_filter <> :over <> :ignore_nulls 0 :agg_within_group false :agg_star false :agg_distinct false :func_variadic false :funcformat 0 :location 24} :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x NOT LIKE y"),
            "{A_EXPR LIKE :name (\"!~~\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr {COLUMNREF :fields (\"y\") :location 33} :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x ILIKE y"),
            "{A_EXPR ILIKE :name (\"~~*\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr {COLUMNREF :fields (\"y\") :location 30} :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
    }

    /// T-PG.6.3: IS [NOT] DISTINCT FROM is its A_Expr kind of "="; IS [NOT] TRUE, FALSE and
    /// UNKNOWN are BooleanTests (IS_TRUE 0 to IS_NOT_UNKNOWN 5); NOT is a BoolExpr; all at IS or
    /// NOT.
    #[test]
    fn t_pg_6_3_distinct_boolean_tests_and_not_parse_to_19s_trees() {
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x IS DISTINCT FROM y"),
            "{A_EXPR DISTINCT :name (\"=\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr {COLUMNREF :fields (\"y\") :location 41} :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x IS NOT DISTINCT FROM y"),
            "{A_EXPR NOT_DISTINCT :name (\"=\") :lexpr {COLUMNREF :fields (\"x\") :location 22} :rexpr {COLUMNREF :fields (\"y\") :location 45} :rexpr_list_start 0 :rexpr_list_end 0 :location 24}"
        );
        for (test, kind) in [
            ("TRUE", 0),
            ("NOT TRUE", 1),
            ("FALSE", 2),
            ("NOT FALSE", 3),
            ("UNKNOWN", 4),
            ("NOT UNKNOWN", 5),
        ] {
            assert_eq!(
                where_clause(&format!("SELECT a FROM t WHERE x IS {test}")),
                format!(
                    "{{BOOLEANTEST :arg {{COLUMNREF :fields (\"x\") :location 22}} :booltesttype {kind} :location 24}}"
                )
            );
        }
        assert_eq!(
            where_clause("SELECT a FROM t WHERE NOT x"),
            "{BOOLEXPR :boolop not :args ({COLUMNREF :fields (\"x\") :location 26}) :location 22}"
        );
    }

    /// T-PG.6.3: CASE (searched and simple), COALESCE, NULLIF, GREATEST and LEAST parse to 19's
    /// nodes, each at its keyword, its WHENs at WHEN.
    #[test]
    fn t_pg_6_3_conditional_expressions_parse_to_19s_trees() {
        assert_eq!(
            targets("SELECT CASE WHEN a THEN 1 ELSE 2 END"),
            "({RESTARGET :name <> :indirection <> :val {CASEEXPR :casetype 0 :casecollid 0 :arg <> :args ({CASEWHEN :expr {COLUMNREF :fields (\"a\") :location 17} :result {A_CONST :val 1 :location 24} :location 12}) :defresult {A_CONST :val 2 :location 31} :location 7} :location 7})"
        );
        assert_eq!(
            targets("SELECT CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' END"),
            "({RESTARGET :name <> :indirection <> :val {CASEEXPR :casetype 0 :casecollid 0 :arg {COLUMNREF :fields (\"x\") :location 12} :args ({CASEWHEN :expr {A_CONST :val 1 :location 19} :result {A_CONST :val \"a\" :location 26} :location 14} {CASEWHEN :expr {A_CONST :val 2 :location 35} :result {A_CONST :val \"b\" :location 42} :location 30}) :defresult <> :location 7} :location 7})"
        );
        assert_eq!(
            targets("SELECT COALESCE(a, 1), NULLIF(a, b), GREATEST(1, 2), LEAST(3)"),
            "({RESTARGET :name <> :indirection <> :val {COALESCEEXPR :coalescetype 0 :coalescecollid 0 :args ({COLUMNREF :fields (\"a\") :location 16} {A_CONST :val 1 :location 19}) :location 7} :location 7} {RESTARGET :name <> :indirection <> :val {A_EXPR NULLIF :name (\"=\") :lexpr {COLUMNREF :fields (\"a\") :location 30} :rexpr {COLUMNREF :fields (\"b\") :location 33} :rexpr_list_start 0 :rexpr_list_end 0 :location 23} :location 23} {RESTARGET :name <> :indirection <> :val {MINMAXEXPR :minmaxtype 0 :minmaxcollid 0 :inputcollid 0 :op 0 :args ({A_CONST :val 1 :location 46} {A_CONST :val 2 :location 49}) :location 37} :location 37} {RESTARGET :name <> :indirection <> :val {MINMAXEXPR :minmaxtype 0 :minmaxcollid 0 :inputcollid 0 :op 1 :args ({A_CONST :val 3 :location 59}) :location 53} :location 53})"
        );
    }

    /// T-PG.6.3: ARRAY[...] is an A_ArrayExpr between its brackets, the outermost at ARRAY; ROW(...)
    /// and (a, b) are RowExprs (COERCE_EXPLICIT_CALL 0, COERCE_IMPLICIT_CAST 2).
    #[test]
    fn t_pg_6_3_arrays_and_rows_parse_to_19s_trees() {
        assert_eq!(
            targets("SELECT ARRAY[1, 2], ARRAY[[1], []]"),
            "({RESTARGET :name <> :indirection <> :val {A_ARRAYEXPR :elements ({A_CONST :val 1 :location 13} {A_CONST :val 2 :location 16}) :list_start 12 :list_end 17 :location 7} :location 7} {RESTARGET :name <> :indirection <> :val {A_ARRAYEXPR :elements ({A_ARRAYEXPR :elements ({A_CONST :val 1 :location 27}) :list_start 26 :list_end 28 :location 26} {A_ARRAYEXPR :elements <> :list_start 31 :list_end 32 :location 31}) :list_start 25 :list_end 33 :location 20} :location 20})"
        );
        assert_eq!(
            targets("SELECT ROW(1, 2), (a, b), ROW()"),
            "({RESTARGET :name <> :indirection <> :val {ROWEXPR :args ({A_CONST :val 1 :location 11} {A_CONST :val 2 :location 14}) :row_typeid 0 :row_format 0 :colnames <> :location 7} :location 7} {RESTARGET :name <> :indirection <> :val {ROWEXPR :args ({COLUMNREF :fields (\"a\") :location 19} {COLUMNREF :fields (\"b\") :location 22}) :row_typeid 0 :row_format 2 :colnames <> :location 18} :location 18} {RESTARGET :name <> :indirection <> :val {ROWEXPR :args <> :row_typeid 0 :row_format 0 :colnames <> :location 26} :location 26})"
        );
    }

    /// T-PG.6.3: subqueries in expressions are SubLinks (EXISTS_SUBLINK 0, ALL_SUBLINK 1,
    /// ANY_SUBLINK 2, EXPR_SUBLINK 4): IN has no operator name, `= ANY` and `NOT LIKE ALL` do, and
    /// NOT IN is a NOT over IN's SubLink, both at NOT.
    #[test]
    fn t_pg_6_3_subqueries_parse_to_19s_sublinks() {
        assert_eq!(
            where_clause("SELECT a FROM t WHERE EXISTS (SELECT 1)"),
            format!(
                "{{SUBLINK :subLinkType 0 :subLinkId 0 :testexpr <> :operName <> :subselect {} :location 22}}",
                select_const(1, 37)
            )
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x IN (SELECT 1)"),
            format!(
                "{{SUBLINK :subLinkType 2 :subLinkId 0 :testexpr {{COLUMNREF :fields (\"x\") :location 22}} :operName <> :subselect {} :location 24}}",
                select_const(1, 35)
            )
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x NOT IN (SELECT 1)"),
            format!(
                "{{BOOLEXPR :boolop not :args ({{SUBLINK :subLinkType 2 :subLinkId 0 :testexpr {{COLUMNREF :fields (\"x\") :location 22}} :operName <> :subselect {} :location 24}}) :location 24}}",
                select_const(1, 39)
            )
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x = ANY (SELECT 1)"),
            format!(
                "{{SUBLINK :subLinkType 2 :subLinkId 0 :testexpr {{COLUMNREF :fields (\"x\") :location 22}} :operName (\"=\") :subselect {} :location 24}}",
                select_const(1, 38)
            )
        );
        assert_eq!(
            where_clause("SELECT a FROM t WHERE x NOT LIKE ALL (SELECT 1)"),
            format!(
                "{{SUBLINK :subLinkType 1 :subLinkId 0 :testexpr {{COLUMNREF :fields (\"x\") :location 22}} :operName (\"!~~\") :subselect {} :location 24}}",
                select_const(1, 45)
            )
        );
        assert_eq!(
            targets("SELECT (SELECT 1)"),
            format!(
                "({{RESTARGET :name <> :indirection <> :val {{SUBLINK :subLinkType 4 :subLinkId 0 :testexpr <> :operName <> :subselect {} :location 7}} :location 7}})",
                select_const(1, 15)
            )
        );
    }

    /// T-PG.6.3: DISTINCT is `list_make1(NIL)`, DISTINCT ON its expressions; HAVING, OFFSET (alone,
    /// after LIMIT and before it) and multi-row VALUES land in their SelectStmt fields.
    #[test]
    fn t_pg_6_3_select_clauses_parse_to_19s_select_stmt() {
        assert_eq!(
            clause(
                "SELECT DISTINCT a FROM t",
                ":distinctClause ",
                " :intoClause"
            ),
            "(<>)"
        );
        assert_eq!(
            clause(
                "SELECT DISTINCT ON (a) a FROM t",
                ":distinctClause ",
                " :intoClause"
            ),
            "({COLUMNREF :fields (\"a\") :location 20})"
        );
        assert_eq!(
            clause(
                "SELECT a FROM t GROUP BY a HAVING count(*) > 1",
                ":havingClause ",
                " :windowClause"
            ),
            "{A_EXPR :name (\">\") :lexpr {FUNCCALL :funcname (\"count\") :args <> :agg_order <> :agg_filter <> :over <> :ignore_nulls 0 :agg_within_group false :agg_star true :agg_distinct false :func_variadic false :funcformat 0 :location 34} :rexpr {A_CONST :val 1 :location 45} :rexpr_list_start 0 :rexpr_list_end 0 :location 43}"
        );
        let limits = |sql: &str| clause(sql, ":limitOffset ", " :lockingClause");
        assert_eq!(
            limits("SELECT a FROM t LIMIT 1 OFFSET 2"),
            "{A_CONST :val 2 :location 31} :limitCount {A_CONST :val 1 :location 22} :limitOption 0"
        );
        assert_eq!(
            limits("SELECT a FROM t OFFSET 2 LIMIT 1"),
            "{A_CONST :val 2 :location 23} :limitCount {A_CONST :val 1 :location 31} :limitOption 0"
        );
        assert_eq!(
            limits("SELECT a FROM t OFFSET 5"),
            "{A_CONST :val 5 :location 23} :limitCount <> :limitOption 0"
        );
        assert_eq!(
            clause("VALUES (1, 2), (3, 4)", ":valuesLists ", " :sortClause"),
            "(({A_CONST :val 1 :location 8} {A_CONST :val 2 :location 11}) ({A_CONST :val 3 :location 16} {A_CONST :val 4 :location 19}))"
        );
    }

    /// T-PG.6.3: UNION, INTERSECT and EXCEPT are makeSetOp's SelectStmts (SETOP_UNION 1 to
    /// SETOP_EXCEPT 3), left-associative, INTERSECT binding tighter, ALL as written.
    #[test]
    fn t_pg_6_3_set_operations_parse_to_19s_select_stmt() {
        assert_eq!(
            text("SELECT 1 UNION ALL SELECT 2 EXCEPT SELECT 3"),
            format!(
                "({{RAWSTMT :stmt {} :stmt_location 0 :stmt_len 0}})",
                set_op(
                    3,
                    false,
                    &set_op(1, true, &select_const(1, 7), &select_const(2, 26)),
                    &select_const(3, 42)
                )
            )
        );
        assert_eq!(
            text("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3"),
            format!(
                "({{RAWSTMT :stmt {} :stmt_location 0 :stmt_len 0}})",
                set_op(
                    1,
                    false,
                    &select_const(1, 7),
                    &set_op(2, false, &select_const(2, 22), &select_const(3, 41))
                )
            )
        );
        assert_eq!(
            text("(SELECT 1) UNION DISTINCT ((SELECT 2))"),
            format!(
                "({{RAWSTMT :stmt {} :stmt_location 0 :stmt_len 0}})",
                set_op(1, false, &select_const(1, 8), &select_const(2, 35))
            )
        );
    }

    /// T-PG.6.3: WITH is a WithClause at WITH of CommonTableExprs at their names (CTEMaterialize
    /// Default 0, Never 2), RECURSIVE and the column names as written.
    #[test]
    fn t_pg_6_3_with_clauses_parse_to_19s_with_clause() {
        let with = |sql: &str| clause(sql, ":withClause ", " :op ");
        assert_eq!(
            with("WITH x AS (SELECT 1) SELECT * FROM x"),
            format!(
                "{{WITHCLAUSE :ctes ({{COMMONTABLEEXPR :ctename x :aliascolnames <> :ctematerialized 0 :ctequery {} :search_clause <> :cycle_clause <> :location 5 :cterecursive false :cterefcount 0 :ctecolnames <> :ctecoltypes <> :ctecoltypmods <> :ctecolcollations <>}}) :recursive false :location 0}}",
                select_const(1, 18)
            )
        );
        assert_eq!(
            with("WITH RECURSIVE r(n) AS NOT MATERIALIZED (VALUES (1)) SELECT n FROM r"),
            "{WITHCLAUSE :ctes ({COMMONTABLEEXPR :ctename r :aliascolnames (\"n\") :ctematerialized 2 :ctequery {SELECTSTMT :distinctClause <> :intoClause <> :targetList <> :fromClause <> :whereClause <> :groupClause <> :groupDistinct false :havingClause <> :windowClause <> :valuesLists (({A_CONST :val 1 :location 49})) :sortClause <> :limitOffset <> :limitCount <> :limitOption 0 :lockingClause <> :withClause <> :op 0 :all false :larg <> :rarg <>} :search_clause <> :cycle_clause <> :location 15 :cterecursive false :cterefcount 0 :ctecolnames <> :ctecoltypes <> :ctecoltypmods <> :ctecolcollations <>}) :recursive true :location 0}"
        );
    }

    /// T-PG.5.1: the new constructs' syntax errors point where 19 points them.
    #[test]
    fn t_pg_5_1_malformed_expressions_and_clauses_are_refused_where_19_refuses_them() {
        assert_eq!(refused("SELECT a FROM t WHERE x BETWEEN 1"), ("42601", 34));
        assert_eq!(refused("SELECT CASE END"), ("42601", 13));
        assert_eq!(refused("SELECT a FROM t WHERE x IN ()"), ("42601", 29));
        assert_eq!(refused("SELECT 1 UNION"), ("42601", 15));
        assert_eq!(refused("WITH x AS (SELECT 1)"), ("42601", 21));
        assert_eq!(refused("SELECT COALESCE()"), ("42601", 17));
        assert_eq!(refused("SELECT DISTINCT ON a FROM t"), ("42601", 20));
    }

    /// T-PG.6.3, CLAUDE.md section 11: a 2,000-deep NOT chain and a 2,000-deep ARRAY nest parse
    /// and print to 19's text on a 256 KiB stack: building, printing and dropping take no stack
    /// per level.
    #[test]
    fn t_pg_6_3_a_2000_deep_expression_takes_no_stack() {
        const DEPTH: usize = 2_000;
        let worker = std::thread::Builder::new().stack_size(256 * 1024);
        let handle = worker
            .spawn(|| {
                let sql = format!("SELECT {}x", "NOT ".repeat(DEPTH));
                let mut want = "({RAWSTMT :stmt {SELECTSTMT :distinctClause <> :intoClause <> :targetList ({RESTARGET :name <> :indirection <> :val ".to_owned();
                for level in 0..DEPTH {
                    want.push_str("{BOOLEXPR :boolop not :args (");
                    let _ = level;
                }
                let x_at = 7 + 4 * DEPTH;
                want.push_str(&format!("{{COLUMNREF :fields (\"x\") :location {x_at}}}"));
                for level in (0..DEPTH).rev() {
                    want.push_str(&format!(") :location {}}}", 7 + 4 * level));
                }
                want.push_str(" :location 7}) :fromClause <> :whereClause <> :groupClause <> :groupDistinct false :havingClause <> :windowClause <> :valuesLists <> :sortClause <> :limitOffset <> :limitCount <> :limitOption 0 :lockingClause <> :withClause <> :op 0 :all false :larg <> :rarg <>} :stmt_location 0 :stmt_len 0})");
                assert_eq!(text(&sql), want);

                let sql = format!("SELECT ARRAY{}1{}", "[".repeat(DEPTH), "]".repeat(DEPTH));
                let open = |level: usize| 12 + level;
                let close = |level: usize| 12 + 2 * DEPTH - level;
                let mut want = String::new();
                for level in 0..DEPTH {
                    want.push_str("{A_ARRAYEXPR :elements (");
                    let _ = level;
                }
                want.push_str(&format!("{{A_CONST :val 1 :location {}}}", 12 + DEPTH));
                for level in (0..DEPTH).rev() {
                    let at = if level == 0 { 7 } else { open(level) };
                    want.push_str(&format!(
                        ") :list_start {} :list_end {} :location {at}}}",
                        open(level),
                        close(level)
                    ));
                }
                assert_eq!(targets(&sql), format!("({{RESTARGET :name <> :indirection <> :val {want} :location 7}})"));
            })
            .unwrap();
        handle.join().unwrap();
    }

    /// T-PG.6.3: OVER's window is a WindowDef (FRAMEOPTION_DEFAULTS 1058 without a frame) at its
    /// '(' or its name; WINDOW's definitions are named WindowDefs; `OVER (w)` refers to one.
    /// T-PG.6.3: an aggregate of DISTINCT arguments parses to 19's FuncCall, agg_distinct set
    /// (gram.y's `func_name '(' DISTINCT func_arg_list opt_sort_clause ')'`).
    #[test]
    fn t_pg_6_3_an_aggregate_of_distinct_arguments_parses_to_19s_func_call() {
        assert_eq!(
            targets("SELECT count(DISTINCT a) FROM t"),
            "({RESTARGET :name <> :indirection <> :val {FUNCCALL :funcname (\"count\") :args ({COLUMNREF :fields (\"a\") :location 22}) :agg_order <> :agg_filter <> :over <> :ignore_nulls 0 :agg_within_group false :agg_star false :agg_distinct true :func_variadic false :funcformat 0 :location 7} :location 7})"
        );
    }

    #[test]
    fn t_pg_6_3_windows_parse_to_19s_window_def() {
        assert_eq!(
            targets("SELECT count(*) OVER (PARTITION BY a ORDER BY b) FROM t"),
            "({RESTARGET :name <> :indirection <> :val {FUNCCALL :funcname (\"count\") :args <> :agg_order <> :agg_filter <> :over {WINDOWDEF :name <> :refname <> :partitionClause ({COLUMNREF :fields (\"a\") :location 35}) :orderClause ({SORTBY :node {COLUMNREF :fields (\"b\") :location 46} :sortby_dir 0 :sortby_nulls 0 :useOp <> :location -1}) :frameOptions 1058 :startOffset <> :endOffset <> :location 21} :ignore_nulls 0 :agg_within_group false :agg_star true :agg_distinct false :func_variadic false :funcformat 0 :location 7} :location 7})"
        );
        let sql = "SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY a)";
        assert_eq!(
            clause(sql, ":over ", " :ignore_nulls"),
            "{WINDOWDEF :name w :refname <> :partitionClause <> :orderClause <> :frameOptions 1058 :startOffset <> :endOffset <> :location 19}"
        );
        assert_eq!(
            clause(sql, ":windowClause ", " :valuesLists"),
            "({WINDOWDEF :name w :refname <> :partitionClause <> :orderClause ({SORTBY :node {COLUMNREF :fields (\"a\") :location 50} :sortby_dir 0 :sortby_nulls 0 :useOp <> :location -1}) :frameOptions 1058 :startOffset <> :endOffset <> :location 40})"
        );
        assert_eq!(
            clause(
                "SELECT rank() OVER (w) FROM t WINDOW w AS (PARTITION BY a)",
                ":over ",
                " :ignore_nulls"
            ),
            "{WINDOWDEF :name <> :refname w :partitionClause <> :orderClause <> :frameOptions 1058 :startOffset <> :endOffset <> :location 19}"
        );
    }

    /// T-PG.6.3: CREATE INDEX is 19's IndexStmt (btree when no USING, nulls_not_distinct false,
    /// SORTBY_DESC 2), its IndexElems at their column or '(', IF NOT EXISTS and UNIQUE as written.
    #[test]
    fn t_pg_6_3_create_index_parses_to_19s_index_stmt() {
        assert_eq!(
            text("CREATE UNIQUE INDEX IF NOT EXISTS i ON t USING btree (a, b DESC)"),
            "({RAWSTMT :stmt {INDEXSTMT :idxname i :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 39} :accessMethod btree :tableSpace <> :indexParams ({INDEXELEM :name a :expr <> :indexcolname <> :collation <> :opclass <> :opclassopts <> :ordering 0 :nulls_ordering 0 :location 54} {INDEXELEM :name b :expr <> :indexcolname <> :collation <> :opclass <> :opclassopts <> :ordering 2 :nulls_ordering 0 :location 57}) :indexIncludingParams <> :options <> :whereClause <> :excludeOpNames <> :idxcomment <> :indexOid 0 :oldNumber 0 :oldCreateSubid 0 :oldFirstRelfilelocatorSubid 0 :unique true :nulls_not_distinct false :primary false :isconstraint false :iswithoutoverlaps false :deferrable false :initdeferred false :transformed false :concurrent false :if_not_exists true :reset_default_tblspc false} :stmt_location 0 :stmt_len 0})"
        );
        let sql = "CREATE INDEX ON t ((a + 1)) WHERE b";
        assert_eq!(clause(sql, ":idxname ", " :relation"), "<>");
        assert_eq!(clause(sql, ":accessMethod ", " :tableSpace"), "btree");
        assert_eq!(
            clause(sql, ":indexParams ", " :indexIncludingParams"),
            "({INDEXELEM :name <> :expr {A_EXPR :name (\"+\") :lexpr {COLUMNREF :fields (\"a\") :location 20} :rexpr {A_CONST :val 1 :location 24} :rexpr_list_start 0 :rexpr_list_end 0 :location 22} :indexcolname <> :collation <> :opclass <> :opclassopts <> :ordering 0 :nulls_ordering 0 :location 19})"
        );
        assert_eq!(
            clause(sql, ":whereClause ", " :excludeOpNames"),
            "{COLUMNREF :fields (\"b\") :location 34}"
        );
    }

    /// T-PG.6.3: ANALYZE is a VacuumStmt with is_vacuumcmd false: no options, its relations and
    /// their column lists as written.
    #[test]
    fn t_pg_6_3_analyze_parses_to_19s_vacuum_stmt() {
        assert_eq!(
            text("ANALYZE t (a, b)"),
            "({RAWSTMT :stmt {VACUUMSTMT :options <> :rels ({VACUUMRELATION :relation {RANGEVAR :catalogname <> :schemaname <> :relname t :inh true :relpersistence p :alias <> :location 8} :oid 0 :va_cols (\"a\" \"b\")}) :is_vacuumcmd false} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("ANALYZE"),
            "({RAWSTMT :stmt {VACUUMSTMT :options <> :rels <> :is_vacuumcmd false} :stmt_location 0 :stmt_len 0})"
        );
        assert_eq!(
            text("analyse a, b"),
            "({RAWSTMT :stmt {VACUUMSTMT :options <> :rels ({VACUUMRELATION :relation {RANGEVAR :catalogname <> :schemaname <> :relname a :inh true :relpersistence p :alias <> :location 8} :oid 0 :va_cols <>} {VACUUMRELATION :relation {RANGEVAR :catalogname <> :schemaname <> :relname b :inh true :relpersistence p :alias <> :location 11} :oid 0 :va_cols <>}) :is_vacuumcmd false} :stmt_location 0 :stmt_len 0})"
        );
    }

    /// T-PG.6.3: ON CONFLICT is an OnConflictClause at ON (ONCONFLICT_NOTHING 1,
    /// ONCONFLICT_UPDATE 2), its target an InferClause of index elements or a constraint name.
    #[test]
    fn t_pg_6_3_on_conflict_parses_to_19s_on_conflict_clause() {
        let conflict = |sql: &str| clause(sql, ":onConflictClause ", " :returningClause");
        assert_eq!(
            conflict("INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO NOTHING"),
            "{ONCONFLICTCLAUSE :action 1 :infer {INFERCLAUSE :indexElems ({INDEXELEM :name a :expr <> :indexcolname <> :collation <> :opclass <> :opclassopts <> :ordering 0 :nulls_ordering 0 :location 42}) :whereClause <> :conname <> :location 41} :lockStrength 0 :targetList <> :whereClause <> :location 29}"
        );
        assert_eq!(
            conflict(
                "INSERT INTO t (a) VALUES (1) ON CONFLICT ON CONSTRAINT k DO UPDATE SET a = 2, b = excluded.b WHERE a > 0"
            ),
            "{ONCONFLICTCLAUSE :action 2 :infer {INFERCLAUSE :indexElems <> :whereClause <> :conname k :location 41} :lockStrength 0 :targetList ({RESTARGET :name a :indirection <> :val {A_CONST :val 2 :location 75} :location 71} {RESTARGET :name b :indirection <> :val {COLUMNREF :fields (\"excluded\" \"b\") :location 82} :location 78}) :whereClause {A_EXPR :name (\">\") :lexpr {COLUMNREF :fields (\"a\") :location 99} :rexpr {A_CONST :val 0 :location 103} :rexpr_list_start 0 :rexpr_list_end 0 :location 101} :location 29}"
        );
        assert_eq!(
            conflict("INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING"),
            "{ONCONFLICTCLAUSE :action 1 :infer <> :lockStrength 0 :targetList <> :whereClause <> :location 29}"
        );
    }

    /// T-PG.5.1: malformed windows, indexes and conflict clauses are refused where 19 refuses them.
    #[test]
    fn t_pg_5_1_malformed_windows_indexes_and_conflicts_are_refused_where_19_refuses_them() {
        assert_eq!(refused("CREATE INDEX ON t ()"), ("42601", 20));
        assert_eq!(refused("SELECT count(*) OVER FROM t"), ("42601", 22));
        assert_eq!(
            refused("INSERT INTO t (a) VALUES (1) ON CONFLICT DO"),
            ("42601", 44)
        );
        assert_eq!(refused("ANALYZE t ()"), ("42601", 12));
    }

    /// T-PG.6.3: INSERT's and UPDATE's RETURNING lists are ReturningClauses like DELETE's, `*`
    /// among them; UPDATE's SET list concatenates its clauses (set_clause_list).
    #[test]
    fn t_pg_6_3_insert_and_update_returning_parse_to_19s_returning_clause() {
        let returning = |sql: &str| clause(sql, ":returningClause ", " :withClause");
        assert_eq!(
            returning("INSERT INTO t (a) VALUES (1) RETURNING a"),
            "{RETURNINGCLAUSE :options <> :exprs ({RESTARGET :name <> :indirection <> :val {COLUMNREF :fields (\"a\") :location 39} :location 39})}"
        );
        let sql = "UPDATE t SET a = 1, b = 2 RETURNING *";
        assert_eq!(
            returning(sql),
            "{RETURNINGCLAUSE :options <> :exprs ({RESTARGET :name <> :indirection <> :val {COLUMNREF :fields ({A_STAR}) :location 36} :location 36})}"
        );
        assert_eq!(
            clause(sql, ":targetList ", " :whereClause"),
            "({RESTARGET :name a :indirection <> :val {A_CONST :val 1 :location 17} :location 13} {RESTARGET :name b :indirection <> :val {A_CONST :val 2 :location 24} :location 20})"
        );
    }

    /// T-PG.6.3, T-PG.5.1: bare `alias_clause` (`ColId` / `ColId '(' name_list ')'`) and
    /// `table_ref: select_with_parens opt_alias_clause` match PG 19's `AS` ASTs and never misparse
    /// clause keywords as aliases.
    #[test]
    fn t_pg_6_3_bare_table_and_subquery_aliases_parse_to_19s_tree() {
        assert_eq!(
            clause(
                "SELECT d.datname FROM pg_catalog.pg_database d",
                ":fromClause ",
                " :whereClause"
            ),
            clause(
                "SELECT d.datname FROM pg_catalog.pg_database AS d",
                ":fromClause ",
                " :whereClause"
            )
        );
        assert_eq!(
            clause(
                "SELECT d.datname FROM pg_catalog.\"pg_database\" d",
                ":fromClause ",
                " :whereClause"
            ),
            "({RANGEVAR :catalogname <> :schemaname pg_catalog :relname pg_database :inh true :relpersistence p :alias {ALIAS :aliasname d :colnames <>} :location 22})"
        );
        assert_eq!(
            clause("SELECT x.a FROM t x", ":fromClause ", " :whereClause"),
            clause("SELECT x.a FROM t AS x", ":fromClause ", " :whereClause")
        );
        assert_eq!(
            clause(
                "SELECT x.a FROM t x (a, b)",
                ":fromClause ",
                " :whereClause"
            ),
            clause(
                "SELECT x.a FROM t AS x (a, b)",
                ":fromClause ",
                " :whereClause"
            )
        );
        assert_eq!(
            clause(
                "SELECT 1 AS pg_database FROM (SELECT 1) AS t",
                ":fromClause ",
                " :whereClause"
            ),
            "({RANGESUBSELECT :lateral false :subquery {SELECTSTMT :distinctClause <> :intoClause <> :targetList ({RESTARGET :name <> :indirection <> :val {A_CONST :val 1 :location 37} :location 37}) :fromClause <> :whereClause <> :groupClause <> :groupDistinct false :havingClause <> :windowClause <> :valuesLists <> :sortClause <> :limitOffset <> :limitCount <> :limitOption 0 :lockingClause <> :withClause <> :op 0 :all false :larg <> :rarg <>} :alias {ALIAS :aliasname t :colnames <>}})"
        );
        assert_eq!(
            clause(
                "SELECT * FROM (SELECT 1) t",
                ":fromClause ",
                " :whereClause"
            ),
            clause(
                "SELECT * FROM (SELECT 1) AS t",
                ":fromClause ",
                " :whereClause"
            )
        );
        assert_eq!(
            clause(
                "SELECT a FROM (SELECT 1) t (a)",
                ":fromClause ",
                " :whereClause"
            ),
            clause(
                "SELECT a FROM (SELECT 1) AS t (a)",
                ":fromClause ",
                " :whereClause"
            )
        );
        assert_eq!(
            clause(
                "WITH c AS (SELECT 1 AS a) SELECT x.a FROM c x",
                ":fromClause ",
                " :whereClause"
            ),
            "({RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias {ALIAS :aliasname x :colnames <>} :location 42})"
        );
        assert_eq!(
            clause(
                "SELECT i FROM generate_series(1, 3) g (i)",
                ":fromClause ",
                " :whereClause"
            ),
            clause(
                "SELECT i FROM generate_series(1, 3) AS g (i)",
                ":fromClause ",
                " :whereClause"
            )
        );

        // Clause keywords must keep their grammar roles and never become bare table aliases.
        for sql in [
            "SELECT a FROM t WHERE a = 1",
            "SELECT a FROM t ORDER BY a",
            "SELECT a FROM t GROUP BY a",
            "SELECT a FROM t LIMIT 1",
            "SELECT a FROM t JOIN u ON t.a = u.a",
        ] {
            let from = clause(sql, ":fromClause ", " :whereClause");
            assert!(
                from.contains(":relname t :inh true :relpersistence p :alias <>"),
                "unexpected alias in `{sql}`: {from}"
            );
        }
        assert!(
            text("UPDATE t SET a = 1 RETURNING a")
                .contains(":relname t :inh true :relpersistence p :alias <>")
        );
        assert!(
            text("INSERT INTO t VALUES (1) RETURNING a")
                .contains(":relname t :inh true :relpersistence p :alias <>")
        );
        for bad in [
            "SELECT 1 FROM t WHERE",
            "SELECT 1 FROM t JOIN",
            "SELECT 1 FROM t ORDER",
            "SELECT 1 FROM t GROUP",
            "SELECT 1 FROM t LIMIT",
            "SELECT 1 FROM t UNION",
            "SELECT 1 FROM t ON",
            "SELECT 1 FROM t USING",
            "SELECT 1 FROM t RETURNING",
        ] {
            assert_eq!(refused(bad).0, "42601", "expected 42601 for `{bad}`");
        }
    }

    #[test]
    fn w48a_3_parse_create_and_drop_database_forms() {
        let cases = [
            (
                "CREATE DATABASE app",
                "{CREATEDBSTMT :dbname app :options <>}",
            ),
            (
                "CREATE DATABASE \"MyDb\" OWNER alice",
                "{CREATEDBSTMT :dbname MyDb :options ({DEFELEM :defnamespace <> :defname owner :arg \"alice\" :defaction 0 :location 23})}",
            ),
            (
                "CREATE DATABASE shop WITH OWNER = alice ENCODING = 'UTF8' TEMPLATE = template0 CONNECTION LIMIT = 10 TABLESPACE = DEFAULT",
                "{CREATEDBSTMT :dbname shop :options ({DEFELEM :defnamespace <> :defname owner :arg \"alice\" :defaction 0 :location 26} {DEFELEM :defnamespace <> :defname encoding :arg \"UTF8\" :defaction 0 :location 40} {DEFELEM :defnamespace <> :defname template :arg \"template0\" :defaction 0 :location 58} {DEFELEM :defnamespace <> :defname connection_limit :arg 10 :defaction 0 :location 79} {DEFELEM :defnamespace <> :defname tablespace :arg <> :defaction 0 :location 101})}",
            ),
            (
                "DROP DATABASE app",
                "{DROPDBSTMT :dbname app :missing_ok false :options <>}",
            ),
            (
                "DROP DATABASE IF EXISTS app",
                "{DROPDBSTMT :dbname app :missing_ok true :options <>}",
            ),
            (
                "DROP DATABASE app WITH (FORCE)",
                "{DROPDBSTMT :dbname app :missing_ok false :options ({DEFELEM :defnamespace <> :defname force :arg <> :defaction 0 :location 24})}",
            ),
            (
                "DROP DATABASE IF EXISTS \"MyDb\" (FORCE)",
                "{DROPDBSTMT :dbname MyDb :missing_ok true :options ({DEFELEM :defnamespace <> :defname force :arg <> :defaction 0 :location 32})}",
            ),
        ];
        for (sql, expected) in cases {
            let printed = text(sql);
            assert!(
                printed.contains(expected),
                "unexpected parse for `{sql}`:\n  got:  {printed}\n  want: {expected}"
            );
        }
    }

    #[test]
    fn w49_1_parse_create_table_with_composite_primary_key_constraint() {
        let printed =
            text("CREATE TABLE comp (a int NOT NULL, b text NOT NULL, v int, PRIMARY KEY (b, a))");
        assert!(
            printed.contains(":contype 6") && printed.contains(":keys (\"b\" \"a\")"),
            "unexpected composite PK parse: {printed}"
        );
        let named = text(
            "CREATE TABLE comp (a int NOT NULL, b text NOT NULL, CONSTRAINT comp_pkey PRIMARY KEY (b, a))",
        );
        assert!(
            named.contains(":conname comp_pkey") && named.contains(":keys (\"b\" \"a\")"),
            "unexpected named composite PK parse: {named}"
        );
    }
}
