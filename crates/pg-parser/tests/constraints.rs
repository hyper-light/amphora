//! AC-PG.6.2, AC-PG.5.1: ALTER TABLE's named table constraints (`CONSTRAINT name ConstraintElem`),
//! FOREIGN KEY with its referenced columns, MATCH, ON UPDATE / ON DELETE actions and constraint
//! attributes, PRIMARY KEY with them, and several commands in one ALTER TABLE parse to PostgreSQL
//! 19's tree, byte for byte; what gram.y's actions refuse of them (key_match, key_update,
//! ConstraintAttributeSpec, processCASbits) is refused with 19's SQLSTATE at 19's cursor. The texts
//! and refusals are a 19.0 server's (`debug_print_raw_parse`, and its ErrorResponse).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_pg_parser::gram;

/// Each statement beside the oracle's text for it.
const CONSTRAINTS: &[(&str, &str)] = &[
    (
        r#"alter table pgbench_tellers  add constraint pgbench_tellers_bid_fkey  foreign key (bid) references pgbench_branches (bid)"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname pgbench_tellers :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 9 :conname pgbench_tellers_bid_fkey :deferrable false :initdeferred false :is_enforced true :skip_validation false :initially_valid true :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys <> :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable {RANGEVAR :catalogname <> :schemaname <> :relname pgbench_branches :inh true :relpersistence p :alias <> :location 99} :fk_attrs ("bid") :pk_attrs ("bid") :fk_with_period false :pk_with_period false :fk_matchtype s :fk_upd_action a :fk_del_action a :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 33} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
    (
        r#"alter table c add constraint c_pk primary key (a, b)"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 6 :conname c_pk :deferrable false :initdeferred false :is_enforced false :skip_validation false :initially_valid false :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys ("a" "b") :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable <> :fk_attrs <> :pk_attrs <> :fk_with_period false :pk_with_period false :fk_matchtype <> :fk_upd_action <> :fk_del_action <> :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 18} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
    (
        r#"alter table c add foreign key (a, b) references p (x, y) match full on delete cascade on update set null deferrable initially deferred"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 9 :conname <> :deferrable true :initdeferred true :is_enforced true :skip_validation false :initially_valid true :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys <> :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable {RANGEVAR :catalogname <> :schemaname <> :relname p :inh true :relpersistence p :alias <> :location 48} :fk_attrs ("a" "b") :pk_attrs ("x" "y") :fk_with_period false :pk_with_period false :fk_matchtype f :fk_upd_action n :fk_del_action c :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 18} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
    (
        r#"alter table c add constraint k foreign key (a) references s.p match simple on update restrict on delete set default (a) not deferrable initially immediate"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 9 :conname k :deferrable false :initdeferred false :is_enforced true :skip_validation false :initially_valid true :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys <> :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable {RANGEVAR :catalogname <> :schemaname s :relname p :inh true :relpersistence p :alias <> :location 58} :fk_attrs ("a") :pk_attrs <> :fk_with_period false :pk_with_period false :fk_matchtype s :fk_upd_action r :fk_del_action d :fk_del_set_cols ("a") :old_conpfeqop <> :old_pktable_oid 0 :location 18} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
    (
        r#"alter table c add constraint k foreign key (a) references p on delete no action on update cascade, add primary key (a)"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 9 :conname k :deferrable false :initdeferred false :is_enforced true :skip_validation false :initially_valid true :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys <> :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable {RANGEVAR :catalogname <> :schemaname <> :relname p :inh true :relpersistence p :alias <> :location 58} :fk_attrs ("a") :pk_attrs <> :fk_with_period false :pk_with_period false :fk_matchtype s :fk_upd_action c :fk_del_action a :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 18} :behavior 0 :missing_ok false :recurse false} {ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 6 :conname <> :deferrable false :initdeferred false :is_enforced false :skip_validation false :initially_valid false :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys ("a") :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable <> :fk_attrs <> :pk_attrs <> :fk_with_period false :pk_with_period false :fk_matchtype <> :fk_upd_action <> :fk_del_action <> :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 103} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
    (
        r#"alter table c add constraint k foreign key (a) references p not valid"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 9 :conname k :deferrable false :initdeferred false :is_enforced true :skip_validation true :initially_valid false :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys <> :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable {RANGEVAR :catalogname <> :schemaname <> :relname p :inh true :relpersistence p :alias <> :location 58} :fk_attrs ("a") :pk_attrs <> :fk_with_period false :pk_with_period false :fk_matchtype s :fk_upd_action a :fk_del_action a :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 18} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
    (
        r#"alter table c add constraint k primary key (a) deferrable"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 6 :conname k :deferrable true :initdeferred false :is_enforced false :skip_validation false :initially_valid false :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys ("a") :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable <> :fk_attrs <> :pk_attrs <> :fk_with_period false :pk_with_period false :fk_matchtype <> :fk_upd_action <> :fk_del_action <> :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 18} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
    (
        r#"alter table c add constraint k foreign key (a) references p not enforced"#,
        r#"({RAWSTMT :stmt {ALTERTABLESTMT :relation {RANGEVAR :catalogname <> :schemaname <> :relname c :inh true :relpersistence p :alias <> :location 12} :cmds ({ALTERTABLECMD :subtype 16 :name <> :num 0 :newowner <> :def {CONSTRAINT :contype 9 :conname k :deferrable false :initdeferred false :is_enforced false :skip_validation true :initially_valid false :is_no_inherit false :raw_expr <> :cooked_expr <> :generated_when <> :generated_kind <> :nulls_not_distinct false :keys <> :without_overlaps false :including <> :exclusions <> :options <> :indexname <> :indexspace <> :reset_default_tblspc false :access_method <> :where_clause <> :pktable {RANGEVAR :catalogname <> :schemaname <> :relname p :inh true :relpersistence p :alias <> :location 58} :fk_attrs ("a") :pk_attrs <> :fk_with_period false :pk_with_period false :fk_matchtype s :fk_upd_action a :fk_del_action a :fk_del_set_cols <> :old_conpfeqop <> :old_pktable_oid 0 :location 18} :behavior 0 :missing_ok false :recurse false}) :objtype 42 :missing_ok false} :stmt_location 0 :stmt_len 0})"#,
    ),
];

/// Each statement 19's grammar refuses, with its SQLSTATE and 1-based cursor.
const REFUSED: &[(&str, &str, usize)] = &[
    (
        "alter table c add constraint k foreign key (a) references p match partial",
        "0A000",
        61,
    ),
    (
        "alter table c add constraint k foreign key (a) references p on update set null (a)",
        "0A000",
        61,
    ),
    (
        "alter table c add constraint k foreign key (a) references p on update set default (a)",
        "0A000",
        61,
    ),
    (
        "alter table c add constraint k foreign key (a) references p not deferrable initially deferred",
        "42601",
        76,
    ),
    (
        "alter table c add constraint k foreign key (a) references p deferrable not deferrable",
        "42601",
        72,
    ),
    (
        "alter table c add constraint k foreign key (a) references p enforced not enforced",
        "42601",
        70,
    ),
    (
        "alter table c add constraint k foreign key (a) references p no inherit",
        "0A000",
        61,
    ),
    (
        "alter table c add constraint k primary key (a) not enforced",
        "0A000",
        48,
    ),
    (
        "alter table c add constraint k primary key (a) not valid",
        "0A000",
        48,
    ),
];

/// AC-PG.6.2: each constraint statement parses to the oracle's tree.
#[test]
fn constraint_statements_parse_to_19s_trees() {
    for (sql, oracle) in CONSTRAINTS {
        let (tree, statements) =
            gram::parse(sql.as_bytes()).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(&tree.to_text(&statements).unwrap(), oracle, "{sql}");
    }
}

/// AC-PG.5.1: what 19's actions refuse is refused with its SQLSTATE at its cursor.
#[test]
fn constraint_refusals_are_19s() {
    for (sql, sqlstate, cursor) in REFUSED {
        let refusal = gram::parse(sql.as_bytes()).expect_err(sql);
        assert_eq!(
            (refusal.sqlstate, refusal.cursor),
            (*sqlstate, *cursor),
            "{sql}: {refusal:?}"
        );
    }
}
