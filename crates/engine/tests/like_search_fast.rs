//! Fused zero-copy LIKE evaluation, online-adaptive compiled pattern matching, and per-instruction
//! LIKE slot caching across SQLite and PostgreSQL dialects (LK.1: AC-LK.1.1, AC-LK.1.2, T-LK.1.4;
//! docs/design/executor.md, decision 3).

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, MemoryIO, OpenOptions,
    PostgresDialect, SqliteDialect, Value,
};
use std::num::NonZero;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn open_dialect(dialect: Arc<dyn Dialect>) -> Arc<Connection> {
    static N: AtomicUsize = AtomicUsize::new(0);
    let io = Arc::new(MemoryIO::new());
    let options = OpenOptions::new(dialect).db_opts(DatabaseOpts::new());
    let name = format!("like_search_fast_{}.db", N.fetch_add(1, Ordering::Relaxed));
    let db = Database::open(io, &name, options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

fn rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn plan(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    rows(conn, &format!("EXPLAIN QUERY PLAN {sql}"))
        .into_iter()
        .map(|row| row[3].to_string())
        .collect()
}

fn explain_opcodes(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    rows(conn, &format!("EXPLAIN {sql}"))
        .into_iter()
        .map(|row| row[1].to_string())
        .collect()
}

/// Independent textbook DP reference for SQLite LIKE semantics (NUL-terminated C strings, ASCII
/// case folding, `%` any-char sequence, `_` single Unicode scalar value, optional single-char
/// escape). Shares zero code with `CompiledLike`, `LikeMatcherSlot`, or `Insn::ColumnLike`.
fn ref_like_match(pattern: &str, text: &str, escape: Option<char>) -> bool {
    #[derive(Clone, Copy)]
    enum Tok {
        AnySeq,
        AnyChar,
        Lit(char),
    }

    let pat_prefix = pattern.split('\0').next().unwrap_or("");
    let text_prefix = text.split('\0').next().unwrap_or("");

    let mut tokens = Vec::new();
    let mut chars = pat_prefix.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            if let Some(escaped) = chars.next() {
                tokens.push(Tok::Lit(escaped));
            } else {
                // SQLite's patternCompare (src/func.c) returns NOMATCH when a pattern ends in an
                // unescaped ESCAPE character.
                return false;
            }
        } else if c == '%' {
            tokens.push(Tok::AnySeq);
        } else if c == '_' {
            tokens.push(Tok::AnyChar);
        } else {
            tokens.push(Tok::Lit(c));
        }
    }

    let tchars: Vec<char> = text_prefix.chars().collect();
    let tlen = tchars.len();
    let mut dp = vec![false; tlen + 1];
    dp[0] = true;
    for tok in tokens {
        let mut next = vec![false; tlen + 1];
        match tok {
            Tok::AnySeq => {
                let mut seen = false;
                for j in 0..=tlen {
                    seen |= dp[j];
                    next[j] = seen;
                }
            }
            Tok::AnyChar => {
                for j in 0..tlen {
                    if dp[j] {
                        next[j + 1] = true;
                    }
                }
            }
            Tok::Lit(p) => {
                let p_fold = p.to_ascii_lowercase();
                for j in 0..tlen {
                    if dp[j] && tchars[j].to_ascii_lowercase() == p_fold {
                        next[j + 1] = true;
                    }
                }
            }
        }
        dp = next;
    }
    dp[tlen]
}

/// Evaluates SQL 3-valued `lhs LIKE rhs [ESCAPE esc]` using the independent `ref_like_match`
/// oracle and cross-checks it against `Value::exec_like`.
fn oracle_like(lhs: &Value, rhs: &Value, escape: Option<&Value>) -> Value {
    if matches!(lhs, Value::Blob(_)) || matches!(rhs, Value::Blob(_)) {
        return Value::from_i64(0);
    }
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Value::Null;
    }
    let esc_char = match escape {
        None => None,
        Some(Value::Null) => return Value::Null,
        Some(Value::Text(s)) => {
            let mut cs = s.as_str().chars();
            let c = cs.next().expect("non-empty escape");
            assert!(cs.next().is_none(), "single-char escape");
            Some(c)
        }
        Some(other) => panic!("unexpected non-text escape in test oracle: {other:?}"),
    };
    let lhs_str = match lhs {
        Value::Text(t) => t.as_str(),
        other => panic!("expected Text/Null/Blob lhs for oracle_like, got {other:?}"),
    };
    let rhs_str = match rhs {
        Value::Text(t) => t.as_str(),
        other => panic!("expected Text/Null/Blob rhs for oracle_like, got {other:?}"),
    };
    let ref_ans = ref_like_match(rhs_str, lhs_str, esc_char);
    let exec_ans = Value::exec_like(rhs_str, lhs_str, esc_char).unwrap();
    assert_eq!(
        ref_ans, exec_ans,
        "independent DP oracle and Value::exec_like disagreed on pat={rhs_str:?} text={lhs_str:?} esc={esc_char:?}"
    );
    Value::from_i64(i64::from(ref_ans))
}

fn oracle_not(val: Value) -> Value {
    match val {
        Value::Null => Value::Null,
        other => match other.as_int() {
            Some(i) => Value::from_i64(i64::from(i == 0)),
            None => panic!("expected 3-valued boolean, got {other:?}"),
        },
    }
}

fn oracle_or(a: Value, b: Value) -> Value {
    let as_opt_bool = |v: Value| match v {
        Value::Null => None,
        other => match other.as_int() {
            Some(i) => Some(i != 0),
            None => panic!("expected 3-valued boolean, got {other:?}"),
        },
    };
    match (as_opt_bool(a), as_opt_bool(b)) {
        (Some(true), _) | (_, Some(true)) => Value::from_i64(1),
        (Some(false), Some(false)) => Value::from_i64(0),
        _ => Value::Null,
    }
}

fn oracle_truthy(val: &Value) -> bool {
    matches!(val.as_int(), Some(i) if i != 0)
}

#[derive(Clone, Copy)]
enum Col {
    Body,
    Tag,
    NumText,
    RealText,
}

struct StoredDoc {
    id: i64,
    body: Value,
    tag: Value,
    num_text: Value,
    real_text: Value,
}

impl StoredDoc {
    fn col(&self, col: Col) -> &Value {
        match col {
            Col::Body => &self.body,
            Col::Tag => &self.tag,
            Col::NumText => &self.num_text,
            Col::RealText => &self.real_text,
        }
    }
}

/// Do: execute LIKE, NOT LIKE, ESCAPE, wildcards, NULLs, BLOBs, numeric coercion, RealAffinity,
/// embedded NULs, multi-byte UTF-8, short ALTER-added columns with defaults, overflow pages
/// (>4 KiB), LEFT JOIN NULL rows, and 3-valued NOT (...) logic across both SQLite and PostgreSQL
/// dialects. Expect: both fused (`ColumnLike`) and unfused (`ScalarFunc::Like`) SQL queries agree
/// row-for-row with an independent pure-Rust DP + `Value::exec_like` oracle.
#[test]
fn fused_column_like_matches_independent_oracle_across_dialects() {
    for is_pg in [false, true] {
        let conn = if is_pg {
            open_dialect(Arc::new(PostgresDialect::new()))
        } else {
            open_dialect(Arc::new(SqliteDialect))
        };

        let create_docs = if is_pg {
            "CREATE TABLE docs (id bigint PRIMARY KEY, body text, num int8, real_col float8, tag text)"
        } else {
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT, num INTEGER, real_col REAL, tag TEXT)"
        };
        conn.execute(create_docs).unwrap();

        let big_start = format!("zephyr {}", "alpha beta gamma ".repeat(400));
        let big_mid = format!(
            "{} ZEPHYR {}",
            "alpha beta gamma ".repeat(200),
            "delta epsilon ".repeat(200)
        );
        let big_end = format!("{} zephyr", "alpha beta gamma ".repeat(400));
        let big_miss = "alpha beta gamma delta ".repeat(400);

        let mut ins = conn
            .prepare("INSERT INTO docs (id, body, num, real_col, tag) VALUES (?1, ?2, ?3, ?4, ?5)")
            .unwrap();
        let seed_rows: Vec<(i64, Value, Value, Value, Value)> = vec![
            (
                1,
                Value::from_text("The quick brown fox jumps over zephyr"),
                Value::from_i64(42),
                Value::from_i64(1),
                Value::from_text("a_b%c"),
            ),
            (
                2,
                Value::from_text("ZEPHYR at start and EXPRESS in middle"),
                Value::from_i64(-105),
                Value::from_f64(2.5),
                Value::from_text("aXbYc"),
            ),
            (
                3,
                Value::from_text("café naïve über Straße 東京 🚀 zephyr"),
                Value::from_i64(0),
                Value::from_i64(0),
                Value::from_text("café"),
            ),
            (
                4,
                Value::from_text("embedded\0zephyr after nul"),
                Value::from_i64(100),
                Value::from_f64(3.25),
                Value::from_text("nul\0tail"),
            ),
            (
                5,
                Value::from_text("zephyr\0hidden"),
                Value::from_i64(999),
                Value::from_f64(0.5),
                Value::from_text("ok"),
            ),
            (6, Value::Null, Value::Null, Value::Null, Value::Null),
            (
                7,
                Value::from_text(""),
                Value::from_i64(7),
                Value::from_i64(7),
                Value::from_text(""),
            ),
            (
                8,
                Value::from_text(big_start),
                Value::from_i64(8),
                Value::from_i64(8),
                Value::from_text("big1"),
            ),
            (
                9,
                Value::from_text(big_mid),
                Value::from_i64(9),
                Value::from_i64(9),
                Value::from_text("big2"),
            ),
            (
                10,
                Value::from_text(big_end),
                Value::from_i64(10),
                Value::from_i64(10),
                Value::from_text("big3"),
            ),
            (
                11,
                Value::from_text(big_miss),
                Value::from_i64(11),
                Value::from_i64(11),
                Value::from_text("big4"),
            ),
            (
                12,
                Value::from_text("aaaaaaaaaz"),
                Value::from_i64(12),
                Value::from_i64(12),
                Value::from_text("rep"),
            ),
            (
                13,
                Value::from_text("aaaaaaaaaa"),
                Value::from_i64(13),
                Value::from_i64(13),
                Value::from_text("a!"),
            ),
        ];
        for (id, body, num, real_col, tag) in seed_rows {
            ins.reset().unwrap();
            ins.bind_at(NonZero::new(1).unwrap(), Value::from_i64(id))
                .unwrap();
            ins.bind_at(NonZero::new(2).unwrap(), body).unwrap();
            ins.bind_at(NonZero::new(3).unwrap(), num).unwrap();
            ins.bind_at(NonZero::new(4).unwrap(), real_col).unwrap();
            ins.bind_at(NonZero::new(5).unwrap(), tag).unwrap();
            ins.run_collect_rows().unwrap();
        }

        // Also test BLOB stored inside a TEXT-affinity column (SQLite allows dynamic typing).
        if !is_pg {
            conn.execute(
                "INSERT INTO docs (id, body, num, real_col, tag) VALUES (14, x'7a6570687972', 14, 14, x'61')",
            )
            .unwrap();
            // Short record default via ALTER TABLE ADD COLUMN.
            conn.execute("ALTER TABLE docs ADD COLUMN added TEXT DEFAULT 'hello_world'")
                .unwrap();
            conn.execute(
                "INSERT INTO docs (id, body, num, real_col, tag, added) VALUES (15, 'tail', 15, 15, 't', 'other_val')",
            )
            .unwrap();
        }

        // Snapshot stored rows without any LIKE opcode so our Rust oracle evaluates directly on
        // the table's values.
        let stored_docs: Vec<StoredDoc> = rows(
            &conn,
            "SELECT id, body, tag, CAST(num AS TEXT), CAST(real_col AS TEXT) FROM docs ORDER BY id",
        )
        .into_iter()
        .map(|mut r| StoredDoc {
            id: r[0].as_int().unwrap(),
            body: std::mem::replace(&mut r[1], Value::Null),
            tag: std::mem::replace(&mut r[2], Value::Null),
            num_text: std::mem::replace(&mut r[3], Value::Null),
            real_text: std::mem::replace(&mut r[4], Value::Null),
        })
        .collect();

        type OracleFn = fn(&StoredDoc) -> Value;
        let cases: &[(&str, OracleFn)] = &[
            ("body LIKE '%zephyr%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%zephyr%"), None)
            }),
            ("body NOT LIKE '%zephyr%'", |d| {
                oracle_not(oracle_like(
                    d.col(Col::Body),
                    &Value::from_text("%zephyr%"),
                    None,
                ))
            }),
            ("body LIKE 'zephyr%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("zephyr%"), None)
            }),
            ("body LIKE '%zephyr'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%zephyr"), None)
            }),
            ("body LIKE ''", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text(""), None)
            }),
            ("body LIKE '%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%"), None)
            }),
            ("body LIKE '%%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%%"), None)
            }),
            ("body LIKE '%EXPRESS%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%EXPRESS%"), None)
            }),
            ("body LIKE '%quick%zephyr'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%quick%zephyr"), None)
            }),
            ("body LIKE '%alpha%zephyr%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%alpha%zephyr%"), None)
            }),
            ("body LIKE '%café%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%café%"), None)
            }),
            ("body LIKE '%東京%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%東京%"), None)
            }),
            ("body LIKE '%🚀%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%🚀%"), None)
            }),
            ("body LIKE '_____r%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("_____r%"), None)
            }),
            ("body LIKE '%aaaaz%'", |d| {
                oracle_like(d.col(Col::Body), &Value::from_text("%aaaaz%"), None)
            }),
            ("tag LIKE 'a!_b!%c' ESCAPE '!'", |d| {
                oracle_like(
                    d.col(Col::Tag),
                    &Value::from_text("a!_b!%c"),
                    Some(&Value::from_text("!")),
                )
            }),
            ("tag LIKE 'a!!' ESCAPE '!'", |d| {
                oracle_like(
                    d.col(Col::Tag),
                    &Value::from_text("a!!"),
                    Some(&Value::from_text("!")),
                )
            }),
            ("body LIKE NULL", |d| {
                oracle_like(d.col(Col::Body), &Value::Null, None)
            }),
            ("body NOT LIKE NULL", |d| {
                oracle_not(oracle_like(d.col(Col::Body), &Value::Null, None))
            }),
            ("NOT (body NOT LIKE '%zephyr%')", |d| {
                oracle_not(oracle_not(oracle_like(
                    d.col(Col::Body),
                    &Value::from_text("%zephyr%"),
                    None,
                )))
            }),
            ("body LIKE '%zephyr%' OR id = 6", |d| {
                oracle_or(
                    oracle_like(d.col(Col::Body), &Value::from_text("%zephyr%"), None),
                    Value::from_i64(i64::from(d.id == 6)),
                )
            }),
            ("num LIKE '1%'", |d| {
                oracle_like(d.col(Col::NumText), &Value::from_text("1%"), None)
            }),
            ("num LIKE '%42%'", |d| {
                oracle_like(d.col(Col::NumText), &Value::from_text("%42%"), None)
            }),
            ("real_col LIKE '1.0'", |d| {
                oracle_like(d.col(Col::RealText), &Value::from_text("1.0"), None)
            }),
            ("real_col LIKE '2.5'", |d| {
                oracle_like(d.col(Col::RealText), &Value::from_text("2.5"), None)
            }),
        ];

        // SQLite's patternCompare returns 0 (NOMATCH) for a pattern ending in an unescaped ESCAPE
        // character; PostgreSQL's LIKE (SQLSTATE 22025, case-sensitivity) is tracked separately
        // under docs/design/postgres.md, so keep SQLite trailing-escape pins on the SQLite leg.
        let sqlite_trailing_escape_cases: &[(&str, OracleFn)] = if is_pg {
            &[]
        } else {
            &[
                ("tag LIKE 'a!' ESCAPE '!'", |d| {
                    oracle_like(
                        d.col(Col::Tag),
                        &Value::from_text("a!"),
                        Some(&Value::from_text("!")),
                    )
                }),
                ("tag LIKE '%!' ESCAPE '!'", |d| {
                    oracle_like(
                        d.col(Col::Tag),
                        &Value::from_text("%!"),
                        Some(&Value::from_text("!")),
                    )
                }),
                ("tag LIKE '!' ESCAPE '!'", |d| {
                    oracle_like(
                        d.col(Col::Tag),
                        &Value::from_text("!"),
                        Some(&Value::from_text("!")),
                    )
                }),
            ]
        };

        for &(fused_pred, eval_oracle) in cases.iter().chain(sqlite_trailing_escape_cases.iter()) {
            let expected_scalar: Vec<Vec<Value>> = stored_docs
                .iter()
                .map(|doc| vec![Value::from_i64(doc.id), eval_oracle(doc)])
                .collect();
            let expected_where: Vec<Vec<Value>> = stored_docs
                .iter()
                .filter(|doc| oracle_truthy(&eval_oracle(doc)))
                .map(|doc| vec![Value::from_i64(doc.id)])
                .collect();

            let fused_where_sql = format!("SELECT id FROM docs WHERE {fused_pred} ORDER BY id");
            let unfused_pred = fused_pred
                .replace("body", "(CASE WHEN 1 THEN body END)")
                .replace("tag", "(CASE WHEN 1 THEN tag END)")
                .replace("num", "(CASE WHEN 1 THEN num END)")
                .replace("real_col", "(CASE WHEN 1 THEN real_col END)");
            let unfused_where_sql = format!("SELECT id FROM docs WHERE {unfused_pred} ORDER BY id");

            assert_eq!(
                rows(&conn, &fused_where_sql),
                expected_where,
                "dialect_pg={is_pg} fused WHERE mismatch vs independent oracle for `{fused_pred}`"
            );
            assert_eq!(
                rows(&conn, &unfused_where_sql),
                expected_where,
                "dialect_pg={is_pg} unfused WHERE mismatch vs independent oracle for `{fused_pred}`"
            );

            // Also verify scalar expression position (SELECT col LIKE pat).
            let scalar_fused = format!("SELECT id, ({fused_pred}) FROM docs ORDER BY id");
            let scalar_unfused = format!("SELECT id, ({unfused_pred}) FROM docs ORDER BY id");
            assert_eq!(
                rows(&conn, &scalar_fused),
                expected_scalar,
                "dialect_pg={is_pg} fused SELECT scalar mismatch vs independent oracle for `{fused_pred}`"
            );
            assert_eq!(
                rows(&conn, &scalar_unfused),
                expected_scalar,
                "dialect_pg={is_pg} unfused SELECT scalar mismatch vs independent oracle for `{fused_pred}`"
            );
        }

        // Verify BLOB-before-NULL rule and ALTER TABLE ADD COLUMN DEFAULT on SQLite.
        if !is_pg {
            assert_eq!(
                rows(
                    &conn,
                    "SELECT body LIKE NULL, body LIKE x'7a6570687972', body NOT LIKE NULL FROM docs WHERE id = 14"
                ),
                vec![vec![
                    Value::from_i64(0),
                    Value::from_i64(0),
                    Value::from_i64(1)
                ]],
                "BLOB column must return 0 for LIKE NULL and LIKE BLOB, 1 for NOT LIKE NULL"
            );
            let expected_added: Vec<Vec<Value>> =
                (1..=14).map(|i| vec![Value::from_i64(i)]).collect();
            assert_eq!(
                rows(
                    &conn,
                    "SELECT id FROM docs WHERE added LIKE '%world%' ORDER BY id"
                ),
                expected_added,
                "ALTER TABLE ADD COLUMN DEFAULT must match short records identically"
            );
        }

        // Verify LEFT JOIN null-row cursor handling.
        let create_left = if is_pg {
            "CREATE TABLE lside (lid bigint PRIMARY KEY)"
        } else {
            "CREATE TABLE lside (lid INTEGER PRIMARY KEY)"
        };
        conn.execute(create_left).unwrap();
        conn.execute("INSERT INTO lside VALUES (1), (999)").unwrap();
        assert_eq!(
            rows(
                &conn,
                "SELECT l.lid, d.body LIKE '%zephyr%' FROM lside l LEFT JOIN docs d ON d.id = l.lid ORDER BY l.lid"
            ),
            vec![
                vec![Value::from_i64(1), Value::from_i64(1)],
                vec![Value::from_i64(999), Value::Null],
            ]
        );
    }
}

/// Do: rebind a single prepared LIKE statement across diverse patterns (rare, common, absent,
/// prefix, suffix, wildcard, Unicode, NULL, BLOB) on both SQLite and PostgreSQL dialects.
/// Expect: every execution matches the independent pure-Rust DP + `Value::exec_like` oracle.
#[test]
fn prepared_statement_pattern_rebind_invalidates_cached_matcher() {
    for is_pg in [false, true] {
        let conn = if is_pg {
            open_dialect(Arc::new(PostgresDialect::new()))
        } else {
            open_dialect(Arc::new(SqliteDialect))
        };
        let ddl = if is_pg {
            "CREATE TABLE items (id bigint PRIMARY KEY, body text NOT NULL)"
        } else {
            "CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT NOT NULL)"
        };
        conn.execute(ddl).unwrap();
        let mut ins = conn
            .prepare("INSERT INTO items (id, body) VALUES (?1, ?2)")
            .unwrap();
        let mut stored: Vec<(i64, Value)> = Vec::new();
        for i in 1..=250i64 {
            let body = if i % 50 == 0 {
                format!("row {i} carries ZEPHYR payload express")
            } else if i % 10 == 0 {
                format!("row {i} carries quorum café")
            } else {
                format!("row {i} ordinary text alpha beta")
            };
            let body_val = Value::from_text(body);
            ins.reset().unwrap();
            ins.bind_at(NonZero::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZero::new(2).unwrap(), body_val.clone())
                .unwrap();
            ins.run_collect_rows().unwrap();
            stored.push((i, body_val));
        }

        let sql = "SELECT id FROM items WHERE body LIKE ?1 ORDER BY id";
        let mut stmt = conn.prepare(sql).unwrap();

        let patterns = [
            Value::from_text("%zephyr%"),
            Value::from_text("%quorum%"),
            Value::from_text("%zzqxv%"),
            Value::from_text("row 50%"),
            Value::from_text("%express"),
            Value::from_text("%café%"),
            Value::from_text("row _0 %"),
            Value::from_text("%"),
            Value::from_text(""),
            Value::Null,
            Value::from_blob(b"%zephyr%".to_vec()),
            Value::from_text("%zephyr%"),
        ];

        for pat in patterns {
            stmt.reset().unwrap();
            stmt.bind_at(NonZero::new(1).unwrap(), pat.clone()).unwrap();
            let got = stmt.run_collect_rows().unwrap();

            let want: Vec<Vec<Value>> = stored
                .iter()
                .filter(|(_, body)| oracle_truthy(&oracle_like(body, &pat, None)))
                .map(|(id, _)| vec![Value::from_i64(*id)])
                .collect();

            assert_eq!(got, want, "dialect_pg={is_pg} rebind mismatch for {pat:?}");
        }
    }
}

/// Do: run multi-LIKE queries (both fused `ColumnLike` and unfused `ScalarFunc::Like` across
/// distinct PCs, including SQLite `like()+like()`) and per-row dynamic pattern queries
/// (`a LIKE pat`, `(a || '') LIKE pat`, `a LIKE pat ESCAPE esc`, and SQLite `like(pat, a)`) with
/// distinct, alternating, repeated-run, wildcard, Unicode, NUL, NULL, and BLOB patterns across
/// SQLite and PostgreSQL dialects.
/// Expect: every query agrees row-for-row with the independent pure-Rust DP + `Value::exec_like`
/// oracle on first execution and after `reset()`.
#[test]
fn multi_like_and_dynamic_per_row_patterns_match_independent_oracle_across_dialects() {
    for is_pg in [false, true] {
        let conn = if is_pg {
            open_dialect(Arc::new(PostgresDialect::new()))
        } else {
            open_dialect(Arc::new(SqliteDialect))
        };
        let ddl = if is_pg {
            "CREATE TABLE events (id bigint PRIMARY KEY, a text, b text, pat text, esc text)"
        } else {
            "CREATE TABLE events (id INTEGER PRIMARY KEY, a TEXT, b TEXT, pat TEXT, esc TEXT)"
        };
        conn.execute(ddl).unwrap();

        let mut ins = conn
            .prepare("INSERT INTO events (id, a, b, pat, esc) VALUES (?1, ?2, ?3, ?4, ?5)")
            .unwrap();
        let mut stored: Vec<(i64, Value, Value, Value, Value)> = Vec::new();
        for i in 1..=120i64 {
            let a = match i % 12 {
                0 => Value::Null,
                1 => Value::from_text(format!("row {i} ZEPHYR café tok{i}")),
                2 => Value::from_text(format!("row {i} alpha_beta%gamma tok{i}")),
                3 => Value::from_text(format!("row {i} embedded\0zephyr tok{i}")),
                4 => Value::from_text(format!("row {i} quorum payload tok{i}")),
                5 => Value::from_text(format!("row {i} zephyr express tok{i}")),
                _ => Value::from_text(format!("row {i} ordinary body tok{i}")),
            };
            let b = match i % 5 {
                0 => Value::from_text(format!("msg {i} EXPRESS tail")),
                1 => Value::from_text(format!("msg {i} express mid")),
                2 => Value::Null,
                _ => Value::from_text(format!("msg {i} plain")),
            };
            // Mix distinct per-row patterns, alternating patterns, consecutive repeated runs,
            // escapes, and NULLs to exercise every LikeMatcherSlot transition.
            let (pat, esc) = if i <= 30 {
                // Every row has a unique pattern (`tok1`, `tok2`, ...) — exercises SeenOnce reuse.
                (Value::from_text(format!("%tok{i}%")), Value::Null)
            } else if i <= 60 {
                // Alternating patterns — must never compile or produce stale hits.
                if i % 2 == 0 {
                    (Value::from_text("%zephyr%"), Value::Null)
                } else {
                    (Value::from_text("%quorum%"), Value::Null)
                }
            } else if i <= 80 {
                // Consecutive runs of identical patterns — promotes to CompiledLike mid-scan.
                if i <= 70 {
                    (Value::from_text("%café%"), Value::Null)
                } else {
                    (Value::from_text("%ordinary%"), Value::Null)
                }
            } else if i <= 100 {
                // Escaped patterns with per-row escape characters.
                if i % 2 == 0 {
                    (Value::from_text("%!_beta!%gamma%"), Value::from_text("!"))
                } else {
                    (
                        Value::from_text("%\\_beta\\%gamma%"),
                        Value::from_text("\\"),
                    )
                }
            } else if i <= 110 {
                (Value::Null, Value::Null)
            } else {
                (Value::from_text(format!("row {i}%tok{i}")), Value::Null)
            };

            ins.reset().unwrap();
            ins.bind_at(NonZero::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZero::new(2).unwrap(), a.clone()).unwrap();
            ins.bind_at(NonZero::new(3).unwrap(), b.clone()).unwrap();
            ins.bind_at(NonZero::new(4).unwrap(), pat.clone()).unwrap();
            ins.bind_at(NonZero::new(5).unwrap(), esc.clone()).unwrap();
            ins.run_collect_rows().unwrap();
            stored.push((i, a, b, pat, esc));
        }

        if !is_pg {
            conn.execute(
                "INSERT INTO events (id, a, b, pat, esc) VALUES (121, x'7a6570687972', 'express', '%zephyr%', NULL)",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO events (id, a, b, pat, esc) VALUES (122, 'zephyr', 'express', x'257a657068797225', NULL)",
            )
            .unwrap();
            stored.push((
                121,
                Value::from_blob(b"zephyr".to_vec()),
                Value::from_text("express"),
                Value::from_text("%zephyr%"),
                Value::Null,
            ));
            stored.push((
                122,
                Value::from_text("zephyr"),
                Value::from_text("express"),
                Value::from_blob(b"%zephyr%".to_vec()),
                Value::Null,
            ));
        }

        // 1. Multi-LIKE fused (`ColumnLike` x 2) and unfused (`ScalarFunc::Like` x 2).
        let fused_multi_sql =
            "SELECT id FROM events WHERE a LIKE '%zephyr%' AND b LIKE '%express%' ORDER BY id";
        let unfused_multi_sql = "SELECT id FROM events WHERE (CASE WHEN 1 THEN a END) LIKE '%zephyr%' AND (CASE WHEN 1 THEN b END) LIKE '%express%' ORDER BY id";
        assert!(
            explain_opcodes(&conn, fused_multi_sql)
                .iter()
                .filter(|op| *op == "ColumnLike")
                .count()
                >= 2,
            "fused multi-LIKE should emit >= 2 ColumnLike ops"
        );
        assert!(
            explain_opcodes(&conn, unfused_multi_sql)
                .iter()
                .filter(|op| *op == "Function")
                .count()
                >= 2,
            "unfused multi-LIKE should emit >= 2 Function(Like) ops"
        );
        let want_multi: Vec<Vec<Value>> = stored
            .iter()
            .filter(|(_, a, b, _, _)| {
                oracle_truthy(&oracle_like(a, &Value::from_text("%zephyr%"), None))
                    && oracle_truthy(&oracle_like(b, &Value::from_text("%express%"), None))
            })
            .map(|(id, _, _, _, _)| vec![Value::from_i64(*id)])
            .collect();
        let mut fused_multi_stmt = conn.prepare(fused_multi_sql).unwrap();
        let mut unfused_multi_stmt = conn.prepare(unfused_multi_sql).unwrap();
        for run in 0..2 {
            fused_multi_stmt.reset().unwrap();
            unfused_multi_stmt.reset().unwrap();
            assert_eq!(
                fused_multi_stmt.run_collect_rows().unwrap(),
                want_multi,
                "dialect_pg={is_pg} run={run} fused multi-LIKE mismatch"
            );
            assert_eq!(
                unfused_multi_stmt.run_collect_rows().unwrap(),
                want_multi,
                "dialect_pg={is_pg} run={run} unfused multi-LIKE mismatch"
            );
        }

        // 2. Per-row dynamic pattern (`a LIKE pat`) fused and unfused, in WHERE and SELECT.
        let want_dyn_scalar: Vec<Vec<Value>> = stored
            .iter()
            .map(|(id, a, _, pat, _)| vec![Value::from_i64(*id), oracle_like(a, pat, None)])
            .collect();
        let want_dyn_where: Vec<Vec<Value>> = stored
            .iter()
            .filter(|(_, a, _, pat, _)| oracle_truthy(&oracle_like(a, pat, None)))
            .map(|(id, _, _, _, _)| vec![Value::from_i64(*id)])
            .collect();

        let mut dyn_fused_where = conn
            .prepare("SELECT id FROM events WHERE a LIKE pat ORDER BY id")
            .unwrap();
        let mut dyn_unfused_where = conn
            .prepare("SELECT id FROM events WHERE (CASE WHEN 1 THEN a END) LIKE pat ORDER BY id")
            .unwrap();
        for run in 0..2 {
            dyn_fused_where.reset().unwrap();
            dyn_unfused_where.reset().unwrap();
            assert_eq!(
                dyn_fused_where.run_collect_rows().unwrap(),
                want_dyn_where,
                "dialect_pg={is_pg} run={run} dynamic fused WHERE mismatch"
            );
            assert_eq!(
                dyn_unfused_where.run_collect_rows().unwrap(),
                want_dyn_where,
                "dialect_pg={is_pg} run={run} dynamic unfused WHERE mismatch"
            );
        }
        assert_eq!(
            rows(&conn, "SELECT id, a LIKE pat FROM events ORDER BY id"),
            want_dyn_scalar,
            "dialect_pg={is_pg} dynamic fused SELECT mismatch"
        );
        assert_eq!(
            rows(
                &conn,
                "SELECT id, (CASE WHEN 1 THEN a END) LIKE pat FROM events ORDER BY id"
            ),
            want_dyn_scalar,
            "dialect_pg={is_pg} dynamic unfused SELECT mismatch"
        );

        // 3. Per-row dynamic pattern + per-row dynamic ESCAPE character.
        let want_dyn_esc: Vec<Vec<Value>> = stored
            .iter()
            .filter(|(_, _, _, _, esc)| !matches!(esc, Value::Null))
            .map(|(id, a, _, pat, esc)| vec![Value::from_i64(*id), oracle_like(a, pat, Some(esc))])
            .collect();
        assert_eq!(
            rows(
                &conn,
                "SELECT id, a LIKE pat ESCAPE esc FROM events WHERE esc IS NOT NULL ORDER BY id"
            ),
            want_dyn_esc,
            "dialect_pg={is_pg} dynamic ESCAPE fused mismatch"
        );
        assert_eq!(
            rows(
                &conn,
                "SELECT id, (CASE WHEN 1 THEN a END) LIKE pat ESCAPE esc FROM events WHERE esc IS NOT NULL ORDER BY id"
            ),
            want_dyn_esc,
            "dialect_pg={is_pg} dynamic ESCAPE unfused mismatch"
        );

        // 4. SQLite functional `like(pat, str)` in multi-LIKE sum and per-row dynamic pattern.
        if !is_pg {
            let like_sum_sql = "SELECT id, like('%zephyr%', a) + like('%express%', b) + like('%café%', a) FROM events WHERE a IS NOT NULL AND b IS NOT NULL ORDER BY id";
            assert!(
                explain_opcodes(&conn, like_sum_sql)
                    .iter()
                    .filter(|op| *op == "Function")
                    .count()
                    >= 3,
                "like()+like()+like() should emit >= 3 Function(Like) ops"
            );
            let want_sum: Vec<Vec<Value>> = stored
                .iter()
                .filter(|(_, a, b, _, _)| !matches!(a, Value::Null) && !matches!(b, Value::Null))
                .map(|(id, a, b, _, _)| {
                    let s1 = oracle_like(a, &Value::from_text("%zephyr%"), None)
                        .as_int()
                        .unwrap();
                    let s2 = oracle_like(b, &Value::from_text("%express%"), None)
                        .as_int()
                        .unwrap();
                    let s3 = oracle_like(a, &Value::from_text("%café%"), None)
                        .as_int()
                        .unwrap();
                    vec![Value::from_i64(*id), Value::from_i64(s1 + s2 + s3)]
                })
                .collect();
            assert_eq!(rows(&conn, like_sum_sql), want_sum);

            assert_eq!(
                rows(&conn, "SELECT id, like(pat, a) FROM events ORDER BY id"),
                want_dyn_scalar
            );
        }
    }
}

/// Do: inspect EXPLAIN opcodes and query plans on K0 SEARCH (`SELECT session, id FROM events WHERE
/// text LIKE ?1 ORDER BY at DESC LIMIT ?2`), PostgreSQL `like_substring` (`SELECT id FROM items
/// WHERE body LIKE $1 LIMIT 20`), and pure ordered LIMIT queries without LIKE.
/// Expect:
/// 1. K0 SEARCH emits fused `ColumnLike` on `events.text`.
/// 2. PostgreSQL `like_substring` emits fused `ColumnLike` and scans `items` sequentially.
/// 3. Pure `ORDER BY at DESC LIMIT ?1` (no LIKE filter) still uses `events_by_time` (Decision 16/17).
#[test]
fn search_queries_emit_fused_column_like_across_dialects() {
    // 1. K0 SEARCH (SQLite dialect)
    let conn = open_dialect(Arc::new(SqliteDialect));
    conn.execute(
        "CREATE TABLE events (session TEXT NOT NULL, id TEXT NOT NULL, seq INTEGER NOT NULL, at INTEGER NOT NULL, parent TEXT, by TEXT, kind TEXT NOT NULL, level TEXT, tool TEXT, status TEXT, text TEXT NOT NULL, body TEXT NOT NULL, rev INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (session, id))",
    )
    .unwrap();
    conn.execute("CREATE INDEX events_by_time ON events (at)")
        .unwrap();

    let k0_sql = "SELECT session, id FROM events WHERE text LIKE ?1 ORDER BY at DESC LIMIT ?2";
    let k0_ops = explain_opcodes(&conn, k0_sql);
    assert!(
        k0_ops.iter().any(|op| op == "ColumnLike"),
        "K0 SEARCH should emit fused ColumnLike, got opcodes: {k0_ops:?}"
    );

    // Decision 16/17 guard: pure ORDER BY at DESC LIMIT ?1 (no LIKE) still uses events_by_time.
    let ordered_only = plan(
        &conn,
        "SELECT session, id FROM events ORDER BY at DESC LIMIT ?1",
    );
    assert!(
        ordered_only.iter().any(|p| p.contains("events_by_time")),
        "unfiltered ORDER BY at DESC LIMIT ?1 must keep using events_by_time, got: {ordered_only:?}"
    );

    // 2. Suite like_substring (PostgreSQL dialect with BIGINT PRIMARY KEY autoindex)
    let pg = open_dialect(Arc::new(PostgresDialect::new()));
    pg.execute(
        "CREATE TABLE items (id bigint PRIMARY KEY, k bigint NOT NULL, grp bigint NOT NULL, owner bigint NOT NULL, price float8 NOT NULL, qty bigint NOT NULL, flag int8 NOT NULL, created bigint NOT NULL, name text NOT NULL, body text NOT NULL, data bytea NOT NULL, doc text NOT NULL, note text)",
    )
    .unwrap();
    let pg_sql = "SELECT id FROM items WHERE body LIKE $1 LIMIT 20";
    let pg_plan = plan(&pg, pg_sql);
    assert!(
        pg_plan.iter().any(|p| p == "SCAN items"),
        "PG like_substring should scan items sequentially, got: {pg_plan:?}"
    );
    let pg_ops = explain_opcodes(&pg, pg_sql);
    assert!(
        pg_ops.iter().any(|op| op == "ColumnLike"),
        "PG like_substring should emit fused ColumnLike, got opcodes: {pg_ops:?}"
    );
}
