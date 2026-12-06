//! What the corpus tests share (T-PG.5.2).

/// Statements 19's grammar accepts and one of its actions then refuses, that the tables accept
/// (measured on 5de64f2c, aarch64-apple-darwin, with 19's FOREIGN KEY and constraint attribute
/// actions ported: 9 0A000, 3 22023, 18 42601; 33 on 392ad693 and 7dc1f992: 10 0A000, 3 22023,
/// 20 42601; 34 before PartitionSpec's action refused create_table.sql #83's PARTITION BY MAGIC, 35
/// before CopyStmt's refused copy2.sql #62's COPY TO with WHERE); lower it as actions are ported.
pub const REFUSED_IN_ACTIONS: usize = 30;

/// Regression statements whose every rule has a ported action and whose tree is 19's (FNV-1a 64 of
/// the oracle's text, corpus.digest): 16672 measured on aarch64-apple-darwin with 19's OVER and
/// WINDOW (default frame), CREATE INDEX, ANALYZE and ON CONFLICT DO NOTHING / DO UPDATE ported
/// (15585 with 19's `*`, the A_Expr kinds past AEXPR_OP (ANY, ALL, IN, BETWEEN, LIKE, ILIKE,
/// DISTINCT, NULLIF), BooleanTest, NOT, CASE, COALESCE, GREATEST, LEAST, ARRAY[], ROW(),
/// SubLinks, DISTINCT, HAVING, OFFSET, VALUES rows, UNION, INTERSECT, EXCEPT and WITH ported,
/// 12978 with 19's DELETE (USING,
/// RETURNING and its WITH options, ONLY, a target's alias, WHERE CURRENT OF) ported, 12293
/// on 5de64f2c with 19's named table constraints, FOREIGN KEY and constraint attributes, 10428 on 392ad693 with the
/// `::` cast, SET, RESET and SHOW's general forms and the drivers' startup statements, 6748 with
/// PARTITION BY, 6686 with pgbench -i's DDL, COPY, commit, and psql's SET and SHOW, 5397 with every
/// pgbench DML statement, 5169 before its partition query, 1074 with TPC-B, 857 with its UPDATE, 738
/// with BEGIN and END only); raise it as actions are ported, never lower it.
pub const TREES_EQUAL: usize = 16672;
