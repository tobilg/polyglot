//! A one-item IN list written with parentheses must keep them for DuckDB.
//! DuckDB reads `x IN y` (no parentheses) as list or string containment, so
//! `'b' IN 'abc'` is true while `'b' IN ('abc')` is false. Only the source
//! form without parentheses (`'red' IN tbl.flags`) is written without them.
use polyglot_sql::DialectType;

fn transpile(sql: &str, source: DialectType, target: DialectType) -> String {
    polyglot_sql::transpile(sql, source, target)
        .unwrap()
        .remove(0)
}

fn spark_to_duckdb(sql: &str) -> String {
    transpile(sql, DialectType::Spark, DialectType::DuckDB)
}

#[test]
fn bare_column_keeps_parentheses() {
    assert_eq!(
        spark_to_duckdb("SELECT * FROM t WHERE a IN (b)"),
        "SELECT * FROM t WHERE a IN (b)"
    );
}

#[test]
fn qualified_column_keeps_parentheses() {
    assert_eq!(
        spark_to_duckdb("SELECT * FROM t WHERE t.a IN (t.b)"),
        "SELECT * FROM t WHERE t.a IN (t.b)"
    );
}

#[test]
fn not_in_keeps_parentheses() {
    assert_eq!(
        spark_to_duckdb("SELECT * FROM t WHERE a NOT IN (b)"),
        "SELECT * FROM t WHERE NOT a IN (b)"
    );
}

#[test]
fn cast_and_literal_items_unchanged() {
    assert_eq!(
        spark_to_duckdb("SELECT * FROM t WHERE a IN (CAST(b AS STRING))"),
        "SELECT * FROM t WHERE a IN (TRY_CAST(b AS TEXT))"
    );
    assert_eq!(
        spark_to_duckdb("SELECT * FROM t WHERE a IN ('x')"),
        "SELECT * FROM t WHERE a IN ('x')"
    );
}

#[test]
fn multi_item_list_unchanged() {
    assert_eq!(
        spark_to_duckdb("SELECT * FROM t WHERE a IN (b, c)"),
        "SELECT * FROM t WHERE a IN (b, c)"
    );
}

#[test]
fn duckdb_list_membership_without_parentheses_unchanged() {
    for sql in [
        "SELECT * FROM t WHERE 'red' IN tbl.flags",
        "SELECT * FROM t WHERE NOT 'red' IN tbl.flags",
    ] {
        assert_eq!(
            transpile(sql, DialectType::DuckDB, DialectType::DuckDB),
            sql
        );
    }
}
