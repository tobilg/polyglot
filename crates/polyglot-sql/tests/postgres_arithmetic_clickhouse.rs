use polyglot_sql::{transpile, DialectType};

fn ch(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn defer_constant_zero_until_the_branch_is_selected() {
    let sql = ch("SELECT CASE 1 WHEN 0 THEN 1/0 WHEN 1 THEN 1 ELSE 2/0 END");
    assert_eq!(sql.matches("materialize(").count(), 2, "{sql}");
    assert!(ch("SELECT 1/0").contains("intDiv("));
    assert!(!ch("SELECT 7/2").contains("materialize("));
    assert!(!ch("SELECT 1.0/0").contains("materialize("));
}

#[test]
fn widen_the_dividend_for_remainder_by_minus_one() {
    let sql = ch("SELECT (-9223372036854775808)::int8 % (-1)::int8");
    assert!(sql.contains("modulo(toInt128("), "{sql}");
    assert!(sql.ends_with("AS Nullable(Int64))"), "{sql}");
    let sql = ch("SELECT CAST(x AS INTEGER) % -1 FROM t");
    assert!(sql.contains("modulo(toInt64("), "{sql}");
    for sql in [
        "SELECT 7 % 3",
        "SELECT x % -1 FROM t",
        "SELECT 7.5 % -1",
        "SELECT 7 % 0",
    ] {
        assert!(!ch(sql).contains("modulo("), "{sql}");
    }
}
