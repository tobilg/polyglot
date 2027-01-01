use polyglot_sql::{transpile, DialectType};

fn ch(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn uses_signed_widths_and_masked_counts() {
    let sql = ch("SELECT 1 << 31, (-8)::int4 >> -1, 1::bigint << 65");
    assert_eq!(sql.matches("bitShiftLeft(").count(), 2, "{sql}");
    assert!(sql.contains("bitShiftRight("), "{sql}");
    assert!(sql.contains("bitAnd(toUInt8(65), 63)"), "{sql}");
    assert!(sql.contains("bitAnd(toUInt8(-1), 31)"), "{sql}");
    let nested = ch("SELECT 1 << 31 >> 31");
    assert!(
        nested.contains("bitShiftLeft(") && nested.contains("bitShiftRight("),
        "{nested}"
    );
}

#[test]
fn smallint_shifts_promote_then_narrow() {
    let sql = ch("SELECT (-8)::smallint >> 31");
    assert!(sql.contains("CAST(bitShiftRight("), "{sql}");
    assert!(
        sql.contains("Int32") && sql.ends_with(" AS Nullable(Int16))"),
        "{sql}"
    );
}

#[test]
fn integer_operators_use_the_wider_type() {
    let sql = ch("SELECT 13::smallint # 7::bigint, 3 & 2, 7 | 8");
    assert!(sql.contains("bitXor(") && sql.contains("Int64"), "{sql}");
    assert!(sql.contains("bitAnd(") && sql.contains("bitOr("), "{sql}");
}

#[test]
fn leaves_noninteger_and_unresolved_inputs_alone() {
    for sql in [
        "SELECT x << 1 FROM t",
        "SELECT '192.0.2.1'::inet << '192.0.2.0/24'::inet",
        "SELECT B'01' # B'10'",
    ] {
        let out = ch(sql);
        assert!(
            !out.contains("bitShift") && !out.contains("bitXor"),
            "{out}"
        );
    }
}
