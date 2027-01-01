use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn unconstrained_numeric_keeps_its_scale_before_rounding() {
    assert_eq!(
        pg("SELECT round(2.5::decimal)"),
        "SELECT round('2.5'::Nullable(Decimal(18, 1)))"
    );
    assert_eq!(
        pg("SELECT '-0.050'::numeric"),
        "SELECT '-0.050'::Nullable(Decimal(18, 3))"
    );
    assert_eq!(
        pg("SELECT CAST(0.29 AS NUMERIC)"),
        "SELECT CAST('0.29' AS Nullable(Decimal(18, 2)))"
    );
    assert_eq!(
        pg("SELECT 1.2::numeric(8, 3)"),
        "SELECT 1.2::Nullable(Decimal(8, 3))"
    );
    assert_eq!(pg("SELECT x::decimal"), "SELECT x::Nullable(Decimal)");
}

#[test]
fn to_number_uses_decimal_scale_and_only_removes_requested_separators() {
    assert_eq!(
        pg("SELECT to_number(s, '9,999.99')"),
        "SELECT toDecimal128(replaceAll(trimBoth(s), ',', ''), 2)"
    );
    assert_eq!(
        pg("SELECT to_number(s, 'FM9999')"),
        "SELECT toDecimal128(trimBoth(s), 0)"
    );
    assert!(!pg("SELECT to_number(s, '99V99')").contains("toDecimal"));
}

#[test]
fn integer_masks_handle_fill_zero_padding_and_overflow() {
    let out = pg("SELECT to_char(i::int, '009')");
    assert!(out.contains("'###'"), "{out}");
    assert!(out.contains("'0'"), "{out}");
    assert!(out.ends_with(", 4, ' ')"), "{out}");
    assert!(!pg("SELECT to_char(10, 'FM99')").contains("leftPad"));
    assert!(!pg("SELECT to_char(x, '999.99')").contains("leftPad"));
}
