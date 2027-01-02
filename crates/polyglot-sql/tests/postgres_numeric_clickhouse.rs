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

#[test]
fn retain_decimal_scale_in_values_rows() {
    let out = pg("SELECT x FROM (VALUES (0.1::numeric), (CAST(0.2 AS decimal))) AS t(x)");
    assert_eq!(out.matches("Decimal(18, 1)").count(), 2, "{out}");
}

#[test]
fn decimal_remainder_scales_the_integer_operand() {
    for sql in [
        "SELECT 2.5::numeric % 2",
        "SELECT mod(2.5::numeric, 2)",
        "SELECT -2.5::numeric(10,1) % 2",
    ] {
        let out = pg(sql);
        assert!(
            out.contains("modulo(") && out.contains("toDecimal128(2, 1)"),
            "{out}"
        );
    }
    assert!(pg("SELECT 4.55::numeric % (-2)").contains("toDecimal128((-2), 2)"));
    assert!(pg("SELECT 5 % 2.51::numeric").contains("modulo(toDecimal128(5, 2)"));
    for sql in [
        "SELECT 7 % 2",
        "SELECT 2.5::numeric % x",
        "SELECT 5.1::numeric % 2.5::numeric",
    ] {
        assert!(!pg(sql).contains("toDecimal128"));
    }
}
