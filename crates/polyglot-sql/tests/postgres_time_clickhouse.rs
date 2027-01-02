use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn parse_time_zone_suffixes_and_preserve_the_type() {
    let sql = "SELECT TIME WITH TIME ZONE '12:34:56+05', TIME WITHOUT TIME ZONE '12:34', TIMETZ '10:20-03'";
    let out = transpile(sql, DialectType::PostgreSQL, DialectType::PostgreSQL).unwrap();
    assert_eq!(
        out[0],
        "SELECT CAST('12:34:56+05' AS TIMETZ), CAST('12:34' AS TIME), CAST('10:20-03' AS TIMETZ)"
    );
    assert_eq!(pg("SELECT time FROM t"), "SELECT time FROM t");
}

#[test]
fn separate_the_local_clock_from_the_offset() {
    for ty in ["TIMETZ", "TIME WITH TIME ZONE"] {
        let sql = |field| {
            pg(&format!(
                "SELECT EXTRACT({field} FROM {ty} '2021-08-01 00:03:04.123456-04:30')"
            ))
        };
        assert_eq!(sql("timezone"), "SELECT -16200");
        assert_eq!(sql("timezone_hour"), "SELECT -4");
        assert_eq!(sql("timezone_minute"), "SELECT -30");
        assert_eq!(
            sql("epoch"),
            "SELECT minus(toDecimal64(toTime64('00:03:04.123456', 6), 6), -16200)"
        );
        assert!(!sql("hour").contains("minus"));
    }
    assert_eq!(
        pg("SELECT date_part('timezone_minute', '01:10+05:45'::timetz)"),
        "SELECT toFloat64(45)"
    );
}

#[test]
fn fractional_fields_include_whole_seconds() {
    let sql = |unit| {
        pg(&format!(
            "SELECT EXTRACT({unit} FROM TIME '10:11:59.123456')"
        ))
    };
    assert!(sql("second")
        .contains("modulo(toDecimal64(toTime64('10:11:59.123456', 6), 6), toDecimal64(60, 6))"));
    assert!(sql("milliseconds").ends_with(", 1000)"));
    assert!(sql("microsecond").ends_with(", 1000000)"));
    assert!(pg("SELECT EXTRACT(epoch FROM TIME '10:11')").contains("toTime64('10:11:00',"));
}

#[test]
fn do_not_guess_an_offset_or_round_unsupported_inputs() {
    for value in [
        "TIMETZ '10:11:12'",
        "TIMETZ '10:11:12 PST'",
        "TIME '24:10:00'",
        "TIME '01:02:03.4567891'",
        "x::timetz",
    ] {
        let out = pg(&format!("SELECT EXTRACT(epoch FROM {value})"));
        assert!(!out.contains("toTime64"), "{out}");
    }
}

#[test]
fn local_times_drop_numeric_offsets_and_expand_compact_input() {
    assert_eq!(
        pg("SELECT TIME WITHOUT TIME ZONE 'T040506.789-08', TIME '12:34'"),
        "SELECT toTime64('04:05:06.789', 6), toTime64('12:34:00', 0)"
    );
    assert_eq!(
        pg("SELECT extract(timezone FROM TIMETZ '04:05:06 UTC')"),
        "SELECT 0"
    );
    assert!(!pg("SELECT extract(epoch FROM TIME '2023-02-29 12:00')").contains("toTime64"));
}

#[test]
fn interval_arithmetic_wraps_at_midnight() {
    for sql in [
        "SELECT INTERVAL '2 days' + TIME '12:23:34'",
        "SELECT TIME '00:01:00.000001' - INTERVAL '3 hours'",
        "SELECT TIME '23:59:59' + INTERVAL '1.5 seconds'",
        "SELECT TIME '23:30' + INTERVAL '01:02'",
    ] {
        let out = pg(sql);
        assert!(
            out.contains("positiveModulo(") && out.contains("toDecimal64(86400, 6)"),
            "{out}"
        );
    }
    assert!(!pg("SELECT DATE '2020-01-01' + INTERVAL '2 days'").contains("positiveModulo"));
}
