use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn format_dates_and_preserve_quoted_text() {
    assert_eq!(
        pg(r#"SELECT to_char(ts, 'YYYY-MM-DD"T"HH24:MI:SS')"#),
        "SELECT formatDateTime(ts, '%Y-%m-%dT%H:%i:%S')"
    );
    assert_eq!(
        pg("SELECT to_char(ts, 'IYYY-IW-ID')"),
        "SELECT formatDateTime(ts, '%G-%V-%u')"
    );
    assert_eq!(
        pg(r#"SELECT to_char(ts, 'yyyy"%MM"dd')"#),
        "SELECT formatDateTime(ts, '%Y%%MM%d')"
    );
}

#[test]
fn parse_dates_and_timestamps_with_distinct_month_and_minute() {
    assert_eq!(
        pg("SELECT to_date(s, 'YYYYMMDD')"),
        "SELECT toDate32(parseDateTime64(s, '%Y%m%d'))"
    );
    assert_eq!(
        pg("SELECT to_timestamp(s, 'yyyy-mm-dd  hh24:mi:ss.ms')"),
        "SELECT parseDateTime64(replaceRegexpAll(trimBoth(s), ' +', ' '), '%Y-%m-%d %H:%i:%S.%f')"
    );
    assert_eq!(pg("SELECT to_timestamp(seconds)"),"SELECT fromUnixTimestamp64Micro(toInt64(roundBankers(multiply(toFloat64(seconds), 1000000))))");
}

#[test]
fn decline_unmapped_masks_instead_of_partially_converting() {
    for sql in [
        "SELECT to_char(x, '999.99')",
        "SELECT to_char(ts, 'YYYY-MM-DD SSSS')",
        "SELECT to_char(ts, 'HH24:MI:SS.MS')",
        "SELECT to_timestamp(s, 'YYYY-MM-DD TZH')",
        "SELECT to_timestamp(s, fmt)",
        "SELECT to_date(s, 'YY-MM-DD')",
        "SELECT to_timestamp(s, 'MM-DD')",
    ] {
        assert!(!pg(sql).contains("DateTime"), "{sql}");
    }
}

#[test]
fn timestamp_microseconds_survive_formatting() {
    for operand in [
        "TIMESTAMP '2024-02-29 13:04:05.123456'",
        "'2024-02-29 13:04:05.123456'::timestamp",
    ] {
        let sql = format!("SELECT to_char({operand}, 'SS.US')");
        assert_eq!(
            pg(&sql),
            "SELECT formatDateTime(toDateTime64('2024-02-29 13:04:05.123456', 6), '%S.%f')"
        );
    }
    assert_eq!(
        pg("SELECT to_char(ts, 'US')"),
        "SELECT formatDateTime(ts, '%f')"
    );
}
