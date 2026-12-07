use polyglot_sql::{transpile, DialectType};

#[test]
fn datediff_counts_boundaries_in_source_order() {
    use DialectType::*;
    for (dialect, expr) in [
        (Snowflake, "DATEDIFF(day, a, b)"),
        (TSQL, "DATEDIFF(day, a, b)"),
        (Redshift, "DATEDIFF(day, a, b)"),
        (DuckDB, "DATE_DIFF('day', a, b)"),
        (BigQuery, "DATE_DIFF(b, a, DAY)"),
        (SQLite, "DATE_DIFF(b, a, 'day')"),
        (SQLite, "DATEDIFF(b, a, 'day')"),
    ] {
        let sql = format!("SELECT {expr} FROM t");
        let out = transpile(&sql, dialect, SQLite).unwrap();
        if dialect == SQLite {
            assert_eq!(
                out,
                ["SELECT CAST((JULIANDAY(b) - JULIANDAY(a)) AS INTEGER) FROM t"]
            );
            assert_eq!(
                transpile(&sql, SQLite, DuckDB).unwrap(),
                ["SELECT DATE_DIFF('DAY', a, b) FROM t"]
            );
        } else {
            assert_eq!(out, ["SELECT (CAST(JULIANDAY(DATE(b)) AS INTEGER) - CAST(JULIANDAY(DATE(a)) AS INTEGER)) FROM t"]);
        }
    }
    for (unit, pattern) in [
        ("day", "DATE(?2)"),
        ("month", "STRFTIME('%m', ?2)"),
        ("quarter", "/ 3 AS INTEGER)"),
        ("second", "UNIXEPOCH(?2) - UNIXEPOCH(?1)"),
    ] {
        let out = transpile(&format!("SELECT DATE_DIFF('{unit}', ?, ?)"), DuckDB, SQLite).unwrap();
        assert!(out[0].contains(pattern), "{out:?}");
        assert!(
            out[0].find("?2").unwrap() < out[0].find("?1").unwrap(),
            "{out:?}"
        );
    }
}

#[test]
fn sqlite_rejects_unrepresentable_subsecond_boundaries() {
    for (source, function) in [
        (DialectType::TSQL, "DATEDIFF_BIG"),
        (DialectType::Snowflake, "DATEDIFF"),
    ] {
        let sql = format!("SELECT {function}(NANOSECOND, b, a) FROM t");
        let err = transpile(&sql, source, DialectType::SQLite).unwrap_err();
        assert!(
            err.to_string()
                .contains("DATEDIFF boundary unit NANOSECOND"),
            "{err}"
        );
    }
}
