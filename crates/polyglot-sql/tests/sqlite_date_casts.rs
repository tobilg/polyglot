//! SQLite has no DATE/TIMESTAMP/TIME types: a CAST to them gets NUMERIC affinity and
//! returns the year, so they are written as the matching date/time functions.
use polyglot_sql::{transpile, DialectType};

#[test]
fn date_time_casts_to_sqlite_use_functions() {
    for read in [
        DialectType::PostgreSQL,
        DialectType::DuckDB,
        DialectType::Snowflake,
    ] {
        let out = transpile(
            "SELECT CAST(ts AS DATE), CAST(ts AS TIMESTAMP), CAST(ts AS TIME) FROM t",
            read,
            DialectType::SQLite,
        )
        .unwrap();
        assert_eq!(
            out,
            vec!["SELECT DATE(ts), DATETIME(ts), TIME(ts) FROM t"],
            "{read:?}"
        );
    }
}

#[test]
fn postgres_double_colon_date_to_sqlite() {
    let out = transpile(
        "SELECT id FROM t WHERE ts::date = DATE '2024-01-15'",
        DialectType::PostgreSQL,
        DialectType::SQLite,
    )
    .unwrap();
    assert_eq!(out, vec!["SELECT id FROM t WHERE DATE(ts) = '2024-01-15'"]);
}

#[test]
fn temporal_casts_respect_the_source_dialect() {
    use DialectType::*;
    for (read, expr, expected) in [
        (SQLite, "CAST(ts AS DATE)", "CAST(ts AS DATE)"),
        (
            DuckDB,
            "CAST(ts AS DATE) = TRY_CAST(ts AS DATE)",
            "DATE(ts) = DATE(ts)",
        ),
        (BigQuery, "SAFE_CAST(ts AS DATE)", "DATE(ts)"),
        (
            DuckDB,
            "FIRST_VALUE(CAST(ts AS DATE)) OVER ()",
            "FIRST_VALUE(DATE(ts)) OVER ()",
        ),
        (
            Snowflake,
            "CAST(1705320000 AS TIMESTAMP)",
            "DATETIME(1705320000, 'unixepoch')",
        ),
        (Snowflake, "CAST(ts AS TIMESTAMP_NTZ)", "DATETIME(ts)"),
    ] {
        let out = transpile(&format!("SELECT {expr} FROM t"), read, SQLite).unwrap();
        assert_eq!(out, [format!("SELECT {expected} FROM t")], "{read}");
    }
    let out = transpile("SELECT CAST(ts AS TIMESTAMP) FROM t", SQLite, DuckDB).unwrap();
    assert!(out[0].contains("CAST(ts AS TIMESTAMP)"), "{out:?}");
    for (read, sql) in [
        (
            "duckdb",
            "SELECT CAST('2024-01-15 00:30:00.789+02:00' AS TIMESTAMP)",
        ),
        (
            "hive",
            "SELECT CAST('2024-01-02' AS DATE FORMAT 'YYYY-DD-MM')",
        ),
    ] {
        let mut opts = polyglot_sql::TranspileOptions::default();
        opts.unsupported_level = polyglot_sql::UnsupportedLevel::Raise;
        assert!(
            polyglot_sql::transpile_with_by_name(sql, read, "sqlite", &opts).is_err(),
            "{sql}"
        );
    }
}
