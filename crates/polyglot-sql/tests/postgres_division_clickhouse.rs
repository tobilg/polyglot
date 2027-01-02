use polyglot_sql::{transpile, Dialect, DialectType, TranspileOptions, UnsupportedLevel};

fn strict(sql: &str) -> polyglot_sql::Result<Vec<String>> {
    Dialect::get(DialectType::PostgreSQL).transpile_with(
        sql,
        DialectType::ClickHouse,
        TranspileOptions::default().with_unsupported_level(UnsupportedLevel::Raise),
    )
}

#[test]
fn infers_integer_results_before_lowering_division() {
    for sql in [
        "SELECT COALESCE(7, 0) / 2",
        "SELECT COALESCE(NULL, 7) / 2",
        "SELECT CASE WHEN true THEN -7 ELSE 8 END / 2",
        "SELECT 7 / CASE WHEN false THEN 2 END",
        "SELECT ABS(-7) / 2",
        "SELECT (1 + ABS(-6)) / 2",
        "SELECT GREATEST(7, 4) / LEAST(2, 5)",
        "SELECT (SELECT 7) / 2",
        "SELECT x / 2 FROM (SELECT 7 AS x) AS t",
        "SELECT t.x / t.y FROM (SELECT 7 AS x, 2 AS y) AS t",
    ] {
        let result = strict(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(result[0].contains("intDiv("), "{sql}: {result:?}");
    }
}

#[test]
fn considers_all_alternatives_for_width() {
    let out = strict("SELECT COALESCE(7, CAST(8 AS BIGINT)) / 2").unwrap();
    assert!(out[0].contains("CAST(2 AS Nullable(Int64))"), "{out:?}");
}

#[test]
fn never_guesses_integer_from_a_single_branch() {
    for sql in [
        "SELECT COALESCE(7, 0.5) / 2",
        "SELECT COALESCE(x, 7) / 2 FROM t",
        "SELECT COALESCE(NULL, NULL) / 2",
        "SELECT 7 / ABS(-2.5)",
        "SELECT CASE WHEN true THEN 7 ELSE 1.5 END / 2",
        "SELECT 7 / CASE WHEN true THEN 2 ELSE x END FROM t",
        "SELECT x / 2 FROM (SELECT 7.5 AS x) AS t",
        "SELECT x / 2 FROM (SELECT 99999999999999999999 AS x) AS t",
        "SELECT x / 2 FROM (SELECT unknown_fn() + 1 AS x) AS t",
        "SELECT GREATEST(7, 4.5) / 2",
        "SELECT x / 2 FROM (SELECT COALESCE(y, 7) AS x FROM t) AS u",
        "SELECT NULLIF(7, 0.5) / 2",
        "SELECT NULLIF(x, 0.5) / 2 FROM (SELECT 7 AS x) AS t",
        "SELECT SIGN(7) / 2",
        "SELECT SIGN(7) / 2, t.x FROM (SELECT 1 AS x) AS t",
    ] {
        let out = transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse).unwrap();
        assert!(!out[0].contains("intDiv("), "{sql}: {out:?}");
        assert!(strict(sql).is_err(), "{sql}");
    }
}

#[test]
fn preserves_types_proven_by_nested_rewrites() {
    for sql in [
        "SELECT 7 / (7 / 2)",
        "SELECT 7 / 2 / 2",
        "SELECT (SELECT 7 / 2) / 2",
        "SELECT COALESCE(7 / 2, 1) / 2",
        "SELECT ABS(-7 / 2) / 2",
        "SELECT CASE WHEN true THEN 7 / 2 ELSE 0 END / 2",
        "SELECT (x / 2) / 2 FROM (SELECT 7 AS x) AS t",
    ] {
        let out = strict(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(out[0].matches("intDiv(").count(), 2, "{sql}: {out:?}");
    }
    let out = strict("SELECT (7 & 3) / 2").unwrap();
    assert!(
        out[0].contains("intDiv(") && out[0].contains("bitAnd("),
        "{out:?}"
    );
}

#[test]
fn postgres_aggregates_and_nullif_use_their_resolved_integer_types() {
    for (value, width) in [
        ("count(*)", "Int64"),
        ("count(DISTINCT a)", "Int64"),
        ("sum(a)", "Int64"),
        ("sum(a::smallint)", "Int64"),
        ("min(a)", "Int32"),
        ("max(a::bigint)", "Int64"),
        ("NULLIF(a, 3)", "Int32"),
        ("NULLIF(a, NULL)", "Int32"),
    ] {
        let sql = format!("SELECT {value} / 2 FROM (SELECT 7 AS a) t");
        let out = transpile(&sql, DialectType::PostgreSQL, DialectType::ClickHouse).unwrap();
        assert!(
            out[0].contains("intDiv(") && out[0].contains(&format!("CAST(2 AS Nullable({width}))")),
            "{sql}: {out:?}"
        );
    }
    for value in [
        "sum(a::bigint)",
        "sum(a::numeric)",
        "min(a::float)",
        "max(SIGN(a))",
        "NULLIF(a, 0.5)",
    ] {
        let sql = format!("SELECT {value} / 2 FROM (SELECT 7 AS a) t");
        let out = transpile(&sql, DialectType::PostgreSQL, DialectType::ClickHouse).unwrap();
        assert!(!out[0].contains("intDiv("), "{sql}: {out:?}");
    }
}
