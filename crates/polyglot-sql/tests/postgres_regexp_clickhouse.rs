//! Regression tests: PostgreSQL regex-match operators transpiled to ClickHouse.
//! ClickHouse 26.8+ has native matchCaseInsensitive, including for expression patterns.

use polyglot_sql::{transpile, DialectType};

fn pg_ch(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .expect("PostgreSQL -> ClickHouse transpilation should succeed")
        .join("; ")
}

#[test]
fn regex_match_operator_maps_to_match() {
    let cases = [
        ("SELECT x ~ 'ab.*' FROM t", "SELECT match(x, 'ab.*') FROM t"),
        (
            "SELECT * FROM t WHERE name ~ '^A'",
            "SELECT * FROM t WHERE match(name, '^A')",
        ),
    ];
    for (input, expected) in cases {
        assert_eq!(pg_ch(input), expected, "input: {input}");
    }
}

#[test]
fn case_insensitive_regex_operator_uses_native_function() {
    assert_eq!(
        pg_ch("SELECT x ~* 'ab.*' FROM t"),
        "SELECT matchCaseInsensitive(x, 'ab.*') FROM t"
    );
    assert_eq!(
        pg_ch("SELECT x ~* y FROM t"),
        "SELECT matchCaseInsensitive(x, y) FROM t"
    );
}

#[test]
fn negated_regex_operators_map_to_not_match() {
    assert_eq!(
        pg_ch("SELECT x !~ 'ab.*' FROM t"),
        "SELECT NOT (match(x, 'ab.*')) FROM t"
    );
    assert_eq!(
        pg_ch("SELECT x !~* 'ab.*' FROM t"),
        "SELECT NOT (matchCaseInsensitive(x, 'ab.*')) FROM t"
    );
}

#[test]
fn mysql_rlike_also_maps_to_clickhouse_match() {
    // The mapping is on the RegexpLike node, so RLIKE/REGEXP sources benefit too.
    assert_eq!(
        transpile(
            "SELECT x RLIKE 'a' FROM t",
            DialectType::MySQL,
            DialectType::ClickHouse
        )
        .expect("MySQL -> ClickHouse transpilation should succeed")
        .join("; "),
        "SELECT match(x, 'a') FROM t"
    );
}

#[test]
fn postgres_regexp_like_maps_supported_flags_to_two_argument_functions() {
    assert_eq!(
        pg_ch("SELECT regexp_like(x, y, 'i') FROM t"),
        "SELECT matchCaseInsensitive(x, y) FROM t"
    );
    for flag in ["", "c", "s"] {
        assert_eq!(
            pg_ch(&format!("SELECT regexp_like(x, y, '{flag}') FROM t")),
            "SELECT match(x, y) FROM t"
        );
    }
    // Do not silently discard other flags.
    assert_eq!(
        pg_ch("SELECT regexp_like(x, y, 'n') FROM t"),
        "SELECT REGEXP_LIKE(x, y, 'n') FROM t"
    );
    // PostgreSQL regexp_matches returns rows of captures, not a predicate.
    let captures = pg_ch("SELECT regexp_matches(x, y, 'i') FROM t");
    assert!(!captures.contains("matchCaseInsensitive"), "{captures}");
}
