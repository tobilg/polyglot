//! An expression that opens with two or more parentheses must still accept
//! operators after the closing parentheses (`((x)) * 2`), while nested
//! parenthesized queries keep parsing as queries.
use polyglot_sql::{parse_by_name, transpile, DialectType};

#[test]
fn nested_parenthesized_expression_followed_by_operator_parses() {
    for dialect in ["postgres", "snowflake", "bigquery", "duckdb", "generic"] {
        for sql in [
            "((x)) * 2",
            "((SUM(a))) * 2",
            "(((x))) + 1",
            "((x)) * 2 AS y",
        ] {
            assert!(
                parse_by_name(sql, dialect).is_ok(),
                "{sql} failed to parse for {dialect}"
            );
        }
    }
}

#[test]
fn nested_parenthesized_expression_round_trips() {
    let out = transpile("((x)) * 2", DialectType::Generic, DialectType::Generic).unwrap();
    assert_eq!(out, vec!["((x)) * 2"]);
    let out = transpile("((x))", DialectType::Generic, DialectType::Generic).unwrap();
    assert_eq!(out, vec!["((x))"]);
}

#[test]
fn nested_parenthesized_queries_still_parse() {
    for sql in [
        "((SELECT 1))",
        "((SELECT 1) UNION (SELECT 2))",
        "(((SELECT 1)))",
    ] {
        let out = transpile(sql, DialectType::Generic, DialectType::Generic).unwrap();
        assert_eq!(out, vec![sql.to_string()], "{sql}");
    }
}
