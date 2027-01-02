//! A `WINDOW` clause after a set operation whose last branch is not a bare
//! `SELECT` belongs to the whole set operation, so every branch can use it.
use polyglot_sql::{DialectType, Expression};

const DIALECTS: [DialectType; 2] = [DialectType::Spark, DialectType::Databricks];

fn assert_unchanged(sql: &str) {
    for dialect in DIALECTS {
        let out = polyglot_sql::transpile(sql, dialect, dialect).unwrap();
        assert_eq!(out, [sql], "{dialect:?}");
    }
}

fn set_operation_windows(expr: &Expression) -> usize {
    let windows = match expr {
        Expression::Union(op) => &op.windows,
        Expression::Intersect(op) => &op.windows,
        Expression::Except(op) => &op.windows,
        other => panic!("not a set operation: {other:?}"),
    };
    windows.as_ref().map_or(0, Vec::len)
}

#[test]
fn window_follows_a_parenthesized_last_branch() {
    for from in ["(SELECT 1 AS a)", "(SELECT 1 AS a) AS x", "t"] {
        for op in [
            "UNION ALL",
            "UNION",
            "INTERSECT",
            "INTERSECT ALL",
            "EXCEPT",
            "EXCEPT ALL",
        ] {
            for last in ["(SELECT 2)", "(SELECT a FROM u)", "(VALUES (2))"] {
                for clause in [
                    "WINDOW w AS (ORDER BY a)",
                    "WINDOW w AS (PARTITION BY a ORDER BY a DESC), w2 AS (ORDER BY a)",
                    "WINDOW w AS (ORDER BY a) LIMIT 1",
                    "WINDOW w AS (ORDER BY a) LIMIT 1 OFFSET 1",
                    "ORDER BY r WINDOW w AS (ORDER BY a)",
                    "ORDER BY r WINDOW w AS (ORDER BY a) LIMIT 1 OFFSET 1",
                    "CLUSTER BY r WINDOW w AS (ORDER BY a)",
                    "DISTRIBUTE BY r SORT BY r WINDOW w AS (ORDER BY a) LIMIT 1",
                ] {
                    let sql =
                        format!("SELECT ROW_NUMBER() OVER w AS r FROM {from} {op} {last} {clause}");
                    assert_unchanged(&sql);
                    let expr = polyglot_sql::parse_one(&sql, DialectType::Spark).unwrap();
                    assert!(set_operation_windows(&expr) > 0, "{sql}");
                }
            }
        }
    }
}

#[test]
fn window_follows_chained_and_nested_set_operations() {
    for sql in [
        "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL SELECT a FROM u EXCEPT (SELECT 2) WINDOW w AS (ORDER BY a)",
        "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL SELECT a FROM u INTERSECT (SELECT 2) ORDER BY r WINDOW w AS (ORDER BY a) LIMIT 1",
        "(SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY a)) UNION ALL (SELECT ROW_NUMBER() OVER w2 FROM u) WINDOW w2 AS (ORDER BY a DESC)",
        "WITH c AS (SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY a)) SELECT r FROM c",
        "SELECT r FROM (SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY a)) AS d",
        "INSERT INTO z SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY a)",
        "SELECT a FROM u WHERE a IN (SELECT ROW_NUMBER() OVER w FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY a))",
        "SELECT ROW_NUMBER() OVER w AS r FROM t WINDOW w AS (ORDER BY a DESC) UNION ALL (SELECT 2) WINDOW w AS (ORDER BY a)",
    ] {
        assert_unchanged(sql);
    }
}

// A bare SELECT as last branch takes a WINDOW clause that follows it.
#[test]
fn window_after_a_bare_last_select_stays_on_that_select() {
    let sql =
        "SELECT a FROM u UNION ALL SELECT ROW_NUMBER() OVER w FROM t WINDOW w AS (ORDER BY a)";
    assert_unchanged(sql);
    let expr = polyglot_sql::parse_one(sql, DialectType::Spark).unwrap();
    assert_eq!(set_operation_windows(&expr), 0);
}

// Without the parentheses, the last SELECT would take the clause on the next parse.
#[test]
fn last_branch_is_parenthesized_when_the_set_operation_has_a_window() {
    for (last, written) in [
        ("VALUES (2)", "(SELECT * FROM VALUES (2) AS _values)"),
        ("FROM u", "(SELECT * FROM u)"),
    ] {
        for dialect in DIALECTS {
            let sql = format!(
                "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL {last} WINDOW w AS (ORDER BY a)"
            );
            let out = polyglot_sql::transpile(&sql, dialect, dialect)
                .unwrap()
                .remove(0);
            assert_eq!(
                out,
                format!(
                    "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL {written} WINDOW w AS (ORDER BY a)"
                )
            );
            let again = polyglot_sql::transpile(&out, dialect, dialect).unwrap();
            assert_eq!(again, [out]);
        }
    }
}

// A bare last SELECT reads DISTRIBUTE BY, CLUSTER BY and SORT BY itself, and a WINDOW
// clause of its own. Before the WINDOW clause of the set operation, the first three
// belong to the set operation, so they stay outside the parentheses.
#[test]
fn clauses_before_the_window_stay_with_the_set_operation() {
    let first = "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL";
    for (last, written) in [
        (
            "SELECT a FROM u CLUSTER BY r",
            "(SELECT a FROM u) CLUSTER BY r",
        ),
        (
            "SELECT a FROM u SORT BY r DESC",
            "(SELECT a FROM u) SORT BY r DESC",
        ),
        (
            "SELECT a FROM u DISTRIBUTE BY r SORT BY r",
            "(SELECT a FROM u) DISTRIBUTE BY r SORT BY r",
        ),
        ("SELECT a FROM u ORDER BY r", "(SELECT a FROM u) ORDER BY r"),
        (
            "SELECT a FROM u WINDOW w2 AS (ORDER BY a)",
            "(SELECT a FROM u WINDOW w2 AS (ORDER BY a))",
        ),
    ] {
        for dialect in DIALECTS {
            let sql = format!("{first} {last} WINDOW w AS (ORDER BY a) LIMIT 1");
            let out = polyglot_sql::transpile(&sql, dialect, dialect).unwrap();
            assert_eq!(
                out,
                [format!(
                    "{first} {written} WINDOW w AS (ORDER BY a) LIMIT 1"
                )]
            );
        }
    }
}

#[test]
fn window_is_rejected_out_of_order() {
    for clause in [
        "WINDOW w AS (ORDER BY a) ORDER BY r",
        "WINDOW w AS (ORDER BY a) SORT BY r",
        "LIMIT 1 WINDOW w AS (ORDER BY a)",
    ] {
        let sql = format!("SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) {clause}");
        assert!(
            polyglot_sql::parse_one(&sql, DialectType::Spark).is_err(),
            "{sql}"
        );
    }
}

// The bare last SELECT reads the first clause and the set operation the second one.
#[test]
fn repeated_or_misplaced_clause_before_the_window_is_rejected() {
    for clauses in [
        "DISTRIBUTE BY a DISTRIBUTE BY r",
        "CLUSTER BY a CLUSTER BY r",
        "SORT BY a SORT BY r DESC",
        "ORDER BY a ORDER BY r",
        "SORT BY a DISTRIBUTE BY r",
        "ORDER BY a SORT BY r",
    ] {
        let sql = format!(
            "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL SELECT a FROM u {clauses} WINDOW w AS (ORDER BY a)"
        );
        let err = polyglot_sql::parse_one(&sql, DialectType::Spark).unwrap_err();
        assert!(
            err.to_string().contains("Repeated or misplaced"),
            "{sql}: {err}"
        );
    }
}

#[test]
fn window_after_the_row_limit_of_a_bare_last_select_is_rejected() {
    for limit in ["LIMIT 1", "OFFSET 1", "LIMIT 1 OFFSET 1"] {
        let sql = format!(
            "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL SELECT a FROM u {limit} WINDOW w AS (ORDER BY a)"
        );
        let err = polyglot_sql::parse_one(&sql, DialectType::Spark).unwrap_err();
        assert!(
            err.to_string().contains("WINDOW clause after"),
            "{sql}: {err}"
        );
    }
}

// For another target, the ORDER BY of each window is rewritten as in the WINDOW clause of a SELECT.
#[test]
fn window_is_rewritten_for_the_target_like_the_window_of_a_select() {
    let select = "SELECT ROW_NUMBER() OVER w AS r FROM t";
    let window = "WINDOW w AS (ORDER BY a, b DESC)";
    for (source, target) in [
        (DialectType::Spark, DialectType::DuckDB),
        (DialectType::Spark, DialectType::PostgreSQL),
        (DialectType::Databricks, DialectType::Trino),
        (DialectType::DuckDB, DialectType::Spark),
    ] {
        let of_select = polyglot_sql::transpile(&format!("{select} {window}"), source, target)
            .unwrap()
            .remove(0);
        let expected = &of_select[of_select.find("WINDOW").unwrap()..];
        assert_ne!(expected, window, "{source:?} to {target:?}");
        for op in ["UNION ALL", "INTERSECT", "EXCEPT"] {
            for sql in [
                format!("{select} {op} (SELECT 2) {window}"),
                format!("{select} {op} (SELECT 2) ORDER BY r {window}"),
                format!("WITH c AS (SELECT 1) {select} {op} (SELECT 2) {window}"),
            ] {
                let out = polyglot_sql::transpile(&sql, source, target)
                    .unwrap()
                    .remove(0);
                assert!(
                    out.ends_with(expected),
                    "{source:?} to {target:?}: {sql}\n{out}"
                );
            }
        }
    }

    let out = polyglot_sql::transpile(
        "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY SIZE(a))",
        DialectType::Spark,
        DialectType::DuckDB,
    )
    .unwrap();
    assert_eq!(
        out,
        ["SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY ARRAY_LENGTH(a) NULLS FIRST)"]
    );
}

#[test]
fn window_is_written_on_its_own_lines_in_pretty_output() {
    let sql = "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) ORDER BY r WINDOW w AS (ORDER BY a) LIMIT 1";
    let pretty = polyglot_sql::format(sql, DialectType::Spark)
        .unwrap()
        .remove(0);
    assert_eq!(
        pretty,
        "SELECT\n  ROW_NUMBER() OVER w AS r\nFROM t\nUNION ALL\n(\n  SELECT\n    2\n)\nORDER BY r\nWINDOW\n  w AS (ORDER BY a)\nLIMIT 1"
    );
    let compact = polyglot_sql::transpile(&pretty, DialectType::Spark, DialectType::Spark).unwrap();
    assert_eq!(compact, [sql]);
}

#[test]
fn window_survives_json_and_older_json_still_loads() {
    let with_window =
        "SELECT ROW_NUMBER() OVER w AS r FROM t UNION ALL (SELECT 2) WINDOW w AS (ORDER BY a)";
    let expr = polyglot_sql::parse_one(with_window, DialectType::Spark).unwrap();
    let json = serde_json::to_string(&expr).unwrap();
    let back: Expression = serde_json::from_str(&json).unwrap();
    assert_eq!(
        polyglot_sql::generate(&back, DialectType::Spark).unwrap(),
        with_window
    );

    // A set operation without the clause is serialized without the field, as before.
    let without = "SELECT a FROM t UNION ALL (SELECT 2) ORDER BY a";
    let expr = polyglot_sql::parse_one(without, DialectType::Spark).unwrap();
    let json = serde_json::to_value(&expr).unwrap();
    assert!(json["union"].is_object() && json["union"].get("windows").is_none());
    let back: Expression = serde_json::from_value(json).unwrap();
    assert_eq!(
        polyglot_sql::generate(&back, DialectType::Spark).unwrap(),
        without
    );
}
