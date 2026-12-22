//! ORDER BY, LIMIT and OFFSET after an unparenthesized `FROM VALUES ...` belong
//! to the enclosing query. They must not turn the VALUES source into a nested
//! `SELECT * FROM VALUES ...` without parentheses.
use polyglot_sql::DialectType;

fn transpile(sql: &str, source: DialectType, target: DialectType) -> String {
    polyglot_sql::transpile(sql, source, target)
        .unwrap()
        .remove(0)
}

fn spark_to_duckdb(sql: &str) -> String {
    transpile(sql, DialectType::Spark, DialectType::DuckDB)
}

#[test]
fn trailing_modifiers_stay_on_the_enclosing_query() {
    for (sql, expected) in [
        (
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) ORDER BY a",
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) ORDER BY a NULLS FIRST",
        ),
        (
            "SELECT -a AS b FROM VALUES (3), (1), (2) AS t(a) ORDER BY b LIMIT 1 OFFSET 1",
            "SELECT -a AS b FROM VALUES (3), (1), (2) AS t(a) ORDER BY b NULLS FIRST LIMIT 1 OFFSET 1",
        ),
        (
            "SELECT COUNT(*) FROM VALUES (3), (1), (2) AS t(a) LIMIT 1",
            "SELECT COUNT(*) FROM VALUES (3), (1), (2) AS t(a) LIMIT 1",
        ),
        (
            "SELECT * FROM VALUES (3), (1), (2) LIMIT 1",
            "SELECT * FROM VALUES (3), (1), (2) LIMIT 1",
        ),
        (
            "SELECT a, b FROM VALUES (1) AS t(a) CROSS JOIN VALUES (2) AS u(b) ORDER BY a",
            "SELECT a, b FROM VALUES (1) AS t(a) CROSS JOIN VALUES (2) AS u(b) ORDER BY a NULLS FIRST",
        ),
        (
            "SELECT * FROM (SELECT a FROM VALUES (3), (1) AS t(a) ORDER BY a LIMIT 1) AS s",
            "SELECT * FROM (SELECT a FROM VALUES (3), (1) AS t(a) ORDER BY a NULLS FIRST LIMIT 1) AS s",
        ),
        (
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) OFFSET 1",
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) OFFSET 1",
        ),
        (
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) LIMIT 1, 1",
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) LIMIT 1 OFFSET 1",
        ),
        (
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY",
            "SELECT a FROM VALUES (3), (1), (2) AS t(a) LIMIT 1 OFFSET 1",
        ),
        (
            "FROM VALUES (3), (1) AS t(a) ORDER BY a",
            "SELECT * FROM VALUES (3), (1) AS t(a) ORDER BY a NULLS FIRST",
        ),
        (
            "WITH c AS (SELECT a FROM VALUES (3), (1) AS t(a) ORDER BY a LIMIT 1) SELECT * FROM c",
            "WITH c AS (SELECT a FROM VALUES (3), (1) AS t(a) ORDER BY a NULLS FIRST LIMIT 1) SELECT * FROM c",
        ),
        (
            "INSERT INTO x SELECT a FROM VALUES (3), (1) AS t(a) ORDER BY a",
            "INSERT INTO x SELECT a FROM VALUES (3), (1) AS t(a) ORDER BY a NULLS FIRST",
        ),
    ] {
        assert_eq!(spark_to_duckdb(sql), expected, "{sql}");
    }
}

#[test]
fn trailing_modifiers_apply_to_the_whole_set_operation() {
    for op in ["EXCEPT", "INTERSECT", "UNION", "UNION ALL"] {
        assert_eq!(
            spark_to_duckdb(&format!(
                "SELECT a FROM VALUES (3), (1) AS t(a) {op} SELECT a FROM VALUES (1) AS u(a) ORDER BY a LIMIT 1"
            )),
            format!(
                "SELECT a FROM VALUES (3), (1) AS t(a) {op} SELECT a FROM VALUES (1) AS u(a) ORDER BY a NULLS FIRST LIMIT 1"
            )
        );
    }
}

#[test]
fn round_trips_in_dialects_with_unparenthesized_values() {
    let sql = "SELECT a FROM VALUES (3), (1) AS t(a) ORDER BY a LIMIT 1";
    for dialect in [
        DialectType::Spark,
        DialectType::Databricks,
        DialectType::Hive,
    ] {
        assert_eq!(transpile(sql, dialect, dialect), sql);
    }
    assert_eq!(
        transpile(sql, DialectType::Generic, DialectType::Generic),
        "SELECT a FROM (VALUES (3), (1)) AS t(a) ORDER BY a LIMIT 1"
    );
}

#[test]
fn modifiers_on_values_itself_are_unchanged() {
    assert_eq!(
        spark_to_duckdb("VALUES (3), (1) ORDER BY 1 LIMIT 1"),
        "SELECT * FROM VALUES (3), (1) ORDER BY 1 NULLS FIRST LIMIT 1"
    );
    assert_eq!(
        spark_to_duckdb("SELECT * FROM (VALUES (3), (1) ORDER BY 1 LIMIT 1) AS t(a)"),
        "SELECT * FROM (SELECT * FROM VALUES (3), (1) ORDER BY 1 NULLS FIRST LIMIT 1) AS t(a)"
    );
}
