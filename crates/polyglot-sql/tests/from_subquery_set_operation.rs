//! A set operation after an unaliased `FROM (SELECT ...)` combines the enclosing
//! query. It must not move inside the parentheses of the subquery.
use polyglot_sql::DialectType;

fn transpile(sql: &str, source: DialectType, target: DialectType) -> String {
    polyglot_sql::transpile(sql, source, target)
        .unwrap()
        .remove(0)
}

fn assert_spark_to_duckdb_unchanged(sql: &str) {
    assert_eq!(
        transpile(sql, DialectType::Spark, DialectType::DuckDB),
        sql,
        "{sql}"
    );
}

#[test]
fn set_operation_combines_the_enclosing_query() {
    for op in [
        "UNION ALL",
        "UNION",
        "INTERSECT",
        "INTERSECT ALL",
        "EXCEPT",
        "EXCEPT ALL",
    ] {
        for from in [
            "(SELECT 1)",
            "(SELECT 1 UNION ALL SELECT 5)",
            "(WITH c AS (SELECT 1 AS a) SELECT a FROM c)",
            "t, (SELECT 1)",
            "t JOIN (SELECT 1)",
            "t CROSS JOIN (SELECT 1)",
        ] {
            assert_spark_to_duckdb_unchanged(&format!("SELECT 2 FROM {from} {op} SELECT 3"));
        }
    }
}

#[test]
fn set_operation_keeps_its_place_in_larger_statements() {
    for sql in [
        "SELECT 2 FROM (SELECT 1) UNION ALL SELECT 3 FROM (SELECT 1) UNION ALL SELECT 4",
        "SELECT 5 UNION ALL SELECT 2 FROM (SELECT 1) EXCEPT SELECT 3",
        "SELECT 2 FROM (SELECT 1) UNION ALL (SELECT 3 EXCEPT SELECT 4)",
        "SELECT 2 AS x FROM (SELECT 1) UNION ALL SELECT 3 ORDER BY x DESC LIMIT 1 OFFSET 1",
        "SELECT x FROM (SELECT 2 AS x FROM (SELECT 1) UNION ALL SELECT 3) AS q",
        "WITH c AS (SELECT 2 AS x FROM (SELECT 1) UNION ALL SELECT 3) SELECT x FROM c",
        "SELECT 'y' WHERE 3 IN (SELECT 2 FROM (SELECT 1) UNION ALL SELECT 3)",
        "SELECT 'y' WHERE EXISTS(SELECT 2 FROM (SELECT 1) EXCEPT SELECT 2)",
        "INSERT INTO t SELECT 2 FROM (SELECT 1) UNION ALL SELECT 3",
        "SELECT 2 FROM (SELECT 1) /* c */ UNION ALL SELECT 3",
    ] {
        assert_spark_to_duckdb_unchanged(sql);
    }
}

// If the set operation moves into the subquery here, its branches have a
// different number of columns and the output does not run.
#[test]
fn branches_keep_matching_column_counts() {
    for sql in [
        "SELECT x, x AS y FROM (SELECT x FROM t) UNION ALL SELECT x, y FROM u",
        "SELECT x, y AS x FROM (SELECT x, x AS y FROM (SELECT x FROM t) UNION ALL SELECT x, y FROM u)",
        "SELECT x FROM (SELECT x, y FROM u) EXCEPT SELECT x FROM t",
    ] {
        assert_spark_to_duckdb_unchanged(sql);
    }
}

#[test]
fn round_trips_in_other_dialects() {
    let sql = "SELECT 2 FROM (SELECT 1) UNION ALL SELECT 3";
    for dialect in [
        DialectType::Generic,
        DialectType::Spark,
        DialectType::Databricks,
        DialectType::Hive,
        DialectType::PostgreSQL,
        DialectType::MySQL,
        DialectType::Snowflake,
        DialectType::BigQuery,
        DialectType::DuckDB,
        DialectType::ClickHouse,
    ] {
        assert_eq!(transpile(sql, dialect, dialect), sql, "{dialect:?}");
    }
}

#[test]
fn parenthesized_set_operations_stay_inside_from() {
    for sql in [
        "SELECT 2 FROM ((SELECT 1) UNION ALL SELECT 3)",
        "SELECT 2 FROM (SELECT 1 UNION ALL SELECT 2)",
        "SELECT x FROM ((SELECT 1 AS x) EXCEPT (SELECT 2)) AS q",
        "SELECT x FROM ((SELECT 1 AS x) UNION ALL SELECT 2 ORDER BY x DESC LIMIT 1) AS q",
        "SELECT x FROM ((SELECT 1 AS x) UNION ALL SELECT 2) AS q UNION ALL SELECT 4",
        "SELECT 2 FROM ((SELECT 1) UNION ALL SELECT 3) UNION ALL SELECT 4",
        "SELECT * FROM ((SELECT 1 AS a) AS p CROSS JOIN u)",
    ] {
        assert_spark_to_duckdb_unchanged(sql);
    }
}

#[test]
fn lateral_accepts_a_set_operation_with_a_parenthesized_first_branch() {
    for source in [DialectType::PostgreSQL, DialectType::DuckDB] {
        for sql in [
            "SELECT * FROM t, LATERAL ((SELECT t.a AS z) UNION ALL SELECT 2) AS l",
            "SELECT * FROM t, LATERAL ((SELECT t.a AS z) EXCEPT (SELECT 2)) AS l",
            "SELECT * FROM t CROSS JOIN LATERAL ((SELECT t.a AS z) UNION ALL SELECT 2 LIMIT 1) AS l",
        ] {
            assert_eq!(transpile(sql, source, DialectType::DuckDB), sql, "{sql}");
        }
    }
}

// After a parenthesized last branch, these clauses apply to the whole set operation.
#[test]
fn distribution_clauses_follow_a_parenthesized_last_branch() {
    for dialect in [
        DialectType::Spark,
        DialectType::Databricks,
        DialectType::Hive,
    ] {
        for from in ["(SELECT 1 AS a)", "(SELECT 1 AS a) AS x", "t"] {
            for op in ["UNION ALL", "INTERSECT", "EXCEPT"] {
                for clause in [
                    "CLUSTER BY a",
                    "SORT BY a",
                    "DISTRIBUTE BY a",
                    "DISTRIBUTE BY a SORT BY a DESC",
                    "SORT BY a LIMIT 1",
                ] {
                    let sql = format!("SELECT a FROM {from} {op} (SELECT 2) {clause}");
                    assert_eq!(transpile(&sql, dialect, dialect), sql, "{dialect:?}");
                }
            }
        }
    }
}
