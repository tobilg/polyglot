use polyglot_sql::{transpile, DialectType};

fn pg_ch(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .remove(0)
}

#[test]
fn compare_explicit_postgres_rows_as_clickhouse_tuples() {
    for op in ["=", "<>", "<", "<=", ">", ">="] {
        assert_eq!(
            pg_ch(&format!("SELECT ROW(1, a) {op} ROW(2, NULL) FROM t")),
            format!("SELECT tuple(1, a) {op} tuple(2, NULL) FROM t")
        );
    }
    assert_eq!(
        pg_ch("SELECT row(a) = row(b) FROM t"),
        "SELECT tuple(a) = tuple(b) FROM t"
    );
    assert_eq!(
        pg_ch("SELECT s.row(1) = s.row(2)"),
        "SELECT s.row(1) = s.row(2)"
    );
}

#[test]
fn row_null_predicates_check_every_field() {
    assert_eq!(
        pg_ch("SELECT ROW(a, b) IS NULL, ROW(a, b) IS NOT NULL FROM t"),
        "SELECT (isNull(a) AND isNull(b)), (isNotNull(a) AND isNotNull(b)) FROM t"
    );
    assert_eq!(
        pg_ch("SELECT ROW(NULL) IS NULL, ROW() IS NOT NULL"),
        "SELECT isNull(NULL), TRUE"
    );
}
