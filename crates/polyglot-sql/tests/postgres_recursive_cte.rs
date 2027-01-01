use polyglot_sql::{transpile, Dialect, DialectType};

fn query(clauses: &str) -> String {
    format!("WITH RECURSIVE c(x) AS (SELECT 1) {clauses} SELECT * FROM c")
}

#[test]
fn preserves_search_then_cycle() {
    let pg = DialectType::PostgreSQL;
    for clauses in [
        "SEARCH BREADTH FIRST BY x SET ord",
        "CYCLE x SET mark USING path",
        "SEARCH DEPTH FIRST BY x SET ord CYCLE x SET mark TO 1 DEFAULT 0 USING path",
    ] {
        let sql = transpile(&query(clauses), pg, pg).unwrap().join("; ");
        assert!(sql.contains(clauses), "{sql}");
    }
}

#[test]
fn rejects_duplicate_or_reversed_clauses() {
    let pg = Dialect::get(DialectType::PostgreSQL);
    for clauses in [
        "SEARCH DEPTH FIRST BY x SET a SEARCH BREADTH FIRST BY x SET b",
        "CYCLE x SET a USING p CYCLE x SET b USING q",
        "CYCLE x SET a USING p SEARCH DEPTH FIRST BY x SET b",
        "SEARCH DEPTH FIRST BY x SET a CYCLE x SET b USING p CYCLE x SET c USING q",
    ] {
        let err = pg.parse(&query(clauses)).unwrap_err();
        assert!(
            err.to_string().contains("Duplicate or out-of-order"),
            "{err}"
        );
    }
    assert!(pg.parse(&query("CYCLE x SET mark USING path")).is_ok());
}
