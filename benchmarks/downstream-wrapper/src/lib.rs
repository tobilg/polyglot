use polyglot_sql::{transpile, DialectType};

// Keep the transpiler reachable in both the static and shared library.
#[no_mangle]
pub extern "C" fn transpiled_len() -> usize {
    let sql = "WITH q AS (SELECT id FROM events) SELECT COUNT(*) FROM q";
    transpile(sql, DialectType::PostgreSQL, DialectType::DuckDB)
        .map(|statements| statements.iter().map(String::len).sum())
        .unwrap_or_default()
}
