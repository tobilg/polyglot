use polyglot_sql::{transpile, DialectType};
fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}
#[test]
fn hex_and_escape_bytes_survive_casts_and_nested_functions() {
    assert_eq!(
        pg(r"SELECT encode('\x00 FF', 'hex'), decode('41 42', 'Hex')"),
        "SELECT lower(hex(unhex('00FF'))), unhex('4142')"
    );
    assert_eq!(
        pg(r"SELECT decode('a\000\\\377', 'escape')"),
        "SELECT unhex('61005cff')"
    );
    assert!(pg(r"SELECT position('\x61'::bytea in 'abc'::bytea)").contains("unhex('61')"));
    assert!(pg(r"SELECT '\x0001'::text").contains(r"\\x0001"));
}
#[test]
fn base64_wraps_complete_groups_only() {
    let sql = pg("SELECT encode(b, 'base64'), decode(s,'base64')");
    assert!(sql.contains("replaceRegexpAll(base64Encode(b), '([A-Za-z0-9+/]{76})'"));
    assert!(sql.contains("base64Decode(s)"));
}
#[test]
fn unsupported_formats_and_malformed_input_do_not_use_permissive_unhex() {
    for sql in [
        r"SELECT '\x4 1'::bytea",
        r"SELECT decode('ABC','hex')",
        r"SELECT decode('xy','hex')",
        r"SELECT decode('\400','escape')",
        "SELECT decode(value, 'hex')",
        "SELECT encode(data, fmt)",
    ] {
        assert!(!pg(sql).contains("unhex("), "{sql}");
    }
}
