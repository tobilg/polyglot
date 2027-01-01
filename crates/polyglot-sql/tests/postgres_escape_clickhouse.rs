use polyglot_sql::{transpile, DialectType};

#[test]
fn postgres_escape_strings_use_clickhouse_escaping() {
    for (input, expected) in [
        (r"SELECT E'a\nb\t', e'\\n'", r"SELECT 'a\nb\t', '\\n'"),
        (
            r"SELECT E'it\'s', E'it''s', E'\\'",
            r"SELECT 'it''s', 'it''s', '\\'",
        ),
        (
            r"SELECT E'\303\251', E'\xc3\xa9', E'\047\134'",
            r"SELECT 'é', 'é', '''\\'",
        ),
        (
            r"SELECT E'\u0061\U0001F600', E'\uD83D\uDE00'",
            "SELECT 'a😀', '😀'",
        ),
        (r"SELECT 'a\nb', E'a\nb'", r"SELECT 'a\\nb', 'a\nb'"),
    ] {
        let out = transpile(input, DialectType::PostgreSQL, DialectType::ClickHouse).unwrap();
        assert_eq!(out[0], expected, "{input}");
    }
}

#[test]
fn rejects_invalid_postgres_unicode_escape() {
    for sql in [
        r"SELECT E'\u123'",
        r"SELECT E'\uD83D\u0041'",
        r"SELECT E'\U00110000'",
    ] {
        assert!(transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse).is_err());
    }
}
