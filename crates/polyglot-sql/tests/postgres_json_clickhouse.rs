use polyglot_sql::{transpile, DialectType};

#[test]
fn postgres_json_arrow_uses_literal_keys() {
    for key in ["a.b", "$.a", "$[*]", "*", "0", ""] {
        let sql = format!("SELECT j -> '{key}' FROM t");
        let out = transpile(&sql, DialectType::PostgreSQL, DialectType::ClickHouse).unwrap();
        assert_eq!(
            out[0],
            format!("SELECT nullIf(JSONExtractRaw(j, '{key}'), '') FROM t")
        );
    }
    assert!(transpile(
        "SELECT JSON_EXTRACT(j, '$[*]') FROM t",
        DialectType::Generic,
        DialectType::ClickHouse
    )
    .is_err());
}

#[test]
fn postgres_json_arrow_preserves_json_null_and_nested_keys() {
    for ty in ["json", "jsonb"] {
        let sql = format!(r#"SELECT '{{"a":{{"b":null}}}}'::{ty} -> 'a' -> 'b'"#);
        let out = transpile(&sql, DialectType::PostgreSQL, DialectType::ClickHouse).unwrap();
        assert_eq!(
            out[0],
            r#"SELECT nullIf(JSONExtractRaw(nullIf(JSONExtractRaw('{"a":{"b":null}}', 'a'), ''), 'b'), '')"#
        );
    }
}
