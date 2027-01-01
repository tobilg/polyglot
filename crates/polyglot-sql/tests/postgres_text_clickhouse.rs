use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn postgres_text_functions_keep_their_result_encoding() {
    assert_eq!(
        pg("SELECT md5(s), btrim(s)"),
        "SELECT lower(hex(MD5(s))), trimBoth(s)"
    );
    assert_eq!(
        pg("SELECT concat(1,true,false::boolean)"),
        "SELECT arrayStringConcat([toString(1), 't', 'f'])"
    );
    assert_eq!(
        pg("SELECT concat_ws('-', 'a', NULL, 'b')"),
        "SELECT arrayStringConcat(['a', NULL, 'b'], '-')"
    );
    assert!(!pg("SELECT concat_ws(sep, a, b)").contains("arrayStringConcat"));
}
