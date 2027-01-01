use polyglot_sql::{transpile, DialectType};

fn ch(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn typed_strings_follow_cast_widths_and_postfix_operators() {
    for (ty, ch_type) in [
        ("int2", "Int16"),
        ("int4", "Int32"),
        ("int8", "Int64"),
        ("integer", "Int32"),
        ("bigint", "Int64"),
        ("float4", "REAL"),
        ("float8", "Float64"),
        ("text", "String"),
    ] {
        let sql = ch(&format!("SELECT {ty} '7'"));
        assert!(sql.contains(ch_type), "{ty}: {sql}");
    }
    let sql = ch("SELECT sqrt(float8 '64'), int4 '7'::bigint");
    assert!(sql.contains("Float64") && sql.contains("Int64"), "{sql}");
}

#[test]
fn recognises_unambiguous_postgres_boolean_spellings() {
    for (value, expected) in [
        (" t ", "TRUE"),
        ("Ye", "TRUE"),
        ("TRU", "TRUE"),
        ("on", "TRUE"),
        ("Of", "FALSE"),
        ("fa", "FALSE"),
        ("0", "FALSE"),
    ] {
        for sql in [
            format!("SELECT bool '{value}'"),
            format!("SELECT '{value}'::boolean"),
        ] {
            assert_eq!(ch(&sql).to_ascii_uppercase(), format!("SELECT {expected}"));
        }
    }
    assert!(ch("SELECT 'o'::bool").contains("'o'"));
    assert!(ch("SELECT x::bool FROM t").contains("Bool"));
}

#[test]
fn bare_identifiers_and_other_dialects_still_work() {
    let sql = ch("SELECT int4, float8, bool FROM t");
    assert!(!sql.contains("CAST"), "{sql}");
    let sql = transpile(
        "SELECT bool 'yes'",
        DialectType::PostgreSQL,
        DialectType::PostgreSQL,
    )
    .unwrap();
    assert!(sql[0].contains("'yes'"));
}
