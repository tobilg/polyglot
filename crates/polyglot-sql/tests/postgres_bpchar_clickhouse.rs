use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn only_blank_padded_comparisons_ignore_trailing_spaces() {
    assert_eq!(
        pg("SELECT 'foo'::bpchar = 'foo   '"),
        "SELECT trimRight('foo'::Nullable(String)) = trimRight('foo   ')"
    );
    assert_eq!(
        pg("SELECT a::bpchar IN ('a  ', 'b')"),
        "SELECT trimRight(a::Nullable(String)) IN (trimRight('a  '), trimRight('b'))"
    );
    assert!(pg("SELECT a::char(3) < 'xyz'").contains("trimRight(substringUTF8("));
    assert!(!pg("SELECT 'a'::text = 'a  '").contains("trimRight"));
    assert!(!pg("SELECT a::bpchar = b::text").contains("trimRight"));
}

#[test]
fn postgres_char_defaults_to_one_character_but_bpchar_has_no_width() {
    for kind in ["CHAR", "CHARACTER"] {
        let sql = format!("SELECT 'foo'::{kind} = 'foo  '");
        assert_eq!(
            pg(&sql),
            "SELECT trimRight(substringUTF8('foo'::Nullable(String), 1, 1)) = trimRight('foo  ')"
        );
    }
    assert!(!pg("SELECT 'foo'::bpchar = 'foo  '").contains("substringUTF8"));
    assert!(!pg("SELECT 'foo'::varchar = 'foo  '").contains("trimRight"));
}

#[test]
fn standard_cast_uses_the_same_postgres_width_as_double_colon() {
    for ty in ["CHAR", "CHARACTER"] {
        let sql = format!("SELECT CAST('foo' AS {ty}) = 'f'");
        assert!(pg(&sql).contains("substringUTF8(CAST('foo' AS Nullable(String)), 1, 1)"));
        let roundtrip = transpile(&sql, DialectType::PostgreSQL, DialectType::PostgreSQL).unwrap();
        assert!(roundtrip[0].contains("AS CHAR)"), "{roundtrip:?}");
    }
    assert!(pg("SELECT CAST('foo' AS CHAR(2)) = 'fo'").contains(", 1, 2)"));
    assert_eq!(
        pg("SELECT CAST('foo' AS BPCHAR) = 'foo'"),
        "SELECT trimRight(CAST('foo' AS Nullable(String))) = trimRight('foo')"
    );
}

#[test]
fn default_width_is_local_to_clickhouse_comparisons() {
    use DialectType::*;
    for target in [PostgreSQL, MySQL, TSQL, Snowflake] {
        let out = transpile(
            "SELECT x::CHAR, CAST(x AS CHARACTER), CAST(x AS CHAR(1))",
            PostgreSQL,
            target,
        )
        .unwrap();
        assert_eq!(out[0].matches("CHAR(1)").count(), 1, "{target:?}: {out:?}");
    }
    let ddl = "CREATE TABLE t (a CHAR, b CHAR, c BPCHAR)";
    assert_eq!(transpile(ddl, PostgreSQL, PostgreSQL).unwrap()[0], ddl);
    assert!(pg("SELECT CAST(x AS BPCHAR(2)) = 'ab'").contains(", 1, 2)"));
}
