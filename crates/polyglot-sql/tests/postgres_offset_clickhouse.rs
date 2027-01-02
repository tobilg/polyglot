use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn start_counts_characters_and_occurrence_takes_precedence_over_flags() {
    assert_eq!(
        pg("SELECT regexp_replace(s, '本', 'X', 3)"),
        "SELECT concat(substringUTF8(s, 1, 2), replaceRegexpOne(substringUTF8(s, 3), '本', 'X'))"
    );
    assert_eq!(
        pg("SELECT regexp_replace(s, 'a', 'X', 1, 0, 'i')"),
        "SELECT replaceRegexpAll(s, '(?i)a', 'X')"
    );
    assert_eq!(
        pg("SELECT regexp_replace(s, 'a', 'X', 1, 1, 'g')"),
        "SELECT replaceRegexpOne(s, 'a', 'X')"
    );
    assert_eq!(
        pg("SELECT regexp_replace(s, 'a', 'X', NULL, 1)"),
        "SELECT NULL"
    );
}

#[test]
fn slice_by_byte_offset_without_renumbering_captures() {
    let out = pg(r"SELECT regexp_replace(s, 'b(..)', '<\1>', 1, 2)");
    assert!(
        out.contains("regexpPosition(s, '(?s)b(..)', 1, 2)"),
        "{out}"
    );
    assert!(
        out.contains("replaceRegexpOne(substring(s, ifNull(nullIf("),
        "{out}"
    );
    assert!(out.contains(r"'b(..)', '<\\1>'"), "{out}");
}

#[test]
fn leave_unsupported_positions_and_patterns_alone() {
    for args in [
        "s, 'a', 'x', 0",
        "s, 'a', 'x', 1, -1",
        "s, 'a', 'x', i, 1",
        "s, '^a', 'x', 2",
        "s, 'a*', 'x', 3",
        "random_text(), 'a', 'x', 2",
    ] {
        let out = pg(&format!("SELECT regexp_replace({args})"));
        assert!(!out.contains("replaceRegexp"), "{out}");
    }
}
