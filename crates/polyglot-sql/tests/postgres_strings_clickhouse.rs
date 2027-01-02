use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn split_part_preserves_empty_fields_and_negative_indexes() {
    assert_eq!(
        pg("SELECT split_part('a**b', '**', -1)"),
        "SELECT arrayElement(splitByString('**', 'a**b'), -1)"
    );
    assert_eq!(
        pg("SELECT split_part(s, '', 2)"),
        "SELECT if(isNull(s), NULL, arrayElement(array(s), 2))"
    );
    assert_eq!(pg("SELECT split_part(NULL, ',', 1)"), "SELECT NULL");
    assert!(!pg("SELECT split_part(s, ',', 0)").contains("arrayElement"));
}

#[test]
fn string_to_array_has_three_distinct_separator_modes() {
    assert_eq!(
        pg("SELECT string_to_array('a,,b', ',', '')"),
        "SELECT arrayMap(x -> nullIf(x, ''), splitByString(',', 'a,,b'))"
    );
    assert_eq!(
        pg("SELECT string_to_array('', ',')"),
        "SELECT emptyArrayString()"
    );
    assert_eq!(
        pg("SELECT string_to_array('abc', '')"),
        "SELECT array('abc')"
    );
    assert_eq!(
        pg("SELECT string_to_array('日本', NULL)"),
        "SELECT extractAll('日本', '(?s).')"
    );
}

#[test]
fn regexp_split_uses_code_points_and_honors_flags() {
    assert_eq!(
        pg("SELECT regexp_split_to_array(s, '')"),
        "SELECT emptyArrayToSingle(extractAll(s, '(?s).'))"
    );
    assert_eq!(
        pg("SELECT regexp_split_to_array(s, 'a', 'ci')"),
        "SELECT splitByRegexp('(?i)a', s)"
    );
    assert_eq!(
        pg("SELECT regexp_split_to_array(s, '.', 'icn')"),
        "SELECT splitByRegexp('(?m-s).', s)"
    );
    assert_eq!(
        pg("SELECT regexp_split_to_array(s, '.', 'q')"),
        r"SELECT splitByRegexp('\\.', s)"
    );
    assert_eq!(
        pg("SELECT regexp_split_to_array(s, '***=.')"),
        r"SELECT splitByRegexp('\\.', s)"
    );
    assert!(!pg("SELECT regexp_split_to_array(s, 'a|ab')").contains("splitByRegexp"));
    assert!(!pg("SELECT regexp_split_to_array(s, 'x', 'g')").contains("splitByRegexp"));
}

#[test]
fn replacement_defaults_to_first_match_and_translates_backreferences() {
    assert_eq!(
        pg("SELECT regexp_replace(s, 'a', 'x')"),
        "SELECT replaceRegexpOne(s, 'a', 'x')"
    );
    assert_eq!(
        pg(r"SELECT regexp_replace(s, '(a)', '\&-\1', 'gi')"),
        r"SELECT replaceRegexpAll(s, '(?i)(a)', '\\0-\\1')"
    );
    for arg in ["2", "flags", "'gx'"] {
        assert!(
            !pg(&format!("SELECT regexp_replace(s, 'a', 'x', {arg})")).contains("replaceRegexp")
        );
    }
}

#[test]
fn occurrences_are_one_based_and_missing_matches_are_null() {
    assert_eq!(
        pg("SELECT regexp_count(s, 'abc', 3, 'i')"),
        "SELECT countMatches(substringUTF8(s, 3), '(?i)abc')"
    );
    assert_eq!(
        pg("SELECT regexp_substr(s, 'a(b)', 1, 2)"),
        "SELECT arrayElementOrNull(extractAll(s, '(a(b))'), 2)"
    );
    assert_eq!(
        pg("SELECT regexp_substr(s, '(a)(b)', 1, 2, '', 2)"),
        "SELECT arrayElementOrNull(arrayElement(extractAllGroupsVertical(s, '((a)(b))'), 2), 3)"
    );
    assert_eq!(
        pg("SELECT substring(s FROM $re$a(b)$re$)"),
        "SELECT arrayElementOrNull(extractAll(s, 'a(b)'), 1)"
    );
    for query in [
        "SELECT regexp_substr(s,'a*')",
        "SELECT regexp_substr(s,'a(b)?',1,1,'',1)",
        "SELECT regexp_substr(s,'^a',2)",
        "SELECT regexp_substr(s,'a',1,0)",
        "SELECT regexp_substr(s,pattern)",
    ] {
        assert!(!pg(query).contains("extractAll"));
    }
}

#[test]
fn first_subexpression_defaults_to_the_whole_match_without_captures() {
    assert_eq!(
        pg("SELECT regexp_substr(s, 'foo', 1, 1, '', 1)"),
        "SELECT arrayElementOrNull(extractAll(s, 'foo'), 1)"
    );
}

#[test]
fn replace_empty_matches_and_prefer_longest_literal_alternative() {
    assert_eq!(
        pg("SELECT regexp_replace('abc', '', 'X')"),
        "SELECT concat('X', 'abc')"
    );
    let out = pg("SELECT regexp_replace('日本', '', 'X', 'g')");
    assert!(
        out.contains("arrayPushBack(extractAll('日本', '(?s).'), '')"),
        "{out}"
    );
    assert_eq!(
        pg("SELECT regexp_replace('abcd', 'ab|abcd', 'X')"),
        "SELECT replaceRegexpOne('abcd', 'abcd|ab', 'X')"
    );
    assert!(!pg("SELECT regexp_replace(s,'(a|ab)','X','g')").contains("replaceRegexpAll"));
    assert!(pg("SELECT regexp_replace(s, 'a|ab', 'X', 'q')").contains(r"a\\|ab"));
    assert!(pg("SELECT regexp_replace(s, '^|$', 'X', 'g')").contains("replaceRegexpAll"));
    assert!(pg(r"SELECT regexp_replace(s, '(a)|(b)', '[\1\2]', 'g')").contains("replaceRegexpAll"));
    assert!(!pg("SELECT regexp_replace(s, '(a)|(ab)', 'X', 'g')").contains("replaceRegexpAll"));
}
