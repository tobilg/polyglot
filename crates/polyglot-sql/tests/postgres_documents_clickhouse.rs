use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn integer_arrows_do_not_select_object_members() {
    assert_eq!(
        pg("SELECT '[1]'::jsonb -> 0"),
        "SELECT arrayElementOrNull(JSONExtractArrayRaw('[1]'), 1)"
    );
    assert_eq!(
        pg("SELECT j ->> -1"),
        "SELECT JSONExtract(arrayElementOrNull(JSONExtractArrayRaw(CAST(j, 'Nullable(String)')), -1), 'Nullable(String)')"
    );
    assert_eq!(
        pg("SELECT j ->> '0'"),
        "SELECT JSONExtract(CAST(j, 'Nullable(String)'), '0', 'Nullable(String)')"
    );
}

#[test]
fn inspecting_json_preserves_the_document_text() {
    for ty in ["json", "jsonb"] {
        let result = pg(&format!("SELECT {ty}_typeof('null'::{ty})"));
        assert!(result.contains("JSONType('null')"), "{result}");
        assert!(result.contains("'null'"));
        assert_eq!(
            pg(&format!("SELECT {ty}_array_length('[1,2]'::{ty})")),
            "SELECT JSONLength('[1,2]')"
        );
    }
    assert_eq!(
        pg("SELECT '[true]'::jsonb #>> '{}'"),
        "SELECT JSONExtract('[true]', 'Nullable(String)')"
    );
    assert_eq!(
        pg("SELECT j #> '{a,b}'"),
        "SELECT nullIf(JSONExtractRaw(CAST(j, 'Nullable(String)'), 'a', 'b'), '')"
    );
    assert_eq!(
        pg("SELECT jsonb_extract_path_text(j, 'a.b', 'c')"),
        "SELECT JSONExtract(CAST(j, 'Nullable(String)'), 'a.b', 'c', 'Nullable(String)')"
    );
}

#[test]
fn existence_tests_ignore_nested_keys_and_non_strings() {
    assert_eq!(
        pg(r#"SELECT '{"a":null}'::jsonb ? 'a'"#),
        r#"SELECT has(JSONExtractKeys('{"a":null}'), 'a')"#
    );
    let result = pg(r#"SELECT jsonb '[1,"a"]' ?| ARRAY['1','a']"#);
    assert!(result.contains("hasAny(arrayMap("), "{result}");
    assert!(result.contains("JSONType(x)"), "{result}");
    assert_eq!(
        pg("SELECT jsonb '{}' ?& ARRAY['a', NULL]"),
        "SELECT hasAll(JSONExtractKeys('{}'), ['a'])"
    );
}

#[test]
fn json_null_differs_from_sql_null_and_scalars_serialize_as_json_text() {
    assert!(pg("SELECT jsonb_typeof(NULL::jsonb)").contains("JSONType(NULL)"));
    assert_eq!(
        pg("SELECT to_json(42), to_jsonb(true)"),
        "SELECT toJSONString(42), toJSONString(TRUE)"
    );
}

#[test]
fn timestamp_json_keeps_microseconds_and_uses_iso_8601() {
    for sql in [
        "SELECT to_json(TIMESTAMP '2024-02-29 12:34:56.123456')",
        "SELECT to_jsonb('2024-02-29 12:34:56.123456'::timestamp)",
    ] {
        let result = pg(sql);
        assert!(
            result.contains("toDateTime64('2024-02-29 12:34:56.123456', 6, 'UTC')"),
            "{result}"
        );
        assert!(result.contains("%Y-%m-%dT%H:%i:%S.%f"), "{result}");
    }
    assert!(!pg("SELECT to_json(TIMESTAMP '1800-01-01 00:00:00')").contains("toDateTime64"));
    assert!(!pg("SELECT to_json(x::timestamptz)").contains("toDateTime64"));
}

#[test]
fn jsonb_scalars_have_one_subscript_while_json_scalars_have_none() {
    assert_eq!(
        pg("SELECT '42'::jsonb -> 0"),
        "SELECT nullIf(JSONExtractRaw('42'), '')"
    );
    assert_eq!(
        pg("SELECT 'true'::jsonb ->> -1"),
        "SELECT JSONExtract(nullIf(JSONExtractRaw('true'), ''), 'Nullable(String)')"
    );
    assert!(pg("SELECT '42'::json -> 0").contains("arrayElementOrNull"));
    assert!(pg("SELECT '42'::jsonb -> 1").contains("arrayElementOrNull"));
}

#[test]
fn path_indices_are_resolved_against_the_current_container() {
    for sql in [
        "SELECT j #>> '{a,0,-1}'",
        "SELECT j #>> ARRAY['a','0','-1']",
        "SELECT j #>> ARRAY['a','0','-1']::text[]",
        "SELECT jsonb_extract_path_text(j,'a','0','-1')",
    ] {
        let out = pg(sql);
        assert!(out.contains("JSONExtract(arrayFold("), "{out}");
        assert!(out.contains("JSONType(d)"), "{out}");
        assert!(out.contains("array(0, 1, -1)"), "{out}");
    }
    assert_eq!(pg("SELECT j #> ARRAY['a','b']"), pg("SELECT j #> '{a,b}'"));
}

#[test]
fn null_path_elements_produce_sql_null() {
    for sql in [
        "SELECT j #>> '{a,NULL}'",
        "SELECT j #> ARRAY['a',NULL]",
        "SELECT j #> NULL::text[]",
        "SELECT j -> NULL::int",
        "SELECT j ->> NULL::text",
    ] {
        assert_eq!(pg(sql), "SELECT NULL", "{sql}");
    }
    assert!(pg("SELECT j #>> ARRAY['NULL']").contains("'NULL'"));
}

#[test]
fn bytea_uses_hex_output_before_json_serialization() {
    for sql in ["SELECT to_json('abc'::bytea)", "SELECT to_jsonb(b::bytea)"] {
        assert!(
            pg(sql).contains(r"toJSONString(concat('\\x', lower(hex("),
            "{}",
            pg(sql)
        );
    }
    assert_eq!(pg("SELECT to_json(NULL::bytea)"), "SELECT NULL");
    assert_eq!(
        pg("SELECT to_json('abc'::text)"),
        "SELECT toJSONString('abc'::Nullable(String))"
    );
}

#[test]
fn inspect_native_json_columns_as_text() {
    for (expression, function) in [
        ("j ? 'a'", "JSONExtractKeys"),
        ("j ?| ARRAY['a','z']", "JSONExtractKeys"),
        ("j ?& ARRAY['a']", "JSONExtractKeys"),
        ("jsonb_typeof(j)", "JSONType"),
        ("json_array_length(j)", "JSONLength"),
        ("j -> 0", "JSONExtractArrayRaw"),
    ] {
        let sql = format!(r#"SELECT {expression} FROM (SELECT '{{"a":1}}'::jsonb AS j) AS t"#);
        let out = pg(&sql);
        assert!(
            out.contains(&format!("{function}(CAST(j, 'Nullable(String)'))")),
            "{out}"
        );
    }
}

#[test]
fn inspect_expressions_that_produce_native_json() {
    for (expr, expected) in [
        (
            "jsonb_typeof(x::jsonb)",
            "JSONType(CAST(x::JSON, 'Nullable(String)'))",
        ),
        (
            "jsonb_typeof(coalesce(j, '{}'::jsonb))",
            "JSONType(CAST(COALESCE(j, '{}'::JSON), 'Nullable(String)'))",
        ),
        (
            "jsonb_array_length(x::jsonb)",
            "JSONLength(CAST(x::JSON, 'Nullable(String)'))",
        ),
        (
            "x::jsonb -> 0",
            "JSONExtractArrayRaw(CAST(x::JSON, 'Nullable(String)'))",
        ),
    ] {
        let out = pg(&format!("SELECT {expr}"));
        assert!(out.contains(expected), "{out}");
    }
    assert!(pg("SELECT json_typeof('null')").contains("JSONType('null')"));
}
