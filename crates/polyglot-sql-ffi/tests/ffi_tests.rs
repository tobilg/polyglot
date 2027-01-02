use polyglot_sql_ffi::{
    polyglot_analyze_query, polyglot_annotate_types, polyglot_build, polyglot_dialect_count,
    polyglot_dialect_list, polyglot_diff, polyglot_format, polyglot_format_with_options,
    polyglot_free_result, polyglot_free_string, polyglot_free_validation_result, polyglot_generate,
    polyglot_generate_data_type, polyglot_lineage, polyglot_lineage_at,
    polyglot_lineage_at_with_schema, polyglot_lineage_with_schema,
    polyglot_openlineage_column_lineage, polyglot_openlineage_job_event,
    polyglot_openlineage_run_event, polyglot_optimize, polyglot_output_columns,
    polyglot_output_columns_with_schema, polyglot_parse, polyglot_parse_data_type,
    polyglot_parse_one, polyglot_qualify_tables, polyglot_rename_tables_with_options,
    polyglot_set_limit, polyglot_set_offset, polyglot_set_order_by, polyglot_source_tables,
    polyglot_tokenize, polyglot_transpile, polyglot_transpile_with_options, polyglot_validate,
    polyglot_validate_with_options, polyglot_validate_with_schema, polyglot_version,
    PolyglotResult, PolyglotValidationResult,
};
use polyglot_sql_ffi::{
    polyglot_parse_data_type_with_options, polyglot_parse_one_with_options,
    polyglot_parse_with_options,
};
use serde_json::Value;

#[test]
fn test_parse_validation_and_analysis_complexity_options() {
    let dialect = c("snowflake");
    let schema =
        c(r#"{"tables":[{"name":"records","columns":[{"name":"value","type":"INTEGER"}]}]}"#);
    for depth in [64, 65] {
        let sql = c(&format!(
            "SELECT {}value{} FROM records",
            "COALESCE(".repeat(depth),
            ", 0)".repeat(depth)
        ));
        for (json, accepted) in [
            ("{}", depth == 64),
            (r#"{"complexityGuard":null}"#, depth == 64),
            (r#"{"complexityGuard":{}}"#, depth == 64),
            (r#"{"complexityGuard":{"maxFunctionCallDepth":128}}"#, true),
            (r#"{"complexityGuard":{"maxFunctionCallDepth":null}}"#, true),
        ] {
            let options = c(json);
            for parse in [polyglot_parse_with_options, polyglot_parse_one_with_options] {
                let (status, _, error) =
                    consume_result(parse(sql.as_ptr(), dialect.as_ptr(), options.as_ptr()));
                assert_eq!(status, if accepted { 0 } else { 1 }, "{json}: {error:?}");
                if !accepted {
                    assert!(error
                        .unwrap()
                        .contains("E_GUARD_FUNCTION_NESTING_DEPTH_EXCEEDED"));
                }
            }
            for result in [
                polyglot_validate_with_options(sql.as_ptr(), dialect.as_ptr(), options.as_ptr()),
                polyglot_validate_with_schema(
                    sql.as_ptr(),
                    schema.as_ptr(),
                    dialect.as_ptr(),
                    options.as_ptr(),
                ),
            ] {
                let (status, valid, errors, error) = consume_validation(result);
                assert_eq!(valid == 1, accepted, "{json}: {errors:?} {error:?}");
                assert_eq!(status, if accepted { 0 } else { 4 });
            }
            let mut analysis_options: Value = serde_json::from_str(json).unwrap();
            analysis_options["dialect"] = Value::String("snowflake".into());
            let analysis_options = c(&analysis_options.to_string());
            let (status, _, error) = consume_result(polyglot_analyze_query(
                sql.as_ptr(),
                analysis_options.as_ptr(),
            ));
            assert_eq!(status, if accepted { 0 } else { 1 }, "{error:?}");
        }
    }
}

#[test]
fn test_parse_options_invalid_input_and_independent_guards() {
    let dialect = c("snowflake");
    let sql = c("SELECT 1");
    let data_type = c("DECIMAL(10, 2)");
    for parse in [
        polyglot_parse_with_options,
        polyglot_parse_one_with_options,
        polyglot_parse_data_type_with_options,
    ] {
        for json in [
            "not-json",
            "null",
            r#"{"complexityGuard":{"maxFunctionCallDepth":-1}}"#,
            r#"{"complexityGuard":{"maxFunctionCallDepth":true}}"#,
            r#"{"complexityGuard":{"maxFunctionCallDepth":1.5}}"#,
            r#"{"complexityGuard":{"max_function_call_depth":128}}"#,
        ] {
            assert_eq!(
                consume_result(parse(sql.as_ptr(), dialect.as_ptr(), c(json).as_ptr())).0,
                6,
                "{json}"
            );
        }
        assert_eq!(
            consume_result(parse(sql.as_ptr(), dialect.as_ptr(), ptr::null())).0,
            5
        );
        assert_eq!(
            consume_result(parse(ptr::null(), dialect.as_ptr(), c("{}").as_ptr())).0,
            5
        );
        assert_eq!(
            consume_result(parse(
                sql.as_ptr(),
                c("not-a-dialect").as_ptr(),
                c("{}").as_ptr()
            ))
            .0,
            5
        );
        let options = c(r#"{"complexityGuard":{"maxFunctionCallDepth":null,"maxInputBytes":1}}"#);
        let (status, _, error) =
            consume_result(parse(sql.as_ptr(), dialect.as_ptr(), options.as_ptr()));
        assert_eq!(status, 1);
        assert!(error.unwrap().contains("E_GUARD_INPUT_TOO_LARGE"));
    }
    let options = c(r#"{"complexityGuard":{"maxAstNodes":0}}"#);
    let (status, _, error) = consume_result(polyglot_parse_data_type_with_options(
        data_type.as_ptr(),
        dialect.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 1);
    assert!(error.unwrap().contains("E_GUARD_AST_BUDGET_EXCEEDED"));
    assert_eq!(
        consume_result(polyglot_parse_data_type_with_options(
            data_type.as_ptr(),
            dialect.as_ptr(),
            c("{}").as_ptr()
        ))
        .0,
        0
    );
    assert_eq!(
        consume_result(polyglot_parse_one_with_options(
            c("SELECT 1; SELECT 2").as_ptr(),
            dialect.as_ptr(),
            c("{}").as_ptr()
        ))
        .0,
        1
    );
    assert_eq!(
        consume_result(polyglot_parse_one(sql.as_ptr(), dialect.as_ptr())).0,
        0
    );
}
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{CStr, CString};
use std::ptr;

fn c(s: &str) -> CString {
    CString::new(s).expect("CString conversion failed")
}

fn nested_unary_function_sql(depth: usize, name: &str) -> String {
    let mut expr = "id".to_string();
    for _ in 0..depth {
        expr = format!("{name}({expr})");
    }
    format!("SELECT {expr} FROM t")
}

unsafe fn opt_string(ptr: *const std::os::raw::c_char) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        Some(CStr::from_ptr(ptr).to_string_lossy().into_owned())
    }
}

fn consume_result(result: PolyglotResult) -> (i32, Option<String>, Option<String>) {
    let status = result.status;
    let data = unsafe { opt_string(result.data) };
    let error = unsafe { opt_string(result.error) };
    polyglot_free_result(result);
    (status, data, error)
}

fn consume_validation(
    result: PolyglotValidationResult,
) -> (i32, i32, Option<String>, Option<String>) {
    let status = result.status;
    let valid = result.valid;
    let errors_json = unsafe { opt_string(result.errors_json) };
    let error = unsafe { opt_string(result.error) };
    polyglot_free_validation_result(result);
    (status, valid, errors_json, error)
}

fn collect_lineage_names(node: &Value, names: &mut Vec<String>) {
    if let Some(name) = node["name"].as_str() {
        names.push(name.to_string());
    }
    if let Some(children) = node["downstream"].as_array() {
        for child in children {
            collect_lineage_names(child, names);
        }
    }
}

#[test]
fn test_transpile_happy_path() {
    let sql = c("SELECT IFNULL(a, b) FROM t");
    let from = c("mysql");
    let to = c("postgres");

    let (status, data, error) =
        consume_result(polyglot_transpile(sql.as_ptr(), from.as_ptr(), to.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let json = data.expect("missing data");
    let statements: Vec<String> = serde_json::from_str(&json).expect("invalid JSON");
    assert_eq!(statements.len(), 1);
    assert!(
        statements[0].to_uppercase().contains("COALESCE"),
        "expected COALESCE in output, got: {}",
        statements[0]
    );
}

#[test]
fn test_transpile_tsql_identity_preserves_nvarchar() {
    let sql = c("SELECT CAST(x AS NVARCHAR(MAX))");
    let from = c("tsql");
    let to = c("tsql");

    let (status, data, error) =
        consume_result(polyglot_transpile(sql.as_ptr(), from.as_ptr(), to.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let statements: Vec<String> =
        serde_json::from_str(&data.expect("missing data")).expect("invalid JSON");
    assert_eq!(statements, vec!["SELECT CAST(x AS NVARCHAR(MAX))"]);
}

#[test]
fn test_transpile_tsql_to_fabric_maps_nvarchar_to_varchar() {
    let sql = c("SELECT CAST(x AS NVARCHAR(MAX))");
    let from = c("tsql");
    let to = c("fabric");

    let (status, data, error) =
        consume_result(polyglot_transpile(sql.as_ptr(), from.as_ptr(), to.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let statements: Vec<String> =
        serde_json::from_str(&data.expect("missing data")).expect("invalid JSON");
    assert_eq!(statements, vec!["SELECT CAST(x AS VARCHAR(MAX))"]);
}

#[test]
fn test_transpile_snowflake_timestamp_variant_names_match_sqlglot_aliases() {
    let sql = c("SELECT CURRENT_TIMESTAMP()::TIMESTAMPNTZ");
    let from = c("snowflake");
    let to = c("snowflake");

    let (status, data, error) =
        consume_result(polyglot_transpile(sql.as_ptr(), from.as_ptr(), to.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let statements: Vec<String> =
        serde_json::from_str(&data.expect("missing data")).expect("invalid JSON");
    assert_eq!(
        statements,
        vec!["SELECT CAST(CURRENT_TIMESTAMP() AS TIMESTAMPNTZ)"]
    );
}

#[test]
fn test_transpile_invalid_sql() {
    let sql = c("SELECT FROM");
    let from = c("mysql");
    let to = c("postgres");

    let (status, data, error) =
        consume_result(polyglot_transpile(sql.as_ptr(), from.as_ptr(), to.as_ptr()));
    assert_eq!(status, 3);
    assert!(data.is_none());
    assert!(error.is_some());
}

#[test]
fn test_transpile_unicode_date_time_formats() {
    for (sql, read, write, expected) in [
        (
            "SELECT TO_TIMESTAMP(x, 'éyyyy')",
            "snowflake",
            "snowflake",
            "SELECT TO_TIMESTAMP(x, 'éyyyy')",
        ),
        (
            "SELECT TO_TIMESTAMP(x, 'éyyyy')",
            "duckdb",
            "duckdb",
            "SELECT STRPTIME(x, 'é%Y')",
        ),
        (
            "SELECT TO_CHAR(x, 'éYYYY')",
            "oracle",
            "presto",
            "SELECT DATE_FORMAT(x, 'éYYYY')",
        ),
        (
            "SELECT TO_TIMESTAMP(x, 'YYYY年MM月DD日')",
            "snowflake",
            "duckdb",
            "SELECT STRPTIME(x, '%Y年%m月%d日')",
        ),
    ] {
        let (sql, read, write) = (c(sql), c(read), c(write));
        let (status, data, error) = consume_result(polyglot_transpile(
            sql.as_ptr(),
            read.as_ptr(),
            write.as_ptr(),
        ));
        assert_eq!(status, 0, "error={error:?}");
        let statements: Vec<String> =
            serde_json::from_str(&data.expect("missing data")).expect("valid JSON");
        assert_eq!(statements, vec![expected]);
    }
}

#[test]
fn test_transpile_invalid_dialect() {
    let sql = c("SELECT 1");
    let from = c("not_a_dialect");
    let to = c("postgres");

    let (status, _, error) =
        consume_result(polyglot_transpile(sql.as_ptr(), from.as_ptr(), to.as_ptr()));
    assert_eq!(status, 5);
    assert!(error.is_some());
}

#[test]
fn test_transpile_null_pointer_input() {
    let from = c("mysql");
    let to = c("postgres");
    let (status, _, error) =
        consume_result(polyglot_transpile(ptr::null(), from.as_ptr(), to.as_ptr()));
    assert_eq!(status, 5);
    assert!(error.is_some());
}

#[test]
fn test_transpile_with_options_default() {
    // Empty options JSON should behave identically to polyglot_transpile.
    let sql = c("SELECT IFNULL(a, b) FROM t");
    let from = c("mysql");
    let to = c("postgres");
    let opts = c("{}");

    let (status, data, error) = consume_result(polyglot_transpile_with_options(
        sql.as_ptr(),
        from.as_ptr(),
        to.as_ptr(),
        opts.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let json = data.expect("missing data");
    let statements: Vec<String> = serde_json::from_str(&json).expect("invalid JSON");
    assert_eq!(statements.len(), 1);
    assert!(statements[0].to_uppercase().contains("COALESCE"));
    // Default (pretty=false) → single-line output
    assert!(!statements[0].contains('\n'));
}

#[test]
fn test_transpile_with_options_pretty() {
    // pretty:true should yield multi-line output.
    let sql = c("SELECT a, b, c, d FROM t UNION SELECT a, b, c, d FROM u");
    let from = c("postgres");
    let to = c("postgres");
    let opts = c(r#"{"pretty": true}"#);

    let (status, data, error) = consume_result(polyglot_transpile_with_options(
        sql.as_ptr(),
        from.as_ptr(),
        to.as_ptr(),
        opts.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let json = data.expect("missing data");
    let statements: Vec<String> = serde_json::from_str(&json).expect("invalid JSON");
    assert_eq!(statements.len(), 1);
    // Pretty output should contain newlines
    assert!(
        statements[0].contains('\n'),
        "expected pretty-printed (multi-line) output, got: {}",
        statements[0]
    );
}

#[test]
fn test_transpile_with_options_unsupported_raise() {
    let sql = c(
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t",
    );
    let from = c("postgres");
    let to = c("fabric");
    let opts = c(r#"{"unsupportedLevel": "raise"}"#);

    let (status, _, error) = consume_result(polyglot_transpile_with_options(
        sql.as_ptr(),
        from.as_ptr(),
        to.as_ptr(),
        opts.as_ptr(),
    ));

    assert_eq!(status, 3); // STATUS_TRANSPILE_ERROR
    assert!(error.unwrap_or_default().contains("recursive CTEs"));
}

#[test]
fn test_transpile_with_options_complexity_guard_override() {
    let sql = c(&nested_unary_function_sql(70, "abs"));
    let from = c("postgres");
    let to = c("fabric");
    let opts = c(r#"{"complexityGuard":{"maxFunctionCallDepth":128}}"#);

    let (status, data, error) = consume_result(polyglot_transpile_with_options(
        sql.as_ptr(),
        from.as_ptr(),
        to.as_ptr(),
        opts.as_ptr(),
    ));

    assert_eq!(status, 0, "error={error:?}");
    let statements: Vec<String> =
        serde_json::from_str(&data.expect("missing data")).expect("invalid JSON");
    assert_eq!(statements.len(), 1);
}

#[test]
fn test_transpile_with_options_invalid_json() {
    let sql = c("SELECT 1");
    let from = c("postgres");
    let to = c("postgres");
    let opts = c("not-json");

    let (status, _, error) = consume_result(polyglot_transpile_with_options(
        sql.as_ptr(),
        from.as_ptr(),
        to.as_ptr(),
        opts.as_ptr(),
    ));
    assert_eq!(status, 6); // STATUS_SERIALIZATION_ERROR
    assert!(error
        .unwrap_or_default()
        .contains("Invalid transpile options JSON"));
}

#[test]
fn test_parser_depth_guard_options() {
    let dialect = c("generic");
    let sql = c(&format!("SELECT {}1", "~ ".repeat(12)));
    for (value, fails) in [("0", true), ("8", true), ("64", false), ("null", false)] {
        let options = c(&format!(
            "{{\"complexityGuard\":{{\"maxParserDepth\":{value}}}}}"
        ));
        let (status, _, error) = consume_result(polyglot_transpile_with_options(
            sql.as_ptr(),
            dialect.as_ptr(),
            dialect.as_ptr(),
            options.as_ptr(),
        ));
        if fails {
            assert_ne!(status, 0);
            assert!(error.unwrap().contains("E_GUARD_PARSER_DEPTH_EXCEEDED"));
        } else {
            assert_eq!(status, 0, "{error:?}");
        }
    }
    for value in ["-1", "1.5", "true"] {
        let options = c(&format!(
            "{{\"complexityGuard\":{{\"maxParserDepth\":{value}}}}}"
        ));
        let (status, _, _) = consume_result(polyglot_transpile_with_options(
            sql.as_ptr(),
            dialect.as_ptr(),
            dialect.as_ptr(),
            options.as_ptr(),
        ));
        assert_eq!(status, 6);
    }
    let deep = c(&format!("SELECT {}1", "~ ".repeat(4000)));
    let (status, _, error) = consume_result(polyglot_transpile(
        deep.as_ptr(),
        dialect.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_ne!(status, 0);
    assert!(error.unwrap().contains("E_GUARD_PARSER_DEPTH_EXCEEDED"));
    let good = c("SELECT 1");
    let (status, _, error) = consume_result(polyglot_transpile(
        good.as_ptr(),
        dialect.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "{error:?}");
}

#[test]
fn test_transpile_with_options_null_options() {
    let sql = c("SELECT 1");
    let from = c("postgres");
    let to = c("postgres");

    let (status, _, error) = consume_result(polyglot_transpile_with_options(
        sql.as_ptr(),
        from.as_ptr(),
        to.as_ptr(),
        ptr::null(),
    ));
    assert_eq!(status, 5); // STATUS_INVALID_ARGUMENT
    assert!(error.is_some());
}

#[test]
fn test_null_pointer_inputs_on_other_apis() {
    let dialect = c("generic");
    let sql = c("SELECT 1");
    let column = c("a");

    let (status, _, _) = consume_result(polyglot_parse(ptr::null(), dialect.as_ptr()));
    assert_eq!(status, 5);

    let (status, _, _) = consume_result(polyglot_generate(ptr::null(), dialect.as_ptr()));
    assert_eq!(status, 5);

    let (status, _, _) = consume_result(polyglot_format(ptr::null(), dialect.as_ptr()));
    assert_eq!(status, 5);
    let options_json = c("{}");
    let (status, _, _) = consume_result(polyglot_format_with_options(
        ptr::null(),
        dialect.as_ptr(),
        options_json.as_ptr(),
    ));
    assert_eq!(status, 5);

    let (status, _, _, _) = consume_validation(polyglot_validate(ptr::null(), dialect.as_ptr()));
    assert_eq!(status, 5);

    let (status, _, _) = consume_result(polyglot_optimize(ptr::null(), dialect.as_ptr()));
    assert_eq!(status, 5);

    let (status, _, _) = consume_result(polyglot_lineage(
        column.as_ptr(),
        ptr::null(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 5);

    let (status, _, _) = consume_result(polyglot_source_tables(
        column.as_ptr(),
        ptr::null(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 5);

    let schema_json = c(r#"{"tables":[]}"#);
    let (status, _, _) = consume_result(polyglot_lineage_with_schema(
        column.as_ptr(),
        ptr::null(),
        schema_json.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 5);

    let (status, _, _) = consume_result(polyglot_diff(sql.as_ptr(), ptr::null(), dialect.as_ptr()));
    assert_eq!(status, 5);

    let openlineage_options = c(r#"{"producer":"test"}"#);
    let (status, _, _) = consume_result(polyglot_openlineage_column_lineage(
        ptr::null(),
        openlineage_options.as_ptr(),
    ));
    assert_eq!(status, 5);
    let (status, _, _) = consume_result(polyglot_openlineage_job_event(
        ptr::null(),
        openlineage_options.as_ptr(),
    ));
    assert_eq!(status, 5);
    let (status, _, _) = consume_result(polyglot_openlineage_run_event(
        ptr::null(),
        openlineage_options.as_ptr(),
    ));
    assert_eq!(status, 5);

    let analyze_options = c("{}");
    let (status, _, _) = consume_result(polyglot_analyze_query(
        ptr::null(),
        analyze_options.as_ptr(),
    ));
    assert_eq!(status, 5);
}

#[test]
fn test_parse_returns_json_array() {
    let sql = c("SELECT 1");
    let dialect = c("generic");
    let (status, data, error) = consume_result(polyglot_parse(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let payload = data.expect("missing parse payload");
    let parsed: Value = serde_json::from_str(&payload).expect("invalid parse json");
    assert!(parsed.is_array());
    assert_eq!(parsed.as_array().expect("array").len(), 1);
}

#[test]
fn test_parse_preserves_source_spans() {
    for (input, index, expected) in [
        ("SELECT customer_id FROM orders", 0, "customer_id"),
        ("SELECT \"é😀\", \"a\".\"b\" FROM \"t\"", 1, "\"a\".\"b\""),
    ] {
        let (status, data, error) = consume_result(polyglot_parse_one(
            c(input).as_ptr(),
            c("snowflake").as_ptr(),
        ));
        assert_eq!(status, 0, "{error:?}");
        let ast: Value = serde_json::from_str(&data.unwrap()).unwrap();
        let column = &ast["select"]["expressions"][index]["column"];
        let span = &column["span"];
        let start = span["start"].as_u64().unwrap() as usize;
        let end = span["end"].as_u64().unwrap() as usize;
        assert_eq!(
            input
                .chars()
                .skip(start)
                .take(end - start)
                .collect::<String>(),
            expected
        );
        assert!(column["name"]["span"].is_object());
    }
}

#[test]
fn test_parse_one_multiple_statements_fails() {
    let sql = c("SELECT 1; SELECT 2");
    let dialect = c("generic");
    let (status, _, error) = consume_result(polyglot_parse_one(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 1);
    assert!(error.is_some());
}

#[test]
fn test_parse_data_type_returns_json_object() {
    let sql = c("DECIMAL(10, 2)");
    let dialect = c("duckdb");
    let (status, data, error) =
        consume_result(polyglot_parse_data_type(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");

    let payload = data.expect("missing data type payload");
    let parsed: Value = serde_json::from_str(&payload).expect("invalid data type json");
    assert_eq!(parsed["data_type"], "decimal");
    assert_eq!(parsed["precision"], 10);
    assert_eq!(parsed["scale"], 2);
}

#[test]
fn test_generate_data_type_renders_sql() {
    let sql = c("VARCHAR(255)");
    let duckdb = c("duckdb");
    let postgres = c("postgres");

    let (parse_status, parse_data, parse_error) =
        consume_result(polyglot_parse_data_type(sql.as_ptr(), duckdb.as_ptr()));
    assert_eq!(parse_status, 0, "parse_error={parse_error:?}");

    let data_type_json = c(&parse_data.expect("missing data type payload"));
    let (gen_status, gen_data, gen_error) = consume_result(polyglot_generate_data_type(
        data_type_json.as_ptr(),
        postgres.as_ptr(),
    ));
    assert_eq!(gen_status, 0, "gen_error={gen_error:?}");
    assert_eq!(gen_data.expect("missing generated type"), "VARCHAR(255)");
}

#[test]
fn test_generate_named_type_fields_quotes_and_preserves_names() {
    let dialect = c("duckdb");
    for (name, identifier) in [
        ("field name", r#""field name""#),
        ("a\"b", r#""a""b""#),
        ("a INT, b", r#""a INT, b""#),
    ] {
        let input = c(&serde_json::json!({
            "data_type": "struct", "nested": false,
            "fields": [{"name": name, "data_type": {"data_type": "var_char", "length": null}}]
        })
        .to_string());
        let (status, data, error) = consume_result(polyglot_generate_data_type(
            input.as_ptr(),
            dialect.as_ptr(),
        ));
        assert_eq!(status, 0, "{error:?}");
        let sql = data.unwrap();
        assert_eq!(sql, format!("STRUCT({identifier} TEXT)"));
        let sql = c(&sql);
        let (status, data, error) =
            consume_result(polyglot_parse_data_type(sql.as_ptr(), dialect.as_ptr()));
        assert_eq!(status, 0, "{error:?}");
        let parsed: Value = serde_json::from_str(&data.unwrap()).unwrap();
        assert_eq!(parsed["fields"].as_array().unwrap().len(), 1);
        assert_eq!(parsed["fields"][0]["name"], identifier);
    }
}

#[test]
fn test_integer_data_types_cross_ffi_boundary() {
    for (input, tag, output) in [
        ("HUGEINT", "int128", "INT128"),
        ("UTINYINT", "uint8", "UTINYINT"),
        ("USMALLINT", "uint16", "USMALLINT"),
        ("UINTEGER", "uint32", "UINTEGER"),
        ("UBIGINT", "uint64", "UBIGINT"),
        ("UHUGEINT", "uint128", "UINT128"),
    ] {
        let sql = c(input);
        let dialect = c("duckdb");
        let (status, data, error) =
            consume_result(polyglot_parse_data_type(sql.as_ptr(), dialect.as_ptr()));
        assert_eq!(status, 0, "{error:?}");
        let payload = data.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&payload).unwrap(),
            serde_json::json!({"data_type": tag})
        );
        let payload = c(&payload);
        let (status, data, error) = consume_result(polyglot_generate_data_type(
            payload.as_ptr(),
            dialect.as_ptr(),
        ));
        assert_eq!(status, 0, "{error:?}");
        assert_eq!(data.as_deref(), Some(output));
    }
}

#[test]
fn test_parse_data_type_rejects_trailing_sql() {
    let sql = c("DECIMAL(10, 2) SELECT 1");
    let dialect = c("duckdb");
    let (status, _, error) =
        consume_result(polyglot_parse_data_type(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 1);
    assert!(error
        .expect("missing error")
        .contains("Unexpected token after data type"));
}

#[test]
fn test_parse_generate_roundtrip() {
    let sql = c("SELECT a + 1 FROM t");
    let dialect = c("generic");

    let (parse_status, parse_data, parse_error) =
        consume_result(polyglot_parse(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(parse_status, 0, "parse_error={parse_error:?}");

    let ast_json = c(&parse_data.expect("missing parse result"));
    let (gen_status, gen_data, gen_error) =
        consume_result(polyglot_generate(ast_json.as_ptr(), dialect.as_ptr()));
    assert_eq!(gen_status, 0, "gen_error={gen_error:?}");

    let statements: Vec<String> =
        serde_json::from_str(&gen_data.expect("missing generate output")).expect("invalid json");
    assert_eq!(statements.len(), 1);
    assert!(statements[0].to_uppercase().contains("SELECT"));
}

#[test]
fn test_parse_generate_tidb_ddl_roundtrip() {
    let sql = c("CREATE TABLE posts (id BIGINT AUTO_RANDOM PRIMARY KEY, title VARCHAR(255))");
    let dialect = c("tidb");

    let (parse_status, parse_data, parse_error) =
        consume_result(polyglot_parse_one(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(parse_status, 0, "parse_error={parse_error:?}");
    let payload = parse_data.expect("missing parse result");
    let parsed: Value = serde_json::from_str(&payload).expect("invalid parse json");
    assert!(parsed.get("create_table").is_some(), "payload={parsed}");

    let ast_json = c(&format!("[{payload}]"));
    let (gen_status, gen_data, gen_error) =
        consume_result(polyglot_generate(ast_json.as_ptr(), dialect.as_ptr()));
    assert_eq!(gen_status, 0, "gen_error={gen_error:?}");
    let statements: Vec<String> =
        serde_json::from_str(&gen_data.expect("missing generate output")).expect("invalid json");
    assert_eq!(
        statements,
        vec!["CREATE TABLE posts (id BIGINT AUTO_RANDOM PRIMARY KEY, title VARCHAR(255))"]
    );
}

#[test]
fn test_generate_accepts_ast_json_compatibility_null_shapes() {
    let dialect = c("generic");
    let ast_json = c(r#"[{},{"null":{}}]"#);
    let (status, data, error) =
        consume_result(polyglot_generate(ast_json.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");

    let statements: Vec<String> =
        serde_json::from_str(&data.expect("missing generate output")).expect("invalid json");
    assert_eq!(statements, vec!["NULL", "NULL"]);
}

#[test]
fn test_generate_accepts_is_null_array_shorthand() {
    let dialect = c("generic");
    let ast_json = c(
        r#"[{"is_null":[{"column":{"name":{"name":"deleted_at","quoted":false,"trailing_comments":[],"span":null},"table":null,"join_mark":false,"trailing_comments":[],"span":null,"inferred_type":null}}]}]"#,
    );
    let (status, data, error) =
        consume_result(polyglot_generate(ast_json.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");

    let statements: Vec<String> =
        serde_json::from_str(&data.expect("missing generate output")).expect("invalid json");
    assert_eq!(statements, vec!["deleted_at IS NULL"]);
}

#[test]
fn test_parse_generate_postgres_prepare_and_execute() {
    let dialect = c("postgres");
    let prepare_sql = c("PREPARE leak (int) AS SELECT id FROM sensitive_table WHERE id = $1");

    let (parse_status, parse_data, parse_error) =
        consume_result(polyglot_parse(prepare_sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(parse_status, 0, "parse_error={parse_error:?}");
    let payload = parse_data.expect("missing parse result");
    let parsed: Value = serde_json::from_str(&payload).expect("invalid parse json");
    assert!(parsed[0].get("prepare").is_some(), "payload={parsed}");

    let ast_json = c(&payload);
    let (gen_status, gen_data, gen_error) =
        consume_result(polyglot_generate(ast_json.as_ptr(), dialect.as_ptr()));
    assert_eq!(gen_status, 0, "gen_error={gen_error:?}");
    let statements: Vec<String> =
        serde_json::from_str(&gen_data.expect("missing generate output")).expect("invalid json");
    assert!(statements[0].starts_with("PREPARE leak (INT) AS SELECT"));

    let execute_sql = c("EXECUTE leak(1)");
    let (exec_status, exec_data, exec_error) =
        consume_result(polyglot_parse(execute_sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(exec_status, 0, "exec_error={exec_error:?}");
    let parsed_execute: Value =
        serde_json::from_str(&exec_data.expect("missing execute parse result"))
            .expect("invalid parse json");
    assert_eq!(parsed_execute[0]["execute"]["prepared"], true);
    assert_eq!(
        parsed_execute[0]["execute"]["arguments"]
            .as_array()
            .expect("arguments")
            .len(),
        1
    );
}

#[test]
fn test_qualify_tables_ast_transform() {
    let sql =
        c("SELECT * FROM ((SELECT * FROM tab_1) UNION ALL SELECT * FROM (SELECT * FROM tab_1))");
    let dialect = c("generic");

    let (parse_status, parse_data, parse_error) =
        consume_result(polyglot_parse(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(parse_status, 0, "parse_error={parse_error:?}");

    let ast_json = c(&parse_data.expect("missing parse result"));
    let options_json = c("{}");
    let (qualify_status, qualify_data, qualify_error) = consume_result(polyglot_qualify_tables(
        ast_json.as_ptr(),
        options_json.as_ptr(),
    ));
    assert_eq!(qualify_status, 0, "qualify_error={qualify_error:?}");

    let qualified_ast = c(&qualify_data.expect("missing qualify result"));
    let (gen_status, gen_data, gen_error) =
        consume_result(polyglot_generate(qualified_ast.as_ptr(), dialect.as_ptr()));
    assert_eq!(gen_status, 0, "gen_error={gen_error:?}");

    let statements: Vec<String> =
        serde_json::from_str(&gen_data.expect("missing generate output")).expect("invalid json");
    assert_eq!(
        statements[0],
        "SELECT * FROM (SELECT * FROM tab_1 AS tab_1) AS _0 UNION ALL SELECT * FROM (SELECT * FROM tab_1 AS tab_1) AS _1"
    );
}

#[test]
fn test_rename_tables_with_options_ast_transform() {
    let sql = c("SELECT a FROM old_table");
    let dialect = c("generic");

    let (parse_status, parse_data, parse_error) =
        consume_result(polyglot_parse(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(parse_status, 0, "parse_error={parse_error:?}");

    let ast_json = c(&parse_data.expect("missing parse result"));
    let mapping_json = c(r#"{"old_table":"new_table"}"#);
    let options_json = c(r#"{"aliasRenamedTables":true}"#);
    let (rename_status, rename_data, rename_error) =
        consume_result(polyglot_rename_tables_with_options(
            ast_json.as_ptr(),
            mapping_json.as_ptr(),
            options_json.as_ptr(),
        ));
    assert_eq!(rename_status, 0, "rename_error={rename_error:?}");

    let renamed_ast = c(&rename_data.expect("missing rename result"));
    let (gen_status, gen_data, gen_error) =
        consume_result(polyglot_generate(renamed_ast.as_ptr(), dialect.as_ptr()));
    assert_eq!(gen_status, 0, "gen_error={gen_error:?}");

    let statements: Vec<String> =
        serde_json::from_str(&gen_data.expect("missing generate output")).expect("invalid json");
    assert_eq!(statements[0], "SELECT a FROM new_table AS new_table");
}

#[test]
fn test_set_query_clauses_ast_transforms() {
    let sql = c("SELECT id FROM a UNION ALL SELECT id FROM b");
    let dialect = c("generic");

    let (parse_status, parse_data, parse_error) =
        consume_result(polyglot_parse(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(parse_status, 0, "parse_error={parse_error:?}");

    let ast_json = c(&parse_data.expect("missing parse result"));
    let (limit_status, limit_data, limit_error) =
        consume_result(polyglot_set_limit(ast_json.as_ptr(), 5));
    assert_eq!(limit_status, 0, "limit_error={limit_error:?}");

    let limited_json = c(&limit_data.expect("missing limit result"));
    let (offset_status, offset_data, offset_error) =
        consume_result(polyglot_set_offset(limited_json.as_ptr(), 10));
    assert_eq!(offset_status, 0, "offset_error={offset_error:?}");

    let column_ast = c("SELECT id");
    let (column_status, column_data, column_error) =
        consume_result(polyglot_parse(column_ast.as_ptr(), dialect.as_ptr()));
    assert_eq!(column_status, 0, "column_error={column_error:?}");
    let parsed_column: Value =
        serde_json::from_str(&column_data.expect("missing column parse result")).unwrap();
    let order_by_json = c(
        &serde_json::to_string(&vec![parsed_column[0]["select"]["expressions"][0].clone()])
            .unwrap(),
    );

    let offset_json = c(&offset_data.expect("missing offset result"));
    let (order_status, order_data, order_error) = consume_result(polyglot_set_order_by(
        offset_json.as_ptr(),
        order_by_json.as_ptr(),
    ));
    assert_eq!(order_status, 0, "order_error={order_error:?}");

    let transformed_ast = c(&order_data.expect("missing order result"));
    let (gen_status, gen_data, gen_error) = consume_result(polyglot_generate(
        transformed_ast.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(gen_status, 0, "gen_error={gen_error:?}");

    let statements: Vec<String> =
        serde_json::from_str(&gen_data.expect("missing generate output")).expect("invalid json");
    assert_eq!(
        statements[0],
        "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id LIMIT 5 OFFSET 10"
    );
}

#[test]
fn test_generate_invalid_json() {
    let ast = c("{not-json");
    let dialect = c("generic");
    let (status, _, error) = consume_result(polyglot_generate(ast.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 6);
    assert!(error.is_some());
}

#[test]
fn test_format_sql() {
    let sql = c("SELECT a,b FROM t WHERE x=1 AND y=2");
    let dialect = c("postgres");
    let (status, data, error) = consume_result(polyglot_format(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");

    let payload = data.expect("missing payload");
    let statements: Vec<String> = serde_json::from_str(&payload).expect("invalid json");
    assert_eq!(statements.len(), 1);
    assert!(statements[0].contains('\n') || statements[0].contains("SELECT"));
}

#[test]
fn test_format_sql_with_options_guard_trigger() {
    let sql = c("SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3");
    let dialect = c("generic");
    let options = c(r#"{"maxSetOpChain":1}"#);
    let (status, _, error) = consume_result(polyglot_format_with_options(
        sql.as_ptr(),
        dialect.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 2, "error={error:?}");
    let err = error.expect("expected error message");
    assert!(err.contains("E_GUARD_SET_OP_CHAIN_EXCEEDED"), "error={err}");
}

#[test]
fn test_format_preserves_null_ordering() {
    for dialect in ["snowflake", "duckdb", "postgres"] {
        let dialect = c(dialect);
        let options = c("{}");
        for ordering in [
            "category NULLS LAST, created_at DESC NULLS FIRST",
            "category, created_at DESC",
        ] {
            let input = format!("SELECT id FROM items ORDER BY {ordering}");
            let sql = c(&input);
            for result in [
                polyglot_format(sql.as_ptr(), dialect.as_ptr()),
                polyglot_format_with_options(sql.as_ptr(), dialect.as_ptr(), options.as_ptr()),
            ] {
                let (status, data, error) = consume_result(result);
                assert_eq!(status, 0, "{error:?}");
                let statements: Vec<String> = serde_json::from_str(&data.unwrap()).unwrap();
                assert_eq!(statements.len(), 1);
                assert_eq!(
                    statements[0]
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" "),
                    input
                );
            }
        }
    }
}

#[test]
fn test_format_sql_with_options_invalid_json() {
    let sql = c("SELECT 1");
    let dialect = c("generic");
    let options = c("{not-json");
    let (status, _, error) = consume_result(polyglot_format_with_options(
        sql.as_ptr(),
        dialect.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 6);
    assert!(error.is_some());
}

#[test]
fn test_validation_semantic_correctness_contract() {
    let dialect = c("snowflake");
    let options = c(r#"{"semantic":true}"#);
    for (sql, code) in [
        ("SELECT id, SUM(amount) FROM t", "E230"),
        ("SELECT id FROM t WHERE SUM(amount)>0", "E231"),
        ("SELECT id FROM t WHERE ROW_NUMBER() OVER()=1", "E232"),
    ] {
        let sql = c(sql);
        let (status, valid, errors_json, top_error) = consume_validation(
            polyglot_validate_with_options(sql.as_ptr(), dialect.as_ptr(), options.as_ptr()),
        );
        assert_eq!(status, 4, "{top_error:?}");
        assert_eq!(valid, 0);
        let errors: Vec<Value> = serde_json::from_str(&errors_json.unwrap()).unwrap();
        assert!(errors
            .iter()
            .any(|error| error["code"] == code && error["severity"] == "error"));
        assert_eq!(
            consume_validation(polyglot_validate(sql.as_ptr(), dialect.as_ptr())).1,
            1
        );
    }
}

#[test]
fn test_validate_valid_sql() {
    let sql = c("SELECT 1");
    let dialect = c("generic");
    let (status, valid, errors_json, top_error) =
        consume_validation(polyglot_validate(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "top_error={top_error:?}");
    assert_eq!(valid, 1);
    let errors: Vec<Value> =
        serde_json::from_str(&errors_json.expect("missing errors_json")).expect("invalid json");
    assert!(errors.is_empty());
}

#[test]
fn test_validate_invalid_sql() {
    let sql = c("SELECT FROM");
    let dialect = c("generic");
    let (status, valid, errors_json, _) =
        consume_validation(polyglot_validate(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 4);
    assert_eq!(valid, 0);
    let errors: Vec<Value> =
        serde_json::from_str(&errors_json.expect("missing errors_json")).expect("invalid json");
    assert!(!errors.is_empty());
}

#[test]
fn test_validate_with_options_strict_and_semantic() {
    let sql = c("SELECT *, FROM users");
    let dialect = c("generic");
    let options = c(r#"{"strictSyntax":true,"semantic":true}"#);
    let (status, valid, errors_json, top_error) = consume_validation(
        polyglot_validate_with_options(sql.as_ptr(), dialect.as_ptr(), options.as_ptr()),
    );
    assert_eq!(status, 4, "top_error={top_error:?}");
    assert_eq!(valid, 0);
    let errors: Vec<Value> =
        serde_json::from_str(&errors_json.expect("missing errors_json")).expect("invalid json");
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["code"], "E005");

    let sql = c("SELECT * FROM users LIMIT 10");
    let options = c(r#"{"semantic":true}"#);
    let (status, valid, errors_json, top_error) = consume_validation(
        polyglot_validate_with_options(sql.as_ptr(), dialect.as_ptr(), options.as_ptr()),
    );
    assert_eq!(status, 0, "top_error={top_error:?}");
    assert_eq!(valid, 1);
    let errors: Vec<Value> =
        serde_json::from_str(&errors_json.expect("missing errors_json")).expect("invalid json");
    assert!(errors.iter().any(|error| error["code"] == "W001"));
    assert!(errors.iter().any(|error| error["code"] == "W004"));
}

#[test]
fn test_validate_with_options_rejects_invalid_options() {
    let sql = c("SELECT 1");
    let dialect = c("generic");
    let options = c("{not-json");
    let (status, _, _, error) = consume_validation(polyglot_validate_with_options(
        sql.as_ptr(),
        dialect.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 6);
    assert!(error
        .expect("top-level error")
        .contains("Invalid validation options JSON"));

    let (status, _, _, error) = consume_validation(polyglot_validate_with_options(
        sql.as_ptr(),
        dialect.as_ptr(),
        ptr::null(),
    ));
    assert_eq!(status, 5);
    assert!(error.expect("top-level error").contains("options_json"));
}

#[test]
fn test_schema_validation_shared_behavior_and_spans() {
    let schema = c(
        r#"{"tables":[{"name":"orders","columns":[{"name":"order_id","type":"INT"},{"name":"active","type":"BOOLEAN"}]}]}"#,
    );
    let dialect = c("snowflake");
    for (sql, options, valid, code) in [
        (
            "SELECT o.order_id FROM orders o WHERE o.missing_column = TRUE",
            "{}",
            0,
            "E201",
        ),
        (
            "SELECT missing FROM orders",
            r#"{"strict":false}"#,
            1,
            "E201",
        ),
        (
            "SELECT order_id + active FROM orders",
            r#"{"check_types":true}"#,
            0,
            "E212",
        ),
        (
            "SELECT order_id + active FROM orders",
            r#"{"checkTypes":true}"#,
            0,
            "E212",
        ),
        (
            "SELECT order_id FROM orders a JOIN orders b ON a.order_id=b.order_id",
            r#"{"checkReferences":true}"#,
            0,
            "E221",
        ),
        (
            "SELECT *, FROM orders",
            r#"{"strictSyntax":true,"semantic":true}"#,
            0,
            "E005",
        ),
    ] {
        let (sql, options) = (c(sql), c(options));
        let (status, actual_valid, errors, error) =
            consume_validation(polyglot_validate_with_schema(
                sql.as_ptr(),
                schema.as_ptr(),
                dialect.as_ptr(),
                options.as_ptr(),
            ));
        assert!(error.is_none(), "{error:?}");
        assert_eq!(actual_valid, valid);
        assert_eq!(status, if valid == 1 { 0 } else { 4 });
        let errors: Vec<Value> = serde_json::from_str(&errors.unwrap()).unwrap();
        assert!(errors.iter().any(|e| e["code"] == code), "{errors:?}");
    }
    let sql = "SELECT '😀', o.\"míssing\", o.\"míssing\" FROM orders o";
    let sql_c = c(sql);
    let options = c("{}");
    let (status, _, errors, _) = consume_validation(polyglot_validate_with_schema(
        sql_c.as_ptr(),
        schema.as_ptr(),
        dialect.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 4);
    let errors: Vec<Value> = serde_json::from_str(&errors.unwrap()).unwrap();
    assert_eq!(errors.len(), 2);
    assert_ne!(errors[0]["start"], errors[1]["start"]);
    for error in errors {
        let start = error["start"].as_u64().unwrap() as usize;
        let end = error["end"].as_u64().unwrap() as usize;
        assert_eq!(
            sql.chars()
                .skip(start)
                .take(end - start)
                .collect::<String>(),
            "\"míssing\""
        );
    }
    for sql in [
        "WITH a AS (SELECT order_id AS id FROM orders), b AS (SELECT id FROM a) SELECT id FROM b",
        "SELECT o.order_id FROM orders o WHERE EXISTS (SELECT 1 FROM orders i WHERE i.order_id=o.order_id)",
    ] {
        let sql = c(sql);
        let (status, valid, errors, _) = consume_validation(polyglot_validate_with_schema(sql.as_ptr(), schema.as_ptr(), dialect.as_ptr(), options.as_ptr()));
        assert_eq!((status, valid), (0, 1), "{errors:?}");
    }
}

#[test]
fn test_schema_validation_values_sources_471() {
    let schema = c(r#"{"tables":[{"name":"orders","columns":[{"name":"total","type":"INT"}]}]}"#);
    let dialect = c("snowflake");
    let options = c("{}");
    for (sql, expected_valid) in [
        ("WITH inventory AS (SELECT column1 AS product_id FROM VALUES (1)) SELECT product_id FROM inventory", 1),
        ("SELECT inventory_rows.product_id FROM VALUES (1) AS inventory_rows(product_id)", 1),
        ("SELECT inventory_rows.missing FROM VALUES (1) AS inventory_rows(product_id)", 0),
    ] {
        let sql_arg = c(sql);
        let (status, valid, errors, error) = consume_validation(polyglot_validate_with_schema(
            sql_arg.as_ptr(), schema.as_ptr(), dialect.as_ptr(), options.as_ptr(),
        ));
        assert!(error.is_none(), "{sql}: {error:?}");
        assert_eq!(valid, expected_valid, "{sql}: {errors:?}");
        assert_eq!(status, if expected_valid == 1 { 0 } else { 4 });
    }
}

#[test]
fn test_schema_validation_lateral_sources_472() {
    let schema = c(r#"{"tables":[{"name":"orders","columns":[{"name":"total","type":"INT"}]}]}"#);
    let dialect = c("snowflake");
    let options = c("{}");
    for (sql, expected_valid) in [
        ("SELECT nested.value FROM orders AS orders_source, LATERAL (SELECT orders_source.total AS value) AS nested", 1),
        ("SELECT nested.value FROM LATERAL (SELECT orders_source.total AS value) AS nested, orders AS orders_source", 0),
    ] {
        let sql_arg = c(sql);
        let (status, valid, errors, error) = consume_validation(polyglot_validate_with_schema(
            sql_arg.as_ptr(), schema.as_ptr(), dialect.as_ptr(), options.as_ptr(),
        ));
        assert!(error.is_none(), "{sql}: {error:?}");
        assert_eq!(valid, expected_valid, "{sql}: {errors:?}");
        assert_eq!(status, if expected_valid == 1 { 0 } else { 4 });
    }
}

#[test]
fn test_analyze_query_non_recursive_cte_types_473() {
    let sql = c("WITH orders AS (SELECT CAST(1 AS INT) AS id UNION ALL SELECT id FROM orders) SELECT id FROM orders");
    let options = c(
        r#"{"dialect":"duckdb","schema":{"tables":[{"name":"orders","columns":[{"name":"id","type":"BIGINT"}]}]}}"#,
    );
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "{error:?}");
    let analysis: Value = serde_json::from_str(&data.unwrap()).unwrap();
    assert_eq!(analysis["projections"][0]["typeHint"], "BIGINT");
}

#[test]
fn test_schema_validation_insert_select_474() {
    let schema = c(
        r#"{"tables":[{"name":"orders","columns":[{"name":"order_id","type":"INT"}]},{"name":"order_archive","columns":[{"name":"order_id","type":"INT"}]}]}"#,
    );
    let dialect = c("postgres");
    let options = c("{}");
    for sql in [
        "SELECT missing FROM orders",
        "INSERT INTO order_archive (order_id) SELECT missing FROM orders",
    ] {
        let sql_arg = c(sql);
        let (status, valid, errors, error) = consume_validation(polyglot_validate_with_schema(
            sql_arg.as_ptr(),
            schema.as_ptr(),
            dialect.as_ptr(),
            options.as_ptr(),
        ));
        assert!(error.is_none(), "{sql}: {error:?}");
        assert_eq!((status, valid), (4, 0), "{sql}: {errors:?}");
        let errors: Vec<Value> = serde_json::from_str(&errors.unwrap()).unwrap();
        assert_eq!(errors.len(), 1, "{sql}: {errors:?}");
        assert_eq!(errors[0]["code"], "E201");
        assert_eq!(
            errors[0]["message"],
            "Unknown column 'missing' in table 'orders'"
        );
    }
}

#[test]
fn test_schema_validation_invalid_ffi_arguments() {
    let args = [c("SELECT 1"), c(r#"{"tables":[]}"#), c("generic"), c("{}")];
    let names = ["sql", "schema_json", "dialect", "options_json"];
    let invalid_utf8 = CString::new(vec![0xff]).unwrap();
    for index in 0..args.len() {
        for invalid in [ptr::null(), invalid_utf8.as_ptr()] {
            let mut pointers = args.each_ref().map(|arg| arg.as_ptr());
            pointers[index] = invalid;
            let (status, valid, _, error) = consume_validation(polyglot_validate_with_schema(
                pointers[0],
                pointers[1],
                pointers[2],
                pointers[3],
            ));
            assert_eq!((status, valid), (5, 0));
            assert!(error.unwrap().contains(names[index]));
        }
    }
    for (schema, dialect, options, expected_status) in [
        ("{}", "generic", "{}", 6),
        (r#"{"tables":[]}"#, "bad_dialect", "{}", 5),
        (r#"{"tables":[]}"#, "generic", "{bad", 6),
        (r#"{"tables":[]}"#, "generic", r#"{"checkType":true}"#, 6),
        (
            r#"{"tables":[]}"#,
            "generic",
            r#"{"check_types":"true"}"#,
            6,
        ),
    ] {
        let (schema, dialect, options) = (c(schema), c(dialect), c(options));
        let (status, valid, _, error) = consume_validation(polyglot_validate_with_schema(
            args[0].as_ptr(),
            schema.as_ptr(),
            dialect.as_ptr(),
            options.as_ptr(),
        ));
        assert_eq!((status, valid), (expected_status, 0));
        assert!(error.is_some());
    }
}

#[test]
fn test_optimize_sql() {
    let sql = c("SELECT a FROM t WHERE NOT (NOT (b = 1))");
    let dialect = c("generic");
    let (status, data, error) = consume_result(polyglot_optimize(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let statements: Vec<String> =
        serde_json::from_str(&data.expect("missing optimize output")).expect("invalid json");
    assert_eq!(statements.len(), 1);
    assert!(statements[0].to_uppercase().contains("SELECT"));
}

#[test]
fn test_lineage_happy_path() {
    let column = c("total");
    let sql = c("SELECT o.total FROM orders o");
    let dialect = c("generic");
    let (status, data, error) = consume_result(polyglot_lineage(
        column.as_ptr(),
        sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");
    assert!(node.is_object());
}

#[test]
fn test_lineage_schema_less_cte_star_passthrough() {
    let column = c("s");
    let sql = c("WITH c AS (SELECT * FROM t) SELECT SUM(c.x) AS s FROM c GROUP BY 1");
    let dialect = c("generic");
    let (status, data, error) = consume_result(polyglot_lineage(
        column.as_ptr(),
        sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");

    let mut names = Vec::new();
    collect_lineage_names(&node, &mut names);
    assert!(
        names.iter().any(|name| name == "t.x"),
        "expected t.x in lineage names, got {names:?}"
    );
}

#[test]
fn test_lineage_at_traces_set_operation_by_zero_based_ordinal() {
    let sql = c("SELECT a, b FROM t1 UNION ALL SELECT x, y FROM t2");
    let dialect = c("generic");
    let (status, data, error) =
        consume_result(polyglot_lineage_at(1, sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");

    let mut names = Vec::new();
    collect_lineage_names(&node, &mut names);
    assert!(names.iter().any(|name| name == "t1.b"));
    assert!(names.iter().any(|name| name == "t2.y"));
    assert_eq!(node["downstream"][0]["set_branch"]["operator"], "union");
    assert_eq!(node["downstream"][0]["set_branch"]["ordinal"], 0);
    assert_eq!(node["downstream"][0]["set_branch"]["all"], true);
    assert_eq!(node["downstream"][1]["set_branch"]["operator"], "union");
    assert_eq!(node["downstream"][1]["set_branch"]["ordinal"], 1);
}

#[test]
fn test_lineage_at_returns_stable_not_found_status() {
    let sql = c("SELECT a FROM t");
    let dialect = c("generic");
    let (status, data, error) =
        consume_result(polyglot_lineage_at(2, sql.as_ptr(), dialect.as_ptr()));

    assert_eq!(status, 7);
    assert!(data.is_none());
    assert!(error.expect("missing error").contains("not found"));
}

#[test]
fn test_lineage_resolution_statuses_distinguish_indeterminate_and_ambiguous() {
    let dialect = c("generic");
    let wildcard_sql = c("SELECT *, tail FROM t");
    let (status, _, error) = consume_result(polyglot_lineage_at(
        1,
        wildcard_sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 8);
    assert!(error.expect("missing error").contains("indeterminate"));

    let column = c("dup");
    let duplicate_sql = c("SELECT a AS dup, b AS dup FROM t");
    let (status, _, error) = consume_result(polyglot_lineage(
        column.as_ptr(),
        duplicate_sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 9);
    assert!(error.expect("missing error").contains("ambiguous"));
}

#[test]
fn test_output_columns_preserves_unnamed_slots_and_wildcards() {
    let sql = c("SELECT 1, t.*, b FROM t");
    let dialect = c("generic");
    let (status, data, error) =
        consume_result(polyglot_output_columns(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let output: Value =
        serde_json::from_str(&data.expect("missing output columns")).expect("invalid json");

    assert_eq!(output["ordinalComplete"], false);
    assert_eq!(output["columns"][0]["kind"], "unnamed");
    assert_eq!(output["columns"][1]["kind"], "wildcard");
    assert_eq!(output["columns"][1]["startOrdinal"], 1);
    assert!(output["columns"][2]["ordinal"].is_null());
}

#[test]
fn test_bigquery_name_aligned_outputs_cross_ffi_boundary() {
    let sql = c(
        "SELECT a, b FROM left_table FULL OUTER UNION ALL BY NAME ON (c, a) SELECT b, c FROM right_table",
    );
    let dialect = c("bigquery");

    let (status, data, error) =
        consume_result(polyglot_output_columns(sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let output: Value =
        serde_json::from_str(&data.expect("missing output columns")).expect("invalid json");
    assert_eq!(output["columns"][0]["name"], "c");
    assert_eq!(output["columns"][1]["name"], "a");
    assert_eq!(output["ordinalComplete"], true);

    let (status, data, error) =
        consume_result(polyglot_lineage_at(0, sql.as_ptr(), dialect.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");
    let mut names = Vec::new();
    collect_lineage_names(&node, &mut names);
    assert!(names.iter().any(|name| name == "right_table.c"));
    assert!(!names.iter().any(|name| name == "left_table.a"));
}

#[test]
fn test_schema_aware_ordinal_and_output_functions_are_exported() {
    let sql = c("SELECT * FROM t");
    let schema = c(
        r#"{"tables":[{"name":"t","columns":[{"name":"a","type":"INT"},{"name":"b","type":"INT"}]}]}"#,
    );
    let dialect = c("generic");

    let (status, data, error) = consume_result(polyglot_lineage_at_with_schema(
        1,
        sql.as_ptr(),
        schema.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");
    let mut names = Vec::new();
    collect_lineage_names(&node, &mut names);
    assert!(names.iter().any(|name| name == "t.b"));

    let (status, data, error) = consume_result(polyglot_output_columns_with_schema(
        sql.as_ptr(),
        schema.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let output: Value =
        serde_json::from_str(&data.expect("missing output columns")).expect("invalid json");
    assert_eq!(output["columns"].as_array().map(Vec::len), Some(2));
    assert_eq!(output["ordinalComplete"], true);
}

#[test]
fn test_lineage_nested_set_operation_inside_derived_table() {
    let column = c("v");
    let sql = c(
        "SELECT v FROM ((SELECT v FROM t1 UNION ALL SELECT v FROM t2) UNION ALL SELECT v FROM t3) u",
    );
    let dialect = c("duckdb");
    let (status, data, error) = consume_result(polyglot_lineage(
        column.as_ptr(),
        sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");

    let mut names = Vec::new();
    collect_lineage_names(&node, &mut names);
    assert!(
        names.iter().any(|name| name == "t1.v")
            && names.iter().any(|name| name == "t2.v")
            && names.iter().any(|name| name == "t3.v"),
        "expected set operation source columns in lineage names, got {names:?}"
    );
}

#[test]
fn test_lineage_recursive_cte_terminates() {
    let column = c("n");
    let sql = c(
        "WITH RECURSIVE nums AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM nums WHERE n < 5) SELECT n FROM nums",
    );
    let dialect = c("duckdb");
    let (status, data, error) = consume_result(polyglot_lineage(
        column.as_ptr(),
        sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");

    let mut names = Vec::new();
    collect_lineage_names(&node, &mut names);
    assert!(
        names.len() <= 12,
        "recursive CTE lineage should not unroll repeatedly, got {names:?}"
    );
    assert!(
        node.to_string().contains("\"source_kind\":\"cte\""),
        "expected a CTE source in recursive lineage: {node}"
    );
}

#[test]
fn test_lineage_bigquery_unnest_virtual_source_metadata() {
    let column = c("week_start");
    let sql = c(
        "SELECT date_val AS week_start FROM UNNEST(GENERATE_DATE_ARRAY('2024-01-01', '2024-12-31', INTERVAL 1 WEEK)) AS date_val",
    );
    let dialect = c("bigquery");
    let (status, data, error) = consume_result(polyglot_lineage(
        column.as_ptr(),
        sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");
    let child = &node["downstream"][0];
    assert_eq!(child["name"], "_0.date_val");
    assert_eq!(child["source_name"], "_0");
    assert_eq!(child["source_kind"], "virtual");
    assert_eq!(child["source_alias"], "date_val");
}

#[test]
fn test_source_tables() {
    let column = c("total");
    let sql = c("SELECT o.total FROM orders o");
    let dialect = c("generic");
    let (status, data, error) = consume_result(polyglot_source_tables(
        column.as_ptr(),
        sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let tables: Vec<String> =
        serde_json::from_str(&data.expect("missing source tables")).expect("invalid json");
    assert!(tables.iter().any(|t| t.eq_ignore_ascii_case("orders")));
}

#[test]
fn test_source_tables_postgres_prepare_body() {
    let column = c("id");
    let sql = c("PREPARE leak AS SELECT id FROM sensitive_table WHERE id = $1");
    let dialect = c("postgres");
    let (status, data, error) = consume_result(polyglot_source_tables(
        column.as_ptr(),
        sql.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let tables: Vec<String> =
        serde_json::from_str(&data.expect("missing source tables")).expect("invalid json");
    assert!(
        tables
            .iter()
            .any(|table| table.eq_ignore_ascii_case("sensitive_table")),
        "tables={tables:?}"
    );
}

#[test]
fn test_analyze_query_set_operation_output_types_454() {
    for operator in ["UNION ALL", "UNION ALL BY NAME", "INTERSECT", "EXCEPT"] {
        let sql = c(&format!("SELECT CAST(amount AS INTEGER) AS amount FROM orders {operator} SELECT CAST(amount AS FLOAT) AS amount FROM orders"));
        let options = c(
            r#"{"dialect":"snowflake","schema":{"tables":[{"name":"orders","columns":[{"name":"amount","type":"VARCHAR"}]}]}}"#,
        );
        let (status, data, error) =
            consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
        assert_eq!(status, 0, "{error:?}");
        let analysis: Value = serde_json::from_str(&data.unwrap()).unwrap();
        assert_eq!(analysis["projections"][0]["typeHint"], "FLOAT");
        assert!(analysis["projections"][0]["castType"].is_null());
        assert_eq!(
            analysis["setOperations"][0]["branches"][0]["projections"][0]["castType"],
            "INT"
        );
        assert_eq!(
            analysis["setOperations"][0]["branches"][1]["projections"][0]["castType"],
            "FLOAT"
        );
    }
}

#[test]
fn test_analyze_query_cte_cast_type() {
    let sql = c("WITH transformed AS (SELECT CAST(amount AS INTEGER) AS amount FROM raw_orders), final AS (SELECT amount FROM transformed) SELECT amount FROM final");
    for options in [
        r#"{"dialect":"snowflake"}"#,
        r#"{"dialect":"snowflake","schema":{"tables":[{"name":"raw_orders","columns":[{"name":"amount","type":"VARCHAR"}]}]}}"#,
    ] {
        let options = c(options);
        let (status, data, error) =
            consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
        assert_eq!(status, 0, "{error:?}");
        let analysis: Value = serde_json::from_str(&data.unwrap()).unwrap();
        let projection = &analysis["projections"][0];
        assert_eq!(projection["typeHint"], "INT");
        assert_eq!(projection["transformKind"], "direct");
        assert!(projection["castType"].is_null());
    }
}

#[test]
fn test_analyze_query_happy_path() {
    let sql = c("SELECT o.id, SUM(o.amount) AS amount_sum FROM orders AS o GROUP BY o.id");
    let options = c(r#"{
            "dialect":"generic",
            "schema":{
                "tables":[
                    {
                        "name":"orders",
                        "columns":[
                            {"name":"id","type":"INT","nullable":false},
                            {"name":"amount","type":"DECIMAL(10,2)","nullable":true}
                        ]
                    }
                ]
            }
        }"#);
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let analysis: Value =
        serde_json::from_str(&data.expect("missing analyze_query payload")).expect("invalid json");
    assert_eq!(analysis["shape"], "select");
    assert_eq!(analysis["baseTables"][0]["name"], "orders");
    assert_eq!(analysis["baseTables"][0]["alias"], "o");
    assert!(analysis["baseTables"][0]["catalog"].is_null());
    assert!(analysis["baseTables"][0]["schema"].is_null());
    assert_eq!(analysis["baseTables"][0]["table"], "orders");
    assert_eq!(analysis["projections"][0]["upstream"][0]["table"], "orders");
    assert_eq!(
        analysis["projections"][0]["upstream"][0]["sourceAlias"],
        "o"
    );
    assert_eq!(analysis["projections"][1]["transformKind"], "aggregation");
    assert_eq!(analysis["projections"][1]["typeHint"], "DECIMAL(10, 2)");
    assert_eq!(analysis["projections"][0]["nullability"], "non_null");
    assert_eq!(analysis["columnUses"][0]["context"], "group");
    assert_eq!(analysis["columnUses"][0]["references"][0]["column"], "id");
}

#[test]
fn test_analyze_query_column_uses_and_original_spans() {
    let text = "SELECT '😀', o.id FROM orders o WHERE o.amount > 0 OR o.amount < -1";
    let sql = c(text);
    let options = c(r#"{"dialect":"duckdb"}"#);
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "{error:?}");
    let analysis: Value = serde_json::from_str(&data.unwrap()).unwrap();
    let fact = &analysis["columnUses"][0];
    assert_eq!(fact["context"], "filter");
    assert_eq!(fact["scopePath"], "root");
    let references = fact["references"].as_array().unwrap();
    assert_eq!(references.len(), 2);
    assert_ne!(references[0]["span"], references[1]["span"]);
    for reference in references {
        assert_eq!(reference["sourceName"], "orders");
        assert_eq!(reference["confidence"], "resolved");
        let start = reference["span"]["start"].as_u64().unwrap() as usize;
        let end = reference["span"]["end"].as_u64().unwrap() as usize;
        assert_eq!(
            text.chars()
                .skip(start)
                .take(end - start)
                .collect::<String>(),
            "o.amount"
        );
    }
}

#[test]
fn test_analyze_query_cte_facts_and_star_projections() {
    let sql = c("WITH base AS (SELECT id, amount FROM orders) SELECT * FROM base");
    let options = c(r#"{
            "dialect":"generic",
            "schema":{
                "tables":[
                    {
                        "name":"orders",
                        "columns":[
                            {"name":"id","type":"INT","nullable":false},
                            {"name":"amount","type":"DECIMAL(10,2)","nullable":true}
                        ]
                    }
                ]
            }
        }"#);
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let analysis: Value =
        serde_json::from_str(&data.expect("missing analyze_query payload")).expect("invalid json");

    assert_eq!(analysis["cteFacts"][0]["name"], "base");
    assert_eq!(
        analysis["cteFacts"][0]["bodySql"],
        "SELECT id, amount FROM orders"
    );
    assert_eq!(analysis["cteFacts"][0]["outputColumns"][0], "id");
    assert_eq!(analysis["cteFacts"][0]["outputColumns"][1], "amount");
    assert_eq!(analysis["starProjections"][0]["index"], 0);
    assert_eq!(analysis["starProjections"][0]["expandedColumns"][0], "id");
    assert_eq!(
        analysis["starProjections"][0]["expandedColumns"][1],
        "amount"
    );
}

#[test]
fn test_analyze_query_pivot_alias_columns() {
    let sql = c(
        "SELECT region2, p1 FROM (SELECT region, q, amt FROM sales) PIVOT(SUM(amt) FOR q IN ('Q1')) AS p(region2, p1)",
    );
    let options = c(r#"{"dialect":"duckdb"}"#);
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let analysis: Value =
        serde_json::from_str(&data.expect("missing analyze_query payload")).expect("invalid json");

    let projections = analysis["projections"]
        .as_array()
        .expect("projections array");
    let region = projections
        .iter()
        .find(|projection| projection["name"] == "region2")
        .expect("region2 projection");
    assert!(region["upstream"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reference| { reference["table"] == "sales" && reference["column"] == "region" }));

    let pivot_value = projections
        .iter()
        .find(|projection| projection["name"] == "p1")
        .expect("p1 projection");
    assert!(pivot_value["upstream"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reference| reference["table"] == "sales" && reference["column"] == "amt"));
}

#[test]
fn test_analyze_query_pivot_over_cte_470() {
    let options = c(r#"{"dialect":"snowflake"}"#);
    for values in ["'books', 'games'", "ANY ORDER BY category"] {
        for projection in ["*", "customer_id"] {
            let sql = c(&format!(
                "WITH pivot_input AS (SELECT customer_id, category, amount FROM staged_orders) SELECT {projection} FROM pivot_input PIVOT(MAX(amount) FOR category IN ({values}))"
            ));
            let (status, data, error) =
                consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
            assert_eq!(status, 0, "{values}/{projection}: {error:?}");
            let analysis: Value = serde_json::from_str(&data.unwrap()).unwrap();
            assert!(!analysis["projections"].as_array().unwrap().is_empty());
            if projection == "customer_id" {
                assert!(analysis["projections"][0]["upstream"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|reference| reference["table"] == "staged_orders"
                        && reference["column"] == "CUSTOMER_ID"));
            }
        }
    }
}

#[test]
fn test_analyze_query_nested_set_and_unnest_with_schema() {
    let sql = c(
        "SELECT v FROM ((SELECT v FROM t1 UNION ALL SELECT v FROM t2) UNION ALL SELECT v FROM t3) u",
    );
    let options = c(
        r#"{"dialect":"duckdb","schema":{"tables":[{"name":"t1","columns":[{"name":"v","type":"INT"}]},{"name":"t2","columns":[{"name":"v","type":"INT"}]},{"name":"t3","columns":[{"name":"v","type":"INT"}]}]}}"#,
    );
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let analysis: Value =
        serde_json::from_str(&data.expect("missing analyze_query payload")).expect("invalid json");
    let upstream = analysis["projections"][0]["upstream"]
        .as_array()
        .expect("upstream array");
    assert!(upstream
        .iter()
        .any(|reference| reference["table"] == "t1" && reference["column"] == "v"));
    assert!(upstream
        .iter()
        .any(|reference| reference["table"] == "t2" && reference["column"] == "v"));
    assert!(upstream
        .iter()
        .any(|reference| reference["table"] == "t3" && reference["column"] == "v"));

    let sql = c("SELECT i FROM t, UNNEST(t.arr) AS i");
    let options = c(
        r#"{"dialect":"duckdb","schema":{"tables":[{"name":"t","columns":[{"name":"arr","type":"INT"}]}]}}"#,
    );
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let analysis: Value =
        serde_json::from_str(&data.expect("missing analyze_query payload")).expect("invalid json");
    let upstream = analysis["projections"][0]["upstream"]
        .as_array()
        .expect("upstream array");
    assert!(upstream
        .iter()
        .any(|reference| reference["table"] == "t" && reference["column"] == "arr"));
}

#[test]
fn test_analyze_query_tolerates_partial_schema() {
    let sql = c("SELECT order_id, amount FROM t");
    let options = c(
        r#"{"dialect":"duckdb","schema":{"tables":[{"name":"t","columns":[{"name":"amount","type":"INT"}]}]}}"#,
    );
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 0, "error={error:?}");
    let analysis: Value =
        serde_json::from_str(&data.expect("missing analyze_query payload")).expect("invalid json");
    let projections = analysis["projections"]
        .as_array()
        .expect("projections array");
    assert_eq!(projections.len(), 2);
    assert!(projections[0]["upstream"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reference| {
            reference["column"] == "order_id"
                && reference["table"] == "t"
                && reference["confidence"] == "unknown"
        }));
    assert!(projections[1]["upstream"]
        .as_array()
        .unwrap()
        .iter()
        .any(|reference| reference["column"] == "amount" && reference["table"] == "t"));
}

#[test]
fn test_analyze_query_invalid_options_json() {
    let sql = c("SELECT 1");
    let options = c("{not json}");
    let (status, data, error) =
        consume_result(polyglot_analyze_query(sql.as_ptr(), options.as_ptr()));
    assert_eq!(status, 6);
    assert!(data.is_none());
    assert!(error
        .expect("missing error")
        .contains("Invalid analyze_query options JSON"));
}

#[test]
fn test_lineage_with_schema_resolves_ambiguous_column() {
    let column = c("id");
    let sql = c("SELECT id FROM users u JOIN orders o ON u.id = o.user_id");
    let dialect = c("generic");
    let schema = c(r#"{
            "tables": [
                {
                    "name": "users",
                    "columns": [{"name": "id", "type": "INT"}, {"name": "name", "type": "TEXT"}]
                },
                {
                    "name": "orders",
                    "columns": [{"name": "order_id", "type": "INT"}, {"name": "user_id", "type": "INT"}]
                }
            ]
        }"#);
    let (status, data, error) = consume_result(polyglot_lineage_with_schema(
        column.as_ptr(),
        sql.as_ptr(),
        schema.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");
    let payload = node.to_string();
    assert!(
        payload.contains("u.id"),
        "expected qualified lineage edge u.id, got: {}",
        payload
    );
}

#[test]
fn test_lineage_with_schema_tolerates_partial_schema() {
    let column = c("amount");
    let sql = c("SELECT order_id, amount FROM t");
    let dialect = c("duckdb");
    let schema = c(r#"{
            "tables": [
                {
                    "name": "t",
                    "columns": [{"name": "amount", "type": "INT"}]
                }
            ]
        }"#);
    let (status, data, error) = consume_result(polyglot_lineage_with_schema(
        column.as_ptr(),
        sql.as_ptr(),
        schema.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let node: Value = serde_json::from_str(&data.expect("missing lineage")).expect("invalid json");
    let payload = node.to_string();
    assert!(
        payload.contains("t.amount"),
        "expected qualified lineage edge t.amount, got: {}",
        payload
    );
}

#[test]
fn test_openlineage_column_lineage() {
    let sql = c("SELECT a FROM input_table");
    let options = c(r#"{
            "dialect":"generic",
            "producer":"https://github.com/tobilg/polyglot",
            "datasetNamespace":"warehouse",
            "outputDataset":{"namespace":"warehouse","name":"output_table"}
        }"#);

    let (status, data, error) = consume_result(polyglot_openlineage_column_lineage(
        sql.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let payload: Value =
        serde_json::from_str(&data.expect("missing openlineage payload")).expect("invalid json");
    assert!(payload["facet"]["fields"]["a"]["inputFields"].is_array());
    assert!(payload["inputs"].is_array());
    assert!(payload["outputs"].is_array());
}

#[test]
fn test_openlineage_job_event() {
    let sql = c("SELECT a FROM input_table");
    let options = c(r#"{
            "dialect":"generic",
            "producer":"https://github.com/tobilg/polyglot",
            "datasetNamespace":"warehouse",
            "outputDataset":{"namespace":"warehouse","name":"output_table"},
            "jobNamespace":"jobs",
            "jobName":"daily_sql",
            "eventTime":"2026-05-21T00:00:00Z"
        }"#);

    let (status, data, error) = consume_result(polyglot_openlineage_job_event(
        sql.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let payload: Value =
        serde_json::from_str(&data.expect("missing openlineage event")).expect("invalid json");
    assert_eq!(payload["event"]["job"]["name"], "daily_sql");
    assert!(payload["event"]["outputs"].is_array());
}

#[test]
fn test_openlineage_run_event() {
    let sql = c("SELECT a FROM input_table");
    let options = c(r#"{
            "dialect":"generic",
            "producer":"https://github.com/tobilg/polyglot",
            "datasetNamespace":"warehouse",
            "outputDataset":{"namespace":"warehouse","name":"output_table"},
            "jobNamespace":"jobs",
            "jobName":"daily_sql",
            "eventTime":"2026-05-21T00:00:00Z",
            "runId":"run-1",
            "eventType":"COMPLETE"
        }"#);

    let (status, data, error) = consume_result(polyglot_openlineage_run_event(
        sql.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let payload: Value =
        serde_json::from_str(&data.expect("missing openlineage run event")).expect("invalid json");
    assert_eq!(payload["event"]["eventType"], "COMPLETE");
    assert_eq!(payload["event"]["run"]["runId"], "run-1");
}

#[test]
fn test_openlineage_invalid_options_json() {
    let sql = c("SELECT 1");
    let options = c("{not-json");

    let (status, data, error) = consume_result(polyglot_openlineage_column_lineage(
        sql.as_ptr(),
        options.as_ptr(),
    ));
    assert_eq!(status, 6);
    assert!(data.is_none());
    assert!(error
        .unwrap_or_default()
        .contains("Invalid OpenLineage options JSON"));
}

#[test]
fn test_diff_with_changes() {
    let sql1 = c("SELECT a FROM t");
    let sql2 = c("SELECT b FROM t");
    let dialect = c("generic");
    let (status, data, error) = consume_result(polyglot_diff(
        sql1.as_ptr(),
        sql2.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let edits: Vec<Value> =
        serde_json::from_str(&data.expect("missing diff")).expect("invalid json");
    assert!(!edits.is_empty());
}

#[test]
fn test_diff_identical_sql() {
    let sql1 = c("SELECT a FROM t");
    let sql2 = c("SELECT a FROM t");
    let dialect = c("generic");
    let (status, data, error) = consume_result(polyglot_diff(
        sql1.as_ptr(),
        sql2.as_ptr(),
        dialect.as_ptr(),
    ));
    assert_eq!(status, 0, "error={error:?}");
    let edits: Vec<Value> =
        serde_json::from_str(&data.expect("missing diff")).expect("invalid json");
    assert!(edits.is_empty());
}

#[test]
fn test_dialect_list_and_count() {
    let list_ptr = polyglot_dialect_list();
    assert!(!list_ptr.is_null());
    let json = unsafe { CStr::from_ptr(list_ptr).to_string_lossy().into_owned() };
    polyglot_free_string(list_ptr);

    let list: Vec<String> = serde_json::from_str(&json).expect("invalid dialect list json");
    let count = polyglot_dialect_count();
    assert_eq!(list.len() as i32, count);
    assert_eq!(count, 36);
    let unique: BTreeSet<&str> = list.iter().map(String::as_str).collect();
    assert_eq!(unique.len(), list.len());
    assert!(list.iter().any(|d| d == "generic"));
}

#[test]
fn test_version_non_empty() {
    let ptr = polyglot_version();
    assert!(!ptr.is_null());
    let version = unsafe { CStr::from_ptr(ptr).to_string_lossy().into_owned() };
    assert!(!version.trim().is_empty());
}

#[test]
fn test_memory_free_functions_null_safe() {
    polyglot_free_string(ptr::null_mut());

    let result = PolyglotResult {
        data: ptr::null_mut(),
        error: ptr::null_mut(),
        status: 0,
    };
    polyglot_free_result(result);

    let validation = PolyglotValidationResult {
        valid: 0,
        errors_json: ptr::null_mut(),
        error: ptr::null_mut(),
        status: 0,
    };
    polyglot_free_validation_result(validation);
}

#[test]
fn test_public_api_matches_capability_contract() {
    let Ok(path) = std::env::var("POLYGLOT_API_CONTRACT") else {
        return;
    };
    let contract: Value =
        serde_json::from_str(&std::fs::read_to_string(path).expect("read API capability contract"))
            .expect("parse API capability contract");

    macro_rules! exported_symbols {
        ($($capability:literal => { $($symbol:ident),+ $(,)? }),+ $(,)?) => {{
            let mut capabilities = BTreeMap::new();
            $(
                $(let _ = $symbol;)+
                capabilities.insert(
                    $capability,
                    BTreeSet::from([$(stringify!($symbol)),+]),
                );
            )+
            capabilities
        }};
    }

    let actual = exported_symbols! {
        "version" => { polyglot_version },
        "dialects" => { polyglot_dialect_list, polyglot_dialect_count },
        "transpile" => { polyglot_transpile, polyglot_transpile_with_options },
        "parse" => { polyglot_parse, polyglot_parse_one, polyglot_parse_with_options, polyglot_parse_one_with_options },
        "data_types" => { polyglot_parse_data_type, polyglot_parse_data_type_with_options, polyglot_generate_data_type },
        "generate" => { polyglot_generate },
        "format" => { polyglot_format, polyglot_format_with_options },
        "validate" => { polyglot_validate, polyglot_validate_with_options },
        "validate_schema" => { polyglot_validate_with_schema },
        "optimize" => { polyglot_optimize },
        "tokenize" => { polyglot_tokenize },
        "annotate_types" => { polyglot_annotate_types },
        "diff" => { polyglot_diff },
        "ast_transforms" => {
            polyglot_qualify_tables,
            polyglot_rename_tables_with_options,
            polyglot_set_limit,
            polyglot_set_offset,
            polyglot_set_order_by
        },
        "lineage" => {
            polyglot_lineage,
            polyglot_lineage_at,
            polyglot_lineage_at_with_schema,
            polyglot_lineage_with_schema,
            polyglot_output_columns,
            polyglot_output_columns_with_schema,
            polyglot_source_tables
        },
        "openlineage" => {
            polyglot_openlineage_column_lineage,
            polyglot_openlineage_job_event,
            polyglot_openlineage_run_event
        },
        "analyze_query" => { polyglot_analyze_query },
        "builders" => { polyglot_build },
    };

    let mut declared_available = BTreeSet::new();
    for capability in contract["capabilities"]
        .as_array()
        .expect("capabilities must be an array")
    {
        let id = capability["id"].as_str().expect("capability id");
        let entry = &capability["layers"]["ffi"];
        let status = entry["status"].as_str().expect("capability status");
        if status != "supported" {
            assert!(entry["notes"].as_str().is_some_and(|note| !note.is_empty()));
        }
        if status == "unavailable" {
            assert!(!actual.contains_key(id));
            continue;
        }

        declared_available.insert(id);
        let expected = entry["symbols"]
            .as_array()
            .expect("symbols must be an array")
            .iter()
            .map(|symbol| symbol.as_str().expect("symbol must be a string"))
            .collect::<BTreeSet<_>>();
        assert_eq!(actual.get(id), Some(&expected), "capability {id}");
    }
    assert_eq!(
        actual.keys().copied().collect::<BTreeSet<_>>(),
        declared_available
    );
}

#[test]
fn test_hana_round_trip_and_unsupported_conversion() {
    let sql = c("SELECT * FROM t FOR JSON ('arraywrap' = 'NO')");
    let hana = c("hana");
    let duckdb = c("duckdb");
    let (status, output, error) = consume_result(polyglot_transpile(
        sql.as_ptr(),
        hana.as_ptr(),
        hana.as_ptr(),
    ));
    assert_eq!(status, 0, "{error:?}");
    assert!(output.unwrap().contains("FOR JSON"));
    let (status, _, error) = consume_result(polyglot_transpile(
        sql.as_ptr(),
        hana.as_ptr(),
        duckdb.as_ptr(),
    ));
    assert_ne!(status, 0);
    assert!(error.unwrap().contains("HANA"));
}
