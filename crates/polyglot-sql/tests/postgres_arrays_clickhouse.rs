use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn array_functions_keep_element_order_and_nulls() {
    assert_eq!(
        pg("SELECT array_append(ARRAY[1], NULL), array_prepend(2, ARRAY[3])"),
        "SELECT arrayPushBack([1], NULL), arrayPushFront([3], 2)"
    );
    assert_eq!(
        pg("SELECT array_position(ARRAY[1,NULL], NULL)"),
        "SELECT array_position([1, NULL], NULL)"
    );
    assert_eq!(
        pg("SELECT array_cat(NULL, ARRAY[2]), array_append(NULL, 3)"),
        "SELECT [2], [3]"
    );
    assert_eq!(
        pg("SELECT array_cat(ARRAY[1,2],ARRAY[[3,4]])"),
        "SELECT arrayPushFront([[3, 4]], [1, 2])"
    );
}

#[test]
fn overloaded_concat_only_dispatches_known_operands() {
    assert_eq!(
        pg("SELECT ARRAY[1,2] || 3, 1 || ARRAY[2], ARRAY[1] || ARRAY[2]"),
        "SELECT arrayPushBack([1, 2], 3), arrayPushFront([2], 1), arrayConcat([1], [2])"
    );
    assert_eq!(pg("SELECT x || y, 'a' || 'b'"), "SELECT x || y, 'a' || 'b'");
}

#[test]
fn simple_array_input_uses_native_constructor_before_conversion() {
    assert_eq!(
        pg("SELECT '{ 1, NULL, 2 }'::int[]"),
        "SELECT CAST(['1', NULL, '2'] AS Array(Nullable(Int32)))"
    );
    assert!(pg("SELECT '{ }'::text[]").contains("CAST([] AS Array("));
    assert_eq!(
        pg(r#"SELECT '{"a,b",c}'::text[]"#),
        "SELECT CAST(['a,b', 'c'] AS Array(Nullable(String)))"
    );
}

#[test]
fn any_and_all_fold_three_valued_comparisons() {
    assert_eq!(pg("SELECT 1 = ANY(ARRAY[2,NULL])"), "SELECT arrayFold((_acc, _item) -> _acc OR 1 = _item, arrayFlatten([2, NULL]), toNullable(toUInt8(0)))");
    assert_eq!(pg("SELECT a < ALL(ARRAY[3,4])"), "SELECT arrayFold((_acc, _item) -> _acc AND a < _item, arrayFlatten([3, 4]), toNullable(toUInt8(1)))");
    assert_eq!(pg("SELECT 1 = ANY(NULL::int[])"), "SELECT NULL");
    for sql in [
        "SELECT 1 = ANY(SELECT x FROM t)",
        "SELECT _item = ANY(ARRAY[1,2])",
    ] {
        assert!(!pg(sql).contains("arrayFold"));
    }
}

#[test]
fn nested_arrays_and_null_safe_search() {
    assert_eq!(
        pg("SELECT array_append(array_append(ARRAY[1],2),3)"),
        "SELECT arrayPushBack(arrayPushBack([1], 2), 3)"
    );
    assert_eq!(
        pg("SELECT array_positions(a, NULL)"),
        "SELECT arrayFilter((_pos, _item) -> isNotDistinctFrom(_item, NULL), arrayEnumerate(a), a)"
    );
    assert_eq!(
        pg("SELECT array_replace(a, 2, NULL)"),
        "SELECT arrayMap(_item -> if(isNotDistinctFrom(_item, 2), NULL, _item), a)"
    );
    assert!(!pg("SELECT array_replace(a, _item, 3)").contains("arrayMap"));
    assert_eq!(
        pg("SELECT array_length(a, 1)"),
        "SELECT nullIf(length(a), 0)"
    );
}

#[test]
fn nested_array_input_preserves_shape_and_quoted_nulls() {
    assert_eq!(
        pg(r#"SELECT '{{"NULL",NULL},{" a,b ",""}}'::text[]"#),
        "SELECT CAST([['NULL', NULL], [' a,b ', '']] AS Array(Array(Nullable(String))))"
    );
    for input in [
        "{{1,2},{3}}",
        "{{1},2}",
        "[0:1]={1,2}",
        "{a,}",
        "{{{{{{{1}}}}}}}",
        "{\"broken}",
        "{1}more",
    ] {
        assert!(
            !pg(&format!("SELECT '{input}'::text[]")).contains("CAST(["),
            "{input}"
        );
    }
}

#[test]
fn dimensions_are_one_based_and_empty_arrays_have_no_bounds() {
    assert_eq!(pg("SELECT array_length(ARRAY[[1,2]], 2), array_upper(ARRAY[1], 2), array_lower(ARRAY[1], 1)"), "SELECT nullIf(length(arrayElement([[1, 2]], 1)), 0), NULL, if(empty([1]), NULL, 1)");
    assert_eq!(pg("SELECT array_ndims(ARRAY[[1],[2]]), array_ndims('{}'::int[]), array_length(NULL::int[], 1)"), "SELECT 2, NULL, NULL");
    assert_eq!(
        pg("SELECT cardinality(ARRAY[[1,2],[3,4]]), cardinality(NULL::int[])"),
        "SELECT length(arrayFlatten([[1, 2], [3, 4]])), NULL"
    );
    assert!(pg("SELECT array_ndims(ARRAY[f()])").contains("f()"));
}

#[test]
fn array_comparisons_use_dimensions_to_break_ties() {
    assert_eq!(pg("SELECT ARRAY[[1,2]] < ARRAY[[1],[2]]"), "SELECT tuple(arrayFlatten([[1, 2]]), [2, 1, 2]) < tuple(arrayFlatten([[1], [2]]), [2, 2, 1])");
    assert_eq!(pg("SELECT ARRAY[1] < ARRAY[2]"), "SELECT [1] < [2]");
}

#[test]
fn nested_array_rewrites_are_specific_to_the_clickhouse_target() {
    let sql = "SELECT array_append(a, date_trunc('day', d))";
    let out = transpile(sql, DialectType::PostgreSQL, DialectType::BigQuery).unwrap();
    assert_eq!(out[0], "SELECT ARRAY_APPEND(a, DATE_TRUNC(d, day))");
    assert_eq!(
        pg("SELECT cardinality(array_append('{1}'::int[], 2))"),
        "SELECT length(arrayFlatten(arrayPushBack(CAST(['1'] AS Array(Nullable(Int32))), 2)))"
    );
}
