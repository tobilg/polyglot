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
    assert!(!pg(r#"SELECT '{"a,b",c}'::text[]"#).contains("CAST(["));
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
