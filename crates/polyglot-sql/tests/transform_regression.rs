use std::{cell::RefCell, collections::HashMap};

use polyglot_sql::dialects::transform_recursive;
use polyglot_sql::expressions::{
    Cast, DataType, Expression, JoinKind, LikeOp, Literal, StructField,
};
use polyglot_sql::generator::{Generator, GeneratorConfig};
use polyglot_sql::{
    parse, rename_tables, replace_by_type, transform, transform_map, DialectType, ExpressionWalk,
    Parser,
};

fn parse_one(sql: &str) -> Expression {
    Parser::parse_sql(sql)
        .unwrap_or_else(|e| panic!("failed to parse {sql:?}: {e}"))
        .into_iter()
        .next()
        .expect("expected one statement")
}

fn parse_one_dialect(sql: &str, dialect: DialectType) -> Expression {
    parse(sql, dialect)
        .unwrap_or_else(|e| panic!("failed to parse {sql:?}: {e}"))
        .into_iter()
        .next()
        .expect("expected one statement")
}

fn generate_with_dialect(expr: &Expression, dialect: DialectType) -> String {
    let config = GeneratorConfig {
        dialect: Some(dialect),
        ..Default::default()
    };
    let mut generator = Generator::with_config(config);
    generator
        .generate(expr)
        .unwrap_or_else(|e| panic!("failed to generate {dialect:?} SQL: {e}"))
}

fn first_index(order: &[String], target: &str) -> usize {
    order
        .iter()
        .position(|name| name == target)
        .unwrap_or_else(|| panic!("missing {target} in visit order: {order:?}"))
}

#[test]
fn duckdb_bitwise_xor_uses_function_instead_of_power_operator() {
    use polyglot_sql::{expressions::BinaryOp, transpile};

    for (input, expected) in [
        ("SELECT BITXOR(12, 10) AS f", "SELECT XOR(12, 10) AS f"),
        (
            "SELECT BITXOR(BITXOR(a, b), 10) + 1 FROM t",
            "SELECT (XOR(XOR(a, b), 10)) + 1 FROM t",
        ),
        ("SELECT BITXOR(NULL, 10)", "SELECT XOR(NULL, 10)"),
    ] {
        assert_eq!(
            transpile(input, DialectType::Snowflake, DialectType::DuckDB).unwrap(),
            vec![expected],
            "{input}"
        );
    }

    let expr = Expression::BitwiseXor(Box::new(BinaryOp::new(
        Expression::number(12),
        Expression::number(10),
    )));
    assert_eq!(
        generate_with_dialect(&expr, DialectType::DuckDB),
        "XOR(12, 10)"
    );
    assert_eq!(
        generate_with_dialect(&expr, DialectType::PostgreSQL),
        "12 # 10"
    );
}

#[test]
fn snowflake_concat_preserves_null_arguments_in_duckdb() {
    for (input, expected) in [
        ("SELECT CONCAT('a', NULL) AS a", "SELECT 'a' || NULL AS a"),
        ("SELECT CONCAT(NULL, 'b', 'c')", "SELECT NULL || 'b' || 'c'"),
        ("SELECT CONCAT('a', 'b', 'c')", "SELECT 'a' || 'b' || 'c'"),
        ("SELECT CONCAT(NULL), CONCAT('')", "SELECT NULL, ''"),
        ("SELECT CONCAT(a, b) FROM t", "SELECT a || b FROM t"),
        ("SELECT CONCAT('a', CONCAT(b, NULL)) FROM t", "SELECT 'a' || b || NULL FROM t"),
        (
            "SELECT CONCAT_WS('-', 'a', NULL, 'b') AS c",
            "SELECT CASE WHEN '-' IS NULL OR 'a' IS NULL OR NULL IS NULL OR 'b' IS NULL THEN NULL ELSE CONCAT_WS('-', 'a', NULL, 'b') END AS c",
        ),
        (
            "SELECT CONCAT_WS(s, a, b) FROM t",
            "SELECT CASE WHEN s IS NULL OR a IS NULL OR b IS NULL THEN NULL ELSE CONCAT_WS(s, a, b) END FROM t",
        ),
        (
            "SELECT CONCAT_WS(NULL, 'a')",
            "SELECT CASE WHEN NULL IS NULL OR 'a' IS NULL THEN NULL ELSE CONCAT_WS(NULL, 'a') END",
        ),
        (
            "SELECT CONCAT_WS('-', 'a', '', 'b')",
            "SELECT CASE WHEN '-' IS NULL OR 'a' IS NULL OR '' IS NULL OR 'b' IS NULL THEN NULL ELSE CONCAT_WS('-', 'a', '', 'b') END",
        ),
    ] {
        assert_eq!(
            polyglot_sql::transpile(input, DialectType::Snowflake, DialectType::DuckDB).unwrap(),
            vec![expected],
            "{input}"
        );
    }
    // DuckDB and PostgreSQL source functions intentionally skip NULL arguments.
    let input = "SELECT CONCAT('a', NULL), CONCAT_WS('-', 'a', NULL, 'b')";
    for source in [DialectType::DuckDB, DialectType::PostgreSQL] {
        assert_eq!(
            polyglot_sql::transpile(input, source, DialectType::DuckDB).unwrap(),
            vec![input]
        );
    }
    assert_eq!(
        polyglot_sql::transpile(input, DialectType::Snowflake, DialectType::Snowflake).unwrap(),
        vec![input]
    );
}

#[test]
fn snowflake_get_preserves_duckdb_json_array_indexes() {
    for (input, expected) in [
        (
            "SELECT GET(PARSE_JSON('[10, 20, 30]'), 0) AS first",
            "SELECT JSON('[10, 20, 30]') -> '$[0]' AS first",
        ),
        (
            "SELECT GET(PARSE_JSON('[10, 20, 30]'), 2)",
            "SELECT JSON('[10, 20, 30]') -> '$[2]'",
        ),
        (
            "SELECT GET(GET(PARSE_JSON('[[10, 20], [30]]'), 0), 1)",
            "SELECT JSON('[[10, 20], [30]]') -> '$[0]' -> '$[1]'",
        ),
        ("SELECT GET(v, 0) FROM t", "SELECT v -> '$[0]' FROM t"),
        ("SELECT GET([10, 20, 30], 0)", "SELECT [10, 20, 30][1]"),
        ("SELECT GET(([10, 20, 30]), 0)", "SELECT ([10, 20, 30])[1]"),
        (
            "SELECT GET(ARRAY_CONSTRUCT(10, 20, 30), 0)",
            "SELECT [10, 20, 30][1]",
        ),
        (
            "SELECT GET(SPLIT('a,b', ','), 0)",
            "SELECT CASE WHEN ',' IS NULL THEN NULL WHEN ',' = '' THEN ['a,b'] ELSE STR_SPLIT('a,b', ',') END -> '$[0]'",
        ),
        (
            "SELECT GET(PARSE_JSON('[10, 20, 30]'), 3)",
            "SELECT JSON('[10, 20, 30]') -> '$[3]'",
        ),
        (
            "SELECT GET(CAST(v AS ARRAY(INT)), 0) FROM t",
            "SELECT CAST(v AS INT[])[1] FROM t",
        ),
        (
            "SELECT GET(CAST(v AS MAP(INT, VARCHAR)), 1) FROM t",
            "SELECT CAST(v AS MAP(INT, TEXT))[1] FROM t",
        ),
    ] {
        assert_eq!(
            polyglot_sql::transpile(input, DialectType::Snowflake, DialectType::DuckDB).unwrap(),
            vec![expected],
            "{input}"
        );
    }
}

#[test]
fn snowflake_datediff_preserves_subday_timestamp_boundaries() {
    for (function, unit, start, end, data_type) in [
        (
            "DATEDIFF",
            "HOUR",
            "2026-01-01 23:59:00",
            "2026-01-02 00:01:00",
            "TIMESTAMP",
        ),
        (
            "DATEDIFF",
            "SECOND",
            "2026-01-01 00:00:00.9",
            "2026-01-01 00:00:01.1",
            "TIMESTAMP",
        ),
        (
            "TIMESTAMPDIFF",
            "MINUTE",
            "2026-11-16 12:00:00",
            "2026-11-16 13:30:00",
            "TIMESTAMP",
        ),
        ("TIMEDIFF", "SECOND", "00:00:00.9", "00:00:01.1", "TIME"),
        (
            "DATEDIFF",
            "MILLISECOND",
            "2026-01-01 00:00:00.0009",
            "2026-01-01 00:00:00.0011",
            "TIMESTAMP",
        ),
        (
            "DATEDIFF",
            "MICROSECOND",
            "2026-01-01 00:00:00.000001",
            "2026-01-01 00:00:00.000002",
            "TIMESTAMP",
        ),
    ] {
        let source_type = if data_type == "TIMESTAMP" {
            "TIMESTAMP_NTZ"
        } else {
            data_type
        };
        let input = format!(
            "SELECT {function}({unit}, '{start}'::{source_type}, '{end}'::{source_type}) AS d"
        );
        let expected = format!("SELECT DATE_DIFF('{unit}', CAST('{start}' AS {data_type}), CAST('{end}' AS {data_type})) AS d");
        assert_eq!(
            polyglot_sql::transpile(&input, DialectType::Snowflake, DialectType::DuckDB).unwrap(),
            vec![expected],
            "{input}"
        );
    }
    for (unit, output_type) in [
        ("HOUR", "TIMESTAMP"),
        ("MINUTE", "TIMESTAMP"),
        ("SECOND", "TIMESTAMP"),
        ("DAY", "DATE"),
    ] {
        let input =
            format!("SELECT DATEDIFF({unit}, '2026-01-01 23:59:00', '2026-01-02 00:01:00')");
        let expected = format!("SELECT DATE_DIFF('{unit}', CAST('2026-01-01 23:59:00' AS {output_type}), CAST('2026-01-02 00:01:00' AS {output_type}))");
        assert_eq!(
            polyglot_sql::transpile(&input, DialectType::Snowflake, DialectType::DuckDB).unwrap(),
            vec![expected],
            "{input}"
        );
    }
}

#[test]
fn snowflake_dateadd_preserves_date_result_type() {
    for function in ["DATEADD", "TIMEADD", "TIMESTAMPADD"] {
        for unit in ["DAY", "WEEK", "MONTH", "QUARTER", "YEAR"] {
            let input = format!("SELECT {function}({unit}, 1, '2026-01-31'::DATE) AS d");
            let expected =
                format!("SELECT CAST(CAST('2026-01-31' AS DATE) + INTERVAL 1 {unit} AS DATE) AS d");
            assert_eq!(
                polyglot_sql::transpile(&input, DialectType::Snowflake, DialectType::DuckDB)
                    .unwrap(),
                vec![expected],
                "{input}"
            );
        }
    }
    for (input, expected) in [
        (
            "SELECT DATEADD(DAY, n, CAST(d AS DATE)) FROM t",
            "SELECT CAST(CAST(d AS DATE) + INTERVAL (n) DAY AS DATE) FROM t",
        ),
        (
            "SELECT DATEADD(DAY, 1, DATEADD(MONTH, 1, '2026-01-31'::DATE))",
            "SELECT CAST(CAST(CAST('2026-01-31' AS DATE) + INTERVAL 1 MONTH AS DATE) + INTERVAL 1 DAY AS DATE)",
        ),
        (
            "SELECT DATEADD(DAY, 1, CURRENT_DATE)",
            "SELECT CAST(CURRENT_DATE + INTERVAL 1 DAY AS DATE)",
        ),
        (
            "SELECT DATEADD(HOUR, 1, '2026-01-31'::DATE)",
            "SELECT CAST('2026-01-31' AS DATE) + INTERVAL 1 HOUR",
        ),
        (
            "SELECT DATEADD(DAY, 1, '2026-01-31 12:30:00'::TIMESTAMP_NTZ)",
            "SELECT CAST('2026-01-31 12:30:00' AS TIMESTAMP) + INTERVAL 1 DAY",
        ),
    ] {
        assert_eq!(
            polyglot_sql::transpile(input, DialectType::Snowflake, DialectType::DuckDB).unwrap(),
            vec![expected],
            "{input}"
        );
    }
}

fn rename_predicate_children(node: Expression) -> Expression {
    match node {
        Expression::Table(mut table) => {
            if table
                .schema
                .as_ref()
                .is_some_and(|schema| schema.name == "src")
            {
                table.schema = Some(polyglot_sql::expressions::Identifier::quoted("dst"));
            }
            Expression::Table(table)
        }
        Expression::Column(mut column) => {
            column.name.name = match column.name.name.as_str() {
                "x" => "lhs".to_string(),
                "y" => "rhs".to_string(),
                _ => column.name.name,
            };
            Expression::Column(column)
        }
        other => other,
    }
}

fn assert_predicate_children_renamed(sql: &str) {
    let expression = parse_one_dialect(sql, DialectType::PostgreSQL);
    let transformed = transform_map(expression, &|node| Ok(rename_predicate_children(node)))
        .expect("predicate child transform should succeed");
    let sql = generate_with_dialect(&transformed, DialectType::PostgreSQL);

    assert!(sql.contains("\"dst\".a"), "{sql}");
    assert!(sql.contains("lhs"), "{sql}");
    assert!(sql.contains("rhs"), "{sql}");
    assert!(!sql.contains("src."), "{sql}");
    if sql.contains("FROM") && sql.matches("FROM").count() > 1 {
        assert!(sql.contains("\"dst\".b"), "{sql}");
    }
}

#[test]
fn transform_recursive_visits_children_before_parents() {
    let expr = parse_one("SELECT a + 1 AS x");
    let order = RefCell::new(Vec::new());

    let transformed = transform_recursive(expr, &|node| {
        order.borrow_mut().push(node.variant_name().to_string());
        Ok(node)
    })
    .expect("transform should succeed");

    assert!(matches!(transformed, Expression::Select(_)));

    let order = order.into_inner();
    assert!(first_index(&order, "column") < first_index(&order, "add"));
    assert!(first_index(&order, "literal") < first_index(&order, "add"));
    assert!(first_index(&order, "add") < first_index(&order, "alias"));
    assert!(first_index(&order, "alias") < first_index(&order, "select"));
}

#[test]
fn transform_map_visits_quantified_comparison_children() {
    for sql in [
        "SELECT * FROM src.a WHERE x = ANY (SELECT y FROM src.b)",
        "SELECT * FROM src.a WHERE x <> ALL (SELECT y FROM src.b)",
        "SELECT * FROM src.a WHERE x < ANY (SELECT y FROM src.b)",
        "SELECT * FROM src.a WHERE x <= ALL (SELECT y FROM src.b)",
        "SELECT * FROM src.a WHERE x > ANY (SELECT y FROM src.b)",
        "SELECT * FROM src.a WHERE x >= ALL (SELECT y FROM src.b)",
        "SELECT * FROM src.a WHERE x = SOME (SELECT y FROM src.b)",
        "SELECT x = ANY(ARRAY[y]) FROM src.a",
    ] {
        assert_predicate_children_renamed(sql);
    }
}

#[test]
fn transform_map_visits_null_safe_comparison_children() {
    for sql in [
        "SELECT * FROM src.a WHERE x IS DISTINCT FROM (SELECT y FROM src.b)",
        "SELECT * FROM src.a WHERE x IS NOT DISTINCT FROM (SELECT y FROM src.b)",
    ] {
        assert_predicate_children_renamed(sql);
    }
}

#[test]
fn affected_predicates_preserve_bottom_up_transform_order() {
    for (sql, parent) in [
        (
            "SELECT * FROM src.a WHERE x = ANY (SELECT y FROM src.b)",
            "any",
        ),
        (
            "SELECT * FROM src.a WHERE x = ALL (SELECT y FROM src.b)",
            "all",
        ),
        (
            "SELECT * FROM src.a WHERE x IS NOT DISTINCT FROM (SELECT y FROM src.b)",
            "null_safe_eq",
        ),
        (
            "SELECT * FROM src.a WHERE x IS DISTINCT FROM (SELECT y FROM src.b)",
            "null_safe_neq",
        ),
    ] {
        let expression = parse_one_dialect(sql, DialectType::PostgreSQL);
        let order = RefCell::new(Vec::new());
        transform_recursive(expression, &|node| {
            let label = match &node {
                Expression::Column(column) => format!("column:{}", column.name.name),
                Expression::Table(table) => format!("table:{}", table.name.name),
                _ => node.variant_name().to_string(),
            };
            order.borrow_mut().push(label);
            Ok(node)
        })
        .expect("transform should succeed");

        let order = order.into_inner();
        assert!(first_index(&order, "column:x") < first_index(&order, parent));
        assert!(first_index(&order, "column:y") < first_index(&order, parent));
        assert!(first_index(&order, "table:b") < first_index(&order, parent));
    }
}

#[test]
fn delegated_transform_entry_points_visit_quantified_subqueries() {
    let sql = "SELECT * FROM a WHERE x > ALL (SELECT y FROM b)";
    let rename_nested_table = |node: Expression| match node {
        Expression::Table(mut table) if table.name.name == "b" => {
            table.name.name = "renamed_b".to_string();
            Expression::Table(table)
        }
        other => other,
    };

    let transformed = transform(parse_one_dialect(sql, DialectType::PostgreSQL), &|node| {
        Ok(Some(rename_nested_table(node)))
    })
    .expect("optional transform should succeed");
    assert!(generate_with_dialect(&transformed, DialectType::PostgreSQL).contains("FROM renamed_b"));

    let transformed = parse_one_dialect(sql, DialectType::PostgreSQL)
        .transform_owned(|node| Ok(Some(rename_nested_table(node))))
        .expect("owned transform should succeed");
    assert!(generate_with_dialect(&transformed, DialectType::PostgreSQL).contains("FROM renamed_b"));

    let mapping = HashMap::from([("b".to_string(), "renamed_b".to_string())]);
    let transformed = rename_tables(parse_one_dialect(sql, DialectType::PostgreSQL), &mapping);
    assert!(generate_with_dialect(&transformed, DialectType::PostgreSQL).contains("FROM renamed_b"));
}

#[test]
fn transform_recursive_applies_join_wrapper_transform() {
    let expr = parse_one("SELECT * FROM a JOIN b ON a.id = b.id");

    let transformed = transform_recursive(expr, &|node| match node {
        Expression::Join(mut join) => {
            join.kind = JoinKind::Left;
            Ok(Expression::Join(join))
        }
        other => Ok(other),
    })
    .expect("transform should succeed");

    let Expression::Select(select) = transformed else {
        panic!("expected select");
    };
    assert_eq!(select.joins.len(), 1);
    assert_eq!(select.joins[0].kind, JoinKind::Left);
}

#[test]
fn transform_recursive_rejects_non_join_from_join_wrapper() {
    let expr = parse_one("SELECT * FROM a JOIN b ON a.id = b.id");

    let err = transform_recursive(expr, &|node| match node {
        Expression::Join(_) => Ok(Expression::identifier("not_a_join")),
        other => Ok(other),
    })
    .expect_err("join wrapper should reject non-join result");

    let message = err.to_string();
    assert!(
        message.contains("non-join expression"),
        "unexpected error: {message}"
    );
}

#[test]
fn transform_recursive_applies_ordered_wrapper_transform() {
    let expr = parse_one("SELECT * FROM a ORDER BY x NULLS LAST");

    let transformed = transform_recursive(expr, &|node| match node {
        Expression::Ordered(mut ordered) => {
            ordered.desc = true;
            ordered.nulls_first = Some(true);
            Ok(Expression::Ordered(ordered))
        }
        other => Ok(other),
    })
    .expect("transform should succeed");

    let Expression::Select(select) = transformed else {
        panic!("expected select");
    };
    let order_by = select.order_by.expect("expected order by");
    assert_eq!(order_by.expressions.len(), 1);
    assert!(order_by.expressions[0].desc);
    assert_eq!(order_by.expressions[0].nulls_first, Some(true));
}

#[test]
fn transform_recursive_preserves_ordered_original_when_wrapper_transform_errors() {
    let expr = parse_one("SELECT * FROM a ORDER BY x NULLS LAST");
    let original_sql = expr.sql();

    let transformed = transform_recursive(expr, &|node| match node {
        Expression::Ordered(_) => Err(polyglot_sql::Error::Parse {
            message: "ordered wrapper failure".to_string(),
            line: 0,
            column: 0,
            start: 0,
            end: 0,
        }),
        other => Ok(other),
    })
    .expect("ordered wrapper failure should fall back to original");

    assert_eq!(transformed.sql(), original_sql);
}

#[test]
fn transform_recursive_preserves_cte_body_when_child_transform_errors() {
    let expr = parse_one("WITH cte AS (SELECT 1) SELECT * FROM cte");
    let original_sql = expr.sql();

    let transformed = transform_recursive(expr, &|node| match node {
        Expression::Literal(_) => Err(polyglot_sql::Error::Parse {
            message: "literal transform failure".to_string(),
            line: 0,
            column: 0,
            start: 0,
            end: 0,
        }),
        other => Ok(other),
    })
    .expect("cte child failure should fall back to original body");

    assert_eq!(transformed.sql(), original_sql);
}

#[test]
fn transform_recursive_renames_update_target_from_and_join_tables() {
    let expr = parse_one_dialect(
        "UPDATE employees e \
         SET salary = s.new_salary \
         FROM salary_updates s \
         JOIN department_updates d ON d.id = s.department_id \
         WHERE e.id = s.employee_id \
         RETURNING e.id",
        DialectType::PostgreSQL,
    );
    let mapping = HashMap::from([
        ("employees".to_string(), "table_1".to_string()),
        ("salary_updates".to_string(), "table_2".to_string()),
        ("department_updates".to_string(), "table_3".to_string()),
    ]);

    let transformed = rename_tables(expr, &mapping);
    let sql = generate_with_dialect(&transformed, DialectType::PostgreSQL);

    assert!(sql.contains("UPDATE table_1 AS e"), "{sql}");
    assert!(sql.contains("FROM table_2 AS s"), "{sql}");
    assert!(sql.contains("JOIN table_3 AS d"), "{sql}");
    assert!(!sql.contains("employees"), "{sql}");
    assert!(!sql.contains("salary_updates"), "{sql}");
    assert!(!sql.contains("department_updates"), "{sql}");
}

#[test]
fn replace_by_type_visits_delete_using_and_returning_fields() {
    let expr = parse_one_dialect(
        "DELETE FROM employees e \
         USING salary_updates s \
         WHERE e.id = s.employee_id \
         RETURNING e.id",
        DialectType::PostgreSQL,
    );
    let mapping = HashMap::from([
        ("employees".to_string(), "table_1".to_string()),
        ("salary_updates".to_string(), "table_2".to_string()),
    ]);

    let transformed = replace_by_type(
        expr,
        |node| {
            matches!(node, Expression::Table(table) if mapping.contains_key(&table.name.name))
                || matches!(node, Expression::Column(column) if column.name.name == "id")
        },
        |node| match node {
            Expression::Table(mut table) => {
                table.name.name = mapping[&table.name.name].clone();
                Expression::Table(table)
            }
            Expression::Column(mut column) => {
                column.name.name = "employee_id".to_string();
                Expression::Column(column)
            }
            other => other,
        },
    );
    let sql = generate_with_dialect(&transformed, DialectType::PostgreSQL);

    assert!(sql.contains("DELETE FROM table_1 e"), "{sql}");
    assert!(sql.contains("USING table_2 AS s"), "{sql}");
    assert!(sql.contains("RETURNING e.employee_id"), "{sql}");
    assert!(!sql.contains("employees"), "{sql}");
    assert!(!sql.contains("salary_updates"), "{sql}");
}

#[test]
fn replace_by_type_visits_update_output_clause() {
    let expr = parse_one_dialect(
        "UPDATE employees \
         SET salary = 1 \
         OUTPUT INSERTED.id INTO audit \
         WHERE id = 1",
        DialectType::TSQL,
    );

    let transformed = replace_by_type(
        expr,
        |node| {
            matches!(node, Expression::Table(table) if table.name.name == "employees")
                || matches!(node, Expression::Column(column) if column.name.name == "audit")
        },
        |node| match node {
            Expression::Table(mut table) => {
                table.name.name = "table_1".to_string();
                Expression::Table(table)
            }
            Expression::Column(mut column) => {
                column.name.name = "audit_redacted".to_string();
                Expression::Column(column)
            }
            other => other,
        },
    );
    let sql = generate_with_dialect(&transformed, DialectType::TSQL);

    assert!(sql.contains("UPDATE table_1"), "{sql}");
    assert!(
        sql.contains("OUTPUT INSERTED.id INTO audit_redacted"),
        "{sql}"
    );
    assert!(!sql.contains("employees"), "{sql}");
    assert!(!sql.contains("INTO audit "), "{sql}");
}

#[test]
fn transform_recursive_rewrites_nested_cast_data_types() {
    let expr = Expression::Cast(Box::new(Cast {
        this: Expression::column("value"),
        to: DataType::Array {
            element_type: Box::new(DataType::Struct {
                fields: vec![
                    StructField::new(
                        "a".to_string(),
                        DataType::Int {
                            length: None,
                            integer_spelling: false,
                        },
                    ),
                    StructField::new(
                        "b".to_string(),
                        DataType::Array {
                            element_type: Box::new(DataType::Int {
                                length: None,
                                integer_spelling: false,
                            }),
                            dimension: None,
                        },
                    ),
                ],
                nested: false,
            }),
            dimension: None,
        },
        trailing_comments: Vec::new(),
        double_colon_syntax: false,
        format: None,
        default: None,
        inferred_type: None,
    }));

    let transformed = transform_recursive(expr, &|node| match node {
        Expression::DataType(DataType::Int { .. }) => {
            Ok(Expression::DataType(DataType::BigInt { length: None }))
        }
        other => Ok(other),
    })
    .expect("transform should succeed");

    let Expression::Cast(cast) = transformed else {
        panic!("expected cast");
    };
    let DataType::Array { element_type, .. } = cast.to else {
        panic!("expected array type");
    };
    let DataType::Struct { fields, .. } = *element_type else {
        panic!("expected struct type");
    };
    assert!(matches!(fields[0].data_type, DataType::BigInt { .. }));
    let DataType::Array { element_type, .. } = &fields[1].data_type else {
        panic!("expected nested array");
    };
    assert!(matches!(element_type.as_ref(), DataType::BigInt { .. }));
}

#[test]
fn prefix_not_like_keeps_columns_visible_to_rewrites() {
    for dialect in [
        DialectType::PostgreSQL,
        DialectType::Redshift,
        DialectType::Snowflake,
        DialectType::Databricks,
        DialectType::DuckDB,
    ] {
        for sql in [
            "NOT t.a LIKE '%x%'",
            "NOT t.a ILIKE '%x%'",
            "CASE WHEN NOT t.a ILIKE '%x%' THEN 1 END",
        ] {
            let expr = parse_one_dialect(sql, dialect);
            assert!(
                !expr.contains(|e| matches!(e, Expression::Raw(_))),
                "{dialect}: {sql}"
            );
            let Some(Expression::Not(not)) = expr.find(|e| matches!(e, Expression::Not(_))) else {
                panic!("{dialect}: missing NOT in {sql}");
            };
            if sql.contains("ILIKE") {
                assert!(matches!(not.this, Expression::ILike(_)));
            } else {
                assert!(matches!(not.this, Expression::Like(_)));
            }
            let rewritten = transform_recursive(expr, &|node| match node {
                Expression::Column(mut column) => {
                    column.table.as_mut().unwrap().name = "src".to_string();
                    Ok(Expression::Column(column))
                }
                other => Ok(other),
            })
            .unwrap();
            assert_eq!(
                generate_with_dialect(&rewritten, dialect),
                sql.replace("t.a", "src.a")
            );
        }
    }
}

#[test]
fn prefix_not_like_preserves_negation_scope() {
    let dialect = DialectType::PostgreSQL;
    for sql in [
        "NOT a LIKE ALL (b)",
        "a NOT LIKE ALL (b)",
        "NOT a ILIKE ANY(b)",
        "a NOT ILIKE ANY(b)",
        "NOT NOT a LIKE 'x' ESCAPE '!' AND b",
        "NOT (a ILIKE 'x')",
    ] {
        let expr = parse_one_dialect(sql, dialect);
        assert!(!expr.contains(|e| matches!(e, Expression::Raw(_))));
        assert_eq!(generate_with_dialect(&expr, dialect), sql);
    }
    let sql = polyglot_sql::transpile(
        "SELECT NOT a ILIKE ANY ('x', 'y')",
        DialectType::Snowflake,
        DialectType::DuckDB,
    )
    .unwrap();
    assert_eq!(sql, ["SELECT NOT (a ILIKE 'x' OR a ILIKE 'y')"]);
}

#[test]
fn transform_recursive_visits_generated_child_metadata() {
    let expression = Expression::Like(Box::new(LikeOp {
        left: Expression::column("name"),
        right: Expression::Literal(Box::new(Literal::String("x%".to_string()))),
        escape: Some(Expression::Literal(Box::new(Literal::String(
            "!".to_string(),
        )))),
        quantifier: None,
        prefix_not: false,
        inferred_type: None,
    }));

    let transformed = transform_recursive(expression, &|node| match node {
        Expression::Literal(mut literal) if literal.is_string() && literal.value_str() == "!" => {
            *literal = Literal::String("#".to_string());
            Ok(Expression::Literal(literal))
        }
        other => Ok(other),
    })
    .expect("generated child should transform");

    let Expression::Like(like) = transformed else {
        panic!("expected LIKE expression");
    };
    assert!(matches!(
        like.escape,
        Some(Expression::Literal(literal)) if literal.is_string() && literal.value_str() == "#"
    ));
}

// Issue #475: complete AST rewrites must reach typed function arguments.
#[test]
fn complete_transforms_visit_typed_function_children() {
    use polyglot_sql::{qualify_columns, rename_columns, replace_nodes, transform_all};
    for (dialect, sql) in [
        (DialectType::Oracle, "SELECT UPPER(t.c) FROM t"),
        (DialectType::Oracle, "SELECT INSTR(t.c, 'x') FROM t"),
        (DialectType::Oracle, "SELECT NVL2(t.c, 1, 0) FROM t"),
        (DialectType::Oracle, "SELECT LAST_DAY(t.c) FROM t"),
        (DialectType::Oracle, "SELECT NEXT_DAY(t.c, 'MONDAY') FROM t"),
        (DialectType::Oracle, "SELECT ADD_MONTHS(t.c, 1) FROM t"),
        (
            DialectType::Oracle,
            "SELECT MONTHS_BETWEEN(t.c, t.d) FROM t",
        ),
        (DialectType::Oracle, "SELECT TO_NUMBER(t.c) FROM t"),
        (DialectType::Oracle, "SELECT INITCAP(t.c) FROM t"),
        (
            DialectType::Oracle,
            "SELECT FIRST_VALUE(t.c) OVER (ORDER BY t.d) FROM t",
        ),
        (DialectType::Oracle, "SELECT JSON_VALUE(t.c, '$.a') FROM t"),
        (
            DialectType::Snowflake,
            "SELECT YEAR(t.c), CONTAINS(t.c, 'x'), ENDSWITH(t.c, 'x') FROM t",
        ),
        (
            DialectType::BigQuery,
            "SELECT STARTS_WITH(t.c, 'a'), ENDS_WITH(t.c, 'z'), ARRAY_LENGTH(t.c) FROM t",
        ),
        (
            DialectType::PostgreSQL,
            "SELECT t.c ~ 'x', t.c IS DISTINCT FROM t.d FROM t",
        ),
        (DialectType::ClickHouse, "SELECT quantile(0.5)(t.c) FROM t"),
        (
            DialectType::Oracle,
            "SELECT NVL2(INSTR(t.c, t.d), LAST_DAY(t.c), NEXT_DAY(t.d, 'MONDAY')) FROM t",
        ),
    ] {
        let expression = parse_one_dialect(sql, dialect);
        let columns = expression
            .find_all(|node| matches!(node, Expression::Column(_)))
            .len();
        assert!(columns > 0, "{sql}");
        let expected_nodes = expression.dfs().fold(HashMap::new(), |mut counts, node| {
            *counts.entry(node.variant_name()).or_insert(0) += 1;
            counts
        });
        let visited = RefCell::new(HashMap::new());
        let identity = transform_all(expression.clone(), &|node| {
            *visited.borrow_mut().entry(node.variant_name()).or_insert(0) += 1;
            Ok(node)
        })
        .unwrap();
        assert_eq!(visited.into_inner(), expected_nodes, "{sql}");
        assert_eq!(identity, expression, "identity rewrite changed {sql}");

        // A second visit would rewrite renamed to twice; assert exact-once behavior.
        let mapping = HashMap::from([
            ("c".to_string(), "renamed".to_string()),
            ("d".to_string(), "renamed".to_string()),
            ("renamed".to_string(), "twice".to_string()),
        ]);
        let renamed = rename_columns(expression.clone(), &mapping);
        assert_eq!(
            renamed
                .find_all(|node| matches!(node, Expression::Column(c) if c.name.name == "renamed"))
                .len(),
            columns,
            "{sql}"
        );
        assert!(
            generate_with_dialect(&renamed, dialect).contains("t.renamed"),
            "{sql}"
        );

        let unqualified = transform_all(expression.clone(), &|node| {
            Ok(match node {
                Expression::Column(mut column) => {
                    column.table = None;
                    Expression::Column(column)
                }
                other => other,
            })
        })
        .unwrap();
        let qualified = qualify_columns(unqualified, "source");
        assert_eq!(qualified.find_all(|node| matches!(node, Expression::Column(c) if c.table.as_ref().is_some_and(|t| t.name == "source"))).len(), columns, "{sql}");
        let replaced = replace_nodes(
            expression,
            |node| matches!(node, Expression::Column(_)),
            Expression::column("replacement"),
        );
        assert_eq!(
            replaced
                .find_all(
                    |node| matches!(node, Expression::Column(c) if c.name.name == "replacement")
                )
                .len(),
            columns,
            "{sql}"
        );
    }
}

#[test]
fn complete_transform_visits_clauses_and_propagates_errors() {
    use polyglot_sql::transform_all;
    for sql in [
        "WITH x AS (SELECT c FROM t) SELECT c FROM x ORDER BY c",
        "SELECT FIRST_VALUE(c) OVER w FROM t WINDOW w AS (PARTITION BY d ORDER BY e ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
        "SELECT SUM(c) FILTER (WHERE d > 0) FROM t",
        "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY c) FROM t",
        "UPDATE t SET c = YEAR(d) WHERE e = 1 RETURNING c",
    ] {
        let original = parse_one(sql);
        let count = original.dfs().count();
        let visits = std::cell::Cell::new(0);
        let rewritten = transform_all(original.clone(), &|node| {
            visits.set(visits.get() + 1);
            Ok(node)
        }).unwrap();
        assert_eq!(visits.get(), count, "{sql}");
        assert_eq!(rewritten, original, "{sql}");
        let error = transform_all(original, &|node| match node {
            Expression::Column(_) => Err(polyglot_sql::Error::Internal("column failure".into())),
            other => Ok(other),
        }).unwrap_err();
        assert!(error.to_string().contains("column failure"), "{sql}: {error}");
    }
}

#[test]
fn complete_transform_is_bottom_up_and_does_not_revisit_replacements() {
    use polyglot_sql::{expressions::UnaryFunc, transform_all};
    let visits = RefCell::new(Vec::new());
    let expression = Expression::Year(Box::new(UnaryFunc::new(Expression::column("c"))));
    let result = transform_all(expression, &|node| {
        visits.borrow_mut().push(node.variant_name());
        Ok(match node {
            Expression::Column(_) => {
                Expression::Upper(Box::new(UnaryFunc::new(Expression::column("new"))))
            }
            Expression::Year(year) => {
                assert!(matches!(year.this, Expression::Upper(_)));
                Expression::Year(year)
            }
            other => other,
        })
    })
    .unwrap();
    assert_eq!(*visits.borrow(), vec!["column", "year"]);
    assert_eq!(result.dfs().count(), 3);
}

#[test]
fn ast_helpers_preserve_embedded_wrapper_callbacks() {
    let expr = parse_one("SELECT CAST(c AS INT) FROM a JOIN b ON a.id = b.id ORDER BY c");
    let transformed = replace_by_type(
        expr,
        |_| true,
        |node| match node {
            Expression::Join(mut join) => {
                join.kind = JoinKind::Left;
                Expression::Join(join)
            }
            Expression::Ordered(mut ordered) => {
                ordered.desc = true;
                Expression::Ordered(ordered)
            }
            Expression::DataType(DataType::Int { .. }) => {
                Expression::DataType(DataType::BigInt { length: None })
            }
            other => other,
        },
    );
    let sql = transformed.sql();
    assert!(sql.contains("LEFT JOIN"), "{sql}");
    assert!(sql.contains("BIGINT"), "{sql}");
    assert!(sql.contains("c DESC"), "{sql}");
}

#[test]
fn dialect_transforms_visit_interval_children_before_wrapper_477() {
    let expr = parse_one_dialect("SELECT INTERVAL ABS(n) MONTH", DialectType::BigQuery);
    let visits = RefCell::new(Vec::new());
    let result = transform_recursive(expr, &|node| {
        visits.borrow_mut().push(node.variant_name().to_string());
        Ok(match node {
            Expression::Column(mut column) if column.name.name == "n" => {
                column.name.name = "months".to_string();
                Expression::Column(column)
            }
            other => other,
        })
    })
    .unwrap();
    let visits = visits.into_inner();
    assert!(first_index(&visits, "column") < first_index(&visits, "interval"));
    assert_eq!(visits.iter().filter(|name| *name == "column").count(), 1);
    assert_eq!(
        generate_with_dialect(&result, DialectType::DuckDB),
        "SELECT INTERVAL (ABS(months)) MONTH"
    );
    // MySQL permits bare columns and calls in its interval expression syntax.
    assert_eq!(
        generate_with_dialect(&result, DialectType::MySQL),
        "SELECT INTERVAL ABS(months) MONTH"
    );
}

#[test]
fn qualify_projects_window_aliases_and_preserves_post_filter_clauses() {
    let expression = parse_one("SELECT DISTINCT t.a, ROW_NUMBER() OVER (ORDER BY t.a) AS rn FROM t QUALIFY rn = 2 ORDER BY t.a LIMIT 1 OFFSET 0");
    let lowered = polyglot_sql::transforms::eliminate_qualify(expression).unwrap();
    let Expression::Select(outer) = &lowered else {
        panic!("expected SELECT")
    };
    assert!(outer.distinct);
    assert!(outer.limit.is_some() && outer.offset.is_some() && outer.order_by.is_some());
    assert_eq!(
        outer.expressions,
        vec![Expression::column("a"), Expression::column("rn")]
    );
    let Expression::Subquery(subquery) = &outer.from.as_ref().unwrap().expressions[0] else {
        panic!("expected subquery")
    };
    let Expression::Select(inner) = &subquery.this else {
        panic!("expected inner SELECT")
    };
    assert!(!inner.distinct);
    assert!(
        inner.qualify.is_none()
            && inner.limit.is_none()
            && inner.offset.is_none()
            && inner.order_by.is_none()
    );
    assert_eq!(inner.expressions.len(), 2);
    let sql = generate_with_dialect(&lowered, DialectType::Generic);
    assert!(
        sql.ends_with("WHERE rn = 2 ORDER BY a LIMIT 1 OFFSET 0"),
        "{sql}"
    );
    assert_eq!(sql.matches("ROW_NUMBER()").count(), 1, "{sql}");
}

#[test]
fn qualify_handles_nested_scopes_multiple_windows_and_quoted_outputs() {
    for sql in [
        "WITH q AS (SELECT a, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM t QUALIFY rn = 1) SELECT a FROM q",
        "SELECT a + 1 AS \"next a\" FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY a) = 1 AND RANK() OVER (ORDER BY a) < 3",
        "SELECT t.a FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY t.a) = 1",
        "SELECT a, _w FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY a) = 1",
    ] {
        let lowered = polyglot_sql::transforms::eliminate_qualify(parse_one(sql)).unwrap();
        assert!(!lowered.contains(|node| matches!(node, Expression::Select(select) if select.qualify.is_some())));
        let output = generate_with_dialect(&lowered, DialectType::Generic);
        parse_one(&output);
        if sql.contains("a, _w") { assert!(output.contains("AS _w_2"), "{output}"); }
        if sql.contains("next a") { assert!(output.starts_with("SELECT \"next a\" FROM"), "{output}"); }
        if sql.starts_with("SELECT t.a") { assert!(output.starts_with("SELECT a FROM"), "{output}"); }
    }
}

#[test]
fn qualify_does_not_hoist_columns_from_predicate_subqueries() {
    let sql = "SELECT c2, SUM(c3) OVER (PARTITION BY c2) AS r FROM t1 WHERE c3 < 4 GROUP BY c2, c3 HAVING SUM(c1) > 3 QUALIFY r IN (SELECT MIN(c1) FROM test GROUP BY c2 HAVING MIN(c1) > 3)";
    let lowered = polyglot_sql::transforms::eliminate_qualify(parse_one(sql)).unwrap();
    let Expression::Select(outer) = &lowered else {
        panic!("expected SELECT")
    };
    let Expression::Subquery(subquery) = &outer.from.as_ref().unwrap().expressions[0] else {
        panic!("expected subquery")
    };
    let Expression::Select(inner) = &subquery.this else {
        panic!("expected inner SELECT")
    };
    assert_eq!(inner.expressions.len(), 2);
    let output = generate_with_dialect(&lowered, DialectType::Generic);
    assert!(
        output.contains("WHERE r IN (SELECT MIN(c1) FROM test"),
        "{output}"
    );
}

#[test]
fn qualify_rejects_unknown_wildcards_and_expands_known_derived_outputs() {
    let error = polyglot_sql::transforms::eliminate_qualify(parse_one(
        "SELECT * FROM t QUALIFY COUNT(*) OVER () > 1",
    ))
    .unwrap_err();
    assert!(error.to_string().contains("wildcard"));
    let lowered = polyglot_sql::transforms::eliminate_qualify(parse_one(
        "SELECT * FROM (SELECT a, b FROM t) AS q QUALIFY ROW_NUMBER() OVER (ORDER BY a) = 1",
    ))
    .unwrap();
    let Expression::Select(outer) = &lowered else {
        panic!("expected SELECT")
    };
    assert_eq!(
        outer.expressions,
        vec![Expression::column("a"), Expression::column("b")]
    );
}

#[test]
fn qualify_keeps_order_by_ordinals_even_with_literal_projections() {
    let lowered = polyglot_sql::transforms::eliminate_qualify(parse_one(
        "SELECT a, 1 AS constant, ROW_NUMBER() OVER (ORDER BY a) AS rn FROM t QUALIFY rn > 1 ORDER BY 1 DESC"
    )).unwrap();
    let output = generate_with_dialect(&lowered, DialectType::Generic);
    assert!(output.ends_with("ORDER BY 1 DESC"), "{output}");
    assert!(output.contains("WHERE rn > 1"), "{output}");
}

#[test]
fn qualify_rebinds_correlated_qualifiers_but_respects_local_shadowing() {
    let lowered = polyglot_sql::transforms::eliminate_qualify(parse_one(
        "SELECT t.a, ROW_NUMBER() OVER (ORDER BY t.a) AS rn FROM t QUALIFY rn = 1 AND EXISTS (SELECT 1 FROM u WHERE u.a = t.a)"
    )).unwrap();
    let output = generate_with_dialect(&lowered, DialectType::Generic);
    assert!(output.contains("WHERE u.a = _t.a"), "{output}");
    let lowered = polyglot_sql::transforms::eliminate_qualify(parse_one(
        "SELECT t.a, ROW_NUMBER() OVER (ORDER BY t.a) AS rn FROM t QUALIFY rn = 1 AND EXISTS (SELECT 1 FROM u AS t WHERE t.a = 2)"
    )).unwrap();
    let output = generate_with_dialect(&lowered, DialectType::Generic);
    assert!(output.contains("WHERE t.a = 2"), "{output}");
}

#[test]
fn qualify_rebinds_distinct_on_expressions_to_outer_outputs() {
    let lowered = polyglot_sql::transforms::eliminate_qualify(parse_one(
        "SELECT DISTINCT ON (t.a) t.a, ROW_NUMBER() OVER (ORDER BY t.a) AS rn FROM t QUALIFY rn > 0 ORDER BY t.a"
    )).unwrap();
    let output = generate_with_dialect(&lowered, DialectType::PostgreSQL);
    assert!(
        output.starts_with("SELECT DISTINCT ON (a) a, rn FROM"),
        "{output}"
    );
}

#[test]
fn explain_children_participate_in_walks_and_transformations() {
    use polyglot_sql::expressions::{ExplainExecution, ExplainTarget};
    let sql = "EXPLAIN (ANALYZE FALSE, FORMAT JSON) WITH changed AS (UPDATE src.t SET x = 1 RETURNING x) SELECT x FROM changed";
    let ast = parse_one_dialect(sql, DialectType::PostgreSQL);
    assert!(ast.dfs().any(|n| matches!(n, Expression::Update(_))));
    let transformed =
        transform_recursive(ast, &|node| Ok(rename_predicate_children(node))).unwrap();
    let Expression::Explain(explain) = &transformed else {
        panic!("Expected Explain")
    };
    assert_eq!(explain.execution_mode(), ExplainExecution::PlanOnly);
    assert!(matches!(explain.target, ExplainTarget::Statement(_)));
    let output = generate_with_dialect(&transformed, DialectType::PostgreSQL);
    assert!(output.contains("UPDATE \"dst\".t"), "{output}");
    assert!(output.contains("SELECT lhs"), "{output}");
    // Dialect transformations must also reach functions inside the explained query.
    let output = polyglot_sql::transpile(
        "EXPLAIN SELECT IFNULL(x, 1) FROM t",
        DialectType::MySQL,
        DialectType::PostgreSQL,
    )
    .unwrap();
    assert_eq!(output, ["EXPLAIN SELECT COALESCE(x, 1) FROM t"]);
    let ast = parse_one_dialect(
        "SELECT * FROM (EXPLAIN VIRTUAL SELECT * FROM virtual_table) AS plan",
        DialectType::Exasol,
    );
    assert!(ast.dfs().any(|n| matches!(n, Expression::Explain(_))));
}

#[test]
fn pruned_transform_preserves_nested_query_and_rewrites_sibling() {
    let rewritten = polyglot_sql::transform_all_pruned(
        parse_one("SELECT a WHERE EXISTS (SELECT b FROM t)"),
        &|node| {
            Ok(match node {
                Expression::Column(_) => Expression::column("changed"),
                Expression::Exists(_) => panic!("visited pruned node"),
                other => other,
            })
        },
        &|node| !matches!(node, Expression::Exists(_)),
    )
    .unwrap();
    assert_eq!(
        generate_with_dialect(&rewritten, DialectType::PostgreSQL),
        "SELECT changed WHERE EXISTS(SELECT b FROM t)"
    );
}
