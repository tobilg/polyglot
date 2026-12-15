use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use polyglot_sql::dialects::{Dialect, DialectType};
use polyglot_sql::parser::{Parser, ParserConfig};
use polyglot_sql::ComplexityGuardOptions;
use std::time::Duration;

mod common;

use common::{
    large_strings, large_token_list, many_columns, many_numbers, nested_functions,
    COMMENT_AND_STRING_HEAVY, SHORT_ASCII, UNICODE,
};

const TPCH_STYLE: &str = r#"
WITH regional_sales AS (
    SELECT n.region_id, SUM(o.total_price) AS revenue
    FROM orders o
    JOIN customers c ON c.id = o.customer_id
    JOIN nations n ON n.id = c.nation_id
    WHERE o.created_at >= DATE '2024-01-01'
    GROUP BY n.region_id
), ranked AS (
    SELECT region_id, revenue, RANK() OVER (ORDER BY revenue DESC) AS position
    FROM regional_sales
)
SELECT r.name, ranked.revenue
FROM ranked
JOIN regions r ON r.id = ranked.region_id
WHERE ranked.position <= 10
ORDER BY ranked.revenue DESC
"#;

fn disabled_guards() -> ComplexityGuardOptions {
    ComplexityGuardOptions {
        max_parser_depth: None,
        max_input_bytes: None,
        max_tokens: None,
        max_ast_nodes: None,
        max_ast_depth: None,
        max_parenthesis_depth: None,
        max_function_call_depth: None,
    }
}

fn bench_dialect_construction(c: &mut Criterion) {
    let dialects = [
        ("generic", DialectType::Generic),
        ("postgresql", DialectType::PostgreSQL),
        ("bigquery", DialectType::BigQuery),
        ("clickhouse", DialectType::ClickHouse),
    ];

    for (_, dialect) in dialects {
        black_box(Dialect::get(dialect));
    }

    let mut group = c.benchmark_group("dialect_get_warm");
    for (name, dialect) in dialects {
        group.bench_with_input(BenchmarkId::from_parameter(name), &dialect, |b, dialect| {
            b.iter(|| black_box(Dialect::get(black_box(*dialect))))
        });
    }
    group.bench_function("representative_set", |b| {
        b.iter(|| {
            for (_, dialect) in dialects {
                black_box(Dialect::get(black_box(dialect)));
            }
        })
    });
    group.finish();
}

fn bench_fresh_vs_reused_dialect(c: &mut Criterion) {
    let reused = Dialect::get(DialectType::PostgreSQL);
    let mut group = c.benchmark_group("parse_dialect_lifecycle");
    group.bench_function("reused", |b| {
        b.iter(|| reused.parse(black_box(SHORT_ASCII)).unwrap())
    });
    group.bench_function("fresh", |b| {
        b.iter(|| {
            Dialect::get(black_box(DialectType::PostgreSQL))
                .parse(black_box(SHORT_ASCII))
                .unwrap()
        })
    });
    group.finish();
}

fn bench_tokenize_and_parse(c: &mut Criterion) {
    let dialect = Dialect::get(DialectType::PostgreSQL);
    let large = large_token_list();
    let columns = many_columns();
    let functions = nested_functions();
    let strings = large_strings();
    let numbers = many_numbers();
    let inputs = [
        ("short_ascii", SHORT_ASCII),
        ("unicode", UNICODE),
        ("comments_strings", COMMENT_AND_STRING_HEAVY),
        ("tpch_style", TPCH_STYLE),
        ("large_tokens", large.as_str()),
        ("many_columns", columns.as_str()),
        ("nested_functions", functions.as_str()),
        ("large_strings", strings.as_str()),
        ("many_numbers", numbers.as_str()),
    ];

    let mut tokenize = c.benchmark_group("tokenize_hotspots");
    tokenize.sample_size(20);
    tokenize.measurement_time(Duration::from_secs(4));
    for (name, sql) in inputs {
        tokenize.bench_with_input(BenchmarkId::from_parameter(name), &sql, |b, sql| {
            b.iter(|| dialect.tokenize(black_box(sql)).unwrap())
        });
    }
    tokenize.finish();

    let mut parse = c.benchmark_group("parse_hotspots");
    parse.sample_size(20);
    parse.measurement_time(Duration::from_secs(4));
    for (name, sql) in inputs {
        parse.bench_with_input(BenchmarkId::from_parameter(name), &sql, |b, sql| {
            b.iter(|| dialect.parse(black_box(sql)).unwrap())
        });
    }
    parse.finish();

    let tokens = dialect.tokenize(numbers.as_str()).unwrap();
    let mut guards = c.benchmark_group("parse_guard_overhead");
    guards.sample_size(20);
    guards.measurement_time(Duration::from_secs(4));
    guards.bench_function("default", |b| {
        b.iter(|| {
            Parser::with_source(
                black_box(tokens.clone()),
                ParserConfig {
                    dialect: Some(DialectType::PostgreSQL),
                    ..Default::default()
                },
                numbers.clone(),
            )
            .parse()
            .unwrap()
        })
    });
    guards.bench_function("disabled", |b| {
        b.iter(|| {
            Parser::with_source(
                black_box(tokens.clone()),
                ParserConfig {
                    dialect: Some(DialectType::PostgreSQL),
                    complexity_guard: disabled_guards(),
                    ..Default::default()
                },
                numbers.clone(),
            )
            .parse()
            .unwrap()
        })
    });
    guards.finish();
}

fn bench_validation_and_analysis(c: &mut Criterion) {
    #[cfg(all(feature = "semantic", feature = "generate"))]
    {
        use polyglot_sql::{
            analyze_query, validate_with_schema, AnalyzeQueryOptions, SchemaValidationOptions,
            ValidationSchema,
        };
        let schema: ValidationSchema = serde_json::from_value(
            serde_json::json!({"tables": [{"name":"t", "columns":[{"name":"x", "type":"INT"}]}]}),
        )
        .unwrap();
        let mut group = c.benchmark_group("validation_analysis");
        group.sample_size(10);
        for branches in [100, 200, 400] {
            let sql = vec!["SELECT k, n FROM s.t"; branches].join(" UNION ALL ");
            group.bench_with_input(
                BenchmarkId::new("analysis_union_all", branches),
                &sql,
                |b, sql| {
                    b.iter(|| {
                        analyze_query(
                            black_box(sql),
                            AnalyzeQueryOptions {
                                dialect: DialectType::DuckDB,
                                ..Default::default()
                            },
                        )
                        .unwrap()
                    });
                },
            );
        }
        for width in [100, 200, 400] {
            let sql = format!(
                "SELECT {} FROM t",
                (0..width)
                    .map(|i| format!("x + {i} AS c{i}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            group.bench_with_input(BenchmarkId::new("analysis_width", width), &sql, |b, sql| {
                b.iter(|| {
                    analyze_query(
                        black_box(sql),
                        AnalyzeQueryOptions {
                            schema: Some(schema.clone()),
                            dialect: DialectType::PostgreSQL,
                            ..Default::default()
                        },
                    )
                    .unwrap()
                });
            });
            group.bench_with_input(
                BenchmarkId::new("validation_width", width),
                &sql,
                |b, sql| {
                    b.iter(|| {
                        validate_with_schema(
                            black_box(sql),
                            DialectType::PostgreSQL,
                            &schema,
                            &SchemaValidationOptions {
                                check_types: true,
                                semantic: true,
                                ..Default::default()
                            },
                        )
                    });
                },
            );
        }
        group.finish();
    }
    #[cfg(not(all(feature = "semantic", feature = "generate")))]
    let _ = c;
}

fn bench_hana_nested_queries(c: &mut Criterion) {
    let mut group = c.benchmark_group("nested_query_dialects");
    for depth in [10, 20, 40, 80] {
        let mut sql = "SELECT 1".to_owned();
        for _ in 0..depth {
            sql = format!("SELECT ({sql})");
        }
        for kind in [DialectType::PostgreSQL, DialectType::HANA] {
            let dialect = Dialect::get(kind);
            group.bench_with_input(BenchmarkId::new(kind.to_string(), depth), &sql, |b, sql| {
                b.iter(|| dialect.parse(black_box(sql)).unwrap());
            });
        }
    }
    group.finish();
}

fn bench_hana_source_validation(c: &mut Criterion) {
    #[cfg(feature = "transpile")]
    {
        let options = polyglot_sql::TranspileOptions::strict();
        let mut group = c.benchmark_group("hana_source_validation");
        for (name, sql) in common::transpilation_queries() {
            group.bench_with_input(BenchmarkId::from_parameter(name), &sql, |b, sql| {
                b.iter(|| {
                    polyglot_sql::transpile_with_by_name(black_box(sql), "hana", "duckdb", &options)
                        .unwrap()
                });
            });
        }
        group.finish();
    }
    #[cfg(not(feature = "transpile"))]
    let _ = c;
}

criterion_group!(
    benches,
    bench_dialect_construction,
    bench_fresh_vs_reused_dialect,
    bench_tokenize_and_parse,
    bench_validation_and_analysis,
    bench_hana_nested_queries,
    bench_hana_source_validation
);
criterion_main!(benches);
