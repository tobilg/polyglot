# Changelog

All notable changes to this project are documented in this file.

The format is based on Keep a Changelog, and this project adheres to Semantic Versioning.

## [0.14.14] - 2027-01-02

### Added

- Rust's `SelectBuilder` now accepts aliased tables and subqueries as join
  targets through `.join_expr()`, `.left_join_expr()`, `.right_join_expr()`,
  `.full_join_expr()`, and `.cross_join_expr()`.
  ([#641](https://github.com/tobilg/polyglot/issues/641))
- Rust's `scalar(query)` helper wraps a query as a scalar subquery without
  an alias for use in comparisons, function arguments, and other expressions.
  ([#642](https://github.com/tobilg/polyglot/issues/642))
- Rust's `InsertBuilder` now supports MySQL's `ON DUPLICATE KEY UPDATE`
  through `.on_duplicate_key_update()`. Repeated calls append assignments.
  ([#643](https://github.com/tobilg/polyglot/issues/643))
- Teradata now parses conversion suffixes such as `amount (DECIMAL(10, 2))`
  as casts and recognizes `FORMAT`, `TITLE`, and `NAMED` phrases, including
  after `DATE` and `TIME`.
  ([#644](https://github.com/tobilg/polyglot/issues/644))
- Spark and Databricks now support a `WINDOW` clause on an entire `UNION`,
  `INTERSECT`, or `EXCEPT` when the last branch is parenthesized. A window
  after a bare `SELECT` still belongs to that branch.
  ([#671](https://github.com/tobilg/polyglot/pull/671))
- PostgreSQL now parses typed literals such as `int4 '7'`, `bool 'yes'`,
  and `TIME WITH TIME ZONE '12:34:56+05'`.
  ([#664](https://github.com/tobilg/polyglot/pull/664),
  [#673](https://github.com/tobilg/polyglot/pull/673))

### Changed

- Rust struct literals for `Union`, `Intersect`, and `Except` now require a
  `windows` field. Set it to `None` for queries without a `WINDOW` clause.
  Existing serialized expressions without this field still deserialize.
  ([#671](https://github.com/tobilg/polyglot/pull/671))
- Exhaustive Rust matches on `Expression` must now handle `TitlePhrase` and
  `NamedPhrase`. Both nodes are also available in Python.
  ([#644](https://github.com/tobilg/polyglot/issues/644))
- Dialects now share the recursive SQL transformation code, reducing the
  size of compiled libraries that include multiple dialects.
  ([#670](https://github.com/tobilg/polyglot/pull/670))

### Fixed

- A `UNION`, `INTERSECT`, or `EXCEPT` after an unaliased subquery in `FROM`
  or `JOIN` now applies to the enclosing query. Set operations also preserve
  `DISTRIBUTE BY`, `CLUSTER BY`, and `SORT BY` before `LIMIT`.
  ([#646](https://github.com/tobilg/polyglot/pull/646))
- PostgreSQL recursive CTEs now reject duplicate `SEARCH` or `CYCLE` clauses
  and require `SEARCH` to come first when both are present.
  ([#662](https://github.com/tobilg/polyglot/pull/662))
- BigQuery `SAFE_CAST` now translates to ClickHouse `TRY_CAST` for scalar
  targets. Array and map targets continue to use `CAST`.
  ([#647](https://github.com/tobilg/polyglot/pull/647))
- ClickHouse SQL now spells out `ALL` or `DISTINCT` for `INTERSECT` and
  `EXCEPT` so server defaults cannot change the number of duplicate rows.
  ([#648](https://github.com/tobilg/polyglot/pull/648))

#### PostgreSQL to ClickHouse

- Row comparisons now use tuples, and row-level `IS NULL` and `IS NOT NULL`
  check every field. A row with both null and non-null fields satisfies
  neither predicate.
  ([#649](https://github.com/tobilg/polyglot/pull/649))
- Array casts now convert individual elements. Array operations preserve
  dimensions, element order, and nulls, including in `ARRAY_REMOVE` and
  comparisons with `ANY` or `ALL`.
  ([#651](https://github.com/tobilg/polyglot/pull/651),
  [#652](https://github.com/tobilg/polyglot/pull/652),
  [#656](https://github.com/tobilg/polyglot/pull/656))
- JSON lookups now distinguish literal keys such as `'0'` from array indexes
  and JSON `null` from SQL `NULL`. Translation also covers JSON inspection,
  subscripts, nested paths, and top-level key existence tests.
  ([#653](https://github.com/tobilg/polyglot/pull/653),
  [#658](https://github.com/tobilg/polyglot/pull/658))
- Integer division now truncates correctly through nested expressions.
  Bitwise operations preserve signed widths, remainders by `-1` avoid
  overflow, and unused `CASE` branches no longer trigger integer division
  by zero.
  ([#663](https://github.com/tobilg/polyglot/pull/663),
  [#665](https://github.com/tobilg/polyglot/pull/665),
  [#666](https://github.com/tobilg/polyglot/pull/666),
  [#669](https://github.com/tobilg/polyglot/pull/669))
- Decimal literals retain their scale, including in `VALUES` rows.
  `TO_NUMBER` and `TO_CHAR` now translate simple numeric format masks.
  ([#661](https://github.com/tobilg/polyglot/pull/661))
- Escape strings, boolean literals, and `bytea` literals now preserve their
  values. Hex and Base64 conversions, `MD5`, trimming, and concatenation
  preserve PostgreSQL output. String positions and lengths now count
  characters, bytes, or bits according to the input type.
  ([#650](https://github.com/tobilg/polyglot/pull/650),
  [#659](https://github.com/tobilg/polyglot/pull/659),
  [#664](https://github.com/tobilg/polyglot/pull/664),
  [#667](https://github.com/tobilg/polyglot/pull/667),
  [#668](https://github.com/tobilg/polyglot/pull/668))
- `SPLIT_PART` now supports negative field indexes. Regular expressions
  support case-insensitive matching and capture groups. `REGEXP_REPLACE`
  honors the start position and occurrence and replaces only the first
  match by default.
  ([#654](https://github.com/tobilg/polyglot/pull/654),
  [#657](https://github.com/tobilg/polyglot/pull/657),
  [#672](https://github.com/tobilg/polyglot/pull/672))
- `TO_DATE`, `TO_TIMESTAMP`, and `TO_CHAR` now translate supported date
  and time formats, including ISO weeks and fractional seconds. Extracting
  fields from `TIMETZ` literals keeps local clock values separate from the
  UTC offset.
  ([#660](https://github.com/tobilg/polyglot/pull/660),
  [#673](https://github.com/tobilg/polyglot/pull/673))

## [0.14.13] - 2026-12-29

### Added

- The Rust builder now supports named parameters with `param("tenant_id")`
  (`:tenant_id`) and positional parameters with `placeholder()` (`?`).
  ([#637](https://github.com/tobilg/polyglot/issues/637))
- Rust builders for selects, set operations, updates, and deletes now accept
  expressions such as `.limit_expr(param("limit"))`. Selects and set
  operations also support `.offset_expr()`.
  ([#638](https://github.com/tobilg/polyglot/issues/638))
- Rust's `exists()` and `not_exists()` helpers turn queries into predicates
  without parsing SQL fragments.
  ([#639](https://github.com/tobilg/polyglot/issues/639))
- Rust builders and expressions now support `.to_dialect_sql(DialectType::TiDB)`
  and other target dialects. `.to_sql()` continues to generate generic SQL.
  ([#640](https://github.com/tobilg/polyglot/issues/640))

### Fixed

- BigQuery round trips now keep `IGNORE NULLS` and `RESPECT NULLS` on
  `ARRAY_AGG` when its argument is a scalar call such as `NULLIF` or `CONCAT`.
  ([#636](https://github.com/tobilg/polyglot/issues/636))
- TiDB SQL generation now preserves `DATETIME` and its fractional precision
  in expressions such as `CAST(x AS DATETIME(3))`.
  ([#640](https://github.com/tobilg/polyglot/issues/640))

## [0.14.12] - 2026-12-24

### Added

- Rust's `UpdateBuilder` and `DeleteBuilder` now support `.order_by()`,
  `.order_by_with_options()`, and `.limit()` for single-table MySQL writes.
  ([#626](https://github.com/tobilg/polyglot/issues/626))

### Changed

- The parser now represents dialect-specific date and time truncation calls
  as `DateTrunc` or `TimestampTrunc` nodes. AST visitors can access the value,
  truncation unit, and optional time zone. Round trips preserve BigQuery's
  `WEEK(MONDAY)` and PostgreSQL's third `DATE_TRUNC` argument.
  ([#627](https://github.com/tobilg/polyglot/issues/627))
- Rust code that constructs `DateTruncFunc` with a struct literal must now
  set `zone`, `original_name`, `original_unit`, and `inferred_type`. Use
  `DateTruncFunc::new(this, unit)` to default all four to `None`. Existing
  serialized expressions without these fields still deserialize.
  ([#627](https://github.com/tobilg/polyglot/issues/627))

### Fixed

- Standalone expressions that begin with a scalar subquery, such as
  `((SELECT 1)) + 1` and `(SELECT 1) IS NOT NULL`, now parse correctly.
  ([#629](https://github.com/tobilg/polyglot/issues/629))
- In Spark, Databricks, Hive, and generic SQL, `ORDER BY`, `LIMIT`, and
  `OFFSET` after an unparenthesized `FROM VALUES` now apply to the enclosing
  query, including when it combines results with a set operation.
  ([#630](https://github.com/tobilg/polyglot/pull/630))
- ClickHouse query parameters now accept keywords as names, including
  `{from:DateTime}` and `{using:UInt8}`. Map literals still parse as maps.
  ([#631](https://github.com/tobilg/polyglot/issues/631))
- DuckDB-to-DataFusion transpilation preserves fractional results when
  `/` divides two integers, including `7 / 2` and `COUNT(*) / 2`. For
  columns and simple aggregates with unknown types, the generated SQL
  checks the operand types before promoting integers to `DOUBLE`, so
  decimal and floating-point operands retain their precision.
  ([#632](https://github.com/tobilg/polyglot/issues/632))

## [0.14.11] - 2026-12-18

### Changed

- Rust code that constructs `LikeOp` with a struct literal must now set
  `prefix_not`. Use `false` for the previous behavior. Existing serialized
  expressions without this field still deserialize.
  ([#624](https://github.com/tobilg/polyglot/issues/624))

### Fixed

- Standalone expressions such as `((x)) * 2` and `((SUM(a))) * 2` now
  parse correctly. Nested queries and set operations retain their grouping.
  ([#623](https://github.com/tobilg/polyglot/issues/623))
- Predicates such as `NOT t.a LIKE 'x%'` and `NOT t.a ILIKE '%x%'` now
  expose their columns to AST traversal and rewrites, including inside
  `CASE` expressions. SQL generation preserves the scope of `NOT` with
  `ANY` and `ALL`.
  ([#624](https://github.com/tobilg/polyglot/issues/624))

## [0.14.10] - 2026-12-16

### Fixed

- SQL generation safely escapes line comments such as `--/*/` that previously
  caused a panic.
  ([#616](https://github.com/tobilg/polyglot/issues/616))
- MySQL transpilation preserves the requested `DATE_TRUNC` precision for
  year, quarter, month, week, day, hour, minute, and second.
  ([#617](https://github.com/tobilg/polyglot/issues/617))
- T-SQL and Fabric use `DATETRUNC(ISO_WEEK, x)` for Monday-based weeks,
  preserving the week boundary regardless of the server's `DATEFIRST` setting.
  ([#618](https://github.com/tobilg/polyglot/issues/618))
- T-SQL and Fabric expand select-list aliases in `GROUP BY` and in the
  `CASE` expressions generated for null ordering. Standalone `ORDER BY`
  keys can still use the alias.
  ([#619](https://github.com/tobilg/polyglot/issues/619))
- Native Rust builds with the default `stacker` feature avoid stack overflows
  when cloning deeply nested subqueries, including during `build_scope` and
  `analyze_query`.
  ([#620](https://github.com/tobilg/polyglot/issues/620))

## [0.14.9] - 2026-12-15

### Changed

- Rust scope construction and query analysis use less memory for long chains
  of set operations and deeply nested subqueries. Scopes share query nodes.
  The public fields `Scope.expression` and `SourceInfo.expression` now hold
  `ScopeExpression` handles. Match on `&*scope.expression`, clone the handle
  to share the tree, or use `(*scope.expression).clone()` for an independent
  `Expression`. Mutable access detaches the node. Constructors still accept
  an owned `Expression`.
  ([#614](https://github.com/tobilg/polyglot/issues/614))
- `analyze_query` now builds one lineage index for all branches of `UNION`,
  `INTERSECT`, and `EXCEPT`. This reduces memory allocations on long chains
  by avoiding repeated copies of each branch's nested scopes.
  ([#615](https://github.com/tobilg/polyglot/issues/615))

### Fixed

- DuckDB query analysis resolves filter and join references inside
  parenthesized branches of `UNION`, `INTERSECT`, and `EXCEPT`.
  ([#608](https://github.com/tobilg/polyglot/issues/608))
- DuckDB `columnUses` includes the keys from both sides of `USING` and
  `NATURAL` joins inside parentheses.
  ([#609](https://github.com/tobilg/polyglot/issues/609))
- DuckDB query analysis expands stars and traces columns to their base tables
  when a set operation in `FROM` has parenthesized branches, with or without
  a derived table alias.
  ([#610](https://github.com/tobilg/polyglot/issues/610))
- DuckDB subqueries in `FROM` can reference earlier tables without an explicit
  `LATERAL` keyword. Local names take precedence.
  ([#611](https://github.com/tobilg/polyglot/issues/611))
- With a schema, DuckDB query analysis distinguishes schema- and
  catalog-qualified function calls from methods on columns. Function
  qualifiers no longer appear as input columns or prevent star expansion.
  ([#612](https://github.com/tobilg/polyglot/issues/612))
- DuckDB accepts sample sizes without parentheses in `TABLESAMPLE`, including
  `TABLESAMPLE 10 PERCENT` and `TABLESAMPLE 10%`.
  ([#613](https://github.com/tobilg/polyglot/issues/613))
- CI compares downstream build time, memory and library sizes against the
  latest stable release tag on the same runner. Release builds use the
  preceding stable tag, and comparisons skip the commit under test.

## [0.14.8] - 2026-12-15

### Fixed

- DuckDB query analysis expands `*` and `table.*` over unaliased parenthesized
  joins. `USING` and `NATURAL` joins merge only the keys in their own group,
  preserving same-named columns from other tables.
  ([#603](https://github.com/tobilg/polyglot/pull/603))
- DuckDB query analysis uses `col0`, `col1`, and subsequent default names for
  `VALUES` columns without explicit aliases. Literal values no longer appear
  as upstream table columns.
  ([#603](https://github.com/tobilg/polyglot/pull/603))
- Column lineage traces `UNION ALL` queries with more than 64 operands back
  to their base tables. Query analysis also uses less memory when tracing
  long chains of set operations.
  ([#604](https://github.com/tobilg/polyglot/issues/604))
- Transpiling deeply nested queries for Hive, Spark, Databricks, T-SQL, and
  Fabric avoids stack overflows and excessive memory use when moving CTEs
  to the top level.
  ([#607](https://github.com/tobilg/polyglot/pull/607))

## [0.14.7] - 2026-12-14

### Fixed

- Release builds of `polyglot-sql` compile faster and produce smaller libraries
  than in 0.14.5 and 0.14.6. Transform callbacks now share a single mutable
  AST walker, avoiding duplicate code generation.
  ([#605](https://github.com/tobilg/polyglot/issues/605))

## [0.14.6] - 2026-12-10

### Added

- Rust callers can use `transform_all_pruned` to skip entire subtrees during
  an expression rewrite, for example to qualify columns outside a subquery.
  ([#591](https://github.com/tobilg/polyglot/issues/591))
- Column lineage reports query-level column uses on the root node. OpenLineage
  records resolved join keys, filters, grouping keys, window inputs, and sort
  keys as `INDIRECT` dependencies in the facet’s `dataset` field.
  ([#601](https://github.com/tobilg/polyglot/issues/601))

### Changed

- Release packaging limits compiler memory use on Linux and macOS. Publishing
  waits for all release builds to pass.

### Fixed

- SQLite-to-DuckDB translation preserves the `value` column of
  `generate_series`. ClickHouse-to-DuckDB translation preserves the `number`
  column and end-exclusive bounds of bounded `numbers` table functions.
  ([#593](https://github.com/tobilg/polyglot/issues/593))
- SQLite parsing rejects a parenthesized query immediately after `UNION`,
  `INTERSECT`, or `EXCEPT`, as SQLite requires.
  ([#594](https://github.com/tobilg/polyglot/issues/594))
- Snowflake `STRTOK_TO_ARRAY` translated to DuckDB treats each delimiter
  character as a separator and skips empty tokens.
  ([#595](https://github.com/tobilg/polyglot/issues/595))
- DuckDB lineage traces star projections through parenthesized joins and
  includes columns introduced by a later branch of `UNION ALL BY NAME`.
  This also applies to stars modified by `EXCLUDE` or `REPLACE`.
  ([#597](https://github.com/tobilg/polyglot/issues/597))
- DuckDB parses grouped `SEMI JOIN` and `ANTI JOIN` expressions with an
  aliased subquery on the left, and view definitions with parenthesized
  set-operation operands such as `CREATE VIEW v AS (SELECT 1) UNION ALL (SELECT 2)`.
  ([#598](https://github.com/tobilg/polyglot/issues/598), [#599](https://github.com/tobilg/polyglot/issues/599))
- DuckDB function arguments accept star modifiers in unpacked column lists,
  such as `hash(*COLUMNS(* EXCLUDE (a)))`.
  ([#600](https://github.com/tobilg/polyglot/issues/600))
- Native query analysis with the Rust `stacker` feature grows the stack during
  optimizer passes and scope construction for nested set operations on worker threads.
  ([#602](https://github.com/tobilg/polyglot/issues/602))

## [0.14.5] - 2026-12-07

### Added

- Query analysis reports which columns determine duplicate elimination. For
  `SELECT DISTINCT a, b` it reports both projections. For `SELECT DISTINCT ON (k)`
  it reports the key `k`. The TypeScript, Python, and Go SDKs expose the new
  `distinct` context. Rust callers matching `ColumnUseContext` exhaustively
  need to handle `Distinct`.
  ([#583](https://github.com/tobilg/polyglot/issues/583))
- Redshift query analysis recognizes PartiQL array iteration in `FROM`. In
  `FROM s.t o, o.items f`, the value of `f` traces to `s.t.items`, including
  through further iterations over nested arrays.
  ([#582](https://github.com/tobilg/polyglot/issues/582))
- Oracle parses and generates `DEFAULT ... ON CONVERSION ERROR` in `TO_DATE`,
  `TO_TIMESTAMP`, and `TO_TIMESTAMP_TZ`, including calls with a format model
  and a language parameter.
  ([#589](https://github.com/tobilg/polyglot/issues/589))

### Fixed

- Temporal casts transpiled to SQLite use its date and time functions,
  including casts inside window functions. SQLite-to-SQLite queries retain
  their native cast behavior.
  ([#571](https://github.com/tobilg/polyglot/pull/571))
- SQLite output for `DATEDIFF` and `DATE_DIFF` preserves operand order and
  counts calendar boundaries for supported units. For example, crossing
  midnight counts as one day. DuckDB positional parameters keep their
  original bindings.
  ([#572](https://github.com/tobilg/polyglot/pull/572))
- Snowflake `UNPIVOT` value columns trace to their inputs through CTEs and
  derived tables, including when a quoted value name differs from the
  generated label only by case. BigQuery rejects parameters in these
  column declarations.
  ([#584](https://github.com/tobilg/polyglot/pull/584))
- Query analysis traces columns through unnamed derived tables and positional
  column aliases. It respects input-column and projection-alias visibility
  for `DISTINCT` and resolves parenthesized `DISTINCT ON` keys by name or ordinal.
  ([#586](https://github.com/tobilg/polyglot/pull/586))
- MySQL `DATE_FORMAT` translates to `TO_CHAR` for PostgreSQL, Redshift, and
  Materialize. Formats such as `%Y-%m` and `%x-%v` preserve calendar months
  and ISO weeks, and literal text and apostrophes survive the conversion.
  ([#592](https://github.com/tobilg/polyglot/pull/592))
- Transpiling deeply nested CTEs no longer overflows the stack while copying
  the query for a transformation.
  ([#554](https://github.com/tobilg/polyglot/issues/554))
- Spark and Databricks schema validation checks that each `JOIN ... USING`
  key exists on both sides of the join. ClickHouse schema validation also
  checks column references in `PREWHERE`.
  ([#569](https://github.com/tobilg/polyglot/issues/569), [#570](https://github.com/tobilg/polyglot/issues/570))
- Lineage resolves qualified columns using the dialect’s identifier case rules.
  Snowflake also distinguishes quoted and unquoted CTE names during
  qualification, star expansion, and lineage tracing.
  ([#573](https://github.com/tobilg/polyglot/issues/573), [#576](https://github.com/tobilg/polyglot/issues/576))
- Tuple `IN` subqueries trace each compared output column. A correlated
  reference in a scalar subquery’s projection resolves to the nearest
  enclosing scope that declares its qualifier.
  ([#574](https://github.com/tobilg/polyglot/issues/574), [#575](https://github.com/tobilg/polyglot/issues/575))
- T-SQL accepts prefix projection aliases such as `SELECT [total] = a + b`,
  `INSERT` with omitted `INTO`, joined deletes with `DELETE FROM target FROM ...`,
  and `ALTER TABLE` statements that enable or disable constraints.
  ([#577](https://github.com/tobilg/polyglot/issues/577), [#578](https://github.com/tobilg/polyglot/issues/578))
- SQL Server `CREATE TABLE` preserves inline and table-level indexes, hash
  index bucket counts, `MASKED WITH`, `ENCRYPTED WITH`, `ROWGUIDCOL`, and
  `TEXTIMAGE_ON`.
  ([#579](https://github.com/tobilg/polyglot/issues/579))
- `CREATE TABLE` accepts Snowflake `CLUSTER BY` followed by `COMMENT` and
  column masking policies, PostgreSQL `TABLESPACE` and `ON COMMIT DROP`,
  Redshift `INTERLEAVED SORTKEY`, and Databricks table comments after
  `PARTITIONED BY` or `TBLPROPERTIES`.
  ([#580](https://github.com/tobilg/polyglot/issues/580))
- T-SQL generation doubles embedded quotes in Unicode string literals, so
  values such as `N'it''s'` round-trip correctly.
  ([#581](https://github.com/tobilg/polyglot/issues/581))
- Parenthesized column references such as `(explain + 1)` parse in dialects
  that allow `explain` as an identifier.
  ([#588](https://github.com/tobilg/polyglot/issues/588))
- DuckDB generation preserves the parentheses in one-item `IN` and `NOT IN`
  lists, keeping `a IN (b)` distinct from DuckDB’s containment test `a IN b`.
  ([#587](https://github.com/tobilg/polyglot/pull/587))
- DuckDB parses aggregate-local ordering in `LISTAGG(a, ',' ORDER BY b)`,
  including when reparsing SQL generated from `STRING_AGG`.
  ([#590](https://github.com/tobilg/polyglot/issues/590))

## [0.14.4] - 2026-11-23

### Added

- Snowflake wildcard projections support `ILIKE` patterns, including qualified
  stars such as `t.* ILIKE 'sales_%'`. Query analysis applies the pattern before
  `REPLACE` and `RENAME` when expanding known columns.
  ([#561](https://github.com/tobilg/polyglot/issues/561))

### Changed

- Query analysis uses less memory for chains of CTEs that repeatedly read the
  same columns and for wide unions over many CTEs.
  ([#555](https://github.com/tobilg/polyglot/pull/555))
- The Rust `transpile` feature now enables `semantic` so the transpiler can
  resolve operand types through CTEs and derived tables.
  ([#532](https://github.com/tobilg/polyglot/pull/532))
- Column-use facts inside a scalar subquery in the select list now identify the
  containing projection in `scopePath`. For example, a subquery in the second
  projection reports `root.expressions[1].subqueries[0]`.
  ([#562](https://github.com/tobilg/polyglot/issues/562))

### Fixed

- Generic `DATE_TRUNC` transpiles to Spark and Databricks `DATE_TRUNC` for
  `DAY`, `DD`, and sub-day units, including milliseconds and microseconds.
  Previously these units could produce `NULL` because the generated SQL used `TRUNC`.
  ([#531](https://github.com/tobilg/polyglot/pull/531))
- SQLite-to-DuckDB division preserves both integer and fractional results,
  including `7 / 2 = 3` and `7.0 / 2 = 3.5`.
  PostgreSQL-to-SQLite division preserves fractional results for known decimal
  operands, including columns projected through CTEs and derived tables.
  T-SQL-to-SQLite division respects the integer result types of `NULLIF` and
  `AVG` when their first argument is an integer.
  ([#532](https://github.com/tobilg/polyglot/pull/532))
- DuckDB-to-SQLite transpilation accepts both argument orders for `STRFTIME`
  and emits the format first. Positional parameters keep their original
  bindings when the arguments swap.
  ([#533](https://github.com/tobilg/polyglot/pull/533))
- Snowflake lineage traces wildcard inputs to `OBJECT_CONSTRUCT` and `HASH`
  back to their source columns, including qualified inputs such as `t.*`.
  ([#556](https://github.com/tobilg/polyglot/issues/556))
- Snowflake schema validation resolves columns through aliases on
  `TABLE(FLATTEN(...))` and `TABLE(SPLIT_TO_TABLE(...))`. Query analysis
  expands qualified stars over these functions in their declared column order,
  including in lateral queries without a supplied schema.
  ([#557](https://github.com/tobilg/polyglot/issues/557), [#567](https://github.com/tobilg/polyglot/issues/567))
- Snowflake query analysis folds unquoted column names and aliases to uppercase
  and preserves quoted names, so `id` and `"id"` retain distinct lineage through CTEs.
  ([#558](https://github.com/tobilg/polyglot/issues/558))
- Query analysis reports the input columns that `PIVOT` implicitly groups by,
  including when pivot values are determined dynamically.
  ([#559](https://github.com/tobilg/polyglot/issues/559))
- Snowflake and DuckDB `UNPIVOT` lineage distinguishes generated labels from
  values read from source columns. Query analysis also reports the implicit
  null filter when the operation excludes nulls.
  ([#560](https://github.com/tobilg/polyglot/issues/560))
- A merged `USING` key traces directly to the preserved side of a left or
  right outer join. Full outer joins retain both sources.
  ([#563](https://github.com/tobilg/polyglot/issues/563))
- Grouping validation accepts columns that order aggregate inputs, such as
  `LISTAGG(b, ',') WITHIN GROUP (ORDER BY a)`. For `GROUP BY ALL`, validation
  infers the grouping keys and flags ungrouped references in clauses such as `HAVING`.
  ([#564](https://github.com/tobilg/polyglot/issues/564), [#565](https://github.com/tobilg/polyglot/issues/565))
- Snowflake query analysis uses expression text for unaliased output headings
  and retains single quotes in headings generated from string-valued `PIVOT`
  labels. A plain `SELECT` preserves duplicate headings.
  ([#566](https://github.com/tobilg/polyglot/issues/566))
- With `check_types` enabled, schema validation detects column-count
  mismatches in `IN` and `NOT IN` subqueries, including a scalar compared
  with a two-column result. Row comparisons with matching widths remain valid.
  ([#568](https://github.com/tobilg/polyglot/issues/568))

## [0.14.3] - 2026-11-20

### Added

- Query analysis reports columns used as table-function arguments under the new
  `table_function_input` context. For Snowflake `LATERAL FLATTEN(input => t.items)`,
  the lineage of `VALUE` now records `FLATTEN` as the transformation on `t.items`.
  Rust callers matching `ColumnUseContext` exhaustively need to handle
  `TableFunctionInput`. The TypeScript, Python, and Go SDKs expose the new context.
  ([#553](https://github.com/tobilg/polyglot/issues/553))

### Fixed

- Catalog-qualified table references resolve against shorter names in the supplied
  schema. Validation reports unknown columns, and `SELECT *` inside a CTE
  retains lineage to the underlying table.
  ([#546](https://github.com/tobilg/polyglot/issues/546))
- A qualified star such as `t.*` in a `JOIN ... USING` traces the join key
  directly to `t`. An unqualified `*` retains the merged join key.
  ([#547](https://github.com/tobilg/polyglot/issues/547))
- Projected columns retain their output names and lineage through CTEs when the
  projection includes a line or block comment.
  ([#548](https://github.com/tobilg/polyglot/issues/548))
- Schema validation checks `PIVOT` and `UNPIVOT` operands against the input
  relation and resolves outer projections against the resulting columns.
  ([#549](https://github.com/tobilg/polyglot/issues/549))
- Schema validation preserves the case of quoted table and column names and
  applies the dialect’s case-folding rules to unquoted names, including in
  `INSERT` and `UPDATE` statements.
  ([#550](https://github.com/tobilg/polyglot/issues/550))
- Aggregate output lineage includes columns used to order the aggregate’s
  inputs, including DuckDB’s inline `ORDER BY` and Snowflake’s
  `WITHIN GROUP (ORDER BY ...)`.
  ([#551](https://github.com/tobilg/polyglot/issues/551))
- Query analysis reports the grouping columns inferred by `GROUP BY ALL` in
  DuckDB and Snowflake, including columns from expanded stars.
  ([#552](https://github.com/tobilg/polyglot/issues/552))

## [0.14.2] - 2026-11-18

### Fixed

- ClickHouse accepts `INSERT INTO ... FORMAT Values` headers without inline
  rows when data is supplied separately. Parsing preserves the structured
  `INSERT`, format spelling, column list, and statement boundaries.
  ([#530](https://github.com/tobilg/polyglot/issues/530))
- DuckDB generation uses `XOR(left, right)` for bitwise exclusive OR instead of
  `^`, which DuckDB interprets as exponentiation.
  ([#534](https://github.com/tobilg/polyglot/issues/534))
- Snowflake-to-DuckDB `GET` preserves zero-based JSON array indexes for numeric
  literals. Known native arrays receive the one-based offset required by
  DuckDB; native map keys retain their values.
  ([#535](https://github.com/tobilg/polyglot/issues/535))
- Snowflake-to-DuckDB `DATEDIFF` retains time components for hour, minute,
  second, millisecond, and microsecond units instead of truncating operands
  to dates before calculating the difference.
  ([#536](https://github.com/tobilg/polyglot/issues/536))
- Snowflake-to-DuckDB `DATEADD`, `TIMEADD`, and `TIMESTAMPADD` preserve `DATE`
  results for known `DATE` inputs when adding days, weeks, months, quarters,
  or years, instead of promoting the result to `TIMESTAMP`.
  ([#537](https://github.com/tobilg/polyglot/issues/537))
- Snowflake-to-DuckDB `CONCAT` and `CONCAT_WS` propagate SQL `NULL` arguments,
  including a NULL separator, rather than skipping them.
  ([#538](https://github.com/tobilg/polyglot/issues/538))
- Snowflake-to-DuckDB `LISTAGG` uses an empty separator when none is specified,
  including ordered, distinct, and windowed aggregates.
  ([#539](https://github.com/tobilg/polyglot/issues/539))
- Snowflake-to-DuckDB `REGEXP_LIKE` uses full-string matching through
  `REGEXP_FULL_MATCH`, preserving pattern flags instead of matching substrings.
  ([#540](https://github.com/tobilg/polyglot/issues/540))
- Snowflake-to-DuckDB `SUBSTR` and `SUBSTRING` treat a start position of zero as
  one, including dynamically computed positions.
  ([#541](https://github.com/tobilg/polyglot/issues/541))
- Snowflake-to-DuckDB `OBJECT_CONSTRUCT` omits entries whose key or value is
  SQL `NULL`, including dynamic keys and values, while retaining JSON null
  values and heterogeneous value types.
  ([#542](https://github.com/tobilg/polyglot/issues/542))
- Snowflake-to-DuckDB explicit string casts of known JSON expressions extract
  text instead of serializing JSON: strings lose their surrounding JSON quotes,
  and JSON null or missing paths produce SQL `NULL`.
  ([#543](https://github.com/tobilg/polyglot/issues/543))
- DuckDB generation maps Snowflake `TIMESTAMP_LTZ` and `TIMESTAMP_NTZ` aliases
  to supported types in column definitions, casts, and nested types. LTZ uses
  `TIMESTAMPTZ` without a precision modifier; NTZ uses `TIMESTAMP` and retains
  explicit precision. Default target timestamps use microsecond precision.
  ([#544](https://github.com/tobilg/polyglot/issues/544))
- Linux ARM64 FFI release builds split code generation and limit compiler
  concurrency to reduce peak memory usage while retaining ThinLTO.

## [0.14.1] - 2026-11-08

### Added

- Dedicated `Expression::Explain` AST nodes with structured statements or native
  inspection targets, ordered typed options, and execution-mode classification.
  TypeScript AST types and a Python `Explain` expression subclass expose the new
  representation.
  ([#524](https://github.com/tobilg/polyglot/issues/524))

### Changed

- Production playground builds load version-pinned WASM from jsDelivr with an
  UNPKG fallback instead of bundling the WASM asset. Startup verifies the engine
  version against the SDK; local development continues to use local WASM builds.
- `EXPLAIN` statements now produce `Explain` rather than `Describe` nodes.
  Consumers inspecting serialized AST kinds or matching Rust `Expression`
  variants exhaustively may need to update their code.

### Fixed

- `EXPLAIN` parsing and generation preserve command identity, native options,
  and the underlying statement, including DML. Execution classification
  distinguishes planning, target execution, existing-plan inspection, and
  unknown behavior. DuckDB's `ANALYZE FALSE` correctly counts as target execution.
  Cross-dialect conversions reject options or inspection targets that cannot
  retain their meaning. Schema-oriented `DESCRIBE` remains separate; planning
  classification is not a read-only guarantee.
  ([#524](https://github.com/tobilg/polyglot/issues/524))
- DuckDB-to-BigQuery transpilation preserves numbered parameter identities:
  `$1` becomes `@p1`, including repeated and out-of-order references. Callers
  bind values under the corresponding `p1`, `p2`, etc. names. Named parameters
  retain their names, anonymous-only queries remain positional, and mixed
  parameter styles return explicit errors instead of invalid or ambiguous SQL.
  ([#523](https://github.com/tobilg/polyglot/issues/523))
- DuckDB `DATE_TRUNC` and `DATETRUNC` convert to BigQuery's value-first argument
  order with unquoted canonical units and `WEEK(MONDAY)` for DuckDB weeks. Known
  `DATE` inputs are promoted to `DATETIME` to preserve the timestamp result.
  Dynamic or unsupported granularities report errors; strict mode also rejects
  unresolved operand types and truncation that depends on the session time zone.
  ([#523](https://github.com/tobilg/polyglot/issues/523))

## [0.14.0] - 2026-11-03

### Added

- `polyglot-sql-wasi`, an experimental WASI command exposing parse, generate,
  transpile, and format over JSON stdin/stdout. Build with `make build-wasi`
  and embed the portable module in a host such as Go with wazero 1.11 or newer.
  All dialects are included. Requests support up to 1536 JSON nesting levels;
  parsing rejects ASTs that would exceed that limit when sent back to generate,
  including deeper queries accepted by the core ClickHouse parser.
- Runnable Go/wazero and TypeScript/Node.js WASI examples with CI checks,
  a protocol and integration guide, and tested WASI release assets with SHA-256
  checksums.
- Parsing and generation for ClickHouse pipe queries, stream watermarks, and
  `LIMIT AFTER`/`UNTIL` boundaries; Trino query-local SQL routines; DuckDB
  nearest joins; Hive/Spark multiple inserts; and Doris match predicates with
  analyzer selection. Unsupported target dialects report conversion errors.
- Python expression subclasses and type stubs for the ten new AST variants,
  including `PipeQuery`, `MultiInsert`, `WithFunction`, and `DorisMatch`.

### Changed

- Rust parsing shares source text for token ranges, and AST JSON decoding avoids
  intermediate copies for standard inputs. AST diffing, type annotation,
  validation, and lineage reuse matching data and scope lookups.
- Python AST traversal uses immutable shared views instead of copying descendant
  subtrees. TypeScript read-only traversal avoids rebuilding containers, and
  `findFirst` stops visiting once it finds a match.
- Playground parsing, formatting, transpilation, validation, and lineage run in
  a Web Worker. Tabs ignore results from superseded requests or edited inputs,
  and lineage reuses its result to collect source tables.
- Public Rust AST types gain expression variants and fields for the new syntax,
  including join, DML, DDL, and refresh options. Callers constructing these types
  directly or matching enums exhaustively may need to update their code.
- Compatibility fixtures now target SQLGlot 30.27.0 and ClickHouse
  26.10.2.103-stable. Benchmark entry points share a locked environment with
  SQLGlot[c] 30.27.0, SQLFluff 4.5.0, SQLParse 0.6.1, and SQLOxide 0.61.1.
  Benchmark tooling now requires Python 3.10 or newer and includes SQLOxide on
  Python 3.14.

### Fixed

- WASI generation no longer overflows wazero's x86-64 call stack for deeply
  nested ASTs within the supported JSON depth limit.
- DuckDB 2.0 direct AST generation now emits `REGEXP_MATCHES` for partial
  regular expression predicates, preserving flags, negation, NULL behavior,
  and dynamic patterns.
  ([#521](https://github.com/tobilg/polyglot/pull/521))
- Explicit full-match regular expressions preserve options and lineage
  dependencies. Foreign targets without a verified mapping report unsupported
  instead of silently converting full matching to partial matching. Strict
  diagnostics recognize these predicates while qualified user-defined function
  calls retain their names.
  ([#521](https://github.com/tobilg/polyglot/pull/521))
- Oracle flashback queries now reject unsupported relation shapes before consuming
  the snapshot clause. Oracle SCNs reaching other dialects are reported through
  the unsupported-construct policy.
- Timestamp time travel generation now reports unsupported target syntax instead
  of emitting invalid `FOR TIMESTAMP AS OF` clauses, including for BigQuery and
  Snowflake. The generator raises in strict mode and emits a diagnostic comment
  in lenient modes. Existing source-time-zone checks, supported conversions, and
  native target time travel remain intact.
- Core verification includes Oracle flashback regressions for partition and
  subpartition selection, sampling order, aliases, and target-dialect policies.
- Dialect round trips retain additional table and column options, constraints,
  view properties, materialized-view refresh schedules, replacement keys, and
  structured update targets across MySQL, PostgreSQL, Oracle, ClickHouse,
  StarRocks, Spark, Databricks, and Snowflake.
- Literal and expression handling preserves Oracle alternative quotes,
  Hive/Spark escapes, PostgreSQL's internal `"char"` type, decimal precision,
  Trino temporal precision and time zones, SQLite operator grouping, and
  DuckDB regex, lambda, interval, and explicit sort semantics.
- Cross-dialect generation preserves date-format fields, filtered counts,
  array boundaries, NULL behavior, JSON key/index distinctions, and T-SQL
  pagination scope. Conversions that cannot preserve source semantics now
  report unsupported cases, including affected JSON, numeric, temporal, array,
  and locking operations.
- ClickHouse fixture extraction handles quoted SQL correctly and excludes
  vendor-marked negative tests from successful round-trip expectations.

## [0.13.5] - 2026-10-31

### Added

- Projection upstream references expose `pathTransformKind`, `pathFunctions`,
  and `pathWindow` across Rust, TypeScript, Python, and Go. These describe
  transformations through CTEs, derived tables, and set-operation branches;
  the projection's existing `transformKind` retains its meaning. Paths to the
  same source column merge their functions and strongest transform kind.
  ([#516](https://github.com/tobilg/polyglot/pull/516))

### Changed

- OpenLineage prepares and scopes each query once, then resolves all output
  columns against that shared scope.
  ([#512](https://github.com/tobilg/polyglot/pull/512))
- Rust callers constructing `ColumnReferenceFact` directly must supply the new
  path metadata fields. Shared Rust verification also includes the DuckDB
  decimal-precision regression suite.

### Fixed

- Star expansion applies `EXCEPT`/`EXCLUDE`, `REPLACE`, and `RENAME` throughout
  qualification, query analysis, lineage, and OpenLineage. Stars over CTEs,
  derived tables, `PIVOT`, and `UNPIVOT` expose their output columns; quoted
  modifier names retain dialect-specific case rules. ClickHouse pattern
  exclusions remain unexpanded and produce an OpenLineage warning.
  ([#516](https://github.com/tobilg/polyglot/pull/516))
- Query analysis and lineage resolve pivot aggregates and pivot fields, unpivot
  passthrough columns, ClickHouse `ARRAY JOIN` aliases, literal Snowflake
  `IDENTIFIER` table names, and lateral outer references. Traced constants no
  longer acquire spurious upstream columns, and path metadata respects nested
  query scopes and quoted function identities.
  ([#516](https://github.com/tobilg/polyglot/pull/516))
- DuckDB preserves leading-dot decimal literals, including trailing zeroes,
  signs, exponents, and maximum-precision fractions, without inserting a
  leading zero that changes inferred decimal precision.
  ([#508](https://github.com/tobilg/polyglot/pull/508))
- `QUALIFY` emulation reuses projected window results and preserves output
  names, correlated subqueries, `DISTINCT`, ordering, and row limits, including
  nested CTEs. `DISTINCT ON` runs after the qualification filter; unresolved
  wildcard outputs report errors. Redshift retains native `QUALIFY` syntax.
- `UNION BY NAME` conversion aligns known output names and fills missing
  columns with `NULL`, preserving branch-local ordering, limits, and anonymous
  parameter binding order. Unknown or ambiguous outputs report errors.
- MySQL generation preserves explicit and source-default NULL ordering for
  queries and windows, including aliases and known ordinal sort keys. Unsafe
  rewrites involving unresolved ordinals or `RANGE`/`GROUPS` frames report
  errors. StarRocks and Doris use native NULL-ordering syntax.
- Casts from other dialects to ClickHouse preserve nullable scalar values,
  including typed `NULL`, parameterized types, and wide or unsigned integers.
  Native ClickHouse casts retain explicit nullability, map keys stay
  non-nullable, and unsupported NULL container casts report errors in strict
  mode.

## [0.13.4] - Unreleased

### Changed

- Public Rust AST types now include `Lateral.column_aliases_quoted` and
  `key_parts` on `TableConstraint::PrimaryKey` and `TableConstraint::Unique`.
  Callers constructing these types directly may need to update struct literals
  or exhaustive matches. Older serialized ASTs remain readable; unquoted
  LATERAL aliases and simple unquoted constraint keys retain their existing
  JSON shape.
- Shared Rust verification and CI now run dedicated regression suites for
  DuckDB relation aliases, numeric exponent boundaries, query analysis,
  predicate grouping, DuckDB JSON arrows and lambdas, and quoted relation
  columns. Coverage also includes ordinality, quoted constraint keys, legacy
  AST JSON, and parser depth limits.

### Fixed

- Query analysis includes every base table in parenthesized join groups,
  including nested joins, CTE-backed members, and subqueries in join predicates.
  Aliased and re-aliased groups retain their scope boundaries and column aliases,
  without leaking internal relation names or duplicating predicate references.
  ([#491](https://github.com/tobilg/polyglot/pull/491))
- DuckDB accepts unreserved words such as `owned`, `match`, and `final` as
  explicit or implicit relation aliases on tables, subqueries, and table
  functions. Column alias lists, joins, correlated queries, and following
  clauses remain intact; ClickHouse still treats `FINAL` as a table modifier.
  ([#493](https://github.com/tobilg/polyglot/pull/493))
- Numeric tokenization only consumes an exponent marker and optional sign when
  exponent digits follow. Compact expressions such as `CASE WHEN TRUE THEN
  13END` no longer lose the start of `END`, while valid scientific notation
  continues to parse correctly.
  ([#495](https://github.com/tobilg/polyglot/pull/495))
- SQLite and PostgreSQL bitwise operators use their shared left-associative
  precedence tier, including PostgreSQL `#` XOR while retaining `^` as
  exponentiation. Cross-dialect generation groups operands where precedence
  differs, and bitwise shifts participate in dialect transformations.
  ([#500](https://github.com/tobilg/polyglot/issues/500))
- SQLite concatenation and JSON arrows (`||`, `->`, and `->>`) share the correct
  precedence above multiplication. Parsing and cross-dialect generation preserve
  their grouping with arithmetic, unary operators, `COLLATE`, and other JSON
  extractions, without interpreting SQLite JSON arrows as lambdas.
  ([#501](https://github.com/tobilg/polyglot/issues/501))
- SQL generation preserves boolean operand grouping in comparisons, `IS NULL`,
  truth tests, `IS JSON`, and `IS [NOT] DISTINCT FROM`, including expressions
  constructed through the AST builder. Prefix `NOT` and nested boolean
  connectors no longer change the meaning of the generated predicate.
  ([#497](https://github.com/tobilg/polyglot/pull/497))
- ClickHouse accepts operand-position `NOT` with its native comparison
  precedence, preserving surrounding operands and following clauses. Negated
  `LIKE`/`ILIKE` predicates retain quoted identifiers and query-analysis
  references, and transformed `notLike` expressions round-trip consistently.
- DuckDB distinguishes JSON extraction arrows from lambdas using the function
  argument context. Dynamic and list-valued paths, nested lambdas, `COLUMNS`,
  schema-qualified calls, and receiver-style list operations retain their
  meaning. JSON `->` and scalar `->>` keep their distinct precedence, computed
  paths and mixed extraction chains; generation groups arrow operands where
  needed. Parenthesized lambdas respect parser depth limits.
  ([#499](https://github.com/tobilg/polyglot/pull/499))
- DuckDB casts accept JSON-arrow operands, including computed paths and nested
  casts. Nested cast expressions isolate and restore the surrounding JSON-path
  context, preserving the `AS` type separator, subsequent arrows, and following
  query clauses.
- LATERAL relation and column aliases preserve spaces, case, escaped quotes,
  and explicit or implicit `AS` through parsing, generation, and AST JSON
  round trips. Complete quoted names such as `"items(1)"`, `"items DESC"`, and
  `"value ASC"` remain single identifiers in declarations and references rather
  than being interpreted as index-prefix or ordering syntax.
  ([#506](https://github.com/tobilg/polyglot/pull/506))
- `LATERAL UNNEST ... WITH ORDINALITY` emits ordinality only once when both the
  LATERAL wrapper and the inner function carry the flag, including older ASTs.
- Quoted `PRIMARY KEY` and `UNIQUE` column names remain separate from index
  prefix lengths and sort modifiers. Names containing parentheses or ending in
  `ASC`/`DESC` retain their full spelling, while MySQL prefix/order syntax,
  SQLite primary-key ordering, Spark/Hive normalization, and Databricks
  `TIMESERIES` keys preserve their behavior. Legacy ASTs with encoded index
  suffixes remain supported.
- TypeScript SDK `addWhere`, numeric `setLimit`, and numeric `setOffset` throw
  operation-specific errors when WASM cannot deserialize or transform the AST,
  instead of silently returning the original query without the requested
  clause. Failed mutations leave the input AST unchanged.
  ([#503](https://github.com/tobilg/polyglot/pull/503))

## [0.13.3] - 2026-10-09

### Added

- Optional Python integration tests compare DuckDB integer-division queries
  with generated DataFusion SQL in both engines, in default and strict modes.
  Coverage includes nested expressions, decimal operands, large integers,
  numeric casts, zero divisors, and NULL values.

### Changed

- Routine Rust verification now runs the MOD precedence regression suite.

### Fixed

- DuckDB integer `//` now lowers for the DataFusion target as
  `a / NULLIF(b, 0)`. DataFusion's `/` already truncates integer operands
  toward zero and performs float division on a floating operand, so the
  result matches DuckDB, including `NULL` on a zero divisor, for resolved
  numeric operands. Unresolved columns and function return types report an
  error in both default and strict modes; explicit numeric casts remain
  supported. Decimal operands use floating arithmetic. Nested DuckDB `/`
  expressions retain floating division through functions, casts, and CASE,
  including column operands and user-written `NULLIF` divisors. Numeric casts
  from known fractional operands to integers inside `//` round as in DuckDB.
- `MOD(a, b)` lowered to the infix `%` operator keeps the call's grouping
  under arithmetic and unary operators, including nested calls and bitwise
  arguments. DataFusion, which has no `MOD` function, renders `%` as well.
- Infix integer division preserves operand grouping, including
  `100 // MOD(7, 4)` and integer-division functions lowered to `//` or `DIV`.
- Arithmetic expressions explicitly group bitwise operands to preserve
  precedence across dialects.

## [0.13.2] - 2026-10-08

### Changed

- Routine Rust verification now includes dedicated DuckDB integer-division and
  `ORDER BY ALL` regression suites.
- Changelog version headings now link to comparisons against the preceding
  release tag.

### Fixed

- DuckDB `//` parses as a single integer-division operator with the correct
  precedence and round-trips without becoming two division operators.
  Cross-dialect conversions preserve integer truncation, fractional results
  for floating-point and decimal operands, and `NULL` on division by zero,
  including nested expressions and typed function arguments. SQLite uses
  integer arithmetic and a truncating cast to preserve large-integer precision.
  Unresolved operand types and unsupported integer-division targets report errors.
  ([#484](https://github.com/tobilg/polyglot/pull/484))
- `ORDER BY ALL` expands to positional sort keys for targets without native
  support, including compound and parenthesized queries, while retaining native
  syntax for supported DuckDB, Snowflake, ClickHouse, Spark, and Databricks
  queries. Sort direction and NULL ordering are preserved. Conversions requiring
  expansion reject unknown projection widths (`*`, nested `COLUMNS(...)`, or
  `UNION BY NAME`) and incompatible MySQL NULL ordering. Snowflake aggregate projections
  use positional ordering. The `ALL` keyword remains distinct from ordinary
  identifiers through column renaming, identifier quoting, and AST JSON round
  trips. Ordering on parenthesized queries now participates in dialect and
  NULL-ordering transformations.
  ([#485](https://github.com/tobilg/polyglot/pull/485))
- `DISTINCT ON` emulation resolves positional sort keys to their projected
  expressions before constructing the ranking window, including keys expanded
  from `ORDER BY ALL` for targets with native `ALL` support. Sort keys that
  would require nesting window functions report an unsupported conversion.
  ([#485](https://github.com/tobilg/polyglot/pull/485))
- macOS Python wheel builds no longer depend on successful `sccache` remote-cache
  initialization. Explicit stable Rust setup and a best-effort Rust artifact
  cache prevent cache failures from interrupting wheel builds.

## [0.13.1] - 2026-09-30

### Fixed

- Compound queries now attach trailing `FETCH FIRST/NEXT` to the complete
  `UNION`, `INTERSECT`, or `EXCEPT` result and preserve `PERCENT`, `WITH TIES`,
  offsets, and branch-local limits through parsing and generation. Percentage
  limits also survive set-operation wrapping for T-SQL. Existing bare-count
  AST fields and JSON remain unchanged; metadata-bearing compound limits use
  the existing `Limit` and `Fetch` expression variants. Unsupported percentage
  and ties conversions are reported through the configured unsupported policy.

- Oracle: `LIMIT` is now rendered as `[OFFSET n ROWS] FETCH FIRST m ROWS ONLY`
  by the generator itself, driven by `GeneratorConfig::limit_fetch_style`
  (Oracle now defaults to `LimitFetchStyle::FetchFirst`). This covers ASTs built
  with the builder or generated without `transpile`, as well as subqueries, CTEs,
  `INSERT ... SELECT`, and set operations that previously kept `LIMIT`.
  `LIMIT ALL` / `LIMIT NULL` are dropped instead of becoming `FETCH FIRST ALL`,
  and T-SQL `TOP n [PERCENT] [WITH TIES]` maps to the equivalent `FETCH FIRST`.
  T-SQL's `limit_fetch_style` is now `Top`, matching its existing output.
  An explicit `FetchFirst` config takes precedence over dialect-specific
  LIMIT/OFFSET rendering (e.g. Presto/Trino `OFFSET n LIMIT m`), except on
  T-SQL/Fabric, which keep their TOP / `OFFSET ... FETCH NEXT` output.
  ([#480](https://github.com/tobilg/polyglot/issues/480))
- Set operations: a branch-local row limit that renders as a trailing clause
  (e.g. T-SQL `SELECT TOP 5 ...` in a `UNION` branch transpiled to `LIMIT` or
  `FETCH FIRST`) is now parenthesized, so it no longer limits the whole set
  operation. SQLite, which rejects parenthesized operands, gets
  `SELECT * FROM (...)` instead. Operands wrapped in comments (e.g. a comment
  before `UNION ALL`) are grouped the same way, with the comment kept outside
  the parentheses.

## [0.13.0] - 2026-09-24

### Added

- SAP HANA dialect support across Rust, TypeScript/WASM, Python, FFI, Go, and
  the playground, with a `dialect-hana` feature included in `all-dialects`.
  Native parsing and generation cover HANA types and functions, row/column
  tables, partitioning and storage clauses, `UPSERT`, `CALL`, hierarchy queries,
  JSON/XML result serialization, query hints, regex syntax, and locking clauses.
  Shared AST nodes retain source semantics through traversal and JSON round trips;
  cross-dialect conversions reject constructs whose semantics cannot be preserved.
  ([#469](https://github.com/tobilg/polyglot/pull/469))
- Vertica dialect support across the same APIs and playground, with a
  `dialect-vertica` feature included in `all-dialects`. Native coverage includes
  Vertica numeric defaults, arrays/sets/rows, zero-based subscripts,
  `USING PARAMETERS`, `TIMESERIES`, `MATCH`, partitioned `LIMIT`, projections,
  segmentation, `KSAFE`, epoch queries, and native casts and functions.
  Supported conversions preserve array bounds, NULL ordering, aggregate filters,
  and statement-clock semantics; unsupported conversions report errors instead
  of silently changing behavior. ([#468](https://github.com/tobilg/polyglot/pull/468), [#467](https://github.com/tobilg/polyglot/issues/467))
- Rust `transform_all` for complete, iterative, bottom-up AST transformation.
  It visits every expression covered by the read-only walkers, including typed
  function arguments and clause expressions, without cloning subtrees.
  Each original node is visited once, and callback errors propagate immediately.
  ([#475](https://github.com/tobilg/polyglot/issues/475))
- Athena, Presto, and Trino `TO_ISO8601` conversion to DuckDB for verified input
  types. Dates and supported unzoned Athena/Trino timestamp precisions have exact
  translations; permissive mode also supports normalized timestamp formatting
  and UTC output for zoned values. Strict mode rejects conversions that cannot
  preserve source precision or time-zone semantics, and unresolved types or
  unsupported precision still produce errors. ([#466](https://github.com/tobilg/polyglot/issues/466))
- Python expression classes and stubs for `Upsert`, `StorageProperty`,
  `Hierarchy`, `ViewParameter`, `Call`, and `Vertica`. The TypeScript SDK's
  `isQuery` guard recognizes `UPSERT`.

### Changed

- Public Rust AST enums and structs include new dialect syntax, type variants,
  and source-semantics fields. Callers using exhaustive enum matches or struct
  literals may need to update them. Shared optimizers and AST helpers preserve
  the new metadata and qualified function names.
- AST rename and replacement helpers use complete expression traversal while
  retaining their embedded-wrapper callbacks. Existing `transform`,
  `transform_map`, and `transform_owned` keep their selective traversal behavior
  for compatibility; use `transform_all` when complete coverage is required.
  ([#475](https://github.com/tobilg/polyglot/issues/475))
- Read-only AST walkers avoid constructing child paths, and dialect rewrites
  share an iterative traversal engine for common nodes. HANA compatibility
  checks inspect AST syntax and types directly, eliminating duplicate SQL
  generation during validation.
- Latency and allocation benchmarks share SQL inputs and cover nested HANA
  parsing and HANA-to-DuckDB transpilation. A manual DuckDB execution benchmark
  covers Vertica array conversion. Routine Rust verification now runs the dialect
  matrix, and feature-gate checks cover both new dialects.
- Three incorrect SQLGlot BigQuery-to-DuckDB expectations are narrowly excluded
  because they narrow BigQuery `NUMERIC(38, 9)` to DuckDB's default
  `DECIMAL(18, 3)`. Native execution regressions cover precision preservation
  and both rounding modes. ([#479](https://github.com/tobilg/polyglot/issues/479))

### Fixed

- Snowflake `PIVOT`/`UNPIVOT` over CTEs no longer causes recursive lineage
  analysis or stack overflow. Star expansion remains conservative when a source
  changes its output columns. ([#470](https://github.com/tobilg/polyglot/issues/470))
- Schema validation resolves `VALUES` sources, including Snowflake `COLUMN1`
  and PostgreSQL `column1` defaults, explicit column aliases, and quoted names.
  ([#471](https://github.com/tobilg/polyglot/issues/471))
- `LATERAL` validation resolves preceding sources and chained lateral queries
  without admitting forward references, self-references, or unrelated CTEs.
  ([#472](https://github.com/tobilg/polyglot/issues/472))
- CTE type inference only pre-binds recursive anchors when recursion is enabled
  by the query or dialect. Non-recursive CTEs can reference a same-named physical
  table without incorrectly narrowing the inferred output type.
  ([#473](https://github.com/tobilg/polyglot/issues/473))
- Schema validation checks `INSERT ... SELECT` source queries and their CTEs,
  keeping source and target scopes separate and avoiding duplicate diagnostics
  for leading CTEs. ([#474](https://github.com/tobilg/polyglot/issues/474))
- AST column renaming and replacement reach arguments of typed functions such
  as `INSTR`, `NVL2`, `LAST_DAY`, `YEAR`, and `STARTS_WITH`, including deeply
  nested expressions. ([#475](https://github.com/tobilg/polyglot/issues/475))
- BigQuery `DATE(timestamp, time_zone)` conversion to DuckDB preserves timestamp
  instants, BigQuery's UTC default, named time zones, and literal numeric offsets
  without depending on DuckDB's session time zone.
  ([#476](https://github.com/tobilg/polyglot/issues/476))
- BigQuery variable interval amounts generate valid parenthesized DuckDB SQL,
  and functions inside intervals are transformed before the enclosing date
  arithmetic. ([#477](https://github.com/tobilg/polyglot/issues/477))
- BigQuery named query parameters parse as parameters rather than columns and
  generate DuckDB `$name` placeholders instead of `ABS(name)`. Quoted names,
  field access, array subscripts, and `IN UNNEST` are supported while retaining
  other dialects' `@` absolute-value behavior.
  ([#478](https://github.com/tobilg/polyglot/issues/478))
- BigQuery-to-DuckDB transpilation preserves explicit decimal precision and
  scale and maps bare `NUMERIC`/`DECIMAL` to `DECIMAL(38, 9)`, including in
  `ROUND`, safe casts, nested types, and table definitions. BigQuery's restriction
  on parameterized cast targets is applied during BigQuery SQL generation,
  without discarding precision from the shared AST.
  ([#479](https://github.com/tobilg/polyglot/issues/479))
- CommonJS SDK builds defer the WASM startup call until after instantiation
  and export binding, avoiding calls to unavailable `__wbindgen_start` exports.

## [0.12.1] - 2026-09-21

### Added

- Documentation of set-operation output typing, including dialect-specific
  coercion rules and conservative inference limits.

### Changed

- JavaScript workspace tooling now requires pnpm 12. All six pnpm CI jobs use
  `pnpm/setup@v3` with pnpm 12.4.2, Node.js 24, and frozen-lockfile installs.
  Dependency installation runs explicitly before SDK build commands.
- Two incorrect SQLGlot Presto-to-DuckDB fixture expectations are narrowly
  excluded because they discard NULL winning values or replace missing regex
  matches with empty strings. Native regressions cover the corrected behavior.
  ([#463](https://github.com/tobilg/polyglot/issues/463), [#464](https://github.com/tobilg/polyglot/issues/464))

### Fixed

- Query analysis and scoped type annotation resolve `UNION`, `INTERSECT`, and
  `EXCEPT` output types from both aligned branches, including `BY NAME`,
  `CORRESPONDING`, nested operations, CTEs, derived tables, scalar subqueries,
  and query-backed arrays. Mixed Snowflake INTEGER/FLOAT outputs report FLOAT;
  combined `castType` is retained only when both branches agree on an explicit
  cast matching the result type. Dialect-specific rules preserve decimal and
  nested-type information where supported and leave uncertain or mode-dependent
  types unresolved. ([#454](https://github.com/tobilg/polyglot/issues/454))
- Query analysis leaves unknown type hints unset instead of reporting `UNKNOWN`,
  rejects multi-column scalar-subquery type inference, and renders ClickHouse
  type hints without adding implicit `Nullable` wrappers. ([#454](https://github.com/tobilg/polyglot/issues/454))
- `MAX_BY` and `MIN_BY` transpilation to DuckDB preserves `FILTER` and other
  aggregate modifiers, including in windowed expressions. ([#462](https://github.com/tobilg/polyglot/issues/462))
- Two-argument Athena, Presto, and Trino `MAX_BY`/`MIN_BY` calls translate to
  DuckDB `ARG_MAX_NULL`/`ARG_MIN_NULL`, preserving a NULL value when its ordering
  key wins instead of skipping that row. ([#463](https://github.com/tobilg/polyglot/issues/463))
- Athena, Presto, and Trino `REGEXP_EXTRACT` transpilation to DuckDB distinguishes
  missing matches or capture groups (`NULL`) from successful empty matches by
  selecting the first `REGEXP_EXTRACT_ALL` result. ([#464](https://github.com/tobilg/polyglot/issues/464))
- Athena, Presto, and Trino `REGEXP_REPLACE` transpilation to DuckDB converts
  numbered capture references in literal replacements, preserves escaped literal
  characters and global replacement, and supports the two-argument removal
  form. Unsupported named or multi-digit references in literal replacements
  report an error. ([#465](https://github.com/tobilg/polyglot/issues/465))
- Athena, Presto, and Trino `TO_ISO8601` transpilation to DuckDB reports an
  unsupported-translation error instead of emitting a nonexistent DuckDB
  function. Source precision and time-zone semantics cannot be preserved by a
  generic formatting rewrite. ([#466](https://github.com/tobilg/polyglot/issues/466))
- pnpm 12 installs explicitly approve the required `esbuild`, `sharp`, and
  `workerd` build scripts. The standalone TypeScript example has its own
  `esbuild` approval and updated installation instructions.
- `make bump-version` uses native recursive pnpm versioning without triggering
  a dependency install through `exec`. It accepts the working-tree changes
  already made by Cargo and supports retrying the same version after a partial
  bump, while creating no Git commit or tag.

## [0.12.0] - 2026-09-18

### Added

- Per-call complexity guards for parsing, standalone data-type parsing,
  validation, schema validation, and query analysis. Rust adds `ParseOptions`,
  `parse_with_options`, `parse_one_with_options`, and
  `parse_data_type_with_options`; Python exposes keyword-only `complexity_guard`
  arguments, including on `parse_one(..., into=DataType)`. Analysis also accepts
  `options.complexityGuard`, but rejects supplying both forms in one Python call.
- FFI parsing entry points `polyglot_parse_with_options`,
  `polyglot_parse_one_with_options`, and `polyglot_parse_data_type_with_options`,
  preserving the existing no-options symbols. Go parsing methods accept optional
  `ParseOptions`; parsing, validation, schema validation, and analysis expose the
  shared guards. Analysis carries supplied limits through SQL rendering of facts.
- Declarative function catalogs through Rust's `FunctionCatalogSpec` and Python's
  `validate_with_schema(..., function_catalog=...)`, supporting overloads,
  variadic arities, and global/per-function case policies. Explicit catalogs
  replace the embedded name/arity catalog when `check_types=True`; native
  typed-function checks remain active. Invalid specifications are rejected.
- Public Python `TypedDict` contracts for analysis options/results, schema
  metadata, and function catalogs, plus wide-query validation/analysis benchmarks
  and regression coverage in existing Rust and SDK test files.

### Changed

- Opt-in semantic validation now reports correctness errors for invalid grouping
  (`E230`), aggregate placement/nesting (`E231`), and window placement/nesting
  (`E232`) in each query scope. These errors invalidate SQL even with
  `strict=False`. Quality hints remain warnings, with `W002` reserved for
  uncertain grouping; default syntax-only validation is unchanged.
- All seven Go complexity limits now use `GuardLimit`, replacing the remaining
  `*int` fields. Use `GuardLimit{}` for defaults, `NewGuardLimit(n)` for a bound,
  and `DisabledGuardLimit()` to disable a check. This is a source-breaking change
  for callers using pointer-valued limits. The updated Go SDK requires a matching
  native FFI library with the new parsing symbols.
- Rust callers constructing exhaustive `ValidationOptions`,
  `SchemaValidationOptions`, or `AnalyzeQueryOptions` literals must include
  `complexity_guard`; `..Default::default()` preserves existing behavior.
  An absent guard preserves dialect defaults, while an explicit guard object
  uses shared defaults for omitted limits. Raising or disabling limits does not
  increase stack space or provide a general time/memory budget.
- Parse/validation/analysis options, complexity guards, and schema metadata reject
  unknown fields, including nested schema keys. Python guard values reject
  booleans, floats, negative values, and out-of-range integers. Missing-column
  analysis dependencies retain best-effort source information but report
  `unknown` rather than `resolved` confidence.
- Feature-gate verification now includes additional T-SQL, Fabric, Snowflake,
  and semantic/generation combinations. SDK capability documentation and version
  references are synchronized with the new APIs and release.

### Fixed

- Caller-supplied EOF tokens are normalized before parsing, so terminated and
  unterminated token streams produce equivalent results. Tokens after EOF return
  an error at the offending token. Empty and EOF-only streams no longer panic
  in statement, standalone-type, or expression-fragment parsing. ([#450](https://github.com/tobilg/polyglot/issues/450))
- Unicode function names no longer panic during `WITH ORDINALITY` suffix checks;
  mixed-case suffixes remain supported, including directly constructed ASTs.
  Date/time format conversion uses UTF-8-safe traversal across shared generation
  and DuckDB, Snowflake, and Presto conversion paths, preserving Unicode literals
  without treating Unicode case-folding expansions as format directives.
  ([#451](https://github.com/tobilg/polyglot/issues/451), [#452](https://github.com/tobilg/polyglot/issues/452), [#453](https://github.com/tobilg/polyglot/issues/453))
- Query analysis propagates nullability through chained CTEs and derived tables,
  renamed and positional outputs, known stars, and set operations. It respects
  quoted names, CTE shadowing, expression results, and outer-join null extension,
  while keeping ambiguous, recursive, and otherwise indeterminate dependencies
  conservative. ([#455](https://github.com/tobilg/polyglot/issues/455))
- Python, FFI, and Go can override or disable individual parsing/analysis/
  validation limits without changing global defaults. Invalid guard payloads are
  rejected consistently, and validation reports guard exhaustion as diagnostics
  rather than silently ignoring overrides. ([#456](https://github.com/tobilg/polyglot/issues/456))
- Formatting preserves explicit `NULLS FIRST`/`NULLS LAST`, including nested,
  window, and aggregate ordering. Snowflake and DuckDB generation retain explicit
  clauses because their defaults are configurable; same-dialect operations no
  longer inject assumed Snowflake defaults into omitted clauses. Cross-dialect
  normalization remains separate. Incorrect reference-fixture expectations are
  narrowly excluded for the approved source/target cases. ([#457](https://github.com/tobilg/polyglot/issues/457))
- Schema validation resolves `ORDER BY` output aliases without falsely reporting
  ambiguous joined inputs, while preserving errors in the original projection.
  Lateral projection aliases, chained aliases, quoted outputs, and clause aliases
  follow dialect-specific visibility and input-column precedence. ([#458](https://github.com/tobilg/polyglot/issues/458), [#460](https://github.com/tobilg/polyglot/issues/460))
- Lambda parameters are bound lexically instead of treated as table columns,
  including typed/quoted parameters, nested shadowing, and struct-field access.
  Free captures still receive reference/type checks and source diagnostics.
  Analysis excludes lambda locals from physical dependencies and preserves
  array result types for higher-order array functions. ([#459](https://github.com/tobilg/polyglot/issues/459))
- Type validation uses scoped annotations through CTEs, derived tables,
  predicates, and DML instead of re-resolving columns against a flat schema.
  DML targets and references are checked independently of `check_types`, with
  pseudo-relations confined to their introducing clauses. Numeric predicate
  acceptance follows the dialect, and UNION BY NAME type checks align outputs
  by name, including nested operations, null padding, and known star expansion.
- Grouping and aggregate/window validation respects query boundaries, grouping
  aliases/ordinals/sets, declared PostgreSQL primary-key dependencies, and
  lambda-local variables, avoiding false errors from nested queries or windows.
- Schema validation parses input once, and analysis reuses lineage scope
  contexts across projections instead of repeatedly preparing whole queries.
  Internal fact extraction avoids unnecessary full-query AST copies while
  preserving public lineage output.
- Feature-specific imports and helpers are gated to their actual consumers,
  eliminating Rust warnings in supported feature combinations without broad
  warning suppression, including Fabric's internal T-SQL dependency.

## [0.11.0] - 2026-09-16

### Added

- Default-enabled, configurable parser-depth protection in the shared Rust core,
  exposed as `maxParserDepth` through TypeScript/WASM, FFI, Go, and Python's new
  `transpile(..., complexity_guard=...)` argument. Defaults are target-specific:
  1024 logical levels on native targets and 32 on WASM. Explicit overrides can
  raise or disable this check; other complexity limits remain independent.
  Raising or disabling the limit can permit stack exhaustion.
- Go's `GuardLimit`, `NewGuardLimit`, and `DisabledGuardLimit` distinguish an
  omitted parser-depth limit from an explicit value, including zero, or disabling
  the check. TypeScript/WASM preserves the same distinction between omitted or
  `undefined` limits and explicit `null` through both value and JSON transports.
- TypeScript AST utilities now expose `isExpressionType`, `ExpressionData`, and
  `ExpressionTypeOf` for variant-aware narrowing and payload access.

### Changed

- TypeScript `ParseResult` is now a discriminated success/failure union, with
  `Expression[]` on successful parses instead of `any`. `getExprType`,
  `getExprData`, and literal-tag `findByType` calls preserve concrete variant
  types; `ExpressionByKey` and `ExpressionInner` support unions of variant keys.
  `getExprData` returns `unknown` for an unnarrowed `Expression`, so callers must
  narrow before accessing payload fields. Dynamic or union-valued tags do not
  produce unsound type-guard narrowing.
- Rust callers constructing exhaustive `ComplexityGuardOptions` literals must
  include `max_parser_depth`; exhaustive `TokenizerConfig` literals must include
  `identifier_backslash_escapes`. Using `..Default::default()` preserves defaults.
- Deep-nesting integration tests now run in routine Rust verification and CI.
  Existing Rust and SDK test files cover the parser-depth options, quoted type
  fields, CTE type propagation, and TypeScript compile-time narrowing contracts.

### Fixed

- Parser loops now recognize explicit end-of-input consistently, preventing
  hangs on truncated SQL and unterminated delimiter-based constructs. The parser
  no longer repeatedly reparses the same prefix when distinguishing scalar and
  procedural `IF` forms, avoiding exponential backtracking on nested inputs.
- Long IF/unary chains now return a depth-guard error with default limits.
  Nested ARRAY type constructors are parsed iteratively while retaining their
  logical depth budget. Guard exhaustion cannot be hidden by speculative fallbacks.
- A trailing explicit EOF token no longer adds whitespace to raw multi-word
  `ALTER TABLE ... UNSET` clauses.
- Named data-type fields are generated as individual identifiers rather than raw
  SQL. STRUCT/ROW/Tuple/RECORD, UNION, and OBJECT fields now quote reserved words,
  whitespace, punctuation, and embedded delimiters using the target dialect's
  rules, including nested types and programmatically constructed ASTs. Parsed
  quoted names retain their escapes without changing the public string-based
  field representation; BigQuery always generates angle-bracket STRUCT syntax.
- Quoted-identifier backslash handling is now dialect-specific for BigQuery and
  ClickHouse, while Hive/Spark retain literal backslashes. DuckDB identifiers
  beginning with escaped double quotes are no longer mistaken for triple-quoted
  strings.
- Query analysis preserves cast-result types through chained CTEs and derived
  tables, with or without schema metadata, including renamed outputs, explicit
  CTE column lists, and star passthroughs. Qualification and type annotation use
  selected sources and genuine outer scopes instead of unrelated schema tables
  or unused CTE definitions, while retaining correlated scalar and lateral
  subquery resolution.
- Full lineage retains intermediate CTE and cast nodes and resolves explicit CTE
  column aliases by ordinal. Compact upstream references still identify base
  dependencies; a passthrough projection remains `direct` with no local
  `castType`, while `typeHint` reflects its resolved output type.
- Version consistency checks and `make bump-version` now share matching rules
  for single-line, multiline, reordered, and shorthand Rust dependency examples,
  plus the function-catalog README and Go release-tag example. Active references
  are synchronized to the workspace version without rewriting historical
  changelogs, benchmark versions, or unrelated dependency versions.

## [0.10.0] - 2026-09-14

### Added

- Query analysis now reports scoped, non-projection `columnUses` across Rust,
  Python, C FFI, Go, WASM, and TypeScript. Uses cover joins, filters, grouping,
  HAVING/QUALIFY, window partition/order/frame expressions, ordering,
  aggregate-local filters and ordering, and set-operation filter inputs without
  changing projection lineage. Facts include expression SQL, deterministic
  scope/expression paths, upstream references, confidence, and optional original
  source ranges, preserving repeated occurrences and conservative resolution.
- Schema-aware validation is now exposed in Python through
  `validate_with_schema`, C through `polyglot_validate_with_schema`, and Go
  through client and package-level `ValidateWithSchema` APIs. These use the same
  Rust validator as the existing WASM/TypeScript APIs and support optional type,
  reference, strict-syntax, and semantic checks. Python validation findings now
  also expose optional `start`/`end` source offsets.
- First-class signed 128-bit and unsigned 8-, 16-, 32-, 64-, and 128-bit integer
  types now work through parsing, nested type descriptors, builders, generation,
  annotation, validation, and serialized SDK ASTs. Supported dialect spellings
  include DuckDB `HUGEINT` and unsigned aliases, ClickHouse `Int128`/`UInt*`, and
  StarRocks `LARGEINT`.
- Regression coverage in existing Rust and SDK test files now exercises the
  new APIs and fixes, including the exact nested-scope, correlated-subquery,
  chained-CTE, and window-ordering validation examples from [#441](https://github.com/tobilg/polyglot/issues/441) and [#442](https://github.com/tobilg/polyglot/issues/442).

### Changed

- Rust callers using exhaustive `DataType` matches must handle `Int128` and
  `UInt8` through `UInt128`. Struct literals for `Array`, `ArrayConstructor`, and
  `TrimFunc` must initialize the new optional `inferred_type` field; `QueryAnalysis`
  literals must initialize `column_uses`. Older serialized payloads remain
  readable through defaults for the new fields.
- Schema-validation JSON options accept both snake_case and camelCase names for
  compound fields and reject unknown names instead of silently ignoring them.
- Source-range documentation now consistently identifies `start`/`end` as
  half-open Unicode-character offsets, not UTF-8 bytes or JavaScript UTF-16 code
  units. Token `line`/`column` coordinates retain their existing end-of-token
  cursor semantics.
- Rust feature-gate verification and CI now check each capability independently,
  plus representative dialect combinations, so Cargo feature unification cannot
  hide missing dependencies.

### Fixed

- DuckDB `MEDIAN` type inference now handles dedicated aggregate nodes and
  promotes integer inputs to `DOUBLE` and `DATE` inputs to `TIMESTAMP`, while
  retaining supported input types for other overloads.
- Array literals and `ARRAY`/`LIST` constructors now retain inferred element
  types. Array elements and all `CASE` result branches contribute to common-type
  inference, including nested arrays, so `UNNEST` can recover the correct element
  type. Parenthesized and comment-annotated expressions preserve their inner
  type in Rust and TypeScript helpers.
- `TRIM` nodes now retain inferred string types and annotate both their input
  and trim-character expressions, including nested calls.
- DuckDB `REGEXP_EXTRACT_ALL` now infers string-list or named-capture struct-list
  results from the selected overload, allowing `UNNEST` to expose the element
  type while leaving indeterminate overloads unresolved.
- DuckDB `EXTRACT` now reports `BIGINT` for integral date parts and `DOUBLE` for
  `epoch` and `julian`. `MONTHNAME`, `DAYNAME`, `ARRAY_TO_STRING`, and
  `ARRAY_TO_STRING_COMMA_DEFAULT` now infer string results without requiring
  schema metadata, with rules scoped to DuckDB.
- DuckDB `SUM` now uses its aggregate promotion rules: boolean and integer
  inputs through signed 128-bit and unsigned 64-bit produce `INT128`, unsigned
  128-bit and floating inputs produce `DOUBLE`, and decimal inputs widen to
  precision 38 while retaining scale. Signed/unsigned arithmetic and
  common-type coercion now distinguish overload binding from combination
  casting, including unsigned division and builder-created function nodes.
- DuckDB accepts supported unquoted keyword relation aliases such as `top`,
  `first`, `last`, `begin`, and `type` consistently across FROM/JOIN sources,
  derived tables, table functions, and VALUES, without consuming clause
  boundaries or changing T-SQL/Fabric `TOP` parsing.
- DuckDB projection aliases accept single-quoted strings after explicit `AS`
  and generate the target dialect's identifier quoting. Escaped names and
  comments are preserved; `AS ''` is treated as no effective alias, and implicit
  single-quoted aliases remain rejected.
- TypeScript AST walking and transformation no longer mistake data-type
  descriptors for expression nodes. Transform, clone, and remove operations
  preserve inferred-type metadata and scalar or null variant payloads.
- Parsed identifiers and column references now retain their original source
  spans, including quoted and qualified names, across serialized APIs.
  Identifier/column structural equality and optimizer identity keys ignore
  source locations, preserving simplification and subquery deduplication.
- Schema-aware validation now resolves references in their lexical scopes,
  including prior CTE outputs, alias shadowing, correlated subqueries, and
  window expressions, without leaking CTE declarations or non-lateral sources.
  Empty and wildcard column schemas remain open; complete schemas still reject
  unknown columns. Reference diagnostics identify the offending source token,
  preserve separate occurrences, and respect ambiguity and severity options.
- Query analysis now returns conservative facts for incomplete schemas and
  unresolved references instead of failing solely on qualification errors.
  Shared scope traversal covers scalar subqueries in join predicates, ordering,
  and QUALIFY while respecting relation boundaries.
- Rust `ast-tools` and `semantic` builds no longer depend implicitly on the
  `builder` or `generate` features. AST transforms and builders reuse a shared
  internal mutation module while public builder APIs remain feature-gated.
- Go native bindings retain typed pointers instead of converting stored
  `uintptr` values back to `unsafe.Pointer`, removing the vet warning while
  preserving C ABI layouts. Schema validation normalizes nil table/column
  slices without mutating caller data and requires the matching native library
  exporting `polyglot_validate_with_schema`.

## [0.9.2] - 2026-08-18

### Fixed
- DuckDB schema-aware validation, analysis, output discovery, and lineage now
  distinguish struct field access from table qualification. Direct struct
  columns and struct values emitted by `UNNEST` resolve their scalar field type
  and retain lineage to the physical source column, while genuinely unknown
  qualifiers remain errors.
- DuckDB aggregate parsing and discovery now cover the documented 1.4 LTS
  expression-level aggregate catalog and aliases consistently, including
  unordered `LIST`, `ARG_MAX_NULL`/`ARG_MIN_NULL`, `PRODUCT`,
  `HISTOGRAM_EXACT`, and the quantile and statistical aggregates. Compact query
  analysis classifies these calls as aggregations, aggregate-local modifiers
  remain intact, and existing quantile transpilation behavior is preserved.
- TypeScript AST walking, transformation, cloning, and removal now recurse into
  expressions nested inside serialized AST structs, including aggregate and
  query `ORDER BY` entries, joins, CTE bodies, and window definitions. Walker
  and transformer callbacks now cover the same nodes with stable parent, key,
  and index metadata.
- SQL generation now adds the parentheses required to preserve programmatically
  constructed boolean and arithmetic expression trees. Native and serialized
  builders retain nested operator precedence and the right-hand grouping of
  non-associative operators such as subtraction and division.

## [0.9.1] - 2026-08-14

### Added
- Rust AST consumers can use `get_output_column_names_for_dialect` to discover
  result columns with dialect-specific name-aligned set-operation semantics,
  while retaining the existing leftmost-branch fallback for indeterminate
  output shapes.

### Fixed
- Schema-aware analysis and lineage now resolve unqualified columns merged by
  `NATURAL JOIN`, including derived, chained, and outer joins, to their physical
  inputs and preserve their schema-derived types. Joins whose common columns
  cannot be established remain unexpanded.
- Anonymous derived tables now receive collision-free internal aliases during
  schema-aware qualification, so their projections retain physical upstream
  lineage and type hints without renaming physical tables or restructuring set
  operations.
- DuckDB and Snowflake `UNION [ALL] BY NAME` output discovery, ordinal lineage,
  resolution, nullability, and compact query analysis now align branches by
  column name instead of position. BigQuery name-aligned set operations now
  support `STRICT`, `INNER`, `LEFT`, `FULL [OUTER]`, explicit `ON` ordering, and
  `CORRESPONDING BY` normalization with dialect-aware identifier matching. The
  corrected behavior is reflected across Rust, Python, C FFI, Go, WASM, and
  TypeScript APIs.
- DuckDB `DATE_TRUNC` now infers its result from the temporal input overload:
  dates and timestamps produce timestamps with the appropriate timezone
  semantics, while intervals remain intervals. Specialized `COALESCE` nodes
  also infer their common argument type consistently.
- Aggregate discovery now uses one shared classifier across AST helpers,
  compact query analysis, semantic validation, dialect checks, OpenLineage, and
  planning. DuckDB `COUNT_IF`, `MEDIAN`, and `FIRST`, along with the other typed
  aggregate variants, are recognized consistently while scalar lookalikes and
  window-only functions remain excluded.

## [0.9.0] - 2026-08-11

### Added
- Rust, Python, Go, and TypeScript now share one builder feature set, including
  scalar and named-function helpers, query clauses, all join and set-operation
  variants, named windows, lateral views, hints, row locks, CTAS, INSERT,
  UPDATE, DELETE, and conditional MERGE actions.
- The versioned builder protocol now uses a typed, immutable
  `{ base, operations }` plan with typed operators, join kinds, and nested plans.
- A shared, immutable SQLGlot-compatible builder subset is now available in
  Python, Go, and TypeScript. Python exposes familiar module functions and
  `Expression` methods, Go provides idiomatic plan constructors with
  `Build`/`BuildSQL` terminals, and TypeScript exposes an additive `compat`
  namespace and `@polyglot-sql/sdk/compat` entry point.
- The C FFI and WASM layers now expose versioned, stateless builder-plan
  evaluators backed by the same Rust AST implementation.

### Changed
- Builder AST construction and mutation are centralized in a binding-neutral
  Rust engine shared by the native fluent API, serialized plans, and overlapping
  AST transforms.
- The existing TypeScript builder classes now adapt to the immutable shared plan;
  the duplicate stateful WASM builder implementation has been removed.
- Repeated Rust fluent clauses now append instead of replace. Rust callers that
  need replacement can use the corresponding `*_with_options` method and
  `ClauseOptions { append: false }`.
- Repeated list and predicate clauses append by default in every language.
  Callers can request replacement with `append = false` using each language's
  idiomatic options API.
- The TypeScript compatibility facade uses idiomatic camelCase method names.

### Fixed
- BigQuery-to-ClickHouse transpilation now preserves default UTC and
  microsecond semantics for supported `TIMESTAMP` calls and guards floating
  `SAFE_DIVIDE` results against non-finite values. Strict mode rejects dynamic
  or out-of-range timestamp cases, unresolved division types, and floating
  `ROUND` operations whose halfway behavior cannot be preserved.
- Supported Snowflake temporal `TO_CHAR` and one-argument `TRY_TO_DOUBLE` calls
  now lower to ClickHouse `formatDateTime` and nullable conversion functions.
  `TRY_TO_NUMBER` numeric arguments are parsed as precision and scale, while
  strict mode rejects unsupported format-model conversions, decimal
  `TRY_TO_NUMBER` conversions, and Snowflake `FLATTEN` table-function semantics.
- Snowflake-to-ClickHouse rewrites now preserve `REGEXP_LIKE` full-string and
  literal-flag behavior, exact interpolated `MEDIAN`, null-propagating
  `GREATEST`/`LEAST`, and supported decimal rounding modes. Strict mode rejects
  dynamic regex parameters, unresolved median types, and incompatible
  floating-point rounding.
- Snowflake current date/time rewrites retain supported precision in permissive
  ClickHouse output. Strict mode now reports source-session dependencies on
  `TIMEZONE` and `WEEK_START` for current temporal values and week truncation,
  without introducing a source-session API or silently assuming target
  settings.
- PostgreSQL, Redshift, and T-SQL integer division now lowers to ClickHouse
  `intDiv` with source-compatible widths and truncation. Strict mode rejects
  unresolved operands, incompatible decimal scale rules, and floating division
  that could replace source errors with non-finite ClickHouse results, while
  retaining safe statically known cases.
- T-SQL and Fabric `FLOAT` precision now maps to the correct target width:
  omitted precision and values from 25 through 53 use double precision, values
  from 1 through 24 use single precision, and `REAL` remains single precision.
  T-SQL/Fabric identity output preserves the declared precision.
- PostgreSQL JSON text extraction for ClickHouse now uses nullable
  `JSONExtract` results, preserving the distinction between missing or JSON-null
  paths and present empty strings. Object paths, array indices, nested `#>>`
  paths, and `JSON_EXTRACT_PATH_TEXT` use the appropriate ClickHouse path
  representation.
- Strict ClickHouse transpilation now diagnoses null-semantic dependencies for
  outer joins and empty-input-sensitive aggregates, naming the required
  `join_use_nulls = 1` and `aggregate_functions_null_for_empty = 1` settings.
  Permissive modes do not inject settings, while count-like aggregates, inner
  joins, and ClickHouse identity transpilation remain unaffected.
- Snowflake now treats unquoted `PRIOR` as an identifier outside `CONNECT BY`,
  including bare projections and qualified column or star access. Hierarchical
  `PRIOR` expressions remain contextual in Snowflake, while Oracle retains its
  broader operator behavior.
- Snowflake `SELECT` lists now accept a trailing comma before a closing
  parenthesis in CTEs and derived tables. Double commas and trailing commas in
  function argument lists remain rejected.

### Removed
- The unreleased nested `apply` builder-plan shape and stringly typed operator
  fields have been replaced by the final version 1 protocol without a legacy
  compatibility shim.

## [0.8.1] - 2026-08-05

### Fixed
- PostgreSQL boolean values referenced by aggregate `FILTER` predicates now
  become valid T-SQL/Fabric predicates, including derived `BIT` columns used
  directly or through `AND`/`OR`, instead of producing target error 4145.
- Grouped PostgreSQL `PERCENTILE_CONT` and `PERCENTILE_DISC` rewrites now retain
  unprojected grouping keys in a derived table while preserving projection
  aliases, `DISTINCT`, ordering, row limits, and collision-free generated names
  for T-SQL/Fabric.
- PostgreSQL `VALUES` operands in nested or multi-arm set operations once again
  become parenthesized T-SQL/Fabric derived tables after parser
  canonicalization, avoiding invalid `SELECT * FROM VALUES ...` output.
- T-SQL/Fabric binary literal parsing now accepts the valid empty `0x` value,
  and negated `LIKE` parse/transform/generate round trips preserve typed
  hexadecimal operands instead of dropping their `0x` prefixes.
- PostgreSQL temporal `TO_CHAR` rewrites now handle supported named day/month
  tokens, .NET time separators, quoted text, and backslash-escaped literals
  correctly for T-SQL/Fabric. Incompatible named or escaped numeric format
  models remain unchanged in default mode and fail safely in strict mode.
- Strict PostgreSQL-to-T-SQL/Fabric transpilation now rejects unsupported
  `SINH`, `COSH`, `TANH`, `ASINH`, `ACOSH`, and `ATANH` calls instead of
  emitting nonexistent target functions.
- Strict PostgreSQL-to-T-SQL/Fabric transpilation now rejects aggregates inside
  `LATERAL`/`APPLY` queries when an aggregate argument illegally mixes outer-
  and inner-scope column references, while preserving valid correlated forms.
- PostgreSQL `CONCAT_WS` now preserves null-separator semantics for
  T-SQL/Fabric by returning `NULL` when the separator expression is `NULL`
  rather than treating it as an empty string.
- Strict PostgreSQL `TO_DATE` rewrites now reject literal years outside the
  T-SQL/Fabric `DATE` range of 1 through 9999, while retaining supported
  boundary values and nonliteral inputs.

## [0.8.0] - 2026-08-04

### Added
- Set-operation lineage branch roots now expose structured metadata with the
  operator, original zero-based branch ordinal, and `ALL` flag across Rust,
  FFI, Python, WASM/TypeScript, and Go.
- Compact query analysis classifies set-operation branches as `value` or
  `filter` contributions.

### Changed
- OpenLineage generation now supports top-level set-operation queries. Both
  `UNION` inputs remain direct dependencies, while right-hand `EXCEPT` and
  `INTERSECT` inputs use indirect `FILTER` transformations. A shared input field
  can contain both transformations.
- Rust callers that construct `LineageNode` with a struct literal must
  initialize the new optional `set_branch` field.

### Fixed
- Partial set-operation lineage no longer compresses branch positions when one
  branch cannot be resolved, so surviving lineage nodes retain their original
  ordinal.

## [0.7.0] - 2026-08-03

### Added
- Column lineage can now target a zero-based output ordinal, including across
  `UNION`, `INTERSECT`, and `EXCEPT` branches whose output names differ. The
  ordinal APIs are available in Rust, Python, C, Go, WASM, and TypeScript, with
  schema-aware variants in every binding.
- New output-column inspection APIs preserve projection order, unnamed
  expressions, and unresolved qualified or unqualified wildcards. Returned
  metadata reports whether all output ordinals are known and can expand stars
  when schema metadata is supplied.
- Column-resolution failures now distinguish `not_found`, `indeterminate`, and
  `ambiguous` outcomes. Python exposes `ColumnResolutionError`, C uses stable
  status codes, Go provides `errors.Is`-compatible sentinels, and WASM/
  TypeScript return structured failure metadata.

### Fixed
- Positional lineage for set operations now keeps the resolvable branches when
  another branch has an unresolved wildcard, while still reporting an
  indeterminate result when no branch can establish the requested position.
- Name-based lineage no longer guesses when duplicate output aliases make the
  requested name ambiguous.

## [0.6.3] - 2026-08-02

### Added
- Oracle data types now have structured parsing and generation for numeric,
  character, temporal, interval, large-object, raw, and row-identifier types,
  including precision, scale, length semantics, and time-zone qualifiers.
  Compatible mappings are available for PostgreSQL, MySQL, T-SQL, and Fabric,
  while strict mode rejects lossy conversions.
- T-SQL, Fabric, MySQL, and SQLite now accept single-quoted select-list aliases
  with or without `AS` and emit the target dialect's identifier quoting. The
  syntax remains gated to dialects that support it.
- PostgreSQL parsing and generation now support `SET [LOCAL | SESSION] SESSION
  AUTHORIZATION`, `RESET SESSION AUTHORIZATION`, and role-membership
  `GRANT`/`REVOKE` statements without an `ON` clause. Statement boundaries and
  structured object-privilege grants are preserved.

### Fixed
- Schema-aware type annotation and lineage now propagate scalar element types
  from select-list and table-valued `UNNEST` expressions through CTEs and
  derived tables. Virtual aliases remain scope-local, so reused aliases in
  sibling CTEs cannot overwrite one another's inferred types.
- MySQL 8 functional index key parts now parse and generate structurally in
  table definitions, `ALTER TABLE ... ADD INDEX`, and standalone `CREATE
  INDEX` statements. Mixed column and expression parts, prefix lengths,
  `ASC`/`DESC`, unique indexes, and character-set introducers are preserved
  instead of rejecting the DDL or replacing expressions with `?`.
- PostgreSQL row-value equality against scalar subqueries now lowers to
  T-SQL/Fabric scalar `CASE` subqueries with correct true, false, and null
  behavior. Zero- and multi-row cardinality, query modifiers, explicit aliases,
  projection counts, and generated-alias collisions are handled correctly.
- CTE star expansion and lineage analysis now process every branch of nested
  `UNION`, `INTERSECT`, and `EXCEPT` expressions instead of only the leftmost
  branch, while retaining conservative behavior for recursive or unresolved
  references.
- PostgreSQL hexadecimal `bytea` literals now lower to T-SQL/Fabric binary
  literals, including empty values, embedded whitespace, and values passed to
  `SET_BIT`. Strict mode rejects malformed, odd-length, or unsupported escape-
  format literals instead of emitting incorrect SQL.
- PostgreSQL `TO_NUMBER` formats containing grouping separators or positional
  spaces are no longer translated to unsafe T-SQL/Fabric `TRY_CONVERT` calls.
  Default mode preserves the source function and strict mode rejects the lossy
  conversion, while simple supported formats still use `TRY_CONVERT`.
- T-SQL and Fabric generation now emits `LEN` rather than `LENGTH` for parsed
  length expressions, including Rust and WASM/TypeScript round trips.
- `SEED` and `REPEATABLE` can now be used as implicit table aliases in T-SQL
  and Fabric without breaking their existing `TABLESAMPLE` clause handling.
- PostgreSQL `date_part` second, millisecond, and microsecond fields over
  timestamp values now compose the complete seconds value when targeting
  T-SQL/Fabric, including fractional portions and timestamp-with-time-zone
  inputs.
- Parenthesized joined-table groups followed by `OUTER APPLY` now reparse
  correctly in T-SQL and Fabric, making generated join groups round-trip safe.
- PostgreSQL quantified comparisons against literal arrays now lower across
  the full operator set for T-SQL/Fabric: equality and inequality use
  `IN`/`NOT IN`, other `ANY`/`ALL` operators use boolean chains, and empty
  arrays produce the correct constant result. Typed values and null semantics
  are preserved, while dynamic arrays remain rejected.

## [0.6.2] - 2026-07-17

### Added
- TiDB parsing and generation now cover `AUTO_RANDOM` attributes, including
  shard/range parameters and executable comments; distributed table options
  such as `SHARD_ROW_ID_BITS`, `PRE_SPLIT_REGIONS`, and `AUTO_RANDOM_BASE`;
  placement and TTL options; their `ALTER TABLE` forms; and `SPLIT TABLE` and
  `FLASHBACK TABLE` statements. The structured AST is available consistently
  through the Rust, Python, C FFI, Go, WASM, and TypeScript parse/generate APIs.

### Changed
- CTE-heavy lineage now indexes each scope once and traverses stable scope IDs
  instead of repeatedly cloning nested CTE scope trees. The public `Scope` and
  lineage APIs remain unchanged, while benchmarks now cover flat, nested, and
  multiply referenced CTE shapes.
- Strict PostgreSQL/CockroachDB-to-T-SQL/Fabric transpilation now keeps the
  existing best-effort `VARCHAR(MAX)` conversion for column-to-text casts whose
  source type is unavailable, rather than rejecting otherwise valid queries.

### Fixed
- PostgreSQL-family parsing now accepts parenthesized `EXPLAIN` option lists,
  including comma-separated flags and values, while preserving parenthesized
  query bodies and normalizing `ANALYZE` consistently with the bare form.
- PostgreSQL compound intervals now retain all fields and lower through
  operand-aware `DATEADD` chains for T-SQL/Fabric, including fractional
  seconds, subtraction, and `TIME` wraparound. Strict mode rejects unresolved
  operand types and intervals that cannot be represented safely instead of
  emitting malformed or lossy SQL.
- PostgreSQL `MAKE_TIME` now lowers to `TIMEFROMPARTS` with fractional-second
  precision for T-SQL/Fabric. Single-value `CONCAT`/`CONCAT_WS` calls meet the
  target minimum arity, and mixed-type `||` operands are converted to strings
  before using T-SQL concatenation.
- PostgreSQL SQL/JSON constructors and aggregates now translate `RETURNING`
  clauses to compatible T-SQL/Fabric output: native JSON return types are
  omitted, supported character return types use an outer cast, and unsafe
  types fail in strict mode. `json_agg`/`jsonb_agg` preserve PostgreSQL null and
  ordering semantics while unsupported modifiers are rejected.
- Nested PostgreSQL grouping sets are flattened without being mistaken for row
  values, and inert `ORDER BY` clauses inside unbounded set-operation arms are
  removed for T-SQL/Fabric.
- PostgreSQL boolean predicates nested inside casts, aggregates, functions, or
  arithmetic now materialize as nullable scalar values before T-SQL/Fabric
  conversion, preserving three-valued logic.
- PostgreSQL `date_part` results now retain their `double precision` contract
  for T-SQL/Fabric, while `EXTRACT` keeps its field-specific type. Time-based
  second, millisecond, microsecond, and epoch calculations preserve complete
  values without overflow.
- PostgreSQL string semantics now map more faithfully to T-SQL/Fabric,
  including deparsed `LIKE_ESCAPE`, numeric-start `SUBSTRING`, text-cast trim
  sets, literal `TRANSLATE`, unpadded `to_hex`, hexadecimal encode/decode, and
  `SHA256`/`SHA512`. Strict mode rejects regular-expression functions,
  unsupported digest widths, and other string operations without a faithful
  target equivalent.
- PostgreSQL float-to-integer rounding now also recognizes parenthesized cast
  chains before applying the target-side rounding conversion.
- Snowflake string parsing and generation now round-trip doubled quotes,
  backslash escape sequences, control characters, dollar-quoted strings, and
  function-body literals without losing or double-escaping content.
- Shared AST transformations now recurse through `ALL`/`ANY` quantified
  comparisons and null-safe comparison operands, preserving bottom-up
  transformation order across all public transform entry points.

## [0.6.1] - 2026-07-15

### Fixed
- PostgreSQL `VALUES` derived tables without explicit column aliases now gain
  deterministic `column1`, `column2`, ... aliases when targeting T-SQL or
  Fabric, producing valid derived-table syntax while preserving user-provided
  aliases.
- PostgreSQL boolean operator functions, boolean literals, logical scalar
  values, and known boolean-to-text casts now lower with the correct T-SQL and
  Fabric value semantics, including nullable predicates. Strict mode rejects
  column-to-text casts when the source type is unknown rather than applying an
  unsafe boolean assumption.
- Simple `CASE operand WHEN value` expressions now keep their `WHEN` arms as
  scalar comparison values during T-SQL/Fabric boolean normalization, while
  searched `CASE WHEN predicate` expressions continue to use predicate
  rewriting.
- PostgreSQL casts from `REAL`, `FLOAT4`, `FLOAT8`, and `DOUBLE PRECISION` to
  integer types now apply PostgreSQL-compatible rounding before the
  truncating T-SQL/Fabric integer cast. Numeric casts and unresolved source
  types retain their existing behavior.
- PostgreSQL `EXTRACT` and `date_part` over `TIME` values now preserve complete
  fractional-second composition for `SECOND`, `MILLISECOND`, `MICROSECOND`,
  and `EPOCH` when targeting T-SQL/Fabric instead of returning only a
  `DATEPART` component.
- Strict PostgreSQL-to-T-SQL/Fabric transpilation now rejects unsupported
  scalar row/composite constructors, composite field access, and qualified
  whole-row casts instead of emitting invalid target SQL. Valid table `VALUES`
  constructors and supported JSON aggregation remain accepted.
- PostgreSQL `NULL::unknown` and `CAST(NULL AS unknown)` now lower to a bare
  `NULL` for T-SQL/Fabric. Other unresolved `unknown` casts are rejected in
  strict mode instead of generating a cast to a nonexistent target type.

## [0.6.0] - 2026-07-14

### Added
- Shared, generated AST-child traversal infrastructure through the new internal
  `polyglot-sql-ast-derive` crate, including immutable and mutable child-slot
  metadata, path-aware traversal checks, and dedicated traversal benchmarks.
- Optional Rust-core semantic validation through `ValidationOptions.semantic`
  and `validate_with_dialect`, covering warnings W001-W004 for `SELECT *`,
  mixed aggregates without `GROUP BY`, `DISTINCT` with `ORDER BY`, and `LIMIT`
  without `ORDER BY`. The same validation path is now exposed through Python,
  C FFI, Go, WASM, and TypeScript without changing schema-validation behavior.
- A machine-readable cross-language API capability contract with verification
  across Rust, Python, C FFI, Go, WASM, and TypeScript.
- Project-consistency tooling and Make targets for checking release versions,
  public dialect metadata, active documentation, the standalone Rust example,
  and generated API documentation.
- CI quality gates for Rust and TypeScript formatting, scoped Clippy checks,
  Biome linting, consistency checks, documentation builds, benchmark
  compilation, and TypeScript SDK coverage summaries and artifacts.
- Focused performance and allocation benchmarks for dialect construction, AST
  traversal, tokenization/parsing, Python concurrency, and native release
  profiles, with reproducible Make targets and a benchmark report.
- Regression coverage for the new T-SQL/Fabric strict-mode capability checks
  and rewrites, including regex aggregate filters, row-value membership,
  aggregate ordering, hypothetical-set aggregates, and supported control cases.

### Changed
- Cross-dialect normalization is now split into semantic modules for
  aggregates, collections, JSON, operators, scalar functions, statements,
  temporal expressions, and types while preserving the existing normalization
  pipeline and public API.
- Built-in dialects now share immutable tokenizer configurations. ASCII input
  uses a byte cursor, unchanged parser token text references one shared SQL
  source, and token guard statistics are collected during tokenization instead
  of requiring a second full scan; the public owned `Token` API is unchanged.
- Python native calls now execute directly while the GIL is detached instead
  of serializing through one global worker. Published Python artifacts use a
  dedicated `opt-level=2`/thin-LTO profile.
- Repository-built native artifacts now use the `opt-level=3` `native_release`
  profile. FFI/Go release artifacts use `opt-level=2` with thin LTO for higher
  query throughput while retaining unwind protection; WASM remains
  size-optimized.
- The benchmark comparison now uses the same production Python profile as
  published wheels.
- TypeScript now publishes one full WASM SDK containing all supported dialects;
  dialect-specific Rust/WASM builds remain available through Cargo features.
- Release metadata and active documentation now consistently use version
  `0.6.0` and canonical supported-dialect names rather than hard-coded dialect
  counts.

### Fixed
- Logical planner DAG construction now assigns globally unique preorder IDs to
  nested dependencies, includes every leaf node, and serializes complete plans
  through WASM. Previously ignored invalid-input WASM tests are active again.
- Strict PostgreSQL-to-T-SQL/Fabric transpilation now rejects unsupported
  `NTH_VALUE`, `SCALE`, `TRIM_SCALE`, `MIN_SCALE`, `FACTORIAL`, and `PG_LSN`
  calls; `GROUPS`, value-offset `RANGE`, and `EXCLUDE` window frames; frames and
  window functions requiring a missing `ORDER BY`; `JOIN ... USING`, `NATURAL
  JOIN`, unsupported base/joined-table column alias lists, and qualified
  whole-row aggregate arguments such as `COUNT(alias.*)`.
- Multi-column PostgreSQL `GROUPING(...)` now maps to `GROUPING_ID(...)` for
  T-SQL/Fabric, `GROUP BY DISTINCT` grouping sets are expanded and deduplicated,
  and Fabric drops `ORDER BY` keys that become constant through single-level
  grouping analysis.
- PostgreSQL boolean aggregates used as window functions now keep `OVER` on
  the aggregate inside the outer `BIT` cast. Scalar `BIT` expressions and
  boolean literals are also normalized correctly in predicate contexts and
  nested joined-table conditions.
- `LAG` and `LEAD` arguments now receive recursive target transformations, so
  numeric casts retain their precision and scale.
- Nested T-SQL/Fabric `ORDER BY` clauses without a row bound now receive the
  required `OFFSET 0 ROWS`. Unordered inert zero/`NULL` offsets are removed,
  while retained offsets and `FETCH` clauses receive a neutral
  `ORDER BY (SELECT NULL)` when needed.
- PostgreSQL lateral joins that reference earlier comma-separated siblings now
  build an explicit `CROSS JOIN` product before `CROSS APPLY`/`OUTER APPLY`,
  keeping every correlated source visible to the APPLY right-hand expression.
- PostgreSQL row-value `IN (VALUES ...)` and `NOT IN (VALUES ...)` predicates
  now lower to `EXISTS`/`NOT EXISTS` for T-SQL/Fabric, including scalar boolean
  contexts and null-aware `NOT IN` semantics. Strict mode rejects mismatched
  row and `VALUES` arities.
- T-SQL/Fabric ordering generation now disambiguates duplicate projected
  columns before adding null-ordering expressions. PostgreSQL `ORDER BY`
  clauses that are inert inside ordinary aggregates are removed, while window
  ordering and ordered `STRING_AGG` semantics remain intact.
- Strict PostgreSQL-to-T-SQL/Fabric transpilation now rejects hypothetical-set
  `RANK`, `DENSE_RANK`, `CUME_DIST`, and `PERCENT_RANK`; internal aggregate
  support functions such as `FLOAT8_*` and `BOOL*_STATEFUNC`; PostgreSQL array
  casts; `STRING_AGG` with `DISTINCT`; PostgreSQL collations; and date
  subtraction whose column type cannot be resolved safely.
- PostgreSQL `FROM ONLY` drops its unsupported inheritance modifier when
  targeting T-SQL/Fabric. `ANY_VALUE` lowers to `MAX` for T-SQL and remains
  native for Fabric.
- PostgreSQL numeric `TO_CHAR` format models now fail in strict T-SQL/Fabric
  transpilation instead of being mistaken for .NET format strings. Text-cast
  temporal format literals such as `'YYYY-MM-DD'::text` continue to lower to
  valid `FORMAT` expressions.

### Removed
- The unshipped TypeScript per-dialect package exports and build configuration;
  the supported npm surface is the full `@polyglot-sql/sdk` package.
- Duplicate TypeScript-only semantic validation rules, now that basic semantic
  validation is implemented consistently in the Rust core.

## [0.5.16] - 2026-07-11

### Added
- Expanded strict-mode regression coverage for unsupported transpilation
  leftovers, including recursive CTEs, residual lateral joins, unsupported
  `UNNEST`/`EXPLODE` targets, duplicate-preserving set operations, lossy array
  aggregates, regex predicates, residual `FETCH WITH TIES` / `OVERLAPS` /
  `DATE_BIN`, PostgreSQL-only scalar functions, PostgreSQL JSON functions, and
  `maxUnsupported` option handling.
- Regression coverage for PostgreSQL-to-T-SQL/Fabric rewrites across JSON
  operators and constructors, temporal functions, math/string functions,
  arrays, lateral joins, window frames, row-value subqueries, aggregate
  filters, ordered `STRING_AGG`, ordered-set percentiles, no-op limits,
  interval/date arithmetic, and `VALUES` set-operation operands.
- Regression coverage for structured PostgreSQL `PREPARE` / `EXECUTE`
  parsing and PostgreSQL replication protocol command fallbacks.
- Parser regression coverage for `TIMESTAMPTZ '...'` and
  `TIMESTAMPTZ(n) '...'` typed literals in generic, DuckDB, and PostgreSQL
  parsing paths.

### Changed
- Fabric and T-SQL now share more PostgreSQL compatibility rewrites while
  preserving Fabric-specific type mappings such as `NVARCHAR` to `VARCHAR`.

### Fixed
- PostgreSQL JSON extraction operators, path operators, JSON constructors,
  `json_agg` / `jsonb_agg`, and scalar `jsonb_array_elements(...)` projections
  now transpile to valid T-SQL/Fabric JSON functions such as `JSON_VALUE`,
  `JSON_QUERY`, `JSON_OBJECT`, `JSON_ARRAYAGG`, and `OPENJSON` where a safe
  mapping exists.
- Strict PostgreSQL-to-T-SQL/Fabric transpilation now rejects unsupported JSON
  row shapes, array literals/subscripts/functions, PostgreSQL-only scalar
  functions such as `GCD`, `LCM`, `ERF`, `QUOTE_LITERAL`, `AGE`, and
  `PG_TYPEOF`, unsupported statistical aggregates, residual array `ANY`
  semantics, and scalar interval casts instead of emitting target SQL that
  would fail at runtime.
- PostgreSQL regex and `SIMILAR TO` expressions now either lower to supported
  T-SQL/Fabric predicate forms for compatible patterns or fail in strict mode
  for unsupported SQL-regex patterns.
- PostgreSQL temporal rewrites targeting T-SQL/Fabric now handle current
  temporal niladics, `EXTRACT` / `date_part`, typed-text `date_part` fields,
  `date_trunc`, simple `date_bin` buckets, `to_timestamp`, `to_date`,
  `to_char`, and `format(...)` string interpolation with valid target
  signatures or strict-mode rejection for unsupported forms.
- PostgreSQL math, string, type, and operator rewrites targeting T-SQL/Fabric
  now cover `LOG`/`LN`/`LOG10`, `DIV`, `CBRT`, `REPEAT`, `CHR`, `OVERLAY`,
  `BTRIM`, `MD5`, `OCTET_LENGTH`, `BIT_LENGTH`, `TO_HEX`, hex `ENCODE`,
  simple `TO_NUMBER`, approximate numeric casts, function-style type casts,
  `ROUND(x)`, bitwise XOR `#`, absolute-value `@`, and `MOD(...)`.
- PostgreSQL UUID generator functions such as `gen_random_uuid()`,
  `uuid_generate_v4()`, and `uuidv4()` now map to `NEWID()` for T-SQL/Fabric.
- PostgreSQL-to-T-SQL/Fabric query-shape rewrites now strip unsupported CTE
  materialization hints, hoist nested CTEs from derived subqueries, map
  supported lateral joins to `CROSS APPLY` / `OUTER APPLY`, preserve valid
  null ordering and `DISTINCT ON` behavior through wrapper queries, handle
  positional `ORDER BY` safely, and keep recursive CTE output valid by omitting
  the unsupported `RECURSIVE` keyword.
- PostgreSQL row-value `IN` and equality subquery comparisons now rewrite to
  `EXISTS` predicates for T-SQL/Fabric when arity and projection shapes are
  safe, including casted and wrapped subquery projections.
- PostgreSQL boolean and null-safe comparison rewrites targeting T-SQL/Fabric
  now distinguish predicate contexts from scalar contexts, materializing scalar
  boolean results as `BIT` values while keeping predicates executable.
- PostgreSQL aggregate filters, ordered `STRING_AGG`, typed string-aggregate
  separators, and grouped `PERCENTILE_CONT` / `PERCENTILE_DISC` ordered-set
  aggregates now lower to valid T-SQL/Fabric forms; unsupported `MODE() WITHIN
  GROUP` fails in strict mode.
- PostgreSQL `VALUES` statements and `VALUES` set-operation operands now wrap
  as derived tables for T-SQL/Fabric, avoiding invalid top-level or set-operand
  `VALUES` SQL.
- PostgreSQL `LIMIT NULL`, `LIMIT ALL`, and `LIMIT (NULL)` are omitted for
  T-SQL/Fabric, offset-only queries keep a valid `OFFSET ... ROWS` shape, and
  `FETCH FIRST ... WITH TIES` maps to `TOP ... WITH TIES` where supported.
- PostgreSQL date/date and date/integer arithmetic now maps to `DATEDIFF` or
  day-based `DATEADD`, and common interval arithmetic including abbreviated
  time and month units maps to target `DATEADD` calls.
- The parser now accepts `TIMESTAMPTZ '...'` and `TIMESTAMPTZ(n) '...'` typed
  literals and normalizes them to explicit timestamp-with-time-zone casts,
  matching the behavior already available through explicit `CAST(...)` and
  PostgreSQL `::TIMESTAMPTZ` casts.

## [0.5.15] - 2026-07-09

### Added
- Regression coverage for PostgreSQL-only scalar and JSON functions when
  targeting T-SQL/Fabric strict mode, including `LPAD`, `RPAD`, `SPLIT_PART`,
  `INITCAP`, `TO_JSON`, `TO_JSONB`, `JSONB_AGG`, and `JSONB_OBJECT_AGG`.
- Regression coverage for PostgreSQL `SELECT DISTINCT ... ORDER BY` null
  ordering when targeting T-SQL/Fabric, including selected expressions,
  selected aliases, target-default null ordering, and unsupported unselected
  expressions.
- Regression coverage for PostgreSQL boolean tests targeting T-SQL/Fabric,
  including `IS TRUE`, `IS FALSE`, `IS NOT TRUE`, `IS NOT FALSE`, and
  `IS UNKNOWN` in predicate and scalar-value contexts.
- Regression coverage for bare boolean predicates targeting T-SQL/Fabric in
  `WHERE`, `HAVING`, `CASE WHEN`, `JOIN ... ON`, nested subqueries, and CTE
  bodies.
- Regression coverage for unsupported `EXCEPT ALL` and `INTERSECT ALL` when
  targeting T-SQL/Fabric strict mode.
- Regression coverage for PostgreSQL positional `ORDER BY` ordinals targeting
  T-SQL/Fabric, including standalone selects and wrapped set operations.

### Fixed
- Strict PostgreSQL-to-T-SQL/Fabric transpilation now rejects known
  PostgreSQL-only scalar and JSON functions instead of returning target SQL
  that the destination dialect cannot execute.
- `SELECT DISTINCT ... ORDER BY` with emulated null ordering now generates a
  valid T-SQL/Fabric wrapper query that projects stable internal sort keys,
  avoiding invalid `ORDER BY` expressions that are not present in the
  `DISTINCT` select list.
- PostgreSQL boolean tests now preserve three-valued logic when transpiling to
  T-SQL/Fabric: negated `IS TRUE` / `IS FALSE` predicates retain `NULL` rows,
  scalar boolean-test outputs are materialized as definite `BIT` values, and
  predicate operands are not compared directly to integer literals.
- Fabric now applies the same bare boolean predicate coercion as T-SQL, and
  the boolean coercion transform now reaches `JOIN ... ON`, nested subqueries,
  CTE bodies, and set-operation branches without inheriting unrelated T-SQL
  preprocessing behavior.
- T-SQL/Fabric strict mode now rejects `EXCEPT ALL` and `INTERSECT ALL` as
  unsupported duplicate-preserving set operations while keeping plain
  `EXCEPT` and `INTERSECT` valid.
- Positional `ORDER BY` ordinals targeting T-SQL/Fabric no longer produce
  invalid constant null-ordering CASE expressions such as
  `CASE WHEN 1 IS NULL ...`; default mode preserves the ordinal and strict mode
  reports unsupported positional null-ordering simulation.

## [0.5.14] - 2026-07-07

### Added
- Regression coverage for PostgreSQL positional bind parameters inside
  T-SQL/Fabric predicate expressions, ensuring `$1`, `$2`, ... are rendered as
  executable `@P1`, `@P2`, ... placeholders outside simple projection lists.

### Fixed
- PostgreSQL `$n` positional bind parameters now render as T-SQL/Fabric
  `@Pn` placeholders instead of invalid `$n` syntax when transpiling to those
  dialects.

## [0.5.13] - 2026-07-04

### Added
- Configurable complexity guards for recursion-heavy parse, transpile,
  transform, and generation paths, including limits for SQL input size, token
  count, AST node count, AST depth, parenthesis nesting, and function-call
  nesting.
- `TranspileOptions.complexityGuard` / `complexity_guard` support across Rust,
  C FFI JSON options, WASM/TypeScript, and Go, allowing callers to raise or
  disable individual guard limits for trusted inputs.
- Regression coverage for deeply nested unary functions such as PostgreSQL
  `abs(abs(...))` when transpiling to Fabric, including guard override coverage
  through Rust, C FFI, Go option encoding, and TypeScript typings.
- Regression coverage for PostgreSQL lateral joins targeting T-SQL and Fabric,
  including parenthesized join groups, comma-style `LATERAL` sources,
  non-trivial `ON` predicates, column alias preservation, and strict-mode
  rejection of residual unsupported lateral joins.
- Regression coverage for PostgreSQL function-style type casts targeting
  T-SQL and Fabric, including `numeric(...)`, `int4(...)`, `float8(...)`,
  `bool(...)`, `text(...)`, and unsafe strict-mode residuals.
- Regression coverage for PostgreSQL scalar-array membership with outer
  array casts targeting T-SQL and Fabric, including PostgreSQL
  `pg_get_querydef` / ruleutils-style `= ANY((ARRAY[...])::type[])` output.

### Fixed
- Excessively nested function-call inputs now fail with a regular
  `E_GUARD_FUNCTION_NESTING_DEPTH_EXCEEDED` error instead of risking stack
  overflow or process aborts during parsing/transpilation.
- Moderate nested unary functions now parse more reliably through stack-growth
  protection and a lightweight parser fast path for common unary functions such
  as `ABS`, `SQRT`, `LOWER`, and `UPPER`.
- AST-depth guarding now preserves existing behavior for deep commentless
  `AND` / `OR` connector chains that are generated iteratively, avoiding
  regressions in optimizer and generator stress tests.
- Minimal `semantic` / `openlineage` feature builds no longer require the
  generator module for pivot suffix helpers.
- PostgreSQL `JOIN LATERAL` and `LEFT JOIN LATERAL` inside parenthesized
  `FROM` groups now transpile to valid T-SQL/Fabric `CROSS APPLY` and
  `OUTER APPLY` instead of emitting unsupported `JOIN LATERAL` SQL.
- PostgreSQL comma-style `FROM t, LATERAL (...)` now maps to T-SQL/Fabric
  `CROSS APPLY`, and lateral joins with non-trivial `ON` predicates now push
  the predicate into a filtered APPLY right-hand derived table while preserving
  the user-facing lateral alias.
- PostgreSQL function-style type casts now transpile to real T-SQL/Fabric
  `CAST(...)` expressions instead of invalid type-keyword function calls such
  as `NUMERIC(...)`, `INT4(...)`, or `FLOAT8(...)`; strict mode now rejects
  residual unsafe type-name calls that cannot be safely converted.
- PostgreSQL `= ANY((ARRAY[...])::type[])` scalar-array membership now
  transpiles to valid T-SQL/Fabric `IN (...)` predicates with the outer array
  element type pushed down to the individual values, and strict mode now
  rejects residual non-subquery `ANY` expressions for T-SQL/Fabric instead of
  returning invalid SQL.

## [0.5.12] - 2026-07-01

### Added
- Regression coverage for Trino/Presto `CREATE VIEW` parsing with `COMMENT`
  before `SECURITY`.
- Regression coverage for T-SQL `VARBINARY(MAX)`, `VARCHAR(MAX)`, and
  `NVARCHAR(MAX)` types across standalone datatype parsing, `CREATE TABLE`,
  `CAST`, and identity transpilation.
- Regression coverage for updated ClickHouse `* LIKE` / `* ILIKE` wildcard
  filters with trailing `EXCEPT` modifiers and nested wildcard filters inside
  `tuple(...)`.

### Changed
- Rust verification fixtures now track SQLGlot `v30.12.0` and ClickHouse
  `v26.6.1.1193-stable`.

### Fixed
- Trino/Presto `CREATE VIEW` parsing now accepts documented `COMMENT ...
  SECURITY ...` clause order while preserving the previously accepted
  `SECURITY ... COMMENT ...` order.
- T-SQL datatype parsing now accepts `VARBINARY(MAX)` consistently with the
  existing `VARCHAR(MAX)` and `NVARCHAR(MAX)` handling, so casts and DDL no
  longer fail with `Expected number`.
- SQLGlot identity verification compatibility for updated dialect fixtures,
  including DuckDB/PostgreSQL array contained-by operators, Databricks bracketed
  JSON path string keys, PostgreSQL JSON path `@?` predicates, SQLite ordered
  `ON CONFLICT` targets, BigQuery adjacent string literal comments, PostgreSQL
  function return/property normalization, and Snowflake `UNDROP`,
  `IDENTIFIER(...)()` calls, and inline table/view options.
- ClickHouse parser and normalized round-trip compatibility for updated
  fixtures, including escaped backticks in quoted identifiers, descending
  expressions inside table-property `ORDER BY (...)`, wildcard
  `LIKE`/`ILIKE ... EXCEPT` filters, nested wildcard filters in `tuple(...)`,
  and stable raw `EXPLAIN` subquery normalization.

## [0.5.11] - 2026-06-30

### Added
- Regression coverage for strict-mode rejection of PostgreSQL regex predicates
  when targeting Fabric or T-SQL.
- Regression coverage for T-SQL/Fabric `DATEPART` weekday, ISO week, and
  timezone-offset date-part generation.

### Fixed
- Strict Fabric/T-SQL transpilation now rejects remaining regular-expression
  predicates such as `SIMILAR TO`, `~`, `!~`, `~*`, `!~*`, and `REGEXP_LIKE`
  instead of reporting success with unsupported target SQL.
- T-SQL/Fabric `DATEPART` generation now maps internal canonical date parts
  back to valid target names such as `WEEKDAY`, `ISO_WEEK`, and `TZOFFSET`
  instead of emitting unsupported names like `DAYOFWEEK`.

## [0.5.10] - 2026-06-26

### Added
- Regression coverage for partial-schema `analyze_query` and
  `lineage_with_schema` calls across Rust core, C FFI, WASM/TypeScript, Python,
  and Go.
- Regression coverage for ordered `STRING_AGG`, `GROUP_CONCAT`, and `LISTAGG`
  transpilation to DuckDB.

### Fixed
- `analyze_query` and `lineage_with_schema` now tolerate partial schemas by
  resolving known columns while preserving unknown columns as best-effort
  lineage facts instead of aborting the analysis with `Unknown column`.
- DuckDB transpilation now emits ordered `STRING_AGG`, `GROUP_CONCAT`, and
  `LISTAGG` as `LISTAGG(expr, separator ORDER BY ...)` instead of the
  unsupported `WITHIN GROUP` form.

## [0.5.9] - 2026-06-23

### Added
- Regression coverage for schema-backed `analyze_query` lineage through nested
  set-operation derived tables, CTEs, and `UNNEST` output aliases across Rust
  core, C FFI, WASM/TypeScript, Python, and Go.

### Fixed
- `analyze_query` now resolves aliased and parenthesized query-like sources when
  deriving source output columns, so schema-backed nested `UNION` / `INTERSECT`
  / `EXCEPT` relations can still trace projections back to their physical input
  columns.
- `analyze_query` now recognizes `UNNEST`, lateral, and lateral-view virtual
  output aliases during schema-backed qualification, including both relation
  aliases and explicit output column aliases such as `UNNEST(t.arr) AS u(i)`.

## [0.5.8] - 2026-06-22

### Added
- Regression coverage for nested set-operation derived table lineage, scalar
  subqueries inside expression wrappers, same-select alias references,
  pivot/unpivot alias columns, and semi/anti join source inference across Rust
  core, C FFI, WASM/TypeScript, Python, and Go.

### Fixed
- Lineage now registers aliased query-like derived relations such as nested
  `UNION` expressions in `FROM`, so output columns trace back to each physical
  source table instead of stopping at the derived relation.
- Scalar subqueries wrapped in expressions such as `CASE`, `COALESCE`, `CAST`,
  `BETWEEN`, `IN`, `ANY`, `ALL`, and `EXISTS` now contribute their source-column
  lineage.
- Same-select alias references now resolve through earlier projection
  expressions before column qualification, avoiding unresolved or incorrect
  physical-column attribution.
- Pivot and unpivot lineage now preserves alias column lists and maps renamed or
  generated outputs back to implicit source columns and aggregate input columns.
- Star and source inference now ignores semi/anti join right-hand inputs,
  preventing non-output join sources from making schema-less star lineage
  ambiguous.

## [0.5.7] - 2026-06-19

### Added
- Regression coverage for recursive CTE, query-wrapper, set-operation,
  scalar-subquery, window, pivot, and unpivot lineage across Rust core,
  C FFI, WASM/TypeScript, Python, and Go.

### Changed
- Rust verification fixtures now track SQLGlot `v30.11.0` and ClickHouse
  `v26.5.2.39-stable`.

### Fixed
- Lineage now analyzes query-bearing wrappers such as `PREPARE`, CTAS,
  `CREATE VIEW`, and `INSERT ... SELECT` through their inner query instead of
  rejecting them as non-`SELECT` expressions.
- Recursive CTE lineage now terminates at the base case and preserves CTE
  provenance for recursive references instead of recursing indefinitely.
- Lineage now resolves parent CTEs through set-operation branches and scalar
  subqueries, so downstream nodes can trace back to the original base tables.
- Window-function lineage now includes dependencies from `PARTITION BY`,
  window `ORDER BY`, named window definitions, ordered aggregates, and
  `WITHIN GROUP` ordering.
- Pivot and unpivot lineage now maps generated output/value columns back to
  the underlying input columns.
- SQLGlot identity verification compatibility for updated dialect fixtures,
  including BigQuery `INFORMATION_SCHEMA` table qualification, ClickHouse
  variadic `xor(...)` and view schemas with `NOT NULL`, Databricks two-argument
  `DATEADD`, native `GET_JSON_OBJECT`, `CLUSTER BY NONE`, and collated string
  casts.
- Parser/generator round-tripping for newer dialect fixture cases, including
  MySQL `ALTER TABLE ... CHANGE COLUMN`, Oracle `TO_NUMBER(... DEFAULT ... ON
  CONVERSION ERROR)`, PostgreSQL `CREATE TYPE` variants, collated data types,
  PostgreSQL `<<->>` operators, T-SQL `FOR BROWSE`, and `NOT LIKE` / `NOT ILIKE`
  `ANY` and `ALL` forms.
- ClickHouse normalized round-tripping for updated table-function CTAS shapes,
  projection indexes, keyword CTE names such as `interval`, comma-style
  `OVERLAY(...)`, and newer parser tolerance cases from the ClickHouse corpus.
- Exasol transpilation now qualifies select-list aliases in `WHERE` and
  `HAVING` predicates with `LOCAL.<alias>`, matching Exasol's alias reference
  semantics.

## [0.5.6] - 2026-06-19

### Added
- Regression coverage for schema-less CTE star passthrough lineage across Rust
  core, C FFI, WASM/TypeScript, Python, and Go.

### Fixed
- Lineage now traces schema-less CTE `SELECT *` passthroughs when a single
  unambiguous source exists, so projections and aggregates such as
  `WITH c AS (SELECT * FROM t) SELECT SUM(c.x)` resolve back to `t.x` instead
  of stopping at the CTE column.
- The schema-less star fallback remains conservative for ambiguous multi-source
  stars and unresolved quoted table references, preserving quoted CTE/table case
  semantics.

## [0.5.5] - 2026-06-17

### Added
- Regression coverage for T-SQL `0x...` hex literals and nested
  query-analysis transform function detection.

### Fixed
- T-SQL `0x...` hex/binary literals now tokenize, parse, transpile, and
  round-trip in expressions such as predicates, `INSERT` values, and arithmetic
  expressions.
- T-SQL/Fabric generation now preserves hex string literals as native `0x...`
  values instead of emitting SQL-standard `x'...'` hex string syntax.
- `ProjectionFact.transformFunction` now reports a sole nested transform
  function inside passthrough wrappers such as `COALESCE(...)` and
  `CAST(... AS ...)`, while leaving ambiguous projections with multiple
  transform functions unset.
- Playground JSON tree panels now keep a bounded height and scroll correctly in
  the AST Explorer and Lineage JSON views.

## [0.5.4] - 2026-06-13

### Added
- `RelationFact` now includes nullable `catalog`, `schema`, and `table` fields
  for physical table relations while preserving the qualified `name` string.
- `ProjectionFact` now includes optional `transformFunction` /
  `transform_function` metadata for function-like projections, including the
  function name, literal arguments, and column arguments.
- AST transform helpers now support setting `ORDER BY` across Rust,
  C FFI, WASM/TypeScript, Python, and Go.
- C FFI, Python, and Go now expose AST transform helpers for setting `LIMIT`
  and `OFFSET`, matching the existing TypeScript SDK helper surface.
- Regression coverage for set-operation AST transforms, JOIN table-node
  discovery, nested dot-access builders, AST JSON compatibility, and
  function-projection facts across Rust, C FFI, WASM/TypeScript, Python, and Go.

### Changed
- Public AST JSON boundaries now use the shared compatibility deserializer for
  generation and AST transforms, so SDK-provided JSON shapes are normalized
  consistently before deserialization.

### Fixed
- `set_limit` / `setLimit` and `set_offset` / `setOffset` now apply to outer
  `UNION`, `INTERSECT`, and `EXCEPT` results instead of no-oping on set
  operations.
- TypeScript SDK `getTables(node)` now returns table expression nodes from JOIN
  operands instead of only the locally traversable table nodes.
- Rust and TypeScript builder output for `col("a.b.c")` now uses nested dot
  access (`a.b.c`) instead of treating `a.b` as a single quoted table
  qualifier.
- AST JSON inputs now accept the known legacy/unit-variant compatibility shapes
  at public API boundaries, including empty-object null payloads and `IS NULL`
  shorthand values.

## [0.5.3] - 2026-06-11

### Added
- `QueryAnalysis` now includes `cteFacts` / `cte_facts` for top-level CTE names,
  declared columns, original body SQL, and output columns.
- `QueryAnalysis` now includes `starProjections` / `star_projections` to retain
  provenance for original top-level `*` and `table.*` projections after schema
  expansion.
- `ProjectionFact` now includes conservative `nullability` classification:
  `non_null`, `nullable`, or `unknown`.
- Regression coverage for CTE facts, star projection provenance, and projection
  nullability across Rust, C FFI, WASM/TypeScript, Python, and Go.
- Regression coverage for `baseTables` discovery inside inline derived tables
  and derived-table set operations.

### Changed
- Validation schema documentation now explicitly covers the accepted JSON shape,
  including the `type` column key and nullability/constraint metadata.

### Fixed
- `QueryAnalysis.baseTables` now descends into inline derived tables
  (`FROM (SELECT ...) AS alias`), including derived-table set operations, so
  physical backing tables are reported consistently with CTE-backed queries.
- T-SQL parsing now accepts structured `SET IDENTITY_INSERT <table> ON|OFF`
  statements and round-trips them without falling back to an opaque command.

## [0.5.2] - 2026-06-11

### Added
- `QueryAnalysis` now includes `baseTables` / `base_tables`, a deduplicated
  list of transitive physical table dependencies collected across root queries,
  CTEs, derived tables, scalar subqueries, and set-operation branches.
- TypeScript SDK `analyzeQuery` now accepts a dialect shorthand argument such as
  `analyzeQuery(sql, Dialect.DuckDB)` in addition to the existing options
  object.
- Regression coverage for query-analysis aliases, qualified star expansion,
  schema-driven star expansion, aggregate classification, precise type hints,
  and transitive base-table reporting across Rust, C FFI, WASM/TypeScript,
  Python, and Go.

### Changed
- Compact query analysis now preserves parseable detailed validation-schema
  type strings such as `DECIMAL(10,2)` for projection `typeHint` values while
  leaving schema-aware validation's broad type-family behavior unchanged.
- Query-analysis documentation now distinguishes direct visible `relations`
  from transitive physical `baseTables` across Rust, Python, C FFI,
  WASM/TypeScript, and Go.

### Fixed
- Physical table aliases such as `orders AS o` are now preserved in
  query-analysis upstream references as `sourceAlias` while keeping the physical
  table identity as `orders`.
- Qualified star projections such as `o.*` now expand and trace only the
  matching source instead of all sources in the query.
- Schema-aware analysis now resolves columns qualified by query aliases before
  type annotation, so aliased table references keep correct upstream tables and
  type hints.
- Typed aggregate AST variants such as `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`,
  `COUNT_IF`, `SUM_IF`, `STRING_AGG`, `GROUP_CONCAT`, and `LISTAGG` are now
  classified as `aggregation` transforms in compact query analysis.

## [0.5.1] - 2026-06-09

### Added
- Standalone data-type parsing and generation convenience APIs across Rust,
  Python, C FFI, WASM/TypeScript, and Go, including Rust
  `parse_data_type` / `generate_data_type`, Python `parse_data_type` and
  `parse_one(..., into=polyglot_sql.DataType)`, FFI
  `polyglot_parse_data_type` / `polyglot_generate_data_type`, TypeScript
  `parseDataType` / `generateDataType`, and Go
  `ParseDataType` / `GenerateDataType`.
- Compact query-analysis convenience APIs across Rust, Python, C FFI,
  WASM/TypeScript, and Go, returning high-level query facts such as shape,
  projections, relations, CTEs, set-operation branches, and upstream column
  references without requiring callers to consume the full AST or lineage graph.
- Optional schema-aware query analysis that qualifies references and includes
  inferred projection types when validation schema metadata is supplied.
- PostgreSQL replication protocol command parsing for `BASE_BACKUP`,
  `CREATE_REPLICATION_SLOT`, `DROP_REPLICATION_SLOT`, `IDENTIFY_SYSTEM`,
  `READ_REPLICATION_SLOT`, `START_REPLICATION`, and `TIMELINE_HISTORY`.
- Regression coverage and documentation for the new data-type and query-analysis
  APIs across the Rust core and native SDKs.

### Fixed
- Snowflake `DATEDIFF`, `DATE_DIFF`, `TIMEDIFF`, and `TIMESTAMPDIFF`
  identity generation now preserves Snowflake's start/end argument order in
  direct, nested, aggregate, `CASE`, and `ORDER BY` contexts.
- T-SQL `SET STATISTICS TIME|IO|XML|PROFILE ON|OFF` statements now parse and
  round-trip as command statements, including comma-separated forms such as
  `SET STATISTICS IO, TIME ON`, while preserving structured parsing for simple
  options like `SET NOCOUNT ON`.
- PostgreSQL replication protocol commands now parse and generate instead of
  failing on command-style syntax such as
  `CREATE_REPLICATION_SLOT ... LOGICAL ...` and `START_REPLICATION ...`.

## [0.5.0] - 2026-06-07

### Added
- Strict unsupported-transpilation mode via `TranspileOptions.unsupported_level`,
  `TranspileOptions.max_unsupported`, and the `TranspileOptions::strict()`
  helper, with `UnsupportedLevel` re-exported from the Rust crate root and
  serialized as lower-case option values.
- Strict unsupported-transpilation options across C FFI, WASM, Python, Go, and
  the TypeScript SDK, including Python `unsupported_level` /
  `max_unsupported`, Go `UnsupportedLevel` constants, and TypeScript
  `TranspileOptions`.
- Regression coverage for strict unsupported transpilation in Rust core, C FFI,
  WASM, Python, Go option serialization, and TypeScript SDK type/API tests.
- Lineage and scope support for table-generating virtual sources beyond
  BigQuery `UNNEST`, including PostgreSQL/Presto/Trino `UNNEST` aliases,
  Spark/Hive `LATERAL VIEW EXPLODE`, and Snowflake `LATERAL FLATTEN`.

### Changed
- Transpilation now passes full `TranspileOptions` into the target generator,
  so generator unsupported diagnostics honor caller-selected
  `unsupported_level` and `max_unsupported` settings.
- Strict unsupported checks run after source normalization and target rewrites,
  allowing successful rewrites to proceed while rejecting only known unsupported
  constructs that still remain in the final output AST.

### Fixed
- Strict unsupported mode now rejects known lossy or unsupported target output
  such as Fabric/Hive recursive CTEs, remaining T-SQL/Fabric `LATERAL`, target
  unsupported `UNNEST`/`EXPLODE`, lossy `ARRAY_AGG`, and PostgreSQL-specific
  `JSONB_BUILD_OBJECT` / `TO_TSVECTOR` calls when the target dialect cannot
  safely represent them.
- Default transpilation remains permissive for the same constructs, preserving
  existing behavior unless callers explicitly opt into strict unsupported
  handling.
- Lineage for unqualified columns emitted by table-generating functions now
  resolves to the matching virtual source node and preserves downstream
  dependencies on the real table columns feeding the virtual source.
- Snowflake `LATERAL FLATTEN` lineage now treats `FLATTEN` output columns such
  as `value` as virtual source columns and traces them back to the referenced
  input expression.
- Column-reference collection now follows `LATERAL`, `LATERAL VIEW`, and JSON
  extraction expressions used inside virtual table-generating sources.

## [0.4.4] - 2026-06-03

### Added
- Lineage nodes now expose `source_kind` and optional `source_alias` metadata
  across Rust core, C FFI, WASM, Python, Go, and the TypeScript SDK so clients
  can distinguish physical tables, CTEs, derived tables, virtual sources, and
  unresolved sources.
- Regression coverage for BigQuery `UNNEST` lineage metadata across the native
  wrappers and SDKs, including Go and TypeScript SDK assertions.

### Changed
- OpenLineage column lineage now ignores purely virtual terminal sources such
  as standalone BigQuery `UNNEST(...) AS alias` values instead of emitting
  synthetic physical input fields, while table-backed `UNNEST(t.items)` still
  resolves to the real source column.
- PostgreSQL-to-T-SQL and PostgreSQL-to-Fabric transpilation now materializes
  scalar boolean value expressions as `CASE` values in projection, grouping,
  ordering, and window contexts while preserving predicate contexts such as
  `WHERE` and `HAVING`.
- The `test-go-integration` Makefile target now resolves the platform-specific
  FFI library name through an explicit shell variable before running Go SDK
  integration tests.

### Fixed
- BigQuery `UNNEST(...) AS alias` lineage now uses stable synthetic virtual
  source names such as `_0`/`_1`, preserves the user-written alias separately,
  and avoids treating real tables with the same name as virtual sources.
- PostgreSQL-to-T-SQL and PostgreSQL-to-Fabric transpilation now omits the
  unsupported `RECURSIVE` keyword from recursive CTE output.
- PostgreSQL `CROSS JOIN LATERAL`, `JOIN LATERAL`, `INNER JOIN LATERAL`, and
  `LEFT JOIN LATERAL` now transpile to T-SQL/Fabric `CROSS APPLY` or
  `OUTER APPLY` when the join has no meaningful join predicate, and Fabric now
  preserves native `APPLY` joins during generation.
- T-SQL and Fabric output now strips unsupported window frames from
  ranking/navigation window functions such as `ROW_NUMBER`, `RANK`, `NTILE`,
  `LEAD`, and `LAG`; framed named windows are inlined only for the affected
  function so aggregate uses of the same named window remain unchanged.
- PostgreSQL `MOD(a, b)` now lowers to the T-SQL/Fabric `%` operator and keeps
  compound arguments parenthesized to preserve precedence.
- PostgreSQL `POSITION(substr IN str)` and `STRPOS(str, substr)` now transpile
  to Fabric `CHARINDEX(substr, str)`.
- PostgreSQL row-value `IN` subqueries such as `(a, b) IN (SELECT x, y ...)`
  now transpile to correlated `EXISTS` predicates for T-SQL and Fabric when the
  arity matches, while `NOT IN` and mismatched arity cases are left unchanged.
- Fabric now maps unqualified PostgreSQL `NUMERIC`/`DECIMAL` casts to
  `DECIMAL(38, 10)` while preserving explicit precision and scale.
- PostgreSQL statistical aggregates `STDDEV_SAMP`, `STDDEV_POP`, `VAR_SAMP`,
  and `VAR_POP` now map to the corresponding T-SQL/Fabric function names
  `STDEV`, `STDEVP`, `VAR`, and `VARP`.
- PostgreSQL boolean aggregates `BOOL_AND`, `BOOL_OR`, and `EVERY`, including
  filtered variants, now transpile to null-preserving T-SQL/Fabric `MIN`/`MAX`
  `CASE` aggregates cast to `BIT`.
- T-SQL and Fabric aggregate `FILTER (WHERE ...)` clauses now transpile to
  conditional aggregate inputs for counts, distinct counts, ordinary
  aggregates, and window aggregates.
- PostgreSQL `STRING_AGG(value, sep ORDER BY ...)` now emits T-SQL/Fabric
  `WITHIN GROUP (ORDER BY ...)`, including NULL-ordering emulation where
  needed.
- PostgreSQL `BPCHAR` casts, double-colon casts, and DDL column definitions now
  normalize to `CHAR` for T-SQL and Fabric.
- PostgreSQL `= ANY(ARRAY[...])` and `= ANY((...))` predicates now transpile to
  `IN (...)` for T-SQL and Fabric, with empty arrays lowering to an always
  false predicate.
- PostgreSQL-to-Fabric and PostgreSQL-to-T-SQL transpilation now attaches
  trailing set-operation `ORDER BY`, `LIMIT`, and `OFFSET` clauses to the
  outer `UNION`/`INTERSECT`/`EXCEPT` result instead of the right-hand operand.
- Fabric and T-SQL set operations that need row limiting or NULL-ordering
  emulation are now wrapped in an outer query before applying `ORDER BY` /
  `TOP` / `OFFSET ... FETCH`, avoiding invalid `CASE WHEN ... IS NULL` sort
  keys inside the set-operation `ORDER BY`.
- Set-operation `ORDER BY` expressions now participate in cross-dialect
  NULL-ordering normalization, preserving PostgreSQL NULL sort semantics when
  transpiling to Fabric or T-SQL.

## [0.4.3] - 2026-06-02

### Added
- Structured PostgreSQL/generic prepared statement support with a new
  `Prepare` AST node for `PREPARE name [(type, ...)] AS statement`.
- PostgreSQL-style prepared statement execution arguments on `Execute` nodes,
  allowing `EXECUTE name(...)` to parse and round-trip without falling back to
  opaque command text.
- Regression coverage for prepared statement parse/generate/source-table flows
  across Rust, C FFI, WASM, Python, and the TypeScript SDK.

### Fixed
- Lineage, source-table extraction, traversal, scope analysis, and OpenLineage
  output now inspect the body of structured `PREPARE` statements.
- BigQuery `UNNEST(...) AS alias` sources now participate in lineage and
  OpenLineage column lineage, avoiding empty field lineage for projections such
  as `SELECT date_val AS week_start FROM UNNEST(...) AS date_val`.
- Python bindings now expose the new `Prepare` expression subclass in the
  native dispatcher, package exports, and type stubs.
- Documentation builds no longer fail on TypeDoc analysis of the TypeScript SDK
  manual WASM loader internals.

## [0.4.2] - 2026-05-25

### Added
- TypeScript SDK manual WASM loader entry point at
  `@polyglot-sql/sdk/manual`, allowing bundlers such as esbuild to initialize
  the SDK with an explicitly imported WASM URL.
- Public TypeScript SDK WASM asset export at
  `@polyglot-sql/sdk/polyglot_sql.wasm`, published as
  `dist/polyglot_sql.wasm`.
- SDK bundler smoke coverage for esbuild, package export resolution, Node ESM,
  and CommonJS loading.

### Changed
- TypeScript SDK builds are now split into browser/default ESM, Node ESM,
  CommonJS, CDN ESM, and manual-loader artifacts so each runtime uses an
  appropriate WASM loading path.
- SDK, playground, and CI build flows now generate both wasm-bindgen bundler
  and web wrappers, verify the renamed WASM artifact set, and run the bundler
  smoke checks.
- TypeScript SDK documentation now includes explicit bundler guidance for Vite,
  esbuild, Next.js/webpack, Node ESM, CommonJS, and CDN/self-hosted usage.

### Fixed
- Browser/default TypeScript SDK bundles no longer include Node `node:fs` /
  `node:url` compatibility code, fixing browser bundlers that reject Node
  built-ins.
- esbuild users can now bundle without manually copying opaque SDK internals by
  importing the documented `polyglot_sql.wasm` asset and using the manual
  loader entry.

## [0.4.1] - 2026-05-23

### Changed
- `DropIndex.name` now uses the existing `TableRef` AST shape instead of a
  flattened `Identifier`, preserving qualified index targets and per-part
  quoted identifier metadata.
- The `semantic` Cargo feature no longer implies `generate`, so semantic-only
  Rust builds can compile without pulling in SQL generation.

### Fixed
- PostgreSQL `DROP INDEX` generation now preserves quoted mixed-case index
  names, including identity transpilation such as
  `DROP INDEX IF EXISTS "idx_tokenKey__pb_users_auth_"`.
- SQLite-to-PostgreSQL transpilation now converts backtick-quoted `DROP INDEX`
  names to PostgreSQL double-quoted identifiers instead of emitting an
  unquoted, lowercased-by-PostgreSQL name.
- Qualified quoted `DROP INDEX` targets such as `"public"."IdxName"` now
  round-trip without losing quote state on individual name parts.
- `openlineage` and `semantic` feature combinations without `generate` now
  compile; default/full builds continue to emit the same generated SQL
  transformation descriptions as before.

## [0.4.0] - 2026-05-22

### Added
- Official Go SDK at `packages/go`, published as the nested Go module
  `github.com/tobilg/polyglot/packages/go`.
- PureGo-based Go bindings over the native `polyglot-sql-ffi` shared library,
  with explicit client lifecycle management and no cgo or runtime native
  library downloads by default.
- Go SDK APIs for transpilation, formatting, optimization, generation,
  validation, dialect listing, parsing/tokenization, AST diff, table
  transforms, lineage/source-table extraction, and OpenLineage payload
  generation.
- Go SDK typed option/result structs, default-client helpers, error wrapping,
  native library path resolution, FFI layout checks, unit tests, integration
  tests, and setup documentation.
- C FFI OpenLineage exports:
  `polyglot_openlineage_column_lineage`,
  `polyglot_openlineage_job_event`, and
  `polyglot_openlineage_run_event`.
- Cargo capability feature gates for `polyglot-sql`: `generate`, `transpile`,
  `builder`, `ast-tools`, `semantic`, `openlineage`, `diff`, `planner`, and
  `time`.
- Documented parser-only Rust builds via `default-features = false`.
- Makefile targets for Go SDK builds/tests and Rust feature-gate verification:
  `build-go`, `test-go`, `test-go-integration`, and
  `test-rust-feature-gates`.

### Changed
- The default Rust feature set continues to expose the full existing API, while
  optional capability groups now support smaller parser-only or selected-feature
  builds.
- `polyglot-sql-wasm` now explicitly opts into the full core capability set so
  existing JavaScript/WASM exports remain available with the new core feature
  gates.
- Release automation now verifies the Go SDK against the release-built FFI
  artifact and creates matching nested Go module tags such as
  `packages/go/v0.4.0`.
- Version bump helpers now update the Go SDK runtime version constant.

### Fixed
- SQLite-source transpilation now converts double-quoted column defaults such
  as `DEFAULT "base"`, `DEFAULT "[]"`, and `DEFAULT "{}"` into string
  literals for non-SQLite targets, fixing invalid PostgreSQL output while
  preserving SQLite identity output.

## [0.3.12] - 2026-05-18

### Added
- OpenLineage-compatible lineage payload generation in the Rust core via the
  new `polyglot_sql::openlineage` module. The new helpers produce standalone
  `columnLineage` dataset facets plus inferred input/output datasets, and can
  also build OpenLineage `JobEvent` and `RunEvent` JSON payloads.
- OpenLineage column lineage support for `SELECT`, `INSERT ... SELECT`, and
  `CREATE TABLE AS SELECT`, including dataset namespace/mapping options,
  target-column remapping for `INSERT INTO target(col) SELECT ...`, table alias
  resolution, direct/transformation/aggregation classification, and optional
  schema facet generation from validation schema metadata.
- WASM exports for OpenLineage payload generation:
  `openlineage_column_lineage`, `openlineage_job_event`, and
  `openlineage_run_event`.
- TypeScript SDK helpers and types:
  `openLineageColumnLineage`, `openLineageJobEvent`, `openLineageRunEvent`,
  and the associated OpenLineage option/result interfaces.
- Python binding functions:
  `openlineage_column_lineage`, `openlineage_job_event`, and
  `openlineage_run_event`.
- Documentation for OpenLineage output in the root README, TypeScript SDK
  README, and Python bindings README.
- Focused Rust, WASM, TypeScript SDK, and Python regression coverage for the
  new OpenLineage payload generation paths.

### Notes
- OpenLineage transport/client behavior remains intentionally out of scope.
  Polyglot generates JSON-compatible payloads for callers to inspect, persist,
  or emit through their own infrastructure.
- OpenLineage JSON Schema URLs are emitted as fixed `schemaURL` / `_schemaURL`
  references. Schemas are not downloaded or validated at runtime.

## [0.3.11] - 2026-05-15

### Added
- Regression coverage for issue [#201](https://github.com/tobilg/polyglot/issues/201) across Rust, Python, C FFI, WASM, and the
  TypeScript SDK.
- TypeScript/WASM builder `toSql(dialect?)` support for `Expr` and
  `CaseBuilder`, allowing builder-generated SQL to use dialect-specific
  generation rules instead of always using the generic dialect.

### Fixed
- T-SQL `NCHAR`/`NVARCHAR` parsing and generation now preserves national
  character types for T-SQL identity transpilation, including `NVARCHAR(MAX)`.
- Fabric generation now maps unsupported `NCHAR`/`NVARCHAR` casts to
  `CHAR`/`VARCHAR` while preserving lengths, including `(MAX)`.
- Snowflake timestamp variant casts now parse and generate consistently for
  `TIMESTAMP_TZ`, `TIMESTAMP_NTZ`, `TIMESTAMP_LTZ`, and their no-underscore
  aliases with optional precision.

## [0.3.10] - 2026-05-14

### Added
- Rust AST table transform options for table qualification and table renaming,
  including generated aliases for unaliased tables/subqueries, configurable
  alias prefixes, set-operation subquery normalization, and optional aliases for
  renamed tables.
- WASM AST transform exports for table qualification and table renaming with
  options: `ast_qualify_tables` and `ast_rename_tables_with_options`.
- TypeScript SDK visitor helpers for `qualifyTables` and enhanced
  `renameTables` options.
- Python binding functions `qualify_tables` and `rename_tables`, accepting both
  single expressions and expression lists.
- C FFI AST transform functions `polyglot_qualify_tables` and
  `polyglot_rename_tables_with_options`.
- Regression coverage for PostgreSQL-to-T-SQL/Fabric transpilation, AST table
  transforms, Python transform bindings, and FFI transform bindings.

### Fixed
- T-SQL and Fabric generation now emulate unsupported `NULLS FIRST` /
  `NULLS LAST` ordering with CASE sort keys when required, while avoiding that
  rewrite for random ordering expressions.
- Fabric `LIMIT`/`OFFSET` generation now uses T-SQL-style `OFFSET ... ROWS` /
  `FETCH NEXT ... ROWS ONLY` syntax where appropriate.
- Table qualification now handles set-operation operands and parser-produced
  passthrough `SELECT * FROM (<set op>)` wrappers more reliably.

## [0.3.9] - 2026-05-11

### Added
- Python binding regression coverage for structured T-SQL `BEGIN TRY` /
  `BEGIN CATCH` parsing, ensuring parsed nodes are exposed as the typed
  `polyglot_sql.TryCatch` subclass.

### Fixed
- Python release builds now include the `TryCatch` expression variant in the
  native subclass dispatcher, fixing the non-exhaustive Rust match introduced
  by structured TRY/CATCH AST support.
- Python package exports and type stubs now expose `TryCatch`, and the stubs
  avoid shadowing `typing.Any` with the SQL expression subclass named `Any`.

## [0.3.8] - 2026-05-11

### Added
- T-SQL regression coverage for structured `BEGIN TRY` / `BEGIN CATCH`
  parsing, traversal, SQL generation, and table extraction from block bodies.
- PostgreSQL-to-Fabric TPC-H regression coverage for all 22 benchmark queries.
- T-SQL regression coverage for multi-statement `DECLARE` batches, including
  table variables followed by `INSERT` and scalar declarations followed by
  `SELECT`.
- AST transform regression coverage for DML statements, including
  `UPDATE ... FROM/JOIN`, PostgreSQL `DELETE ... USING`, and T-SQL
  `OUTPUT ... INTO` clauses.

### Fixed
- T-SQL `BEGIN TRY` / `BEGIN CATCH` blocks now parse into structured AST nodes
  instead of opaque command text, so traversal, lineage, scope analysis, and
  generation can inspect the inner statements.
- T-SQL `DECLARE` parsing now preserves top-level statement boundaries, so
  batches such as `DECLARE @tmp TABLE (...); INSERT INTO @tmp SELECT ...` parse
  as separate statements.
- `transform_recursive`, `rename_tables`, and `replace_by_type` now visit table
  references and expression fields inside `UPDATE` and `DELETE` statements,
  including DML targets, `FROM`/`USING` sources, joins, `OUTPUT`, `RETURNING`,
  `WITH`, `ORDER BY`, and `LIMIT`.

## [0.3.7] - 2026-05-07

### Added
- Full-corpus ClickHouse normalized round-trip verification for
  `make test-rust-clickhouse-coverage`, covering all 85,380 extracted fixture
  statements.

### Changed
- ClickHouse coverage now validates stable same-dialect normalization
  (`parse -> transform/generate -> parse -> transform/generate`) instead of
  exact source identity, while preserving the complete fixture corpus total and
  requiring `85,380/85,380` passing statements.

### Fixed
- ClickHouse parser/generator regressions for terminal backslash-escaped string
  quotes, native `COALESCE`/`IFNULL` spelling, prefix `NOT` precedence, nested
  lambda bodies, single-value `IN` lists, `sum(NULL)`, and same-dialect
  `EXCEPT ALL` identity output.
- ClickHouse normalization stability for malformed corpus probes and dialect
  syntax including partial `WITH` statements, incomplete extracted subqueries,
  `SAMPLE`, TTL `SET`, `Enum8`/`Enum16`, table-function CTAS, quoted dotted
  aliases, and `ALTER TABLE ... UPDATE` mutations.

## [0.3.6] - 2026-05-06

### Added
- BigQuery parser support for alias-first `UNNEST ... WITH OFFSET` table
  expressions, including `UNNEST(arr) AS elem WITH OFFSET AS off` and
  normalization of `WITH OFFSET off` to `WITH OFFSET AS off`.
- Focused round-trip coverage for BigQuery `UNNEST` with offset aliases in
  both `FROM` and `CROSS JOIN` table expressions.

### Changed
- Updated SQLGlot and ClickHouse fixture pins to `v30.7.0` and
  `v26.2.17.31-stable`.
- Cleaned up Makefile target metadata, help output, and `.PHONY` coverage so
  advertised development commands resolve consistently.

### Fixed
- SQLGlot fixture compatibility for updated dialect identity and transpilation
  cases, including MySQL DDL/charset forms, DuckDB FROM-first joins, Redshift
  approximate percentile and interval output, Snowflake string/array/UUID
  rewrites, Oracle `JSON_TABLE ... FORMAT JSON`, Exasol `OPEN`, and BigQuery
  drop-primary-key forms.
- Fabric/T-SQL interval arithmetic rewrites for additional interval expression
  shapes, including cast interval values and colon parameters.
- Broken `make test-rust-functions` target, which now runs the existing
  function-focused library tests.

## [0.3.5] - 2026-04-29

### Fixed
- PostgreSQL and SQLite transpilation regressions around TPCH-style stack-heavy
  queries and dialect-specific expression rewrites.
- Snowflake parser support for dollar-string literals in `PUT`/`FROM` command
  forms and UUID-like paths in stage references.
- Python compatibility tests for Snowflake connector command handling.

## [0.3.4] - 2026-04-27

### Added
- Databricks parser support for additional Delta Lake and Lakeflow command
  forms:
  - `CREATE TABLE ... DEEP CLONE ... VERSION/TIMESTAMP AS OF ...`
  - `REPAIR TABLE` / `MSCK REPAIR TABLE`
  - `APPLY CHANGES INTO`, `AUTO CDC INTO`, and `CREATE FLOW ... AS AUTO CDC`
  - `GENERATE symlink_format_manifest FOR TABLE ...`
  - `CONVERT TO DELTA ...`
- Snowflake scripting block support for `DECLARE ... BEGIN ... END` cursor
  blocks, including cursor `OPEN` and `RETURN TABLE(RESULTSET_FROM_CURSOR(...))`
  command bodies.
- PostgreSQL to T-SQL/Fabric rewrites for scalar array comparisons:
  `= ANY(ARRAY[...])` and `= ANY((...))` now emit `IN (...)`, with empty
  arrays rewritten to an always-false predicate.

### Changed
- Raw command parsing now preserves original source text when available, keeping
  dialect-specific quoted paths and procedural command bodies intact.

### Fixed
- Databricks parsing failures for Delta maintenance, clone, CDC, manifest, and
  conversion commands.
- Snowflake parsing failures for anonymous scripting blocks with cursor
  declarations.
- Regression coverage for MySQL stored procedures using `SIGNAL SQLSTATE` inside
  `BEGIN ... END` blocks.

## [0.3.3] - 2026-04-24

### Added
- Native stack-growth support for deep parser/transform paths via the default
  `stacker` feature, while keeping WASM builds stacker-free.
- Stack-focused regression coverage for deeply nested transpilation and
  ClickHouse/Snowflake parser edge cases.

### Changed
- Refactored recursive parser/transform hot paths to reduce per-level stack
  usage and remove unnecessary manually enlarged test/runtime stacks.
- Updated ClickHouse and sqlglot verification fixtures for the current
  transpilation behavior.
- Documented stack-size behavior, default native safety settings, and WASM/FFI
  integration notes in the README.

### Fixed
- Snowflake Python connector query parsing failures involving empty argument
  lists, optional ODBC call wrappers, and connector-specific SQL forms.
- Deep transpilation/normalization stack handling for large generated queries
  without relying on oversized worker-thread stacks by default.

## [0.3.0] - 2026-04-06

### Added
- `Dialect::transpile` and `Dialect::transpile_with` — the new canonical method
  API for transpilation from a `Dialect` handle. Both accept either a
  `DialectType` enum or a `&Dialect` reference as the target via the new
  `TranspileTarget` trait (implemented for both).
- `TranspileOptions` struct (`#[non_exhaustive]`) carrying transpile
  configuration, with `TranspileOptions::pretty()` helper for pretty-printed
  output. Derives `Serialize`/`Deserialize` (camelCase) for JSON bridges.
- `TranspileTarget` trait — end users don't normally implement this themselves;
  the blanket impls for `DialectType` and `&Dialect` cover built-in and custom
  dialects uniformly.
- `polyglot_sql::transpile_with_by_name` free function — string-keyed variant
  of the new API, used by the C FFI and Python bindings.
- **C FFI**: new `polyglot_transpile_with_options(sql, from, to, options_json)`
  function. `options_json` is a JSON object compatible with `TranspileOptions`,
  e.g. `{"pretty": true}`.

### Changed
- **Breaking (Rust API)**: `polyglot_sql::transpile` and
  `polyglot_sql::transpile_by_name` now apply the full cross-dialect rewrite
  pipeline (`cross_dialect_normalize`) — matching the WASM / FFI / Python
  bindings and the playground. Previously these two entry points bypassed
  source+target-aware normalization, so Rust/Python/C FFI consumers silently
  received under-transformed SQL (including semantically wrong output for some
  DuckDB → Trino patterns such as `CAST(x AS JSON)` and `to_timestamp(x)`).
- `transform_recursive` now recurses into `Expression::CreateView.query`, so
  cross-dialect transforms apply inside view bodies (e.g.
  `CREATE VIEW v AS SELECT to_timestamp(x) FROM t`).

### Removed
- **Breaking (Rust API)**: removed `Dialect::transpile_to`,
  `Dialect::transpile_to_pretty`, `Dialect::transpile_to_dialect`, and
  `Dialect::transpile_to_dialect_pretty` — superseded by the unified
  `Dialect::transpile` / `Dialect::transpile_with` pair.
  - Migration: `dialect.transpile_to(sql, DialectType::X)` →
    `dialect.transpile(sql, DialectType::X)`
  - Migration: `dialect.transpile_to_pretty(sql, DialectType::X)` →
    `dialect.transpile_with(sql, DialectType::X, TranspileOptions::pretty())`
  - Migration: `dialect.transpile_to_dialect(sql, &target)` →
    `dialect.transpile(sql, &target)`

## [0.1.9] - 2026-02-25

### Added
- Rust-side pre-parse formatting guard for deep set-operation chains (`UNION` / `INTERSECT` / `EXCEPT`) with new error code `E_GUARD_SET_OP_CHAIN_EXCEEDED`.
- New FFI API: `polyglot_format_with_options(sql, dialect, options_json)` to override formatting guard limits per call.
- Python formatting per-call guard overrides via keyword-only arguments on `format_sql(...)` / `format(...)`:
  - `max_input_bytes`
  - `max_tokens`
  - `max_ast_nodes`
  - `max_set_op_chain`

### Changed
- Formatting guard defaults now include `maxSetOpChain = 256` to fail fast before deep set-op stack-overflow scenarios in large generated queries.
- ClickHouse `minus(...)` is treated as a function call in set-op guard detection (not as a set operation), avoiding false positives.

### Fixed
- Large/deep set-operation formatting now returns deterministic guard failures instead of process-level stack overflows in affected cases.
- FFI and Python interfaces are now aligned with Rust/WASM/SDK by supporting per-call formatting guard configuration.

## [0.1.8] - 2026-02-24

### Added
- New `polyglot-sql-python` crate with first-party Python bindings (PyO3 + maturin) for parse, transpile, generate, format, validate, diff, lineage, and optimize flows.
- Release CI support for Python package publishing (multi-platform wheel builds + PyPI publish on `v*` tags).
- Dedicated benchmark project in `tools/bench-compare` with isolated `uv` environment management.

### Fixed
- Python local build/test artifacts are now ignored in git (`__pycache__`, `.pytest_cache`, coverage files, and related caches).

## [0.1.7] - 2026-02-24

### Added
- New `polyglot-sql-ffi` crate with a C-compatible API surface for parse, transpile, generate, format, validate, diff, lineage, and optimize flows.
- Generated C header and end-to-end C example (`examples/c`) for native integration.
- Release CI now builds multi-platform FFI artifacts and publishes archives plus checksums to GitHub Releases for `v*` tags.
- Playground capabilities for lineage and schema-aware validation workflows.

### Changed
- SDK/WASM bridge now supports structured value APIs (`transpile_value`, `parse_value`, `generate_value`, `format_sql_value`, `get_dialects_value`) to reduce JSON serialization overhead.
- Parser now rebalances long `AND`/`OR` chains into bounded-depth trees to improve stack behavior on very large predicates.
- CI release pipeline hardening for SDK/WASM/docs/playground version consistency checks against the release tag.
- Build/test flow updates across Makefile and CI to keep Rust, WASM, SDK, docs, playground, and FFI outputs aligned.

### Fixed
- Large-SQL formatting robustness (issue [#27](https://github.com/tobilg/polyglot/issues/27) reproduction case) for high condition counts in WASM/SDK usage.
- WASM->TypeScript AST shape compatibility regressions by using JSON-compatible structured serialization.
- Additional parser, optimizer, and validation edge cases discovered during large-query and release-hardening work.

## [0.1.6] - 2026-02-23

### Added
- Schema-aware validation Phase 2 capabilities in `polyglot-sql`:
  - optional type checks (`check_types`)
  - optional reference/FK checks (`check_references`)
  - expanded schema model for keys and references
  - new diagnostics (`E210-E217`, `W210-W216`, `E220`, `E221`, `W220`, `W221`, `W222`)
- WASM and TypeScript SDK wiring for the new schema validation metadata and options.
- Additional validation coverage in Rust, WASM, and SDK tests for type/reference rules.

### Changed
- Canonical SQL generation for `NOT IN` in the WASM builder path to avoid non-canonical output.
- SDK build pipeline now performs WASM extraction/rewrite via a Vite plugin instead of a standalone post-build script.
- WASM release optimization profile no longer uses `--converge` to reduce build-time variance in `wasm-opt`.
- CI release hardening:
  - SDK typecheck in the `sdk-build` job
  - deploy-time docs version assertion against release tag
  - deploy-time playground SDK/WASM version assertion against release tag

### Fixed
- Multiple schema validation edge cases around comparison, arithmetic, assignment, set-ops, and join/reference quality diagnostics.
- Strict/non-strict severity behavior alignment for new validation rule families.
- Generated TypeScript binding diagnostics in the SDK:
  - removed problematic doc-comment patterns that broke generated JSDoc parsing
  - removed `Index.ts` renaming in binding copy flow to avoid case-sensitive import conflicts

[0.14.14]: https://github.com/tobilg/polyglot/compare/v0.14.13...v0.14.14
[0.14.13]: https://github.com/tobilg/polyglot/compare/v0.14.12...v0.14.13
[0.14.12]: https://github.com/tobilg/polyglot/compare/v0.14.11...v0.14.12
[0.14.11]: https://github.com/tobilg/polyglot/compare/v0.14.10...v0.14.11
[0.14.10]: https://github.com/tobilg/polyglot/compare/v0.14.9...v0.14.10
[0.14.9]: https://github.com/tobilg/polyglot/compare/v0.14.8...v0.14.9
[0.14.8]: https://github.com/tobilg/polyglot/compare/v0.14.7...v0.14.8
[0.14.7]: https://github.com/tobilg/polyglot/compare/v0.14.6...v0.14.7
[0.14.6]: https://github.com/tobilg/polyglot/compare/v0.14.5...v0.14.6
[0.14.5]: https://github.com/tobilg/polyglot/compare/v0.14.4...v0.14.5
[0.14.4]: https://github.com/tobilg/polyglot/compare/v0.14.3...v0.14.4
[0.14.3]: https://github.com/tobilg/polyglot/compare/v0.14.2...v0.14.3
[0.14.2]: https://github.com/tobilg/polyglot/compare/v0.14.1...v0.14.2
[0.14.1]: https://github.com/tobilg/polyglot/compare/v0.14.0...v0.14.1
[0.14.0]: https://github.com/tobilg/polyglot/compare/v0.13.5...v0.14.0
[0.13.5]: https://github.com/tobilg/polyglot/compare/v0.13.4...v0.13.5
[0.13.4]: https://github.com/tobilg/polyglot/compare/v0.13.3...v0.13.4
[0.13.3]: https://github.com/tobilg/polyglot/compare/v0.13.2...v0.13.3
[0.13.2]: https://github.com/tobilg/polyglot/compare/v0.13.1...v0.13.2
[0.13.1]: https://github.com/tobilg/polyglot/compare/v0.13.0...v0.13.1
[0.13.0]: https://github.com/tobilg/polyglot/compare/v0.12.1...v0.13.0
[0.12.1]: https://github.com/tobilg/polyglot/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/tobilg/polyglot/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/tobilg/polyglot/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/tobilg/polyglot/compare/v0.9.2...v0.10.0
[0.9.2]: https://github.com/tobilg/polyglot/compare/v0.9.1...v0.9.2
[0.9.1]: https://github.com/tobilg/polyglot/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/tobilg/polyglot/compare/v0.8.1...v0.9.0
[0.8.1]: https://github.com/tobilg/polyglot/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/tobilg/polyglot/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/tobilg/polyglot/compare/v0.6.3...v0.7.0
[0.6.3]: https://github.com/tobilg/polyglot/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/tobilg/polyglot/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/tobilg/polyglot/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/tobilg/polyglot/compare/v0.5.16...v0.6.0
[0.5.16]: https://github.com/tobilg/polyglot/compare/v0.5.15...v0.5.16
[0.5.15]: https://github.com/tobilg/polyglot/compare/v0.5.14...v0.5.15
[0.5.14]: https://github.com/tobilg/polyglot/compare/v0.5.13...v0.5.14
[0.5.13]: https://github.com/tobilg/polyglot/compare/v0.5.12...v0.5.13
[0.5.12]: https://github.com/tobilg/polyglot/compare/v0.5.11...v0.5.12
[0.5.11]: https://github.com/tobilg/polyglot/compare/v0.5.10...v0.5.11
[0.5.10]: https://github.com/tobilg/polyglot/compare/v0.5.9...v0.5.10
[0.5.9]: https://github.com/tobilg/polyglot/compare/v0.5.8...v0.5.9
[0.5.8]: https://github.com/tobilg/polyglot/compare/v0.5.7...v0.5.8
[0.5.7]: https://github.com/tobilg/polyglot/compare/v0.5.6...v0.5.7
[0.5.6]: https://github.com/tobilg/polyglot/compare/v0.5.5...v0.5.6
[0.5.5]: https://github.com/tobilg/polyglot/compare/v0.5.4...v0.5.5
[0.5.4]: https://github.com/tobilg/polyglot/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/tobilg/polyglot/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/tobilg/polyglot/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/tobilg/polyglot/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/tobilg/polyglot/compare/v0.4.4...v0.5.0
[0.4.4]: https://github.com/tobilg/polyglot/compare/v0.4.3...v0.4.4
[0.4.3]: https://github.com/tobilg/polyglot/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/tobilg/polyglot/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/tobilg/polyglot/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/tobilg/polyglot/compare/v0.3.11...v0.4.0
[0.3.12]: https://github.com/tobilg/polyglot/compare/v0.3.11...v0.3.12
[0.3.11]: https://github.com/tobilg/polyglot/compare/v0.3.10...v0.3.11
[0.3.10]: https://github.com/tobilg/polyglot/compare/v0.3.9...v0.3.10
[0.3.9]: https://github.com/tobilg/polyglot/compare/v0.3.8...v0.3.9
[0.3.8]: https://github.com/tobilg/polyglot/compare/v0.3.7...v0.3.8
[0.3.7]: https://github.com/tobilg/polyglot/compare/v0.3.6...v0.3.7
[0.3.6]: https://github.com/tobilg/polyglot/compare/v0.3.5...v0.3.6
[0.3.5]: https://github.com/tobilg/polyglot/compare/v0.3.4...v0.3.5
[0.3.4]: https://github.com/tobilg/polyglot/compare/v0.3.3...v0.3.4
[0.3.3]: https://github.com/tobilg/polyglot/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/tobilg/polyglot/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/tobilg/polyglot/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/tobilg/polyglot/compare/v0.2.3...v0.3.0
[0.1.9]: https://github.com/tobilg/polyglot/compare/v0.1.8...v0.1.9
[0.1.8]: https://github.com/tobilg/polyglot/compare/v0.1.7...v0.1.8
[0.1.7]: https://github.com/tobilg/polyglot/compare/v0.1.6...v0.1.7
[0.1.6]: https://github.com/tobilg/polyglot/compare/v0.1.5...v0.1.6
