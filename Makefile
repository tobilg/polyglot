.PHONY: help \
        setup-sqlglot setup-clickhouse-tests setup-external \
        extract-fixtures extract-clickhouse-fixtures extract-all-fixtures \
        test-rust test-rust-all test-rust-identity test-rust-dialect \
        test-rust-transpile test-rust-pretty test-rust-roundtrip test-rust-matrix \
        test-rust-compat test-rust-errors test-rust-functions test-rust-custom test-rust-lib test-rust-feature-gates test-rust-verify \
        test-rust-verify-core test-rust-verify-release \
        test-rust-ci-core test-rust-ci-release-fixtures test-rust-ci-bindings test-rust-ci-feature-gates \
        test-rust-transpile-generic test-rust-parser test-rust-check \
        test-rust-clickhouse-parser test-rust-clickhouse-coverage \
        test-ffi build-go test-go test-go-integration \
        test-compare build-wasm build-wasi test-rust-wasi test-wasi-runtime prepare-wasi-examples test-wasi-examples clean-fixtures clean-clickhouse-fixtures clean-external clean \
        generate-bindings copy-bindings cargo-build-release \
        build-all build-ffi build-ffi-static generate-ffi-header build-ffi-example clean-ffi build-go \
        develop-python test-python build-python typecheck-python \
        python-docs-build python-docs-preview python-docs-deploy \
        bench-compare bench-rust bench-rust-parsing-report bench-python bench-parse bench-parse-quick bench-parse-full bench-simple bench-simple-quick bench-simple-full bench-transpile bench-transpile-quick \
        bench-performance bench-allocations bench-python-concurrency bench-native-profiles bench-performance-all \
        playground-dev playground-build playground-preview playground-deploy \
        documentation-dev documentation-build documentation-preview documentation-deploy \
        fmt fmt-check lint-rust lint-sdk check-consistency docs-check \
        dev validate bump-version

# =============================================================================
# Pinned External Project Versions
# =============================================================================

SQLGLOT_REPO := https://github.com/tobymao/sqlglot.git
SQLGLOT_REF := v30.27.0

CLICKHOUSE_REPO := https://github.com/ClickHouse/ClickHouse.git
CLICKHOUSE_REF := v26.10.2.103-stable

PYTHON_RELEASE_PROFILE := python_release
PYTHON_BENCH_BUILD_ENV := MATURIN_PEP517_ARGS="--profile $(PYTHON_RELEASE_PROFILE)"

# Default target
help:
	@echo "Polyglot Development Commands"
	@echo "=============================="
	@echo ""
	@echo "Fixture Management:"
	@echo "  make setup-external          - Clone external repos (sqlglot, ClickHouse)"
	@echo "  make extract-fixtures        - Extract sqlglot test fixtures"
	@echo "  make extract-clickhouse-fixtures - Extract ClickHouse test fixtures"
	@echo "  make extract-all-fixtures    - Extract all fixtures (sqlglot + ClickHouse)"
	@echo "  make clean-fixtures          - Remove extracted sqlglot fixtures"
	@echo "  make clean-clickhouse-fixtures - Remove ClickHouse fixtures"
	@echo "  make clean-external          - Remove external project clones"
	@echo ""
	@echo "Rust Tests (fast):"
	@echo "  make test-rust           - Run SQLGlot-named Rust tests"
	@echo "  make test-rust-all       - Run all sqlglot fixture tests"
	@echo "  make test-rust-lib       - Run lib unit tests"
	@echo "  make test-rust-feature-gates - Check optional Cargo feature combinations"
	@echo "  make test-rust-check     - Compile Rust test targets without running them"
	@echo "  make test-rust-verify    - Check benchmarks and run full Rust verification incl. FFI"
	@echo "  make test-rust-ci-core   - CI core/debug suite, including the standalone example"
	@echo "  make test-rust-ci-release-fixtures - CI pretty-print and ClickHouse release tests"
	@echo "  make test-rust-ci-bindings - CI WASM/WASI/FFI tests and Go integration library"
	@echo "  make test-rust-ci-feature-gates - CI capability and single-dialect WASM checks"
	@echo ""
	@echo "  SQLGlot Fixture Tests:"
	@echo "  make test-rust-identity         - Generic identity tests"
	@echo "  make test-rust-dialect          - Dialect identity tests"
	@echo "  make test-rust-transpile        - Transpilation tests"
	@echo "  make test-rust-pretty           - Pretty-printing tests"
	@echo "  make test-rust-transpile-generic - Normalization/transpile tests (test_transpile.py)"
	@echo "  make test-rust-parser           - Parser round-trip/error tests (test_parser.py)"
	@echo ""
	@echo "  Additional Tests:"
	@echo "  make test-rust-roundtrip - Organized roundtrip unit tests"
	@echo "  make test-rust-matrix    - Dialect matrix transpilation tests"
	@echo "  make test-rust-compat    - SQLGlot compatibility tests"
	@echo "  make test-rust-errors    - Error handling tests"
	@echo "  make test-rust-functions - Function-focused unit tests"
	@echo "  make test-rust-custom   - Custom dialect tests (DataFusion, etc.)"
	@echo "  make test-ffi           - Run C FFI crate tests"
	@echo "  make test-go            - Run Go SDK unit tests"
	@echo "  make test-go-integration - Build FFI and run Go SDK integration tests"
	@echo "  make test-rust-wasi      - Run WASI protocol tests on the host"
	@echo "  make test-wasi-runtime   - Build WASI and test in wazero"
	@echo "  make test-wasi-examples  - Build WASI and check Go/Node.js examples (see docs/wasi.md)"
	@echo ""
	@echo "  ClickHouse Tests:"
	@echo "  make test-rust-clickhouse-parser   - ClickHouse parser tests"
	@echo "  make test-rust-clickhouse-coverage - ClickHouse coverage tests (report-only)"
	@echo ""
	@echo "Full Comparison (slow, ~60s):"
	@echo "  make test-compare        - Run JS comparison tool (requires WASM build)"
	@echo ""
	@echo "Benchmarks:"
	@echo "  make bench-compare       - Compare polyglot-sql vs sqlglot performance"
	@echo "  make bench-rust          - Run Rust benchmarks (JSON output)"
	@echo "  make bench-rust-parsing-report - Run rust_parsing bench + generate Markdown report"
	@echo "  make bench-python        - Run Python sqlglot benchmarks (JSON output)"
	@echo "  make bench-parse         - Parse benchmark (core-only: polyglot + sqlglot)"
	@echo "  make bench-parse-quick   - Parse benchmark fast mode (core-only + quick)"
	@echo "  make bench-parse-full    - Parse benchmark (all available parsers)"
	@echo "  make bench-simple        - Simple parse benchmark (core-only, median-of-5)"
	@echo "  make bench-simple-quick  - Simple parse benchmark fast mode"
	@echo "  make bench-simple-full   - Simple parse benchmark (all available parsers)"
	@echo "  make bench-transpile     - Transpile benchmark (polyglot vs sqlglot)"
	@echo "  make bench-transpile-quick - Transpile benchmark fast mode"
	@echo "  make bench-performance   - Benchmark dialect construction and tokenizer/parser hotspots"
	@echo "  make bench-allocations   - Report allocations for dialect, tokenizer, and parser operations"
	@echo "  make bench-python-concurrency - Benchmark Python parse/transpile caller concurrency"
	@echo "  make bench-native-profiles - Compare native size and speed release profiles"
	@echo "  make bench-performance-all - Run all focused performance benchmarks"
	@echo ""
	@echo "Build:"
	@echo "  make generate-bindings   - Generate TypeScript bindings (ts-rs) and copy to SDK"
	@echo "  make copy-bindings       - Copy bindings from Rust crate to TypeScript SDK"
	@echo "  make build-wasm          - Build WASM package"
	@echo "  make build-wasi          - Build the portable WASI command module"
	@echo "  make prepare-wasi-examples - Build and copy the module into both WASI examples"
	@echo "  make cargo-build-release - Build core Rust crate with the native performance profile"
	@echo "  make build-ffi           - Build C FFI shared/static library"
	@echo "  make build-ffi-static    - Build C FFI static library"
	@echo "  make generate-ffi-header - Generate C header via cbindgen/build.rs"
	@echo "  make build-ffi-example   - Build and run C example"
	@echo "  make build-go            - Compile the Go SDK"
	@echo "  make develop-python      - Build/install Python extension in uv-managed env"
	@echo "  make test-python         - Run Python bindings pytest suite"
	@echo "  make build-python        - Build Python wheels (maturin)"
	@echo "  make typecheck-python    - Type-check Python package stubs"
	@echo "  make python-docs-build   - Build Python API docs into packages/python-docs/dist"
	@echo "  make python-docs-preview - Preview Python API docs"
	@echo "  make python-docs-deploy  - Deploy Python API docs to Cloudflare Pages"
	@echo "  make build-all           - Build everything"
	@echo "  make fmt                 - Format all code (Rust + TypeScript SDK)"
	@echo "  make fmt-check           - Check Rust and TypeScript SDK formatting"
	@echo "  make lint-rust           - Run strict Clippy on wrapper/catalog crates"
	@echo "  make lint-sdk            - Run Biome checks for the TypeScript SDK"
	@echo "  make check-consistency   - Check versions, dialect metadata, and active docs"
	@echo "  make docs-check          - Validate metadata, Rust example, and Python docs (no version updates)"
	@echo "  make dev                 - Run quick development checks"
	@echo "  make validate            - Run validation before commit"
	@echo ""
	@echo "Documentation:"
	@echo "  make documentation-dev      - Run documentation dev server"
	@echo "  make documentation-build    - Build documentation for production"
	@echo "  make documentation-preview  - Preview documentation production build"
	@echo "  make documentation-deploy   - Deploy documentation to Cloudflare Pages"
	@echo ""
	@echo "Playground:"
	@echo "  make playground-dev         - Run playground dev server"
	@echo "  make playground-build       - Build playground for production"
	@echo "  make playground-preview     - Preview production build"
	@echo "  make playground-deploy      - Deploy to Cloudflare Pages"
	@echo ""
	@echo "Release:"
	@echo "  make bump-version V=x.y.z - Bump version in all crates and packages"
	@echo ""
	@echo "Clean:"
	@echo "  make clean               - Remove all build artifacts"
	@echo "  make clean-fixtures      - Remove extracted sqlglot fixtures"
	@echo "  make clean-clickhouse-fixtures - Remove ClickHouse fixtures"
	@echo "  make clean-ffi           - Remove generated FFI header/example artifacts"
	@echo "  make clean-external      - Remove external project clones"

# =============================================================================
# External Project Setup
# =============================================================================

# Clone sqlglot repo at pinned tag
setup-sqlglot:
	@if [ ! -d external-projects/sqlglot/.git ]; then \
		echo "Cloning sqlglot at $(SQLGLOT_REF)..."; \
		mkdir -p external-projects; \
		git clone --depth=1 --branch $(SQLGLOT_REF) $(SQLGLOT_REPO) external-projects/sqlglot; \
		echo "sqlglot cloned."; \
	else \
		echo "sqlglot already present."; \
	fi

# Sparse clone ClickHouse test files
setup-clickhouse-tests:
	@if [ ! -d external-projects/clickhouse/.git ]; then \
		echo "Cloning ClickHouse tests (sparse, $(CLICKHOUSE_REF))..."; \
		mkdir -p external-projects/clickhouse; \
		cd external-projects/clickhouse && \
			git init && \
			git remote add origin $(CLICKHOUSE_REPO) && \
			git sparse-checkout init --cone && \
			git sparse-checkout set tests/queries/0_stateless && \
			git fetch --depth=1 origin $(CLICKHOUSE_REF) && \
			git checkout FETCH_HEAD; \
		echo "ClickHouse test files cloned."; \
	else \
		echo "ClickHouse test files already present."; \
	fi

# Clone all external repos
setup-external: setup-sqlglot setup-clickhouse-tests

# =============================================================================
# Fixture Extraction
# =============================================================================

# Extract sqlglot test fixtures directly to crate test dir
extract-fixtures: setup-sqlglot
	@echo "Extracting fixtures from sqlglot Python tests..."
	@uv run python3 tools/sqlglot-extract/extract-tests.py
	@echo "Done! Fixtures in crates/polyglot-sql/tests/sqlglot_fixtures/"

# Extract ClickHouse SQL tests into custom fixture JSON files
extract-clickhouse-fixtures: setup-clickhouse-tests
	@echo "Extracting ClickHouse test fixtures..."
	@uv run --with sqlglot python3 tools/clickhouse-extract/extract-clickhouse-tests.py
	@echo "Done! Fixtures in crates/polyglot-sql/tests/custom_fixtures/clickhouse/"

# Extract all fixtures (sqlglot + ClickHouse)
extract-all-fixtures: extract-fixtures extract-clickhouse-fixtures

# =============================================================================
# Rust Tests (Fast Iteration)
# =============================================================================

# Run all sqlglot compatibility tests
test-rust:
	cargo test -p polyglot-sql sqlglot -- --nocapture

# Run only generic identity tests
test-rust-identity:
	cargo test -p polyglot-sql sqlglot_identity -- --nocapture

# Run dialect-specific identity tests
test-rust-dialect:
	cargo test -p polyglot-sql sqlglot_dialect -- --nocapture

# Run transpilation tests
test-rust-transpile:
	cargo test -p polyglot-sql sqlglot_transpilation -- --nocapture

# Run pretty-printing tests
test-rust-pretty:
	cargo test -p polyglot-sql sqlglot_pretty -- --nocapture

# Run lib unit tests
test-rust-lib:
	cargo test --lib -p polyglot-sql

# Check capabilities separately so Cargo feature unification cannot mask dependencies.
test-rust-feature-gates:
	cargo check -p polyglot-sql --no-default-features --features dialect-hana
	cargo check -p polyglot-sql --no-default-features --features generate,dialect-hana
	cargo check -p polyglot-sql --no-default-features --features transpile,dialect-hana
	cargo check -p polyglot-sql --no-default-features
	@for feature in generate transpile builder ast-tools semantic openlineage diff planner time \
		function-catalog-clickhouse function-catalog-duckdb function-catalog-all-dialects; do \
		cargo check -p polyglot-sql --no-default-features --features "$$feature" || exit $$?; \
	done
	cargo check -p polyglot-sql --no-default-features --features dialect-clickhouse
	cargo check -p polyglot-sql --no-default-features --features generate,dialect-clickhouse
	cargo check -p polyglot-sql --no-default-features --features transpile,dialect-clickhouse,dialect-postgresql
	cargo check -p polyglot-sql --no-default-features --features transpile,dialect-tsql
	cargo check -p polyglot-sql --no-default-features --features transpile,dialect-fabric
	cargo check -p polyglot-sql --no-default-features --features transpile,dialect-vertica
	cargo check -p polyglot-sql --no-default-features --features dialect-snowflake
	cargo check -p polyglot-sql --no-default-features --features generate,dialect-snowflake
	cargo check -p polyglot-sql --no-default-features --features transpile,dialect-snowflake
	cargo check -p polyglot-sql --no-default-features --features ast-tools,dialect-snowflake
	cargo check -p polyglot-sql --no-default-features --features semantic,generate
	cargo check -p polyglot-sql --no-default-features --features semantic,dialect-snowflake
	cargo check -p polyglot-sql --no-default-features --features semantic,dialect-clickhouse
	cargo check -p polyglot-sql --no-default-features --features openlineage,dialect-clickhouse
	cargo check -p polyglot-sql --no-default-features --features builder,diff,planner,time,dialect-clickhouse
	cargo check -p polyglot-sql-wasm --no-default-features
	cargo check -p polyglot-sql-wasm
	cargo test -p polyglot-sql --lib

# Run all sqlglot fixture tests
test-rust-all:
	cargo test -p polyglot-sql --test sqlglot_identity --test sqlglot_dialect_identity \
		--test sqlglot_transpilation --test sqlglot_pretty \
		--test sqlglot_transpile --test sqlglot_parser -- --nocapture

# Compile benchmarks and run lib + fixtures + custom dialects + ClickHouse + FFI tests.
# Keep local verification sequential; CI gives each suite its own runner/target directory.
test-rust-verify:
	@$(MAKE) test-rust-verify-core
	@$(MAKE) test-rust-verify-release
	@$(MAKE) test-ffi

# Shared recipes keep local verification and the CI suite selections in sync.
test-rust-verify-core:
	@echo "=== Compile performance benchmarks ==="
	@cargo check -p polyglot-sql --benches
	@echo ""
	@echo "=== Lib unit tests ==="
	@cargo test --lib -p polyglot-sql
	@cargo test -p polyglot-sql --test deserialize_payloads
	@cargo test -p polyglot-sql --test deep_nesting_regression
	@cargo test -p polyglot-sql --test transform_regression
	@cargo test -p polyglot-sql --test fixture_update_regression
	@cargo test -p polyglot-sql --test clickhouse_regression
	@cargo test -p polyglot-sql --test postgres_explain_options
	@cargo test -p polyglot-sql --test dialect_matrix
	@cargo test -p polyglot-sql --test duckdb_order_by_all
	@cargo test -p polyglot-sql --test duckdb_integer_division
	@cargo test -p polyglot-sql --test sqlite_integer_division
	@cargo test -p polyglot-sql --test mod_precedence
	@cargo test -p polyglot-sql --test duckdb_unreserved_relation_aliases
	@cargo test -p polyglot-sql --test duckdb_regex_operators
	@cargo test -p polyglot-sql --test duckdb_strftime_sqlite
	@cargo test -p polyglot-sql --test numeric_exponent_boundaries
	@cargo test -p polyglot-sql --test duckdb_decimal_precision
	@cargo test -p polyglot-sql --test query_analysis
	@cargo test -p polyglot-sql --test query_analysis_regression
	@cargo test -p polyglot-sql --test is_predicate_precedence
	@cargo test -p polyglot-sql --test duckdb_json_arrow_context
	@cargo test -p polyglot-sql --test quoted_relation_columns
	@cargo test -p polyglot-sql --test oracle_flashback
	@cargo test -p polyglot-sql --test spark_date_trunc_regression
	@cargo test -p polyglot-sql --test duckdb_single_item_in
	@cargo test -p polyglot-sql --test from_values_query_modifiers
	@cargo test -p polyglot-sql --test from_subquery_set_operation
	@cargo test -p polyglot-sql --test window_after_set_operation
	@cargo test -p polyglot-sql --test mysql_date_format_postgres
	@cargo test -p polyglot-sql --test sqlite_date_casts --test sqlite_datediff
	@echo ""
	@echo "=== Generic identity tests ==="
	@cargo test --test sqlglot_identity test_sqlglot_identity_all -p polyglot-sql -- --nocapture
	@echo ""
	@echo "=== Dialect identity tests ==="
	@cargo test --test sqlglot_dialect_identity test_sqlglot_dialect_identity_all -p polyglot-sql -- --nocapture
	@echo ""
	@echo "=== Transpilation tests ==="
	@cargo test --test sqlglot_transpilation test_sqlglot_transpilation_all -p polyglot-sql -- --nocapture
	@echo ""
	@echo "=== Transpile generic tests ==="
	@cargo test --test sqlglot_transpile test_sqlglot_transpile_all -p polyglot-sql -- --nocapture
	@echo ""
	@echo "=== Parser tests ==="
	@cargo test --test sqlglot_parser test_sqlglot_parser_all -p polyglot-sql -- --nocapture
	@echo ""
	@echo "=== Custom dialect tests ==="
	@cargo test --test custom_dialect_tests -p polyglot-sql -- --nocapture

test-rust-verify-release:
	@echo "=== Pretty-print tests ==="
	@cargo test --test sqlglot_pretty test_sqlglot_pretty_all -p polyglot-sql --release -- --nocapture
	@echo ""
	@echo "=== ClickHouse parser tests ==="
	@cargo test --test custom_clickhouse_parser -p polyglot-sql --release -- --nocapture
	@echo ""
	@echo "=== ClickHouse coverage tests ==="
	@cargo test --test custom_clickhouse_coverage -p polyglot-sql --release -- --nocapture

# Four suites used by the CI matrix on both release and non-release events.
# Fixture extraction remains explicit so these targets also work with local fixtures.
test-rust-ci-core:
	@$(MAKE) test-rust-verify-core
	cargo check --manifest-path examples/rust/Cargo.toml

test-rust-ci-release-fixtures:
	RUST_MIN_STACK=16777216 $(MAKE) test-rust-verify-release

# The Go integration job consumes this shared library from the same run.
test-rust-ci-bindings: export CARGO_PROFILE_DEV_DEBUG ?= 0
test-rust-ci-bindings:
	cargo test -p polyglot-sql-wasm --lib -- --nocapture
	@$(MAKE) test-rust-wasi
	@$(MAKE) test-ffi
	cargo build -p polyglot-sql-ffi

test-rust-ci-feature-gates:
	@$(MAKE) test-rust-feature-gates
	cargo check -p polyglot-sql-wasm --no-default-features --features "console_error_panic_hook,dialect-clickhouse"

# Run normalization/transpile tests from test_transpile.py
test-rust-transpile-generic:
	cargo test -p polyglot-sql --test sqlglot_transpile -- --nocapture

# Run parser round-trip/error tests from test_parser.py
test-rust-parser:
	cargo test -p polyglot-sql --test sqlglot_parser -- --nocapture

# -----------------------------------------------------------------------------
# Additional Rust Tests
# -----------------------------------------------------------------------------

# Run organized roundtrip unit tests
test-rust-roundtrip:
	cargo test -p polyglot-sql --test identity_roundtrip -- --nocapture

# Run dialect matrix transpilation tests
test-rust-matrix:
	cargo test -p polyglot-sql --test dialect_matrix -- --nocapture

# Run SQLGlot compatibility tests
test-rust-compat:
	cargo test -p polyglot-sql --test sqlglot_compat -- --nocapture

# Run error handling tests
test-rust-errors:
	cargo test -p polyglot-sql --test error_handling -- --nocapture

# Run function-focused unit tests
test-rust-functions:
	cargo test -p polyglot-sql --lib function -- --nocapture

# Run custom dialect tests (auto-discovers all dialects in custom_fixtures/)
test-rust-custom:
	cargo test -p polyglot-sql --test custom_dialect_tests -- --nocapture

# Quick check - just compile tests
test-rust-check:
	cargo check -p polyglot-sql --tests

# Run FFI crate tests
test-ffi:
	cargo test -p polyglot-sql-ffi -- --nocapture

# Build Go SDK packages
build-go:
	cd packages/go && go build ./...

# Run Go SDK unit tests. Integration tests are skipped unless POLYGLOT_SQL_FFI_PATH is set.
test-go:
	cd packages/go && go test ./...

# Build the native FFI library and run Go SDK integration tests against it.
test-go-integration: build-ffi
	cd packages/go && \
		ffi_lib=libpolyglot_sql_ffi.so; \
		case "$$(uname -s)" in \
			Darwin) ffi_lib=libpolyglot_sql_ffi.dylib ;; \
			MINGW*|MSYS*|CYGWIN*) ffi_lib=polyglot_sql_ffi.dll ;; \
		esac; \
		POLYGLOT_SQL_FFI_PATH="../../target/ffi_release/$$ffi_lib" go test ./...

# -----------------------------------------------------------------------------
# ClickHouse Tests
# -----------------------------------------------------------------------------

# Run ClickHouse parser tests
test-rust-clickhouse-parser:
	cargo test --test custom_clickhouse_parser -p polyglot-sql --release -- --nocapture

# Run ClickHouse coverage tests
test-rust-clickhouse-coverage:
	cargo test --test custom_clickhouse_coverage -p polyglot-sql --release -- --nocapture

# =============================================================================
# Full Comparison (Reference Implementation)
# =============================================================================

# Run full JS comparison tool (calls Python sqlglot)
test-compare: build-wasm
	cd tools/sqlglot-compare && npm run build && node dist/index.js compare

# =============================================================================
# Benchmarks (Performance Comparison)
# =============================================================================

# Compare polyglot-sql vs sqlglot performance
bench-compare:
	@uv run python3 tools/bench-compare/compare.py

# Run Rust benchmarks (JSON output)
bench-rust:
	@cargo run --example bench_json -p polyglot-sql --release

# Run rust_parsing Criterion bench and render Markdown summary report
bench-rust-parsing-report:
	@cargo bench -p polyglot-sql --bench rust_parsing -- --noplot
	@uv run python3 tools/bench-compare/criterion_to_markdown.py \
		--criterion-dir target/criterion \
		--group rust_parse_quick_equivalent/parse_one \
		--queries short,long,tpch,crazy \
		--title "Rust Parsing Benchmark Report" \
		--output target/criterion/rust_parsing_report.md
	@echo "Wrote target/criterion/rust_parsing_report.md"
	@cat target/criterion/rust_parsing_report.md

# Run Python sqlglot benchmarks (JSON output)
bench-python:
	@uv run --project tools/bench-compare --locked python3 tools/bench-compare/bench_sqlglot.py

# Parse benchmark (core): polyglot-sql (Rust/PyO3) vs sqlglot[c] native extensions via pyperf
bench-parse:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_parse.py --quiet --core-only

# Parse benchmark (core/quick): faster but less stable timings
bench-parse-quick:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_parse.py --quiet --core-only --quick

# Parse benchmark (full): include optional third-party parsers when available
bench-parse-full:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_parse.py --quiet

# Simple parse benchmark (core/quick): polyglot-sql vs sqlglot, median-of-5
bench-simple-quick:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_simple.py --core-only

# Simple parse benchmark (core): polyglot-sql vs sqlglot, median-of-5
bench-simple:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_simple.py --core-only

# Simple parse benchmark (full): include optional third-party parsers
bench-simple-full:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_simple.py

# Transpile benchmark: polyglot-sql (Rust/PyO3) vs sqlglot[c] native extensions via pyperf
bench-transpile:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_transpile.py --quiet

# Transpile benchmark (quick): faster but less stable timings
bench-transpile-quick:
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql && \
		uv run --project tools/bench-compare python3 tools/bench-compare/bench_transpile.py --quiet --quick

bench-performance:
	@cargo bench -p polyglot-sql --bench performance_hotspots -- --noplot

bench-allocations:
	@mkdir -p target/performance
	@cargo bench -p polyglot-sql --bench allocation_hotspots -- --quiet | tee target/performance/allocations.jsonl

bench-python-concurrency:
	@mkdir -p target/performance
	@$(PYTHON_BENCH_BUILD_ENV) uv sync --project tools/bench-compare --reinstall-package polyglot-sql
	@uv run --project tools/bench-compare python3 tools/bench-compare/bench_python_concurrency.py \
		--output target/performance/python-concurrency.json

bench-native-profiles:
	@uv run python3 tools/bench-compare/bench_native_profiles.py \
		--output target/performance/native-profiles.json

bench-performance-all: bench-performance bench-allocations bench-python-concurrency bench-native-profiles

# =============================================================================
# Build
# =============================================================================

# Generate TypeScript bindings (ts-rs) and copy to SDK
generate-bindings:
	@echo "Generating TypeScript bindings..."
	cargo test -p polyglot-sql --lib --features bindings export_typescript_types
	@echo "Bindings generated in crates/polyglot-sql/bindings/"
	@$(MAKE) copy-bindings

# Copy generated bindings from Rust crate to TypeScript SDK
copy-bindings:
	@echo "Copying bindings to packages/sdk/src/generated/..."
	@mkdir -p packages/sdk/src/generated
	@rm -rf packages/sdk/src/generated/*.ts
	@cp crates/polyglot-sql/bindings/*.ts packages/sdk/src/generated/
	@echo "Copied $$(ls packages/sdk/src/generated/*.ts | wc -l | tr -d ' ') type files."

# Build WASM package (full, all dialects)
build-wasm:
	cd packages/sdk && pnpm run build:wasm
	cd packages/sdk && pnpm run build

# Build the WASI command module.
#
# This is a different artifact from build-wasm: that one is a wasm-bindgen
# module for a JavaScript host, this one is a WASI command that speaks JSON on
# stdin and stdout. A host embeds the .wasm and runs it in a WebAssembly
# runtime, so there is nothing to install and nothing to locate at run time.
# Go hosts can use wazero, which needs no cgo.
#
# panic = "abort" from the release profile turns a Rust panic into a bare trap
# with no message, so build with WASI_PROFILE=dev when diagnosing one.
WASI_TARGET ?= wasm32-wasip1
WASI_PROFILE ?= release
# Cargo writes the dev profile to target/<triple>/debug, not .../dev, so the
# artifact directory is not always the profile name.
WASI_OUT_DIR = $(if $(CARGO_TARGET_DIR),$(CARGO_TARGET_DIR),target)/$(WASI_TARGET)/$(if $(filter dev,$(WASI_PROFILE)),debug,$(WASI_PROFILE))
WASI_ARTIFACT = $(WASI_OUT_DIR)/polyglot_sql_wasi.wasm
build-wasi:
	@rustup target list --installed | grep -q '^$(WASI_TARGET)$$' || \
		{ echo "Missing target $(WASI_TARGET). Run: rustup target add $(WASI_TARGET)"; exit 1; }
	cargo build -p polyglot-sql-wasi --target $(WASI_TARGET) \
		$(if $(filter release,$(WASI_PROFILE)),--release,--profile $(WASI_PROFILE))
	@ls -lh "$(WASI_ARTIFACT)"

# Protocol tests for the WASI module, run on the host target so no WebAssembly
# runtime is needed.
test-rust-wasi:
	cargo test -p polyglot-sql-wasi

# Protocol tests against the built WASI module in a real WebAssembly runtime.
#
# Native tests cannot catch target-specific stack limits. The linker controls
# the module's linear-memory stack, while runtime call stack usage also depends
# on the host architecture. Run on amd64 and arm64: a passing runtime test on
# one architecture does not cover the other.
test-wasi-runtime: build-wasi
	cd tools/wasi-smoke && POLYGLOT_WASI_MODULE="$(abspath $(WASI_ARTIFACT))" go test ./...

prepare-wasi-examples: build-wasi
	cp "$(WASI_ARTIFACT)" examples/wasi-go/polyglot_sql_wasi.wasm
	cp "$(WASI_ARTIFACT)" examples/wasi-typescript/polyglot_sql_wasi.wasm

# Install the standalone TypeScript example's locked dependencies first:
# pnpm --dir examples/wasi-typescript install --frozen-lockfile
test-wasi-examples: prepare-wasi-examples
	cd examples/wasi-go && CGO_ENABLED=0 go vet ./... && CGO_ENABLED=0 go test ./... && CGO_ENABLED=0 go run .
	pnpm --dir examples/wasi-typescript typecheck
	pnpm --dir examples/wasi-typescript test
	pnpm --dir examples/wasi-typescript start

# Build everything (release-safe order)
build-all:
	@$(MAKE) cargo-build-release
	@$(MAKE) build-ffi
	@$(MAKE) build-python
	@$(MAKE) generate-bindings
	@$(MAKE) build-wasm

# Build core Rust crate with the native performance profile
cargo-build-release:
	cargo build -p polyglot-sql --profile native_release

# Build C FFI shared/static libraries with unwind panic strategy
build-ffi:
	cargo build -p polyglot-sql-ffi --profile ffi_release

# Build C FFI static library (same build, staticlib is emitted with cdylib)
build-ffi-static:
	cargo build -p polyglot-sql-ffi --profile ffi_release

# Build Python extension in development mode (uv-managed)
develop-python:
	cd crates/polyglot-sql-python && uv sync --group dev --no-install-project && uv run --no-sync maturin develop

# Run Python tests
test-python:
	cd crates/polyglot-sql-python && uv sync --group dev --reinstall-package polyglot-sql && uv run --no-sync pytest

# Build Python wheels (release)
build-python:
	cd crates/polyglot-sql-python && uv sync --group dev --no-install-project && uv run --no-sync maturin build --profile $(PYTHON_RELEASE_PROFILE)

# Type-check Python package/stubs
typecheck-python:
	cd crates/polyglot-sql-python && uv sync --group dev --reinstall-package polyglot-sql && uv run --no-sync pyright python/polyglot_sql/

# Generate C header via build.rs/cbindgen
generate-ffi-header:
	cargo build -p polyglot-sql-ffi --profile ffi_release
	@echo "Header generated at: crates/polyglot-sql-ffi/polyglot_sql.h"

# Build and run the C example
build-ffi-example: build-ffi
	cd examples/c && \
		cc -o polyglot_example main.c \
			-I../../crates/polyglot-sql-ffi \
			../../target/ffi_release/libpolyglot_sql_ffi.a && \
		./polyglot_example

# =============================================================================
# Development Workflow
# =============================================================================

# Format all code (Rust + TypeScript SDK)
fmt:
	cargo fmt --all
	cd packages/sdk && npm run format

# Check formatting without modifying files.
fmt-check:
	cargo fmt --all -- --check
	cd packages/sdk && pnpm run format:check

# Keep strict Clippy scoped until the core crate's existing lint debt is resolved.
lint-rust:
	cargo clippy -p polyglot-sql-function-catalogs --all-targets --all-features -- -D warnings
	cargo clippy -p polyglot-sql-ffi --all-targets --no-deps -- -D warnings
	cargo clippy -p polyglot-sql-wasm --lib --no-deps -- -D warnings
	cargo clippy -p polyglot-sql-python --lib --no-deps -- -D warnings
	cargo clippy -p polyglot-sql-wasi --all-targets --no-deps -- -D warnings

lint-sdk:
	cd packages/sdk && pnpm run lint

# Keep release metadata, public dialect lists, and active documentation synchronized.
check-consistency:
	python3 -m unittest discover -s scripts/tests
	python3 scripts/check_project_consistency.py

docs-check: check-consistency
	cargo check --manifest-path examples/rust/Cargo.toml
	$(MAKE) python-docs-build

# Quick development cycle: check + test
dev: test-rust-check test-rust

# Full validation before commit
validate: test-rust test-compare
	@echo "All tests passed!"

# =============================================================================
# Documentation
# =============================================================================

# Run documentation dev server
documentation-dev:
	cd packages/documentation && pnpm run dev

# Build documentation for production
documentation-build:
	cd packages/documentation && pnpm run build

# Preview production build
documentation-preview:
	cd packages/documentation && pnpm run preview

# Deploy to Cloudflare Pages
documentation-deploy: documentation-build
	cd packages/documentation && pnpm run deploy

# Build Python API docs to packages/python-docs/dist (overwrite mode)
python-docs-build:
	cd packages/python-docs && pnpm run build

# Preview Python API docs
python-docs-preview: python-docs-build
	cd packages/python-docs && pnpm run preview

# Deploy Python API docs to Cloudflare Pages
python-docs-deploy: python-docs-build
	cd packages/python-docs && pnpm run deploy

# =============================================================================
# Playground
# =============================================================================

# Run playground dev server
playground-dev:
	cd packages/playground && pnpm run dev

# Build playground for production
playground-build:
	cd packages/playground && pnpm run build

# Preview production build
playground-preview:
	cd packages/playground && pnpm run preview

# Deploy to Cloudflare Pages
playground-deploy: playground-build
	cd packages/playground && pnpm run deploy

# =============================================================================
# Release
# =============================================================================

# Bump version in all crates and packages (usage: make bump-version V=0.1.1)
bump-version:
ifndef V
	$(error Usage: make bump-version V=x.y.z)
endif
	@echo "Bumping version to $(V)..."
	cargo set-version $(V)
	# Cargo has already modified the working tree; pnpm must not commit or tag it.
	pnpm -r version $(V) --no-git-tag-version --no-git-checks --allow-same-version
	python3 scripts/check_project_consistency.py --sync-version-references
	cargo update --manifest-path examples/rust/Cargo.toml -p polyglot-sql
	$(MAKE) check-consistency
	@echo "Version bumped to $(V) in all crates and packages."

# =============================================================================
# Clean
# =============================================================================

# Remove extracted sqlglot fixtures
clean-fixtures:
	rm -rf crates/polyglot-sql/tests/sqlglot_fixtures

# Remove generated ClickHouse fixture files
clean-clickhouse-fixtures:
	rm -rf crates/polyglot-sql/tests/custom_fixtures/clickhouse

# Remove external project clones
clean-external:
	rm -rf external-projects/sqlglot
	rm -rf external-projects/clickhouse

# Remove all build artifacts
clean:
	@echo "Cleaning build artifacts..."
	cargo clean
	rm -rf crates/polyglot-sql-wasm/pkg
	rm -rf packages/sdk/dist
	rm -rf packages/sdk/node_modules
	rm -rf packages/sdk/wasm
	rm -rf packages/sdk/wasm-web
	rm -rf tools/sqlglot-compare/dist
	rm -rf tools/sqlglot-compare/node_modules
	rm -rf packages/playground/dist
	rm -rf packages/playground/node_modules
	@echo "Clean complete."

# Remove FFI generated artifacts (header and C example binary)
clean-ffi:
	rm -f crates/polyglot-sql-ffi/polyglot_sql.h
	rm -f examples/c/polyglot_example
