# ELTO Specification & Low-Quota Build Plan (Rust)

## 1\. Overview & Architecture

* **Goal:** Build a modular, extensible Rust `elto` executable (`elto`) that extracts schemas, row data, and database object definitions (`views`, `stored procedures`, `functions`, `user-defined table types`, `triggers`) from **any** supported backend (`mssql`, `parquet`, `sqlite`, `duckdb`, `postgres`) and loads them into **any** supported backend symmetrically.  
* **Dynamic DLL Driver Architecture:** Every database driver is compiled as an independent dynamic library (`cdylib`: `.dll` on Windows, `.so` on Linux, `.dylib` on macOS) exposing a C-compatible ABI (`extern "C"`). The core `elto` binary loads driver libraries dynamically at runtime via `libloading` implicitly from the URI scheme (`<scheme>://...` \-\> `elto_<scheme>.dll` / `libelto_<scheme>.so` / `libelto_<scheme>.dylib`), checking the executable directory first and falling back to `./drivers/`, allowing new database drivers to be compiled and plugged in later without recompiling `elto` or configuring driver paths in `task.yaml`.  
* **Symmetric Bidirectional Drivers:** Every driver `.dll`/`.so` implements **both** source (read) and target (write) operations symmetrically. Any backend can act as `source` or `target` interchangeably.  
* **Zero-Parse Arrow C Data Interface Model (Option 1):** To eliminate JSON serialization and parsing across all `DriverVTable` function parameters while preserving data types and binary values (such as MSSQL `TIMESTAMP` / `ROWVERSION`), **all schema, catalog, table-list, and batch transfers across `DriverVTable` (`list_tables`, `read_objects`, `write_objects`, `read_columns`, `read_batch`, `ensure_table`, `write_batch`) use Apache Arrow C Data Interface structs (`FFI_ArrowSchema` and `FFI_ArrowArray`)**. `serde` and `serde_json` are removed from `elto-abi`.  
* **Catalog Optimization:** Extracts database object definitions (`__objects__`) **once per task** before looping over tables.

## 2\. CLI Contract

* **Invocation:**

```
elto <task.yaml>
```

* **Arguments:**  
  * `<task.yaml>` (required): Path to the YAML job definition file. No additional CLI flags exist; execution behavior (including metadata-only runs) is controlled inside `task.yaml`.

## 3\. YAML Task Schema (`task.yaml`)

### Top-Level Fields

* `tasks` (`list<Task>`, required): Sequential list of ELT tasks. (Driver libraries are resolved implicitly from each `source` / `target` URI scheme per Section 1: `elto_<scheme>.dll`, `libelto_<scheme>.so`, or `libelto_<scheme>.dylib` in `<exe_dir>` then `./drivers/`.)

### Task Object Fields

* `name` (`string`, required): Unique task identifier for logging and error reporting.  
* `source` (`string`, required): Connection URI whose scheme selects the source driver (`mssql://...`, `parquet://...`, `sqlite://...`, `duckdb://...`, `postgres://...`, or custom scheme).  
* `target` (`string`, required): Connection URI whose scheme selects the target driver.  
* `batch_size` (`usize`, optional, default: `1000`): Number of rows fetched and committed per batch. Not required in YAML unless overriding `1000`.  
* `data-transfer` (`bool` / `yes` \| `no`, optional, default: `yes`): When `yes`, transfers `__objects__` and table rows to `target`. When `no`, connects to `source`, discovers tables and object definitions, and prints the execution plan without writing any data to `target`.  
* `tables` (`list<string>`, optional): Explicit list of table names (or `schema.table`). If omitted or empty, syncs all non-system user tables. Target table names strip the schema prefix when it matches the source default schema (`dbo` for `mssql`, `public` for `postgres`, `main` for `duckdb`/`sqlite`) or when all source tables belong to a single schema.

*(Note: Database object extraction into `__objects__` is always enabled on data-transfer runs and requires no configuration property.)*

### Example `task.yaml`

```
tasks:
  - name: mssql_inspect_only
    source: "mssql://sa:Secret123@localhost:1433/Sales?TrustServerCertificate=true"
    target: "parquet://./output/sales_parquet"
    data-transfer: no

  - name: mssql_to_parquet
    source: "mssql://sa:Secret123@localhost:1433/Sales?TrustServerCertificate=true"
    target: "parquet://./output/sales_parquet"
    tables:
      - Customers
      - Orders

  - name: parquet_to_sqlite
    source: "parquet://./output/sales_parquet"
    target: "sqlite://./output/sales.sqlite"
    batch_size: 2000
```

## 4\. Core Arrow Data Model & Dynamic DLL Driver ABI

### 4.1 Zero-Parse Arrow Model (`elto-abi` crate)

All table schemas, row batches, object catalogs (`__objects__`), and table lists cross the `cdylib` boundary using Apache Arrow C Data Interface structs (`FFI_ArrowSchema` and `FFI_ArrowArray`)—no JSON serialization or parsing:

* **Table Schema (`FFI_ArrowSchema`):** Represents a struct schema whose child fields describe each column's name, Arrow `DataType`, and nullability. Target drivers map Arrow field types to target DDL types (for example, `DataType::Binary` / `DataType::FixedSizeBinary(8)` maps to `VARBINARY(MAX)` / `BINARY(8)` in MSSQL, `BYTEA` in PostgreSQL, `BLOB` in SQLite/DuckDB, and binary in Parquet—avoiding `CAST(timestamp AS NVARCHAR(MAX))` errors).  
* **Row Batch (`FFI_ArrowSchema` \+ `FFI_ArrowArray`):** Columnar Arrow array buffers paired with their schema. Source drivers read native values from their backend and build typed Arrow arrays; target drivers read Arrow array buffers directly and bind or write values without JSON parsing.  
* **`list_tables` Arrow Representation:** Returned as a single-column Arrow batch (`table_name: Utf8`) via `FFI_ArrowSchema` \+ `FFI_ArrowArray`.  
* **`__objects__` Schema (10 Columns via Arrow):** Returned and written as an Arrow batch with the fixed 10 columns `(schema_name, object_type, object_name, definition_sql, object_id, created, modified, row_count, total, usage)` where `object_type` is one of `"TABLE"`, `"VIEW"`, `"PROCEDURE"`, `"FUNCTION"`, `"TRIGGER"`, or `"USER_TABLE_TYPE"`. `definition_sql` stores `CREATE TABLE` DDL for tables and SQL module definitions for other objects; `row_count`, `total`, and `usage` (storage sizes in MB) are populated for tables when supported by the source backend. Target drivers can reuse their batch-writing path directly for `write_objects`.  
* **Ownership & Release Semantics:** The allocating library sets the `release` callback on `FFI_ArrowSchema` and `FFI_ArrowArray`. Calling `release` (or importing via `arrow-array` / `arrow-schema` FFI helpers) frees the underlying buffers using the allocator of the library that created them.

### 4.2 Dynamic Driver C-ABI Contract (`extern "C"`)

Each driver crate compiles as `crate-type = ["cdylib"]` and exports a single C entry point returning a `DriverVTable` struct of `extern "C"` function pointers using `FFI_ArrowSchema` and `FFI_ArrowArray` (and nul-terminated UTF-8 C strings only for URIs, table names, and error messages):

* `elto_init() -> *const DriverVTable`  
* **Source VTable Functions:**  
  * `connect_source(uri: *const c_char) -> *mut c_void`  
  * `list_tables(handle: *mut c_void, out_schema: *mut FFI_ArrowSchema, out_array: *mut FFI_ArrowArray) -> i32`  
  * `read_objects(handle: *mut c_void, out_schema: *mut FFI_ArrowSchema, out_array: *mut FFI_ArrowArray) -> i32`  
  * `read_columns(handle: *mut c_void, table: *const c_char, out_schema: *mut FFI_ArrowSchema) -> i32`  
  * `read_batch(handle: *mut c_void, table: *const c_char, batch_size: usize, out_schema: *mut FFI_ArrowSchema, out_array: *mut FFI_ArrowArray) -> i32` (returns `0` on success or non-zero on error; an `out_array` with `0` rows on success signals EOF)  
  * `close_source(handle: *mut c_void)`  
* **Target VTable Functions:**  
  * `connect_target(uri: *const c_char) -> *mut c_void`  
  * `write_objects(handle: *mut c_void, schema: *const FFI_ArrowSchema, array: *const FFI_ArrowArray) -> i32`  
  * `ensure_table(handle: *mut c_void, table: *const c_char, schema: *const FFI_ArrowSchema) -> i32`  
  * `write_batch(handle: *mut c_void, table: *const c_char, schema: *const FFI_ArrowSchema, array: *const FFI_ArrowArray) -> i32`  
  * `finish_table(handle: *mut c_void, table: *const c_char) -> i32`  
  * `close_target(handle: *mut c_void)`  
* **Error Helper:**  
  * `last_error(handle: *mut c_void) -> *const c_char`

## 5\. Symmetric Driver Mapping Rules & Consistent Arrow Usage

### 5.1 Driver Behavior Matrix

Every driver `.dll`/`.so` implements **both** source and target functions using `FFI_ArrowSchema` and `FFI_ArrowArray` parameters without JSON parsing:

| Driver Crate | URI Scheme | Source Behavior (Read to Arrow FFI) | Target Behavior (Write from Arrow FFI) |
| :---- | :---- | :---- | :---- |
| **`elto-mssql`** | `mssql://...` | Queries `sys.tables`, `sys.columns`, `sys.types`, `sys.objects` \+ `sys.sql_modules` \+ `sys.table_types` \+ `sys.partitions`/`sys.allocation_units` for `CREATE TABLE` DDL, `object_id`, `created`, `modified`, `row_count`, `total`, `usage`; reads typed values natively (including `timestamp`/`rowversion` as binary bytes without `CAST(... AS NVARCHAR(MAX))`) into Arrow arrays | Maps Arrow field types to SQL Server DDL (`NVARCHAR(MAX)`, `BIGINT`, `DOUBLE PRECISION`, `VARBINARY(MAX)`, etc.) and inserts batch rows inside transactions |
| **`elto-parquet`** | `parquet://...` | Lists `*.parquet` files (excluding `__objects__.parquet`), reads Arrow schema and `RecordBatch`es, and exports directly via Arrow C Data Interface; `read_objects` reads `__objects__.parquet` if present (or returns an empty 10-column Arrow batch if absent) | Writes `<table>.parquet` and `__objects__.parquet` directly from imported Arrow schema and `RecordBatch`es |
| **`elto-sqlite`** | `sqlite://...` | Queries `sqlite_master` & `PRAGMA table_info`, extracts tables/views/triggers with `rowid` (`object_id`), `COUNT(*)` (`row_count`), and `dbstat` storage sizes when available; builds Arrow arrays from SQLite values | Creates tables and `__objects__` with `TEXT` / `INTEGER` / `REAL` / `BLOB` columns matching Arrow types; reads Arrow arrays directly and inserts batches inside transactions |
| **`elto-duckdb`** | `duckdb://...` | Queries `information_schema`, `duckdb_views()`, `duckdb_functions()`; reads rows/columns into Arrow arrays | Creates tables and `__objects__` with DuckDB types matching Arrow schema; reads Arrow arrays directly and inserts batches inside transactions |
| **`elto-postgres`** | `postgres://...` | Queries `information_schema`, `pg_views`, `pg_proc`; decodes native Postgres values (including `BYTEA` as bytes) into Arrow arrays | Creates tables and `__objects__` with Postgres types (`TEXT`, `BIGINT`, `DOUBLE PRECISION`, `BYTEA`, etc.) matching Arrow schema; reads Arrow arrays directly and inserts batches inside transactions |

### 5.2 Consistent Arrow Implementation Across All Drivers

All drivers (`elto-mssql`, `elto-parquet`, `elto-sqlite`, `elto-duckdb`, `elto-postgres`) use `FFI_ArrowSchema` and `FFI_ArrowArray` consistently across every `DriverVTable` function parameter, eliminating JSON string serialization and parsing across the FFI boundary:

* **Source drivers (`list_tables`, `read_objects`, `read_columns`, `read_batch`):** Construct typed `arrow_array` / `arrow_schema` structures from backend rows/metadata and export them into `out_schema` and `out_array` via the Arrow C Data Interface.  
* **Target drivers (`write_objects`, `ensure_table`, `write_batch`):** Import `schema` (`*const FFI_ArrowSchema`) and `array` (`*const FFI_ArrowArray`) via Arrow FFI helpers, derive target column definitions from the Arrow schema, and read column arrays directly to bind parameters or write batches without JSON parsing.

## 6\. Workspace & Crate Stack

Use a Cargo workspace so the host CLI, shared Arrow C-ABI definitions, and each `.dll`/`.so` driver compile independently:

* `crates/elto-abi`: Shared `DriverVTable` C-ABI definitions and `FFI_ArrowSchema` / `FFI_ArrowArray` helpers (`arrow-array`, `arrow-schema`; no `serde` or `serde_json`).  
* `crates/elto-cli`: Host binary (`clap`, `serde`, `serde-saphyr`, `libloading`, `anyhow`, `arrow-array`, `arrow-schema`).  
* `drivers/elto-mssql`: `cdylib` using `tiberius`, `tokio`, `tokio-util`, `arrow-array`, `arrow-schema`.  
* `drivers/elto-parquet`: `cdylib` using `arrow-array`, `arrow-schema`, `parquet`.  
* `drivers/elto-sqlite`: `cdylib` using `rusqlite` (linked against a precompiled system or downloaded `sqlite3` library via `SQLITE3_LIB_DIR` / `SQLITE3_INCLUDE_DIR`, without the `bundled` feature), `arrow-array`, `arrow-schema`.  
* `drivers/elto-duckdb`: `cdylib` using `duckdb` dynamically linked against prebuilt `duckdb.lib`/`duckdb.dll` (`libduckdb.so`/`libduckdb.dylib` on Linux/macOS) via `DUCKDB_LIB_DIR` and `DUCKDB_INCLUDE_DIR` in `.cargo/config.toml` at build time, with the shared library next to `elto` or on `PATH`/library path at runtime, `arrow-array`, `arrow-schema`.  
* `drivers/elto-postgres`: `cdylib` using `tokio-postgres`, `tokio`, `arrow-array`, `arrow-schema`.

### 6.1 Precompiled Native Library Policy

The build system must obtain database access libraries as precompiled binaries (or pure-Rust protocol/format crates) rather than compiling C/C++ database engines from source during `cargo build`:

* **Pure-Rust drivers (`elto-mssql`, `elto-postgres`, `elto-parquet`):** Use `tiberius`, `tokio-postgres`, and `arrow`/`parquet` crates with no native C/C++ database engine compilation.
* **Precompiled native drivers (`elto-sqlite`, `elto-duckdb`):** Do not enable `bundled` features that compile SQLite or DuckDB from C/C++ source. Instead, link against precompiled `sqlite3` and `libduckdb` binaries provided by the OS or downloaded from official upstream releases and referenced via `.cargo/config.toml` / environment variables (`DUCKDB_LIB_DIR`, `DUCKDB_INCLUDE_DIR`, `SQLITE3_LIB_DIR`, `SQLITE3_INCLUDE_DIR`).

### 6.2 X-Copy Deployment Package

The repository provides packaging scripts (`scripts/package.sh` for Linux/macOS and `scripts/package.ps1` for Windows) to assemble a self-contained x-copy deploy directory (`dist/elto/`):

```text
dist/elto/
├── elto (or elto.exe)
├── duckdb.dll / libduckdb.so / libduckdb.dylib (and any other precompiled shared libs)
└── drivers/
    ├── elto_mssql.dll (or libelto_mssql.so / libelto_mssql.dylib)
    ├── elto_parquet.dll (or libelto_parquet.so / libelto_parquet.dylib)
    ├── elto_sqlite.dll (or libelto_sqlite.so / libelto_sqlite.dylib)
    ├── elto_duckdb.dll (or libelto_duckdb.so / libelto_duckdb.dylib)
    └── elto_postgres.dll (or libelto_postgres.so / libelto_postgres.dylib)
```

`.cargo/config.toml` sets `rpath` (`$ORIGIN` on Linux, `@loader_path` on macOS) so the executable and driver libraries locate co-located shared libraries in `dist/elto/` without requiring `LD_LIBRARY_PATH`, `DYLD_LIBRARY_PATH`, or `PATH` modifications.

## 7\. Antigravity Free-Tier Handoff & Progress Tracking (`PROGRESS.md`)

Because Antigravity's free tier has a weekly work-weighted quota and fresh agent sessions start with zero memory of prior chats, keep `PROGRESS.md` in the repository root (under 60 lines). Every Antigravity session reads `PROGRESS.md` first and updates it before finishing.

### 7.1 Repository Tracker File (`PROGRESS.md`)

```
# Build Progress (`elto`)

## Completed Steps
- [x] Step 1: CLI & YAML Config (`crates/elto-cli/src/main.rs`, `src/config.rs`, `PROGRESS.md`)
- [x] Step 2: Core Model, Dynamic DLL ABI & Driver Loader (`crates/elto-abi`, `crates/elto-cli/src/loader.rs`, `src/engine.rs`)
- [x] Step 3: MSSQL Bidirectional DLL Driver (`drivers/elto-mssql`)
- [x] Step 4: Parquet Bidirectional DLL Driver (`drivers/elto-parquet`)
- [x] Step 5: SQLite Bidirectional DLL Driver (`drivers/elto-sqlite`)
- [x] Step 6: DuckDB Bidirectional DLL Driver (`drivers/elto-duckdb`)
- [x] Step 7: PostgreSQL Bidirectional DLL Driver (`drivers/elto-postgres`)
- [x] Step 8: Error Hardening & Custom DLL Driver Template (`drivers/elto-template`)
- [ ] Step 9: fix previous naming project from "aelt" onto more pronouceable "elto" 
- [ ] Step 10: Migrate `elto-abi`, `elto-cli`, `elto-parquet`, and `elto-template` to Arrow FFI (Zero JSON)
- [ ] Step 11: Migrate `elto-mssql` to Arrow FFI & Fix `timestamp`/`rowversion` Handling
- [ ] Step 12: Migrate `elto-sqlite`, `elto-duckdb`, and `elto-postgres` to Arrow FFI

## Locked Public Interfaces (Do Not Rewrite Unless Broken)
- CLI: `elto <task.yaml>` (no flags)
- `config::TaskConfig`: `name`, `source`, `target`, `batch_size` (default `1000`), `data-transfer` (default `true`), `tables`
- `elto_abi::DriverVTable`: C-ABI FFI table (migrated from JSON to `FFI_ArrowSchema` and `FFI_ArrowArray` in Step 10; locked thereafter)

## Next Immediate Task
- **Target Step:** Step 9
- **Files to Edit:** `Cargo.toml`, `.cargo/config.toml`, `crates/*`, `drivers/*`, `PROGRESS.md`
- **Done Criteria:** All directories, crate names, prefixes, entry points (`elto_init`), and config paths renamed from `aelt` to `elto`; `cargo check` passes on the renamed crates; `PROGRESS.md` updated to target Step 10.
```

### 7.2 Session Handoff Protocol (Zero Re-Work)

1. **Git Commit Per Step:** Run `git add -A && git commit -m "<step>: <summary>"` locally after every verified step (starting with committing the working Step 8 baseline before Step 9). If an agent hits quota mid-step and leaves broken code, run `git checkout -- .` before starting the next session.  
2. **Scoped Session Prompt Template:** Start every new Antigravity chat with this exact prompt:  
     
   > "Read `elt-tool-specification.md` and `PROGRESS.md`. Execute ONLY the step listed under `Next Immediate Task` in `PROGRESS.md`. Do not modify already-checked steps or re-read completed driver crates unless needed by the step's compile errors. Run `cargo check`, then update `PROGRESS.md` with the completed step and the next step."  
     
3. **Minimal Error Loop:** If `cargo check` fails and quota is low, paste **only** the `rustc` error snippet and the single failing file path rather than asking the agent to explore the workspace.

## 8\. Step-by-Step Build Plan

### Steps 1–8 (Completed Baseline)

Steps 1 through 8 established the workspace, CLI, YAML config, dynamic driver loading, bidirectional drivers (`mssql`, `parquet`, `sqlite`, `duckdb`, `postgres`), error hardening, and `elto-template`.

### Step 9 : Rename previously misnamed projects 

* **Scope:** Rename all project directory names, source names, prefixes, functions, `.cargo/config.toml` (including updating `drivers/aelt-duckdb/shared-lib` to `drivers/elto-duckdb/shared-lib`), `Cargo.toml` manifests, and related references from `aelt` to `elto`.

### Step 10: Migrate `elto-abi`, `elto-cli`, `elto-parquet`, and `elto-template` to Arrow FFI (Zero JSON)

* **Scope:** Remove `serde_json` and `free_string` from `elto-abi`. Update `DriverVTable` so `list_tables`, `read_objects`, `write_objects`, `read_columns`, `read_batch`, `ensure_table`, and `write_batch` pass `FFI_ArrowSchema` and `FFI_ArrowArray` directly. Update `elto-cli` orchestrator/loader, `elto-parquet`, and `elto-template` to match.  
* **Verification:** `cargo check -p elto-abi -p elto-cli -p elto-parquet -p elto-template` passes cleanly.

### Step 11: Migrate `elto-mssql` to Arrow FFI & Fix `timestamp`/`rowversion` Handling

* **Scope:** Update `drivers/elto-mssql` to build and consume `FFI_ArrowSchema` and `FFI_ArrowArray` for schemas, `__objects__`, `list_tables`, and row batches. Inspect SQL Server column types (`sys.columns` \+ `sys.types`) and map `timestamp`/`rowversion` to binary (`DataType::Binary` / `Vec<u8>`) instead of executing `CAST([col] AS NVARCHAR(MAX))`.  
* **Verification:** `cargo check -p elto-mssql` passes and reading/writing tables containing `timestamp`/`rowversion` succeeds without error `529`.

### Step 12: Migrate `elto-sqlite`, `elto-duckdb`, and `elto-postgres` to Arrow FFI

* **Scope:** Update `drivers/elto-sqlite`, `drivers/elto-duckdb`, and `drivers/elto-postgres` to implement the Arrow FFI `DriverVTable` functions (`FFI_ArrowSchema` and `FFI_ArrowArray`) without JSON parsing, and remove the `bundled` feature from `drivers/elto-sqlite/Cargo.toml` so it links against a precompiled `sqlite3` library per Section 6.1.  
* **Verification:** `cargo build --workspace --release` compiles the CLI and all driver libraries cleanly.
