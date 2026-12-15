# elt tool (`elto`) 

Single, self-contained Rust Extract-Load-Transfer (ELT) executable (`elto`) that extracts table schemas, row data, and database object definitions (`views`, `stored procedures`, `functions`, `user-defined table types`) from supported sources and loads them into supported targets using a single YAML task file.

## Supported Backends & URI Schemes

| Backend | Role | Connection URI Format | Catalog (`__objects__`) Behavior |
| :--- | :--- | :--- | :--- |
| SQLite | Source / Target | `sqlite://path/to/db.sqlite` | Reads/writes non-system table, `views` and `triggers` via `sqlite_master` |
| PostgreSQL | Source / Target | `postgres://user:pass@host:5432/db` | Reads/writes non-system table, views (`pg_views`) and functions/procedures (`pg_proc`), triggers, sequences |
| SQL Server | Source | `mssql://user:pass@host:1433/db?TrustServerCertificate=true` | Reads views, procedures, functions (`sys.objects` / `sys.sql_modules`), and `sys.table_types`, triggers. sequence |
| DuckDB | Source / Target | `duckdb://path/to/db.duckdb` | Reads/writes tables, views (`duckdb_views()`) and functions (`duckdb_functions()`) and triggers |
| Parquet | Source / Target | `parquet://path/to/directory` | read as source; writes `<table_name>.parquet` and `__objects__.parquet` as target |

## Prerequisites

- **Rust toolchain** (`rustc` and `cargo`, latest stable)
- **Precompiled database libraries (no local C/C++ engine builds):**
  - `mssql`, `postgres`, and `parquet` use pure-Rust crates (`tiberius`, `tokio-postgres`, `arrow`/`parquet`) and require no external native libraries.
  - `sqlite` (`rusqlite` without `bundled`) links against a precompiled `sqlite3` library (`libsqlite3` from your OS package manager, or prebuilt `sqlite3` binaries via `SQLITE3_LIB_DIR` and `SQLITE3_INCLUDE_DIR`).
  - `duckdb` (`duckdb` without `bundled`) links against the official precompiled `libduckdb` release archive instead of compiling DuckDB from C++ source.

## Building from Source

1. Clone the repository:

```bash
git clone https://github.com/iaueos/elto.git
cd elto
```

2. Obtain precompiled native libraries (if not already installed on the system):
   - Download the precompiled `libduckdb` archive for your platform from DuckDB releases and extract its library and header files into `drivers/elto-duckdb/shared-lib` (configured via `DUCKDB_LIB_DIR` and `DUCKDB_INCLUDE_DIR` in `.cargo/config.toml`). Ensure `duckdb.dll` / `libduckdb.so` / `libduckdb.dylib` is next to the executable or on your library search path at runtime.
   - Ensure a precompiled `sqlite3` library is available (`libsqlite3` on Linux/macOS, or prebuilt `sqlite3` binaries via `SQLITE3_LIB_DIR` and `SQLITE3_INCLUDE_DIR` on Windows).

3. Verify dependencies and check compilation:

```bash
cargo check
```

4. Compile the standalone release binary:

```bash
cargo build --release   
```

The compiled executable is generated at:
- Windows: `target\release\elto.exe`
- Linux/macOS: `target/release/elto`

*(Note: Because all drivers use pure-Rust crates or precompiled native libraries, builds avoid compiling C/C++ database engines from source.)*

## X-Copy Deployment Package

To build a portable, self-contained bundle containing the main CLI executable, the `drivers/` directory, and required shared libraries (such as `duckdb.dll` / `libduckdb.so` / `libduckdb.dylib`):

- **Linux / macOS:**

```bash
./scripts/package.sh
```

- **Windows (PowerShell):**

```powershell
.\scripts\package.ps1
```

Both scripts run `cargo build --release --workspace` and output the deployable folder to `dist/elto/`, which can be copied directly to another machine.

## Usage

Run `elto` with a YAML task definition file:

```bash
elto <task.yaml> [--dry-run]
```

### CLI Arguments

- `<task.yaml>` (required): Path to the YAML configuration file containing sequential ELT tasks.
- `--dry-run` (optional): Validates `task.yaml`, resolves source and target adapters from the registry, connects to each source, and outputs discovered tables and `__objects__` counts without writing data.

## Configuration (`task.yaml`)

### Task Fields

| Field | Type | Required | Default | Description |
| :--- | :--- | :--- | :--- | :--- |
| `name` | `string` | Yes | — | Unique identifier for logging and error context |
| `source` | `string` | Yes | — | Source connection URI (`mssql://`, `postgres://`, `sqlite://`, `duckdb://`, `parquet://`) |
| `target` | `string` | Yes | — | Target connection URI (`postgres://`, `sqlite://`, `duckdb://`, `parquet://`) |
| `batch_size` | `usize` | No | `1000` | Number of rows fetched and committed per transaction batch |
| `include_objects` | `bool` | No | `true` | Extracts views, procedures, functions, and user-defined table types once per task into `__objects__` |
| `tables` | `list<string>` | No | All user tables | Explicit list of table names (or `schema.table`); omits system tables when unset or empty |

### Example `task.yaml`

```yaml
tasks:
  - name: mssql_to_sqlite
    source: "mssql://sa:Secret123@localhost:1433/Sales?TrustServerCertificate=true"
    target: "sqlite://./output/sales.sqlite"
    batch_size: 2000
    include_objects: true
    tables:
      - Customers
      - Orders

  - name: sqlite_to_parquet
    source: "sqlite://./output/sales.sqlite"
    target: "parquet://./output/sales_parquet"
    batch_size: 5000
    include_objects: true
```

### Example Execution

1. Validate connections and inspect object/table counts without modifying the target:

```bash
elto task.yaml --dry-run
```

2. Execute the ELT tasks:

```bash
elto task.yaml
```
