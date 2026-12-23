use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::fs;
use std::path::PathBuf;
use std::sync::{mpsc, Arc, OnceLock};
use std::thread::JoinHandle;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, Int8Builder, StringBuilder, UInt16Builder, UInt32Builder, UInt64Builder,
    UInt8Builder,
};
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use duckdb::types::Value as DuckValue;
use duckdb::{params_from_iter, AccessMode, Config, Connection, Row as DuckRow};
use elto_abi::{
    c_str_to_str, export_record_batch, export_schema, import_record_batch, import_schema,
    objects_schema, sql_loader::{c_dir_to_pathbuf, QueryBook}, table_list_to_batch, DriverVTable, OBJECTS_TABLE,
};

thread_local! {
    static LAST_CONNECT_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

static DRIVER_DIR: OnceLock<PathBuf> = OnceLock::new();
static QUERIES: OnceLock<Result<QueryBook, String>> = OnceLock::new();

#[no_mangle]
pub unsafe extern "C" fn elto_set_driver_dir(dir: *const c_char) {
    if let Some(path) = c_dir_to_pathbuf(dir) {
        let _ = DRIVER_DIR.set(path);
    }
}

fn queries() -> Result<&'static QueryBook, String> {
    QUERIES
        .get_or_init(|| {
            QueryBook::load_for_driver("elto_duckdb", DRIVER_DIR.get().map(|p| p.as_path()))
        })
        .as_ref()
        .map_err(|e| e.clone())
}

fn set_connect_error(msg: String) {
    let sanitized = msg.replace('\0', "");
    LAST_CONNECT_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(sanitized).ok();
    });
}

struct ActiveDuckDbStream {
    table: String,
    rx: mpsc::Receiver<Result<RecordBatch, String>>,
    join: Option<JoinHandle<Option<Connection>>>,
}

struct DuckDbConn {
    db: Option<Connection>,
    last_error: Option<CString>,
    cached_schemas: HashMap<String, (SchemaRef, Vec<String>)>,
    active_stream: Option<ActiveDuckDbStream>,
}

impl DuckDbConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
    }

    fn finish_active_stream(&mut self) {
        if let Some(mut stream) = self.active_stream.take() {
            drop(stream.rx);
            if let Some(handle) = stream.join.take() {
                if let Ok(Some(db)) = handle.join() {
                    self.db = Some(db);
                }
            }
        }
    }

    fn ensure_db(&mut self) -> Result<&mut Connection, String> {
        self.finish_active_stream();
        self.db
            .as_mut()
            .ok_or_else(|| "duckdb connection is unavailable after prior stream error".to_string())
    }
}

impl Drop for DuckDbConn {
    fn drop(&mut self) {
        self.finish_active_stream();
    }
}

fn parse_duckdb_uri(uri: &str) -> Result<PathBuf, String> {
    let path_str = uri
        .strip_prefix("duckdb://")
        .ok_or_else(|| format!("expected duckdb:// URI, got: {uri}"))?;
    if path_str.is_empty() {
        return Err("empty path in duckdb:// URI".to_string());
    }
    Ok(PathBuf::from(path_str))
}

fn split_schema_table(table: &str) -> (&str, &str) {
    match table.split_once('.') {
        Some((s, t)) if !s.is_empty() && !t.is_empty() => (s, t),
        _ => ("main", table),
    }
}

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn qualified_table(table: &str) -> String {
    let (schema, name) = split_schema_table(table);
    format!("{}.{}", quote_ident(schema), quote_ident(name))
}

fn duckdb_type_to_arrow(type_name: &str) -> DataType {
    match type_name.to_ascii_uppercase().as_str() {
        "BOOLEAN" | "BOOL" => DataType::Boolean,
        "TINYINT" | "INT1" => DataType::Int8,
        "SMALLINT" | "INT2" | "SHORT" => DataType::Int16,
        "INTEGER" | "INT" | "INT4" | "SIGNED" => DataType::Int32,
        "BIGINT" | "INT8" | "LONG" => DataType::Int64,
        "UTINYINT" => DataType::UInt8,
        "USMALLINT" => DataType::UInt16,
        "UINTEGER" => DataType::UInt32,
        "UBIGINT" => DataType::UInt64,
        "FLOAT" | "REAL" | "FLOAT4" => DataType::Float32,
        "DOUBLE" | "FLOAT8" => DataType::Float64,
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => DataType::Binary,
        _ => DataType::Utf8,
    }
}

fn arrow_type_to_duckdb_ddl(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 => "TINYINT",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INTEGER",
        DataType::Int64 => "BIGINT",
        DataType::UInt8 => "UTINYINT",
        DataType::UInt16 => "USMALLINT",
        DataType::UInt32 => "UINTEGER",
        DataType::UInt64 => "UBIGINT",
        DataType::Float16 | DataType::Float32 => "FLOAT",
        DataType::Float64 => "DOUBLE",
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => "BLOB",
        _ => "VARCHAR",
    }
}

fn is_duckdb_native_string_type(type_name: &str) -> bool {
    let upper = type_name.to_ascii_uppercase();
    matches!(upper.as_str(), "VARCHAR" | "CHAR" | "BPCHAR" | "TEXT" | "STRING")
}

fn fetch_schema_with_types(
    conn: &mut DuckDbConn,
    table: &str,
) -> Result<(SchemaRef, Vec<String>), String> {
    if let Some(entry) = conn.cached_schemas.get(table) {
        return Ok((Arc::clone(&entry.0), entry.1.clone()));
    }
    let (schema_name, table_name) = split_schema_table(table);
    let sql = queries()?.get("fetch_schema")?;
    let (fields, raw_types) = {
        let db = conn.ensure_db()?;
        let mut stmt = db
            .prepare(sql)
            .map_err(|e| format!("read_columns prepare failed for {table}: {e}"))?;
        let rows = stmt
            .query_map([schema_name, table_name], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(|e| format!("read_columns query failed for {table}: {e}"))?;

        let mut fields = Vec::new();
        let mut raw_types = Vec::new();
        for r in rows {
            let (col_name, data_type, is_nullable) =
                r.map_err(|e| format!("read_columns decode failed: {e}"))?;
            let nullable = !is_nullable.eq_ignore_ascii_case("NO");
            fields.push(Field::new(col_name, duckdb_type_to_arrow(&data_type), nullable));
            raw_types.push(data_type);
        }
        (fields, raw_types)
    };
    let schema = Arc::new(Schema::new(fields));
    conn.cached_schemas
        .insert(table.to_string(), (Arc::clone(&schema), raw_types.clone()));
    Ok((schema, raw_types))
}

fn fetch_schema(conn: &mut DuckDbConn, table: &str) -> Result<SchemaRef, String> {
    fetch_schema_with_types(conn, table).map(|(schema, _)| schema)
}

unsafe extern "C" fn connect_source(uri: *const c_char) -> *mut c_void {
    let uri_str = match c_str_to_str(uri) {
        Ok(s) => s,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    let path = match parse_duckdb_uri(uri_str) {
        Ok(p) => p,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    if !path.exists() {
        set_connect_error(format!(
            "duckdb source file does not exist: {}",
            path.display()
        ));
        return std::ptr::null_mut();
    }
    let config = match Config::default().access_mode(AccessMode::ReadOnly) {
        Ok(c) => c,
        Err(e) => {
            set_connect_error(format!("duckdb config failed: {e}"));
            return std::ptr::null_mut();
        }
    };
    let db = match Connection::open_with_flags(&path, config) {
        Ok(c) => c,
        Err(e) => {
            set_connect_error(format!("failed to open duckdb source {}: {e}", path.display()));
            return std::ptr::null_mut();
        }
    };
    let conn = DuckDbConn {
        db: Some(db),
        last_error: None,
        cached_schemas: HashMap::new(),
        active_stream: None,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

unsafe extern "C" fn list_tables(
    handle: *mut c_void,
    out_schema: *mut FFI_ArrowSchema,
    out_array: *mut FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
    let sql = match queries().and_then(|q| q.get("list_tables")) { Ok(s) => s, Err(e) => { conn.set_error(e); return -1; } };
    let res = (|| -> Result<Vec<String>, String> {
        let db = conn.ensure_db()?;
        let mut stmt = db
            .prepare(sql)
            .map_err(|e| format!("list_tables prepare failed: {e}"))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| format!("list_tables query failed: {e}"))?;
        let mut tables = Vec::new();
        for r in rows {
            tables.push(r.map_err(|e| format!("list_tables decode failed: {e}"))?);
        }
        Ok(tables)
    })();
    let tables = match res {
        Ok(t) => t,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let batch = match table_list_to_batch(&tables) {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = export_record_batch(&batch, out_schema, out_array) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn read_objects(
    handle: *mut c_void,
    out_schema: *mut FFI_ArrowSchema,
    out_array: *mut FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
    let sql = match queries().and_then(|q| q.get("read_objects")) { Ok(s) => s, Err(e) => { conn.set_error(e); return -1; } };
    let res = (|| -> Result<RecordBatch, String> {
        let db = conn.ensure_db()?;
        let mut stmt = db
            .prepare(sql)
            .map_err(|e| format!("read_objects prepare failed: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                ))
            })
            .map_err(|e| format!("read_objects query failed: {e}"))?;

        let mut b_schema = StringBuilder::new();
        let mut b_type = StringBuilder::new();
        let mut b_name = StringBuilder::new();
        let mut b_def = StringBuilder::new();
        let mut b_id = StringBuilder::new();
        let mut b_created = StringBuilder::new();
        let mut b_modified = StringBuilder::new();
        let mut b_rows = StringBuilder::new();
        let mut b_total = StringBuilder::new();
        let mut b_usage = StringBuilder::new();

        for r in rows {
            let (schema_name, object_type, object_name, definition_sql, object_id, row_count) =
                r.map_err(|e| format!("read_objects decode failed: {e}"))?;
            b_schema.append_value(&schema_name);
            b_type.append_value(&object_type);
            b_name.append_value(&object_name);
            b_def.append_value(&definition_sql);
            b_id.append_option(object_id);
            b_created.append_null();
            b_modified.append_null();
            b_rows.append_option(row_count);
            b_total.append_null();
            b_usage.append_null();
        }

        let columns: Vec<ArrayRef> = vec![
            Arc::new(b_schema.finish()),
            Arc::new(b_type.finish()),
            Arc::new(b_name.finish()),
            Arc::new(b_def.finish()),
            Arc::new(b_id.finish()),
            Arc::new(b_created.finish()),
            Arc::new(b_modified.finish()),
            Arc::new(b_rows.finish()),
            Arc::new(b_total.finish()),
            Arc::new(b_usage.finish()),
        ];
        RecordBatch::try_new(objects_schema(), columns)
            .map_err(|e| format!("failed to build __objects__ RecordBatch: {e}"))
    })();
    let batch = match res {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = export_record_batch(&batch, out_schema, out_array) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn read_columns(
    handle: *mut c_void,
    table: *const c_char,
    out_schema: *mut FFI_ArrowSchema,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let schema = match fetch_schema(conn, table_name) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = export_schema(schema.as_ref(), out_schema) {
        conn.set_error(e);
        return -1;
    }
    0
}

enum DuckColBuilder {
    Boolean(BooleanBuilder),
    Int8(Int8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    UInt8(UInt8Builder),
    UInt16(UInt16Builder),
    UInt32(UInt32Builder),
    UInt64(UInt64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
}

impl DuckColBuilder {
    fn from_data_type(dt: &DataType) -> Self {
        match dt {
            DataType::Boolean => Self::Boolean(BooleanBuilder::new()),
            DataType::Int8 => Self::Int8(Int8Builder::new()),
            DataType::Int16 => Self::Int16(Int16Builder::new()),
            DataType::Int32 => Self::Int32(Int32Builder::new()),
            DataType::Int64 => Self::Int64(Int64Builder::new()),
            DataType::UInt8 => Self::UInt8(UInt8Builder::new()),
            DataType::UInt16 => Self::UInt16(UInt16Builder::new()),
            DataType::UInt32 => Self::UInt32(UInt32Builder::new()),
            DataType::UInt64 => Self::UInt64(UInt64Builder::new()),
            DataType::Float32 => Self::Float32(Float32Builder::new()),
            DataType::Float64 => Self::Float64(Float64Builder::new()),
            DataType::Binary => Self::Binary(BinaryBuilder::new()),
            _ => Self::Utf8(StringBuilder::new()),
        }
    }

    fn push_from_row(&mut self, row: &DuckRow<'_>, idx: usize) -> Result<(), String> {
        match self {
            Self::Boolean(b) => b.append_option(
                row.get::<_, Option<bool>>(idx)
                    .map_err(|e| format!("read_batch decode bool col {idx}: {e}"))?,
            ),
            Self::Int8(b) => b.append_option(
                row.get::<_, Option<i8>>(idx)
                    .map_err(|e| format!("read_batch decode i8 col {idx}: {e}"))?,
            ),
            Self::Int16(b) => b.append_option(
                row.get::<_, Option<i16>>(idx)
                    .map_err(|e| format!("read_batch decode i16 col {idx}: {e}"))?,
            ),
            Self::Int32(b) => b.append_option(
                row.get::<_, Option<i32>>(idx)
                    .map_err(|e| format!("read_batch decode i32 col {idx}: {e}"))?,
            ),
            Self::Int64(b) => b.append_option(
                row.get::<_, Option<i64>>(idx)
                    .map_err(|e| format!("read_batch decode i64 col {idx}: {e}"))?,
            ),
            Self::UInt8(b) => b.append_option(
                row.get::<_, Option<u8>>(idx)
                    .map_err(|e| format!("read_batch decode u8 col {idx}: {e}"))?,
            ),
            Self::UInt16(b) => b.append_option(
                row.get::<_, Option<u16>>(idx)
                    .map_err(|e| format!("read_batch decode u16 col {idx}: {e}"))?,
            ),
            Self::UInt32(b) => b.append_option(
                row.get::<_, Option<u32>>(idx)
                    .map_err(|e| format!("read_batch decode u32 col {idx}: {e}"))?,
            ),
            Self::UInt64(b) => b.append_option(
                row.get::<_, Option<u64>>(idx)
                    .map_err(|e| format!("read_batch decode u64 col {idx}: {e}"))?,
            ),
            Self::Float32(b) => b.append_option(
                row.get::<_, Option<f32>>(idx)
                    .map_err(|e| format!("read_batch decode f32 col {idx}: {e}"))?,
            ),
            Self::Float64(b) => b.append_option(
                row.get::<_, Option<f64>>(idx)
                    .map_err(|e| format!("read_batch decode f64 col {idx}: {e}"))?,
            ),
            Self::Binary(b) => b.append_option(
                row.get::<_, Option<Vec<u8>>>(idx)
                    .map_err(|e| format!("read_batch decode blob col {idx}: {e}"))?,
            ),
            Self::Utf8(b) => b.append_option(
                row.get::<_, Option<String>>(idx)
                    .map_err(|e| format!("read_batch decode str col {idx}: {e}"))?,
            ),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Boolean(mut b) => Arc::new(b.finish()),
            Self::Int8(mut b) => Arc::new(b.finish()),
            Self::Int16(mut b) => Arc::new(b.finish()),
            Self::Int32(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::UInt8(mut b) => Arc::new(b.finish()),
            Self::UInt16(mut b) => Arc::new(b.finish()),
            Self::UInt32(mut b) => Arc::new(b.finish()),
            Self::UInt64(mut b) => Arc::new(b.finish()),
            Self::Float32(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Utf8(mut b) => Arc::new(b.finish()),
        }
    }
}

unsafe extern "C" fn read_batch(
    handle: *mut c_void,
    table: *const c_char,
    batch_size: usize,
    out_schema: *mut FFI_ArrowSchema,
    out_array: *mut FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s.to_string(),
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };

    let need_start = conn
        .active_stream
        .as_ref()
        .map_or(true, |s| s.table != table_name);

    if need_start {
        let (schema, raw_types) = match fetch_schema_with_types(conn, &table_name) {
            Ok(v) => v,
            Err(e) => {
                conn.set_error(e);
                return -1;
            }
        };
        if schema.fields().is_empty() {
            let empty = RecordBatch::new_empty(schema);
            if let Err(e) = export_record_batch(&empty, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            return 0;
        }

        let select_list = schema
            .fields()
            .iter()
            .zip(raw_types.iter())
            .map(|(f, raw_ty)| {
                let q = quote_ident(f.name());
                match f.data_type() {
                    DataType::Boolean
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Binary => q,
                    _ if is_duckdb_native_string_type(raw_ty) => q,
                    _ => format!("CAST({q} AS VARCHAR)"),
                }
            })
            .collect::<Vec<_>>()
            .join(", ");

        let sql = match queries().and_then(|q| {
            q.render(
                "read_batch",
                &[
                    ("select_list", &select_list),
                    ("table", &qualified_table(&table_name)),
                ],
            )
        }) {
            Ok(s) => s,
            Err(e) => {
                conn.set_error(e);
                return -1;
            }
        };

        let chunk_size = batch_size.max(1);
        let Some(db) = conn.db.take() else {
            conn.set_error("duckdb connection is unavailable".to_string());
            return -1;
        };
        let (tx, rx) = mpsc::sync_channel::<Result<RecordBatch, String>>(2);
        let schema_for_worker = Arc::clone(&schema);
        let join = std::thread::spawn(move || {
            let col_count = schema_for_worker.fields().len();
            let make_builders = || -> Vec<DuckColBuilder> {
                schema_for_worker
                    .fields()
                    .iter()
                    .map(|f| DuckColBuilder::from_data_type(f.data_type()))
                    .collect()
            };
            let res = (|| -> Result<(), String> {
                let mut stmt = db
                    .prepare(&sql)
                    .map_err(|e| format!("read_batch prepare failed: {e}"))?;
                let mut rows = stmt
                    .query([])
                    .map_err(|e| format!("read_batch query failed: {e}"))?;
                let mut builders = make_builders();
                let mut row_count = 0usize;

                while let Some(row) = rows
                    .next()
                    .map_err(|e| format!("read_batch row step failed: {e}"))?
                {
                    for idx in 0..col_count {
                        builders[idx].push_from_row(row, idx)?;
                    }
                    row_count += 1;
                    if row_count >= chunk_size {
                        let full = std::mem::replace(&mut builders, make_builders());
                        let arrays: Vec<ArrayRef> = full.into_iter().map(|b| b.finish()).collect();
                        let batch = RecordBatch::try_new(Arc::clone(&schema_for_worker), arrays)
                            .map_err(|e| format!("failed to build RecordBatch: {e}"))?;
                        if tx.send(Ok(batch)).is_err() {
                            return Ok(());
                        }
                        row_count = 0;
                    }
                }
                if row_count > 0 {
                    let arrays: Vec<ArrayRef> = builders.into_iter().map(|b| b.finish()).collect();
                    let batch = RecordBatch::try_new(Arc::clone(&schema_for_worker), arrays)
                        .map_err(|e| format!("failed to build RecordBatch: {e}"))?;
                    let _ = tx.send(Ok(batch));
                }
                Ok(())
            })();
            if let Err(e) = res {
                let _ = tx.send(Err(e));
            }
            Some(db)
        });

        conn.active_stream = Some(ActiveDuckDbStream {
            table: table_name.clone(),
            rx,
            join: Some(join),
        });
    }

    let recv_res = conn
        .active_stream
        .as_ref()
        .expect("active stream initialized")
        .rx
        .recv();

    match recv_res {
        Ok(Ok(batch)) => {
            if let Err(e) = export_record_batch(&batch, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            0
        }
        Ok(Err(e)) => {
            conn.finish_active_stream();
            conn.set_error(e);
            -1
        }
        Err(_) => {
            conn.finish_active_stream();
            let schema = conn
                .cached_schemas
                .get(&table_name)
                .map(|(s, _)| Arc::clone(s))
                .unwrap_or_else(|| Arc::new(Schema::empty()));
            let empty = RecordBatch::new_empty(schema);
            if let Err(e) = export_record_batch(&empty, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            0
        }
    }
}

unsafe extern "C" fn close_source(handle: *mut c_void) {
    if !handle.is_null() {
        drop(Box::from_raw(handle as *mut DuckDbConn));
    }
}

unsafe extern "C" fn connect_target(uri: *const c_char) -> *mut c_void {
    let uri_str = match c_str_to_str(uri) {
        Ok(s) => s,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    let path = match parse_duckdb_uri(uri_str) {
        Ok(p) => p,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            if let Err(e) = fs::create_dir_all(parent) {
                set_connect_error(format!(
                    "failed to create duckdb parent directory {}: {e}",
                    parent.display()
                ));
                return std::ptr::null_mut();
            }
        }
    }
    let db = match Connection::open(&path) {
        Ok(c) => c,
        Err(e) => {
            set_connect_error(format!("failed to open duckdb target {}: {e}", path.display()));
            return std::ptr::null_mut();
        }
    };
    let conn = DuckDbConn {
        db: Some(db),
        last_error: None,
        cached_schemas: HashMap::new(),
        active_stream: None,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

fn ensure_table_inner(conn: &mut DuckDbConn, table: &str, schema: &SchemaRef) -> Result<(), String> {
    if schema.fields().is_empty() {
        return Err(format!("cannot create duckdb table {table} with zero columns"));
    }
    let (schema_name, _) = split_schema_table(table);
    let schema_sql = if schema_name != "main" {
        Some(queries()?.render("ensure_schema", &[("schema", &quote_ident(schema_name))])?)
    } else {
        None
    };
    let col_defs = schema
        .fields()
        .iter()
        .map(|f| {
            format!(
                "{} {}",
                quote_ident(f.name()),
                arrow_type_to_duckdb_ddl(f.data_type())
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = queries()?.render("ensure_table", &[("table", &qualified_table(table)), ("col_defs", &col_defs)])?;
    let db = conn.ensure_db()?;
    if let Some(schema_sql) = schema_sql {
        db.execute(&schema_sql, [])
            .map_err(|e| format!("ensure_schema({schema_name}) failed: {e}"))?;
    }
    db.execute(&sql, [])
        .map_err(|e| format!("ensure_table({table}) failed: {e}"))?;
    conn.cached_schemas.remove(table);
    Ok(())
}

fn arrow_cell_to_duckdb(col: &ArrayRef, row_idx: usize) -> DuckValue {
    if col.is_null(row_idx) {
        return DuckValue::Null;
    }
    let any = col.as_any();
    if let Some(a) = any.downcast_ref::<BooleanArray>() {
        DuckValue::Boolean(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<Int8Array>() {
        DuckValue::TinyInt(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<Int16Array>() {
        DuckValue::SmallInt(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<Int32Array>() {
        DuckValue::Int(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<Int64Array>() {
        DuckValue::BigInt(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<UInt8Array>() {
        DuckValue::UTinyInt(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<UInt16Array>() {
        DuckValue::USmallInt(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<UInt32Array>() {
        DuckValue::UInt(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<UInt64Array>() {
        DuckValue::UBigInt(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<Float32Array>() {
        DuckValue::Float(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<Float64Array>() {
        DuckValue::Double(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<BinaryArray>() {
        DuckValue::Blob(a.value(row_idx).to_vec())
    } else if let Some(a) = any.downcast_ref::<LargeBinaryArray>() {
        DuckValue::Blob(a.value(row_idx).to_vec())
    } else if let Some(a) = any.downcast_ref::<FixedSizeBinaryArray>() {
        DuckValue::Blob(a.value(row_idx).to_vec())
    } else if let Some(a) = any.downcast_ref::<StringArray>() {
        DuckValue::Text(a.value(row_idx).to_string())
    } else if let Some(a) = any.downcast_ref::<LargeStringArray>() {
        DuckValue::Text(a.value(row_idx).to_string())
    } else {
        DuckValue::Null
    }
}

fn write_batch_inner(conn: &mut DuckDbConn, table: &str, batch: &RecordBatch) -> Result<(), String> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let schema = batch.schema();
    let num_cols = schema.fields().len();
    if num_cols == 0 {
        return Err(format!("target duckdb batch for {table} has no columns"));
    }

    let col_list = schema
        .fields()
        .iter()
        .map(|f| quote_ident(f.name()))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = (1..=num_cols)
        .map(|i| format!("?{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_sql = queries()?.render("insert_row", &[("table", &qualified_table(table)), ("columns", &col_list), ("placeholders", &placeholders)])?;

    let db = conn.ensure_db()?;
    let tx = db
        .transaction()
        .map_err(|e| format!("duckdb begin transaction failed: {e}"))?;
    {
        let mut stmt = tx
            .prepare(&insert_sql)
            .map_err(|e| format!("duckdb prepare insert failed: {e}"))?;
        for row_idx in 0..batch.num_rows() {
            let params: Vec<DuckValue> = (0..num_cols)
                .map(|col_idx| arrow_cell_to_duckdb(batch.column(col_idx), row_idx))
                .collect();
            stmt.execute(params_from_iter(params))
                .map_err(|e| format!("duckdb insert failed: {e}"))?;
        }
    }
    tx.commit()
        .map_err(|e| format!("duckdb commit transaction failed: {e}"))?;
    Ok(())
}

unsafe extern "C" fn write_objects(
    handle: *mut c_void,
    schema: *const FFI_ArrowSchema,
    array: *const FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
    let batch = match import_record_batch(schema, array) {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let batch_schema = batch.schema();
    if let Err(e) = ensure_table_inner(conn, OBJECTS_TABLE, &batch_schema) {
        conn.set_error(e);
        return -1;
    }
    if let Err(e) = write_batch_inner(conn, OBJECTS_TABLE, &batch) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn ensure_table(
    handle: *mut c_void,
    table: *const c_char,
    schema: *const FFI_ArrowSchema,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let arrow_schema = match import_schema(schema) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = ensure_table_inner(conn, table_name, &arrow_schema) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn write_batch(
    handle: *mut c_void,
    table: *const c_char,
    schema: *const FFI_ArrowSchema,
    array: *const FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let batch = match import_record_batch(schema, array) {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = write_batch_inner(conn, table_name, &batch) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn finish_table(_handle: *mut c_void, _table: *const c_char) -> i32 {
    0
}

unsafe extern "C" fn close_target(handle: *mut c_void) {
    close_source(handle);
}

unsafe extern "C" fn last_error(handle: *mut c_void) -> *const c_char {
    if handle.is_null() {
        return LAST_CONNECT_ERROR.with(|slot| {
            slot.borrow()
                .as_ref()
                .map_or(std::ptr::null(), |s| s.as_ptr())
        });
    }
    let conn = &*(handle as *const DuckDbConn);
    conn.last_error
        .as_ref()
        .map_or(std::ptr::null(), |s| s.as_ptr())
}

static VTABLE: DriverVTable = DriverVTable {
    connect_source,
    list_tables,
    read_objects,
    read_columns,
    read_batch,
    close_source,
    connect_target,
    write_objects,
    ensure_table,
    write_batch,
    finish_table,
    close_target,
    last_error,
};

#[no_mangle]
pub extern "C" fn elto_init() -> *const DriverVTable {
    &VTABLE
}

#[cfg(test)]
mod tests {
    use elto_abi::sql_loader::QueryBook;
    use std::path::Path;

    #[test]
    fn sql_resource_has_required_queries() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let book = QueryBook::load_for_driver("elto_duckdb", Some(dir)).expect("elto_duckdb.sql should load");
        assert!(book.get("fetch_schema").is_ok());
        assert!(book.get("list_tables").is_ok());
        assert!(book.get("read_objects").is_ok());
        assert!(book.render("read_batch", &[("select_list", "id"), ("table", "main.t")]).is_ok());
        assert!(book.render("ensure_schema", &[("schema", "s")]).is_ok());
        assert!(book.render("ensure_table", &[("table", "main.t"), ("col_defs", "id BIGINT")]).is_ok());
        assert!(book.render("insert_row", &[("table", "main.t"), ("columns", "id"), ("placeholders", "?1")]).is_ok());
    }
}
