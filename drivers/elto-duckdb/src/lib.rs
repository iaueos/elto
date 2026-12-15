use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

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
    objects_schema, table_list_to_batch, DriverVTable, OBJECTS_TABLE,
};

thread_local! {
    static LAST_CONNECT_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn set_connect_error(msg: String) {
    let sanitized = msg.replace('\0', "");
    LAST_CONNECT_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(sanitized).ok();
    });
}

struct DuckDbConn {
    db: Connection,
    last_error: Option<CString>,
    cached_schemas: HashMap<String, SchemaRef>,
    active_table: Option<String>,
    active_offset: usize,
}

impl DuckDbConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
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

fn fetch_schema(conn: &mut DuckDbConn, table: &str) -> Result<SchemaRef, String> {
    if let Some(schema) = conn.cached_schemas.get(table) {
        return Ok(Arc::clone(schema));
    }
    let (schema_name, table_name) = split_schema_table(table);
    let sql = "SELECT column_name, data_type, is_nullable \
               FROM information_schema.columns \
               WHERE table_schema = ?1 AND table_name = ?2 \
               ORDER BY ordinal_position";
    let mut stmt = conn
        .db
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
    for r in rows {
        let (col_name, data_type, is_nullable) =
            r.map_err(|e| format!("read_columns decode failed: {e}"))?;
        let nullable = !is_nullable.eq_ignore_ascii_case("NO");
        fields.push(Field::new(col_name, duckdb_type_to_arrow(&data_type), nullable));
    }
    let schema = Arc::new(Schema::new(fields));
    conn.cached_schemas
        .insert(table.to_string(), Arc::clone(&schema));
    Ok(schema)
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
        db,
        last_error: None,
        cached_schemas: HashMap::new(),
        active_table: None,
        active_offset: 0,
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
    let sql = "SELECT table_schema || '.' || table_name \
               FROM information_schema.tables \
               WHERE table_type = 'BASE TABLE' \
                 AND table_schema NOT IN ('information_schema', 'pg_catalog') \
                 AND table_name != '__objects__' \
               ORDER BY table_schema, table_name";
    let res = (|| -> Result<Vec<String>, String> {
        let mut stmt = conn
            .db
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
    let sql = "SELECT schema_name, 'TABLE' AS object_type, table_name, COALESCE(sql, ''), \
                      CAST(table_oid AS VARCHAR), CAST(estimated_size AS VARCHAR) \
               FROM duckdb_tables() \
               WHERE internal = false AND table_name != '__objects__' \
               UNION ALL \
               SELECT schema_name, 'VIEW' AS object_type, view_name, COALESCE(sql, ''), \
                      CAST(view_oid AS VARCHAR), NULL \
               FROM duckdb_views() \
               WHERE internal = false \
               UNION ALL \
               SELECT DISTINCT schema_name, 'FUNCTION' AS object_type, function_name, '', \
                      NULL, NULL \
               FROM duckdb_functions() \
               WHERE internal = false \
               ORDER BY 2, 1, 3";
    let res = (|| -> Result<RecordBatch, String> {
        let mut stmt = conn
            .db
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

    if conn.active_table.as_deref() != Some(table_name.as_str()) {
        conn.active_table = Some(table_name.clone());
        conn.active_offset = 0;
    }

    let schema = match fetch_schema(conn, &table_name) {
        Ok(s) => s,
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
        .map(|f| {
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
                _ => format!("CAST({q} AS VARCHAR)"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    let limit = batch_size.max(1) as i64;
    let offset = conn.active_offset as i64;
    let sql = format!(
        "SELECT {select_list} FROM {} LIMIT ?1 OFFSET ?2",
        qualified_table(&table_name)
    );
    let col_count = schema.fields().len();
    let schema_for_batch = Arc::clone(&schema);

    let res = (|| -> Result<RecordBatch, String> {
        let mut stmt = conn
            .db
            .prepare(&sql)
            .map_err(|e| format!("read_batch prepare failed: {e}"))?;
        let mut rows = stmt
            .query([limit, offset])
            .map_err(|e| format!("read_batch query failed: {e}"))?;

        let mut builders: Vec<DuckColBuilder> = schema_for_batch
            .fields()
            .iter()
            .map(|f| DuckColBuilder::from_data_type(f.data_type()))
            .collect();

        let mut row_count = 0usize;
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("read_batch row step failed: {e}"))?
        {
            for idx in 0..col_count {
                builders[idx].push_from_row(row, idx)?;
            }
            row_count += 1;
        }

        if row_count == 0 {
            return Ok(RecordBatch::new_empty(schema_for_batch));
        }
        let arrays: Vec<ArrayRef> = builders.into_iter().map(|b| b.finish()).collect();
        RecordBatch::try_new(schema_for_batch, arrays)
            .map_err(|e| format!("failed to build RecordBatch: {e}"))
    })();

    match res {
        Ok(batch) => {
            if batch.num_rows() == 0 {
                conn.active_table = None;
                conn.active_offset = 0;
            } else {
                conn.active_offset += batch.num_rows();
            }
            if let Err(e) = export_record_batch(&batch, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            0
        }
        Err(e) => {
            conn.set_error(e);
            -1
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
        db,
        last_error: None,
        cached_schemas: HashMap::new(),
        active_table: None,
        active_offset: 0,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

fn ensure_table_inner(conn: &mut DuckDbConn, table: &str, schema: &SchemaRef) -> Result<(), String> {
    if schema.fields().is_empty() {
        return Err(format!("cannot create duckdb table {table} with zero columns"));
    }
    let (schema_name, _) = split_schema_table(table);
    if schema_name != "main" {
        let schema_sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(schema_name));
        conn.db
            .execute(&schema_sql, [])
            .map_err(|e| format!("ensure_schema({schema_name}) failed: {e}"))?;
    }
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
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {} ({col_defs})",
        qualified_table(table)
    );
    conn.db
        .execute(&sql, [])
        .map_err(|e| format!("ensure_table({table}) failed: {e}"))?;
    conn.cached_schemas
        .insert(table.to_string(), Arc::clone(schema));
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
    let insert_sql = format!(
        "INSERT INTO {} ({col_list}) VALUES ({placeholders})",
        qualified_table(table)
    );

    let tx = conn
        .db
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
