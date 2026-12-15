use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use elto_abi::{
    c_str_to_str, export_record_batch, export_schema, import_record_batch, import_schema,
    objects_schema, table_list_to_batch, DriverVTable, OBJECTS_TABLE,
};
use rusqlite::types::{Value as SqlValue, ValueRef};
use rusqlite::{params_from_iter, Connection, OpenFlags};

thread_local! {
    static LAST_CONNECT_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn set_connect_error(msg: String) {
    let sanitized = msg.replace('\0', "");
    LAST_CONNECT_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(sanitized).ok();
    });
}

struct SqliteConn {
    db: Connection,
    last_error: Option<CString>,
    cached_schemas: HashMap<String, SchemaRef>,
    active_table: Option<String>,
    active_offset: usize,
}

impl SqliteConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
    }
}

fn parse_sqlite_uri(uri: &str) -> Result<PathBuf, String> {
    let path_str = uri
        .strip_prefix("sqlite://")
        .ok_or_else(|| format!("expected sqlite:// URI, got: {uri}"))?;
    if path_str.is_empty() {
        return Err("empty path in sqlite:// URI".to_string());
    }
    Ok(PathBuf::from(path_str))
}

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn sqlite_type_to_arrow(decl_type: &str) -> DataType {
    let upper = decl_type.to_ascii_uppercase();
    if upper.contains("INT") {
        DataType::Int64
    } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
        DataType::Float64
    } else if upper.contains("BLOB") {
        DataType::Binary
    } else if upper.contains("BOOL") {
        DataType::Boolean
    } else {
        DataType::Utf8
    }
}

fn arrow_type_to_sqlite_ddl(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "INTEGER",
        DataType::Float16 | DataType::Float32 | DataType::Float64 => "REAL",
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => "BLOB",
        _ => "TEXT",
    }
}

fn fetch_schema(conn: &mut SqliteConn, table: &str) -> Result<SchemaRef, String> {
    if let Some(schema) = conn.cached_schemas.get(table) {
        return Ok(Arc::clone(schema));
    }
    let sql = format!("PRAGMA table_info({})", quote_ident(table));
    let mut stmt = conn
        .db
        .prepare(&sql)
        .map_err(|e| format!("PRAGMA table_info failed for {table}: {e}"))?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        })
        .map_err(|e| format!("PRAGMA table_info query failed for {table}: {e}"))?;

    let mut fields = Vec::new();
    for r in rows {
        let (name, decl_type, notnull) =
            r.map_err(|e| format!("PRAGMA table_info decode failed: {e}"))?;
        fields.push(Field::new(
            name,
            sqlite_type_to_arrow(&decl_type),
            notnull == 0,
        ));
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
    let path = match parse_sqlite_uri(uri_str) {
        Ok(p) => p,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    if !path.exists() {
        set_connect_error(format!(
            "sqlite source file does not exist: {}",
            path.display()
        ));
        return std::ptr::null_mut();
    }
    let db = match Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY) {
        Ok(c) => c,
        Err(e) => {
            set_connect_error(format!("failed to open sqlite source {}: {e}", path.display()));
            return std::ptr::null_mut();
        }
    };
    let conn = SqliteConn {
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
    let conn = &mut *(handle as *mut SqliteConn);
    let sql = "SELECT name FROM sqlite_master \
               WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name != '__objects__' \
               ORDER BY name";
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
    let conn = &mut *(handle as *mut SqliteConn);
    let sql = "SELECT rowid, UPPER(type), name, COALESCE(sql, '') \
               FROM sqlite_master \
               WHERE type IN ('table', 'view', 'trigger') \
                 AND name NOT LIKE 'sqlite_%' \
                 AND name != '__objects__' \
               ORDER BY type, name";
    let res = (|| -> Result<RecordBatch, String> {
        let mut raw_items = Vec::new();
        {
            let mut stmt = conn
                .db
                .prepare(sql)
                .map_err(|e| format!("read_objects prepare failed: {e}"))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                })
                .map_err(|e| format!("read_objects query failed: {e}"))?;
            for r in rows {
                raw_items.push(r.map_err(|e| format!("read_objects decode failed: {e}"))?);
            }
        }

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

        for (rowid, object_type, object_name, definition_sql) in raw_items {
            let (row_count, total, usage) = if object_type == "TABLE" {
                let count_sql = format!("SELECT COUNT(*) FROM {}", quote_ident(&object_name));
                let rc = conn
                    .db
                    .query_row(&count_sql, [], |r| r.get::<_, i64>(0))
                    .ok()
                    .map(|c| c.to_string());

                let (tot, usg) = match conn.db.query_row(
                    "SELECT SUM(pgsize), SUM(pgsize - unused) FROM dbstat WHERE name = ?1",
                    [&object_name],
                    |r| Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<i64>>(1)?)),
                ) {
                    Ok((Some(t), Some(u))) => (
                        Some(format!("{:.2}", t as f64 / (1024.0 * 1024.0))),
                        Some(format!("{:.2}", u as f64 / (1024.0 * 1024.0))),
                    ),
                    _ => (None, None),
                };
                (rc, tot, usg)
            } else {
                (None, None, None)
            };

            b_schema.append_value("main");
            b_type.append_value(&object_type);
            b_name.append_value(&object_name);
            b_def.append_value(&definition_sql);
            b_id.append_value(rowid.to_string());
            b_created.append_null();
            b_modified.append_null();
            b_rows.append_option(row_count);
            b_total.append_option(total);
            b_usage.append_option(usage);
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
    let conn = &mut *(handle as *mut SqliteConn);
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

enum SqliteColBuilder {
    Boolean(BooleanBuilder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
}

impl SqliteColBuilder {
    fn from_data_type(dt: &DataType) -> Self {
        match dt {
            DataType::Boolean => Self::Boolean(BooleanBuilder::new()),
            DataType::Int64 => Self::Int64(Int64Builder::new()),
            DataType::Float64 => Self::Float64(Float64Builder::new()),
            DataType::Binary => Self::Binary(BinaryBuilder::new()),
            _ => Self::Utf8(StringBuilder::new()),
        }
    }

    fn push_value(&mut self, val: ValueRef<'_>) {
        match self {
            Self::Boolean(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i != 0),
                ValueRef::Real(f) => b.append_value(f != 0.0),
                ValueRef::Text(s) => b.append_value(
                    std::str::from_utf8(s)
                        .is_ok_and(|t| matches!(t.trim(), "1" | "true" | "TRUE")),
                ),
                ValueRef::Blob(bytes) => b.append_value(!bytes.is_empty()),
            },
            Self::Int64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i),
                ValueRef::Real(f) => b.append_value(f as i64),
                ValueRef::Text(s) => match std::str::from_utf8(s).ok().and_then(|t| t.trim().parse::<i64>().ok()) {
                    Some(i) => b.append_value(i),
                    None => b.append_null(),
                },
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Float64(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Real(f) => b.append_value(f),
                ValueRef::Integer(i) => b.append_value(i as f64),
                ValueRef::Text(s) => match std::str::from_utf8(s).ok().and_then(|t| t.trim().parse::<f64>().ok()) {
                    Some(f) => b.append_value(f),
                    None => b.append_null(),
                },
                ValueRef::Blob(_) => b.append_null(),
            },
            Self::Binary(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Blob(bytes) | ValueRef::Text(bytes) => b.append_value(bytes),
                ValueRef::Integer(i) => b.append_value(i.to_le_bytes()),
                ValueRef::Real(f) => b.append_value(f.to_le_bytes()),
            },
            Self::Utf8(b) => match val {
                ValueRef::Null => b.append_null(),
                ValueRef::Integer(i) => b.append_value(i.to_string()),
                ValueRef::Real(f) => b.append_value(f.to_string()),
                ValueRef::Text(bytes) => b.append_value(String::from_utf8_lossy(bytes)),
                ValueRef::Blob(bytes) => {
                    let mut hex = String::with_capacity(2 + bytes.len() * 2);
                    hex.push_str("0x");
                    for byte in bytes {
                        use std::fmt::Write;
                        let _ = write!(&mut hex, "{byte:02x}");
                    }
                    b.append_value(hex);
                }
            },
        }
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Boolean(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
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
    let conn = &mut *(handle as *mut SqliteConn);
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
        .map(|f| quote_ident(f.name()))
        .collect::<Vec<_>>()
        .join(", ");
    let limit = batch_size.max(1) as i64;
    let offset = conn.active_offset as i64;
    let sql = format!(
        "SELECT {select_list} FROM {} LIMIT ?1 OFFSET ?2",
        quote_ident(&table_name)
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

        let mut builders: Vec<SqliteColBuilder> = schema_for_batch
            .fields()
            .iter()
            .map(|f| SqliteColBuilder::from_data_type(f.data_type()))
            .collect();

        let mut row_count = 0usize;
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("read_batch row step failed: {e}"))?
        {
            for idx in 0..col_count {
                let val = row
                    .get_ref(idx)
                    .map_err(|e| format!("read_batch get_ref({idx}) failed: {e}"))?;
                builders[idx].push_value(val);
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
        drop(Box::from_raw(handle as *mut SqliteConn));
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
    let path = match parse_sqlite_uri(uri_str) {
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
                    "failed to create sqlite parent directory {}: {e}",
                    parent.display()
                ));
                return std::ptr::null_mut();
            }
        }
    }
    let db = match Connection::open(&path) {
        Ok(c) => c,
        Err(e) => {
            set_connect_error(format!("failed to open sqlite target {}: {e}", path.display()));
            return std::ptr::null_mut();
        }
    };
    let conn = SqliteConn {
        db,
        last_error: None,
        cached_schemas: HashMap::new(),
        active_table: None,
        active_offset: 0,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

fn ensure_table_inner(conn: &mut SqliteConn, table: &str, schema: &SchemaRef) -> Result<(), String> {
    if schema.fields().is_empty() {
        return Err(format!("cannot create sqlite table {table} with zero columns"));
    }
    let col_defs = schema
        .fields()
        .iter()
        .map(|f| {
            format!(
                "{} {}",
                quote_ident(f.name()),
                arrow_type_to_sqlite_ddl(f.data_type())
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {} ({col_defs})",
        quote_ident(table)
    );
    conn.db
        .execute(&sql, [])
        .map_err(|e| format!("ensure_table({table}) failed: {e}"))?;
    conn.cached_schemas
        .insert(table.to_string(), Arc::clone(schema));
    Ok(())
}

fn arrow_cell_to_sqlite(col: &ArrayRef, row_idx: usize) -> SqlValue {
    if col.is_null(row_idx) {
        return SqlValue::Null;
    }
    let any = col.as_any();
    if let Some(a) = any.downcast_ref::<BooleanArray>() {
        SqlValue::Integer(if a.value(row_idx) { 1 } else { 0 })
    } else if let Some(a) = any.downcast_ref::<Int8Array>() {
        SqlValue::Integer(a.value(row_idx) as i64)
    } else if let Some(a) = any.downcast_ref::<Int16Array>() {
        SqlValue::Integer(a.value(row_idx) as i64)
    } else if let Some(a) = any.downcast_ref::<Int32Array>() {
        SqlValue::Integer(a.value(row_idx) as i64)
    } else if let Some(a) = any.downcast_ref::<Int64Array>() {
        SqlValue::Integer(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<UInt8Array>() {
        SqlValue::Integer(a.value(row_idx) as i64)
    } else if let Some(a) = any.downcast_ref::<UInt16Array>() {
        SqlValue::Integer(a.value(row_idx) as i64)
    } else if let Some(a) = any.downcast_ref::<UInt32Array>() {
        SqlValue::Integer(a.value(row_idx) as i64)
    } else if let Some(a) = any.downcast_ref::<UInt64Array>() {
        SqlValue::Integer(a.value(row_idx) as i64)
    } else if let Some(a) = any.downcast_ref::<Float32Array>() {
        SqlValue::Real(a.value(row_idx) as f64)
    } else if let Some(a) = any.downcast_ref::<Float64Array>() {
        SqlValue::Real(a.value(row_idx))
    } else if let Some(a) = any.downcast_ref::<BinaryArray>() {
        SqlValue::Blob(a.value(row_idx).to_vec())
    } else if let Some(a) = any.downcast_ref::<LargeBinaryArray>() {
        SqlValue::Blob(a.value(row_idx).to_vec())
    } else if let Some(a) = any.downcast_ref::<FixedSizeBinaryArray>() {
        SqlValue::Blob(a.value(row_idx).to_vec())
    } else if let Some(a) = any.downcast_ref::<StringArray>() {
        SqlValue::Text(a.value(row_idx).to_string())
    } else if let Some(a) = any.downcast_ref::<LargeStringArray>() {
        SqlValue::Text(a.value(row_idx).to_string())
    } else {
        SqlValue::Null
    }
}

fn write_batch_inner(conn: &mut SqliteConn, table: &str, batch: &RecordBatch) -> Result<(), String> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let schema = batch.schema();
    let num_cols = schema.fields().len();
    if num_cols == 0 {
        return Err(format!("target sqlite batch for {table} has no columns"));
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
        quote_ident(table)
    );

    let tx = conn
        .db
        .transaction()
        .map_err(|e| format!("sqlite begin transaction failed: {e}"))?;
    {
        let mut stmt = tx
            .prepare(&insert_sql)
            .map_err(|e| format!("sqlite prepare insert failed: {e}"))?;
        for row_idx in 0..batch.num_rows() {
            let params: Vec<SqlValue> = (0..num_cols)
                .map(|col_idx| arrow_cell_to_sqlite(batch.column(col_idx), row_idx))
                .collect();
            stmt.execute(params_from_iter(params))
                .map_err(|e| format!("sqlite insert failed: {e}"))?;
        }
    }
    tx.commit()
        .map_err(|e| format!("sqlite commit transaction failed: {e}"))?;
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
    let conn = &mut *(handle as *mut SqliteConn);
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
    let conn = &mut *(handle as *mut SqliteConn);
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
    let conn = &mut *(handle as *mut SqliteConn);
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
    let conn = &*(handle as *const SqliteConn);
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
