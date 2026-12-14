use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::ffi::{c_char, c_void, CString};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aelt_abi::{
    c_str_to_str, free_c_string_ptr, from_json_ptr, to_json_c_string, ColumnSchema, DriverVTable,
    ObjectRecord, Row, RowBatch, OBJECTS_TABLE, OBJECT_COLUMNS,
};
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_cast::display::array_value_to_string;
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;

thread_local! {
    static LAST_CONNECT_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn set_connect_error(msg: String) {
    let sanitized = msg.replace('\0', "");
    LAST_CONNECT_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(sanitized).ok();
    });
}

struct ParquetConn {
    dir: PathBuf,
    last_error: Option<CString>,
    active_table: Option<String>,
    active_reader: Option<ParquetRecordBatchReader>,
    pending_rows: VecDeque<Row>,
    writers: HashMap<String, (Arc<Schema>, ArrowWriter<File>)>,
}

impl ParquetConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
    }
}

fn parse_parquet_uri(uri: &str) -> Result<PathBuf, String> {
    let path_str = uri
        .strip_prefix("parquet://")
        .ok_or_else(|| format!("expected parquet:// URI, got: {uri}"))?;
    if path_str.is_empty() {
        return Err("empty directory path in parquet:// URI".to_string());
    }
    Ok(PathBuf::from(path_str))
}

fn table_file_path(dir: &Path, table: &str) -> PathBuf {
    let safe_name = table.replace(['/', '\\'], "_");
    dir.join(format!("{safe_name}.parquet"))
}

fn record_batch_to_rows(batch: &RecordBatch) -> Result<Vec<Row>, String> {
    let num_rows = batch.num_rows();
    let num_cols = batch.num_columns();
    let mut rows = Vec::with_capacity(num_rows);

    for row_idx in 0..num_rows {
        let mut row = Vec::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            let col = batch.column(col_idx);
            if col.is_null(row_idx) {
                row.push(None);
            } else {
                let s = array_value_to_string(col.as_ref(), row_idx)
                    .map_err(|e| format!("failed to format parquet cell ({row_idx}, {col_idx}): {e}"))?;
                row.push(Some(s));
            }
        }
        rows.push(row);
    }

    Ok(rows)
}

unsafe extern "C" fn connect_source(uri: *const c_char) -> *mut c_void {
    let uri_str = match c_str_to_str(uri) {
        Ok(s) => s,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    let dir = match parse_parquet_uri(uri_str) {
        Ok(d) => d,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    if !dir.exists() {
        set_connect_error(format!("parquet source directory does not exist: {}", dir.display()));
        return std::ptr::null_mut();
    }
    let conn = ParquetConn {
        dir,
        last_error: None,
        active_table: None,
        active_reader: None,
        pending_rows: VecDeque::new(),
        writers: HashMap::new(),
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

unsafe extern "C" fn list_tables(handle: *mut c_void) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let entries = match fs::read_dir(&conn.dir) {
        Ok(e) => e,
        Err(e) => {
            conn.set_error(format!("failed to read directory {}: {e}", conn.dir.display()));
            return std::ptr::null_mut();
        }
    };

    let mut tables = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("parquet") {
            if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                if stem != OBJECTS_TABLE {
                    tables.push(stem.to_string());
                }
            }
        }
    }
    tables.sort();
    to_json_c_string(&tables)
}

unsafe extern "C" fn read_objects(handle: *mut c_void) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let obj_path = table_file_path(&conn.dir, OBJECTS_TABLE);
    if !obj_path.exists() {
        return to_json_c_string(&Vec::<ObjectRecord>::new());
    }

    let file = match File::open(&obj_path) {
        Ok(f) => f,
        Err(e) => {
            conn.set_error(format!("failed to open {}: {e}", obj_path.display()));
            return std::ptr::null_mut();
        }
    };
    let reader = match ParquetRecordBatchReaderBuilder::try_new(file).and_then(|b| b.build()) {
        Ok(r) => r,
        Err(e) => {
            conn.set_error(format!("failed to read {}: {e}", obj_path.display()));
            return std::ptr::null_mut();
        }
    };

    let mut objects: Vec<ObjectRecord> = Vec::new();
    for batch_res in reader {
        let batch = match batch_res {
            Ok(b) => b,
            Err(e) => {
                conn.set_error(format!("failed reading batch from {}: {e}", obj_path.display()));
                return std::ptr::null_mut();
            }
        };
        let rows = match record_batch_to_rows(&batch) {
            Ok(r) => r,
            Err(e) => {
                conn.set_error(e);
                return std::ptr::null_mut();
            }
        };
        for row in rows {
            if row.len() >= 4 {
                objects.push(ObjectRecord {
                    schema_name: row[0].clone().unwrap_or_default(),
                    object_type: row[1].clone().unwrap_or_default(),
                    object_name: row[2].clone().unwrap_or_default(),
                    definition_sql: row[3].clone().unwrap_or_default(),
                    object_id: row.get(4).cloned().flatten(),
                    created: row.get(5).cloned().flatten(),
                    modified: row.get(6).cloned().flatten(),
                    row_count: row.get(7).cloned().flatten(),
                    total: row.get(8).cloned().flatten(),
                    usage: row.get(9).cloned().flatten(),
                });
            }
        }
    }

    to_json_c_string(&objects)
}

unsafe extern "C" fn read_columns(handle: *mut c_void, table: *const c_char) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return std::ptr::null_mut();
        }
    };
    let path = table_file_path(&conn.dir, table_name);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) => {
            conn.set_error(format!("failed to open {}: {e}", path.display()));
            return std::ptr::null_mut();
        }
    };
    let builder = match ParquetRecordBatchReaderBuilder::try_new(file) {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(format!("failed to read parquet schema {}: {e}", path.display()));
            return std::ptr::null_mut();
        }
    };
    let cols: ColumnSchema = builder
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    to_json_c_string(&cols)
}

unsafe extern "C" fn read_batch(
    handle: *mut c_void,
    table: *const c_char,
    batch_size: usize,
) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s.to_string(),
        Err(e) => {
            conn.set_error(e);
            return std::ptr::null_mut();
        }
    };
    let limit = batch_size.max(1);

    if conn.active_table.as_deref() != Some(table_name.as_str()) {
        let path = table_file_path(&conn.dir, &table_name);
        let file = match File::open(&path) {
            Ok(f) => f,
            Err(e) => {
                conn.set_error(format!("failed to open {}: {e}", path.display()));
                return std::ptr::null_mut();
            }
        };
        let reader = match ParquetRecordBatchReaderBuilder::try_new(file)
            .and_then(|b| b.with_batch_size(limit).build())
        {
            Ok(r) => r,
            Err(e) => {
                conn.set_error(format!("failed to build parquet reader {}: {e}", path.display()));
                return std::ptr::null_mut();
            }
        };
        conn.active_table = Some(table_name);
        conn.active_reader = Some(reader);
        conn.pending_rows.clear();
    }

    while conn.pending_rows.len() < limit {
        let next_batch = match conn.active_reader.as_mut() {
            Some(reader) => reader.next(),
            None => None,
        };
        match next_batch {
            Some(Ok(batch)) => match record_batch_to_rows(&batch) {
                Ok(rows) => conn.pending_rows.extend(rows),
                Err(e) => {
                    conn.set_error(e);
                    return std::ptr::null_mut();
                }
            },
            Some(Err(e)) => {
                conn.set_error(format!("parquet read_batch failed: {e}"));
                return std::ptr::null_mut();
            }
            None => break,
        }
    }

    let take_count = conn.pending_rows.len().min(limit);
    let out: RowBatch = conn.pending_rows.drain(..take_count).collect();
    if out.is_empty() {
        conn.active_table = None;
        conn.active_reader = None;
    }
    to_json_c_string(&out)
}

unsafe extern "C" fn close_source(handle: *mut c_void) {
    if !handle.is_null() {
        drop(Box::from_raw(handle as *mut ParquetConn));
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
    let dir = match parse_parquet_uri(uri_str) {
        Ok(d) => d,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    if let Err(e) = fs::create_dir_all(&dir) {
        set_connect_error(format!(
            "failed to create parquet target directory {}: {e}",
            dir.display()
        ));
        return std::ptr::null_mut();
    }
    let conn = ParquetConn {
        dir,
        last_error: None,
        active_table: None,
        active_reader: None,
        pending_rows: VecDeque::new(),
        writers: HashMap::new(),
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

fn ensure_table_inner(
    conn: &mut ParquetConn,
    table: &str,
    columns: &[String],
) -> Result<(), String> {
    if columns.is_empty() {
        return Err(format!("cannot create parquet table {table} with zero columns"));
    }
    let fields: Vec<Field> = columns
        .iter()
        .map(|name| Field::new(name, DataType::Utf8, true))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let path = table_file_path(&conn.dir, table);
    let file =
        File::create(&path).map_err(|e| format!("failed to create {}: {e}", path.display()))?;
    let writer = ArrowWriter::try_new(file, Arc::clone(&schema), None)
        .map_err(|e| format!("failed to initialize parquet writer {}: {e}", path.display()))?;
    conn.writers.insert(table.to_string(), (schema, writer));
    Ok(())
}

fn write_batch_inner(conn: &mut ParquetConn, table: &str, rows: &[Row]) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }
    let (schema, writer) = conn
        .writers
        .get_mut(table)
        .ok_or_else(|| format!("parquet writer not initialized for table {table}"))?;

    let num_cols = schema.fields().len();
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(num_cols);
    for col_idx in 0..num_cols {
        let arr = StringArray::from_iter(rows.iter().map(|r| r.get(col_idx).and_then(|v| v.as_deref())));
        arrays.push(Arc::new(arr));
    }

    let batch = RecordBatch::try_new(Arc::clone(schema), arrays)
        .map_err(|e| format!("failed to build RecordBatch for {table}: {e}"))?;
    writer
        .write(&batch)
        .map_err(|e| format!("failed to write parquet batch for {table}: {e}"))?;
    Ok(())
}

fn finish_table_inner(conn: &mut ParquetConn, table: &str) -> Result<(), String> {
    if let Some((_, writer)) = conn.writers.remove(table) {
        writer
            .close()
            .map_err(|e| format!("failed to close parquet writer for {table}: {e}"))?;
    }
    Ok(())
}

unsafe extern "C" fn write_objects(handle: *mut c_void, objects_json: *const c_char) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let objects: Vec<ObjectRecord> = match from_json_ptr(objects_json) {
        Ok(v) => v,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let cols: Vec<String> = OBJECT_COLUMNS.iter().map(|s| s.to_string()).collect();
    if let Err(e) = ensure_table_inner(conn, OBJECTS_TABLE, &cols) {
        conn.set_error(e);
        return -1;
    }
    let rows: Vec<Row> = objects
        .into_iter()
        .map(ObjectRecord::into_row)
        .collect();
    if let Err(e) = write_batch_inner(conn, OBJECTS_TABLE, &rows) {
        conn.set_error(e);
        return -1;
    }
    if let Err(e) = finish_table_inner(conn, OBJECTS_TABLE) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn ensure_table(
    handle: *mut c_void,
    table: *const c_char,
    columns_json: *const c_char,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let columns: ColumnSchema = match from_json_ptr(columns_json) {
        Ok(v) => v,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = ensure_table_inner(conn, table_name, &columns) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn write_batch(
    handle: *mut c_void,
    table: *const c_char,
    rows_json: *const c_char,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let rows: RowBatch = match from_json_ptr(rows_json) {
        Ok(v) => v,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = write_batch_inner(conn, table_name, &rows) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn finish_table(handle: *mut c_void, table: *const c_char) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = finish_table_inner(conn, table_name) {
        conn.set_error(e);
        return -1;
    }
    0
}

unsafe extern "C" fn close_target(handle: *mut c_void) {
    if !handle.is_null() {
        let mut conn = Box::from_raw(handle as *mut ParquetConn);
        for (_, (_, writer)) in conn.writers.drain() {
            let _ = writer.close();
        }
    }
}

unsafe extern "C" fn last_error(handle: *mut c_void) -> *const c_char {
    if handle.is_null() {
        return LAST_CONNECT_ERROR.with(|slot| {
            slot.borrow()
                .as_ref()
                .map_or(std::ptr::null(), |s| s.as_ptr())
        });
    }
    let conn = &*(handle as *const ParquetConn);
    conn.last_error
        .as_ref()
        .map_or(std::ptr::null(), |s| s.as_ptr())
}

unsafe extern "C" fn free_string(ptr: *mut c_char) {
    free_c_string_ptr(ptr);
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
    free_string,
};

#[no_mangle]
pub extern "C" fn aelt_init() -> *const DriverVTable {
    &VTABLE
}
