use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use elto_abi::{
    c_str_to_str, empty_objects_batch, export_record_batch, export_schema, import_record_batch,
    import_schema, table_list_to_batch, DriverVTable, OBJECTS_TABLE,
};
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
    active_schema: Option<SchemaRef>,
    active_reader: Option<ParquetRecordBatchReader>,
    writers: HashMap<String, (SchemaRef, ArrowWriter<File>)>,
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
        set_connect_error(format!(
            "parquet source directory does not exist: {}",
            dir.display()
        ));
        return std::ptr::null_mut();
    }
    let conn = ParquetConn {
        dir,
        last_error: None,
        active_table: None,
        active_schema: None,
        active_reader: None,
        writers: HashMap::new(),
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
    let conn = &mut *(handle as *mut ParquetConn);
    let entries = match fs::read_dir(&conn.dir) {
        Ok(e) => e,
        Err(e) => {
            conn.set_error(format!("failed to read directory {}: {e}", conn.dir.display()));
            return -1;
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
    let conn = &mut *(handle as *mut ParquetConn);
    let obj_path = table_file_path(&conn.dir, OBJECTS_TABLE);
    if !obj_path.exists() {
        let empty = match empty_objects_batch() {
            Ok(b) => b,
            Err(e) => {
                conn.set_error(e);
                return -1;
            }
        };
        if let Err(e) = export_record_batch(&empty, out_schema, out_array) {
            conn.set_error(e);
            return -1;
        }
        return 0;
    }

    let file = match File::open(&obj_path) {
        Ok(f) => f,
        Err(e) => {
            conn.set_error(format!("failed to open {}: {e}", obj_path.display()));
            return -1;
        }
    };
    let reader = match ParquetRecordBatchReaderBuilder::try_new(file).and_then(|b| b.build()) {
        Ok(r) => r,
        Err(e) => {
            conn.set_error(format!("failed to read {}: {e}", obj_path.display()));
            return -1;
        }
    };

    let schema = reader.schema();
    let mut batches = Vec::new();
    for batch_res in reader {
        match batch_res {
            Ok(b) => batches.push(b),
            Err(e) => {
                conn.set_error(format!("failed reading batch from {}: {e}", obj_path.display()));
                return -1;
            }
        }
    }

    let combined = if batches.is_empty() {
        RecordBatch::new_empty(schema)
    } else if batches.len() == 1 {
        batches.into_iter().next().unwrap()
    } else {
        match concat_batches(&schema, &batches) {
            Ok(b) => b,
            Err(e) => {
                conn.set_error(format!("failed to concat __objects__ batches: {e}"));
                return -1;
            }
        }
    };

    if let Err(e) = export_record_batch(&combined, out_schema, out_array) {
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
    let conn = &mut *(handle as *mut ParquetConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let path = table_file_path(&conn.dir, table_name);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) => {
            conn.set_error(format!("failed to open {}: {e}", path.display()));
            return -1;
        }
    };
    let builder = match ParquetRecordBatchReaderBuilder::try_new(file) {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(format!("failed to read parquet schema {}: {e}", path.display()));
            return -1;
        }
    };
    if let Err(e) = export_schema(builder.schema().as_ref(), out_schema) {
        conn.set_error(e);
        return -1;
    }
    0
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
    let conn = &mut *(handle as *mut ParquetConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s.to_string(),
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let limit = batch_size.max(1);

    if conn.active_table.as_deref() != Some(table_name.as_str()) {
        let path = table_file_path(&conn.dir, &table_name);
        let file = match File::open(&path) {
            Ok(f) => f,
            Err(e) => {
                conn.set_error(format!("failed to open {}: {e}", path.display()));
                return -1;
            }
        };
        let reader = match ParquetRecordBatchReaderBuilder::try_new(file)
            .and_then(|b| b.with_batch_size(limit).build())
        {
            Ok(r) => r,
            Err(e) => {
                conn.set_error(format!("failed to build parquet reader {}: {e}", path.display()));
                return -1;
            }
        };
        conn.active_schema = Some(reader.schema());
        conn.active_table = Some(table_name);
        conn.active_reader = Some(reader);
    }

    let next_batch = match conn.active_reader.as_mut() {
        Some(reader) => reader.next(),
        None => None,
    };

    match next_batch {
        Some(Ok(batch)) => {
            if let Err(e) = export_record_batch(&batch, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            0
        }
        Some(Err(e)) => {
            conn.set_error(format!("parquet read_batch failed: {e}"));
            -1
        }
        None => {
            let schema = conn
                .active_schema
                .take()
                .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));
            conn.active_table = None;
            conn.active_reader = None;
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
        active_schema: None,
        active_reader: None,
        writers: HashMap::new(),
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

fn ensure_table_inner(
    conn: &mut ParquetConn,
    table: &str,
    schema: SchemaRef,
) -> Result<(), String> {
    if schema.fields().is_empty() {
        return Err(format!("cannot create parquet table {table} with zero columns"));
    }
    let path = table_file_path(&conn.dir, table);
    let file =
        File::create(&path).map_err(|e| format!("failed to create {}: {e}", path.display()))?;
    let writer = ArrowWriter::try_new(file, Arc::clone(&schema), None)
        .map_err(|e| format!("failed to initialize parquet writer {}: {e}", path.display()))?;
    conn.writers.insert(table.to_string(), (schema, writer));
    Ok(())
}

fn write_batch_inner(
    conn: &mut ParquetConn,
    table: &str,
    batch: &RecordBatch,
) -> Result<(), String> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let (_schema, writer) = conn
        .writers
        .get_mut(table)
        .ok_or_else(|| format!("parquet writer not initialized for table {table}"))?;
    writer
        .write(batch)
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

unsafe extern "C" fn write_objects(
    handle: *mut c_void,
    schema: *const FFI_ArrowSchema,
    array: *const FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut ParquetConn);
    let batch = match import_record_batch(schema, array) {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = ensure_table_inner(conn, OBJECTS_TABLE, batch.schema()) {
        conn.set_error(e);
        return -1;
    }
    if let Err(e) = write_batch_inner(conn, OBJECTS_TABLE, &batch) {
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
    schema: *const FFI_ArrowSchema,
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
    let arrow_schema = match import_schema(schema) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = ensure_table_inner(conn, table_name, arrow_schema) {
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
    let conn = &mut *(handle as *mut ParquetConn);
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
    use super::*;
    use arrow_array::builder::StringBuilder;
    use std::path::PathBuf;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> std::io::Result<Self> {
            let mut p = std::env::temp_dir();
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            p.push(format!("elto_parquet_test_{}_{}", std::process::id(), unique));
            fs::create_dir_all(&p)?;
            Ok(Self(p))
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn test_parquet_objects_symmetry_and_eof() {
        let temp_dir = TempDir::new().unwrap();
        let uri = format!("parquet://{}", temp_dir.path().display());
        let c_uri = CString::new(uri).unwrap();

        unsafe {
            let handle = connect_source(c_uri.as_ptr());
            assert!(!handle.is_null());

            // 1. read_objects when absent -> empty 10-column batch
            let mut schema = std::mem::zeroed();
            let mut array = std::mem::zeroed();
            let res = read_objects(handle, &mut schema, &mut array);
            assert_eq!(res, 0);
            let batch = import_record_batch(&schema, &array).unwrap();
            assert_eq!(batch.num_columns(), 10);
            assert_eq!(batch.num_rows(), 0);

            // 2. list_tables excludes __objects__
            let res = list_tables(handle, &mut schema, &mut array);
            assert_eq!(res, 0);
            let tables_batch = import_record_batch(&schema, &array).unwrap();
            assert_eq!(tables_batch.num_rows(), 0);

            close_source(handle);

            // 3. Write objects to target
            let target_handle = connect_target(c_uri.as_ptr());
            assert!(!target_handle.is_null());

            let mut b0 = StringBuilder::new();
            b0.append_value("dbo");
            let mut b1 = StringBuilder::new();
            b1.append_value("TABLE");
            let mut b2 = StringBuilder::new();
            b2.append_value("users");
            let mut b3 = StringBuilder::new();
            b3.append_value("CREATE TABLE users (id INT)");
            let mut b4 = StringBuilder::new();
            b4.append_value("101");
            let mut b5 = StringBuilder::new();
            b5.append_null();
            let mut b6 = StringBuilder::new();
            b6.append_null();
            let mut b7 = StringBuilder::new();
            b7.append_value("10");
            let mut b8 = StringBuilder::new();
            b8.append_value("1.0");
            let mut b9 = StringBuilder::new();
            b9.append_value("0.8");

            let cols: Vec<arrow_array::ArrayRef> = vec![
                Arc::new(b0.finish()),
                Arc::new(b1.finish()),
                Arc::new(b2.finish()),
                Arc::new(b3.finish()),
                Arc::new(b4.finish()),
                Arc::new(b5.finish()),
                Arc::new(b6.finish()),
                Arc::new(b7.finish()),
                Arc::new(b8.finish()),
                Arc::new(b9.finish()),
            ];
            let obj_batch = RecordBatch::try_new(elto_abi::objects_schema(), cols).unwrap();
            export_record_batch(&obj_batch, &mut schema, &mut array).unwrap();

            let res = write_objects(target_handle, &schema, &array);
            assert_eq!(res, 0);
            close_target(target_handle);

            // 4. Read objects back & verify list_tables still excludes __objects__
            let read_handle = connect_source(c_uri.as_ptr());
            let res = read_objects(read_handle, &mut schema, &mut array);
            assert_eq!(res, 0);
            let read_obj = import_record_batch(&schema, &array).unwrap();
            assert_eq!(read_obj.num_rows(), 1);

            let res = list_tables(read_handle, &mut schema, &mut array);
            assert_eq!(res, 0);
            let list_b = import_record_batch(&schema, &array).unwrap();
            assert_eq!(list_b.num_rows(), 0);

            close_source(read_handle);
        }
    }
}
