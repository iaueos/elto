// Template cdylib driver for aelt.
//
// Rename this crate to `aelt_<scheme>` (e.g. `aelt_oracle`), implement the
// source and target functions below, build with `cargo build -p aelt_<scheme> --release`,
// and place the compiled library next to `aelt` (or in `./drivers/`).
// Any task URI using `<scheme>://...` will load it automatically.

use std::cell::RefCell;
use std::ffi::{c_char, c_void, CString};

use aelt_abi::{
    c_str_to_str, free_c_string_ptr, from_json_ptr, to_json_c_string, ColumnSchema, DriverVTable,
    ObjectRecord, RowBatch,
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

struct TemplateConn {
    _uri: String,
    last_error: Option<CString>,
}

impl TemplateConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
    }
}

unsafe extern "C" fn connect_source(uri: *const c_char) -> *mut c_void {
    let uri_str = match c_str_to_str(uri) {
        Ok(s) => s.to_string(),
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    let conn = TemplateConn {
        _uri: uri_str,
        last_error: None,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

unsafe extern "C" fn list_tables(handle: *mut c_void) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let tables: Vec<String> = Vec::new();
    to_json_c_string(&tables)
}

unsafe extern "C" fn read_objects(handle: *mut c_void) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let objects: Vec<ObjectRecord> = Vec::new();
    to_json_c_string(&objects)
}

unsafe extern "C" fn read_columns(handle: *mut c_void, table: *const c_char) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut TemplateConn);
    if let Err(e) = c_str_to_str(table) {
        conn.set_error(e);
        return std::ptr::null_mut();
    }
    let columns: ColumnSchema = Vec::new();
    to_json_c_string(&columns)
}

unsafe extern "C" fn read_batch(
    handle: *mut c_void,
    table: *const c_char,
    _batch_size: usize,
) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut TemplateConn);
    if let Err(e) = c_str_to_str(table) {
        conn.set_error(e);
        return std::ptr::null_mut();
    }
    // Return an empty batch to signal EOF.
    let batch: RowBatch = Vec::new();
    to_json_c_string(&batch)
}

unsafe extern "C" fn close_source(handle: *mut c_void) {
    if !handle.is_null() {
        drop(Box::from_raw(handle as *mut TemplateConn));
    }
}

unsafe extern "C" fn connect_target(uri: *const c_char) -> *mut c_void {
    connect_source(uri)
}

unsafe extern "C" fn write_objects(handle: *mut c_void, objects_json: *const c_char) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut TemplateConn);
    let _objects: Vec<ObjectRecord> = match from_json_ptr(objects_json) {
        Ok(v) => v,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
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
    let conn = &mut *(handle as *mut TemplateConn);
    if let Err(e) = c_str_to_str(table) {
        conn.set_error(e);
        return -1;
    }
    let _columns: ColumnSchema = match from_json_ptr(columns_json) {
        Ok(v) => v,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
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
    let conn = &mut *(handle as *mut TemplateConn);
    if let Err(e) = c_str_to_str(table) {
        conn.set_error(e);
        return -1;
    }
    let _rows: RowBatch = match from_json_ptr(rows_json) {
        Ok(v) => v,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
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
    let conn = &*(handle as *const TemplateConn);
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
