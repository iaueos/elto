use std::ffi::{c_char, c_void, CStr, CString};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

pub type ColumnSchema = Vec<String>;
pub type CellValue = Option<String>;
pub type Row = Vec<CellValue>;
pub type RowBatch = Vec<Row>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ObjectRecord {
    pub schema_name: String,
    pub object_type: String,
    pub object_name: String,
    pub definition_sql: String,
    pub object_id: Option<String>,
    pub created: Option<String>,
    pub modified: Option<String>,
    pub row_count: Option<String>,
    pub total: Option<String>,
    pub usage: Option<String>,
}

impl ObjectRecord {
    pub fn into_row(self) -> Row {
        vec![
            Some(self.schema_name),
            Some(self.object_type),
            Some(self.object_name),
            Some(self.definition_sql),
            self.object_id,
            self.created,
            self.modified,
            self.row_count,
            self.total,
            self.usage,
        ]
    }
}

pub const OBJECTS_TABLE: &str = "__objects__";
pub const OBJECT_COLUMNS: [&str; 10] = [
    "schema_name",
    "object_type",
    "object_name",
    "definition_sql",
    "object_id",
    "created",
    "modified",
    "row_count",
    "total",
    "usage",
];

#[repr(C)]
pub struct DriverVTable {
    pub connect_source: unsafe extern "C" fn(uri: *const c_char) -> *mut c_void,
    pub list_tables: unsafe extern "C" fn(handle: *mut c_void) -> *mut c_char,
    pub read_objects: unsafe extern "C" fn(handle: *mut c_void) -> *mut c_char,
    pub read_columns: unsafe extern "C" fn(handle: *mut c_void, table: *const c_char) -> *mut c_char,
    pub read_batch: unsafe extern "C" fn(
        handle: *mut c_void,
        table: *const c_char,
        batch_size: usize,
    ) -> *mut c_char,
    pub close_source: unsafe extern "C" fn(handle: *mut c_void),

    pub connect_target: unsafe extern "C" fn(uri: *const c_char) -> *mut c_void,
    pub write_objects:
        unsafe extern "C" fn(handle: *mut c_void, objects_json: *const c_char) -> i32,
    pub ensure_table: unsafe extern "C" fn(
        handle: *mut c_void,
        table: *const c_char,
        columns_json: *const c_char,
    ) -> i32,
    pub write_batch: unsafe extern "C" fn(
        handle: *mut c_void,
        table: *const c_char,
        rows_json: *const c_char,
    ) -> i32,
    pub finish_table: unsafe extern "C" fn(handle: *mut c_void, table: *const c_char) -> i32,
    pub close_target: unsafe extern "C" fn(handle: *mut c_void),

    pub last_error: unsafe extern "C" fn(handle: *mut c_void) -> *const c_char,
    pub free_string: unsafe extern "C" fn(ptr: *mut c_char),
}

pub type DriverInitFn = unsafe extern "C" fn() -> *const DriverVTable;

pub fn into_c_string_ptr(value: String) -> *mut c_char {
    let sanitized = if value.contains('\0') {
        value.replace('\0', "")
    } else {
        value
    };
    match CString::new(sanitized) {
        Ok(cstr) => cstr.into_raw(),
        Err(_) => std::ptr::null_mut(),
    }
}

/// # Safety
/// Pointer must have been created by `into_c_string_ptr` and not yet freed.
pub unsafe fn free_c_string_ptr(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(CString::from_raw(ptr));
    }
}

/// # Safety
/// Pointer must be null or point to a valid nul-terminated UTF-8 C string.
pub unsafe fn c_str_to_str<'a>(ptr: *const c_char) -> Result<&'a str, String> {
    if ptr.is_null() {
        return Err("null C string pointer".to_string());
    }
    CStr::from_ptr(ptr)
        .to_str()
        .map_err(|err| format!("invalid UTF-8 from FFI string: {err}"))
}

pub fn to_json_c_string<T: Serialize>(value: &T) -> *mut c_char {
    match serde_json::to_string(value) {
        Ok(json) => into_c_string_ptr(json),
        Err(_) => std::ptr::null_mut(),
    }
}

/// # Safety
/// Pointer must be null or point to a valid nul-terminated UTF-8 JSON C string.
pub unsafe fn from_json_ptr<T: DeserializeOwned>(ptr: *const c_char) -> Result<T, String> {
    let json = c_str_to_str(ptr)?;
    serde_json::from_str(json).map_err(|err| format!("invalid JSON from FFI string: {err}"))
}
