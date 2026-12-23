use std::ffi::{c_char, c_void, CStr};
use std::sync::Arc;

use arrow_array::ffi::{from_ffi, to_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

pub mod sql_loader;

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
    pub list_tables: unsafe extern "C" fn(
        handle: *mut c_void,
        out_schema: *mut FFI_ArrowSchema,
        out_array: *mut FFI_ArrowArray,
    ) -> i32,
    pub read_objects: unsafe extern "C" fn(
        handle: *mut c_void,
        out_schema: *mut FFI_ArrowSchema,
        out_array: *mut FFI_ArrowArray,
    ) -> i32,
    pub read_columns: unsafe extern "C" fn(
        handle: *mut c_void,
        table: *const c_char,
        out_schema: *mut FFI_ArrowSchema,
    ) -> i32,
    /// Function pointers return 0 on success, or non-zero error status code.
    /// On EOF, read_batch returns status code 0 and an empty RecordBatch (0 rows).
    pub read_batch: unsafe extern "C" fn(
        handle: *mut c_void,
        table: *const c_char,
        batch_size: usize,
        out_schema: *mut FFI_ArrowSchema,
        out_array: *mut FFI_ArrowArray,
    ) -> i32,
    pub close_source: unsafe extern "C" fn(handle: *mut c_void),

    pub connect_target: unsafe extern "C" fn(uri: *const c_char) -> *mut c_void,
    pub write_objects: unsafe extern "C" fn(
        handle: *mut c_void,
        schema: *const FFI_ArrowSchema,
        array: *const FFI_ArrowArray,
    ) -> i32,
    pub ensure_table: unsafe extern "C" fn(
        handle: *mut c_void,
        table: *const c_char,
        schema: *const FFI_ArrowSchema,
    ) -> i32,
    pub write_batch: unsafe extern "C" fn(
        handle: *mut c_void,
        table: *const c_char,
        schema: *const FFI_ArrowSchema,
        array: *const FFI_ArrowArray,
    ) -> i32,
    pub finish_table: unsafe extern "C" fn(handle: *mut c_void, table: *const c_char) -> i32,
    pub close_target: unsafe extern "C" fn(handle: *mut c_void),

    pub last_error: unsafe extern "C" fn(handle: *mut c_void) -> *const c_char,
}

pub type DriverInitFn = unsafe extern "C" fn() -> *const DriverVTable;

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

pub fn objects_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("schema_name", DataType::Utf8, false),
        Field::new("object_type", DataType::Utf8, false),
        Field::new("object_name", DataType::Utf8, false),
        Field::new("definition_sql", DataType::Utf8, false),
        Field::new("object_id", DataType::Utf8, true),
        Field::new("created", DataType::Utf8, true),
        Field::new("modified", DataType::Utf8, true),
        Field::new("row_count", DataType::Utf8, true),
        Field::new("total", DataType::Utf8, true),
        Field::new("usage", DataType::Utf8, true),
    ]))
}

pub fn empty_objects_batch() -> Result<RecordBatch, String> {
    let schema = objects_schema();
    let columns: Vec<Arc<dyn Array>> = (0..schema.fields().len())
        .map(|_| Arc::new(StringArray::from(Vec::<Option<&str>>::new())) as Arc<dyn Array>)
        .collect();
    RecordBatch::try_new(schema, columns)
        .map_err(|err| format!("failed to build empty __objects__ batch: {err}"))
}

pub fn table_list_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "table_name",
        DataType::Utf8,
        false,
    )]))
}

pub fn table_list_to_batch(tables: &[String]) -> Result<RecordBatch, String> {
    let schema = table_list_schema();
    let col = Arc::new(StringArray::from_iter_values(tables.iter().map(|s| s.as_str())));
    RecordBatch::try_new(schema, vec![col])
        .map_err(|err| format!("failed to build table list batch: {err}"))
}

pub fn batch_to_table_list(batch: &RecordBatch) -> Result<Vec<String>, String> {
    if batch.num_columns() == 0 {
        return Ok(Vec::new());
    }
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| "table list column is not Utf8 StringArray".to_string())?;
    Ok((0..col.len())
        .filter(|&i| !col.is_null(i))
        .map(|i| col.value(i).to_string())
        .collect())
}

/// # Safety
/// `out_schema` must be a valid, writable pointer to `FFI_ArrowSchema`.
pub unsafe fn export_schema(
    schema: &Schema,
    out_schema: *mut FFI_ArrowSchema,
) -> Result<(), String> {
    if out_schema.is_null() {
        return Err("null out_schema pointer".to_string());
    }
    let ffi_schema = FFI_ArrowSchema::try_from(schema)
        .map_err(|err| format!("failed to export Arrow schema: {err}"))?;
    std::ptr::write(out_schema, ffi_schema);
    Ok(())
}

/// # Safety
/// `schema` must point to a valid `FFI_ArrowSchema`.
pub unsafe fn import_schema(schema: *const FFI_ArrowSchema) -> Result<Schema, String> {
    if schema.is_null() {
        return Err("null schema pointer".to_string());
    }
    Schema::try_from(&*schema).map_err(|err| format!("failed to import Arrow schema: {err}"))
}

/// # Safety
/// `out_schema` and `out_array` must be valid, writable pointers.
pub unsafe fn export_record_batch(
    batch: &RecordBatch,
    out_schema: *mut FFI_ArrowSchema,
    out_array: *mut FFI_ArrowArray,
) -> Result<(), String> {
    if out_schema.is_null() || out_array.is_null() {
        return Err("null out_schema or out_array pointer".to_string());
    }
    let struct_array: StructArray = batch.clone().into();
    let (ffi_array, ffi_schema) = to_ffi(&struct_array.into_data())
        .map_err(|err| format!("failed to export Arrow RecordBatch: {err}"))?;
    std::ptr::write(out_schema, ffi_schema);
    std::ptr::write(out_array, ffi_array);
    Ok(())
}

/// # Safety
/// `schema` must point to a valid `FFI_ArrowSchema`, and `array` must point to an owned
/// `FFI_ArrowArray` slot created from mutable storage so ownership can be moved out safely.
pub unsafe fn import_record_batch(
    schema: *const FFI_ArrowSchema,
    array: *const FFI_ArrowArray,
) -> Result<RecordBatch, String> {
    if schema.is_null() || array.is_null() {
        return Err("null schema or array pointer".to_string());
    }
    let ffi_array = std::ptr::replace(array as *mut FFI_ArrowArray, FFI_ArrowArray::empty());
    let array_data = from_ffi(ffi_array, &*schema)
        .map_err(|err| format!("failed to import Arrow RecordBatch: {err}"))?;
    let struct_array = StructArray::from(array_data);
    Ok(RecordBatch::from(&struct_array))
}
