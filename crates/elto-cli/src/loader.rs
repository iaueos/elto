use std::ffi::{c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use arrow_array::ffi::{to_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::Schema;
use elto_abi::{
    batch_to_table_list, import_record_batch, import_schema, DriverInitFn, DriverVTable,
};
use libloading::Library;

pub struct LoadedDriver {
    _library: Library,
    vtable: *const DriverVTable,
    path: PathBuf,
}

pub struct SourceConn {
    driver: Arc<LoadedDriver>,
    handle: *mut c_void,
}

pub struct TargetConn {
    driver: Arc<LoadedDriver>,
    handle: *mut c_void,
}

impl LoadedDriver {
    pub fn load(path: impl AsRef<Path>) -> Result<Arc<Self>> {
        let path_ref = path.as_ref();
        unsafe {
            let library = Library::new(path_ref)
                .with_context(|| format!("failed to load driver library {}", path_ref.display()))?;
            if let Some(dir_str) = path_ref.parent().and_then(|d| d.to_str()) {
                if let Ok(c_dir) = CString::new(dir_str) {
                    if let Ok(set_dir) = library
                        .get::<unsafe extern "C" fn(*const std::ffi::c_char)>(b"elto_set_driver_dir\0")
                    {
                        set_dir(c_dir.as_ptr());
                    }
                }
            }
            let init: libloading::Symbol<DriverInitFn> = library
                .get(b"elto_init\0")
                .with_context(|| format!("missing elto_init symbol in {}", path_ref.display()))?;
            let vtable = init();
            if vtable.is_null() {
                bail!("elto_init returned null vtable in {}", path_ref.display());
            }
            Ok(Arc::new(Self {
                _library: library,
                vtable,
                path: path_ref.to_path_buf(),
            }))
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn vtable(&self) -> &DriverVTable {
        unsafe { &*self.vtable }
    }

    fn last_error_msg(&self, handle: *mut c_void) -> String {
        unsafe {
            let err_ptr = (self.vtable().last_error)(handle);
            if err_ptr.is_null() {
                "unknown driver error".to_string()
            } else {
                CStr::from_ptr(err_ptr).to_string_lossy().into_owned()
            }
        }
    }

    pub fn connect_source(self: &Arc<Self>, uri: &str) -> Result<SourceConn> {
        let c_uri = CString::new(uri).context("source URI contains interior null byte")?;
        let handle = unsafe { (self.vtable().connect_source)(c_uri.as_ptr()) };
        if handle.is_null() {
            bail!(
                "connect_source failed for driver {} ({})",
                self.path.display(),
                self.last_error_msg(std::ptr::null_mut())
            );
        }
        Ok(SourceConn {
            driver: Arc::clone(self),
            handle,
        })
    }

    pub fn connect_target(self: &Arc<Self>, uri: &str) -> Result<TargetConn> {
        let c_uri = CString::new(uri).context("target URI contains interior null byte")?;
        let handle = unsafe { (self.vtable().connect_target)(c_uri.as_ptr()) };
        if handle.is_null() {
            bail!(
                "connect_target failed for driver {} ({})",
                self.path.display(),
                self.last_error_msg(std::ptr::null_mut())
            );
        }
        Ok(TargetConn {
            driver: Arc::clone(self),
            handle,
        })
    }
}

impl SourceConn {
    pub fn list_tables(&self) -> Result<Vec<String>> {
        let mut ffi_schema = FFI_ArrowSchema::empty();
        let mut ffi_array = FFI_ArrowArray::empty();
        let code = unsafe {
            (self.driver.vtable().list_tables)(self.handle, &mut ffi_schema, &mut ffi_array)
        };
        if code != 0 {
            bail!("{}", self.driver.last_error_msg(self.handle));
        }
        let batch = unsafe { import_record_batch(&ffi_schema, &mut ffi_array) }
            .map_err(|e| anyhow!("invalid Arrow FFI from list_tables: {e}"))?;
        batch_to_table_list(&batch).map_err(|e| anyhow!(e))
    }

    pub fn read_objects(&self) -> Result<RecordBatch> {
        let mut ffi_schema = FFI_ArrowSchema::empty();
        let mut ffi_array = FFI_ArrowArray::empty();
        let code = unsafe {
            (self.driver.vtable().read_objects)(self.handle, &mut ffi_schema, &mut ffi_array)
        };
        if code != 0 {
            bail!("{}", self.driver.last_error_msg(self.handle));
        }
        unsafe { import_record_batch(&ffi_schema, &mut ffi_array) }
            .map_err(|e| anyhow!("invalid Arrow FFI from read_objects: {e}"))
    }

    pub fn read_columns(&self, table: &str) -> Result<Schema> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let mut ffi_schema = FFI_ArrowSchema::empty();
        let code = unsafe {
            (self.driver.vtable().read_columns)(self.handle, c_table.as_ptr(), &mut ffi_schema)
        };
        if code != 0 {
            bail!("{}", self.driver.last_error_msg(self.handle));
        }
        unsafe { import_schema(&ffi_schema) }
            .map_err(|e| anyhow!("invalid Arrow FFI schema from read_columns({table}): {e}"))
    }

    pub fn read_batch(&self, table: &str, batch_size: usize) -> Result<RecordBatch> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let mut ffi_schema = FFI_ArrowSchema::empty();
        let mut ffi_array = FFI_ArrowArray::empty();
        let code = unsafe {
            (self.driver.vtable().read_batch)(
                self.handle,
                c_table.as_ptr(),
                batch_size,
                &mut ffi_schema,
                &mut ffi_array,
            )
        };
        if code != 0 {
            bail!("{}", self.driver.last_error_msg(self.handle));
        }
        unsafe { import_record_batch(&ffi_schema, &mut ffi_array) }
            .map_err(|e| anyhow!("invalid Arrow FFI batch from read_batch({table}): {e}"))
    }
}

impl Drop for SourceConn {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { (self.driver.vtable().close_source)(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }
}

impl TargetConn {
    pub fn write_objects(&self, batch: &RecordBatch) -> Result<()> {
        let struct_array: StructArray = batch.clone().into();
        let (mut ffi_array, ffi_schema) =
            to_ffi(&struct_array.into_data()).context("failed to export objects to Arrow FFI")?;
        let array_ptr = &mut ffi_array as *mut FFI_ArrowArray as *const FFI_ArrowArray;
        let code =
            unsafe { (self.driver.vtable().write_objects)(self.handle, &ffi_schema, array_ptr) };
        if code != 0 {
            bail!(
                "write_objects failed: {}",
                self.driver.last_error_msg(self.handle)
            );
        }
        Ok(())
    }

    pub fn ensure_table(&self, table: &str, schema: &Schema) -> Result<()> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let ffi_schema = FFI_ArrowSchema::try_from(schema)
            .context("failed to export table schema to Arrow FFI")?;
        let code = unsafe {
            (self.driver.vtable().ensure_table)(self.handle, c_table.as_ptr(), &ffi_schema)
        };
        if code != 0 {
            bail!(
                "ensure_table({table}) failed: {}",
                self.driver.last_error_msg(self.handle)
            );
        }
        Ok(())
    }

    pub fn write_batch(&self, table: &str, batch: &RecordBatch) -> Result<()> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let struct_array: StructArray = batch.clone().into();
        let (mut ffi_array, ffi_schema) =
            to_ffi(&struct_array.into_data()).context("failed to export batch to Arrow FFI")?;
        let array_ptr = &mut ffi_array as *mut FFI_ArrowArray as *const FFI_ArrowArray;
        let code = unsafe {
            (self.driver.vtable().write_batch)(
                self.handle,
                c_table.as_ptr(),
                &ffi_schema,
                array_ptr,
            )
        };
        if code != 0 {
            bail!(
                "write_batch({table}) failed: {}",
                self.driver.last_error_msg(self.handle)
            );
        }
        Ok(())
    }

    pub fn finish_table(&self, table: &str) -> Result<()> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let code = unsafe { (self.driver.vtable().finish_table)(self.handle, c_table.as_ptr()) };
        if code != 0 {
            bail!(
                "finish_table({table}) failed: {}",
                self.driver.last_error_msg(self.handle)
            );
        }
        Ok(())
    }
}

impl Drop for TargetConn {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe { (self.driver.vtable().close_target)(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }
}

pub fn extract_scheme(uri: &str) -> Result<String> {
    let (scheme, _) = uri
        .split_once("://")
        .ok_or_else(|| anyhow!("invalid URI (missing '://'): {uri}"))?;
    let trimmed = scheme.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        bail!("empty URI scheme in: {uri}");
    }
    Ok(trimmed)
}

pub fn resolve_driver_path(scheme: &str) -> PathBuf {
    let file_name = if cfg!(target_os = "windows") {
        format!("elto_{scheme}.dll")
    } else if cfg!(target_os = "macos") {
        format!("libelto_{scheme}.dylib")
    } else {
        format!("libelto_{scheme}.so")
    };
    if let Ok(exe_path) = std::env::current_exe() {
        if let Some(exe_dir) = exe_path.parent() {
            let candidate = exe_dir.join(&file_name);
            if candidate.exists() {
                return candidate;
            }
        }
    }
    PathBuf::from("./drivers").join(file_name)
}
