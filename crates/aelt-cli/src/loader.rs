use std::ffi::{c_char, c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aelt_abi::{ColumnSchema, DriverInitFn, DriverVTable, ObjectRecord, Row, RowBatch};
use anyhow::{anyhow, bail, Context, Result};
use libloading::Library;
use serde::de::DeserializeOwned;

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
            let init: libloading::Symbol<DriverInitFn> = library
                .get(b"aelt_init\0")
                .with_context(|| format!("missing aelt_init symbol in {}", path_ref.display()))?;
            let vtable = init();
            if vtable.is_null() {
                bail!("aelt_init returned null vtable in {}", path_ref.display());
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

    fn take_json<T: DeserializeOwned>(&self, handle: *mut c_void, ptr: *mut c_char) -> Result<T> {
        if ptr.is_null() {
            bail!("{}", self.last_error_msg(handle));
        }
        let parsed = unsafe {
            let res = CStr::from_ptr(ptr)
                .to_str()
                .map_err(|e| anyhow!("invalid UTF-8 from driver {}: {e}", self.path.display()))
                .and_then(|s| {
                    serde_json::from_str(s).map_err(|e| {
                        anyhow!("invalid JSON from driver {}: {e}", self.path.display())
                    })
                });
            (self.vtable().free_string)(ptr);
            res
        };
        parsed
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
        let ptr = unsafe { (self.driver.vtable().list_tables)(self.handle) };
        self.driver.take_json(self.handle, ptr)
    }

    pub fn read_objects(&self) -> Result<Vec<ObjectRecord>> {
        let ptr = unsafe { (self.driver.vtable().read_objects)(self.handle) };
        self.driver.take_json(self.handle, ptr)
    }

    pub fn read_columns(&self, table: &str) -> Result<ColumnSchema> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let ptr = unsafe { (self.driver.vtable().read_columns)(self.handle, c_table.as_ptr()) };
        self.driver.take_json(self.handle, ptr)
    }

    pub fn read_batch(&self, table: &str, batch_size: usize) -> Result<RowBatch> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let ptr = unsafe {
            (self.driver.vtable().read_batch)(self.handle, c_table.as_ptr(), batch_size)
        };
        self.driver.take_json(self.handle, ptr)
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
    pub fn write_objects(&self, objects: &[ObjectRecord]) -> Result<()> {
        let json = serde_json::to_string(objects).context("failed to serialize objects")?;
        let c_json = CString::new(json).context("objects JSON contains interior null byte")?;
        let code = unsafe { (self.driver.vtable().write_objects)(self.handle, c_json.as_ptr()) };
        if code != 0 {
            bail!(
                "write_objects failed: {}",
                self.driver.last_error_msg(self.handle)
            );
        }
        Ok(())
    }

    pub fn ensure_table(&self, table: &str, columns: &[String]) -> Result<()> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let json = serde_json::to_string(columns).context("failed to serialize columns")?;
        let c_json = CString::new(json).context("columns JSON contains interior null byte")?;
        let code = unsafe {
            (self.driver.vtable().ensure_table)(self.handle, c_table.as_ptr(), c_json.as_ptr())
        };
        if code != 0 {
            bail!(
                "ensure_table({table}) failed: {}",
                self.driver.last_error_msg(self.handle)
            );
        }
        Ok(())
    }

    pub fn write_batch(&self, table: &str, rows: &[Row]) -> Result<()> {
        let c_table = CString::new(table).context("table name contains interior null byte")?;
        let json = serde_json::to_string(rows).context("failed to serialize batch rows")?;
        let c_json = CString::new(json).context("rows JSON contains interior null byte")?;
        let code = unsafe {
            (self.driver.vtable().write_batch)(self.handle, c_table.as_ptr(), c_json.as_ptr())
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
        format!("aelt_{scheme}.dll")
    } else if cfg!(target_os = "macos") {
        format!("libaelt_{scheme}.dylib")
    } else {
        format!("libaelt_{scheme}.so")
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
