use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::fs;
use std::path::PathBuf;

use aelt_abi::{
    c_str_to_str, free_c_string_ptr, from_json_ptr, to_json_c_string, ColumnSchema, DriverVTable,
    ObjectRecord, Row, RowBatch, OBJECTS_TABLE, OBJECT_COLUMNS,
};
use rusqlite::types::ValueRef;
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
    cached_columns: HashMap<String, Vec<String>>,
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

fn value_ref_to_cell(val: ValueRef<'_>) -> Option<String> {
    match val {
        ValueRef::Null => None,
        ValueRef::Integer(i) => Some(i.to_string()),
        ValueRef::Real(f) => Some(f.to_string()),
        ValueRef::Text(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => {
            let mut hex = String::with_capacity(2 + bytes.len() * 2);
            hex.push_str("0x");
            for b in bytes {
                use std::fmt::Write;
                let _ = write!(&mut hex, "{b:02x}");
            }
            Some(hex)
        }
    }
}

fn fetch_columns(conn: &mut SqliteConn, table: &str) -> Result<Vec<String>, String> {
    if let Some(cols) = conn.cached_columns.get(table) {
        return Ok(cols.clone());
    }
    let sql = format!("PRAGMA table_info({})", quote_ident(table));
    let mut stmt = conn
        .db
        .prepare(&sql)
        .map_err(|e| format!("PRAGMA table_info failed for {table}: {e}"))?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|e| format!("PRAGMA table_info query failed for {table}: {e}"))?;

    let mut cols = Vec::new();
    for r in rows {
        cols.push(r.map_err(|e| format!("PRAGMA table_info decode failed: {e}"))?);
    }
    conn.cached_columns.insert(table.to_string(), cols.clone());
    Ok(cols)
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
        set_connect_error(format!("sqlite source file does not exist: {}", path.display()));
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
        cached_columns: HashMap::new(),
        active_table: None,
        active_offset: 0,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

unsafe extern "C" fn list_tables(handle: *mut c_void) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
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
    match res {
        Ok(tables) => to_json_c_string(&tables),
        Err(e) => {
            conn.set_error(e);
            std::ptr::null_mut()
        }
    }
}

unsafe extern "C" fn read_objects(handle: *mut c_void) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut SqliteConn);
    let sql = "SELECT rowid, UPPER(type), name, COALESCE(sql, '') \
               FROM sqlite_master \
               WHERE type IN ('table', 'view', 'trigger') \
                 AND name NOT LIKE 'sqlite_%' \
                 AND name != '__objects__' \
               ORDER BY type, name";
    let res = (|| -> Result<Vec<ObjectRecord>, String> {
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

        let mut objects = Vec::with_capacity(raw_items.len());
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

            objects.push(ObjectRecord {
                schema_name: "main".to_string(),
                object_type,
                object_name,
                definition_sql,
                object_id: Some(rowid.to_string()),
                created: None,
                modified: None,
                row_count,
                total,
                usage,
            });
        }
        Ok(objects)
    })();
    match res {
        Ok(objects) => to_json_c_string(&objects),
        Err(e) => {
            conn.set_error(e);
            std::ptr::null_mut()
        }
    }
}

unsafe extern "C" fn read_columns(handle: *mut c_void, table: *const c_char) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut SqliteConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return std::ptr::null_mut();
        }
    };
    match fetch_columns(conn, table_name) {
        Ok(cols) => to_json_c_string(&cols),
        Err(e) => {
            conn.set_error(e);
            std::ptr::null_mut()
        }
    }
}

unsafe extern "C" fn read_batch(
    handle: *mut c_void,
    table: *const c_char,
    batch_size: usize,
) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut SqliteConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s.to_string(),
        Err(e) => {
            conn.set_error(e);
            return std::ptr::null_mut();
        }
    };

    if conn.active_table.as_deref() != Some(table_name.as_str()) {
        conn.active_table = Some(table_name.clone());
        conn.active_offset = 0;
    }

    let columns = match fetch_columns(conn, &table_name) {
        Ok(c) => c,
        Err(e) => {
            conn.set_error(e);
            return std::ptr::null_mut();
        }
    };
    if columns.is_empty() {
        return to_json_c_string(&Vec::<Row>::new());
    }

    let select_list = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let limit = batch_size.max(1) as i64;
    let offset = conn.active_offset as i64;
    let sql = format!(
        "SELECT {select_list} FROM {} LIMIT ?1 OFFSET ?2",
        quote_ident(&table_name)
    );
    let col_count = columns.len();

    let res = (|| -> Result<RowBatch, String> {
        let mut stmt = conn
            .db
            .prepare(&sql)
            .map_err(|e| format!("read_batch prepare failed: {e}"))?;
        let mut rows = stmt
            .query([limit, offset])
            .map_err(|e| format!("read_batch query failed: {e}"))?;
        let mut batch = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|e| format!("read_batch row step failed: {e}"))?
        {
            let mut out_row = Vec::with_capacity(col_count);
            for idx in 0..col_count {
                let val = row
                    .get_ref(idx)
                    .map_err(|e| format!("read_batch get_ref({idx}) failed: {e}"))?;
                out_row.push(value_ref_to_cell(val));
            }
            batch.push(out_row);
        }
        Ok(batch)
    })();

    match res {
        Ok(batch) => {
            if batch.is_empty() {
                conn.active_table = None;
                conn.active_offset = 0;
            } else {
                conn.active_offset += batch.len();
            }
            to_json_c_string(&batch)
        }
        Err(e) => {
            conn.set_error(e);
            std::ptr::null_mut()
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
        cached_columns: HashMap::new(),
        active_table: None,
        active_offset: 0,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

fn ensure_table_inner(conn: &mut SqliteConn, table: &str, columns: &[String]) -> Result<(), String> {
    if columns.is_empty() {
        return Err(format!("cannot create sqlite table {table} with zero columns"));
    }
    let col_defs = columns
        .iter()
        .map(|c| format!("{} TEXT", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {} ({col_defs})",
        quote_ident(table)
    );
    conn.db
        .execute(&sql, [])
        .map_err(|e| format!("ensure_table({table}) failed: {e}"))?;
    conn.cached_columns
        .insert(table.to_string(), columns.to_vec());
    Ok(())
}

fn write_batch_inner(conn: &mut SqliteConn, table: &str, rows: &[Row]) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }
    let columns = fetch_columns(conn, table)?;
    if columns.is_empty() {
        return Err(format!("target sqlite table {table} has no columns"));
    }

    let col_list = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = (1..=columns.len())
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
        for row in rows {
            let params = (0..columns.len()).map(|idx| row.get(idx).and_then(|v| v.as_deref()));
            stmt.execute(params_from_iter(params))
                .map_err(|e| format!("sqlite insert failed: {e}"))?;
        }
    }
    tx.commit()
        .map_err(|e| format!("sqlite commit transaction failed: {e}"))?;
    Ok(())
}

unsafe extern "C" fn write_objects(handle: *mut c_void, objects_json: *const c_char) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut SqliteConn);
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
    let conn = &mut *(handle as *mut SqliteConn);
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
    let conn = &mut *(handle as *mut SqliteConn);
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
