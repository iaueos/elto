use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::fs;
use std::path::PathBuf;

use aelt_abi::{
    c_str_to_str, free_c_string_ptr, from_json_ptr, to_json_c_string, ColumnSchema, DriverVTable,
    ObjectRecord, Row, RowBatch, OBJECTS_TABLE, OBJECT_COLUMNS,
};
use duckdb::{params_from_iter, AccessMode, Config, Connection};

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
    cached_columns: HashMap<String, Vec<String>>,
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

fn fetch_columns(conn: &mut DuckDbConn, table: &str) -> Result<Vec<String>, String> {
    if let Some(cols) = conn.cached_columns.get(table) {
        return Ok(cols.clone());
    }
    let (schema, name) = split_schema_table(table);
    let sql = "SELECT column_name \
               FROM information_schema.columns \
               WHERE table_schema = ?1 AND table_name = ?2 \
               ORDER BY ordinal_position";
    let mut stmt = conn
        .db
        .prepare(sql)
        .map_err(|e| format!("read_columns prepare failed for {table}: {e}"))?;
    let rows = stmt
        .query_map([schema, name], |row| row.get::<_, String>(0))
        .map_err(|e| format!("read_columns query failed for {table}: {e}"))?;

    let mut cols = Vec::new();
    for r in rows {
        cols.push(r.map_err(|e| format!("read_columns decode failed: {e}"))?);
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
    let path = match parse_duckdb_uri(uri_str) {
        Ok(p) => p,
        Err(e) => {
            set_connect_error(e);
            return std::ptr::null_mut();
        }
    };
    if !path.exists() {
        set_connect_error(format!("duckdb source file does not exist: {}", path.display()));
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
    let res = (|| -> Result<Vec<ObjectRecord>, String> {
        let mut stmt = conn
            .db
            .prepare(sql)
            .map_err(|e| format!("read_objects prepare failed: {e}"))?;
        let rows = stmt
            .query_map([], |row| {
                Ok(ObjectRecord {
                    schema_name: row.get::<_, String>(0)?,
                    object_type: row.get::<_, String>(1)?,
                    object_name: row.get::<_, String>(2)?,
                    definition_sql: row.get::<_, String>(3)?,
                    object_id: row.get::<_, Option<String>>(4)?,
                    created: None,
                    modified: None,
                    row_count: row.get::<_, Option<String>>(5)?,
                    total: None,
                    usage: None,
                })
            })
            .map_err(|e| format!("read_objects query failed: {e}"))?;
        let mut objects = Vec::new();
        for r in rows {
            objects.push(r.map_err(|e| format!("read_objects decode failed: {e}"))?);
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
    let conn = &mut *(handle as *mut DuckDbConn);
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
    let conn = &mut *(handle as *mut DuckDbConn);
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
        .map(|c| format!("CAST({} AS VARCHAR)", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let limit = batch_size.max(1) as i64;
    let offset = conn.active_offset as i64;
    let sql = format!(
        "SELECT {select_list} FROM {} LIMIT ?1 OFFSET ?2",
        qualified_table(&table_name)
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
                    .get::<_, Option<String>>(idx)
                    .map_err(|e| format!("read_batch get({idx}) failed: {e}"))?;
                out_row.push(val);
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
        cached_columns: HashMap::new(),
        active_table: None,
        active_offset: 0,
    };
    Box::into_raw(Box::new(conn)) as *mut c_void
}

fn ensure_table_inner(conn: &mut DuckDbConn, table: &str, columns: &[String]) -> Result<(), String> {
    if columns.is_empty() {
        return Err(format!("cannot create duckdb table {table} with zero columns"));
    }
    let (schema, _) = split_schema_table(table);
    if schema != "main" {
        let schema_sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(schema));
        conn.db
            .execute(&schema_sql, [])
            .map_err(|e| format!("ensure_schema({schema}) failed: {e}"))?;
    }
    let col_defs = columns
        .iter()
        .map(|c| format!("{} VARCHAR", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {} ({col_defs})",
        qualified_table(table)
    );
    conn.db
        .execute(&sql, [])
        .map_err(|e| format!("ensure_table({table}) failed: {e}"))?;
    conn.cached_columns
        .insert(table.to_string(), columns.to_vec());
    Ok(())
}

fn write_batch_inner(conn: &mut DuckDbConn, table: &str, rows: &[Row]) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }
    let columns = fetch_columns(conn, table)?;
    if columns.is_empty() {
        return Err(format!("target duckdb table {table} has no columns"));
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
        for row in rows {
            let params = (0..columns.len()).map(|idx| row.get(idx).and_then(|v| v.as_deref()));
            stmt.execute(params_from_iter(params))
                .map_err(|e| format!("duckdb insert failed: {e}"))?;
        }
    }
    tx.commit()
        .map_err(|e| format!("duckdb commit transaction failed: {e}"))?;
    Ok(())
}

unsafe extern "C" fn write_objects(handle: *mut c_void, objects_json: *const c_char) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut DuckDbConn);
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
    let rows: Vec<Row> = objects.into_iter().map(ObjectRecord::into_row).collect();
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
    let conn = &mut *(handle as *mut DuckDbConn);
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
    let conn = &mut *(handle as *mut DuckDbConn);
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
    let conn = &*(handle as *const DuckDbConn);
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
