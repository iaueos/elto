use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};

use aelt_abi::{
    c_str_to_str, free_c_string_ptr, from_json_ptr, to_json_c_string, ColumnSchema, DriverVTable,
    ObjectRecord, Row, RowBatch, OBJECTS_TABLE, OBJECT_COLUMNS,
};
use tokio::runtime::{Builder, Runtime};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls};

thread_local! {
    static LAST_CONNECT_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn set_connect_error(msg: String) {
    let sanitized = msg.replace('\0', "");
    LAST_CONNECT_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(sanitized).ok();
    });
}

struct PostgresConn {
    rt: Runtime,
    client: Client,
    last_error: Option<CString>,
    cached_columns: HashMap<String, Vec<String>>,
    active_table: Option<String>,
    active_offset: usize,
}

impl PostgresConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
    }
}

fn connect_inner(uri: &str) -> Result<PostgresConn, String> {
    if !uri.starts_with("postgres://") && !uri.starts_with("postgresql://") {
        return Err(format!("expected postgres:// URI, got: {uri}"));
    }
    let rt = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to create tokio runtime: {e}"))?;

    let client = rt.block_on(async {
        let (client, connection) = tokio_postgres::connect(uri, NoTls)
            .await
            .map_err(|e| format!("postgres connect failed: {e}"))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok::<Client, String>(client)
    })?;

    Ok(PostgresConn {
        rt,
        client,
        last_error: None,
        cached_columns: HashMap::new(),
        active_table: None,
        active_offset: 0,
    })
}

fn split_schema_table(table: &str) -> (&str, &str) {
    match table.split_once('.') {
        Some((s, t)) if !s.is_empty() && !t.is_empty() => (s, t),
        _ => ("public", table),
    }
}

fn quote_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn qualified_table(table: &str) -> String {
    let (schema, name) = split_schema_table(table);
    format!("{}.{}", quote_ident(schema), quote_ident(name))
}

fn fetch_columns(conn: &mut PostgresConn, table: &str) -> Result<Vec<String>, String> {
    if let Some(cols) = conn.cached_columns.get(table) {
        return Ok(cols.clone());
    }
    let (schema, name) = split_schema_table(table);
    let sql = "SELECT column_name \
               FROM information_schema.columns \
               WHERE table_schema = $1 AND table_name = $2 \
               ORDER BY ordinal_position";
    let cols = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(sql, &[&schema, &name])
            .await
            .map_err(|e| format!("read_columns query failed for {table}: {e}"))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let col_name: String = row
                .try_get(0)
                .map_err(|e| format!("read_columns decode failed: {e}"))?;
            out.push(col_name);
        }
        Ok::<Vec<String>, String>(out)
    })?;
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
    match connect_inner(uri_str) {
        Ok(conn) => Box::into_raw(Box::new(conn)) as *mut c_void,
        Err(e) => {
            set_connect_error(e);
            std::ptr::null_mut()
        }
    }
}

unsafe extern "C" fn list_tables(handle: *mut c_void) -> *mut c_char {
    if handle.is_null() {
        return std::ptr::null_mut();
    }
    let conn = &mut *(handle as *mut PostgresConn);
    let sql = "SELECT table_schema || '.' || table_name \
               FROM information_schema.tables \
               WHERE table_type = 'BASE TABLE' \
                 AND table_schema NOT IN ('information_schema', 'pg_catalog') \
                 AND table_name != '__objects__' \
               ORDER BY table_schema, table_name";
    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(sql, &[])
            .await
            .map_err(|e| format!("list_tables query failed: {e}"))?;
        let mut tables = Vec::with_capacity(rows.len());
        for row in rows {
            let name: String = row
                .try_get(0)
                .map_err(|e| format!("list_tables decode failed: {e}"))?;
            tables.push(name);
        }
        Ok::<Vec<String>, String>(tables)
    });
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
    let conn = &mut *(handle as *mut PostgresConn);
    let sql = "SELECT n.nspname, \
                      'TABLE'::text, \
                      c.relname, \
                      'CREATE TABLE ' || quote_ident(n.nspname) || '.' || quote_ident(c.relname) || ' (' || \
                      COALESCE(( \
                          SELECT string_agg( \
                              quote_ident(a.attname) || ' ' || format_type(a.atttypid, a.atttypmod) || \
                              CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END, \
                              ', ' ORDER BY a.attnum \
                          ) \
                          FROM pg_attribute a \
                          WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
                      ), '') || ')', \
                      c.oid::text, \
                      GREATEST(c.reltuples, 0)::bigint::text, \
                      ROUND(pg_total_relation_size(c.oid)::numeric / 1048576.0, 2)::text, \
                      ROUND(pg_relation_size(c.oid)::numeric / 1048576.0, 2)::text \
               FROM pg_class c \
               INNER JOIN pg_namespace n ON n.oid = c.relnamespace \
               WHERE c.relkind IN ('r', 'p') \
                 AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
                 AND c.relname != '__objects__' \
               UNION ALL \
               SELECT schemaname, \
                      'VIEW'::text, \
                      viewname, \
                      COALESCE(definition, ''), \
                      NULL::text, \
                      NULL::text, \
                      NULL::text, \
                      NULL::text \
               FROM pg_views \
               WHERE schemaname NOT IN ('pg_catalog', 'information_schema') \
               UNION ALL \
               SELECT n.nspname, \
                      CASE p.prokind WHEN 'p' THEN 'PROCEDURE' ELSE 'FUNCTION' END, \
                      p.proname, \
                      COALESCE(pg_get_functiondef(p.oid), ''), \
                      p.oid::text, \
                      NULL::text, \
                      NULL::text, \
                      NULL::text \
               FROM pg_proc p \
               INNER JOIN pg_namespace n ON n.oid = p.pronamespace \
               INNER JOIN pg_language l ON l.oid = p.prolang \
               WHERE n.nspname NOT IN ('pg_catalog', 'information_schema') \
                 AND p.prokind IN ('f', 'p') \
                 AND l.lanname NOT IN ('c', 'internal') \
               ORDER BY 2, 1, 3";
    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(sql, &[])
            .await
            .map_err(|e| format!("read_objects query failed: {e}"))?;
        let mut out: Vec<ObjectRecord> = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(ObjectRecord {
                schema_name: row
                    .try_get::<_, String>(0)
                    .map_err(|e| format!("read_objects decode col 0: {e}"))?,
                object_type: row
                    .try_get::<_, String>(1)
                    .map_err(|e| format!("read_objects decode col 1: {e}"))?,
                object_name: row
                    .try_get::<_, String>(2)
                    .map_err(|e| format!("read_objects decode col 2: {e}"))?,
                definition_sql: row
                    .try_get::<_, String>(3)
                    .map_err(|e| format!("read_objects decode col 3: {e}"))?,
                object_id: row
                    .try_get::<_, Option<String>>(4)
                    .map_err(|e| format!("read_objects decode col 4: {e}"))?,
                created: None,
                modified: None,
                row_count: row
                    .try_get::<_, Option<String>>(5)
                    .map_err(|e| format!("read_objects decode col 5: {e}"))?,
                total: row
                    .try_get::<_, Option<String>>(6)
                    .map_err(|e| format!("read_objects decode col 6: {e}"))?,
                usage: row
                    .try_get::<_, Option<String>>(7)
                    .map_err(|e| format!("read_objects decode col 7: {e}"))?,
            });
        }
        Ok::<Vec<ObjectRecord>, String>(out)
    });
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
    let conn = &mut *(handle as *mut PostgresConn);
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
    let conn = &mut *(handle as *mut PostgresConn);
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
        .map(|c| format!("{}::text", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let limit = batch_size.max(1) as i64;
    let offset = conn.active_offset as i64;
    let sql = format!(
        "SELECT {select_list} FROM {} LIMIT $1 OFFSET $2",
        qualified_table(&table_name)
    );
    let col_count = columns.len();

    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(&sql, &[&limit, &offset])
            .await
            .map_err(|e| format!("read_batch query failed: {e}"))?;
        let mut batch: RowBatch = Vec::with_capacity(rows.len());
        for row in rows {
            let mut out_row = Vec::with_capacity(col_count);
            for idx in 0..col_count {
                let val: Option<String> = row
                    .try_get(idx)
                    .map_err(|e| format!("read_batch decode col {idx}: {e}"))?;
                out_row.push(val);
            }
            batch.push(out_row);
        }
        Ok::<RowBatch, String>(batch)
    });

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
        drop(Box::from_raw(handle as *mut PostgresConn));
    }
}

unsafe extern "C" fn connect_target(uri: *const c_char) -> *mut c_void {
    connect_source(uri)
}

fn ensure_table_inner(
    conn: &mut PostgresConn,
    table: &str,
    columns: &[String],
) -> Result<(), String> {
    if columns.is_empty() {
        return Err(format!("cannot create postgres table {table} with zero columns"));
    }
    let (schema, _) = split_schema_table(table);
    let q_table = qualified_table(table);
    let col_defs = columns
        .iter()
        .map(|c| format!("{} TEXT", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");

    let create_schema_sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(schema));
    let create_table_sql = format!("CREATE TABLE IF NOT EXISTS {q_table} ({col_defs})");

    conn.rt.block_on(async {
        if schema != "public" {
            conn.client
                .batch_execute(&create_schema_sql)
                .await
                .map_err(|e| format!("ensure_schema({schema}) failed: {e}"))?;
        }
        conn.client
            .batch_execute(&create_table_sql)
            .await
            .map_err(|e| format!("ensure_table({table}) failed: {e}"))?;
        Ok::<(), String>(())
    })?;

    conn.cached_columns
        .insert(table.to_string(), columns.to_vec());
    Ok(())
}

fn write_batch_inner(conn: &mut PostgresConn, table: &str, rows: &[Row]) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }
    let columns = fetch_columns(conn, table)?;
    if columns.is_empty() {
        return Err(format!("target postgres table {table} has no columns"));
    }

    let q_table = qualified_table(table);
    let col_list = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = (1..=columns.len())
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_sql = format!("INSERT INTO {q_table} ({col_list}) VALUES ({placeholders})");

    let col_count = columns.len();
    conn.rt.block_on(async {
        let tx = conn
            .client
            .transaction()
            .await
            .map_err(|e| format!("postgres begin transaction failed: {e}"))?;
        let stmt = tx
            .prepare(&insert_sql)
            .await
            .map_err(|e| format!("postgres prepare insert failed: {e}"))?;

        for row in rows {
            let values: Vec<Option<&str>> = (0..col_count)
                .map(|idx| row.get(idx).and_then(|v| v.as_deref()))
                .collect();
            let params: Vec<&(dyn ToSql + Sync)> =
                values.iter().map(|v| v as &(dyn ToSql + Sync)).collect();
            tx.execute(&stmt, &params)
                .await
                .map_err(|e| format!("postgres insert failed: {e}"))?;
        }

        tx.commit()
            .await
            .map_err(|e| format!("postgres commit transaction failed: {e}"))?;
        Ok::<(), String>(())
    })
}

unsafe extern "C" fn write_objects(handle: *mut c_void, objects_json: *const c_char) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut PostgresConn);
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
    let conn = &mut *(handle as *mut PostgresConn);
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
    let conn = &mut *(handle as *mut PostgresConn);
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
    let conn = &*(handle as *const PostgresConn);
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
