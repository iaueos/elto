use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};

use aelt_abi::{
    c_str_to_str, free_c_string_ptr, from_json_ptr, to_json_c_string, ColumnSchema, DriverVTable,
    ObjectRecord, Row, RowBatch, OBJECTS_TABLE, OBJECT_COLUMNS,
};
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Query};
use tokio::net::TcpStream;
use tokio::runtime::{Builder, Runtime};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

thread_local! {
    static LAST_CONNECT_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

fn set_connect_error(msg: String) {
    let sanitized = msg.replace('\0', "");
    LAST_CONNECT_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(sanitized).ok();
    });
}

struct MssqlConn {
    rt: Runtime,
    client: Client<Compat<TcpStream>>,
    last_error: Option<CString>,
    cached_columns: HashMap<String, Vec<String>>,
    active_table: Option<String>,
    active_offset: usize,
}

impl MssqlConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
    }
}

fn parse_mssql_uri(uri: &str) -> Result<Config, String> {
    let rest = uri
        .strip_prefix("mssql://")
        .ok_or_else(|| format!("expected mssql:// URI, got: {uri}"))?;

    let (authority_and_path, query_str) = match rest.split_once('?') {
        Some((left, right)) => (left, Some(right)),
        None => (rest, None),
    };

    let (authority, database) = match authority_and_path.split_once('/') {
        Some((auth, db)) if !db.is_empty() => (auth, Some(db)),
        Some((auth, _)) => (auth, None),
        None => (authority_and_path, None),
    };

    let (credentials, host_port) = match authority.rsplit_once('@') {
        Some((creds, hp)) => (Some(creds), hp),
        None => (None, authority),
    };

    let (host, port) = match host_port.rsplit_once(':') {
        Some((h, p)) => {
            let parsed_port = p
                .parse::<u16>()
                .map_err(|e| format!("invalid port '{p}' in URI: {e}"))?;
            (h, parsed_port)
        }
        None => (host_port, 1433),
    };

    let mut config = Config::new();
    config.host(if host.is_empty() { "localhost" } else { host });
    config.port(port);

    if let Some(creds) = credentials {
        let (user, pass) = match creds.split_once(':') {
            Some((u, p)) => (u, p),
            None => (creds, ""),
        };
        config.authentication(AuthMethod::sql_server(user, pass));
    }

    if let Some(db) = database {
        config.database(db);
    }

    if let Some(q) = query_str {
        for pair in q.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                let key = k.trim().to_ascii_lowercase();
                let val = v.trim().to_ascii_lowercase();
                if key == "trustservercertificate" && (val == "true" || val == "yes" || val == "1") {
                    config.trust_cert();
                } else if key == "encrypt" && (val == "false" || val == "no" || val == "0") {
                    config.encryption(EncryptionLevel::NotSupported);
                }
            }
        }
    }

    Ok(config)
}

fn connect_inner(uri: &str) -> Result<MssqlConn, String> {
    let config = parse_mssql_uri(uri)?;
    let rt = Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to create tokio runtime: {e}"))?;

    let client = rt.block_on(async {
        let addr = config.get_addr();
        let tcp = TcpStream::connect(&addr)
            .await
            .map_err(|e| format!("tcp connect to {addr} failed: {e}"))?;
        tcp.set_nodelay(true)
            .map_err(|e| format!("set_nodelay failed: {e}"))?;
        Client::connect(config, tcp.compat_write())
            .await
            .map_err(|e| format!("tds connect failed: {e}"))
    })?;

    Ok(MssqlConn {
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
        _ => ("dbo", table),
    }
}

fn quote_ident(ident: &str) -> String {
    format!("[{}]", ident.replace(']', "]]"))
}

fn qualified_table(table: &str) -> String {
    let (schema, name) = split_schema_table(table);
    format!("{}.{}", quote_ident(schema), quote_ident(name))
}

fn fetch_columns(conn: &mut MssqlConn, table: &str) -> Result<Vec<String>, String> {
    if let Some(cols) = conn.cached_columns.get(table) {
        return Ok(cols.clone());
    }
    let (schema, name) = split_schema_table(table);
    let sql = "SELECT c.name \
               FROM sys.columns c \
               INNER JOIN sys.tables t ON c.object_id = t.object_id \
               INNER JOIN sys.schemas s ON t.schema_id = s.schema_id \
               WHERE s.name = @P1 AND t.name = @P2 \
               ORDER BY c.column_id";
    let cols = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(sql, &[&schema, &name])
            .await
            .map_err(|e| format!("read_columns query failed: {e}"))?
            .into_first_result()
            .await
            .map_err(|e| format!("read_columns result failed: {e}"))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let col_name: Option<&str> = row
                .try_get(0)
                .map_err(|e| format!("read_columns decode failed: {e}"))?;
            if let Some(name) = col_name {
                out.push(name.to_string());
            }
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
    let conn = &mut *(handle as *mut MssqlConn);
    let sql = "SELECT s.name + '.' + t.name \
               FROM sys.tables t \
               INNER JOIN sys.schemas s ON t.schema_id = s.schema_id \
               WHERE t.is_ms_shipped = 0 \
               ORDER BY s.name, t.name";
    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .simple_query(sql)
            .await
            .map_err(|e| format!("list_tables query failed: {e}"))?
            .into_first_result()
            .await
            .map_err(|e| format!("list_tables result failed: {e}"))?;
        let mut tables = Vec::with_capacity(rows.len());
        for row in rows {
            if let Some(name) = row
                .try_get::<&str, _>(0)
                .map_err(|e| format!("list_tables decode failed: {e}"))?
            {
                tables.push(name.to_string());
            }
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
    let conn = &mut *(handle as *mut MssqlConn);
    let sql = "WITH TableSizes AS ( \
                   SELECT t.object_id AS oid, \
                          SUM(CASE WHEN i.index_id IN (0, 1) AND a.type = 1 THEN p.rows ELSE 0 END) AS row_count, \
                          CONVERT(NUMERIC(18,2), SUM(a.total_pages) / 128.0) AS total, \
                          CONVERT(NUMERIC(18,2), SUM(a.used_pages) / 128.0) AS used \
                   FROM sys.tables t \
                   INNER JOIN sys.indexes i ON t.object_id = i.object_id \
                   INNER JOIN sys.partitions p ON i.object_id = p.object_id AND i.index_id = p.index_id \
                   INNER JOIN sys.allocation_units a ON p.partition_id = a.container_id \
                   WHERE t.is_ms_shipped = 0 AND t.name NOT LIKE 'dt%' AND i.object_id > 255 \
                   GROUP BY t.object_id \
               ) \
               SELECT s.name, \
                      CASE o.type \
                          WHEN 'U' THEN 'TABLE' \
                          WHEN 'V' THEN 'VIEW' \
                          WHEN 'P' THEN 'PROCEDURE' \
                          WHEN 'TR' THEN 'TRIGGER' \
                          ELSE 'FUNCTION' \
                      END AS object_type, \
                      o.name, \
                      CASE WHEN o.type = 'U' THEN \
                          'CREATE TABLE [' + s.name + '].[' + o.name + '] (' + \
                          ISNULL(( \
                              SELECT STRING_AGG( \
                                  CAST( \
                                      '[' + c.name + '] ' + \
                                      UPPER(tp.name) + \
                                      CASE \
                                          WHEN tp.name IN ('varchar', 'char', 'varbinary', 'binary') \
                                              THEN '(' + CASE WHEN c.max_length = -1 THEN 'MAX' ELSE CAST(c.max_length AS NVARCHAR(10)) END + ')' \
                                          WHEN tp.name IN ('nvarchar', 'nchar') \
                                              THEN '(' + CASE WHEN c.max_length = -1 THEN 'MAX' ELSE CAST(c.max_length / 2 AS NVARCHAR(10)) END + ')' \
                                          WHEN tp.name IN ('decimal', 'numeric') \
                                              THEN '(' + CAST(c.precision AS NVARCHAR(10)) + ',' + CAST(c.scale AS NVARCHAR(10)) + ')' \
                                          WHEN tp.name IN ('datetime2', 'datetimeoffset', 'time') \
                                              THEN '(' + CAST(c.scale AS NVARCHAR(10)) + ')' \
                                          ELSE '' \
                                      END + \
                                      CASE WHEN c.is_identity = 1 THEN ' IDENTITY' ELSE '' END + \
                                      CASE WHEN c.is_nullable = 1 THEN ' NULL' ELSE ' NOT NULL' END \
                                  AS NVARCHAR(MAX)), \
                                  ', ' \
                              ) WITHIN GROUP (ORDER BY c.column_id) \
                              FROM sys.columns c \
                              INNER JOIN sys.types tp ON c.user_type_id = tp.user_type_id \
                              WHERE c.object_id = o.object_id \
                          ), '') + ')' \
                      ELSE ISNULL(m.definition, '') \
                      END, \
                      CAST(o.object_id AS NVARCHAR(30)), \
                      CONVERT(NVARCHAR(30), o.create_date, 121), \
                      CONVERT(NVARCHAR(30), o.modify_date, 121), \
                      CAST(ts.row_count AS NVARCHAR(30)), \
                      CAST(ts.total AS NVARCHAR(30)), \
                      CAST(ts.used AS NVARCHAR(30)) \
               FROM sys.objects o \
               INNER JOIN sys.schemas s ON o.schema_id = s.schema_id \
               LEFT JOIN sys.sql_modules m ON o.object_id = m.object_id \
               LEFT JOIN TableSizes ts ON ts.oid = o.object_id \
               WHERE o.is_ms_shipped = 0 AND o.type IN ('U', 'V', 'P', 'FN', 'IF', 'TF', 'TR') \
               UNION ALL \
               SELECT s.name, \
                      'USER_TABLE_TYPE' AS object_type, \
                      tt.name, \
                      ISNULL((SELECT STRING_AGG(QUOTENAME(c.name) + ' ' + TYPE_NAME(c.user_type_id), ', ') \
                              FROM sys.columns c WHERE c.object_id = tt.type_table_object_id), ''), \
                      CAST(tt.type_table_object_id AS NVARCHAR(30)), \
                      CAST(NULL AS NVARCHAR(30)), \
                      CAST(NULL AS NVARCHAR(30)), \
                      CAST(NULL AS NVARCHAR(30)), \
                      CAST(NULL AS NVARCHAR(30)), \
                      CAST(NULL AS NVARCHAR(30)) \
               FROM sys.table_types tt \
               INNER JOIN sys.schemas s ON tt.schema_id = s.schema_id \
               WHERE tt.is_user_defined = 1 \
               ORDER BY 2, 1, 3";
    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .simple_query(sql)
            .await
            .map_err(|e| format!("read_objects query failed: {e}"))?
            .into_first_result()
            .await
            .map_err(|e| format!("read_objects result failed: {e}"))?;
        let mut out: Vec<ObjectRecord> = Vec::with_capacity(rows.len());
        for row in rows {
            let schema_name = row
                .try_get::<&str, _>(0)
                .map_err(|e| format!("read_objects decode col 0: {e}"))?
                .unwrap_or("")
                .to_string();
            let object_type = row
                .try_get::<&str, _>(1)
                .map_err(|e| format!("read_objects decode col 1: {e}"))?
                .unwrap_or("")
                .to_string();
            let object_name = row
                .try_get::<&str, _>(2)
                .map_err(|e| format!("read_objects decode col 2: {e}"))?
                .unwrap_or("")
                .to_string();
            let definition_sql = row
                .try_get::<&str, _>(3)
                .map_err(|e| format!("read_objects decode col 3: {e}"))?
                .unwrap_or("")
                .to_string();
            let object_id = row
                .try_get::<&str, _>(4)
                .map_err(|e| format!("read_objects decode col 4: {e}"))?
                .map(|s| s.to_string());
            let created = row
                .try_get::<&str, _>(5)
                .map_err(|e| format!("read_objects decode col 5: {e}"))?
                .map(|s| s.to_string());
            let modified = row
                .try_get::<&str, _>(6)
                .map_err(|e| format!("read_objects decode col 6: {e}"))?
                .map(|s| s.to_string());
            let row_count = row
                .try_get::<&str, _>(7)
                .map_err(|e| format!("read_objects decode col 7: {e}"))?
                .map(|s| s.to_string());
            let total = row
                .try_get::<&str, _>(8)
                .map_err(|e| format!("read_objects decode col 8: {e}"))?
                .map(|s| s.to_string());
            let usage = row
                .try_get::<&str, _>(9)
                .map_err(|e| format!("read_objects decode col 9: {e}"))?
                .map(|s| s.to_string());
            out.push(ObjectRecord {
                schema_name,
                object_type,
                object_name,
                definition_sql,
                object_id,
                created,
                modified,
                row_count,
                total,
                usage,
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
    let conn = &mut *(handle as *mut MssqlConn);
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
    let conn = &mut *(handle as *mut MssqlConn);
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
        .map(|c| format!("CAST({} AS NVARCHAR(MAX))", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT {select_list} FROM {} ORDER BY (SELECT NULL) OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
        qualified_table(&table_name),
        conn.active_offset,
        batch_size.max(1)
    );

    let col_count = columns.len();
    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .simple_query(sql)
            .await
            .map_err(|e| format!("read_batch query failed: {e}"))?
            .into_first_result()
            .await
            .map_err(|e| format!("read_batch result failed: {e}"))?;
        let mut batch: RowBatch = Vec::with_capacity(rows.len());
        for row in rows {
            let mut values: Row = Vec::with_capacity(col_count);
            for idx in 0..col_count {
                let val: Option<&str> = row
                    .try_get(idx)
                    .map_err(|e| format!("read_batch decode col {idx}: {e}"))?;
                values.push(val.map(|s| s.to_string()));
            }
            batch.push(values);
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
        drop(Box::from_raw(handle as *mut MssqlConn));
    }
}

unsafe extern "C" fn connect_target(uri: *const c_char) -> *mut c_void {
    connect_source(uri)
}

fn ensure_table_inner(conn: &mut MssqlConn, table: &str, columns: &[String]) -> Result<(), String> {
    if columns.is_empty() {
        return Err(format!("cannot create table {table} with zero columns"));
    }
    let (schema, _) = split_schema_table(table);
    let q_table = qualified_table(table);
    let col_defs = columns
        .iter()
        .map(|c| format!("{} NVARCHAR(MAX) NULL", quote_ident(c)))
        .collect::<Vec<_>>()
        .join(", ");

    let create_schema_sql = format!(
        "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = @P1) EXEC('CREATE SCHEMA {}')",
        quote_ident(schema)
    );
    let create_table_sql = format!(
        "IF OBJECT_ID(@P1, 'U') IS NULL CREATE TABLE {q_table} ({col_defs})"
    );

    conn.rt.block_on(async {
        conn.client
            .execute(create_schema_sql, &[&schema])
            .await
            .map_err(|e| format!("ensure_schema failed: {e}"))?;
        conn.client
            .execute(create_table_sql, &[&q_table.as_str()])
            .await
            .map_err(|e| format!("ensure_table failed: {e}"))?;
        Ok::<(), String>(())
    })?;

    conn.cached_columns
        .insert(table.to_string(), columns.to_vec());
    Ok(())
}

fn write_batch_inner(conn: &mut MssqlConn, table: &str, rows: &[Row]) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }
    let columns = fetch_columns(conn, table)?;
    if columns.is_empty() {
        return Err(format!("target table {table} has no columns"));
    }

    let q_table = qualified_table(table);
    let col_list = columns
        .iter()
        .map(|c| quote_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = (1..=columns.len())
        .map(|i| format!("@P{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_sql = format!("INSERT INTO {q_table} ({col_list}) VALUES ({placeholders})");

    conn.rt.block_on(async {
        conn.client
            .simple_query("BEGIN TRANSACTION")
            .await
            .map_err(|e| format!("begin transaction failed: {e}"))?;

        for row in rows {
            let mut query = Query::new(insert_sql.as_str());
            for idx in 0..columns.len() {
                let cell = row.get(idx).and_then(|v| v.as_deref());
                query.bind(cell);
            }
            if let Err(e) = query.execute(&mut conn.client).await {
                let _ = conn.client.simple_query("ROLLBACK TRANSACTION").await;
                return Err(format!("insert failed: {e}"));
            }
        }

        conn.client
            .simple_query("COMMIT TRANSACTION")
            .await
            .map_err(|e| format!("commit transaction failed: {e}"))?;

        Ok::<(), String>(())
    })
}

unsafe extern "C" fn write_objects(handle: *mut c_void, objects_json: *const c_char) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut MssqlConn);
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
    let conn = &mut *(handle as *mut MssqlConn);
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
    let conn = &mut *(handle as *mut MssqlConn);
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
    let conn = &*(handle as *const MssqlConn);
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
