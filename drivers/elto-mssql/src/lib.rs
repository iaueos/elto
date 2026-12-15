use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder, UInt8Builder,
};
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch,
    StringArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use elto_abi::{
    c_str_to_str, export_record_batch, export_schema, import_record_batch, import_schema,
    objects_schema, table_list_to_batch, DriverVTable, OBJECTS_TABLE,
};
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Query, Row as TdsRow};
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
    cached_schemas: HashMap<String, SchemaRef>,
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
        cached_schemas: HashMap::new(),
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

fn mssql_type_to_arrow(type_name: &str) -> DataType {
    match type_name.to_ascii_lowercase().as_str() {
        "bit" => DataType::Boolean,
        "tinyint" => DataType::UInt8,
        "smallint" => DataType::Int16,
        "int" => DataType::Int32,
        "bigint" => DataType::Int64,
        "real" => DataType::Float32,
        "float" => DataType::Float64,
        "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => DataType::Binary,
        _ => DataType::Utf8,
    }
}

fn arrow_type_to_mssql_ddl(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "BIT",
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => "SMALLINT",
        DataType::Int32 | DataType::UInt16 => "INT",
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "BIGINT",
        DataType::Float16 | DataType::Float32 => "REAL",
        DataType::Float64 => "FLOAT",
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => "VARBINARY(MAX)",
        _ => "NVARCHAR(MAX)",
    }
}

fn fetch_schema(conn: &mut MssqlConn, table: &str) -> Result<SchemaRef, String> {
    if let Some(schema) = conn.cached_schemas.get(table) {
        return Ok(Arc::clone(schema));
    }
    let (schema_name, table_name) = split_schema_table(table);
    let sql = "SELECT c.name, tp.name, c.is_nullable \
               FROM sys.columns c \
               INNER JOIN sys.tables t ON c.object_id = t.object_id \
               INNER JOIN sys.schemas s ON t.schema_id = s.schema_id \
               INNER JOIN sys.types tp ON c.user_type_id = tp.user_type_id \
               WHERE s.name = @P1 AND t.name = @P2 \
               ORDER BY c.column_id";
    let fields = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(sql, &[&schema_name, &table_name])
            .await
            .map_err(|e| format!("read_columns query failed: {e}"))?
            .into_first_result()
            .await
            .map_err(|e| format!("read_columns result failed: {e}"))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let col_name: Option<&str> = row
                .try_get(0)
                .map_err(|e| format!("read_columns decode name failed: {e}"))?;
            let type_name: Option<&str> = row
                .try_get(1)
                .map_err(|e| format!("read_columns decode type failed: {e}"))?;
            let nullable: Option<bool> = row
                .try_get(2)
                .map_err(|e| format!("read_columns decode nullable failed: {e}"))?;
            if let Some(name) = col_name {
                let dt = mssql_type_to_arrow(type_name.unwrap_or("nvarchar"));
                out.push(Field::new(name, dt, nullable.unwrap_or(true)));
            }
        }
        Ok::<Vec<Field>, String>(out)
    })?;
    let schema = Arc::new(Schema::new(fields));
    conn.cached_schemas
        .insert(table.to_string(), Arc::clone(&schema));
    Ok(schema)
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

unsafe extern "C" fn list_tables(
    handle: *mut c_void,
    out_schema: *mut FFI_ArrowSchema,
    out_array: *mut FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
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
    let tables = match res {
        Ok(t) => t,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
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

        let mut b_schema = StringBuilder::new();
        let mut b_type = StringBuilder::new();
        let mut b_name = StringBuilder::new();
        let mut b_def = StringBuilder::new();
        let mut b_id = StringBuilder::new();
        let mut b_created = StringBuilder::new();
        let mut b_modified = StringBuilder::new();
        let mut b_rows = StringBuilder::new();
        let mut b_total = StringBuilder::new();
        let mut b_usage = StringBuilder::new();

        for row in rows {
            b_schema.append_value(
                row.try_get::<&str, _>(0)
                    .map_err(|e| format!("read_objects decode col 0: {e}"))?
                    .unwrap_or(""),
            );
            b_type.append_value(
                row.try_get::<&str, _>(1)
                    .map_err(|e| format!("read_objects decode col 1: {e}"))?
                    .unwrap_or(""),
            );
            b_name.append_value(
                row.try_get::<&str, _>(2)
                    .map_err(|e| format!("read_objects decode col 2: {e}"))?
                    .unwrap_or(""),
            );
            b_def.append_value(
                row.try_get::<&str, _>(3)
                    .map_err(|e| format!("read_objects decode col 3: {e}"))?
                    .unwrap_or(""),
            );
            b_id.append_option(
                row.try_get::<&str, _>(4)
                    .map_err(|e| format!("read_objects decode col 4: {e}"))?,
            );
            b_created.append_option(
                row.try_get::<&str, _>(5)
                    .map_err(|e| format!("read_objects decode col 5: {e}"))?,
            );
            b_modified.append_option(
                row.try_get::<&str, _>(6)
                    .map_err(|e| format!("read_objects decode col 6: {e}"))?,
            );
            b_rows.append_option(
                row.try_get::<&str, _>(7)
                    .map_err(|e| format!("read_objects decode col 7: {e}"))?,
            );
            b_total.append_option(
                row.try_get::<&str, _>(8)
                    .map_err(|e| format!("read_objects decode col 8: {e}"))?,
            );
            b_usage.append_option(
                row.try_get::<&str, _>(9)
                    .map_err(|e| format!("read_objects decode col 9: {e}"))?,
            );
        }

        let columns: Vec<ArrayRef> = vec![
            Arc::new(b_schema.finish()),
            Arc::new(b_type.finish()),
            Arc::new(b_name.finish()),
            Arc::new(b_def.finish()),
            Arc::new(b_id.finish()),
            Arc::new(b_created.finish()),
            Arc::new(b_modified.finish()),
            Arc::new(b_rows.finish()),
            Arc::new(b_total.finish()),
            Arc::new(b_usage.finish()),
        ];
        RecordBatch::try_new(objects_schema(), columns)
            .map_err(|e| format!("failed to build __objects__ RecordBatch: {e}"))
    });
    let batch = match res {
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

unsafe extern "C" fn read_columns(
    handle: *mut c_void,
    table: *const c_char,
    out_schema: *mut FFI_ArrowSchema,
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
    let schema = match fetch_schema(conn, table_name) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    if let Err(e) = export_schema(schema.as_ref(), out_schema) {
        conn.set_error(e);
        return -1;
    }
    0
}

fn build_column_array(rows: &[TdsRow], col_idx: usize, dt: &DataType) -> Result<ArrayRef, String> {
    match dt {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(rows.len());
            for row in rows {
                let v: Option<bool> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode bool col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::UInt8 => {
            let mut b = UInt8Builder::with_capacity(rows.len());
            for row in rows {
                let v: Option<u8> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode u8 col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int16 => {
            let mut b = Int16Builder::with_capacity(rows.len());
            for row in rows {
                let v: Option<i16> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode i16 col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let mut b = Int32Builder::with_capacity(rows.len());
            for row in rows {
                let v: Option<i32> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode i32 col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(rows.len());
            for row in rows {
                let v: Option<i64> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode i64 col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let mut b = Float32Builder::with_capacity(rows.len());
            for row in rows {
                let v: Option<f32> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode f32 col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(rows.len());
            for row in rows {
                let v: Option<f64> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode f64 col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryBuilder::new();
            for row in rows {
                let v: Option<&[u8]> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode binary col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        _ => {
            let mut b = StringBuilder::new();
            for row in rows {
                let v: Option<&str> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode str col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
    }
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
    let conn = &mut *(handle as *mut MssqlConn);
    let table_name = match c_str_to_str(table) {
        Ok(s) => s.to_string(),
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };

    if conn.active_table.as_deref() != Some(table_name.as_str()) {
        conn.active_table = Some(table_name.clone());
        conn.active_offset = 0;
    }

    let schema = match fetch_schema(conn, &table_name) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };

    if schema.fields().is_empty() {
        let empty = RecordBatch::new_empty(schema);
        if let Err(e) = export_record_batch(&empty, out_schema, out_array) {
            conn.set_error(e);
            return -1;
        }
        return 0;
    }

    // Native types (including timestamp/rowversion as Binary) are selected directly;
    // string/decimal/datetime types are cast to NVARCHAR(MAX).
    let select_list = schema
        .fields()
        .iter()
        .map(|f| {
            let q = quote_ident(f.name());
            match f.data_type() {
                DataType::Boolean
                | DataType::UInt8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Binary => q,
                _ => format!("CAST({q} AS NVARCHAR(MAX))"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    let sql = format!(
        "SELECT {select_list} FROM {} ORDER BY (SELECT NULL) OFFSET {} ROWS FETCH NEXT {} ROWS ONLY",
        qualified_table(&table_name),
        conn.active_offset,
        batch_size.max(1)
    );

    let schema_for_query = Arc::clone(&schema);
    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .simple_query(sql)
            .await
            .map_err(|e| format!("read_batch query failed: {e}"))?
            .into_first_result()
            .await
            .map_err(|e| format!("read_batch result failed: {e}"))?;
        if rows.is_empty() {
            return Ok(RecordBatch::new_empty(schema_for_query));
        }
        let mut arrays = Vec::with_capacity(schema_for_query.fields().len());
        for (idx, field) in schema_for_query.fields().iter().enumerate() {
            arrays.push(build_column_array(&rows, idx, field.data_type())?);
        }
        RecordBatch::try_new(schema_for_query, arrays)
            .map_err(|e| format!("failed to build RecordBatch: {e}"))
    });

    match res {
        Ok(batch) => {
            if batch.num_rows() == 0 {
                conn.active_table = None;
                conn.active_offset = 0;
            } else {
                conn.active_offset += batch.num_rows();
            }
            if let Err(e) = export_record_batch(&batch, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            0
        }
        Err(e) => {
            conn.set_error(e);
            -1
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

fn ensure_table_inner(conn: &mut MssqlConn, table: &str, schema: &SchemaRef) -> Result<(), String> {
    if schema.fields().is_empty() {
        return Err(format!("cannot create table {table} with zero columns"));
    }
    let (schema_name, _) = split_schema_table(table);
    let q_table = qualified_table(table);
    let col_defs = schema
        .fields()
        .iter()
        .map(|f| {
            format!(
                "{} {} NULL",
                quote_ident(f.name()),
                arrow_type_to_mssql_ddl(f.data_type())
            )
        })
        .collect::<Vec<_>>()
        .join(", ");

    let create_schema_sql = format!(
        "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = @P1) EXEC('CREATE SCHEMA {}')",
        quote_ident(schema_name)
    );
    let create_table_sql = format!(
        "IF OBJECT_ID(@P1, 'U') IS NULL CREATE TABLE {q_table} ({col_defs})"
    );

    conn.rt.block_on(async {
        conn.client
            .execute(create_schema_sql, &[&schema_name])
            .await
            .map_err(|e| format!("ensure_schema failed: {e}"))?;
        conn.client
            .execute(create_table_sql, &[&q_table.as_str()])
            .await
            .map_err(|e| format!("ensure_table failed: {e}"))?;
        Ok::<(), String>(())
    })?;

    conn.cached_schemas
        .insert(table.to_string(), Arc::clone(schema));
    Ok(())
}

fn bind_arrow_cell<'a>(query: &mut Query<'a>, col: &'a ArrayRef, row_idx: usize) {
    if col.is_null(row_idx) {
        query.bind(None::<&str>);
        return;
    }
    let any = col.as_any();
    if let Some(a) = any.downcast_ref::<BooleanArray>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<UInt8Array>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<Int8Array>() {
        query.bind(Some(a.value(row_idx) as i16));
    } else if let Some(a) = any.downcast_ref::<Int16Array>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<UInt16Array>() {
        query.bind(Some(a.value(row_idx) as i32));
    } else if let Some(a) = any.downcast_ref::<Int32Array>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<UInt32Array>() {
        query.bind(Some(a.value(row_idx) as i64));
    } else if let Some(a) = any.downcast_ref::<Int64Array>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<UInt64Array>() {
        query.bind(Some(a.value(row_idx) as i64));
    } else if let Some(a) = any.downcast_ref::<Float32Array>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<Float64Array>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<BinaryArray>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<LargeBinaryArray>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<FixedSizeBinaryArray>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<StringArray>() {
        query.bind(Some(a.value(row_idx)));
    } else if let Some(a) = any.downcast_ref::<LargeStringArray>() {
        query.bind(Some(a.value(row_idx)));
    } else {
        query.bind(None::<&str>);
    }
}

fn write_batch_inner(conn: &mut MssqlConn, table: &str, batch: &RecordBatch) -> Result<(), String> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let schema = batch.schema();
    let num_cols = schema.fields().len();
    if num_cols == 0 {
        return Err(format!("target batch for {table} has no columns"));
    }

    let q_table = qualified_table(table);
    let col_list = schema
        .fields()
        .iter()
        .map(|f| quote_ident(f.name()))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = (1..=num_cols)
        .map(|i| format!("@P{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_sql = format!("INSERT INTO {q_table} ({col_list}) VALUES ({placeholders})");

    conn.rt.block_on(async {
        conn.client
            .simple_query("BEGIN TRANSACTION")
            .await
            .map_err(|e| format!("begin transaction failed: {e}"))?;

        for row_idx in 0..batch.num_rows() {
            let mut query = Query::new(insert_sql.as_str());
            for col_idx in 0..num_cols {
                bind_arrow_cell(&mut query, batch.column(col_idx), row_idx);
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

unsafe extern "C" fn write_objects(
    handle: *mut c_void,
    schema: *const FFI_ArrowSchema,
    array: *const FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut MssqlConn);
    let batch = match import_record_batch(schema, array) {
        Ok(b) => b,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let batch_schema = batch.schema();
    if let Err(e) = ensure_table_inner(conn, OBJECTS_TABLE, &batch_schema) {
        conn.set_error(e);
        return -1;
    }
    if let Err(e) = write_batch_inner(conn, OBJECTS_TABLE, &batch) {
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
    let conn = &mut *(handle as *mut MssqlConn);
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
    if let Err(e) = ensure_table_inner(conn, table_name, &arrow_schema) {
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
    let conn = &mut *(handle as *mut MssqlConn);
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
