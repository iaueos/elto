use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::path::PathBuf;
use std::sync::{mpsc, Arc, OnceLock};
use std::thread::JoinHandle;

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
    objects_schema, sql_loader::{c_dir_to_pathbuf, QueryBook}, table_list_to_batch, DriverVTable, OBJECTS_TABLE,
};
use futures_util::StreamExt;
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Query, Row as TdsRow};
use tokio::net::TcpStream;
use tokio::runtime::{Builder, Runtime};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

thread_local! {
    static LAST_CONNECT_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
}

static DRIVER_DIR: OnceLock<PathBuf> = OnceLock::new();
static QUERIES: OnceLock<Result<QueryBook, String>> = OnceLock::new();

#[no_mangle]
pub unsafe extern "C" fn elto_set_driver_dir(dir: *const c_char) {
    if let Some(path) = c_dir_to_pathbuf(dir) {
        let _ = DRIVER_DIR.set(path);
    }
}

fn queries() -> Result<&'static QueryBook, String> {
    QUERIES
        .get_or_init(|| {
            QueryBook::load_for_driver("elto_mssql", DRIVER_DIR.get().map(|p| p.as_path()))
        })
        .as_ref()
        .map_err(|e| e.clone())
}

fn set_connect_error(msg: String) {
    let sanitized = msg.replace('\0', "");
    LAST_CONNECT_ERROR.with(|slot| {
        *slot.borrow_mut() = CString::new(sanitized).ok();
    });
}

struct ActiveMssqlStream {
    table: String,
    rx: mpsc::Receiver<Result<RecordBatch, String>>,
    join: Option<JoinHandle<Option<(Runtime, Client<Compat<TcpStream>>)>>>,
}

struct MssqlConn {
    rt: Option<Runtime>,
    client: Option<Client<Compat<TcpStream>>>,
    last_error: Option<CString>,
    cached_schemas: HashMap<String, (SchemaRef, Vec<String>)>,
    active_stream: Option<ActiveMssqlStream>,
}

impl MssqlConn {
    fn set_error(&mut self, msg: String) {
        let sanitized = msg.replace('\0', "");
        self.last_error = CString::new(sanitized).ok();
    }

    fn finish_active_stream(&mut self) {
        if let Some(mut stream) = self.active_stream.take() {
            drop(stream.rx);
            if let Some(handle) = stream.join.take() {
                if let Ok(Some((rt, client))) = handle.join() {
                    self.rt = Some(rt);
                    self.client = Some(client);
                }
            }
        }
    }

    fn ensure_conn(&mut self) -> Result<(&Runtime, &mut Client<Compat<TcpStream>>), String> {
        self.finish_active_stream();
        let rt = self
            .rt
            .as_ref()
            .ok_or_else(|| "mssql runtime is unavailable after prior stream error".to_string())?;
        let client = self
            .client
            .as_mut()
            .ok_or_else(|| "mssql client is unavailable after prior stream error".to_string())?;
        Ok((rt, client))
    }
}

impl Drop for MssqlConn {
    fn drop(&mut self) {
        self.finish_active_stream();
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
        rt: Some(rt),
        client: Some(client),
        last_error: None,
        cached_schemas: HashMap::new(),
        active_stream: None,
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

fn is_mssql_native_string_type(type_name: &str) -> bool {
    matches!(
        type_name.to_ascii_lowercase().as_str(),
        "varchar" | "char" | "nvarchar" | "nchar" | "text" | "ntext" | "sysname"
    )
}

fn fetch_schema_with_types(
    conn: &mut MssqlConn,
    table: &str,
) -> Result<(SchemaRef, Vec<String>), String> {
    if let Some(entry) = conn.cached_schemas.get(table) {
        return Ok((Arc::clone(&entry.0), entry.1.clone()));
    }
    let (schema_name, table_name) = split_schema_table(table);
    let sql = queries()?.get("read_columns")?;
    let (rt, client) = conn.ensure_conn()?;
    let (fields, raw_types) = rt.block_on(async {
        let rows = client
            .query(sql, &[&schema_name, &table_name])
            .await
            .map_err(|e| format!("read_columns query failed: {e}"))?
            .into_first_result()
            .await
            .map_err(|e| format!("read_columns result failed: {e}"))?;
        let mut out_fields = Vec::with_capacity(rows.len());
        let mut out_types = Vec::with_capacity(rows.len());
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
                let raw_ty = type_name.unwrap_or("nvarchar").to_ascii_lowercase();
                let dt = mssql_type_to_arrow(&raw_ty);
                out_fields.push(Field::new(name, dt, nullable.unwrap_or(true)));
                out_types.push(raw_ty);
            }
        }
        Ok::<(Vec<Field>, Vec<String>), String>((out_fields, out_types))
    })?;
    let schema = Arc::new(Schema::new(fields));
    conn.cached_schemas
        .insert(table.to_string(), (Arc::clone(&schema), raw_types.clone()));
    Ok((schema, raw_types))
}

fn fetch_schema(conn: &mut MssqlConn, table: &str) -> Result<SchemaRef, String> {
    fetch_schema_with_types(conn, table).map(|(schema, _)| schema)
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
    let sql = match queries().and_then(|q| q.get("list_tables")) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let res = match conn.ensure_conn() {
        Ok((rt, client)) => rt.block_on(async {
            let rows = client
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
        }),
        Err(e) => Err(e),
    };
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
    let sql = match queries().and_then(|q| q.get("read_objects")) {
        Ok(s) => s,
        Err(e) => {
            conn.set_error(e);
            return -1;
        }
    };
    let res = match conn.ensure_conn() {
        Ok((rt, client)) => rt.block_on(async {
            let rows = client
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
        }),
        Err(e) => Err(e),
    };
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

enum MssqlColBuilder {
    Boolean(BooleanBuilder),
    UInt8(UInt8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Binary(BinaryBuilder),
    Utf8(StringBuilder),
}

impl MssqlColBuilder {
    fn from_data_type(dt: &DataType, capacity: usize) -> Self {
        match dt {
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            DataType::UInt8 => Self::UInt8(UInt8Builder::with_capacity(capacity)),
            DataType::Int16 => Self::Int16(Int16Builder::with_capacity(capacity)),
            DataType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            DataType::Float32 => Self::Float32(Float32Builder::with_capacity(capacity)),
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            DataType::Binary => Self::Binary(BinaryBuilder::new()),
            _ => Self::Utf8(StringBuilder::new()),
        }
    }

    fn push_from_row(&mut self, row: &TdsRow, col_idx: usize) -> Result<(), String> {
        match self {
            Self::Boolean(b) => b.append_option(
                row.try_get::<bool, _>(col_idx)
                    .map_err(|e| format!("read_batch decode bool col {col_idx}: {e}"))?,
            ),
            Self::UInt8(b) => b.append_option(
                row.try_get::<u8, _>(col_idx)
                    .map_err(|e| format!("read_batch decode u8 col {col_idx}: {e}"))?,
            ),
            Self::Int16(b) => b.append_option(
                row.try_get::<i16, _>(col_idx)
                    .map_err(|e| format!("read_batch decode i16 col {col_idx}: {e}"))?,
            ),
            Self::Int32(b) => b.append_option(
                row.try_get::<i32, _>(col_idx)
                    .map_err(|e| format!("read_batch decode i32 col {col_idx}: {e}"))?,
            ),
            Self::Int64(b) => b.append_option(
                row.try_get::<i64, _>(col_idx)
                    .map_err(|e| format!("read_batch decode i64 col {col_idx}: {e}"))?,
            ),
            Self::Float32(b) => b.append_option(
                row.try_get::<f32, _>(col_idx)
                    .map_err(|e| format!("read_batch decode f32 col {col_idx}: {e}"))?,
            ),
            Self::Float64(b) => b.append_option(
                row.try_get::<f64, _>(col_idx)
                    .map_err(|e| format!("read_batch decode f64 col {col_idx}: {e}"))?,
            ),
            Self::Binary(b) => b.append_option(
                row.try_get::<&[u8], _>(col_idx)
                    .map_err(|e| format!("read_batch decode binary col {col_idx}: {e}"))?,
            ),
            Self::Utf8(b) => b.append_option(
                row.try_get::<&str, _>(col_idx)
                    .map_err(|e| format!("read_batch decode str col {col_idx}: {e}"))?,
            ),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Boolean(mut b) => Arc::new(b.finish()),
            Self::UInt8(mut b) => Arc::new(b.finish()),
            Self::Int16(mut b) => Arc::new(b.finish()),
            Self::Int32(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::Float32(mut b) => Arc::new(b.finish()),
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Binary(mut b) => Arc::new(b.finish()),
            Self::Utf8(mut b) => Arc::new(b.finish()),
        }
    }
}

fn new_mssql_builders(schema: &SchemaRef, capacity: usize) -> Vec<MssqlColBuilder> {
    schema
        .fields()
        .iter()
        .map(|f| MssqlColBuilder::from_data_type(f.data_type(), capacity))
        .collect()
}

fn flush_mssql_builders(
    schema: &SchemaRef,
    builders: Vec<MssqlColBuilder>,
) -> Result<RecordBatch, String> {
    let arrays: Vec<ArrayRef> = builders.into_iter().map(|b| b.finish()).collect();
    RecordBatch::try_new(Arc::clone(schema), arrays)
        .map_err(|e| format!("failed to build RecordBatch: {e}"))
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

    let need_start = conn
        .active_stream
        .as_ref()
        .map_or(true, |s| s.table != table_name);

    if need_start {
        let (schema, raw_types) = match fetch_schema_with_types(conn, &table_name) {
            Ok(v) => v,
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

        // Native types and native string types are selected directly without casting.
        // Only unmapped non-string types (decimal, numeric, dates, money, uniqueidentifier, etc.)
        // use a bounded cast instead of NVARCHAR(MAX).
        let select_list = schema
            .fields()
            .iter()
            .zip(raw_types.iter())
            .map(|(f, raw_ty)| {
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
                    _ if is_mssql_native_string_type(raw_ty) => q,
                    _ if raw_ty == "xml" || raw_ty == "sql_variant" => {
                        format!("CAST({q} AS NVARCHAR(MAX))")
                    }
                    _ => format!("CAST({q} AS NVARCHAR(100))"),
                }
            })
            .collect::<Vec<_>>()
            .join(", ");

        let q_table = qualified_table(&table_name);
        let sql = match queries().and_then(|q| {
            q.render(
                "read_batch",
                &[("select_list", &select_list), ("table", &q_table)],
            )
        }) {
            Ok(s) => s,
            Err(e) => {
                conn.set_error(e);
                return -1;
            }
        };

        let chunk_size = batch_size.max(1);
        let (Some(rt), Some(mut client)) = (conn.rt.take(), conn.client.take()) else {
            conn.set_error("mssql connection is unavailable".to_string());
            return -1;
        };

        let (tx, rx) = mpsc::sync_channel::<Result<RecordBatch, String>>(2);
        let schema_for_worker = Arc::clone(&schema);
        let join = std::thread::spawn(move || {
            let clean_eof = rt.block_on(async {
                let query_stream = match client.simple_query(sql).await {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = tx.send(Err(format!("read_batch query failed: {e}")));
                        return false;
                    }
                };
                let mut row_stream = query_stream.into_row_stream();
                let col_count = schema_for_worker.fields().len();
                let mut builders = new_mssql_builders(&schema_for_worker, chunk_size);
                let mut row_count = 0usize;

                while let Some(item) = row_stream.next().await {
                    let row = match item {
                        Ok(r) => r,
                        Err(e) => {
                            let _ = tx.send(Err(format!("read_batch stream failed: {e}")));
                            return false;
                        }
                    };
                    for idx in 0..col_count {
                        if let Err(e) = builders[idx].push_from_row(&row, idx) {
                            let _ = tx.send(Err(e));
                            return false;
                        }
                    }
                    row_count += 1;
                    if row_count >= chunk_size {
                        let full = std::mem::replace(
                            &mut builders,
                            new_mssql_builders(&schema_for_worker, chunk_size),
                        );
                        match flush_mssql_builders(&schema_for_worker, full) {
                            Ok(batch) => {
                                if tx.send(Ok(batch)).is_err() {
                                    return false;
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(Err(e));
                                return false;
                            }
                        }
                        row_count = 0;
                    }
                }

                if row_count > 0 {
                    match flush_mssql_builders(&schema_for_worker, builders) {
                        Ok(batch) => {
                            let _ = tx.send(Ok(batch));
                        }
                        Err(e) => {
                            let _ = tx.send(Err(e));
                            return false;
                        }
                    }
                }
                true
            });
            if clean_eof {
                Some((rt, client))
            } else {
                None
            }
        });

        conn.active_stream = Some(ActiveMssqlStream {
            table: table_name.clone(),
            rx,
            join: Some(join),
        });
    }

    let recv_res = conn
        .active_stream
        .as_ref()
        .expect("active stream initialized")
        .rx
        .recv();

    match recv_res {
        Ok(Ok(batch)) => {
            if let Err(e) = export_record_batch(&batch, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            0
        }
        Ok(Err(e)) => {
            conn.finish_active_stream();
            conn.set_error(e);
            -1
        }
        Err(_) => {
            conn.finish_active_stream();
            let schema = match fetch_schema(conn, &table_name) {
                Ok(s) => s,
                Err(_) => match conn.cached_schemas.get(&table_name) {
                    Some((s, _)) => Arc::clone(s),
                    None => Arc::new(Schema::empty()),
                },
            };
            let empty = RecordBatch::new_empty(schema);
            if let Err(e) = export_record_batch(&empty, out_schema, out_array) {
                conn.set_error(e);
                return -1;
            }
            0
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

    let q_schema = quote_ident(schema_name);
    let create_schema_sql = queries()?.render("ensure_schema", &[("schema", &q_schema)])?;
    let create_table_sql =
        queries()?.render("ensure_table", &[("table", &q_table), ("col_defs", &col_defs)])?;

    let (rt, client) = conn.ensure_conn()?;
    rt.block_on(async {
        client
            .execute(create_schema_sql, &[&schema_name])
            .await
            .map_err(|e| format!("ensure_schema failed: {e}"))?;
        client
            .execute(create_table_sql, &[&q_table.as_str()])
            .await
            .map_err(|e| format!("ensure_table failed: {e}"))?;
        Ok::<(), String>(())
    })?;

    conn.cached_schemas.remove(table);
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
    let insert_sql = queries()?.render(
        "insert_row",
        &[
            ("table", &q_table),
            ("columns", &col_list),
            ("placeholders", &placeholders),
        ],
    )?;

    let (rt, client) = conn.ensure_conn()?;
    rt.block_on(async {
        client
            .simple_query("BEGIN TRANSACTION")
            .await
            .map_err(|e| format!("begin transaction failed: {e}"))?;

        for row_idx in 0..batch.num_rows() {
            let mut query = Query::new(insert_sql.as_str());
            for col_idx in 0..num_cols {
                bind_arrow_cell(&mut query, batch.column(col_idx), row_idx);
            }
            if let Err(e) = query.execute(client).await {
                let _ = client.simple_query("ROLLBACK TRANSACTION").await;
                return Err(format!("insert failed: {e}"));
            }
        }

        client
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

#[cfg(test)]
mod tests {
    use elto_abi::sql_loader::QueryBook;
    use std::path::Path;

    #[test]
    fn sql_resource_has_required_queries() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let book = QueryBook::load_for_driver("elto_mssql", Some(dir))
            .expect("elto_mssql.sql should load");
        assert!(book.get("read_columns").is_ok());
        assert!(book.get("list_tables").is_ok());
        assert!(book.get("read_objects").is_ok());
        assert!(book
            .render(
                "read_batch",
                &[("select_list", "[id]"), ("table", "[dbo].[t]")]
            )
            .is_ok());
        assert!(book
            .render("ensure_schema", &[("schema", "[dbo]")])
            .is_ok());
        assert!(book
            .render(
                "ensure_table",
                &[("table", "[dbo].[t]"), ("col_defs", "[id] BIGINT NULL")]
            )
            .is_ok());
        assert!(book
            .render(
                "insert_row",
                &[
                    ("table", "[dbo].[t]"),
                    ("columns", "[id]"),
                    ("placeholders", "@P1"),
                ]
            )
            .is_ok());
    }
}
