use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CString};
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder,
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
use tokio::runtime::{Builder, Runtime};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, Row as PgRow};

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
    cached_schemas: HashMap<String, SchemaRef>,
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
        cached_schemas: HashMap::new(),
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

fn postgres_type_to_arrow(data_type: &str, udt_name: &str) -> DataType {
    match udt_name.to_ascii_lowercase().as_str() {
        "bool" => DataType::Boolean,
        "int2" => DataType::Int16,
        "int4" => DataType::Int32,
        "int8" => DataType::Int64,
        "float4" => DataType::Float32,
        "float8" => DataType::Float64,
        "bytea" => DataType::Binary,
        _ => match data_type.to_ascii_lowercase().as_str() {
            "boolean" => DataType::Boolean,
            "smallint" => DataType::Int16,
            "integer" => DataType::Int32,
            "bigint" => DataType::Int64,
            "real" => DataType::Float32,
            "double precision" => DataType::Float64,
            "bytea" => DataType::Binary,
            _ => DataType::Utf8,
        },
    }
}

fn arrow_type_to_postgres_ddl(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "BOOLEAN",
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => "SMALLINT",
        DataType::Int32 | DataType::UInt16 => "INTEGER",
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => "BIGINT",
        DataType::Float16 | DataType::Float32 => "REAL",
        DataType::Float64 => "DOUBLE PRECISION",
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => "BYTEA",
        _ => "TEXT",
    }
}

fn fetch_schema(conn: &mut PostgresConn, table: &str) -> Result<SchemaRef, String> {
    if let Some(schema) = conn.cached_schemas.get(table) {
        return Ok(Arc::clone(schema));
    }
    let (schema_name, table_name) = split_schema_table(table);
    let sql = "SELECT column_name, data_type, udt_name, is_nullable \
               FROM information_schema.columns \
               WHERE table_schema = $1 AND table_name = $2 \
               ORDER BY ordinal_position";
    let fields = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(sql, &[&schema_name, &table_name])
            .await
            .map_err(|e| format!("read_columns query failed for {table}: {e}"))?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let col_name: String = row
                .try_get(0)
                .map_err(|e| format!("read_columns decode name failed: {e}"))?;
            let data_type: String = row
                .try_get(1)
                .map_err(|e| format!("read_columns decode data_type failed: {e}"))?;
            let udt_name: String = row
                .try_get(2)
                .map_err(|e| format!("read_columns decode udt_name failed: {e}"))?;
            let is_nullable: String = row
                .try_get(3)
                .map_err(|e| format!("read_columns decode nullable failed: {e}"))?;
            let nullable = !is_nullable.eq_ignore_ascii_case("NO");
            out.push(Field::new(
                col_name,
                postgres_type_to_arrow(&data_type, &udt_name),
                nullable,
            ));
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
                row.try_get::<_, String>(0)
                    .map_err(|e| format!("read_objects decode col 0: {e}"))?,
            );
            b_type.append_value(
                row.try_get::<_, String>(1)
                    .map_err(|e| format!("read_objects decode col 1: {e}"))?,
            );
            b_name.append_value(
                row.try_get::<_, String>(2)
                    .map_err(|e| format!("read_objects decode col 2: {e}"))?,
            );
            b_def.append_value(
                row.try_get::<_, String>(3)
                    .map_err(|e| format!("read_objects decode col 3: {e}"))?,
            );
            b_id.append_option(
                row.try_get::<_, Option<String>>(4)
                    .map_err(|e| format!("read_objects decode col 4: {e}"))?,
            );
            b_created.append_null();
            b_modified.append_null();
            b_rows.append_option(
                row.try_get::<_, Option<String>>(5)
                    .map_err(|e| format!("read_objects decode col 5: {e}"))?,
            );
            b_total.append_option(
                row.try_get::<_, Option<String>>(6)
                    .map_err(|e| format!("read_objects decode col 6: {e}"))?,
            );
            b_usage.append_option(
                row.try_get::<_, Option<String>>(7)
                    .map_err(|e| format!("read_objects decode col 7: {e}"))?,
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
    let conn = &mut *(handle as *mut PostgresConn);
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

fn build_column_array(rows: &[PgRow], col_idx: usize, dt: &DataType) -> Result<ArrayRef, String> {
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
                    .map_err(|e| format!("read_batch decode bytea col {col_idx}: {e}"))?;
                b.append_option(v);
            }
            Ok(Arc::new(b.finish()))
        }
        _ => {
            let mut b = StringBuilder::new();
            for row in rows {
                let v: Option<&str> = row
                    .try_get(col_idx)
                    .map_err(|e| format!("read_batch decode text col {col_idx}: {e}"))?;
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
    let conn = &mut *(handle as *mut PostgresConn);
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

    let select_list = schema
        .fields()
        .iter()
        .map(|f| {
            let q = quote_ident(f.name());
            match f.data_type() {
                DataType::Boolean
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Binary => q,
                _ => format!("{q}::text"),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    let limit = batch_size.max(1) as i64;
    let offset = conn.active_offset as i64;
    let sql = format!(
        "SELECT {select_list} FROM {} LIMIT $1 OFFSET $2",
        qualified_table(&table_name)
    );
    let schema_for_batch = Arc::clone(&schema);

    let res = conn.rt.block_on(async {
        let rows = conn
            .client
            .query(&sql, &[&limit, &offset])
            .await
            .map_err(|e| format!("read_batch query failed: {e}"))?;
        if rows.is_empty() {
            return Ok(RecordBatch::new_empty(schema_for_batch));
        }
        let mut arrays = Vec::with_capacity(schema_for_batch.fields().len());
        for (idx, field) in schema_for_batch.fields().iter().enumerate() {
            arrays.push(build_column_array(&rows, idx, field.data_type())?);
        }
        RecordBatch::try_new(schema_for_batch, arrays)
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
        drop(Box::from_raw(handle as *mut PostgresConn));
    }
}

unsafe extern "C" fn connect_target(uri: *const c_char) -> *mut c_void {
    connect_source(uri)
}

fn ensure_table_inner(
    conn: &mut PostgresConn,
    table: &str,
    schema: &SchemaRef,
) -> Result<(), String> {
    if schema.fields().is_empty() {
        return Err(format!("cannot create postgres table {table} with zero columns"));
    }
    let (schema_name, _) = split_schema_table(table);
    let q_table = qualified_table(table);
    let col_defs = schema
        .fields()
        .iter()
        .map(|f| {
            format!(
                "{} {}",
                quote_ident(f.name()),
                arrow_type_to_postgres_ddl(f.data_type())
            )
        })
        .collect::<Vec<_>>()
        .join(", ");

    let create_schema_sql = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_ident(schema_name));
    let create_table_sql = format!("CREATE TABLE IF NOT EXISTS {q_table} ({col_defs})");

    conn.rt.block_on(async {
        if schema_name != "public" {
            conn.client
                .batch_execute(&create_schema_sql)
                .await
                .map_err(|e| format!("ensure_schema({schema_name}) failed: {e}"))?;
        }
        conn.client
            .batch_execute(&create_table_sql)
            .await
            .map_err(|e| format!("ensure_table({table}) failed: {e}"))?;
        Ok::<(), String>(())
    })?;

    conn.cached_schemas
        .insert(table.to_string(), Arc::clone(schema));
    Ok(())
}

enum PgParam<'a> {
    Bool(Option<bool>),
    I16(Option<i16>),
    I32(Option<i32>),
    I64(Option<i64>),
    F32(Option<f32>),
    F64(Option<f64>),
    Bytes(Option<&'a [u8]>),
    Str(Option<&'a str>),
}

impl<'a> PgParam<'a> {
    fn as_to_sql(&self) -> &(dyn ToSql + Sync) {
        match self {
            Self::Bool(v) => v,
            Self::I16(v) => v,
            Self::I32(v) => v,
            Self::I64(v) => v,
            Self::F32(v) => v,
            Self::F64(v) => v,
            Self::Bytes(v) => v,
            Self::Str(v) => v,
        }
    }
}

fn arrow_cell_to_pg(col: &ArrayRef, row_idx: usize) -> PgParam<'_> {
    if col.is_null(row_idx) {
        return match col.data_type() {
            DataType::Boolean => PgParam::Bool(None),
            DataType::Int8 | DataType::Int16 | DataType::UInt8 => PgParam::I16(None),
            DataType::Int32 | DataType::UInt16 => PgParam::I32(None),
            DataType::Int64 | DataType::UInt32 | DataType::UInt64 => PgParam::I64(None),
            DataType::Float32 => PgParam::F32(None),
            DataType::Float64 => PgParam::F64(None),
            DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
                PgParam::Bytes(None)
            }
            _ => PgParam::Str(None),
        };
    }
    let any = col.as_any();
    if let Some(a) = any.downcast_ref::<BooleanArray>() {
        PgParam::Bool(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<Int8Array>() {
        PgParam::I16(Some(a.value(row_idx) as i16))
    } else if let Some(a) = any.downcast_ref::<UInt8Array>() {
        PgParam::I16(Some(a.value(row_idx) as i16))
    } else if let Some(a) = any.downcast_ref::<Int16Array>() {
        PgParam::I16(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<UInt16Array>() {
        PgParam::I32(Some(a.value(row_idx) as i32))
    } else if let Some(a) = any.downcast_ref::<Int32Array>() {
        PgParam::I32(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<UInt32Array>() {
        PgParam::I64(Some(a.value(row_idx) as i64))
    } else if let Some(a) = any.downcast_ref::<Int64Array>() {
        PgParam::I64(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<UInt64Array>() {
        PgParam::I64(Some(a.value(row_idx) as i64))
    } else if let Some(a) = any.downcast_ref::<Float32Array>() {
        PgParam::F32(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<Float64Array>() {
        PgParam::F64(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<BinaryArray>() {
        PgParam::Bytes(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<LargeBinaryArray>() {
        PgParam::Bytes(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<FixedSizeBinaryArray>() {
        PgParam::Bytes(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<StringArray>() {
        PgParam::Str(Some(a.value(row_idx)))
    } else if let Some(a) = any.downcast_ref::<LargeStringArray>() {
        PgParam::Str(Some(a.value(row_idx)))
    } else {
        PgParam::Str(None)
    }
}

fn write_batch_inner(
    conn: &mut PostgresConn,
    table: &str,
    batch: &RecordBatch,
) -> Result<(), String> {
    if batch.num_rows() == 0 {
        return Ok(());
    }
    let schema = batch.schema();
    let num_cols = schema.fields().len();
    if num_cols == 0 {
        return Err(format!("target postgres batch for {table} has no columns"));
    }

    let q_table = qualified_table(table);
    let col_list = schema
        .fields()
        .iter()
        .map(|f| quote_ident(f.name()))
        .collect::<Vec<_>>()
        .join(", ");
    let placeholders = (1..=num_cols)
        .map(|i| format!("${i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let insert_sql = format!("INSERT INTO {q_table} ({col_list}) VALUES ({placeholders})");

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

        for row_idx in 0..batch.num_rows() {
            let values: Vec<PgParam<'_>> = (0..num_cols)
                .map(|col_idx| arrow_cell_to_pg(batch.column(col_idx), row_idx))
                .collect();
            let params: Vec<&(dyn ToSql + Sync)> = values.iter().map(|v| v.as_to_sql()).collect();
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

unsafe extern "C" fn write_objects(
    handle: *mut c_void,
    schema: *const FFI_ArrowSchema,
    array: *const FFI_ArrowArray,
) -> i32 {
    if handle.is_null() {
        return -1;
    }
    let conn = &mut *(handle as *mut PostgresConn);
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
    let conn = &mut *(handle as *mut PostgresConn);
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
    let conn = &mut *(handle as *mut PostgresConn);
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
    let conn = &*(handle as *const PostgresConn);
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
