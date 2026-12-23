-- @query fetch_schema
SELECT column_name, data_type, is_nullable
FROM information_schema.columns
WHERE table_schema = ?1 AND table_name = ?2
ORDER BY ordinal_position

-- @query list_tables
SELECT table_schema || '.' || table_name
FROM information_schema.tables
WHERE table_type = 'BASE TABLE'
  AND table_schema NOT IN ('information_schema', 'pg_catalog')
  AND table_name != '__objects__'
ORDER BY table_schema, table_name

-- @query read_objects
SELECT schema_name, 'TABLE' AS object_type, table_name, COALESCE(sql, ''),
       CAST(table_oid AS VARCHAR), CAST(estimated_size AS VARCHAR)
FROM duckdb_tables()
WHERE internal = false AND table_name != '__objects__'
UNION ALL
SELECT schema_name, 'VIEW' AS object_type, view_name, COALESCE(sql, ''),
       CAST(view_oid AS VARCHAR), NULL
FROM duckdb_views()
WHERE internal = false
UNION ALL
SELECT DISTINCT schema_name, 'FUNCTION' AS object_type, function_name, '',
       NULL, NULL
FROM duckdb_functions()
WHERE internal = false
ORDER BY 2, 1, 3

-- @query read_batch
SELECT {{select_list}} FROM {{table}}

-- @query ensure_schema
CREATE SCHEMA IF NOT EXISTS {{schema}}

-- @query ensure_table
CREATE TABLE IF NOT EXISTS {{table}} ({{col_defs}})

-- @query insert_row
INSERT INTO {{table}} ({{columns}}) VALUES ({{placeholders}})
