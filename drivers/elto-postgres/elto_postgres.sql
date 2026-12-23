-- @query fetch_schema
SELECT column_name, data_type, udt_name, is_nullable
FROM information_schema.columns
WHERE table_schema = $1 AND table_name = $2
ORDER BY ordinal_position

-- @query list_tables
SELECT table_schema || '.' || table_name
FROM information_schema.tables
WHERE table_type = 'BASE TABLE'
  AND table_schema NOT IN ('information_schema', 'pg_catalog')
  AND table_name != '__objects__'
ORDER BY table_schema, table_name

-- @query read_objects
SELECT n.nspname,
       'TABLE'::text,
       c.relname,
       'CREATE TABLE ' || quote_ident(n.nspname) || '.' || quote_ident(c.relname) || ' (' ||
       COALESCE((
           SELECT string_agg(
               quote_ident(a.attname) || ' ' || format_type(a.atttypid, a.atttypmod) ||
               CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END,
               ', ' ORDER BY a.attnum
           )
           FROM pg_attribute a
           WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
       ), '') || ')',
       c.oid::text,
       GREATEST(c.reltuples, 0)::bigint::text,
       ROUND(pg_total_relation_size(c.oid)::numeric / 1048576.0, 2)::text,
       ROUND(pg_relation_size(c.oid)::numeric / 1048576.0, 2)::text
FROM pg_class c
INNER JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p')
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND c.relname != '__objects__'
UNION ALL
SELECT schemaname,
       'VIEW'::text,
       viewname,
       COALESCE(definition, ''),
       NULL::text,
       NULL::text,
       NULL::text,
       NULL::text
FROM pg_views
WHERE schemaname NOT IN ('pg_catalog', 'information_schema')
UNION ALL
SELECT n.nspname,
       CASE p.prokind WHEN 'p' THEN 'PROCEDURE' ELSE 'FUNCTION' END,
       p.proname,
       COALESCE(pg_get_functiondef(p.oid), ''),
       p.oid::text,
       NULL::text,
       NULL::text,
       NULL::text
FROM pg_proc p
INNER JOIN pg_namespace n ON n.oid = p.pronamespace
INNER JOIN pg_language l ON l.oid = p.prolang
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND p.prokind IN ('f', 'p')
  AND l.lanname NOT IN ('c', 'internal')
ORDER BY 2, 1, 3

-- @query read_batch
SELECT {{select_list}} FROM {{table}}

-- @query ensure_schema
CREATE SCHEMA IF NOT EXISTS {{schema}}

-- @query ensure_table
CREATE TABLE IF NOT EXISTS {{table}} ({{col_defs}})

-- @query insert_row
INSERT INTO {{table}} ({{columns}}) VALUES ({{placeholders}})
