-- @query fetch_schema
PRAGMA table_info({{table}})

-- @query list_tables
SELECT name FROM sqlite_master
WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name != '__objects__'
ORDER BY name

-- @query read_objects
SELECT rowid, UPPER(type), name, COALESCE(sql, '')
FROM sqlite_master
WHERE type IN ('table', 'view', 'trigger')
  AND name NOT LIKE 'sqlite_%'
  AND name != '__objects__'
ORDER BY type, name

-- @query count_table_rows
SELECT COUNT(*) FROM {{table}}

-- @query table_page_stats
SELECT SUM(pgsize), SUM(pgsize - unused) FROM dbstat WHERE name = ?1

-- @query read_batch
SELECT {{select_list}} FROM {{table}}

-- @query ensure_table
CREATE TABLE IF NOT EXISTS {{table}} ({{col_defs}})

-- @query insert_row
INSERT INTO {{table}} ({{columns}}) VALUES ({{placeholders}})
