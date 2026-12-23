-- @query read_columns
SELECT c.name, tp.name, c.is_nullable
FROM sys.columns c
INNER JOIN sys.tables t ON c.object_id = t.object_id
INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
INNER JOIN sys.types tp ON c.user_type_id = tp.user_type_id
WHERE s.name = @P1 AND t.name = @P2
ORDER BY c.column_id

-- @query list_tables
SELECT s.name + '.' + t.name
FROM sys.tables t
INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
WHERE t.is_ms_shipped = 0
ORDER BY s.name, t.name

-- @query read_objects
WITH TableSizes AS (
    SELECT t.object_id AS oid,
           SUM(CASE WHEN i.index_id IN (0, 1) AND a.type = 1 THEN p.rows ELSE 0 END) AS row_count,
           CONVERT(NUMERIC(18,2), SUM(a.total_pages) / 128.0) AS total,
           CONVERT(NUMERIC(18,2), SUM(a.used_pages) / 128.0) AS used
    FROM sys.tables t
    INNER JOIN sys.indexes i ON t.object_id = i.object_id
    INNER JOIN sys.partitions p ON i.object_id = p.object_id AND i.index_id = p.index_id
    INNER JOIN sys.allocation_units a ON p.partition_id = a.container_id
    WHERE t.is_ms_shipped = 0 AND t.name NOT LIKE 'dt%' AND i.object_id > 255
    GROUP BY t.object_id
)
SELECT s.name,
       CASE o.type
           WHEN 'U' THEN 'TABLE'
           WHEN 'V' THEN 'VIEW'
           WHEN 'P' THEN 'PROCEDURE'
           WHEN 'TR' THEN 'TRIGGER'
           ELSE 'FUNCTION'
       END AS object_type,
       o.name,
       CASE WHEN o.type = 'U' THEN
           'CREATE TABLE [' + s.name + '].[' + o.name + '] (' +
           ISNULL(STUFF((
               SELECT ', ' +
                   CAST(
                       '[' + c.name + '] ' +
                       UPPER(tp.name) +
                       CASE
                           WHEN tp.name IN ('varchar', 'char', 'varbinary', 'binary')
                               THEN '(' + CASE WHEN c.max_length = -1 THEN 'MAX' ELSE CAST(c.max_length AS NVARCHAR(10)) END + ')'
                           WHEN tp.name IN ('nvarchar', 'nchar')
                               THEN '(' + CASE WHEN c.max_length = -1 THEN 'MAX' ELSE CAST(c.max_length / 2 AS NVARCHAR(10)) END + ')'
                           WHEN tp.name IN ('decimal', 'numeric')
                               THEN '(' + CAST(c.precision AS NVARCHAR(10)) + ',' + CAST(c.scale AS NVARCHAR(10)) + ')'
                           WHEN tp.name IN ('datetime2', 'datetimeoffset', 'time')
                               THEN '(' + CAST(c.scale AS NVARCHAR(10)) + ')'
                           ELSE ''
                       END +
                       CASE WHEN c.is_identity = 1 THEN ' IDENTITY' ELSE '' END +
                       CASE WHEN c.is_nullable = 1 THEN ' NULL' ELSE ' NOT NULL' END
                   AS NVARCHAR(MAX))
               FROM sys.columns c
               INNER JOIN sys.types tp ON c.user_type_id = tp.user_type_id
               WHERE c.object_id = o.object_id ORDER BY c.column_id FOR XML PATH(''), TYPE).value('.', 'NVARCHAR(MAX)'), 1, 2, ''), '') + ')'
       ELSE ISNULL(m.definition, '')
       END,
       CAST(o.object_id AS NVARCHAR(30)),
       CONVERT(NVARCHAR(30), o.create_date, 121),
       CONVERT(NVARCHAR(30), o.modify_date, 121),
       CAST(ts.row_count AS NVARCHAR(30)),
       CAST(ts.total AS NVARCHAR(30)),
       CAST(ts.used AS NVARCHAR(30))
FROM sys.objects o
INNER JOIN sys.schemas s ON o.schema_id = s.schema_id
LEFT JOIN sys.sql_modules m ON o.object_id = m.object_id
LEFT JOIN TableSizes ts ON ts.oid = o.object_id
WHERE o.is_ms_shipped = 0 AND o.type IN ('U', 'V', 'P', 'FN', 'IF', 'TF', 'TR')
UNION ALL
SELECT s.name,
       'USER_TABLE_TYPE' AS object_type,
       tt.name,
       ISNULL(STUFF((SELECT ', ' + QUOTENAME(c.name) + ' ' + TYPE_NAME(c.user_type_id)
               FROM sys.columns c WHERE c.object_id = tt.type_table_object_id ORDER BY c.column_id FOR XML PATH(''), TYPE).value('.', 'NVARCHAR(MAX)'), 1, 2, ''), ''),
       CAST(tt.type_table_object_id AS NVARCHAR(30)),
       CAST(NULL AS NVARCHAR(30)),
       CAST(NULL AS NVARCHAR(30)),
       CAST(NULL AS NVARCHAR(30)),
       CAST(NULL AS NVARCHAR(30)),
       CAST(NULL AS NVARCHAR(30))
FROM sys.table_types tt
INNER JOIN sys.schemas s ON tt.schema_id = s.schema_id
WHERE tt.is_user_defined = 1
ORDER BY 2, 1, 3

-- @query read_batch
SELECT {{select_list}} FROM {{table}}

-- @query ensure_schema
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = @P1) EXEC('CREATE SCHEMA {{schema}}')

-- @query ensure_table
IF OBJECT_ID(@P1, 'U') IS NULL CREATE TABLE {{table}} ({{col_defs}})

-- @query insert_row
INSERT INTO {{table}} ({{columns}}) VALUES ({{placeholders}})
