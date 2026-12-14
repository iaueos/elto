-- Replace with CREATE PROCEDURE if needed
DECLARE @name NVARCHAR(MAX) = NULL;   -- e.g. 'dbo.TableA,TableB'
DECLARE @OBY  INT = NULL;              -- bitmask: 8=row_count, 4=total, 2=name

WITH ParsedNames AS (
	SELECT NM, CASE WHEN DOTI > 0 THEN SUBSTRING(NM, 1, DOTI-1) ELSE '' END SCH 
	 , CASE WHEN DOTI > 0 AND DOTI <LEN(NM) THEN SUBSTRING(NM, DOTI+1, LEN(NM)-DOTI) 
	    WHEN DOTI > 0 AND DOTI = LEN(NM) THEN ''
	    ELSE NM END TBL
	 , WILD, DOTI
	FROM (
    SELECT 
        value AS NM,
        CHARINDEX('.', value) AS DOTI, 		
		CHARINDEX('%', VALUE) AS wild
    FROM STRING_SPLIT(@name, ',')Q) Q
), O AS (SELECT COALESCE(@OBY, 8) OBY, (SELECT COUNT(1) FROM ParsedNames) n) 
, TableSizes AS (
    SELECT 
        t.object_id AS oid,
        s.name      AS schema_name,
        t.name      AS table_name,
        SUM(p.rows) AS row_count,
        CONVERT(NUMERIC(18,2), SUM(a.total_pages) / 128.0) AS total,
        CONVERT(NUMERIC(18,2), SUM(a.used_pages) / 128.0)  AS used,
        CONVERT(NUMERIC(18,2), (SUM(a.total_pages) - SUM(a.used_pages)) / 128.0) AS unused
    FROM sys.tables t
    JOIN sys.indexes i ON t.object_id = i.object_id
    JOIN sys.partitions p ON i.object_id = p.object_id AND i.index_id = p.index_id
    JOIN sys.allocation_units a ON p.partition_id = a.container_id
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    WHERE t.is_ms_shipped = 0
      AND t.name NOT LIKE 'dt%'
      AND i.object_id > 255
    GROUP BY t.object_id, t.name, s.name
)
SELECT 
    oid, schema_name, table_name, row_count, total, used, unused
FROM TableSizes ts JOIN O ON 1=1
WHERE (
    o.n = 0 
    OR EXISTS (
        SELECT 1
        FROM ParsedNames pn
        WHERE ((pn.DOTI > 0 AND ts.schema_name = PN.SCH) OR (pn.doti = 0))
		  AND (   (ISNULL(pn.TBL,'') ='') 
		       OR (ts.table_name = pn.NM and wild = 0) 
			   or (wild>0 and ts.table_name like pn.TBL) 
			   )  
    )
)
ORDER BY 
    CASE WHEN (O.OBY & 8) > 0 THEN row_count END DESC,
    CASE WHEN (O.OBY & 4) > 0 THEN total END DESC,
    CASE WHEN (O.OBY & 2) > 0 THEN schema_name + '.' + table_name END;
