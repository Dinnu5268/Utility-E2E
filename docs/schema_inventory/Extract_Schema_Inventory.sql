-- ============================================================
-- Utility POC - Physical Schema Inventory
-- Purpose: Extract column-level metadata for documentation
-- Read-only operation
-- ============================================================

SELECT
     C.table_catalog AS CatalogName
    ,C.table_schema AS SchemaName

    ,CASE
        WHEN C.table_schema = 'poc_source' THEN 'SOURCE'
        WHEN C.table_schema = 'dev_control' THEN 'CONTROL'
        WHEN C.table_schema = 'dev_bronze' THEN 'BRONZE'
        WHEN C.table_schema = 'dev_silver' THEN 'SILVER'
        WHEN C.table_schema = 'dev_gold' THEN 'GOLD'
        ELSE 'OTHER'
     END AS LayerName

    ,C.table_name AS TableName
    ,T.table_type AS TableType
    ,C.ordinal_position AS ColumnPosition
    ,C.column_name AS ColumnName
    ,C.data_type AS DataType
    ,C.full_data_type AS FullDataType
    ,C.is_nullable AS IsNullable
    ,C.comment AS ColumnDescription

FROM workspace.information_schema.columns C

INNER JOIN workspace.information_schema.tables T
    ON  C.table_catalog = T.table_catalog
    AND C.table_schema = T.table_schema
    AND C.table_name = T.table_name

WHERE C.table_schema IN
(
     'poc_source'
    ,'dev_control'
    ,'dev_bronze'
    ,'dev_silver'
    ,'dev_gold'
)

ORDER BY
     C.table_schema
    ,C.table_name
    ,C.ordinal_position;