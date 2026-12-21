# Databricks notebook source

import re

# ============================================================
# Environment Configuration
# ============================================================

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema_prefix", "")

catalog = dbutils.widgets.get("catalog").strip()
schema_prefix = dbutils.widgets.get("schema_prefix").strip()

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*$")

# Validate environment parameters
for value in (catalog, schema_prefix):
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"Invalid environment identifier: {value!r}"
        )

control_schema = f"{schema_prefix}_control"

print(f"Catalog: {catalog}")
print(f"Environment: {schema_prefix}")

# ============================================================
# Create Environment Schemas
# ============================================================

layers = [
    "control",
    "bronze",
    "silver",
    "gold"
]

for layer in layers:

    schema_name = f"{schema_prefix}_{layer}"

    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS
        `{catalog}`.`{schema_name}`
    """)

    print(f"Schema ready: {catalog}.{schema_name}")

# ============================================================
# Execution Audit Table Definitions
# ============================================================

audit_tables = {

    "PipelineRunAudit": """
        RunID STRING,
        PipelineName STRING,
        TriggerType STRING,
        StartTime TIMESTAMP,
        EndTime TIMESTAMP,
        RunStatus STRING,
        ErrorMessage STRING,
        CreatedDate TIMESTAMP
    """,

    "TableLoadAudit": """
        TableLoadAuditID STRING,
        RunID STRING,
        SourceConfigID INT,
        LayerName STRING,
        AttemptNumber INT,
        LoadType STRING,
        RowsRead BIGINT,
        RowsInserted BIGINT,
        RowsUpdated BIGINT,
        RowsRejected BIGINT,
        StartTime TIMESTAMP,
        EndTime TIMESTAMP,
        LoadStatus STRING,
        WatermarkBefore TIMESTAMP,
        WatermarkAfter TIMESTAMP,
        ErrorMessage STRING,
        CreatedDate TIMESTAMP
    """,

    "DataQualityAudit": """
        DQAuditID STRING,
        RunID STRING,
        ConfigID BIGINT,
        TargetObject STRING,
        CheckName STRING,
        IssueCount BIGINT,
        Status STRING,
        CheckedAt TIMESTAMP
    """,

    "TableDDLLog": """
        DDLLogID STRING,
        RunID STRING,
        ConfigID BIGINT,
        TargetObject STRING,
        DDLAction STRING,
        GeneratedDDL STRING,
        ExecutedAt TIMESTAMP,
        ExecutionStatus STRING,
        ErrorMessage STRING
    """
}

# ============================================================
# Create Execution Audit Tables
# ============================================================

for table_name, columns in audit_tables.items():

    target_table = (
        f"`{catalog}`."
        f"`{control_schema}`."
        f"`{table_name}`"
    )

    ddl = f"""
        CREATE TABLE IF NOT EXISTS {target_table}
        (
            {columns}
        )
        USING DELTA
    """

    spark.sql(ddl)

    print(
        f"Table ready: "
        f"{catalog}.{control_schema}.{table_name}"
    )

print("Environment initialization completed successfully.")

# # COMMAND
# # MAGIC %sql
# # MAGIC Select * from WORKSPACE.DEV_BRONZE.REGION
