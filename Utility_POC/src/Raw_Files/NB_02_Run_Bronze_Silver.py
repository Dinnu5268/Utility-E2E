# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
"""Metadata-driven Bronze + Silver FULL-load POC runner for Databricks Free Edition.

Import as a Python notebook. Run Create_POC_Execution_Audits.sql first.

Safety defaults: execute_load=false, allow_full_refresh=false.
Source modes:
  POC_TABLE: reads the existing source Delta table from SourceOptionsJson.CurrentPOCTable.
    This is a deliberate *simulation* of the planned File/SQL/API connections.
  DECLARED: reads configured FILE paths; SQL JDBC and live API connections are
    intentionally blocked until the connector/authentication is implemented.

Only active BRONZE/SILVER rows are considered. A task cannot execute until its
numeric DependencyConfigIDs are satisfied. All writes are restricted to
workspace.poc_bronze and workspace.poc_silver. FULL refresh replaces an existing
target only with allow_full_refresh=true; other load types are rejected.

Silver applies a generic string trim and checks nonempty data, nonnull business
keys and uniqueness. Dataset-specific joins and business rules are a later step.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import re
import uuid


# ============================================================
# Environment Configuration
# ============================================================

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*$")


def configure_environment(
    catalog_value,
    schema_prefix_value,
    source_schema_value
):

    global catalog, schema_prefix, source_schema
    global control_schema, bronze_schema, silver_schema
    global CONTROL, PIPELINE_AUDIT, TABLE_AUDIT
    global DQ_AUDIT, DDL_AUDIT
    global ALLOWED_TARGET_SCHEMAS

    catalog = catalog_value.strip()
    schema_prefix = schema_prefix_value.strip()
    source_schema = source_schema_value.strip()

    # Validate environment identifiers
    for value in (catalog, schema_prefix, source_schema):

        if not IDENTIFIER.fullmatch(value):
            raise ValueError(
                f"Invalid environment identifier: {value!r}"
            )

    # Resolve environment-specific schemas
    control_schema = f"{schema_prefix}_control"
    bronze_schema = f"{schema_prefix}_bronze"
    silver_schema = f"{schema_prefix}_silver"

    # Resolve control and audit tables
    CONTROL = f"{catalog}.{control_schema}.ETLControl"

    PIPELINE_AUDIT = (
        f"{catalog}.{control_schema}.PipelineRunAudit"
    )

    TABLE_AUDIT = (
        f"{catalog}.{control_schema}.TableLoadAudit"
    )

    DQ_AUDIT = (
        f"{catalog}.{control_schema}.DataQualityAudit"
    )

    DDL_AUDIT = (
        f"{catalog}.{control_schema}.TableDDLLog"
    )

    ALLOWED_TARGET_SCHEMAS = {
        bronze_schema.lower(): "BRONZE",
        silver_schema.lower(): "SILVER"
    }

def parse_bool(value: str) -> bool:
    val = str(value).strip().lower()
    if val not in ("true", "false"):
        raise ValueError(f"Expected true or false, received {value!r}")
    return val == "true"


def quoted_table(name: str, layer: str | None = None) -> str:
    parts = name.split(".")
    # Validate the three-part table identifier
    if len(parts) != 3 or not all(
        IDENTIFIER.fullmatch(p) for p in parts
    ):
        raise ValueError(f"Unsafe three-part table name: {name!r}")

    # Validate the environment-specific catalog and schema
    if layer is not None:
        layer = layer.upper()
        expected_schema = f"{schema_prefix}_{layer.lower()}"
        if (
            parts[0].lower() != catalog.lower()
            or ALLOWED_TARGET_SCHEMAS.get(parts[1].lower()) != layer
        ):
            raise ValueError(
                f"{layer} table must be in "
                f"{catalog}.{expected_schema}: {name}"
            )
    return ".".join(f"`{part}`" for part in parts)

def dependency_ids(row: dict) -> set[int]:
    raw = row.get("DependencyConfigIDs") or ""
    return {int(part.strip()) for part in raw.split(",") if part.strip()}


def sort_tasks(rows: list[dict]) -> list[dict]:
    """Dependency-aware order, using LoadSequence only to break ties."""
    task_by_id = {int(r["ConfigID"]): r for r in rows}
    if len(task_by_id) != len(rows):
        raise ValueError("Duplicate ConfigID detected in ETLControl")
    remaining = dict(task_by_id)
    completed: set[int] = set()
    ordered = []
    while remaining:
        ready = [r for r in remaining.values() if dependency_ids(r) <= completed]
        if not ready:
            missing = {
                str(r["ConfigKey"]): sorted(dependency_ids(r) - completed)
                for r in remaining.values()
            }
            raise ValueError(f"Unmet/inactive/circular dependencies: {missing}")
        ready.sort(key=lambda r: (
            0 if r["TargetLayer"] == "BRONZE" else 1,
            int(r.get("LoadSequence") or 0),
            int(r["ConfigID"]),
        ))
        current = ready[0]
        cid = int(current["ConfigID"])
        ordered.append(current)
        completed.add(cid)
        del remaining[cid]
    return ordered


def now_utc():
    return datetime.now(timezone.utc)


def append_audit(spark, table: str, data: dict, schema):
    """Use a declared StructType so empty/error fields retain correct types."""
    spark.createDataFrame([tuple(data.get(f.name) for f in schema.fields)], schema=schema) \
        .write.format("delta").mode("append").saveAsTable(table)


def audit_schemas():
    from pyspark.sql.types import (
        StructType, StructField, StringType, TimestampType, IntegerType, LongType,
    )

    def make(fields):
        types = {"str": StringType(), "time": TimestampType(), "int": IntegerType(), "long": LongType()}
        return StructType([StructField(name, types[kind], True) for name, kind in fields])

    return {
        # Existing shared audit schema (SourceConfigID is INT here).
        # A future migration should align it to ETLControl.ConfigID BIGINT.
        "table": make([
            ("TableLoadAuditID", "str"), ("RunID", "str"),
            ("SourceConfigID", "int"), ("LayerName", "str"),
            ("AttemptNumber", "int"), ("LoadType", "str"),
            ("RowsRead", "long"), ("RowsInserted", "long"),
            ("RowsUpdated", "long"), ("RowsRejected", "long"),
            ("StartTime", "time"), ("EndTime", "time"),
            ("LoadStatus", "str"),
            ("WatermarkBefore", "time"), ("WatermarkAfter", "time"),
            ("ErrorMessage", "str"), ("CreatedDate", "time"),
        ]),
        "dq": make([
            ("DQAuditID", "str"), ("RunID", "str"), ("ConfigID", "long"),
            ("TargetObject", "str"), ("CheckName", "str"),
            ("IssueCount", "long"), ("Status", "str"), ("CheckedAt", "time"),
        ]),
        "ddl": make([
            ("DDLLogID", "str"), ("RunID", "str"), ("ConfigID", "long"),
            ("TargetObject", "str"), ("DDLAction", "str"), ("GeneratedDDL", "str"),
            ("ExecutedAt", "time"), ("ExecutionStatus", "str"), ("ErrorMessage", "str"),
        ]),
    }


def read_bronze_source(spark, row: dict, source_mode: str):
    options = json.loads(row.get("SourceOptionsJson") or "{}")
    source_type = (row.get("SourceType") or "").upper()

    if source_mode == "POC_TABLE":
        source = options.get("CurrentPOCTable", "").strip()
        if not source:
            raise ValueError(
                f"Missing CurrentPOCTable for {row['ConfigKey']}"
            )
        # Validate the table identifier
        validated_source = quoted_table(source)
        source_catalog, source_schema_name, source_table = source.split(".")

        # Restrict reads to the configured source environment
        if (
            source_catalog.lower() != catalog.lower()
            or source_schema_name.lower() != source_schema.lower()
        ):
            raise ValueError(
                f"Source table must be in "
                f"{catalog}.{source_schema}: {source}"
            )
        return spark.table(validated_source), source

    if source_type == "FILE":
        fmt = str(options.get("FileFormat", "")).lower()
        if fmt not in {"csv", "json", "parquet"}:
            raise ValueError(f"Unsupported FileFormat {fmt!r}")
        landing = str(options.get("LandingPath") or "").rstrip("/")
        pattern = str(options.get("FilePattern") or "")
        if not landing.startswith("/Volumes/") or not pattern or "/" in pattern or ".." in pattern:
            raise ValueError("FILE ingestion requires a configured Volume folder and safe filename pattern")
        path = f"{landing}/{pattern}"
        reader = spark.read.format(fmt)
        if fmt == "csv":
            reader = (reader.option("header", str(options.get("HasHeader", "N")).upper() == "Y")
                      .option("delimiter", options.get("Delimiter") or ",")
                      .option("inferSchema", "true")
                      .option("mode", "FAILFAST"))
        elif fmt == "json":
            reader = reader.option("mode", "FAILFAST")
        return reader.load(path), path

    raise NotImplementedError(
        f"{source_type} live connector isn't configured. Use POC_TABLE mode "
        "for the synthetic Delta sources, or add a real connector before activation."
    )


def read_task_source(spark, row: dict, source_mode: str):
    if row["TargetLayer"] == "BRONZE":
        return read_bronze_source(spark, row, source_mode)
    source = row["SourceObject"]
    return spark.table(quoted_table(source, "BRONZE")), source


def prepare_silver(spark, df):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    # Remove Bronze-only tracking columns; keep source business data intact.
    metadata_cols = [c for c in ("_ETLBatchID", "_ETLLoadedAt", "_ETLSourceMode") if c in df.columns]
    if metadata_cols:
        df = df.drop(*metadata_cols)
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, F.trim(F.col(f"`{field.name.replace('`','``')}`")))
    return df


def validate_business_keys(spark, df, row: dict, run_id: str, schemas):
    from pyspark.sql import functions as F

    keys = [x.strip() for x in (row.get("BusinessKeyColumns") or "").split(",") if x.strip()]
    missing = [key for key in keys if key not in df.columns]
    if missing:
        raise ValueError(f"Missing business key columns in {row['TargetObject']}: {missing}")

    checks = []
    count = df.count()
    checks.append(("NonEmptyData", 0 if count else 1))
    if keys:
        key_columns = [F.col(f"`{k.replace('`','``')}`") for k in keys]
        null_cond = key_columns[0].isNull()
        for column in key_columns[1:]:
            null_cond = null_cond | column.isNull()
        checks.append(("NullBusinessKeyRows", df.filter(null_cond).count()))
        checks.append(("DuplicateBusinessKeyGroups", (
            df.groupBy(*key_columns).count().filter(F.col("count") > 1).count()
        )))

    for check_name, issue_count in checks:
        append_audit(spark, DQ_AUDIT, {
            "DQAuditID": str(uuid.uuid4()), "RunID": run_id,
            "ConfigID": int(row["ConfigID"]), "TargetObject": row["TargetObject"],
            "CheckName": check_name, "IssueCount": int(issue_count),
            "Status": "PASS" if not issue_count else "FAIL", "CheckedAt": now_utc(),
        }, schemas["dq"])
    failures = [(name, issues) for name, issues in checks if issues]
    if failures:
        raise ValueError(f"Data quality checks failed for {row['ConfigKey']}: {failures}")
    return count


def create_table_ddl(target: str, df) -> str:
    cols = ",\n    ".join(
        f"`{f.name.replace('`', '``')}` {f.dataType.simpleString()}"
        for f in df.schema.fields
    )
    return f"CREATE TABLE IF NOT EXISTS {quoted_table(target)} (\n    {cols}\n) USING DELTA"


def write_target(spark, df, row: dict, run_id: str, allow_full_refresh: bool, schemas):
    target = row["TargetObject"]
    quoted_target = quoted_table(target, row["TargetLayer"])
    if row["LoadType"].upper() != "FULL":
        raise NotImplementedError("INCREMENTAL processing is reserved for a later milestone")

    catalog, schema_name, _ = target.split(".")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema_name}`")
    if spark.catalog.tableExists(target):
        if not allow_full_refresh:
            raise RuntimeError(
                f"{target} already exists. Set allow_full_refresh=true explicitly "
                "to replace its contents on a FULL reload."
            )
        (df.write.format("delta")
           .mode("overwrite")
           .option("overwriteSchema", "true")
           .saveAsTable(target))
        return "OVERWRITE"

    ddl = create_table_ddl(target, df)
    try:
        spark.sql(ddl)
        status, err = "SUCCESS", None
    except Exception as exc:
        status, err = "FAILED", str(exc)[:1500]
        raise
    finally:
        append_audit(spark, DDL_AUDIT, {
            "DDLLogID": str(uuid.uuid4()), "RunID": run_id,
            "ConfigID": int(row["ConfigID"]), "TargetObject": target,
            "DDLAction": "CREATE", "GeneratedDDL": ddl,
            "ExecutedAt": now_utc(), "ExecutionStatus": status,
            "ErrorMessage": err,
        }, schemas["ddl"])
    df.write.format("delta").mode("append").saveAsTable(target)
    return "CREATE"


def pipeline_update(spark, run_id, status, succeeded, failed, error=None):
    # UUID and enumerated status are controlled; escape the diagnostic message.
    text = "NULL" if not error else "'" + str(error)[:3000].replace("'", "''") + "'"
    spark.sql(f"""
        UPDATE {quoted_table(PIPELINE_AUDIT)}
        SET EndTime = current_timestamp(), RunStatus = '{status}', ErrorMessage = {text}
        WHERE RunID = '{run_id}'
    """)


def run_pipeline(spark, *, execute_load=False, source_mode="POC_TABLE", allow_full_refresh=False):
    from pyspark.sql import functions as F

    source_mode = source_mode.upper().strip()
    if source_mode not in {"POC_TABLE", "DECLARED"}:
        raise ValueError("source_mode must be POC_TABLE or DECLARED")
    # Fail early on audit schema differences. CREATE TABLE IF NOT EXISTS does
    # not migrate an audit table that was created by a previous POC script.
    required_audit_columns = {
        PIPELINE_AUDIT: {"RunID", "PipelineName", "TriggerType", "StartTime", "EndTime", "RunStatus", "ErrorMessage", "CreatedDate"},
        TABLE_AUDIT: {f.name for f in audit_schemas()["table"].fields},
        DQ_AUDIT: {f.name for f in audit_schemas()["dq"].fields},
        DDL_AUDIT: {f.name for f in audit_schemas()["ddl"].fields},
    }
    for table_name, required in required_audit_columns.items():
        current = set(spark.table(table_name).columns)
        missing = required - current
        if missing:
            raise RuntimeError(f"{table_name} is missing required columns: {sorted(missing)}")
    ordered = sort_tasks([
        r.asDict(recursive=True) for r in spark.table(CONTROL)
        .filter(F.col("IsActive") & F.col("TargetLayer").isin("BRONZE", "SILVER"))
        .collect()
    ])

    print(f"Active Bronze/Silver tasks: {len(ordered)} | source_mode={source_mode}")
    for task in ordered:
        quoted_table(task["TargetObject"], task["TargetLayer"])
        print(f"  ConfigID={task['ConfigID']} {task['ConfigKey']} -> {task['TargetObject']}")

    if not execute_load:
        print("PLAN ONLY: no source data read, no Delta targets or audits modified.")
        return ordered
    if not ordered:
        raise RuntimeError("No active Bronze/Silver tasks. Activate a validated producer and consumer first.")

    # Fail the *entire plan* before any writes if its permissions or FULL-only
    # refresh controls are not satisfied. This avoids a half-loaded chain.
    for task in ordered:
        if (task.get("LoadType") or "").upper() != "FULL":
            raise NotImplementedError(
                f"{task['ConfigKey']}: INCREMENTAL loads are not enabled in this POC runner"
            )
        if spark.catalog.tableExists(task["TargetObject"]) and not allow_full_refresh:
            raise RuntimeError(
                f"Existing target {task['TargetObject']} requires explicit "
                "allow_full_refresh=true for a FULL reload"
            )
        if (source_mode == "DECLARED" and task["TargetLayer"] == "BRONZE"
                and task["SourceType"].upper() != "FILE"):
            raise NotImplementedError(
                f"{task['ConfigKey']}: {task['SourceType']} live connector is not ready"
            )

    run_id = str(uuid.uuid4())
    spark.sql(f"""
        INSERT INTO {quoted_table(PIPELINE_AUDIT)}
        (RunID, PipelineName, TriggerType, StartTime, RunStatus, CreatedDate)
        VALUES ('{run_id}', 'POC_BRONZE_SILVER', 'NOTEBOOK_{source_mode}',
                current_timestamp(), 'RUNNING', current_timestamp())
    """)

    schemas = audit_schemas()
    success, failures = 0, 0
    try:
        for task in ordered:
            started = now_utc()
            input_count, output_count = None, None
            source_ref, actual_mode = task["SourceObject"], (
                source_mode if task["TargetLayer"] == "BRONZE" else "BRONZE_DELTA"
            )
            try:
                df, source_ref = read_task_source(spark, task, source_mode)
                if task["TargetLayer"] == "BRONZE":
                    input_count = df.count()
                    if input_count == 0:
                        raise ValueError(f"Refusing empty source for {task['ConfigKey']}")
                    df = (df.withColumn("_ETLBatchID", F.lit(run_id))
                            .withColumn("_ETLLoadedAt", F.current_timestamp())
                            .withColumn("_ETLSourceMode", F.lit(source_mode)))
                else:
                    df = prepare_silver(spark, df)
                    input_count = validate_business_keys(spark, df, task, run_id, schemas)

                action = write_target(
                    spark, df, task, run_id, allow_full_refresh=allow_full_refresh, schemas=schemas
                )
                output_count = spark.table(task["TargetObject"]).count()
                if output_count != input_count:
                    raise RuntimeError(
                        f"Row count mismatch for {task['ConfigKey']}: {input_count} -> {output_count}"
                    )
                status, error = "SUCCESS", None
                print(f"PASS {task['ConfigKey']} | {action} | rows={output_count}")
                success += 1
            except Exception as exc:
                status, error = "FAILED", str(exc)[:3000]
                failures += 1
            config_id = int(task["ConfigID"])
            if not -(2**31) <= config_id < 2**31:
                raise OverflowError(
                    "TableLoadAudit.SourceConfigID is INT; migrate it to BIGINT "
                    f"before logging ConfigID {config_id}"
                )
            append_audit(spark, TABLE_AUDIT, {
                "TableLoadAuditID": str(uuid.uuid4()), "RunID": run_id,
                "SourceConfigID": config_id, "LayerName": task["TargetLayer"],
                "AttemptNumber": 1, "LoadType": task["LoadType"],
                "RowsRead": input_count,
                "RowsInserted": output_count if status == "SUCCESS" else 0,
                "RowsUpdated": 0, "RowsRejected": 0,
                "StartTime": started, "EndTime": now_utc(),
                "LoadStatus": status, "ErrorMessage": error,
                "CreatedDate": started,
            }, schemas["table"])
            if status == "FAILED":
                raise RuntimeError(f"{task['ConfigKey']}: {error}")
    except Exception as exc:
        pipeline_update(spark, run_id, "FAILED", success, failures, exc)
        raise
    else:
        pipeline_update(spark, run_id, "SUCCESS", success, failures)
        print(f"Pipeline SUCCESS | RunID={run_id} | tasks={success}")
    return run_id


def notebook_parameters():
    if "dbutils" in globals():
        dbutils.widgets.dropdown("execute_load", "false", ["false", "true"], "Execute target writes")
        dbutils.widgets.dropdown("source_mode", "POC_TABLE", ["POC_TABLE", "DECLARED"], "Actual source reader")
        dbutils.widgets.dropdown("allow_full_refresh", "false", ["false", "true"], "Replace existing targets")
        return (
            parse_bool(dbutils.widgets.get("execute_load")),
            dbutils.widgets.get("source_mode"),
            parse_bool(dbutils.widgets.get("allow_full_refresh")),
        )
    return False, "POC_TABLE", False


if __name__ == "__main__":

    # Environment parameters
    dbutils.widgets.text("catalog", "")
    dbutils.widgets.text("schema_prefix", "")
    dbutils.widgets.text("source_schema", "")

    # Initialize environment
    configure_environment(
        dbutils.widgets.get("catalog"),
        dbutils.widgets.get("schema_prefix"),
        dbutils.widgets.get("source_schema")
    )

    # Retrieve execution parameters
    execute_load, source_mode, allow_full_refresh = (
        notebook_parameters()
    )

    print(
        f"Environment: {schema_prefix} | "
        f"Catalog: {catalog}"
    )

    print(
        f"Resolved parameters: "
        f"execute_load={execute_load}, "
        f"source_mode={source_mode}, "
        f"allow_full_refresh={allow_full_refresh}"
    )

    if "spark" not in globals():
        raise RuntimeError(
            "This notebook must run on a Databricks Spark session"
        )

    run_pipeline(
        spark,
        execute_load=execute_load,
        source_mode=source_mode,
        allow_full_refresh=allow_full_refresh
    )


