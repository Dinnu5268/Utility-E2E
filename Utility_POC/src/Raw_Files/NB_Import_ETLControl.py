# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "openpyxl",
# ]
# ///
"""Import the Utility POC Excel metadata workbook into one Delta ETLControl table.

The four configuration sheets are File, SQL, API and EDW (header row 5).
Each File/SQL/API row expands to Bronze and Silver tasks.
Each EDW row expands to one Gold DIM/FACT task.
ConfigID is a Delta-generated BIGINT identity; nobody enters it in Excel.
Reimporting the same layer/target updates its stable configuration record.
DependencyConfigIDs are resolved from table lineage after identities are assigned.

Safe default: publish=false (validation-only). No source data is loaded here.

Databricks usage:
  Set catalog, schema_prefix, source_schema and config_base_path from the job.
  Supply the corresponding control/audit table parameters.
  Place one workbook in the environment's incoming folder.
  Run with publish=false to validate, or publish=true to publish and archive.
  Install openpyxl through the notebook/serverless environment.

Local validation (no Spark writes):
  python NB_Import_ETLControl.py --excel template.xlsx --catalog workspace --schema-prefix dev --source-schema poc_source

Note: Notebook registration/configuration is not an ETL execution engine.
Bronze, Silver and Gold runners will consume active ETLControl rows later.
"""

from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import uuid


SHEETS = ("File", "SQL", "API", "EDW")
SOURCE_SHEETS = ("File", "SQL", "API")
HEADER_ROW = 5
VALID_LAYERS = {"BRONZE", "SILVER", "GOLD"}
VALID_LOAD_TYPES = {"FULL", "INCREMENTAL"}
FULL_TABLE_NAME = re.compile(r"^[A-Za-z_][\w]*\.[A-Za-z_][\w]*\.[A-Za-z_][\w]*$")

COMMON_SOURCE_FIELDS = (
    "Domain", "SourceSystemName", "DatasetName",
    "BronzeTargetTable", "SilverTargetTable", "BronzeNotebookRef",
    "SilverNotebookRef", "LoadType", "BusinessKeyColumns", "LoadSequence",
    "IsActive",
)

SHEET_REQUIRED_FIELDS = {
    "File": ("FileFormat", "LandingPath", "FilePattern", "HasHeader", "SchemaMode"),
    "SQL": ("ConnectionRef", "SourceSchema", "SourceTable", "ReadMode"),
    "API": ("BaseURLRef", "EndpointOrQueryRef", "HTTPMethod", "PaginationMode"),
    "EDW": (
        "Domain", "SourceSystemName", "ObjectType", "TargetObjectName",
        "GoldTargetTable", "SourceObjects", "BusinessKeyColumns", "SCDType",
        "LoadType", "TransformNotebookRef", "LoadSequence", "IsActive",
    ),
}

CONTROL_COLUMNS = [
    "ConfigKey", "DomainName", "SourceSystemName", "SourceType", "ProcessingStage",
    "TargetLayer", "ObjectType", "SourceObject", "TargetObject", "LoadType",
    "BusinessKeyColumns", "WatermarkColumn", "DependencyTargetObjects", "NotebookRef",
    "SourceOptionsJson", "LoadSequence", "IsActive", "MetadataHash",
]


def config_key(layer: str, source_system: str, dataset_name: str) -> str:
    """Stable logical key; locations and load types may change without changing ID."""
    return f"{layer.upper()}|{source_system.strip().upper()}|{dataset_name.strip().upper()}"


class ConfigValidationError(ValueError):
    """Workbook metadata is invalid and must not be published."""


def value_text(value) -> str:
    return "" if value is None else str(value).strip()


def tokens(value) -> list[str]:
    return [part.strip() for part in value_text(value).split(",") if part.strip()]


def environment_settings(catalog: str, schema_prefix: str, source_schema: str) -> dict:
    """Resolve the current bundle target; reject missing or unsafe identifiers."""
    catalog = value_text(catalog)
    schema_prefix = value_text(schema_prefix).lower()
    source_schema = value_text(source_schema)

    for name, value in (("catalog", catalog), ("schema_prefix", schema_prefix),
                        ("source_schema", source_schema)):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", value):
            raise ConfigValidationError(f"Invalid or missing {name}: {value!r}")

    # This bundle is for isolated DEV/TEST/PROD simulations, not the original POC.
    if schema_prefix not in {"dev", "test", "prod"}:
        raise ConfigValidationError("schema_prefix must be dev, test or prod")

    schemas = {
        "SOURCE": source_schema,
        "CONTROL": f"{schema_prefix}_control",
        "BRONZE": f"{schema_prefix}_bronze",
        "SILVER": f"{schema_prefix}_silver",
        "GOLD": f"{schema_prefix}_gold",
    }
    if len({v.lower() for v in schemas.values()}) != len(schemas):
        raise ConfigValidationError("Source and managed schemas must be distinct")

    control = f"{catalog}.{schemas['CONTROL']}"
    return {
        "catalog": catalog,
        "schema_prefix": schema_prefix,
        "schemas": schemas,
        "control_table": f"{control}.ETLControl",
        "audit_table": f"{control}.ConfigUploadAudit",
        "change_audit_table": f"{control}.ConfigChangeAudit",
        "config_base_path": f"/Volumes/{catalog}/{source_schema}/landing/config/{schema_prefix}",
    }


def resolve_table_reference(value, env: dict, *, allowed_layers: set[str],
                            context: str) -> str:
    """Resolve only known workbook namespaces, never blindly replace strings."""
    text = value_text(value)
    if not text:
        return ""
    if not FULL_TABLE_NAME.fullmatch(text):
        raise ConfigValidationError(f"{context}: invalid table reference {text!r}")

    input_catalog, input_schema, table_name = text.split(".")
    canonical = {
        "poc_source": "SOURCE", "poc_bronze": "BRONZE",
        "poc_silver": "SILVER", "poc_gold": "GOLD",
    }

    layer = None
    if input_catalog.lower() == "workspace":
        layer = canonical.get(input_schema.lower())
    if layer is None and input_catalog.lower() == env["catalog"].lower():
        layer = next((key for key, schema in env["schemas"].items()
                      if schema.lower() == input_schema.lower()), None)

    if layer not in allowed_layers:
        raise ConfigValidationError(
            f"{context}: table {text!r} is outside the allowed "
            f"{', '.join(sorted(allowed_layers))} namespaces for "
            f"{env['schema_prefix']}"
        )
    return f"{env['catalog']}.{env['schemas'][layer]}.{table_name}"


def resolve_workbook_environment(sheet_rows: dict[str, list[dict]],
                                 env: dict) -> dict[str, list[dict]]:
    """Create resolved copies of workbook rows before validation and hashing."""
    resolved = {}
    managed = {"BRONZE", "SILVER", "GOLD"}
    for sheet_name, rows in sheet_rows.items():
        resolved[sheet_name] = []
        for original in rows:
            row = dict(original)

            def map_field(field, allowed_layers, *, multiple=False, calendar=False):
                context = f"{sheet_name} row {row['__line']} {field}"
                if multiple:
                    values = tokens(row.get(field))
                    row[field] = ",".join(
                        "calendar_generator" if calendar and item.lower() == "calendar_generator"
                        else resolve_table_reference(item, env, allowed_layers=allowed_layers,
                                                     context=context)
                        for item in values
                    )
                else:
                    row[field] = resolve_table_reference(
                        row.get(field), env, allowed_layers=allowed_layers, context=context
                    )

            if sheet_name in SOURCE_SHEETS:
                map_field("BronzeTargetTable", {"BRONZE"})
                map_field("SilverTargetTable", {"SILVER"})
                map_field("CurrentPOCTable", {"SOURCE"})
                map_field("LookupSourceObjects", {"BRONZE", "SILVER"}, multiple=True)
            elif sheet_name == "EDW":
                map_field("GoldTargetTable", {"GOLD"})
                map_field("SourceObjects", managed, multiple=True, calendar=True)
            resolved[sheet_name].append(row)
    return resolved


def validate_environment_destination(env: dict, **destinations):
    """Check explicit job parameters against the selected environment."""
    for key, supplied in destinations.items():
        expected = env[key]
        actual = value_text(supplied)
        if key == "config_base_path":
            matches = actual.rstrip("/") == expected
        else:
            matches = actual.lower() == expected.lower()
        if not matches:
            raise ConfigValidationError(
                f"{key} must be {expected!r} for {env['schema_prefix']}, "
                f"received {supplied!r}"
            )


def required(row: dict, keys: tuple[str, ...], context: str, errors: list[str]):
    for key in keys:
        if not value_text(row.get(key)):
            errors.append(f"{context}: missing {key}")


def positive_int(value, context: str, errors: list[str]) -> int:
    try:
        if isinstance(value, bool):
            raise ValueError("boolean not allowed")
        if isinstance(value, str) and not re.fullmatch(r"[1-9][0-9]*", value.strip()):
            raise ValueError("not a positive integer")
        if isinstance(value, float) and not value.is_integer():
            raise ValueError("fractional number not allowed")
        parsed = int(value)
        if parsed <= 0:
            raise ValueError("not a positive integer")
        return parsed
    except (ValueError, TypeError):
        errors.append(f"{context}: expected a positive integer, got {value!r}")
        return 0


def boolean_flag(value, context: str, errors: list[str]) -> bool:
    text = value_text(value).upper()
    if text not in {"Y", "N"}:
        errors.append(f"{context}: IsActive must be Y or N (received {value!r})")
    return text == "Y"


def load_excel_rows(path: str) -> dict[str, list[dict]]:
    try:
        from openpyxl import load_workbook
    except ImportError as exc:
        raise RuntimeError("Missing openpyxl. Install it on the Databricks notebook compute before running.") from exc

    workbook = load_workbook(path, read_only=True, data_only=True)
    missing = set(SHEETS).difference(workbook.sheetnames)
    if missing:
        raise ConfigValidationError(f"Workbook is missing sheets: {', '.join(sorted(missing))}")

    rows_by_sheet = {}
    for sheet_name in SHEETS:
        sheet = workbook[sheet_name]
        headers = [value_text(c.value) for c in sheet[HEADER_ROW]]
        if not headers or not headers[0]:
            raise ConfigValidationError(f"{sheet_name}: expected column headers on row {HEADER_ROW}")
        if len(set(headers)) != len(headers):
            raise ConfigValidationError(f"{sheet_name}: duplicate column names")
        rows = []
        for index, values in enumerate(
            sheet.iter_rows(min_row=HEADER_ROW + 1, values_only=True), start=HEADER_ROW + 1
        ):
            values = list(values)[: len(headers)]
            if not any(value_text(v) for v in values):
                continue
            item = dict(zip(headers, values + [None] * (len(headers) - len(values))))
            item["__line"] = index
            rows.append(item)
        rows_by_sheet[sheet_name] = rows
    workbook.close()
    return rows_by_sheet


def add_record(
    row, *, stage, layer, object_type, source_type,
    source_object, target_object, notebook_ref, dependency_keys, dependency_targets,
    source_options, watermark_column="", source_system=None,
):
    logical_name=value_text(row["TargetObjectName"] if layer=="GOLD" else row["DatasetName"])
    owning_system=source_system or value_text(row["SourceSystemName"])
    result = {
        "ConfigKey": config_key(layer,owning_system,logical_name),
        "DomainName": value_text(row["Domain"]),
        "SourceSystemName": source_system or value_text(row["SourceSystemName"]),
        "SourceType": source_type,
        "ProcessingStage": stage,
        "TargetLayer": layer,
        "ObjectType": object_type,
        "SourceObject": source_object,
        "TargetObject": target_object,
        "LoadType": value_text(row["LoadType"]).upper(),
        "BusinessKeyColumns": value_text(row["BusinessKeyColumns"]),
        "WatermarkColumn": watermark_column,
        "DependencyTargetObjects": ",".join(dict.fromkeys(dependency_targets)),
        "NotebookRef": notebook_ref,
        "SourceOptionsJson": json.dumps(source_options, sort_keys=True, ensure_ascii=False),
        "LoadSequence": int(row["LoadSequence"]),
        "IsActive": value_text(row["IsActive"]).upper() == "Y",
    }
    payload = json.dumps(result, sort_keys=True, ensure_ascii=False)
    result["MetadataHash"] = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    result["DependencyConfigKeys"] = ",".join(dict.fromkeys(dependency_keys))
    return result


def validate_and_expand(sheet_rows: dict[str, list[dict]]) -> list[dict]:
    """Return validated, normalized task rows; never publish partial results."""
    errors: list[str] = []
    source_spec: dict[str, tuple[str, dict]] = {}
    gold_spec: dict[str, dict] = {}
    seen_targets: set[str] = set()

    for sheet_name in SHEETS:
        for row in sheet_rows[sheet_name]:
            context = f"{sheet_name} row {row['__line']}"
            required_fields = (
                COMMON_SOURCE_FIELDS + SHEET_REQUIRED_FIELDS[sheet_name]
                if sheet_name in SOURCE_SHEETS else SHEET_REQUIRED_FIELDS[sheet_name]
            )
            required(row, required_fields, context, errors)
            target_field = "BronzeTargetTable" if sheet_name in SOURCE_SHEETS else "GoldTargetTable"
            config_ref = value_text(row.get(target_field)).lower()
            if not config_ref:
                continue
            if config_ref in seen_targets:
                errors.append(f"{context}: duplicate target {config_ref} in the workbook")
            seen_targets.add(config_ref)

            if value_text(row.get("LoadType")).upper() not in VALID_LOAD_TYPES:
                errors.append(f"{context}: LoadType must be FULL or INCREMENTAL")
            boolean_flag(row.get("IsActive"), context, errors)
            row["LoadSequence"] = positive_int(row.get("LoadSequence"), f"{context} LoadSequence", errors)

            if sheet_name in SOURCE_SHEETS:
                for key in ("BronzeTargetTable", "SilverTargetTable"):
                    if not FULL_TABLE_NAME.fullmatch(value_text(row.get(key))):
                        errors.append(f"{context}: {key} must be a catalog.schema.table identifier")
                if sheet_name == "File":
                    if value_text(row.get("FileFormat")).upper() not in {"CSV", "JSON", "PARQUET"}:
                        errors.append(f"{context}: unsupported FileFormat")
                    if value_text(row.get("HasHeader")).upper() not in {"Y", "N"}:
                        errors.append(f"{context}: HasHeader must be Y or N")
                elif sheet_name == "SQL":
                    if value_text(row.get("ReadMode")).upper() not in {"TABLE", "QUERY_REF"}:
                        errors.append(f"{context}: ReadMode must be TABLE or QUERY_REF")
                    if value_text(row.get("LoadType")).upper() == "INCREMENTAL" and not value_text(row.get("WatermarkColumn")):
                        errors.append(f"{context}: incremental SQL source needs WatermarkColumn")
                elif sheet_name == "API":
                    if value_text(row.get("HTTPMethod")).upper() not in {"GET", "POST"}:
                        errors.append(f"{context}: HTTPMethod must be GET or POST")
                    if value_text(row.get("PaginationMode")).upper() not in {"NONE", "PAGE", "OFFSET", "CURSOR"}:
                        errors.append(f"{context}: unsupported PaginationMode")
                    if value_text(row.get("LoadType")).upper() == "INCREMENTAL" and not value_text(row.get("WatermarkParam")):
                        errors.append(f"{context}: incremental API source needs WatermarkParam")
                source_spec[config_ref] = (sheet_name, row)
            else:
                if value_text(row.get("SourceSystemName")).upper() != "EDW":
                    errors.append(f"{context}: EDW SourceSystemName must be EDW")
                if value_text(row.get("ObjectType")).upper() not in {"DIM", "FACT"}:
                    errors.append(f"{context}: ObjectType must be DIM or FACT")
                if value_text(row.get("SCDType")) not in {"0", "1", "2"}:
                    errors.append(f"{context}: SCDType must be 0, 1 or 2")
                if value_text(row.get("ObjectType")).upper() == "FACT" and value_text(row.get("SCDType")) != "0":
                    errors.append(f"{context}: FACT uses SCDType 0 (not applicable)")
                if not FULL_TABLE_NAME.fullmatch(value_text(row.get("GoldTargetTable"))):
                    errors.append(f"{context}: GoldTargetTable must be catalog.schema.table")
                if value_text(row.get("LoadType")).upper() == "INCREMENTAL" and not value_text(row.get("WatermarkColumn")):
                    errors.append(f"{context}: incremental EDW task needs WatermarkColumn")
                gold_spec[config_ref] = row

    if errors:
        raise ConfigValidationError("\n".join(errors[:100]))

    # Map declared output tables to the tasks that produce them. Dependency IDs
    # are generated from lineage, never supplied in the Excel workbook.
    task_by_target: dict[str, str] = {}
    target_names: dict[str, str] = {}
    for config_ref, (_, row) in source_spec.items():
        for target_field, suffix in (("BronzeTargetTable", "_BRZ"), ("SilverTargetTable", "_SLV")):
            target = value_text(row[target_field]).lower()
            if target in target_names:
                errors.append(f"{config_ref}: duplicate target table {target} with {target_names[target]}")
            target_names[target] = config_ref
            task_by_target[target] = config_key(
                "BRONZE" if suffix=="_BRZ" else "SILVER",
                value_text(row["SourceSystemName"]),value_text(row["DatasetName"])
            )
    for config_ref, row in gold_spec.items():
        target = value_text(row["GoldTargetTable"]).lower()
        if target in target_names:
            errors.append(f"{config_ref}: duplicate Gold target table {target} with {target_names[target]}")
        target_names[target] = config_ref
        task_by_target[target] = config_key("GOLD","EDW",value_text(row["TargetObjectName"]))

    records = []
    for config_ref, (sheet_name, row) in source_spec.items():
        base_options = {
            key: value_text(row.get(key)) for key in (
                ("FileFormat", "LandingPath", "FilePattern", "HasHeader", "Delimiter", "SchemaMode")
                if sheet_name == "File" else
                ("ConnectionRef", "SourceSchema", "SourceTable", "ReadMode", "QueryRef")
                if sheet_name == "SQL" else
                ("BaseURLRef", "EndpointOrQueryRef", "HTTPMethod", "AuthSecretRef", "PaginationMode", "ResponseRecordPath", "WatermarkParam", "LandingPath")
            )
        }
        base_options["DatasetName"] = value_text(row["DatasetName"])
        base_options["CurrentPOCTable"] = value_text(row.get("CurrentPOCTable"))
        if sheet_name == "File":
            source = value_text(row["LandingPath"]).rstrip("/") + "/" + value_text(row["FilePattern"])
        elif sheet_name == "SQL":
            source = f"{value_text(row['ConnectionRef'])}:{value_text(row['SourceSchema'])}.{value_text(row['SourceTable'])}"
        else:
            source = f"{value_text(row['BaseURLRef'])}:{value_text(row['EndpointOrQueryRef'])}"

        bronze_id = config_key("BRONZE",value_text(row["SourceSystemName"]),value_text(row["DatasetName"]))
        silver_id = config_key("SILVER",value_text(row["SourceSystemName"]),value_text(row["DatasetName"]))
        records.append(add_record(
            row, stage="INGEST", layer="BRONZE", object_type="TABLE",
            source_type=sheet_name.upper(), source_object=source,
            target_object=value_text(row["BronzeTargetTable"]),
            notebook_ref=value_text(row["BronzeNotebookRef"]),dependency_keys=[],dependency_targets=[],
            source_options=base_options,
            watermark_column=value_text(row.get("WatermarkColumn")) if sheet_name != "API" else value_text(row.get("WatermarkParam")),
        ))
        silver_deps = [bronze_id]
        for lookup_object in tokens(row.get("LookupSourceObjects")):
            upstream_id=task_by_target.get(lookup_object.lower())
            if upstream_id is None:
                errors.append(f"{config_ref}: lookup input {lookup_object!r} has no matching configured target")
            else:
                silver_deps.append(upstream_id)
        records.append(add_record(
            row, stage="TRANSFORM",layer="SILVER", object_type="TABLE",
            source_type="DELTA", source_object=value_text(row["BronzeTargetTable"]),
            target_object=value_text(row["SilverTargetTable"]),
            notebook_ref=value_text(row["SilverNotebookRef"]),dependency_keys=silver_deps,
            dependency_targets=[value_text(row["BronzeTargetTable"]),*tokens(row.get("LookupSourceObjects"))],
            source_options={
                "DatasetName": value_text(row["DatasetName"]),
                "BronzeTaskConfigKey": bronze_id,
                "LookupSourceObjects": tokens(row.get("LookupSourceObjects")),
            },
        ))

    for config_ref, row in gold_spec.items():
        upstream = []
        for source_table in tokens(row.get("SourceObjects")):
            if source_table.lower() == "calendar_generator":
                continue
            source_id = task_by_target.get(source_table.lower())
            if source_id is None:
                errors.append(f"{config_ref}: input {source_table!r} has no matching configured target")
            else:
                upstream.append(source_id)

        records.append(add_record(
            row,stage="EDW",layer="GOLD",object_type=value_text(row["ObjectType"]).upper(),
            source_type="DELTA" if value_text(row["SourceObjects"]).lower() != "calendar_generator" else "GENERATOR",
            source_object=value_text(row["SourceObjects"]),
            target_object=value_text(row["GoldTargetTable"]),
            notebook_ref=value_text(row["TransformNotebookRef"]), dependency_keys=upstream,
            dependency_targets=[item for item in tokens(row.get("SourceObjects")) if item.lower()!="calendar_generator"],
            source_options={
                "TargetObjectName": value_text(row["TargetObjectName"]),
                "Grain": value_text(row.get("Grain")),
                "SCDType": value_text(row["SCDType"]),
                "SurrogateKeyColumn": value_text(row.get("SurrogateKeyColumn")),
            },
            watermark_column=value_text(row.get("WatermarkColumn")),
            source_system="EDW",
        ))

    record_by_id = {rec["ConfigKey"]:rec for rec in records}
    if len(record_by_id) != len(records):
        errors.append("Generated ETLControl config keys are not unique")
    for rec in records:
        for dep in tokens(rec["DependencyConfigKeys"]):
            if dep not in record_by_id:
                errors.append(f"{rec['ConfigKey']}: unresolved task dependency {dep}")
            elif rec["IsActive"] and not record_by_id[dep]["IsActive"]:
                errors.append(f"{rec['ConfigKey']}: active task depends on inactive task {dep}")

    # Reject cycles using DFS; the source sheet's ordering is only a hint.
    visit_state: dict[str, int] = {}

    def visit(config_id, path):
        state = visit_state.get(config_id, 0)
        if state == 1:
            errors.append("Circular dependency: " + " -> ".join(path + [config_id]))
            return
        if state == 2:
            return
        visit_state[config_id] = 1
        for dep in tokens(record_by_id[config_id]["DependencyConfigKeys"]):
            if dep in record_by_id:
                visit(dep, path + [config_id])
        visit_state[config_id] = 2

    for config_id in record_by_id:
        visit(config_id, [])

    if not records:
        errors.append("Workbook contains no source or EDW configurations")
    if errors:
        raise ConfigValidationError("\n".join(errors[:100]))

    priority = {"BRONZE": 1, "SILVER": 2, "GOLD": 3}
    return sorted(records, key=lambda rec:(priority[rec["TargetLayer"]],rec["LoadSequence"],rec["ConfigKey"]))


def valid_table_identifier(value):
    if not FULL_TABLE_NAME.fullmatch(value):
        raise ValueError(f"Unsafe three-part Delta table identifier: {value}")
    return ".".join(f"`{part}`" for part in value.split("."))


def ddl_control(table_name):
    return f"""
    CREATE TABLE IF NOT EXISTS {valid_table_identifier(table_name)} (
      ConfigID BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
      ConfigKey STRING NOT NULL,
      DomainName STRING,
      SourceSystemName STRING,
      SourceType STRING,
      ProcessingStage STRING,
      TargetLayer STRING,
      ObjectType STRING,
      SourceObject STRING,
      TargetObject STRING,
      LoadType STRING,
      BusinessKeyColumns STRING,
      WatermarkColumn STRING,
      DependencyTargetObjects STRING,
      DependencyConfigIDs STRING,
      NotebookRef STRING,
      SourceOptionsJson STRING,
      LoadSequence INT,
      IsActive BOOLEAN,
      MetadataHash STRING,
      ImportedBatchID STRING,
      CreatedDate TIMESTAMP,
      ModifiedDate TIMESTAMP
    ) USING DELTA
    """


def ddl_audit(table_name):
    return f"""
    CREATE TABLE IF NOT EXISTS {valid_table_identifier(table_name)} (
      ImportBatchID STRING,
      WorkbookName STRING,
      FileSHA256 STRING,
      ImportedAt TIMESTAMP,
      ImportStatus STRING,
      SourceSpecRows INT,
      EDWSpecRows INT,
      ETLControlRows INT,
      ErrorMessage STRING
    ) USING DELTA
    """


def ddl_change_audit(table_name):
    return f"""
    CREATE TABLE IF NOT EXISTS {valid_table_identifier(table_name)} (
      ChangeAuditID STRING,
      ImportBatchID STRING,
      ConfigID BIGINT,
      ConfigKey STRING,
      ChangeType STRING,
      OldMetadataJson STRING,
      NewMetadataJson STRING,
      OldMetadataHash STRING,
      NewMetadataHash STRING,
      ChangedAt TIMESTAMP
    ) USING DELTA
    """


def resolve_dependency_ids(records: list[dict], assigned_ids: dict[str, int]) -> dict[str, str]:
    """Convert declared producer keys to allocated database identity values."""
    resolved={}
    for record in records:
        ids=[]
        for dep_key in tokens(record["DependencyConfigKeys"]):
            if dep_key not in assigned_ids:
                raise ConfigValidationError(f"{record['ConfigKey']}: no allocated identity for {dep_key}")
            ids.append(str(assigned_ids[dep_key]))
        resolved[record["ConfigKey"]] = ",".join(dict.fromkeys(ids))
    return resolved


def publish_control_rows(spark, records, *, control_table, audit_table, change_audit_table,
                         excel_path, source_count, edw_count):
    from pyspark.sql import functions as F
    from pyspark.sql.types import BooleanType, IntegerType, LongType, StringType, StructField, StructType

    control = valid_table_identifier(control_table)
    audit = valid_table_identifier(audit_table)
    change_audit = valid_table_identifier(change_audit_table)
    control_catalog, control_schema, _ = control_table.split(".")
    audit_catalog, audit_schema, _ = audit_table.split(".")
    change_catalog, change_schema, _ = change_audit_table.split(".")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{control_catalog}`.`{control_schema}`")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{audit_catalog}`.`{audit_schema}`")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{change_catalog}`.`{change_schema}`")

    if spark.catalog.tableExists(control_table):
        actual_columns={column.lower() for column in spark.table(control_table).columns}
        id_field=next((f for f in spark.table(control_table).schema.fields if f.name.lower()=="configid"),None)
        if "configversion" in actual_columns or id_field is None or not isinstance(id_field.dataType,LongType):
            raise ConfigValidationError(
                f"{control_table} uses the previous manual ConfigID schema. "
                "Stop and plan an explicit migration to a BIGINT identity table; no columns will be dropped."
            )
        missing=({name.lower() for name in CONTROL_COLUMNS}|{"dependencyconfigids"}).difference(actual_columns)
        if missing:
            raise ConfigValidationError(f"Existing {control_table} lacks required fields: {sorted(missing)}")
    if spark.catalog.tableExists(change_audit_table):
        audit_id=next((f for f in spark.table(change_audit_table).schema.fields if f.name.lower()=="configid"),None)
        if audit_id is None or not isinstance(audit_id.dataType,LongType):
            raise ConfigValidationError(f"Existing {change_audit_table} requires a reviewed ConfigID migration to BIGINT")

    spark.sql(ddl_control(control_table))
    spark.sql(ddl_audit(audit_table))
    spark.sql(ddl_change_audit(change_audit_table))

    existing_rows=[row.asDict(recursive=True) for row in (
        spark.table(control_table).select("ConfigID", "DependencyConfigIDs", *CONTROL_COLUMNS).collect()
    )]
    existing={row["ConfigKey"]:row for row in existing_rows}
    targets_in_delta={value_text(row["TargetObject"]).lower():row["ConfigKey"] for row in existing_rows}
    conflicts=[]
    for record in records:
        owner=targets_in_delta.get(record["TargetObject"].lower())
        if owner is not None and owner != record["ConfigKey"]:
            conflicts.append(f"{record['ConfigKey']}: target {record['TargetObject']} already registered to {owner}")
    if conflicts:
        raise ConfigValidationError("\n".join(conflicts))

    run_id = str(uuid.uuid4())
    dataframe_schema=StructType([
        StructField(name, BooleanType() if name == "IsActive" else IntegerType() if name == "LoadSequence" else StringType(),False)
        for name in CONTROL_COLUMNS
    ])
    rows=[tuple(record[col] for col in CONTROL_COLUMNS) for record in records]
    view="poc_etl_import_" + uuid.uuid4().hex
    spark.createDataFrame(rows, schema=dataframe_schema).createOrReplaceTempView(view)
    updates=",\n".join(f"t.`{col}` = s.`{col}`" for col in CONTROL_COLUMNS if col != "ConfigKey")
    inserts=", ".join(f"`{col}`" for col in CONTROL_COLUMNS) + ", ImportedBatchID, CreatedDate, ModifiedDate"
    insert_values=", ".join(f"s.`{col}`" for col in CONTROL_COLUMNS) + f", '{run_id}', current_timestamp(), current_timestamp()"
    metadata_changed = " OR ".join(f"NOT (t.`{col}` <=> s.`{col}`)" for col in CONTROL_COLUMNS if col != "ConfigKey")
    merge_sql=f"""
        MERGE INTO {control} t USING {view} s ON t.ConfigKey = s.ConfigKey
        WHEN MATCHED AND ({metadata_changed}) THEN
          UPDATE SET {updates}, t.ImportedBatchID = '{run_id}', t.ModifiedDate = current_timestamp()
        WHEN NOT MATCHED THEN INSERT ({inserts}) VALUES ({insert_values})
    """
    try:
        spark.sql(merge_sql)
    finally:
        spark.catalog.dropTempView(view)

    # Identity values exist only after the first MERGE. Read them back, then
    # populate the generated numeric dependency IDs in a second, serialized MERGE.
    final_identity_rows=spark.table(control_table).select("ConfigKey","ConfigID").collect()
    assigned_ids={row["ConfigKey"]:int(row["ConfigID"]) for row in final_identity_rows}
    dependency_ids=resolve_dependency_ids(records,assigned_ids)
    dependency_schema=StructType([
        StructField("ConfigKey",StringType(),False),
        StructField("DependencyConfigIDs",StringType(),False),
    ])
    dependency_data=[(key,ids) for key,ids in dependency_ids.items()]
    dependency_view="poc_etl_deps_" + uuid.uuid4().hex
    spark.createDataFrame(dependency_data,schema=dependency_schema).createOrReplaceTempView(dependency_view)
    try:
        spark.sql(f"""
            MERGE INTO {control} t USING {dependency_view} s ON t.ConfigKey = s.ConfigKey
            WHEN MATCHED AND (t.DependencyConfigIDs IS NULL OR t.DependencyConfigIDs <> s.DependencyConfigIDs)
              THEN UPDATE SET t.DependencyConfigIDs = s.DependencyConfigIDs,
                              t.ModifiedDate = current_timestamp()
        """)
    finally:
        spark.catalog.dropTempView(dependency_view)

    keys=[record["ConfigKey"] for record in records]
    final_rows={row["ConfigKey"]:row.asDict(recursive=True) for row in (
        spark.table(control_table)
        .where(F.col("ConfigKey").isin(keys))
        .select("ConfigID","DependencyConfigIDs",*CONTROL_COLUMNS).collect()
    )}

    # Record the exact before/after metadata of every insert or update.
    change_records=[]
    for record in records:
        old=existing.get(record["ConfigKey"])
        if old is not None and all(old.get(col) == record.get(col) for col in CONTROL_COLUMNS):
            continue
        new=final_rows[record["ConfigKey"]]
        change_records.append((
            str(uuid.uuid4()), run_id, assigned_ids[record["ConfigKey"]],record["ConfigKey"],
            "INSERT" if old is None else "UPDATE",
            json.dumps(old,sort_keys=True,ensure_ascii=False) if old is not None else None,
            json.dumps(new,sort_keys=True,ensure_ascii=False),
            old.get("MetadataHash") if old else None,
            record["MetadataHash"],
        ))
    if change_records:
        changes_schema=StructType([
            StructField("ChangeAuditID",StringType(),False),
            StructField("ImportBatchID",StringType(),False),
            StructField("ConfigID",LongType(),False),
            StructField("ConfigKey",StringType(),False),
            StructField("ChangeType",StringType(),False),
            StructField("OldMetadataJson",StringType(),True),
            StructField("NewMetadataJson",StringType(),False),
            StructField("OldMetadataHash",StringType(),True),
            StructField("NewMetadataHash",StringType(),False),
        ])
        (spark.createDataFrame(change_records,schema=changes_schema)
             .withColumn("ChangedAt",F.current_timestamp())
             .select("ChangeAuditID","ImportBatchID","ConfigID","ConfigKey","ChangeType",
                     "OldMetadataJson","NewMetadataJson","OldMetadataHash","NewMetadataHash","ChangedAt")
             .write.mode("append").saveAsTable(change_audit_table))

    payload = Path(excel_path).read_bytes()
    checksum = hashlib.sha256(payload).hexdigest()
    audit_schema_spark=StructType([
        StructField("ImportBatchID", StringType(),False),
        StructField("WorkbookName", StringType(),False),
        StructField("FileSHA256", StringType(),False),
        StructField("ImportStatus", StringType(),False),
        StructField("SourceSpecRows", IntegerType(),False),
        StructField("EDWSpecRows", IntegerType(),False),
        StructField("ETLControlRows", IntegerType(),False),
        StructField("ErrorMessage", StringType(),True),
    ])
    audit_record=[(run_id,Path(excel_path).name,checksum,"SUCCESS",source_count,edw_count,len(records),None)]
    (spark.createDataFrame(audit_record,schema=audit_schema_spark)
         .withColumn("ImportedAt",F.current_timestamp())
         .select("ImportBatchID","WorkbookName","FileSHA256","ImportedAt","ImportStatus","SourceSpecRows","EDWSpecRows","ETLControlRows","ErrorMessage")
         .write.mode("append").saveAsTable(audit_table))
    return run_id, len(change_records)


def execute(excel_path, publish=False, *, catalog, schema_prefix, source_schema,
            spark=None, control_table=None, audit_table=None, change_audit_table=None):
    env = environment_settings(catalog, schema_prefix, source_schema)
    # Use resolved names by default; reject any explicit conflicting destination.
    control_table = env["control_table"] if control_table is None else control_table
    audit_table = env["audit_table"] if audit_table is None else audit_table
    change_audit_table = env["change_audit_table"] if change_audit_table is None else change_audit_table
    validate_environment_destination(
        env, control_table=control_table, audit_table=audit_table,
        change_audit_table=change_audit_table
    )

    if not Path(excel_path).is_file():
        raise FileNotFoundError(f"Excel workbook not found: {excel_path}")

    sheet_rows = load_excel_rows(excel_path)
    sheet_rows = resolve_workbook_environment(sheet_rows, env)
    records = validate_and_expand(sheet_rows)
    print(f"Environment: {env['schema_prefix']} | Control table: {control_table}")
    sheet_counts={name:len(sheet_rows[name]) for name in SHEETS}
    by_layer=Counter(record["TargetLayer"] for record in records)
    print(f"Input sheets: {sheet_counts}")
    print(f"ETLControl tasks generated: {len(records)} | {dict(by_layer)}")
    print(f"Active tasks: {sum(record['IsActive'] for record in records)}")
    print("Sample config keys (numeric ConfigIDs are assigned on publish):")
    for record in records[:6]:
        print(f"  {record['ConfigKey']} -> {record['TargetObject']}")

    if not publish:
        print("DRY RUN ONLY. No Delta tables were created or modified.")
        return records
    if spark is None:
        raise RuntimeError("Publishing requires an active Databricks Spark session.")
    run_id,changed_count=publish_control_rows(
        spark,records,control_table=control_table,audit_table=audit_table,
        change_audit_table=change_audit_table,
        excel_path=excel_path,source_count=sum(sheet_counts[name] for name in SOURCE_SHEETS),
        edw_count=sheet_counts["EDW"],
    )
    print(f"Published ETLControl configuration. ImportBatchID={run_id}; inserted/updated={changed_count}")
    return records


def process_incoming(spark, dbutils):
    """Process one workbook from the selected bundle target's incoming folder."""
    from pyspark.sql import functions as F

    for name in (
        "catalog", "schema_prefix", "source_schema", "config_base_path",
        "control_table", "audit_table", "change_audit_table"
    ):
        dbutils.widgets.text(name, "")
    dbutils.widgets.dropdown("publish", "false", ["false", "true"])

    catalog = dbutils.widgets.get("catalog").strip()
    schema_prefix = dbutils.widgets.get("schema_prefix").strip()
    source_schema = dbutils.widgets.get("source_schema").strip()
    env = environment_settings(catalog, schema_prefix, source_schema)

    destinations = {
        name: dbutils.widgets.get(name).strip()
        for name in ("config_base_path", "control_table", "audit_table", "change_audit_table")
    }
    validate_environment_destination(env, **destinations)

    publish_value = dbutils.widgets.get("publish").strip().lower()
    if publish_value not in {"true", "false"}:
        raise ValueError("publish must be true or false")
    publish = publish_value == "true"

    base_path = destinations["config_base_path"].rstrip("/")
    incoming_path = Path(base_path) / "incoming"
    processed_path = Path(base_path) / "processed"
    if not incoming_path.is_dir():
        raise FileNotFoundError(f"Incoming folder not provisioned: {incoming_path}")

    execution_args = {
        "catalog": catalog, "schema_prefix": schema_prefix,
        "source_schema": source_schema, "spark": spark,
        "control_table": destinations["control_table"],
        "audit_table": destinations["audit_table"],
        "change_audit_table": destinations["change_audit_table"],
    }

    files = [
        file for file in incoming_path.iterdir()
        if file.is_file() and file.suffix.lower() == ".xlsx"
        and not file.name.startswith("~$")
    ]

    print(f"Environment: {env['schema_prefix']} | publish={publish}")
    print(f"Incoming Excel files: {len(files)}")
    if not files:
        return "NO_NEW_FILES"

    if len(files) > 1:
        raise RuntimeError(
            "Multiple configuration workbooks detected. "
            "Submit one approved workbook at a time."
        )

    file = files[0]
    file_hash = hashlib.sha256(file.read_bytes()).hexdigest()
    print(f"Processing: {file.name} | SHA256: {file_hash}")

    # Preview does not publish metadata or move files.
    if not publish:
        execute(str(file), publish=False, **execution_args)
        return "DRY_RUN"

    dbutils.fs.mkdirs(str(processed_path))
    audit_table = destinations["audit_table"]
    try:
        already_processed = False
        if spark.catalog.tableExists(audit_table):
            already_processed = (
                spark.table(audit_table)
                .filter(
                    (F.col("FileSHA256") == file_hash)
                    & (F.col("ImportStatus") == "SUCCESS")
                )
                .limit(1).count() > 0
            )
        if already_processed:
            print("SKIPPED: Workbook already imported in this environment.")
        else:
            execute(str(file), publish=True, **execution_args)

        destination = processed_path / f"{file.stem}_{uuid.uuid4().hex[:12]}{file.suffix}"
        if not dbutils.fs.mv(str(file), str(destination)):
            raise RuntimeError(f"Unable to archive workbook: {file.name}")
        print(f"Archived to: {destination}")
        return "SKIPPED_DUPLICATE" if already_processed else "SUCCESS"
    except Exception as error:
        print(f"FAILED: {file.name}")
        print(f"Error: {error}")
        raise


def local_preview():
    """CLI validation only, without a Spark session or Delta writes."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--excel", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema-prefix", required=True)
    parser.add_argument("--source-schema", required=True)
    args = parser.parse_args()
    execute(args.excel, publish=False, catalog=args.catalog,
            schema_prefix=args.schema_prefix, source_schema=args.source_schema)


# COMMAND ----------

if __name__ == "__main__":
    if "dbutils" in globals():
        result = process_incoming(spark, dbutils)
        print(f"Configuration processing result: {result}")
    else:
        local_preview()
