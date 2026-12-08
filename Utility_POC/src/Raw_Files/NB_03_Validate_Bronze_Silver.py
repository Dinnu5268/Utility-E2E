# Databricks notebook source

import json
import re

from pyspark.sql import functions as F

# ============================================================
# Environment Configuration
# ============================================================

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema_prefix", "")
dbutils.widgets.text("source_schema", "")

catalog = dbutils.widgets.get("catalog").strip()
schema_prefix = dbutils.widgets.get("schema_prefix").strip()
source_schema = dbutils.widgets.get("source_schema").strip()

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*$")

for value in (catalog, schema_prefix, source_schema):

    if not IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"Invalid environment parameter: {value!r}"
        )

control_schema = f"{schema_prefix}_control"
bronze_schema = f"{schema_prefix}_bronze"
silver_schema = f"{schema_prefix}_silver"

CONTROL = f"{catalog}.{control_schema}.ETLControl"

# Approved Bronze tracking columns
ETL_COLUMNS = {
    "_ETLBatchID",
    "_ETLLoadedAt",
    "_ETLSourceMode"
}

print(f"Environment: {schema_prefix}")
print(f"Control table: {CONTROL}")

# ============================================================
# Retrieve Active Configurations
# ============================================================

configurations = (
    spark.table(CONTROL)
    .filter(
        F.col("IsActive")
        & F.col("TargetLayer").isin("BRONZE", "SILVER")
    )
    .select(
        "ConfigID",
        "ConfigKey",
        "TargetLayer",
        "SourceObject",
        "TargetObject",
        "SourceOptionsJson",
        "LoadType"
    )
    .orderBy("TargetLayer", "ConfigID")
    .collect()
)

if not configurations:
    raise RuntimeError(
        "No active Bronze/Silver configurations found."
    )

print(f"Configurations identified: {len(configurations)}")

# ============================================================
# Resolve Source and Target Tables
# ============================================================

def validate_table_reference(table_name, expected_schema):

    parts = table_name.split(".")

    if len(parts) != 3 or not all(
        IDENTIFIER.fullmatch(p) for p in parts
    ):
        raise ValueError(
            f"Invalid table identifier: {table_name}"
        )

    if (
        parts[0].lower() != catalog.lower()
        or parts[1].lower() != expected_schema.lower()
    ):
        raise ValueError(
            f"Unexpected table reference: {table_name}. "
            f"Expected schema: {catalog}.{expected_schema}"
        )


def resolve_tables(config):

    layer = config["TargetLayer"]
    target = config["TargetObject"]

    if layer == "BRONZE":

        options = json.loads(
            config["SourceOptionsJson"] or "{}"
        )

        source = options.get("CurrentPOCTable", "")

        validate_table_reference(source, source_schema)
        validate_table_reference(target, bronze_schema)

        stage = "SOURCE_TO_BRONZE"

    elif layer == "SILVER":

        source = config["SourceObject"]

        validate_table_reference(source, bronze_schema)
        validate_table_reference(target, silver_schema)

        stage = "BRONZE_TO_SILVER"

    else:
        raise ValueError(f"Unsupported layer: {layer}")

    return source, target, stage

# ============================================================
# Table Statistics
# ============================================================

table_statistics = {}


def get_table_statistics(table_name):

    # Reuse statistics for tables already examined
    if table_name not in table_statistics:

        df = spark.table(table_name)

        table_statistics[table_name] = {
            "RowCount": df.count(),
            "ColumnCount": len(df.columns),
            "Columns": {
                field.name: field.dataType.simpleString()
                for field in df.schema.fields
            }
        }

    return table_statistics[table_name]


# ============================================================
# Source and Target Reconciliation
# ============================================================

def validate_tables(source, target, layer):

    src = get_table_statistics(source)
    tgt = get_table_statistics(target)

    source_columns = src["Columns"]
    target_columns = tgt["Columns"]

    # Expected target schema
    if layer == "BRONZE":

        expected_columns = (
            set(source_columns) | ETL_COLUMNS
        )

        expected_column_count = (
            src["ColumnCount"] + len(ETL_COLUMNS)
        )

    else:

        expected_columns = (
            set(source_columns) - ETL_COLUMNS
        )

        expected_column_count = len(expected_columns)

    actual_columns = set(target_columns)

    # Missing and unexpected columns
    missing_columns = sorted(
        expected_columns - actual_columns
    )

    unexpected_columns = sorted(
        actual_columns - expected_columns
    )

    # Compare business column data types
    common_columns = (
        set(source_columns)
        & set(target_columns)
    ) - ETL_COLUMNS

    datatype_mismatches = []

    for column in sorted(common_columns):

        source_type = source_columns[column]
        target_type = target_columns[column]

        if source_type != target_type:

            datatype_mismatches.append(
                f"{column}: {source_type} -> {target_type}"
            )

    # Row count validation
    row_difference = (
        tgt["RowCount"] - src["RowCount"]
    )

    row_count_status = (
        "PASS" if row_difference == 0 else "FAIL"
    )

    # Column count validation
    column_count_status = (
        "PASS"
        if expected_column_count == tgt["ColumnCount"]
        else "FAIL"
    )

    # Column name validation
    column_name_status = (
        "PASS"
        if not missing_columns and not unexpected_columns
        else "FAIL"
    )

    # Data type validation
    datatype_status = (
        "PASS" if not datatype_mismatches else "FAIL"
    )

    # ETL metadata validation
    if layer == "BRONZE":

        metadata_status = (
            "PASS"
            if ETL_COLUMNS.issubset(actual_columns)
            and not ETL_COLUMNS.intersection(source_columns)
            else "FAIL"
        )

    else:

        metadata_status = (
            "PASS"
            if ETL_COLUMNS.issubset(source_columns)
            and not ETL_COLUMNS.intersection(actual_columns)
            else "FAIL"
        )

    checks = [
        row_count_status,
        column_count_status,
        column_name_status,
        datatype_status,
        metadata_status
    ]

    overall_status = (
        "PASS" if all(s == "PASS" for s in checks)
        else "FAIL"
    )

    return {
        "SourceRowCount": src["RowCount"],
        "TargetRowCount": tgt["RowCount"],
        "RowDifference": row_difference,
        "RowCountStatus": row_count_status,

        "SourceColumnCount": src["ColumnCount"],
        "ExpectedColumnCount": expected_column_count,
        "TargetColumnCount": tgt["ColumnCount"],
        "ColumnCountStatus": column_count_status,

        "ColumnNameStatus": column_name_status,
        "MissingColumns": ", ".join(missing_columns),
        "UnexpectedColumns": ", ".join(unexpected_columns),

        "DataTypeStatus": datatype_status,
        "DataTypeMismatches": ", ".join(datatype_mismatches),

        "MetadataColumnStatus": metadata_status,

        "ValidationStatus": overall_status
    }

# ============================================================
# Record-Level Data Reconciliation
# ============================================================

def validate_data_values(source, target, layer):

    from pyspark.sql.types import StringType

    source_df = spark.table(source)
    target_df = spark.table(target)

    # Identify business columns
    business_columns = [
        column
        for column in source_df.columns
        if column not in ETL_COLUMNS
    ]

    # Use identical column order in both DataFrames
    source_df = source_df.select(
        *business_columns
    )

    target_df = target_df.select(
        *business_columns
    )

    # Apply expected Silver transformations
    if layer == "SILVER":

        for field in source_df.schema.fields:

            if isinstance(field.dataType, StringType):

                source_df = source_df.withColumn(
                    field.name,
                    F.trim(F.col(f"`{field.name}`"))
                )

    # Records missing or different in target
    source_difference = (
        source_df
        .exceptAll(target_df)
        .count()
    )

    # Unexpected or different records in target
    target_difference = (
        target_df
        .exceptAll(source_df)
        .count()
    )

    status = (
        "PASS"
        if source_difference == 0
        and target_difference == 0
        else "FAIL"
    )

    return {
        "SourceDifferenceCount": source_difference,
        "TargetDifferenceCount": target_difference,
        "DataValueStatus": status
    }
# ============================================================
# Execute Data Validations
# ============================================================

validation_results = []

for config in configurations:

    config_id = config["ConfigID"]
    config_key = config["ConfigKey"]
    layer = config["TargetLayer"]

    source = ""
    target = config["TargetObject"]
    stage = ""

    try:

        if config["LoadType"].upper() != "FULL":
            raise NotImplementedError(
                "This validation currently supports FULL loads only."
            )

        source, target, stage = resolve_tables(config)

        result = validate_tables(
            source,
            target,
            layer
        )

        # Perform record-level reconciliation only
        # when structural validations have passed

        if result["ValidationStatus"] == "PASS":

            data_result = validate_data_values(
                source,
                target,
                layer
            )

            result.update(data_result)

            if data_result["DataValueStatus"] == "FAIL":

                result["ValidationStatus"] = "FAIL"

        else:

            result.update({
                "SourceDifferenceCount": None,
                "TargetDifferenceCount": None,
                "DataValueStatus": "NOT_RUN"
            })

        validation_results.append({
            "ConfigID": config_id,
            "ConfigKey": config_key,
            "ValidationStage": stage,
            "SourceObject": source,
            "TargetObject": target,
            **result,
            "ErrorMessage": ""
        })

        print(
            f"{result['ValidationStatus']} | "
            f"{config_key} | "
            f"Source={result['SourceRowCount']} | "
            f"Target={result['TargetRowCount']}"
        )

    except Exception as error:

        validation_results.append({
            "ConfigID": config_id,
            "ConfigKey": config_key,
            "ValidationStage": stage,
            "SourceObject": source,
            "TargetObject": target,
            "ValidationStatus": "FAIL",
            "ErrorMessage": str(error)[:2000]
        })

        print(f"FAIL | {config_key} | {error}")


# ============================================================
# Generate Validation Report
# ============================================================

report_schema = """
    ConfigID BIGINT,
    ConfigKey STRING,
    ValidationStage STRING,
    SourceObject STRING,
    TargetObject STRING,
    SourceRowCount BIGINT,
    TargetRowCount BIGINT,
    RowDifference BIGINT,
    RowCountStatus STRING,
    SourceColumnCount INT,
    ExpectedColumnCount INT,
    TargetColumnCount INT,
    ColumnCountStatus STRING,
    ColumnNameStatus STRING,
    MissingColumns STRING,
    UnexpectedColumns STRING,
    DataTypeStatus STRING,
    DataTypeMismatches STRING,
    MetadataColumnStatus STRING,
    SourceDifferenceCount BIGINT,
    TargetDifferenceCount BIGINT,
    DataValueStatus STRING,
    ValidationStatus STRING,
    ErrorMessage STRING
"""

df_validation = spark.createDataFrame(
    validation_results,
    schema=report_schema
)

display(
    df_validation.orderBy(
        "ValidationStage",
        "ConfigKey"
    )
)

# Validation Summary
display(
    df_validation
    .groupBy(
        "ValidationStage",
        "ValidationStatus"
    )
    .count()
)

total_checks = len(validation_results)

passed_checks = sum(
    r["ValidationStatus"] == "PASS"
    for r in validation_results
)

failed_checks = total_checks - passed_checks

print("=" * 60)
print("DATA VALIDATION SUMMARY")
print("=" * 60)
print(f"Total table comparisons : {total_checks}")
print(f"Passed comparisons      : {passed_checks}")
print(f"Failed comparisons      : {failed_checks}")
print("=" * 60)

if failed_checks > 0:

    raise RuntimeError(
        f"Data validation failed for "
        f"{failed_checks} table comparisons."
    )

print("All data validations passed successfully.")