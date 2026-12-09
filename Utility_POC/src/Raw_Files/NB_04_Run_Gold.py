# Databricks notebook source

"""Metadata-driven Gold dimension and fact execution."""

import json
import re
import sys
import uuid

from pathlib import Path
from pyspark.sql import functions as F


IDENTIFIER = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*$"
)


def quote_identifier(value):

    if not IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"Invalid SQL identifier: {value!r}"
        )

    return f"`{value}`"


def quote_table(table_name):

    parts = table_name.split(".")

    if len(parts) != 3:
        raise ValueError(
            f"Invalid table reference: {table_name}"
        )

    return ".".join(
        quote_identifier(part)
        for part in parts
    )


def parse_bool(value):

    value = value.strip().lower()

    if value not in {"true", "false"}:
        raise ValueError(
            f"Invalid boolean parameter: {value}"
        )

    return value == "true"


def split_values(value):

    return [
        part.strip()
        for part in (value or "").split(",")
        if part.strip()
    ]

def configure_environment(
    catalog,
    schema_prefix
):

    catalog = catalog.strip()
    schema_prefix = schema_prefix.strip()

    quote_identifier(catalog)
    quote_identifier(schema_prefix)

    return {
        "catalog": catalog,

        "control_schema":
            f"{schema_prefix}_control",

        "silver_schema":
            f"{schema_prefix}_silver",

        "gold_schema":
            f"{schema_prefix}_gold",

        "control_table":
            f"{catalog}.{schema_prefix}_control.ETLControl"
    }


def validate_table_reference(
    table_name,
    environment,
    allowed_layers
):

    quote_table(table_name)

    catalog, schema, _ = table_name.split(".")

    allowed_schemas = {
        environment[f"{layer.lower()}_schema"].lower()
        for layer in allowed_layers
    }

    if (
        catalog.lower() != environment["catalog"].lower()
        or schema.lower() not in allowed_schemas
    ):
        raise ValueError(
            f"Table is outside the permitted "
            f"environment: {table_name}"
        )

    return table_name

def register_transformations(source_code_path):

    source_path = Path(source_code_path)

    if not source_path.is_absolute():
        raise ValueError(
            "Source code path must be absolute."
        )

    if not (source_path / "transform").is_dir():
        raise FileNotFoundError(
            f"Transformation folder not found: "
            f"{source_path}"
        )

    sys.path.insert(0, str(source_path))

    from transform import dim_region

    return {
        "transform/dim_region": {
            "handler": dim_region.run,
            "target_name": "DimRegion",
            "object_type": "DIM",
            "scd_type": "1"
        }
    }

def get_configurations(spark, environment):

    control_table = quote_table(
        environment["control_table"]
    )

    rows = (
        spark.table(control_table)
        .select(
            "ConfigID",
            "ConfigKey",
            "TargetLayer",
            "ObjectType",
            "SourceObject",
            "TargetObject",
            "BusinessKeyColumns",
            "DependencyConfigIDs",
            "SourceOptionsJson",
            "NotebookRef",
            "LoadType",
            "LoadSequence",
            "IsActive"
        )
        .collect()
    )

    configurations = [
        row.asDict()
        for row in rows
    ]

    config_ids = [
        row["ConfigID"]
        for row in configurations
    ]

    if len(config_ids) != len(set(config_ids)):
        raise ValueError(
            "Duplicate ConfigIDs found in ETLControl."
        )

    if not configurations:
        raise RuntimeError(
            "No ETLControl configurations found."
        )

    return configurations

def validate_gold_configuration(
    task,
    environment,
    registry
):

    notebook_ref = task["NotebookRef"]

    if notebook_ref not in registry:
        raise ValueError(
            f"Unregistered transformation: "
            f"{notebook_ref}"
        )

    registered = registry[notebook_ref]

    options = json.loads(
        task["SourceOptionsJson"] or "{}"
    )

    if not isinstance(options, dict):
        raise ValueError(
            "SourceOptionsJson must contain an object."
        )

    scd_type = str(
        options.get("SCDType", "")
    ).strip()

    surrogate_key = str(
        options.get("SurrogateKeyColumn", "")
    ).strip()

    if scd_type != registered["scd_type"]:
        raise ValueError(
            f"Unsupported SCD type: {scd_type}"
        )

    if task["ObjectType"] != registered["object_type"]:
        raise ValueError(
            f"Invalid object type: {task['ObjectType']}"
        )

    if task["LoadType"] != "FULL":
        raise ValueError(
            "Only FULL source reads are currently supported."
        )

    business_keys = split_values(
        task["BusinessKeyColumns"]
    )

    if not business_keys:
        raise ValueError(
            "Business keys are required."
        )

    for key in business_keys:
        quote_identifier(key)

    quote_identifier(surrogate_key)

    target_table = validate_table_reference(
        task["TargetObject"],
        environment,
        {"GOLD"}
    )

    if (
        target_table.split(".")[-1].lower()
        != registered["target_name"].lower()
    ):
        raise ValueError(
            f"Unexpected destination: {target_table}"
        )

    source_tables = split_values(
        task["SourceObject"]
    )

    if len(source_tables) != 1:
        raise ValueError(
            "This transformation requires one source table."
        )

    source_table = validate_table_reference(
        source_tables[0],
        environment,
        {"SILVER", "GOLD"}
    )

    return {
        "source_table": source_table,
        "target_table": target_table,
        "business_keys": business_keys,
        "surrogate_key": surrogate_key,
        "scd_type": scd_type,
        "handler": registered["handler"]
    }

def dependency_ids(task):

    return {
        int(value)
        for value in split_values(
            task["DependencyConfigIDs"]
        )
    }


def sort_gold_tasks(
    spark,
    configurations,
    gold_tasks,
    environment
):

    config_by_id = {
        int(row["ConfigID"]): row
        for row in configurations
    }

    remaining = {
        int(row["ConfigID"]): row
        for row in gold_tasks
    }

    completed = set()

    ordered = []

    # Validate external dependencies
    # before any Gold table is modified.

    for task in gold_tasks:

        for dep_id in dependency_ids(task):

            dependency = config_by_id.get(dep_id)

            if dependency is None:
                raise ValueError(
                    f"Missing dependency: {dep_id}"
                )

            if not dependency["IsActive"]:
                raise ValueError(
                    f"Inactive dependency: "
                    f"{dependency['ConfigKey']}"
                )

            layer = dependency["TargetLayer"]

            if layer == "SILVER":

                target = validate_table_reference(
                    dependency["TargetObject"],
                    environment,
                    {"SILVER"}
                )

                if not spark.catalog.tableExists(target):
                    raise RuntimeError(
                        f"Silver dependency table "
                        f"does not exist: {target}"
                    )

                completed.add(dep_id)

            elif layer == "GOLD":

                if dep_id not in remaining:
                    raise ValueError(
                        f"Gold dependency is not "
                        f"in the execution plan: {dep_id}"
                    )

            else:
                raise ValueError(
                    f"Unsupported Gold dependency "
                    f"layer: {layer}"
                )

    # Resolve Gold-to-Gold dependencies.

    while remaining:

        ready = [
            task
            for task in remaining.values()
            if dependency_ids(task) <= completed
        ]

        if not ready:
            raise RuntimeError(
                "Circular or unresolved Gold dependencies."
            )

        ready.sort(
            key=lambda task: (
                int(task["LoadSequence"] or 0),
                int(task["ConfigID"])
            )
        )

        current = ready[0]

        config_id = int(current["ConfigID"])

        ordered.append(current)

        completed.add(config_id)

        del remaining[config_id]

    return ordered

def run_gold_pipeline(
    spark,
    environment,
    registry,
    execute_load=False
):

    configurations = get_configurations(
        spark,
        environment
    )

    gold_configurations = [
        task
        for task in configurations
        if task["TargetLayer"] == "GOLD"
    ]

    active_tasks = [
        task
        for task in gold_configurations
        if task["IsActive"]
    ]

    print("=" * 70)
    print("GOLD PIPELINE")
    print("=" * 70)

    print(
        f"Total Gold configurations: "
        f"{len(gold_configurations)}"
    )

    print(
        f"Active Gold configurations: "
        f"{len(active_tasks)}"
    )

    # -------------------------------------------------
    # Preview implemented inactive transformations.
    # Actual execution only considers active metadata.
    # -------------------------------------------------

    if not execute_load and not active_tasks:

        print(
            "No active Gold configurations. "
            "Previewing registered transformations."
        )

        planned_tasks = [
            task
            for task in gold_configurations
            if task["NotebookRef"] in registry
        ]

    else:

        planned_tasks = active_tasks

    if not planned_tasks:
        raise RuntimeError(
            "No eligible Gold configurations found."
        )

    # -------------------------------------------------
    # Validate all configurations before target writes
    # -------------------------------------------------

    validated_tasks = {}

    for task in planned_tasks:

        validated_tasks[task["ConfigID"]] = (
            validate_gold_configuration(
                task,
                environment,
                registry
            )
        )

    ordered_tasks = sort_gold_tasks(
        spark,
        configurations,
        planned_tasks,
        environment
    )

    # -------------------------------------------------
    # Display execution plan
    # -------------------------------------------------

    for index, task in enumerate(
        ordered_tasks,
        start=1
    ):

        config = validated_tasks[task["ConfigID"]]

        print("-" * 70)

        print(f"Sequence     : {index}")
        print(f"ConfigID     : {task['ConfigID']}")
        print(f"ConfigKey    : {task['ConfigKey']}")
        print(f"Source       : {config['source_table']}")
        print(f"Target       : {config['target_table']}")
        print(f"BusinessKeys : {config['business_keys']}")
        print(f"SurrogateKey : {config['surrogate_key']}")
        print(f"SCDType      : {config['scd_type']}")
        print(f"IsActive     : {task['IsActive']}")

    # -------------------------------------------------
    # Safe preview mode
    # -------------------------------------------------

    if not execute_load:

        print("=" * 70)

        print(
            "PLAN ONLY: No Gold target or audit "
            "tables modified."
        )

        return []

    # -------------------------------------------------
    # Generate a common BatchID for the entire run
    # -------------------------------------------------

    from transform.common.audit_utils import (
        GoldAudit,
        now_utc,
        best_effort
    )

    batch_id = str(uuid.uuid4())

    print(f"Gold BatchID: {batch_id}")

    results = []

    # -------------------------------------------------
    # Initialize audit framework
    # -------------------------------------------------

    audit = GoldAudit(
        spark=spark,
        environment=environment,
        run_id=batch_id
    )

    # TableLoadAudit currently stores SourceConfigID as INT.
    # Prevent overflow before executing target writes.

    for task in ordered_tasks:

        config_id = int(task["ConfigID"])

        if not 0 < config_id < 2**31:

            raise OverflowError(
                f"ConfigID exceeds the supported audit range: "
                f"{config_id}"
            )

    audit.start_pipeline()

    # -------------------------------------------------
    # Execute transformations
    # -------------------------------------------------

    try:

        for task in ordered_tasks:

            config = validated_tasks[task["ConfigID"]]

            started = now_utc()

            print(f"Starting: {task['ConfigKey']}")

            try:

                result = config["handler"](
                    spark=spark,
                    source_table=config["source_table"],
                    target_table=config["target_table"],
                    business_keys=config["business_keys"],
                    surrogate_key=config["surrogate_key"],
                    batch_id=batch_id,
                    config_id=task["ConfigID"],
                    audit=audit
                )

            except Exception as exc:

                best_effort(
                    lambda: audit.log_table(
                        task=task,
                        started=started,
                        error=exc
                    )
                )

                print(f"FAILED: {task['ConfigKey']}")
                print(f"Error: {exc}")

                raise

            audit.log_table(
                task=task,
                started=started,
                result=result
            )

            results.append(result)

        # -------------------------------------------------
        # Complete successful pipeline audit
        # -------------------------------------------------

        audit.finish_pipeline(
            status="SUCCESS"
        )

    except Exception as exc:

        # -------------------------------------------------
        # Record pipeline failure
        # -------------------------------------------------

        best_effort(
            lambda: audit.finish_pipeline(
                status="FAILED",
                error=exc
            )
        )

        print(f"Gold pipeline failed: {batch_id}")

        raise

    print("=" * 70)
    print("Gold pipeline completed successfully")
    print(f"BatchID: {batch_id}")
    print(f"Successful tasks: {len(results)}")
    print("=" * 70)

    return results

def notebook_parameters():

    dbutils.widgets.text(
        "catalog",
        ""
    )

    dbutils.widgets.text(
        "schema_prefix",
        ""
    )

    dbutils.widgets.text(
        "source_code_path",
        ""
    )

    dbutils.widgets.dropdown(
        "execute_load",
        "false",
        ["false", "true"]
    )

    return {
        "catalog":
            dbutils.widgets.get("catalog").strip(),

        "schema_prefix":
            dbutils.widgets.get("schema_prefix").strip(),

        "source_code_path":
            dbutils.widgets.get("source_code_path").strip(),

        "execute_load":
            parse_bool(
                dbutils.widgets.get("execute_load")
            )
    }


if __name__ == "__main__":

    parameters = notebook_parameters()

    environment = configure_environment(
        catalog=parameters["catalog"],
        schema_prefix=parameters["schema_prefix"]
    )

    registry = register_transformations(
        parameters["source_code_path"]
    )

    run_gold_pipeline(
        spark=spark,
        environment=environment,
        registry=registry,
        execute_load=parameters["execute_load"]
    )