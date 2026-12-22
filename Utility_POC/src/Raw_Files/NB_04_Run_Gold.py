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

    from transform import dim_region, dim_substation, dim_feeder, dim_network_device, dim_customer

    return {
        "transform/dim_region": {
            "handler": dim_region.run,
            "business_keys": dim_region.BUSINESS_KEYS,
            "surrogate_key": dim_region.SURROGATE_KEY,
            "target_name": "DimRegion",
            "object_type": "DIM",
            "scd_type": "1",

            "source_parameters": {
                "source_table": ("SILVER", "Region")
            }
        },
        "transform/dim_substation": {
            "handler": dim_substation.run,
            "business_keys": dim_substation.BUSINESS_KEYS,
            "surrogate_key": dim_substation.SURROGATE_KEY,
            "target_name": "DimSubstation",
            "object_type": "DIM",
            "scd_type": "1",
            "source_parameters": {
                "source_table": ("SILVER", "Substation"),
                "region_table": ("GOLD", "DimRegion")
            }
        },
        "transform/dim_feeder": {
            "handler": dim_feeder.run,
            "business_keys": dim_feeder.BUSINESS_KEYS,
            "surrogate_key": dim_feeder.SURROGATE_KEY,
            "target_name": "DimFeeder",
            "object_type": "DIM",
            "scd_type": "1",
            "source_parameters": {
                "source_table": ("SILVER", "Feeder"),
                "substation_table": ("GOLD", "DimSubstation")
            }
        },
        "transform/dim_network_device": {
            "handler": dim_network_device.run,
            "business_keys": dim_network_device.BUSINESS_KEYS,
            "surrogate_key": dim_network_device.SURROGATE_KEY,
            "target_name": "DimNetworkDevice",
            "object_type": "DIM",
            "scd_type": "1",
            "source_parameters": {
                "source_table": ("SILVER", "NetworkDevice"),
                "feeder_table": ("GOLD", "DimFeeder")
            }
        },
        "transform/dim_customer": {
            "handler": dim_customer.run,
            "target_name": "DimCustomer",
            "object_type": "DIM",
            "scd_type": "2",
            "source_parameters": {
                "source_table": ("SILVER", "Customer")
            }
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

def resolve_source_arguments(
    source_object,
    environment,
    source_parameters
):
    """
    Resolve configured source objects into named
    transformation function arguments.

    Supports multiple Silver and Gold source tables.
    """

    source_tables = split_values(source_object)

    if not source_tables:
        raise ValueError(
            "No source objects configured."
        )

    # Validate source table references and
    # enforce environment boundaries.
    configured_sources = {}

    for source_table in source_tables:

        validate_table_reference(
            source_table,
            environment,
            allowed_layers={"SILVER", "GOLD"}
        )

        normalized_name = source_table.casefold()

        if normalized_name in configured_sources:
            raise ValueError(
                f"Duplicate source object: {source_table}"
            )

        configured_sources[normalized_name] = source_table

    source_arguments = {}

    # Match metadata sources to the transformation contract.
    for parameter_name, source_definition in (
        source_parameters.items()
    ):

        layer_name, table_name = source_definition

        schema_name = environment[
            f"{layer_name.lower()}_schema"
        ]

        expected_table = (
            f"{environment['catalog']}."
            f"{schema_name}."
            f"{table_name}"
        )

        normalized_name = expected_table.casefold()

        if normalized_name not in configured_sources:

            raise ValueError(
                f"Required source object not configured: "
                f"{expected_table}"
            )

        source_arguments[parameter_name] = (
            configured_sources.pop(normalized_name)
        )

    # Prevent unused or unexpected metadata sources.
    if configured_sources:

        raise ValueError(
            "Unexpected source objects configured: "
            f"{list(configured_sources.values())}"
        )

    return source_arguments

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

    # Validate the metadata against the transformation's key contract
    # during planning, before any Gold target is modified.
    expected_business_keys = list(registered["business_keys"])
    expected_surrogate_key = registered["surrogate_key"]

    if business_keys != expected_business_keys:
        raise ValueError(
            f"{task['ConfigKey']}: Invalid business key configuration. "
            f"Expected: {expected_business_keys!r}; "
            f"Received: {business_keys!r}"
        )

    if surrogate_key != expected_surrogate_key:
        raise ValueError(
            f"{task['ConfigKey']}: Invalid surrogate key configuration. "
            f"Expected: {expected_surrogate_key!r}; "
            f"Received: {surrogate_key!r}"
        )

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

    source_arguments = resolve_source_arguments(
        source_object=task["SourceObject"],
        environment=environment,
        source_parameters=registered["source_parameters"]
    )

    return {
        "source_arguments": source_arguments,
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
    environment,
    preview_inactive=False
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

            if not dependency["IsActive"] and not (
                preview_inactive
                and dependency["TargetLayer"] == "GOLD"
                and dep_id in remaining
            ):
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

def validate_source_dependencies(task, config_by_id, environment):
    """Validate source/dependency consistency even for unregistered tasks."""
    target = validate_table_reference(task["TargetObject"], environment, {"GOLD"})
    sources = split_values(task["SourceObject"])
    if not sources:
        raise ValueError(f"No sources configured: {task['ConfigKey']}")

    # The calendar generator is a planned non-table source. Its handler
    # is not implemented yet; only its metadata shape is accepted here.
    if sources == ["calendar_generator"]:
        if dependency_ids(task) or target.split(".")[-1].casefold() != "dimdate":
            raise ValueError(f"Invalid calendar generator metadata: {task['ConfigKey']}")
        return

    source_names = set()
    for source in sources:
        validate_table_reference(source, environment, {"SILVER", "GOLD"})
        normalized = source.casefold()
        if normalized in source_names or normalized == target.casefold():
            raise ValueError(f"Duplicate or self-referencing source: {source}")
        source_names.add(normalized)

    dependency_targets = set()
    for dep_id in dependency_ids(task):
        dependency = config_by_id.get(dep_id)
        if dependency is None:
            raise ValueError(f"Missing dependency: {dep_id}")
        layer = dependency["TargetLayer"]
        if layer not in {"SILVER", "GOLD"}:
            raise ValueError(f"Unsupported Gold dependency layer: {layer}")
        dep_target = validate_table_reference(
            dependency["TargetObject"], environment, {layer}
        )
        if dep_target.casefold() in dependency_targets:
            raise ValueError(f"Duplicate dependency target: {dep_target}")
        dependency_targets.add(dep_target.casefold())

    if source_names != dependency_targets:
        raise ValueError(
            f"Source/dependency mismatch for {task['ConfigKey']}: "
            f"sources without dependencies={sorted(source_names - dependency_targets)}, "
            f"dependencies without sources={sorted(dependency_targets - source_names)}"
        )


def build_gold_plan(spark, configurations, planned_tasks, environment,
                    registry, skip_unregistered=False, preview_inactive=False):
    """Sort the full graph, then propagate readiness skips in dependency order."""
    config_by_id = {int(task["ConfigID"]): task for task in configurations}
    target_names = set()
    for task in planned_tasks:
        target = task["TargetObject"].casefold()
        if target in target_names:
            raise ValueError(f"Duplicate Gold target: {task['TargetObject']}")
        target_names.add(target)
        validate_source_dependencies(task, config_by_id, environment)

    ordered = sort_gold_tasks(
        spark, configurations, planned_tasks, environment,
        preview_inactive=preview_inactive
    )
    validated = {}
    skipped = {}
    for task in ordered:
        config_id = int(task["ConfigID"])
        ref = task["NotebookRef"]
        if ref not in registry:
            if not skip_unregistered:
                raise ValueError(f"Unregistered transformation: {ref}")
            skipped[config_id] = f"Unregistered transformation: {ref}"
        else:
            # Registered tasks must still pass metadata validation even
            # when a dependency will be skipped. Never hide a code error.
            validated[config_id] = validate_gold_configuration(task, environment, registry)

        blocked = sorted(dependency_ids(task) & skipped.keys())
        if blocked:
            upstream = ", ".join(config_by_id[i]["ConfigKey"] for i in blocked)
            reason = f"Upstream dependency skipped: {upstream}"
            if config_id in skipped:
                skipped[config_id] += f"; {reason}"
            else:
                skipped[config_id] = reason

    return ordered, validated, skipped


def run_gold_pipeline(
    spark,
    environment,
    registry,
    execute_load=False,
    skip_unregistered=False
):
    # Actual runs have a single terminal audit row, including plan failures.
    # Previews never initialize the audit writer or modify targets.
    audit = None
    batch_id = None
    results = []
    if execute_load:
        from transform.common.audit_utils import GoldAudit, now_utc, best_effort
        batch_id = str(uuid.uuid4())
        audit = GoldAudit(spark=spark, environment=environment, run_id=batch_id)
        audit.start_pipeline()
        print(f"Gold BatchID: {batch_id}")

    try:
        configurations = get_configurations(spark, environment)
        gold_configurations = [task for task in configurations if task["TargetLayer"] == "GOLD"]
        active_tasks = [task for task in gold_configurations if task["IsActive"]]
        print("=" * 70)
        print("GOLD PIPELINE")
        print("=" * 70)
        print(f"Total Gold configurations: {len(gold_configurations)}")
        print(f"Active Gold configurations: {len(active_tasks)}")
        print(f"Skip unregistered: {skip_unregistered}")

        preview_inactive = not execute_load and not active_tasks
        if preview_inactive:
            print("No active Gold configurations. Previewing registered transformations.")
            planned_tasks = [task for task in gold_configurations if task["NotebookRef"] in registry]
        else:
            planned_tasks = active_tasks
        if not planned_tasks:
            raise RuntimeError("No eligible Gold configurations found.")

        ordered_tasks, validated_tasks, skipped = build_gold_plan(
            spark, configurations, planned_tasks, environment, registry,
            skip_unregistered=skip_unregistered, preview_inactive=preview_inactive
        )
        for index, task in enumerate(ordered_tasks, start=1):
            config_id = int(task["ConfigID"])
            print("-" * 70)
            print(f"Sequence     : {index}")
            print(f"ConfigID     : {config_id}")
            print(f"ConfigKey    : {task['ConfigKey']}")
            if config_id in skipped:
                print("PlanStatus   : SKIPPED")
                print(f"Reason       : {skipped[config_id]}")
                print(f"Target       : {task['TargetObject']}")
                continue
            config = validated_tasks[config_id]
            print("PlanStatus   : READY")
            print("Source Objects:")
            for parameter_name, source_table in config["source_arguments"].items():
                print(f"    {parameter_name:<20}: {source_table}")
            print(f"Target       : {config['target_table']}")
            print(f"BusinessKeys : {config['business_keys']}")
            print(f"SurrogateKey : {config['surrogate_key']}")
            print(f"SCDType      : {config['scd_type']}")
            print(f"IsActive     : {task['IsActive']}")

        print(f"Ready tasks: {len(ordered_tasks) - len(skipped)}")
        print(f"Skipped tasks: {len(skipped)}")
        if not execute_load:
            print("PLAN ONLY: No Gold target or audit tables modified.")
            return []

        # Protect the existing INT audit ConfigID field for every planned task.
        for task in ordered_tasks:
            config_id = int(task["ConfigID"])
            if not 0 < config_id < 2**31:
                raise OverflowError(f"ConfigID exceeds the supported audit range: {config_id}")

        # Record plan-level skips before running anything. If a later task
        # fails, these known skip decisions are still available in the audit.
        for task in ordered_tasks:
            config_id = int(task["ConfigID"])
            if config_id in skipped:
                audit.log_skipped(task=task, reason=skipped[config_id])

        for task in ordered_tasks:
            config_id = int(task["ConfigID"])
            if config_id in skipped:
                continue
            config = validated_tasks[config_id]
            started = now_utc()
            print(f"Starting: {task['ConfigKey']}")
            try:
                result = config["handler"](
                    spark=spark,
                    **config["source_arguments"],
                    target_table=config["target_table"],
                    business_keys=config["business_keys"],
                    surrogate_key=config["surrogate_key"],
                    batch_id=batch_id,
                    config_id=config_id,
                    audit=audit
                )
            except Exception as exc:
                best_effort(lambda: audit.log_table(task=task, started=started, error=exc))
                print(f"FAILED: {task['ConfigKey']}")
                print(f"Error: {exc}")
                raise
            audit.log_table(task=task, started=started, result=result)
            results.append(result)

        if not skipped:
            status = "SUCCESS"
            message = None
        elif results:
            status = "PARTIAL_SUCCESS"
            message = f"{len(skipped)} active configuration(s) skipped. See TableLoadAudit."
        else:
            status = "SKIPPED"
            message = f"All {len(skipped)} active configurations skipped. See TableLoadAudit."

    except Exception as exc:
        if audit is not None:
            best_effort(lambda: audit.finish_pipeline(status="FAILED", error=exc))
        print(f"Gold pipeline failed: {batch_id}")
        raise

    # Keep terminal success/partial audit write outside the failure handler
    # to avoid a second terminal insert if the first insert's outcome is unknown.
    audit.finish_pipeline(status=status, error=message)
    print("=" * 70)
    print(f"Gold pipeline status: {status}")
    print(f"BatchID: {batch_id}")
    print(f"Successful tasks: {len(results)}")
    print(f"Skipped tasks: {len(skipped)}")
    if skipped:
        print("WARNING: Incomplete Gold load. Do not refresh downstream reports.")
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

    dbutils.widgets.dropdown(
        "skip_unregistered",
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
            ),
        "skip_unregistered":
            parse_bool(dbutils.widgets.get("skip_unregistered"))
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

    print("=" * 70)
    print("REGISTERED GOLD TRANSFORMATIONS")
    print("=" * 70)
    for notebook_ref in registry:
        print(f"Registered: {notebook_ref}")

    run_gold_pipeline(
        spark=spark,
        environment=environment,
        registry=registry,
        execute_load=parameters["execute_load"],
        skip_unregistered=parameters["skip_unregistered"]
    )
