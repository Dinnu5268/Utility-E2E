"""Gold DimSubstation: SCD Type 1 with a RegionKey lookup."""

from pathlib import Path

from pyspark.sql import functions as F

from .common.audit_utils import best_effort
from .common.dimension_loader import (
    quote_table,
    validate_business_keys,
    ensure_unknown_member,
    load_scd_type1,
)
from .common.key_lookup import resolve_surrogate_key

BUSINESS_KEYS = ("SubstationCode",)
SURROGATE_KEY = "SubstationKey"
ATTRIBUTE_COLUMNS = [
    "RegionKey",
    "SubstationName",
    "SubstationType",
    "PrimaryVoltageKV",
    "SecondaryVoltageKV",
    "CapacityMVA",
    "Latitude",
    "Longitude",
    "IsActive",
]

SOURCE_COLUMNS = [
    "SubstationCode",
    "RegionCode",
    *[column for column in ATTRIBUTE_COLUMNS if column != "RegionKey"],
]

UNKNOWN_VALUES = {
    "SubstationCode": "UNKNOWN",
    "RegionKey": -1,
    "SubstationName": "Unknown",
    "SubstationType": "Unknown",
    "PrimaryVoltageKV": None,
    "SecondaryVoltageKV": None,
    "CapacityMVA": None,
    "Latitude": None,
    "Longitude": None,
    "IsActive": False,
}


def create_dimension_table(spark, target_table, config_id, audit):
    if spark.catalog.tableExists(target_table):
        return

    ddl_path = (
        Path(__file__).resolve().parents[1]
        / "ddl" / "gold" / "DimSubstation.sql"
    )
    ddl_sql = ddl_path.read_text(encoding="utf-8").format(
        target_table=quote_table(target_table)
    )

    try:
        spark.sql(ddl_sql).collect()
    except Exception as exc:
        best_effort(
            lambda: audit.log_ddl(config_id, target_table, ddl_sql, "FAILED", exc)
        )
        raise

    audit.log_ddl(config_id, target_table, ddl_sql, "SUCCESS")


def validate_unknown_region(region_df):
    unknown = region_df.filter(
        (F.col("RegionKey") == -1)
        & (F.col("RegionCode") == "UNKNOWN")
        & (F.col("IsDeleted") == F.lit(False))
    )
    if unknown.count() != 1:
        raise ValueError("DimRegion must contain one non-deleted unknown member.")


def validate_source_coverage(source_df, target_df, business_keys):
    active_target_keys = (
        target_df.filter(F.col("IsDeleted") == F.lit(False))
        .select(*business_keys)
    )
    missing = source_df.select(*business_keys).join(
        active_target_keys, business_keys, "left_anti"
    ).count()
    if missing:
        raise ValueError(f"Source coverage failed: {missing} missing business keys.")


def validate_target_region_keys(target_df, region_df):
    parent_keys = (
        region_df.filter(F.col("IsDeleted") == F.lit(False))
        .select("RegionKey")
    )
    invalid = (
        target_df.filter(F.col("IsDeleted") == F.lit(False))
        .select("RegionKey")
        .join(parent_keys, "RegionKey", "left_anti")
        .count()
    )
    if invalid:
        raise ValueError(f"Target referential integrity failed: {invalid} invalid RegionKeys.")


def run(
    spark,
    source_table,
    region_table,
    target_table,
    business_keys,
    surrogate_key,
    batch_id,
    config_id,
    audit,
):
    if tuple(business_keys) != BUSINESS_KEYS:
        raise ValueError(
            f"Invalid business key configuration for {target_table}. "
            f"Expected: {list(BUSINESS_KEYS)!r}; "
            f"Received: {business_keys!r}"
        )

    if surrogate_key != SURROGATE_KEY:
        raise ValueError(
            f"Invalid surrogate key configuration for {target_table}. "
            f"Expected: {SURROGATE_KEY!r}; "
            f"Received: {surrogate_key!r}"
        )
    source_df = spark.table(quote_table(source_table)).select(*SOURCE_COLUMNS)
    region_df = spark.table(quote_table(region_table))

    audit.run_check(
        config_id, target_table, "SOURCE_BUSINESS_KEYS",
        lambda: validate_business_keys(
            source_df, business_keys, {"SubstationCode": "UNKNOWN"}
        ),
    )
    source_count = source_df.count()

    audit.run_check(
        config_id, target_table, "PARENT_UNKNOWN_MEMBER",
        lambda: validate_unknown_region(region_df),
    )

    # run_check records the result of the validation but does not return
    # the DataFrame. Capture the resolved source in the enclosing scope.
    resolved_df = None

    def resolve_region():
        nonlocal resolved_df
        resolved_df = resolve_surrogate_key(
            source_df=source_df,
            dimension_df=region_df,
            source_business_key="RegionCode",
            dimension_business_key="RegionCode",
            dimension_surrogate_key="RegionKey",
        )

    audit.run_check(config_id, target_table, "REGION_KEY_RESOLUTION", resolve_region)

    # RegionCode is used only for lookup. Exclude source timestamps and
    # provenance attributes from the Gold projection and hash calculation.
    dimension_source = resolved_df.select(*business_keys, *ATTRIBUTE_COLUMNS)

    create_dimension_table(spark, target_table, config_id, audit)

    unknown_inserted = ensure_unknown_member(
        spark, target_table, surrogate_key, business_keys,
        ATTRIBUTE_COLUMNS, UNKNOWN_VALUES, batch_id,
    )

    target_before = spark.table(quote_table(target_table))
    audit.run_check(
        config_id, target_table, "PRE_MERGE_TARGET_BUSINESS_KEYS",
        lambda: validate_business_keys(target_before, business_keys),
    )
    audit.run_check(
        config_id, target_table, "PRE_MERGE_TARGET_SURROGATE_KEYS",
        lambda: validate_business_keys(target_before, [surrogate_key]),
    )

    merge_result = load_scd_type1(
        spark, dimension_source, target_table, business_keys, surrogate_key,
        ATTRIBUTE_COLUMNS, batch_id, {"SubstationCode": "UNKNOWN"},
    )

    target_after = spark.table(quote_table(target_table))
    audit.run_check(
        config_id, target_table, "POST_MERGE_TARGET_BUSINESS_KEYS",
        lambda: validate_business_keys(target_after, business_keys),
    )
    audit.run_check(
        config_id, target_table, "POST_MERGE_TARGET_SURROGATE_KEYS",
        lambda: validate_business_keys(target_after, [surrogate_key]),
    )
    audit.run_check(
        config_id, target_table, "SOURCE_COVERAGE",
        lambda: validate_source_coverage(dimension_source, target_after, business_keys),
    )
    audit.run_check(
        config_id, target_table, "TARGET_REGION_REFERENTIAL_INTEGRITY",
        lambda: validate_target_region_keys(target_after, region_df),
    )

    rows_inserted = target_after.filter(
        F.col("ETLCreatedBatchID") == batch_id
    ).count()
    rows_updated = target_after.filter(
        (F.col("ETLModifiedBatchID") == batch_id)
        & (F.col("ETLCreatedBatchID") != batch_id)
    ).count()

    return {
        "SourceTable": source_table,
        "LookupTable": region_table,
        "TargetTable": target_table,
        "SourceCount": source_count,
        "TargetCount": target_after.count(),
        "RowsInserted": rows_inserted,
        "RowsUpdated": rows_updated,
        "UnknownMemberInserted": unknown_inserted,
        "MergeResult": [row.asDict() for row in merge_result],
        "Status": "SUCCESS",
    }
