"""Gold transformation for the Region dimension."""
from pyspark.sql import functions as F
from .common.audit_utils import best_effort
from pathlib import Path

from .common.dimension_loader import (
    quote_table,
    validate_business_keys,
    ensure_unknown_member,
    load_scd_type1
)


# =========================================================
# Dimension-specific attributes
# =========================================================
BUSINESS_KEYS = ("RegionCode",)
SURROGATE_KEY = "RegionKey"
ATTRIBUTE_COLUMNS = [
    "RegionName",
    "RegionDescription",
    "IsActive",
    "CreatedDate",
    "ModifiedDate"
]


UNKNOWN_VALUES = {
    "RegionCode": "UNKNOWN",
    "RegionName": "Unknown",
    "RegionDescription": "Unknown Region",
    "IsActive": False,
    "CreatedDate": None,
    "ModifiedDate": None
}


# =========================================================
# Create dimension table
# =========================================================

def create_dimension_table(
    spark,
    target_table,
    config_id,
    audit
):

    target = quote_table(target_table)

    # Avoid unnecessary DDL execution and audit records.

    if spark.catalog.tableExists(target_table):

        print(f"Dimension already exists: {target_table}")

        return False

    ddl_path = (
        Path(__file__).resolve().parents[1]
        / "ddl"
        / "gold"
        / "DimRegion.sql"
    )

    if not ddl_path.is_file():

        raise FileNotFoundError(
            f"DimRegion DDL not found: {ddl_path}"
        )

    ddl_sql = ddl_path.read_text(
        encoding="utf-8"
    ).format(
        target_table=target
    )

    try:

        spark.sql(ddl_sql).collect()

    except Exception as exc:

        best_effort(
            lambda: audit.log_ddl(
                config_id=config_id,
                target_table=target_table,
                ddl_sql=ddl_sql,
                status="FAILED",
                error=exc
            )
        )

        raise

    audit.log_ddl(
        config_id=config_id,
        target_table=target_table,
        ddl_sql=ddl_sql,
        status="SUCCESS"
    )

    print(f"Dimension created: {target_table}")

    return True

# =========================================================
# Main dimension transformation
# =========================================================

def run(
    spark,
    source_table,
    target_table,
    business_keys,
    surrogate_key,
    batch_id,
    config_id,
    audit
):

    print("=" * 60)
    print("Starting DimRegion transformation")
    print(f"Source : {source_table}")
    print(f"Target : {target_table}")
    print(f"Batch  : {batch_id}")
    print("=" * 60)

    # -----------------------------------------------------
    # 1. Validate dimension metadata
    # -----------------------------------------------------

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

    # -----------------------------------------------------
    # 2. Read Silver source
    # -----------------------------------------------------

    source_df = (
        spark.table(quote_table(source_table))
        .select(
            *business_keys,
            *ATTRIBUTE_COLUMNS
        )
    )

    # -----------------------------------------------------
    # 3. Validate source before target changes
    # -----------------------------------------------------

    unknown_business_key = {
        key: UNKNOWN_VALUES[key]
        for key in business_keys
    }

    audit.run_check(
        config_id=config_id,
        target_table=target_table,
        check_name="SOURCE_BUSINESS_KEY_VALIDATION",
        validator=lambda: validate_business_keys(
            df=source_df,
            business_keys=business_keys,
            unknown_business_key=unknown_business_key
        )
    )

    source_count = source_df.count()

    # -----------------------------------------------------
    # 4. Create Gold dimension
    # -----------------------------------------------------

    create_dimension_table(
        spark=spark,
        target_table=target_table,
        config_id=config_id,
        audit=audit
    )

    # -----------------------------------------------------
    # 5. Ensure unknown member exists
    # -----------------------------------------------------

    unknown_inserted = ensure_unknown_member(
        spark=spark,
        target_table=target_table,
        surrogate_key=surrogate_key,
        business_keys=business_keys,
        attribute_columns=ATTRIBUTE_COLUMNS,
        unknown_values=UNKNOWN_VALUES,
        batch_id=batch_id
    )

    # -----------------------------------------------------
    # Validate existing target keys before MERGE
    # -----------------------------------------------------

    target_df = spark.table(
        quote_table(target_table)
    )

    audit.run_check(
        config_id=config_id,
        target_table=target_table,
        check_name="PRE_MERGE_BUSINESS_KEY_VALIDATION",
        validator=lambda: validate_business_keys(
            target_df,
            business_keys
        )
    )

    audit.run_check(
        config_id=config_id,
        target_table=target_table,
        check_name="PRE_MERGE_SURROGATE_KEY_VALIDATION",
        validator=lambda: validate_business_keys(
            target_df,
            [surrogate_key]
        )
    )

    # -----------------------------------------------------
    # 7. Execute SCD Type 1
    # -----------------------------------------------------

    merge_result = load_scd_type1(
        spark=spark,
        source_df=source_df,
        target_table=target_table,
        business_keys=business_keys,
        surrogate_key=surrogate_key,
        attribute_columns=ATTRIBUTE_COLUMNS,
        batch_id=batch_id,
        unknown_business_key=unknown_business_key
    )

    # -----------------------------------------------------
    # 8. Capture execution statistics
    # -----------------------------------------------------

    target_df = spark.table(
        quote_table(target_table)
    )

    target_count = target_df.count()

    rows_inserted = (
        target_df
        .filter(
            F.col("ETLCreatedBatchID") == batch_id
        )
        .count()
    )

    rows_updated = (
        target_df
        .filter(
            (F.col("ETLModifiedBatchID") == batch_id)
            &
            (F.col("ETLCreatedBatchID") != batch_id)
        )
        .count()
    )

    # -----------------------------------------------------
    # 9. Validate target integrity after MERGE
    # -----------------------------------------------------

    audit.run_check(
        config_id=config_id,
        target_table=target_table,
        check_name="TARGET_BUSINESS_KEY_VALIDATION",
        validator=lambda: validate_business_keys(
            target_df,
            business_keys
        )
    )

    audit.run_check(
        config_id=config_id,
        target_table=target_table,
        check_name="TARGET_SURROGATE_KEY_VALIDATION",
        validator=lambda: validate_business_keys(
            target_df,
            [surrogate_key]
        )
    )

    # -----------------------------------------------------
    # 10. Validate source business key coverage
    # -----------------------------------------------------

    def validate_source_coverage():

        active_target_keys = (
            target_df
            .filter(F.col("IsDeleted") == False)
            .select(*business_keys)
        )

        missing_records = (
            source_df
            .select(*business_keys)
            .join(
                active_target_keys,
                on=business_keys,
                how="left_anti"
            )
        )

        if missing_records.limit(1).count() > 0:

            raise ValueError(
                "Source business keys missing from Gold target."
            )


    audit.run_check(
        config_id=config_id,
        target_table=target_table,
        check_name="SOURCE_TARGET_KEY_COVERAGE",
        validator=validate_source_coverage
    )

    # -----------------------------------------------------
    # 11. Return execution statistics
    # -----------------------------------------------------

    result = {
        "SourceTable": source_table,
        "TargetTable": target_table,
        "SourceCount": source_count,
        "TargetCount": target_count,
        "RowsInserted": rows_inserted,
        "RowsUpdated": rows_updated,
        "UnknownMemberInserted": unknown_inserted,
        "MergeResult": [
            row.asDict()
            for row in merge_result
        ],
        "Status": "SUCCESS"
    }

    print(result)

    print("DimRegion transformation completed")

    return result