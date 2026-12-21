from pyspark.sql import functions as F

from .dimension_loader import (
    quote_identifier,
    validate_business_keys
)


def resolve_surrogate_key(
    source_df,
    dimension_df,
    source_business_key,
    dimension_business_key,
    dimension_surrogate_key,
    output_column=None
):
    """
    Resolve a source business key against an SCD Type 1
    dimension and retrieve its surrogate key.

    Only non-deleted dimension records are considered.
    Unmatched source records cause the load to fail.
    """

    output_column = output_column or dimension_surrogate_key

    # Validate required source columns
    if source_business_key not in source_df.columns:
        raise ValueError(
            f"Missing source column: {source_business_key}"
        )

    # Validate required dimension columns
    required_columns = {
        dimension_business_key,
        dimension_surrogate_key,
        "IsDeleted"
    }

    missing_columns = (
        required_columns - set(dimension_df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing dimension columns: {missing_columns}"
        )

    # Prevent accidental overwriting of an existing column
    if output_column.lower() in {
        column.lower() for column in source_df.columns
    }:
        raise ValueError(
            f"Output column already exists: {output_column}"
        )

    # Prevent implicit business key type conversions
    if (
        source_df.schema[source_business_key].dataType
        != dimension_df.schema[dimension_business_key].dataType
    ):
        raise ValueError(
            f"Business key data type mismatch: "
            f"{source_business_key} and "
            f"{dimension_business_key}"
        )

    # Retrieve valid dimension members.
    # IsActive is intentionally not used as a filter.
    lookup_df = (
        dimension_df
        .filter(F.col("IsDeleted") == F.lit(False))
        .select(
            dimension_business_key,
            dimension_surrogate_key
        )
    )

    # Prevent ambiguous lookups and join fan-out
    validate_business_keys(
        lookup_df,
        [dimension_business_key]
    )

    validate_business_keys(
        lookup_df,
        [dimension_surrogate_key]
    )

    # Exclude the reserved unknown member
    lookup_df = lookup_df.filter(
        F.col(dimension_surrogate_key) != F.lit(-1)
    )

    # Resolve the surrogate key
    result_df = (
        source_df.alias("src")
        .join(
            lookup_df.alias("dim"),
            F.col(
                f"src.{quote_identifier(source_business_key)}"
            ) == F.col(
                f"dim.{quote_identifier(dimension_business_key)}"
            ),
            "left"
        )
        .select(
            *[
                F.col(f"src.{quote_identifier(column)}")
                for column in source_df.columns
            ],
            F.col(
                f"dim.{quote_identifier(dimension_surrogate_key)}"
            ).alias(output_column)
        )
    )

    # Identify unresolved foreign keys
    unmatched_df = result_df.filter(
        F.col(output_column).isNull()
    )

    unmatched_count = unmatched_df.count()

    if unmatched_count > 0:

        sample_keys = [
            row[source_business_key]
            for row in (
                unmatched_df
                .select(source_business_key)
                .distinct()
                .limit(10)
                .collect()
            )
        ]

        raise ValueError(
            f"Surrogate key resolution failed for "
            f"{output_column}. "
            f"Unmatched records: {unmatched_count}. "
            f"Sample business keys: {sample_keys}"
        )

    return result_df