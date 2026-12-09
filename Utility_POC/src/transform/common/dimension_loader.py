"""Reusable Gold dimension loading utilities."""

import re
import uuid

from functools import reduce
from operator import or_, and_

from pyspark.sql import functions as F
from pyspark.sql.types import StringType


IDENTIFIER_PATTERN = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*$"
)


def quote_identifier(identifier):

    if not IDENTIFIER_PATTERN.fullmatch(identifier):
        raise ValueError(
            f"Invalid SQL identifier: {identifier}"
        )

    return f"`{identifier}`"


def quote_table(table_name):

    parts = table_name.split(".")

    if len(parts) != 3:
        raise ValueError(
            f"Expected catalog.schema.table: {table_name}"
        )

    return ".".join(
        quote_identifier(part)
        for part in parts
    )

def validate_business_keys(
    df,
    business_keys,
    unknown_business_key=None
):

    if not business_keys:
        raise ValueError(
            "At least one business key is required."
        )

    missing_columns = set(business_keys) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"Missing business key columns: {missing_columns}"
        )

    if df.limit(1).count() == 0:
        raise ValueError(
            "Source dataset is empty."
        )

    invalid_conditions = []

    for key in business_keys:

        condition = F.col(key).isNull()

        if isinstance(df.schema[key].dataType, StringType):
            condition = (
                condition |
                (F.trim(F.col(key)) == "")
            )

        invalid_conditions.append(condition)

    invalid_key_condition = reduce(
        or_,
        invalid_conditions
    )

    if df.filter(invalid_key_condition).limit(1).count() > 0:
        raise ValueError(
            f"NULL or blank business keys found: {business_keys}"
        )

    duplicates = (
        df.groupBy(*business_keys)
        .agg(F.count("*").alias("_RecordCount"))
        .filter(F.col("_RecordCount") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError(
            f"Duplicate business keys found: {business_keys}"
        )

    # Protect the reserved unknown business key
    if unknown_business_key is not None:

        if set(unknown_business_key) != set(business_keys):
            raise ValueError(
                "Unknown member must specify all business keys."
            )

        reserved_conditions = []

        for key in business_keys:

            value = unknown_business_key[key]

            if isinstance(df.schema[key].dataType, StringType):
                condition = (
                    F.upper(F.trim(F.col(key))) ==
                    F.lit(str(value).strip().upper())
                )
            else:
                condition = F.col(key).eqNullSafe(F.lit(value))

            reserved_conditions.append(condition)

        reserved_condition = reduce(
            and_,
            reserved_conditions
        )

        if df.filter(reserved_condition).limit(1).count() > 0:
            raise ValueError(
                "Source contains a reserved unknown business key."
            )

def add_hash_value(df, attribute_columns):

    if not attribute_columns:
        raise ValueError(
            "Hash attribute columns are required."
        )

    missing_columns = (
        set(attribute_columns) - set(df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing hash columns: {missing_columns}"
        )

    return df.withColumn(
        "HashValue",
        F.sha2(
            F.to_json(
                F.struct(
                    *[
                        F.col(column)
                        for column in attribute_columns
                    ]
                ),
                options={"ignoreNullFields": "false"}
            ),
            256
        )
    )

def load_scd_type1(
    spark,
    source_df,
    target_table,
    business_keys,
    surrogate_key,
    attribute_columns,
    batch_id,
    unknown_business_key=None
):

    # -----------------------------------------------------
    # 1. Validate configuration
    # -----------------------------------------------------

    target = quote_table(target_table)

    quote_identifier(surrogate_key)

    if not batch_id:
        raise ValueError("Batch ID is required.")

    source_columns = business_keys + attribute_columns

    reserved_columns = {
        surrogate_key,
        "HashValue",
        "IsDeleted",
        "ETLCreatedDate",
        "ETLCreatedBatchID",
        "ETLModifiedDate",
        "ETLModifiedBatchID"
    }

    if len(set(source_columns)) != len(source_columns):
        raise ValueError("Duplicate configured columns.")

    if reserved_columns.intersection(source_columns):
        raise ValueError(
            "Source columns overlap with reserved Gold columns."
        )

    for column in source_columns:
        quote_identifier(column)

    source = source_df.select(*source_columns)

    # -----------------------------------------------------
    # 2. Validate source business keys
    # -----------------------------------------------------

    validate_business_keys(
        source,
        business_keys,
        unknown_business_key
    )

    # -----------------------------------------------------
    # 3. Generate hash and audit values
    # -----------------------------------------------------

    source = (
        add_hash_value(source, attribute_columns)
        .withColumn("_BatchID", F.lit(str(batch_id)))
    )

    # -----------------------------------------------------
    # 4. Register a unique temporary source view
    # -----------------------------------------------------

    temp_view = f"scd1_source_{uuid.uuid4().hex}"

    source.createOrReplaceTempView(temp_view)

    # -----------------------------------------------------
    # 5. Generate dynamic business key join
    # -----------------------------------------------------

    join_condition = " AND ".join(
        f"TGT.{quote_identifier(key)} = "
        f"SRC.{quote_identifier(key)}"
        for key in business_keys
    )

    # -----------------------------------------------------
    # 6. Generate update columns
    # -----------------------------------------------------

    update_columns = [
        f"TGT.{quote_identifier(column)} = "
        f"SRC.{quote_identifier(column)}"
        for column in attribute_columns
    ]

    update_columns.extend([
        "TGT.HashValue = SRC.HashValue",
        "TGT.IsDeleted = FALSE",
        "TGT.ETLModifiedDate = CURRENT_TIMESTAMP()",
        "TGT.ETLModifiedBatchID = SRC._BatchID"
    ])

    # -----------------------------------------------------
    # 7. Generate insert columns and values
    # -----------------------------------------------------

    insert_columns = [
        quote_identifier(column)
        for column in source_columns
    ]

    insert_values = [
        f"SRC.{quote_identifier(column)}"
        for column in source_columns
    ]

    insert_columns.extend([
        "HashValue",
        "IsDeleted",
        "ETLCreatedDate",
        "ETLCreatedBatchID",
        "ETLModifiedDate",
        "ETLModifiedBatchID"
    ])

    insert_values.extend([
        "SRC.HashValue",
        "FALSE",
        "CURRENT_TIMESTAMP()",
        "SRC._BatchID",
        "CURRENT_TIMESTAMP()",
        "SRC._BatchID"
    ])

    # -----------------------------------------------------
    # 8. Build Delta MERGE statement
    # -----------------------------------------------------

    merge_sql = f"""
        MERGE INTO {target} AS TGT

        USING {quote_identifier(temp_view)} AS SRC

        ON {join_condition}

        WHEN MATCHED AND
        (
            NOT (TGT.HashValue <=> SRC.HashValue)
            OR TGT.IsDeleted = TRUE
        )

        THEN UPDATE SET
            {", ".join(update_columns)}

        WHEN NOT MATCHED THEN

        INSERT
        (
            {", ".join(insert_columns)}
        )

        VALUES
        (
            {", ".join(insert_values)}
        )
    """

    # -----------------------------------------------------
    # 9. Execute MERGE and clean up
    # -----------------------------------------------------

    try:

        print(f"Executing SCD Type 1: {target_table}")

        result = spark.sql(merge_sql).collect()

        print(f"SCD Type 1 completed: {target_table}")

        return result

    finally:

        spark.catalog.dropTempView(temp_view)

def ensure_unknown_member(
    spark,
    target_table,
    surrogate_key,
    business_keys,
    attribute_columns,
    unknown_values,
    batch_id
):

    # -----------------------------------------------------
    # 1. Validate configuration
    # -----------------------------------------------------

    target = quote_table(target_table)

    source_columns = business_keys + attribute_columns

    for column in source_columns + [surrogate_key]:
        quote_identifier(column)

    if set(unknown_values) != set(source_columns):
        raise ValueError(
            "Unknown member must specify all business "
            "key and attribute columns."
        )

    if not batch_id:
        raise ValueError("Batch ID is required.")

    unknown_key = -1

    target_df = spark.table(target)

    # -----------------------------------------------------
    # 2. Verify existing unknown member
    # -----------------------------------------------------

    key_conditions = []

    for key in business_keys:

        value = unknown_values[key]

        if value is None:
            raise ValueError(
                "Unknown business keys cannot be NULL."
            )

        if isinstance(
            target_df.schema[key].dataType,
            StringType
        ):
            condition = (
                F.upper(F.trim(F.col(key))) ==
                F.lit(str(value).strip().upper())
            )
        else:
            condition = F.col(key).eqNullSafe(F.lit(value))

        key_conditions.append(condition)

    reserved_condition = reduce(and_, key_conditions)

    existing = (
        target_df
        .filter(
            (F.col(surrogate_key) == unknown_key)
            | reserved_condition
        )
        .select(surrogate_key, *business_keys)
        .limit(2)
        .collect()
    )

    if existing:

        if (
            len(existing) == 1
            and existing[0][surrogate_key] == unknown_key
            and all(
                existing[0][key] == unknown_values[key]
                for key in business_keys
            )
        ):
            print(
                f"Unknown member already exists: "
                f"{target_table}"
            )

            return False

        raise ValueError(
            f"Conflicting unknown member found: "
            f"{target_table}"
        )

    # -----------------------------------------------------
    # 3. Prepare unknown member
    # -----------------------------------------------------

    unknown_df = spark.range(1).select(

        F.lit(unknown_key)
        .cast("bigint")
        .alias(surrogate_key),

        *[
            F.lit(unknown_values[column])
            .cast(target_df.schema[column].dataType)
            .alias(column)

            for column in source_columns
        ]
    )

    unknown_df = (
        add_hash_value(unknown_df, attribute_columns)
        .withColumn("IsDeleted", F.lit(False))
        .withColumn(
            "ETLCreatedDate",
            F.current_timestamp()
        )
        .withColumn(
            "ETLModifiedDate",
            F.current_timestamp()
        )
        .withColumn(
            "ETLCreatedBatchID",
            F.lit(str(batch_id))
        )
        .withColumn(
            "ETLModifiedBatchID",
            F.lit(str(batch_id))
        )
    )

    # -----------------------------------------------------
    # 4. Generate insert columns
    # -----------------------------------------------------

    insert_columns = [
        surrogate_key,
        *source_columns,
        "HashValue",
        "IsDeleted",
        "ETLCreatedDate",
        "ETLCreatedBatchID",
        "ETLModifiedDate",
        "ETLModifiedBatchID"
    ]

    column_list = ", ".join(
        quote_identifier(column)
        for column in insert_columns
    )

    value_list = ", ".join(
        f"SRC.{quote_identifier(column)}"
        for column in insert_columns
    )

    # -----------------------------------------------------
    # 5. Insert unknown member
    # -----------------------------------------------------

    temp_view = f"unknown_member_{uuid.uuid4().hex}"

    unknown_df.createOrReplaceTempView(temp_view)

    try:

        spark.sql(f"""
            MERGE INTO {target} AS TGT

            USING {quote_identifier(temp_view)} AS SRC

            ON TGT.{quote_identifier(surrogate_key)}
             = SRC.{quote_identifier(surrogate_key)}

            WHEN NOT MATCHED THEN

            INSERT ({column_list})

            VALUES ({value_list})
        """).collect()

        print(
            f"Unknown member created: {target_table}"
        )

        return True

    finally:

        spark.catalog.dropTempView(temp_view)