# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Idaho Utility POC — build 200 substations and 800 feeders
# MAGIC
# MAGIC **Inputs:**
# MAGIC - Existing `poc_source.Region` (the five validated POC regions)
# MAGIC - Public `poc_source.SubstationHIFLDRaw` created by notebook 01
# MAGIC - `Idaho_GIS_Feeder_Reference.json` exported from the attached PBIX model
# MAGIC
# MAGIC **Important data-lineage boundary:**
# MAGIC - The 808 feeder codes and their four-letter station prefixes come from
# MAGIC   the feeder report. The first four characters are also used as a
# MAGIC   calculated Substation key in the Bottom Feeders report.
# MAGIC - The public HIFLD names and coordinates are real-source attributes.
# MAGIC - **Pairing a four-letter station code with a HIFLD asset is simulated.**
# MAGIC   Assigning a POC region is also simulated. These are NOT verified Idaho
# MAGIC   Power topology or GIS relationships. Do not use them operationally.
# MAGIC - Nine extra feeder business keys are synthesized to reach exactly 800.
# MAGIC
# MAGIC Outputs use separate table names so existing `Substation` data is safe.

# COMMAND ----------

from collections import Counter
from datetime import datetime, timezone
import random
import re

from pyspark.sql import functions as F, Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    BooleanType, TimestampType
)

dbutils.widgets.text("region_table", "poc_source.Region", "Validated Region source")
dbutils.widgets.text("hifld_table", "poc_source.SubstationHIFLDRaw", "HIFLD raw source")
dbutils.widgets.text(
    "feeder_reference_path",
    "/Volumes/workspace/poc_source/landing/Idaho_GIS_Feeder_Reference.json",
    "PBIX feeder reference JSON file"
)
dbutils.widgets.text("substation_table", "poc_source.SubstationHybridPOC", "POC Substation table")
dbutils.widgets.text("feeder_table", "poc_source.FeederHybridPOC", "POC Feeder table")

REGION_TABLE = dbutils.widgets.get("region_table")
HIFLD_TABLE = dbutils.widgets.get("hifld_table")
FEEDER_REFERENCE_PATH = (
    "/Volumes/workspace/poc_source/landing/"
    "Idaho_GIS_Feeder_Reference.json"
)
SUBSTATION_TABLE = dbutils.widgets.get("substation_table")
FEEDER_TABLE = dbutils.widgets.get("feeder_table")

SUBSTATION_TARGET = 200
FEEDER_TARGET = 800
SEED = 42

if SUBSTATION_TABLE == FEEDER_TABLE:
    raise ValueError("Substation and feeder targets must differ.")

# COMMAND ----------

# Read and validate the five existing source regions. We use business keys,
# not surrogate RegionID values (those are for DimRegion later).
regions = ( spark.table(REGION_TABLE)
    .filter(F.col("IsActive") == True)
    .select("RegionCode", "RegionName")
    .orderBy("RegionCode")
    .collect()
)

assert len(regions) == 5, "Exactly five active POC regions are required."
assert len({r.RegionCode for r in regions}) == len(regions), "Duplicate RegionCode."

# The PBIX model contains 808 distinct GIS feeder business keys. Collecting
# these ~800 strings locally is appropriate for this small reference file.
seed_df = spark.read.option("multiLine", "true").json(FEEDER_REFERENCE_PATH)
feeder_codes = [
    r.FeederCode
    for r in seed_df.select(F.explode("feeder_codes").alias("FeederCode")).collect()
]

assert len(feeder_codes) == len(set(feeder_codes)), "Duplicate feeder codes in reference."
assert all(re.fullmatch(r"[A-Z]{4}[1-4][0-9]", c) for c in feeder_codes), \
    "Unexpected feeder code pattern."

prefix_counts = Counter(code[:4] for code in feeder_codes)
assert len(prefix_counts) >= SUBSTATION_TARGET, "Not enough source station codes."

# Deterministically keep the 200 station codes that preserve the most source
# feeder codes. With the supplied PBIX, this retains 791 source feeder codes.
station_codes = [
    code for code, _ in sorted(
        prefix_counts.items(), key=lambda item: (-item[1], item[0])
    )[:SUBSTATION_TARGET]
]
station_set = set(station_codes)

source_feeders = sorted(code for code in feeder_codes if code[:4] in station_set)
print("Station codes selected:", len(station_codes))
print("PBIX feeder codes retained:", len(source_feeders))

if len(source_feeders) > FEEDER_TARGET:
    raise RuntimeError("More source feeders than target; adjust station selection.")

# COMMAND ----------

# Select 200 unique public-name candidates, preserving the HIFLD source ID.
# Generic TAP rows and invalid coordinates are excluded. Distinct NAME is a
# POC convention; different physical assets can legitimately share a name.
raw = spark.table(HIFLD_TABLE)

clean = (
    raw
    .withColumn(
        "NormalizedName",
        F.upper(F.trim(F.regexp_replace("SourceName", r"\s+", " ")))
    )
    .filter(F.col("NormalizedName").isNotNull())
    .filter(F.length("NormalizedName") > 2)
    .filter(~F.col("NormalizedName").isin(
        "TAP", "UNKNOWN", "NOT AVAILABLE", "N/A", "NONE"
    ))
    .filter(F.col("Latitude").between(-90, 90))
    .filter(F.col("Longitude").between(-180, 180))
    .withColumn(
        "OperatingPreference",
        F.when(
            F.upper(F.coalesce(F.col("SourceStatus"), F.lit("")))
             .isin("OPERATING", "IN SERVICE", "ACTIVE"),
            F.lit(0)
        ).otherwise(F.lit(1))
    )
)

dedup_window = Window.partitionBy("NormalizedName").orderBy(
    F.col("OperatingPreference").asc(), F.col("SourceObjectID").asc()
)

unique_candidates = (
    clean
    .withColumn("NameRank", F.row_number().over(dedup_window))
    .filter(F.col("NameRank") == 1)
)

candidate_count = unique_candidates.count()
print("Distinct named HIFLD candidates with coordinates:", candidate_count)

if candidate_count < SUBSTATION_TARGET:
    raise RuntimeError(
        f"Only {candidate_count} usable distinct HIFLD names. "
        "Review additional public records instead of inventing real names."
    )

public_assets = (
    unique_candidates
    .orderBy("NormalizedName", "SourceObjectID")
    .limit(SUBSTATION_TARGET)
    .select(
        "SourceObjectID", "SourceName", "Latitude", "Longitude",
        "SourceStatus", "SourceSubstationType",
        "SourceMaxVoltageKV", "SourceMinVoltageKV"
    )
    .collect()
)

assert len(public_assets) == SUBSTATION_TARGET

# COMMAND ----------

rng = random.Random(SEED)
generated_at = datetime.now(timezone.utc)
voltage_choices = [(69.0, 12.47), (115.0, 13.8), (138.0, 34.5)]

substation_records = []
for index, (station_code, public_asset) in enumerate(zip(station_codes, public_assets)):
    region_code = regions[index % len(regions)].RegionCode
    primary_voltage, secondary_voltage = rng.choice(voltage_choices)

    substation_records.append((
        station_code,
        public_asset.SourceName,
        region_code,
        "POC Distribution (simulated)",
        primary_voltage,
        secondary_voltage,
        round(rng.uniform(10, 80), 2),
        public_asset.Latitude,
        public_asset.Longitude,
        True,
        generated_at,
        generated_at,
        public_asset.SourceObjectID,
        public_asset.SourceStatus,
        public_asset.SourceSubstationType,
        public_asset.SourceMaxVoltageKV,
        public_asset.SourceMinVoltageKV,
        "Public HIFLD-derived name and coordinates",
        "Synthetic code-to-public-name assignment",
        "Synthetic POC region assignment",
        "Synthetic POC electrical attributes"
    ))

substation_schema = StructType([
    StructField("SubstationCode", StringType(), False),
    StructField("SubstationName", StringType(), False),
    StructField("RegionCode", StringType(), False),
    StructField("SubstationType", StringType(), False),
    StructField("PrimaryVoltageKV", DoubleType(), False),
    StructField("SecondaryVoltageKV", DoubleType(), False),
    StructField("CapacityMVA", DoubleType(), False),
    StructField("Latitude", DoubleType(), False),
    StructField("Longitude", DoubleType(), False),
    StructField("IsActive", BooleanType(), False),
    StructField("CreatedDate", TimestampType(), False),
    StructField("ModifiedDate", TimestampType(), False),
    StructField("HIFLDSourceObjectID", StringType(), False),
    StructField("HIFLDSourceStatus", StringType(), True),
    StructField("HIFLDSubstationType", StringType(), True),
    StructField("HIFLDMaxVoltageKV", DoubleType(), True),
    StructField("HIFLDMinVoltageKV", DoubleType(), True),
    StructField("NameAndLocationSource", StringType(), False),
    StructField("NameCodeAssociationType", StringType(), False),
    StructField("RegionAssociationType", StringType(), False),
    StructField("ElectricalAttributesSource", StringType(), False)
])

substation_df = spark.createDataFrame(substation_records, substation_schema)

# COMMAND ----------

# Preserve all 791 selected PBIX feeder codes. Generate the minimum number
# of additional codes, adhering to the same four-letter + 2-digit pattern.
all_feeders = set(source_feeders)
synthetic_feeders = []

for station_code in station_codes:
    if len(all_feeders) >= FEEDER_TARGET:
        break
    for circuit in range(1, 5):
        for position in range(0, 10):
            candidate = f"{station_code}{circuit}{position}"
            if candidate not in all_feeders:
                synthetic_feeders.append(candidate)
                all_feeders.add(candidate)
                break
        else:
            continue
        break

assert len(all_feeders) == FEEDER_TARGET, "Unable to reach 800 unique feeder codes."

station_to_region = {
    row[0]: row[2] for row in substation_records
}

feeder_records = []
for code in sorted(all_feeders):
    feeder_records.append((
        code,
        code,
        code[:4],
        station_to_region[code[:4]],
        12.47 if int(code[-2]) <= 2 else 34.5,
        True,
        generated_at,
        generated_at,
        "PBIX GIS feeder code" if code in source_feeders else "Synthetic POC feeder code",
        "First four characters of feeder business key",
        "Synthetic region inherited from POC substation"
    ))

feeder_schema = StructType([
    StructField("FeederCode", StringType(), False),
    StructField("FeederName", StringType(), False),
    StructField("SubstationCode", StringType(), False),
    StructField("RegionCode", StringType(), False),
    StructField("NominalVoltageKV", DoubleType(), False),
    StructField("IsActive", BooleanType(), False),
    StructField("CreatedDate", TimestampType(), False),
    StructField("ModifiedDate", TimestampType(), False),
    StructField("FeederCodeSource", StringType(), False),
    StructField("StationCodeMappingRule", StringType(), False),
    StructField("RegionMappingType", StringType(), False)
])

feeder_df = spark.createDataFrame(feeder_records, feeder_schema)

# COMMAND ----------

# Validate all generated tables BEFORE performing any write.
assert substation_df.count() == SUBSTATION_TARGET
assert feeder_df.count() == FEEDER_TARGET
assert substation_df.select("SubstationCode").distinct().count() == SUBSTATION_TARGET
assert feeder_df.select("FeederCode").distinct().count() == FEEDER_TARGET

assert (
    feeder_df.join(
        substation_df.select("SubstationCode"),
        "SubstationCode", "left_anti"
    ).count() == 0
), "Invalid feeder-to-substation foreign keys"

assert (
    substation_df.join(
        spark.table(REGION_TABLE).select("RegionCode").distinct(),
        "RegionCode", "left_anti"
    ).count() == 0
), "Invalid substation-to-region foreign keys"

print("Substation rows:", substation_df.count())
print("Feeder rows:", feeder_df.count())
print("PBIX-sourced feeder codes:", len(source_feeders))
print("Synthetic feeder codes:", len(synthetic_feeders))
display(substation_df.groupBy("RegionCode").count().orderBy("RegionCode"))
display(feeder_df.groupBy("RegionCode").count().orderBy("RegionCode"))

# Do not silently replace the earlier POC tables.
existing = [
    table for table in [SUBSTATION_TABLE, FEEDER_TABLE]
    if spark.catalog.tableExists(table)
]
if existing:
    raise RuntimeError(f"Targets already exist: {existing}. Nothing was overwritten.")

substation_df.write.format("delta").mode("error").saveAsTable(SUBSTATION_TABLE)
feeder_df.write.format("delta").mode("error").saveAsTable(FEEDER_TABLE)

print(f"Created {SUBSTATION_TABLE} and {FEEDER_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Feeder Validation
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS InvalidFeederReferences
# MAGIC FROM workspace.poc_source.FeederHybridPOC F
# MAGIC LEFT JOIN workspace.poc_source.SubstationHybridPOC S
# MAGIC     ON F.SubstationCode = S.SubstationCode
# MAGIC WHERE S.SubstationCode IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     RegionCode,
# MAGIC     COUNT(*) AS SubstationCount
# MAGIC FROM workspace.poc_source.SubstationHybridPOC
# MAGIC GROUP BY RegionCode
# MAGIC ORDER BY RegionCode;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT b.feedername, b.SubstationCode,a.SubstationName FROM poc_source.FeederMappedPOC b
# MAGIC INNER JOIN poc_source.SubstationArcGISEnrichedPOC a
# MAGIC on a.SubstationCode = b.SubstationCode

# COMMAND ----------

