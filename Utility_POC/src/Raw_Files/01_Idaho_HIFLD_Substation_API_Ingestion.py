# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Idaho Utility POC — public substation API ingestion
# MAGIC
# MAGIC **Goal:** read Idaho records from a public HIFLD-derived ArcGIS feature
# MAGIC layer, preserve the source records, and create a Delta staging table.
# MAGIC
# MAGIC The GIS source is a public HIFLD-derived mirror. It may be historical
# MAGIC or incomplete, and it includes transmission facilities and tap points.
# MAGIC This notebook does not claim the assets belong to Idaho Power.
# MAGIC
# MAGIC Execute once. The write deliberately refuses to replace an existing
# MAGIC table. No Azure credentials are needed for this public endpoint; however,
# MAGIC outbound network access must be allowed on your Databricks compute.

# COMMAND ----------

import json
import time
from datetime import datetime, timezone

import requests
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)

# HIFLD-derived U.S.-wide layer. Verify the endpoint and record quality for
# your POC before treating it as a current, authoritative inventory.
DEFAULT_ARCGIS_LAYER = (
    "https://services.arcgis.com/7ZWi1K9jN4pVNWq3/ArcGIS/rest/services/"
    "ALCOSAN___Community_Atlas_WFL1/FeatureServer/8"
)

# An independent public HIFLD-derived national layer. Its Object ID field is
# FID rather than OBJECTID, so the notebook discovers that from metadata.
FALLBACK_ARCGIS_LAYER = (
    "https://services.arcgis.com/HQ0xoN0EzDPBOEci/ArcGIS/rest/services/"
    "Substations/FeatureServer/0"
)

dbutils.widgets.text("arcgis_layer", DEFAULT_ARCGIS_LAYER, "Public ArcGIS feature layer")
dbutils.widgets.text("fallback_arcgis_layer", FALLBACK_ARCGIS_LAYER, "Alternative public layer")
dbutils.widgets.text("target_table", "poc_source.SubstationHIFLDRaw", "Delta table")
dbutils.widgets.text("page_size", "500", "API page size")

LAYER_URL = dbutils.widgets.get("arcgis_layer").rstrip("/")
FALLBACK_URL = dbutils.widgets.get("fallback_arcgis_layer").strip().rstrip("/")
TARGET_TABLE = dbutils.widgets.get("target_table").strip()
PAGE_SIZE = int(dbutils.widgets.get("page_size"))

if not (1 <= PAGE_SIZE <= 2000):
    raise ValueError("page_size must be between 1 and 2000")

# COMMAND ----------

session = requests.Session()
session.headers.update({"User-Agent": "UtilityDomainEducationalPOC/1.0"})


def arcgis_json(url, params):
    try:
        response = session.get(url, params=params, timeout=90)
        response.raise_for_status()
        result = response.json()
    except (requests.RequestException, ValueError) as exc:
        raise RuntimeError(
            "Could not read the public ArcGIS API. Check Databricks outbound "
            "access, source availability, and the layer URL."
        ) from exc

    if "error" in result:
        raise RuntimeError(f"ArcGIS API returned an error: {result['error']}")
    return result


def inspect_layer(url):
    """Check actual state values and the layer-specific object ID field."""
    metadata = arcgis_json(url, {"f": "json"})
    fields = metadata.get("fields", [])
    state_field = next(
        (field["name"] for field in fields if field["name"].lower() == "state"),
        None,
    )
    object_id_field = (
        metadata.get("objectIdField")
        or metadata.get("objectIdFieldName")
        or next(
            (field["name"] for field in fields
             if field.get("type") == "esriFieldTypeOID"),
            None,
        )
    )
    if not state_field or not object_id_field:
        raise RuntimeError("Layer has no STATE field or unique object ID field.")

    query_url = f"{url}/query"
    total = int(arcgis_json(query_url, {
        "where": "1=1", "returnCountOnly": "true", "f": "json"
    })["count"])

    # Fetch distinct source values, not a hardcoded list of assumed spellings.
    # This also explains why a seemingly valid STATE='ID' predicate may fail.
    try:
        distinct_states = arcgis_json(query_url, {
            "where": "1=1",
            "outFields": state_field,
            "returnDistinctValues": "true",
            "returnGeometry": "false",
            "f": "json",
        }).get("features", [])
        states = sorted({
            str(feature.get("attributes", {}).get(state_field, ""))
            for feature in distinct_states
            if feature.get("attributes", {}).get(state_field) is not None
        })
    except RuntimeError as exc:
        # Older services may not support DISTINCT. In that case, safely try
        # the usual case variants; none bypasses the Idaho state filter.
        print(f"Distinct-state query unsupported: {exc}")
        states = ["ID", "Id", "id"]
    print(f"Layer: {url}")
    print(f"Total records (all states): {total}")
    print(f"States reported/checked ({len(states)}): {states[:60]}")

    # Select the exact source value (including case/spacing) only after
    # matching its normalized form to Idaho's postal abbreviation.
    matches = [state for state in states if state.strip().upper() == "ID"]
    if not matches:
        print("No Idaho state code in this source. Trying another layer.")
        return None

    where = None
    count = 0
    for state in matches:
        escaped_state = state.replace("'", "''")
        candidate_where = f"{state_field} = '{escaped_state}'"
        candidate_count = int(arcgis_json(query_url, {
            "where": candidate_where, "returnCountOnly": "true", "f": "json"
        })["count"])
        if candidate_count > 0:
            where, count = candidate_where, candidate_count
            break
    print(f"Idaho filter: {where} -> {count} records")
    if count <= 0:
        print("State value exists but exact query found zero rows; trying another layer.")
        return None
    return {"url": url, "query_url": query_url, "where": where,
            "object_id_field": object_id_field, "count": count}


source_urls = list(dict.fromkeys(
    url for url in (LAYER_URL, FALLBACK_URL) if url
))
if not source_urls:
    raise ValueError("Provide at least one ArcGIS feature layer URL.")

source_info = None
diagnostic_errors = []
for source_url in source_urls:
    try:
        source_info = inspect_layer(source_url)
    except RuntimeError as exc:
        diagnostic_errors.append(f"{source_url}: {exc}")
        print(f"Source unavailable: {exc}")
    if source_info:
        break

if not source_info:
    raise RuntimeError(
        "Neither configured ArcGIS layer returned Idaho records. Review the "
        "printed state-value diagnostics and source errors. "
        + " | ".join(diagnostic_errors)
    )

LAYER_URL = source_info["url"]
QUERY_URL = source_info["query_url"]
WHERE = source_info["where"]
OBJECT_ID_FIELD = source_info["object_id_field"]
expected_count = source_info["count"]

print(f"Idaho records reported by API: {expected_count}")

features = []
offset = 0
max_pages = 40

for page in range(max_pages):
    result = arcgis_json(QUERY_URL, {
        "where": WHERE,
        "outFields": "*",
        "returnGeometry": "true",
        "outSR": 4326,
        "orderByFields": f"{OBJECT_ID_FIELD} ASC",
        "resultOffset": offset,
        "resultRecordCount": PAGE_SIZE,
        "f": "json"
    })

    batch = result.get("features", [])
    if not batch:
        break

    features.extend(batch)
    offset += len(batch)
    print(f"Page {page + 1}: {len(batch)} features; cumulative {offset}")

    if offset >= expected_count:
        break

    # Use modest, bounded API requests.
    time.sleep(0.25)
else:
    raise RuntimeError("Reached the configured page limit before the API finished.")

if len(features) != expected_count:
    raise RuntimeError(
        f"API count mismatch: expected {expected_count}, retrieved {len(features)}. "
        "Review pagination rather than writing an incomplete dataset."
    )

# COMMAND ----------


def safe_number(value):
    if value is None or str(value).strip() == "":
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


retrieved_at = datetime.now(timezone.utc)
records = []

for feature in features:
    # ArcGIS services vary in the capitalization of attribute names.
    attrs = {key.lower(): value for key, value in feature.get("attributes", {}).items()}
    geometry = feature.get("geometry") or {}

    latitude = safe_number(attrs.get("latitude"))
    longitude = safe_number(attrs.get("longitude"))
    if latitude is None:
        latitude = safe_number(geometry.get("y"))
    if longitude is None:
        longitude = safe_number(geometry.get("x"))

    object_id = attrs.get(OBJECT_ID_FIELD.lower())
    if object_id is None:
        raise RuntimeError(
            f"Source record has no {OBJECT_ID_FIELD}; cannot preserve its identity."
        )

    records.append((
        str(object_id),
        str(attrs.get("id")) if attrs.get("id") is not None else None,
        attrs.get("name"),
        attrs.get("state"),
        attrs.get("city"),
        attrs.get("county"),
        attrs.get("status"),
        attrs.get("type"),
        safe_number(attrs.get("max_volt")),
        safe_number(attrs.get("min_volt")),
        latitude,
        longitude,
        json.dumps(feature, ensure_ascii=False, sort_keys=True),
        LAYER_URL,
        retrieved_at,
    ))

schema = StructType([
    StructField("SourceObjectID", StringType(), False),
    StructField("SourceAssetID", StringType(), True),
    StructField("SourceName", StringType(), True),
    StructField("StateCode", StringType(), True),
    StructField("City", StringType(), True),
    StructField("County", StringType(), True),
    StructField("SourceStatus", StringType(), True),
    StructField("SourceSubstationType", StringType(), True),
    StructField("SourceMaxVoltageKV", DoubleType(), True),
    StructField("SourceMinVoltageKV", DoubleType(), True),
    StructField("Latitude", DoubleType(), True),
    StructField("Longitude", DoubleType(), True),
    StructField("RawFeatureJSON", StringType(), False),
    StructField("SourceLayerURL", StringType(), False),
    StructField("RetrievedAtUTC", TimestampType(), False),
])

raw_df = spark.createDataFrame(records, schema)

duplicate_ids = (
    raw_df.groupBy("SourceObjectID")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

assert raw_df.count() == expected_count
assert duplicate_ids == 0, "Duplicate ArcGIS source object IDs; check paging."

name_normalized = F.upper(F.trim(F.coalesce(F.col("SourceName"), F.lit(""))))
candidate_count = raw_df.filter(
    (F.length(name_normalized) > 2)
    & (~name_normalized.isin("TAP", "UNKNOWN", "NOT AVAILABLE", "N/A", "NONE"))
    & F.col("Latitude").between(-90, 90)
    & F.col("Longitude").between(-180, 180)
).count()

print("Raw Idaho rows:", expected_count)
print("Preliminary usable name + coordinate rows:", candidate_count)
display(raw_df.select("SourceObjectID", "SourceName", "SourceStatus", "Latitude", "Longitude").limit(15))

# COMMAND ----------

if spark.catalog.tableExists(TARGET_TABLE):
    raise RuntimeError(f"{TARGET_TABLE} already exists. Nothing was overwritten.")

raw_df.write.format("delta").mode("error").saveAsTable(TARGET_TABLE)

print(f"Created {TARGET_TABLE} with {spark.table(TARGET_TABLE).count()} rows")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from poc_source.substationhifldraw
# MAGIC where sourcename like '%A%'

# COMMAND ----------

# MAGIC %md
# MAGIC ### Validate Substations

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC WITH ValidSubstations AS
# MAGIC (
# MAGIC     SELECT
# MAGIC         UPPER(TRIM(SourceName)) AS SubstationName
# MAGIC     FROM poc_source.SubstationHIFLDRaw
# MAGIC     WHERE SourceName IS NOT NULL
# MAGIC       AND LENGTH(TRIM(SourceName)) > 2
# MAGIC       AND UPPER(TRIM(SourceName)) NOT IN
# MAGIC           ('TAP', 'UNKNOWN', 'NOT AVAILABLE', 'N/A', 'NONE')
# MAGIC       AND Latitude BETWEEN -90 AND 90
# MAGIC       AND Longitude BETWEEN -180 AND 180
# MAGIC )
# MAGIC SELECT
# MAGIC     COUNT(*) AS ValidSubstationRecords,
# MAGIC     COUNT(DISTINCT SubstationName) AS UniqueSubstationNames
# MAGIC FROM ValidSubstations;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CURRENT_CATALOG() AS CatalogName,
# MAGIC     CURRENT_SCHEMA() AS SchemaName;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workspace.poc_source;

# COMMAND ----------

