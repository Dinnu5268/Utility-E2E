# Databricks notebook source
# Run manually from src/Raw_Files. Writes only a uniquely named DEV test table.
from pathlib import Path
import re
import sys
from uuid import uuid4

from pyspark.sql import functions as F

dbutils.widgets.text("source_code_path", "", "Absolute path to deployed src (optional)")
dbutils.widgets.text("test_schema", "workspace.dev_gold", "DEV catalog.schema")
location = dbutils.widgets.get("source_code_path").strip()
root = Path(location) if location else Path.cwd().parent
if not (root / "transform" / "dim_customer.py").is_file():
    raise ValueError("Set source_code_path to the absolute path of your deployed local bundle's src directory.")
schema = dbutils.widgets.get("test_schema").strip()
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*\.dev_gold", schema):
    raise ValueError("Only a DEV Gold schema is allowed for this test")
sys.path.insert(0, str(root))

from transform.dim_customer import POLICY, UNKNOWN
from transform.common.hybrid_scd_loader import load_hybrid
from transform.common.dimension_loader import quote_table

# COMMAND ----------

class CheckAudit:
    def run_check(self, config_id, target_table, check_name, verify):
        verify()
        print("PASS", check_name)


def expect(condition, description):
    if not condition:
        raise AssertionError(description)
    print("PASS", description)


def snapshot(email, city, modified):
    return spark.range(1).select(
        F.lit("TEST-001").alias("CustomerNumber"),
        *[F.lit(values.get(c)).cast(types[c]).alias(c) for c in POLICY.corrections + POLICY.tracked],
        F.lit(modified).cast("timestamp").alias("ModifiedDate"),
    ).withColumn("EmailAddress", F.lit(email)).withColumn("BillingCity", F.lit(city))


def run_case(email, city, modified, expected):
    result = load_hybrid(
        spark, snapshot(email, city, modified), table_name, POLICY, uuid4().hex, 0, CheckAudit(), UNKNOWN
    )
    observed = (result["RowsInserted"], result["RowsUpdated"], result["RowsExpired"])
    expect(observed == expected, f"(inserted, updated, expired) = {observed}, expected {expected}")


# COMMAND ----------

table_name = schema + ".scd_check_" + uuid4().hex
target_sql = quote_table(table_name)
template = (root / "ddl" / "gold" / "DimCustomer.sql").read_text(encoding="utf-8-sig")
if template.count("{target_table}") != 1:
    raise ValueError("Expected the parameterized customer DDL")
# Omit IF NOT EXISTS so an accidental collision never leads to cleanup of a pre-existing table.
ddl = template.format(target_table=target_sql).replace("CREATE TABLE IF NOT EXISTS", "CREATE TABLE", 1)
if f"CREATE TABLE {target_sql} (" not in ddl:
    raise ValueError("Unexpected customer DDL. Test aborted before writes.")
print("Temporary test destination", table_name)
spark.sql(ddl).collect()
try:
    types = {field.name: field.dataType for field in spark.table(table_name).schema}
    values = {"CustomerSinceDate": "2025-01-01", "CustomerName": "Synthetic Test",
              "IsActive": True, "CustomerStatus": "Active", "CustomerType": "Residential"}
    run_case("a@example.com", "Boise", "2026-01-01", (2, 0, 0))
    run_case("b@example.com", "Boise", "2026-02-01", (0, 1, 0))
    run_case("b@example.com", "Meridian", "2026-03-01", (1, 1, 1))
    run_case("c@example.com", "Nampa", "2026-04-01", (1, 2, 1))
    run_case("c@example.com", "Nampa", "2026-04-01", (0, 0, 0))
    rows = spark.sql(f"""SELECT CustomerKey, BillingCity, EmailAddress, IsCurrent,
            CAST(EffectiveFrom AS DATE) AS first_day, CAST(EffectiveTo AS DATE) AS end_day
        FROM {target_sql} WHERE CustomerKey <> -1 ORDER BY EffectiveFrom""").collect()
    expect(len(rows) == 3 and len({r.CustomerKey for r in rows}) == 3, "Three unique customer versions")
    expect([r.BillingCity for r in rows] == ["Boise", "Meridian", "Nampa"], "City history")
    expect(all(r.EmailAddress == "c@example.com" for r in rows), "Email corrected on every version")
    expect([r.IsCurrent for r in rows] == [False, False, True], "One current version")
    expect([str(r.first_day) for r in rows] == ["2025-01-01", "2026-03-01", "2026-04-01"], "Start dates")
    expect([str(r.end_day) for r in rows] == ["2026-03-01", "2026-04-01", "None"], "End dates")
    print("PASS | Hybrid SCD Delta checks")
finally:
    spark.sql(f"DROP TABLE {target_sql}").collect()
    print("Removed test table", table_name)
