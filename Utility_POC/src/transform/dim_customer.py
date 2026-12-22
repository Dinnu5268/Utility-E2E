"""Gold customer dimension, called by the registered NB_04 handler."""
from pathlib import Path

from . import dim_customer_rules as rules
from .common.audit_utils import best_effort
from .common.dimension_loader import quote_table
from .common.hybrid_scd_loader import Policy, load_hybrid

POLICY = Policy(
    key=rules.BUSINESS_KEY,
    surrogate=rules.SURROGATE_KEY,
    corrections=rules.TYPE1_COLUMNS,
    tracked=rules.TYPE2_COLUMNS,
    first_date=rules.INITIAL_EFFECTIVE_DATE,
    change_time=rules.CHANGE_TIMESTAMP,
)

UNKNOWN = {
    rules.BUSINESS_KEY: "UNKNOWN",
    "CustomerName": "Unknown",
    "CustomerType": "Unknown",
    "CustomerStatus": "Unknown",
    "IsActive": False,
}


def run(spark, source_table, target_table, business_keys, surrogate_key, batch_id, config_id, audit):
    if list(business_keys) != [POLICY.key] or surrogate_key != POLICY.surrogate:
        raise ValueError("DimCustomer requires CustomerNumber and CustomerKey")
    if target_table.split(".")[-1].lower() != "dimcustomer":
        raise ValueError("Unexpected DimCustomer destination")
    source = spark.table(quote_table(source_table))
    rules.validate_source_columns(source.columns)
    if not spark.catalog.tableExists(target_table):
        path = Path(__file__).resolve().parents[1] / "ddl" / "gold" / "DimCustomer.sql"
        ddl = path.read_text(encoding="utf-8-sig").format(target_table=quote_table(target_table))
        try:
            spark.sql(ddl).collect()
        except Exception as exc:
            best_effort(lambda: audit.log_ddl(config_id, target_table, ddl, "FAILED", exc))
            raise
        audit.log_ddl(config_id, target_table, ddl, "SUCCESS")
    metrics = load_hybrid(spark, source, target_table, POLICY, batch_id, config_id, audit, UNKNOWN)
    return {"SourceTable": source_table, **metrics}
