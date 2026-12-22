"""Delta hybrid dimension loader. One stable, ordered snapshot and one writer per run.

Use a single string business key and a BIGINT BY DEFAULT identity. No implicit
deletes or out-of-order history repairs. Version intervals are [from, to).
Source must be deterministic and stable across preflight, merge and verification.
"""
from dataclasses import dataclass
import re
from uuid import uuid4


@dataclass(frozen=True)
class Policy:
    key: str
    surrogate: str
    corrections: tuple
    tracked: tuple
    first_date: str
    change_time: str

    def __post_init__(self):
        attrs = (self.key, self.surrogate, *self.corrections, *self.tracked)
        names = (*attrs, self.first_date, self.change_time)
        if any(not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]*", n) for n in names):
            raise ValueError("Invalid column identifier")
        if not self.tracked or len({n.lower() for n in attrs}) != len(attrs):
            raise ValueError("Provide disjoint key and attribute lists with at least one Type 2 field")
        if set(map(str.lower, attrs)) & set(map(str.lower, TECH)):
            raise ValueError("Business columns cannot overlap the technical columns")

    @property
    def business(self):
        return (self.key, *self.corrections, *self.tracked)


TECH = ("EffectiveFrom", "EffectiveTo", "IsCurrent", "HashValue", "ETLCreatedDate",
        "ETLCreatedBatchID", "ETLModifiedDate", "ETLModifiedBatchID", "IsDeleted")


def _different(cols, left="t", right="s"):
    return " OR ".join(f"NOT ({left}.`{c}` <=> {right}.`{c}`)" for c in cols) or "FALSE"


def _digest(p):
    fields = ", ".join(f"'{c}', `{c}`" for c in p.tracked)
    return f"sha2(to_json(named_struct({fields}), map('ignoreNullFields','false')), 256)"


def _history_check(target, p):
    k, sk = p.key, p.surrogate
    return f"""
    WITH h AS (
      SELECT *, COUNT(*) OVER (PARTITION BY `{sk}`) AS _copies,
             COUNT_IF(IsCurrent) OVER (PARTITION BY `{k}`) AS _open,
             LEAD(EffectiveFrom) OVER (PARTITION BY `{k}` ORDER BY EffectiveFrom, `{sk}`) AS _next
      FROM {target}
    )
    SELECT COUNT(*) AS issues FROM h
    WHERE `{sk}` IS NULL OR _copies <> 1 OR _open <> 1
       OR `{k}` IS NULL OR TRIM(`{k}`) = '' OR IsDeleted
       OR (`{sk}` = -1 AND (`{k}` <> 'UNKNOWN' OR NOT IsCurrent))
       OR (`{sk}` <> -1 AND (UPPER(TRIM(`{k}`)) = 'UNKNOWN' OR `{sk}` <= 0))
       OR EffectiveFrom IS NULL OR IsCurrent IS NULL
       OR (IsCurrent AND (EffectiveTo IS NOT NULL OR _next IS NOT NULL))
       OR (NOT IsCurrent AND (EffectiveTo IS NULL OR EffectiveTo <= EffectiveFrom
                               OR _next IS NULL OR EffectiveTo <> _next))
    """


def _stage(src, target, p):
    # The closing row matches exactly one old surrogate. The new version has
    # no matching surrogate. Historical rows receive Type 1 corrections only.
    k, sk = p.key, p.surrogate
    changed = "(t.HashValue <> s._hash)"
    correction = _different(p.corrections)
    return f"""
    SELECT s.*, t.`{sk}` AS _match,
           CASE WHEN t.`{sk}` IS NULL THEN 'NEW'
                WHEN t.IsCurrent AND {changed} THEN 'CLOSE'
                ELSE 'CORRECT' END AS _action
    FROM {src} s LEFT JOIN {target} t ON t.`{k}` = s.`{k}`
    WHERE t.`{sk}` IS NULL OR (t.IsCurrent AND {changed}) OR ({correction})
    UNION ALL
    SELECT s.*, CAST(NULL AS BIGINT) AS _match, 'VERSION' AS _action
    FROM {src} s JOIN {target} t ON t.`{k}` = s.`{k}` AND t.IsCurrent
    WHERE {changed}
    """


def _merge(src, target, p):
    updates = [f"`{c}` = s.`{c}`" for c in p.corrections]
    updates += ["ETLModifiedDate = current_timestamp()", "ETLModifiedBatchID = s._batch"]
    changes = ", ".join(updates)
    cols = ", ".join(f"`{c}`" for c in (*p.business, *TECH))
    values = ", ".join(f"s.`{c}`" for c in p.business)
    return f"""
    MERGE INTO {target} AS t USING ({_stage(src, target, p)}) AS s
    ON t.`{p.surrogate}` = s._match
    WHEN MATCHED AND s._action = 'CLOSE' THEN UPDATE SET
        {changes}, EffectiveTo = s._changed, IsCurrent = FALSE
    WHEN MATCHED AND s._action = 'CORRECT' THEN UPDATE SET {changes}
    WHEN NOT MATCHED AND s._action IN ('NEW','VERSION') THEN INSERT ({cols})
    VALUES ({values}, CASE WHEN s._action = 'NEW' THEN s._first ELSE s._changed END,
            NULL, TRUE, s._hash, current_timestamp(), s._batch, current_timestamp(), s._batch, FALSE)
    """


def _source_check(src, target, p):
    k = p.key
    return f"""
    WITH numbered AS (
      SELECT *, COUNT(*) OVER (PARTITION BY `{k}`) AS _n FROM {src}
    )
    SELECT COUNT(*) AS issues FROM numbered s
    LEFT JOIN {target} t ON t.`{k}` = s.`{k}` AND t.IsCurrent
    WHERE s._n <> 1 OR s.`{k}` IS NULL OR TRIM(s.`{k}`) = ''
       OR UPPER(TRIM(s.`{k}`)) = 'UNKNOWN' OR s._first IS NULL OR s._changed IS NULL
       OR s._first > s._changed OR s._changed < t.EffectiveFrom
       OR (s._hash <> t.HashValue AND s._changed <= t.EffectiveFrom)
    """


def load_hybrid(spark, source_df, target_table, policy, batch_id, config_id, audit, unknown_values):
    """Return table metrics for NB_04. The caller creates the empty Delta target."""
    from pyspark.sql import functions as F
    from .dimension_loader import quote_table

    p = policy
    if not batch_id or unknown_values.get(p.key) != "UNKNOWN":
        raise ValueError("Batch ID and reserved UNKNOWN member are required")
    if set(unknown_values) - set(p.business):
        raise ValueError("Unknown member contains an unrecognized business field")
    target = quote_table(target_table)
    actual = set(spark.table(target).columns)
    expected = {p.surrogate, *p.business, *TECH}
    if actual != expected:
        raise ValueError(f"Target schema differs from policy: {sorted(actual ^ expected)}")

    def check(name, query):
        def verify():
            issues = spark.sql(query).first()[0]
            if issues:
                raise ValueError(f"{name}: {issues} issue(s) in {target_table}")
        audit.run_check(config_id, target_table, name, verify)

    projection = source_df.select(
        *p.business,
        F.col(p.first_date).cast("timestamp").alias("_first"),
        F.col(p.change_time).cast("timestamp").alias("_changed"),
        F.lit(str(batch_id)).alias("_batch"),
    ).withColumn("_hash", F.expr(_digest(p)))
    src = "scd_src_" + uuid4().hex
    seed = "scd_seed_" + uuid4().hex
    projection.createOrReplaceTempView(src)
    try:
        count = projection.count()
        if count == 0:
            raise ValueError("Empty snapshot. No writes made.")
        check("PRE_SCD_HISTORY", _history_check(target, p))
        check("SCD_SOURCE_KEYS_AND_DATES", _source_check(src, target, p))
        check("SCD_TARGET_HASH", f"""SELECT COUNT(*) FROM {target}
            WHERE `{p.surrogate}` <> -1 AND NOT (HashValue <=> {_digest(p)})""")
        seed_needed = spark.sql(f"SELECT COUNT(*) FROM {target} WHERE `{p.surrogate}` = -1").first()[0] == 0
        if seed_needed:
            schema = spark.table(target).schema
            unknown = spark.range(1).select(
                *[F.lit(unknown_values.get(c)).cast(schema[c].dataType).alias(c) for c in p.business],
                F.lit(str(batch_id)).alias("_batch"),
            ).withColumn("_hash", F.expr(_digest(p)))
            unknown.createOrReplaceTempView(seed)
            fields = ", ".join(f"`{c}`" for c in (p.surrogate, *p.business, *TECH))
            values = ", ".join(f"s.`{c}`" for c in p.business)
            spark.sql(f"""MERGE INTO {target} AS t USING {seed} AS s ON t.`{p.surrogate}` = -1
                WHEN NOT MATCHED THEN INSERT ({fields}) VALUES (
                -1, {values}, TIMESTAMP '1900-01-01 00:00:00', NULL, TRUE, s._hash,
                current_timestamp(), s._batch, current_timestamp(), s._batch, FALSE)""").collect()

        # A single Delta commit expires and replaces all affected business versions.
        plan = {r[0]: r[1] for r in spark.sql(
            f"SELECT _action, COUNT(*) FROM ({_stage(src, target, p)}) AS plan GROUP BY _action"
        ).collect()}
        if plan.get("VERSION", 0) != plan.get("CLOSE", 0):
            raise ValueError("Inconsistent close/insert plan")
        result = spark.sql(_merge(src, target, p)).collect() if plan else []
        check("POST_SCD_HISTORY", _history_check(target, p))
        check("POST_SCD_HASH", f"""SELECT COUNT(*) FROM {target}
            WHERE `{p.surrogate}` <> -1 AND NOT (HashValue <=> {_digest(p)})""")
        check("SCD_UNKNOWN_MEMBER", f"SELECT ABS(COUNT(*) - 1) FROM {target} WHERE `{p.surrogate}` = -1")
        check("SCD_SOURCE_RECONCILIATION", f"SELECT COUNT(*) FROM ({_stage(src, target, p)}) AS pending")
        return {
            "SourceCount": count, "TargetTable": target_table, "TargetCount": spark.table(target).count(),
            "RowsInserted": plan.get("NEW", 0) + plan.get("VERSION", 0) + int(seed_needed),
            "RowsUpdated": plan.get("CLOSE", 0) + plan.get("CORRECT", 0),
            "UnknownMemberInserted": int(seed_needed), "RowsExpired": plan.get("CLOSE", 0),
            "RowsCorrectedOnly": plan.get("CORRECT", 0), "NewVersions": plan.get("VERSION", 0),
            "MergeResult": [r.asDict() for r in result], "Status": "SUCCESS",
        }
    finally:
        spark.catalog.dropTempView(src)
        spark.catalog.dropTempView(seed)
