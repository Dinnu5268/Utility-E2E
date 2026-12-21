"""Reusable Gold pipeline audit utilities."""

import uuid
from datetime import datetime, timezone
from .dimension_loader import quote_table

def now_utc():
    return datetime.now(timezone.utc)


def error_message(error):
    return None if error is None else str(error)[:3000]


def best_effort(action):
    """Preserve the original exception if audit logging also fails."""

    try:
        action()

    except Exception as audit_error:

        print(f"Audit logging failed: {audit_error}")


class GoldAudit:

    # =====================================================
    # Initialize environment-specific audit tables
    # =====================================================

    def __init__(self, spark, environment, run_id):

        self.spark = spark
        self.run_id = run_id

        control = (
            f"{environment['catalog']}."
            f"{environment['control_schema']}"
        )

        self.pipeline_table = f"{control}.PipelineRunAudit"
        self.load_table = f"{control}.TableLoadAudit"
        self.dq_table = f"{control}.DataQualityAudit"
        self.ddl_table = f"{control}.TableDDLLog"

        self.schemas = {}

        # Verify that audit tables exist before Gold writes.

        for table in [
            self.pipeline_table,
            self.load_table,
            self.dq_table,
            self.ddl_table
        ]:

            self.schemas[table] = (
                spark.table(quote_table(table)).schema
            )

    # =====================================================
    # Generic audit insertion
    # =====================================================

    def append(self, table, data):

        schema = self.schemas[table]

        unknown_columns = (
            set(data) - set(schema.fieldNames())
        )

        if unknown_columns:
            raise ValueError(
                f"Invalid audit columns for {table}: "
                f"{unknown_columns}"
            )

        values = tuple(
            data.get(field.name)
            for field in schema.fields
        )

        (
            self.spark
            .createDataFrame([values], schema=schema)
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(table)
        )

    # =====================================================
    # Pipeline execution start
    # =====================================================

    def start_pipeline(self):

        # Capture the pipeline start time in memory.
        self.start_time = now_utc()

    # =====================================================
    # Pipeline execution completion
    # =====================================================

    def finish_pipeline(self, status, error=None):

        if status not in {"SUCCESS", "FAILED", "PARTIAL_SUCCESS", "SKIPPED"}:

            raise ValueError(
                f"Invalid pipeline status: {status}"
            )

        end_time = now_utc()

        self.append(
            self.pipeline_table,
            {
                "RunID": self.run_id,
                "PipelineName": "POC_GOLD",
                "TriggerType": "NOTEBOOK_GOLD",
                "StartTime": self.start_time,
                "EndTime": end_time,
                "RunStatus": status,
                "ErrorMessage": error_message(error),
                "CreatedDate": end_time
            }
        )

    # =====================================================
    # Table-level execution audit
    # =====================================================

    def log_table(
        self,
        task,
        started,
        result=None,
        error=None
    ):

        result = result or {}

        status = (
            "FAILED" if error is not None
            else "SUCCESS"
        )

        self.append(
            self.load_table,
            {
                "TableLoadAuditID": str(uuid.uuid4()),
                "RunID": self.run_id,
                "SourceConfigID": int(task["ConfigID"]),
                "LayerName": "GOLD",
                "AttemptNumber": 1,
                "LoadType": task["LoadType"],

                "RowsRead": result.get("SourceCount"),
                "RowsInserted": result.get("RowsInserted"),
                "RowsUpdated": result.get("RowsUpdated"),

                "RowsRejected": (
                    0 if status == "SUCCESS" else None
                ),

                "StartTime": started,
                "EndTime": now_utc(),
                "LoadStatus": status,
                "WatermarkBefore": None,
                "WatermarkAfter": None,
                "ErrorMessage": error_message(error),
                "CreatedDate": started
            }
        )

    def log_skipped(self, task, reason):
        """
        Record a configuration skipped during pipeline planning.
        No transformation or target write was attempted.
        """

        skipped_at = now_utc()

        self.append(
            self.load_table,
            {
                "TableLoadAuditID": str(uuid.uuid4()),
                "RunID": self.run_id,
                "SourceConfigID": int(task["ConfigID"]),
                "LayerName": "GOLD",
                "AttemptNumber": 0,
                "LoadType": task["LoadType"],
                "RowsRead": None,
                "RowsInserted": None,
                "RowsUpdated": None,
                "RowsRejected": None,
                "StartTime": None,
                "EndTime": None,
                "LoadStatus": "SKIPPED",
                "WatermarkBefore": None,
                "WatermarkAfter": None,
                "ErrorMessage": error_message(reason),
                "CreatedDate": skipped_at
            }
        )
    # =====================================================
    # Data quality audit
    # =====================================================

    def log_dq(
        self,
        config_id,
        target_table,
        check_name,
        issue_count,
        status
    ):

        self.append(
            self.dq_table,
            {
                "DQAuditID": str(uuid.uuid4()),
                "RunID": self.run_id,
                "ConfigID": int(config_id),
                "TargetObject": target_table,
                "CheckName": check_name,
                "IssueCount": issue_count,
                "Status": status,
                "CheckedAt": now_utc()
            }
        )

    def run_check(
        self,
        config_id,
        target_table,
        check_name,
        validator
    ):

        try:

            validator()

        except Exception:

            best_effort(
                lambda: self.log_dq(
                    config_id,
                    target_table,
                    check_name,
                    None,
                    "FAIL"
                )
            )

            raise

        self.log_dq(
            config_id,
            target_table,
            check_name,
            0,
            "PASS"
        )

    # =====================================================
    # DDL execution audit
    # =====================================================

    def log_ddl(
        self,
        config_id,
        target_table,
        ddl_sql,
        status,
        error=None
    ):

        self.append(
            self.ddl_table,
            {
                "DDLLogID": str(uuid.uuid4()),
                "RunID": self.run_id,
                "ConfigID": int(config_id),
                "TargetObject": target_table,
                "DDLAction": "CREATE",
                "GeneratedDDL": ddl_sql,
                "ExecutedAt": now_utc(),
                "ExecutionStatus": status,
                "ErrorMessage": error_message(error)
            }
        )