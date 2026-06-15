import os
from datetime import datetime, timezone
from typing import Any

from core.models import AppConfig

CHECKABLE_STATUSES = ("SUBMITTED", "PENDING", "LOADING", "UNKNOWN", "CHECK_FAILED")
TERMINAL_NEXT_CHECK_AT = 9_999_999_999


def record_submitted_task(
    config: AppConfig,
    bucket: str,
    key: str,
    object_identity: str,
    label: str,
    last_error: str | None = None,
) -> None:
    record_load_task(config, bucket, key, object_identity, label, "SUBMITTED", last_error)


def record_submit_failed_task(
    config: AppConfig,
    bucket: str,
    key: str,
    object_identity: str,
    label: str,
    last_error: str,
) -> None:
    record_load_task(config, bucket, key, object_identity, label, "SUBMIT_FAILED", last_error)


def record_load_task(
    config: AppConfig,
    bucket: str,
    key: str,
    object_identity: str,
    label: str,
    status: str,
    last_error: str | None = None,
) -> None:
    table = get_load_task_table()
    if table is None:
        return

    now = now_iso()
    next_check = next_check_epoch() if status == "SUBMITTED" else TERMINAL_NEXT_CHECK_AT
    attrs = {
        "created_at": now,
        "updated_at": now,
        "provider": "aliyun",
        "bucket": bucket,
        "object_key": key,
        "object_identity": object_identity,
        "object_uri": f"{config.storage.uri_scheme}://{bucket}/{key}",
        "s3_uri": f"{config.storage.uri_scheme}://{bucket}/{key}",
        "doris_database": config.doris.database,
        "doris_table": config.doris.table,
        "status": status,
        "submitted_at": now,
        "next_check_at": next_check,
        "last_error": truncate(last_error) if last_error is not None else None,
    }
    put_task_row(table, label, attrs, increment_field="submit_attempts")


def list_due_load_tasks(limit: int) -> list[dict[str, Any]]:
    table = get_load_task_table()
    if table is None:
        return []

    now = int(datetime.now(timezone.utc).timestamp())
    tasks = []
    for row in scan_task_rows(table):
        status = str(row.get("status", ""))
        next_check_at = int(row.get("next_check_at", TERMINAL_NEXT_CHECK_AT))
        if status in CHECKABLE_STATUSES and next_check_at <= now:
            tasks.append(row)
            if len(tasks) >= limit:
                break
    return tasks


def update_load_task_status(
    label: str,
    status: str,
    load_state: str | None,
    last_error: str | None,
    next_check_at: int | None,
    tracking_url: str | None = None,
) -> None:
    table = get_load_task_table()
    if table is None:
        return

    attrs: dict[str, Any] = {
        "status": status,
        "updated_at": now_iso(),
        "checked_at": now_iso(),
        "next_check_at": next_check_at if next_check_at is not None else TERMINAL_NEXT_CHECK_AT,
        "last_error": truncate(last_error or ""),
        "tracking_url": truncate(tracking_url or "", max_len=2048),
    }
    if load_state is not None:
        attrs["load_state"] = load_state

    put_task_row(table, label, attrs, increment_field="check_attempts")


def get_load_task_table() -> Any | None:
    table_name = os.environ.get("LOAD_TASK_TABLE") or os.environ.get("ALIYUN_OTS_TABLE_NAME")
    if not table_name:
        return None
    return AliyunTableStore(table_name)


class AliyunTableStore:
    def __init__(self, table_name: str) -> None:
        try:
            import tablestore
        except ImportError as exc:
            raise RuntimeError("Aliyun Tablestore SDK is required; install tablestore") from exc

        endpoint = require_env("ALIYUN_OTS_ENDPOINT")
        instance_name = require_env("ALIYUN_OTS_INSTANCE_NAME")
        access_key_id = os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_ID") or os.environ.get("ALIYUN_ACCESS_KEY_ID")
        access_key_secret = os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_SECRET") or os.environ.get(
            "ALIYUN_ACCESS_KEY_SECRET"
        )
        sts_token = os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN") or os.environ.get("ALIYUN_SECURITY_TOKEN")

        client_kwargs = {"sts_token": sts_token} if sts_token else {}
        self.sdk = tablestore
        self.table_name = table_name
        self.client = tablestore.OTSClient(endpoint, access_key_id, access_key_secret, instance_name, **client_kwargs)

    def put_task_row(self, label: str, attrs: dict[str, Any], increment_field: str | None = None) -> None:
        existing = self.get_task_row(label)
        if existing and "created_at" in attrs:
            attrs.pop("created_at", None)
        if increment_field:
            attrs[increment_field] = int(existing.get(increment_field, 0)) + 1
        attrs = {key: value for key, value in attrs.items() if value is not None}
        primary_key = [("label", label)]
        attribute_columns = list(attrs.items())
        condition = self.sdk.Condition(self.sdk.RowExistenceExpectation.IGNORE)
        self.client.put_row(self.table_name, self.sdk.Row(primary_key, attribute_columns), condition)

    def get_task_row(self, label: str) -> dict[str, Any]:
        primary_key = [("label", label)]
        columns_to_get = []
        consumed, row, _ = self.client.get_row(self.table_name, primary_key, columns_to_get, None)
        if row is None:
            return {}
        return row_to_dict(row)

    def scan_task_rows(self) -> list[dict[str, Any]]:
        inclusive_start_primary_key = [("label", self.sdk.INF_MIN)]
        exclusive_end_primary_key = [("label", self.sdk.INF_MAX)]
        rows: list[dict[str, Any]] = []
        next_start_primary_key = inclusive_start_primary_key

        while next_start_primary_key:
            response = self.client.get_range(
                self.table_name,
                self.sdk.Direction.FORWARD,
                next_start_primary_key,
                exclusive_end_primary_key,
                columns_to_get=[],
                limit=200,
            )
            next_start_primary_key = response[1]
            row_list = response[2]
            rows.extend(row_to_dict(row) for row in row_list)
        return rows


def put_task_row(table: Any, label: str, attrs: dict[str, Any], increment_field: str | None = None) -> None:
    if hasattr(table, "put_task_row"):
        table.put_task_row(label, attrs, increment_field=increment_field)
        return
    table.put(label, attrs, increment_field=increment_field)


def scan_task_rows(table: Any) -> list[dict[str, Any]]:
    if hasattr(table, "scan_task_rows"):
        return table.scan_task_rows()
    return table.scan()


def row_to_dict(row: Any) -> dict[str, Any]:
    result: dict[str, Any] = {}
    primary_key = getattr(row, "primary_key", None) or []
    attribute_columns = getattr(row, "attribute_columns", None) or []
    for name, value in primary_key:
        result[str(name)] = value
    for item in attribute_columns:
        if len(item) >= 2:
            result[str(item[0])] = item[1]
    return result


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def next_check_epoch() -> int:
    interval = int(os.environ.get("CHECK_INTERVAL_SECONDS", "300"))
    return int(datetime.now(timezone.utc).timestamp()) + interval


def truncate(value: str | None, max_len: int = 1000) -> str | None:
    if value is None:
        return None
    return value if len(value) <= max_len else value[:max_len]


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"{name} environment variable is required")
    return value
