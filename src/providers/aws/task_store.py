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
    record_load_task(
        config=config,
        bucket=bucket,
        key=key,
        object_identity=object_identity,
        label=label,
        status="SUBMITTED",
        last_error=last_error,
    )


def record_submit_failed_task(
    config: AppConfig,
    bucket: str,
    key: str,
    object_identity: str,
    label: str,
    last_error: str,
) -> None:
    record_load_task(
        config=config,
        bucket=bucket,
        key=key,
        object_identity=object_identity,
        label=label,
        status="SUBMIT_FAILED",
        last_error=last_error,
    )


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
    update_expr = [
        "#created_at = if_not_exists(#created_at, :now)",
        "#updated_at = :now",
        "#provider = :provider",
        "#bucket = :bucket",
        "#object_key = :key",
        "#object_identity = :object_identity",
        "#object_uri = :object_uri",
        "#s3_uri = :object_uri",
        "#doris_database = :database",
        "#doris_table = :table_name",
        "#status = :status",
        "#submitted_at = :now",
        "#next_check_at = :next_check_at",
    ]
    names = {
        "#created_at": "created_at",
        "#updated_at": "updated_at",
        "#provider": "provider",
        "#bucket": "bucket",
        "#object_key": "object_key",
        "#object_identity": "object_identity",
        "#object_uri": "object_uri",
        "#s3_uri": "s3_uri",
        "#doris_database": "doris_database",
        "#doris_table": "doris_table",
        "#status": "status",
        "#submitted_at": "submitted_at",
        "#next_check_at": "next_check_at",
        "#submit_attempts": "submit_attempts",
    }
    values = {
        ":now": now,
        ":provider": os.environ.get("CLOUD_PROVIDER", "aws"),
        ":bucket": bucket,
        ":key": key,
        ":object_identity": object_identity,
        ":object_uri": f"{config.storage.uri_scheme}://{bucket}/{key}",
        ":database": config.doris.database,
        ":table_name": config.doris.table,
        ":status": status,
        ":next_check_at": next_check,
        ":one": 1,
    }
    if last_error is not None:
        update_expr.append("#last_error = :last_error")
        names["#last_error"] = "last_error"
        values[":last_error"] = truncate(last_error)

    table.update_item(
        Key={"label": label},
        UpdateExpression="SET " + ", ".join(update_expr) + " ADD #submit_attempts :one",
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


def list_due_load_tasks(limit: int) -> list[dict[str, Any]]:
    table = get_load_task_table()
    if table is None:
        return []

    from boto3.dynamodb.conditions import Key

    now = int(datetime.now(timezone.utc).timestamp())
    tasks: list[dict[str, Any]] = []
    for status in CHECKABLE_STATUSES:
        if len(tasks) >= limit:
            break
        response = table.query(
            IndexName="StatusNextCheckIndex",
            KeyConditionExpression=Key("status").eq(status) & Key("next_check_at").lte(now),
            Limit=limit - len(tasks),
        )
        tasks.extend(response.get("Items", []))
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

    update_expr = ["#status = :status", "#updated_at = :now", "#checked_at = :now"]
    values: dict[str, Any] = {
        ":status": status,
        ":now": now_iso(),
        ":one": 1,
    }
    names = {
        "#status": "status",
        "#updated_at": "updated_at",
        "#checked_at": "checked_at",
        "#check_attempts": "check_attempts",
    }

    if load_state is not None:
        update_expr.append("#load_state = :load_state")
        names["#load_state"] = "load_state"
        values[":load_state"] = load_state
    if last_error is not None:
        update_expr.append("#last_error = :last_error")
        names["#last_error"] = "last_error"
        values[":last_error"] = truncate(last_error)
    if tracking_url is not None:
        update_expr.append("#tracking_url = :tracking_url")
        names["#tracking_url"] = "tracking_url"
        values[":tracking_url"] = truncate(tracking_url, max_len=2048)
    if next_check_at is not None:
        update_expr.append("#next_check_at = :next_check_at")
        names["#next_check_at"] = "next_check_at"
        values[":next_check_at"] = next_check_at
    else:
        update_expr.append("#next_check_at = :terminal_next_check_at")
        names["#next_check_at"] = "next_check_at"
        values[":terminal_next_check_at"] = TERMINAL_NEXT_CHECK_AT

    table.update_item(
        Key={"label": label},
        UpdateExpression="SET " + ", ".join(update_expr) + " ADD #check_attempts :one",
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


def get_load_task_table() -> Any | None:
    table_name = os.environ.get("LOAD_TASK_TABLE")
    if not table_name:
        return None

    import boto3

    return boto3.resource("dynamodb").Table(table_name)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def next_check_epoch() -> int:
    interval = int(os.environ.get("CHECK_INTERVAL_SECONDS", "300"))
    return int(datetime.now(timezone.utc).timestamp()) + interval


def truncate(value: str, max_len: int = 1000) -> str:
    return value if len(value) <= max_len else value[:max_len]
