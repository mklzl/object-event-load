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
    store = get_load_task_store()
    if store is None:
        return

    now = now_iso()
    next_check = next_check_epoch() if status == "SUBMITTED" else TERMINAL_NEXT_CHECK_AT
    attrs = {
        "created_at": now,
        "updated_at": now,
        "provider": "gcp",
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
    put_task_doc(store, label, attrs, increment_field="submit_attempts")


def list_due_load_tasks(limit: int) -> list[dict[str, Any]]:
    store = get_load_task_store()
    if store is None:
        return []

    now = int(datetime.now(timezone.utc).timestamp())
    tasks: list[dict[str, Any]] = []
    for status in CHECKABLE_STATUSES:
        if len(tasks) >= limit:
            break
        tasks.extend(query_due_tasks(store, status, now, limit - len(tasks)))
    return tasks


def update_load_task_status(
    label: str,
    status: str,
    load_state: str | None,
    last_error: str | None,
    next_check_at: int | None,
    tracking_url: str | None = None,
) -> None:
    store = get_load_task_store()
    if store is None:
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

    put_task_doc(store, label, attrs, increment_field="check_attempts")


def get_load_task_store() -> Any | None:
    collection = os.environ.get("LOAD_TASK_TABLE") or os.environ.get("GCP_FIRESTORE_COLLECTION")
    if not collection:
        return None
    return FirestoreTaskStore(collection)


class FirestoreTaskStore:
    def __init__(self, collection: str) -> None:
        try:
            from google.cloud import firestore
        except ImportError as exc:
            raise RuntimeError("GCP Firestore SDK is required; install google-cloud-firestore") from exc

        self.firestore = firestore
        self.client = firestore.Client(project=os.environ.get("GOOGLE_CLOUD_PROJECT") or None)
        self.collection = self.client.collection(collection)

    def put_task_doc(self, label: str, attrs: dict[str, Any], increment_field: str | None = None) -> None:
        doc_ref = self.collection.document(label)
        snapshot = doc_ref.get()
        if snapshot.exists and "created_at" in attrs:
            attrs.pop("created_at", None)
        if increment_field:
            attrs[increment_field] = self.firestore.Increment(1)
        attrs = {key: value for key, value in attrs.items() if value is not None}
        doc_ref.set(attrs, merge=True)

    def query_due_tasks(self, status: str, now: int, limit: int) -> list[dict[str, Any]]:
        if limit <= 0:
            return []
        query = self.collection
        try:
            status_filter = self.firestore.FieldFilter("status", "==", status)
            next_check_filter = self.firestore.FieldFilter("next_check_at", "<=", now)
            query = query.where(filter=status_filter).where(filter=next_check_filter)
        except (AttributeError, TypeError):
            query = query.where("status", "==", status).where("next_check_at", "<=", now)
        query = query.order_by("next_check_at").limit(limit)
        rows = []
        for snapshot in query.stream():
            row = snapshot.to_dict() or {}
            row.setdefault("label", snapshot.id)
            rows.append(row)
        return rows


def put_task_doc(store: Any, label: str, attrs: dict[str, Any], increment_field: str | None = None) -> None:
    if hasattr(store, "put_task_doc"):
        store.put_task_doc(label, attrs, increment_field=increment_field)
        return
    store.put(label, attrs, increment_field=increment_field)


def query_due_tasks(store: Any, status: str, now: int, limit: int) -> list[dict[str, Any]]:
    if hasattr(store, "query_due_tasks"):
        return store.query_due_tasks(status, now, limit)
    return store.query_due_tasks(status=status, now=now, limit=limit)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def next_check_epoch() -> int:
    interval = int(os.environ.get("CHECK_INTERVAL_SECONDS", "300"))
    return int(datetime.now(timezone.utc).timestamp()) + interval


def truncate(value: str | None, max_len: int = 1000) -> str | None:
    if value is None:
        return None
    return value if len(value) <= max_len else value[:max_len]
