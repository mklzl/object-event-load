import logging
from typing import Any, Protocol

from core.doris import get_case_insensitive, query_load_status
from core.models import AppConfig

logger = logging.getLogger()


class StatusTaskStore(Protocol):
    def list_due_load_tasks(self, limit: int) -> list[dict[str, Any]]:
        ...

    def update_load_task_status(
        self,
        label: str,
        status: str,
        load_state: str | None,
        last_error: str | None,
        next_check_at: int | None,
        tracking_url: str | None = None,
    ) -> None:
        ...

    def next_check_epoch(self) -> int:
        ...


def check_due_tasks(config: AppConfig, task_store: StatusTaskStore, batch_size: int) -> dict[str, Any]:
    tasks = task_store.list_due_load_tasks(limit=batch_size)
    results = []

    for task in tasks:
        label = task["label"]
        try:
            load_status = query_load_status(config.doris, label)
            result = update_task_from_load_status(task_store, task, load_status)
            results.append(result)
        except Exception as exc:
            logger.exception("Failed to check Doris load status label=%s", label)
            task_store.update_load_task_status(
                label=label,
                status="CHECK_FAILED",
                load_state=None,
                last_error=str(exc),
                next_check_at=task_store.next_check_epoch(),
            )
            results.append({"label": label, "status": "CHECK_FAILED", "error": str(exc)})

    return {"checked": len(results), "results": results}


def update_task_from_load_status(
    task_store: StatusTaskStore,
    task: dict[str, Any],
    load_status: dict[str, Any] | None,
) -> dict[str, Any]:
    label = task["label"]
    if load_status is None:
        task_store.update_load_task_status(
            label=label,
            status="UNKNOWN",
            load_state=None,
            last_error="Doris SHOW LOAD returned no row for label",
            next_check_at=task_store.next_check_epoch(),
        )
        return {"label": label, "status": "UNKNOWN"}

    state = str(get_case_insensitive(load_status, "State", "")).upper()
    error_msg = stringify_optional(get_case_insensitive(load_status, "ErrorMsg"))
    tracking_url = stringify_optional(get_case_insensitive(load_status, "URL"))

    if state == "FINISHED":
        status = "FINISHED"
        next_check_at = None
        last_error = None
    elif state == "CANCELLED":
        status = "LOAD_FAILED"
        next_check_at = None
        last_error = error_msg or "Doris load job was cancelled"
    else:
        status = state if state in ("SUBMITTED", "PENDING", "LOADING", "UNKNOWN", "CHECK_FAILED") else "LOADING"
        next_check_at = task_store.next_check_epoch()
        last_error = error_msg

    task_store.update_load_task_status(
        label=label,
        status=status,
        load_state=state,
        last_error=last_error,
        tracking_url=tracking_url,
        next_check_at=next_check_at,
    )
    return {"label": label, "status": status, "load_state": state}


def stringify_optional(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text else None
