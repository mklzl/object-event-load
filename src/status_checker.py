import logging
import os
from typing import Any

from common import load_app_config, query_load_status
from core import status_checker as core_status_checker
from task_store import list_due_load_tasks, next_check_epoch, update_load_task_status

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def check_due_tasks(batch_size: int | None = None) -> dict[str, Any]:
    config = load_app_config()
    if batch_size is None:
        batch_size = int(os.environ.get("CHECK_BATCH_SIZE", "50"))
    tasks = list_due_load_tasks(limit=batch_size)
    results = []

    for task in tasks:
        label = task["label"]
        try:
            load_status = query_load_status(config.doris, label)
            result = update_task_from_load_status(task, load_status)
            results.append(result)
        except Exception as exc:
            logger.exception("Failed to check Doris load status label=%s", label)
            update_load_task_status(
                label=label,
                status="CHECK_FAILED",
                load_state=None,
                last_error=str(exc),
                next_check_at=next_check_epoch(),
            )
            results.append({"label": label, "status": "CHECK_FAILED", "error": str(exc)})

    return {"checked": len(results), "results": results}


def update_task_from_load_status(task: dict[str, Any], load_status: dict[str, Any] | None) -> dict[str, Any]:
    return core_status_checker.update_task_from_load_status(AwsStatusTaskStore(), task, load_status)


class AwsStatusTaskStore:
    def list_due_load_tasks(self, limit: int) -> list[dict[str, Any]]:
        return list_due_load_tasks(limit)

    def update_load_task_status(
        self,
        label: str,
        status: str,
        load_state: str | None,
        last_error: str | None,
        next_check_at: int | None,
        tracking_url: str | None = None,
    ) -> None:
        update_load_task_status(label, status, load_state, last_error, next_check_at, tracking_url)

    def next_check_epoch(self) -> int:
        return next_check_epoch()
