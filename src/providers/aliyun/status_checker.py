import os
from typing import Any

from core.status_checker import check_due_tasks as check_core_due_tasks
from providers.aliyun import task_store
from providers.aliyun.secrets import load_app_config


class AliyunStatusTaskStore:
    def list_due_load_tasks(self, limit: int) -> list[dict[str, Any]]:
        return task_store.list_due_load_tasks(limit)

    def update_load_task_status(
        self,
        label: str,
        status: str,
        load_state: str | None,
        last_error: str | None,
        next_check_at: int | None,
        tracking_url: str | None = None,
    ) -> None:
        task_store.update_load_task_status(label, status, load_state, last_error, next_check_at, tracking_url)

    def next_check_epoch(self) -> int:
        return task_store.next_check_epoch()


def check_due_tasks(batch_size: int | None = None) -> dict[str, Any]:
    if batch_size is None:
        batch_size = int(os.environ.get("CHECK_BATCH_SIZE", "50"))
    return check_core_due_tasks(config=load_app_config(), task_store=AliyunStatusTaskStore(), batch_size=batch_size)
