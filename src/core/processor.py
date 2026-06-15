import logging
from typing import Protocol

from core.doris import build_s3_load_sql, is_duplicate_label_error, submit_load
from core.events import should_process_key
from core.labels import build_label
from core.models import AppConfig, ObjectCreatedEvent

logger = logging.getLogger()


class LoadTaskStore(Protocol):
    def record_submitted_task(
        self,
        config: AppConfig,
        bucket: str,
        key: str,
        object_identity: str,
        label: str,
        last_error: str | None = None,
    ) -> None:
        ...

    def record_submit_failed_task(
        self,
        config: AppConfig,
        bucket: str,
        key: str,
        object_identity: str,
        label: str,
        last_error: str,
    ) -> None:
        ...


def process_object_created_events(
    config: AppConfig,
    events: list[ObjectCreatedEvent],
    task_store: LoadTaskStore,
) -> dict:
    results = []

    for event in events:
        if not should_process_key(event.key):
            logger.info("Skipping object outside configured filter: s3://%s/%s", event.bucket, event.key)
            continue

        label = build_label(event.bucket, event.key, event.object_identity)
        sql = build_s3_load_sql(config, event.bucket, event.key, label)

        try:
            submit_load(config.doris, sql)
            task_store.record_submitted_task(
                config=config,
                bucket=event.bucket,
                key=event.key,
                object_identity=event.object_identity,
                label=label,
            )
            logger.info("Submitted Doris S3 Load label=%s uri=s3://%s/%s", label, event.bucket, event.key)
            results.append({"bucket": event.bucket, "key": event.key, "label": label, "status": "submitted"})
        except Exception as exc:
            if is_duplicate_label_error(exc):
                task_store.record_submitted_task(
                    config=config,
                    bucket=event.bucket,
                    key=event.key,
                    object_identity=event.object_identity,
                    label=label,
                    last_error="Doris label already exists; recorded for status checking",
                )
                logger.info("Doris label already exists, treating as idempotent success: %s", label)
                results.append({"bucket": event.bucket, "key": event.key, "label": label, "status": "already_exists"})
                continue

            task_store.record_submit_failed_task(
                config=config,
                bucket=event.bucket,
                key=event.key,
                object_identity=event.object_identity,
                label=label,
                last_error=str(exc),
            )
            raise

    return {"processed": len(results), "results": results}
