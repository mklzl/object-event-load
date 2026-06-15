import logging
from typing import Any

from common import build_label, build_s3_load_sql, is_duplicate_label_error, load_app_config, submit_load
from core.events import should_process_key
from providers.aws.events import parse_object_created_events
from task_store import record_submit_failed_task, record_submitted_task

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    config = load_app_config()
    results = []

    for object_event in parse_object_created_events(event):
        if not should_process_key(object_event.key):
            logger.info("Skipping object outside configured filter: s3://%s/%s", object_event.bucket, object_event.key)
            continue

        label = build_label(object_event.bucket, object_event.key, object_event.object_identity)
        sql = build_s3_load_sql(config, object_event.bucket, object_event.key, label)

        try:
            submit_load(config.doris, sql)
            record_submitted_task(
                config=config,
                bucket=object_event.bucket,
                key=object_event.key,
                object_identity=object_event.object_identity,
                label=label,
            )
            logger.info("Submitted Doris S3 Load label=%s uri=s3://%s/%s", label, object_event.bucket, object_event.key)
            results.append({"bucket": object_event.bucket, "key": object_event.key, "label": label, "status": "submitted"})
        except Exception as exc:
            if is_duplicate_label_error(exc):
                record_submitted_task(
                    config=config,
                    bucket=object_event.bucket,
                    key=object_event.key,
                    object_identity=object_event.object_identity,
                    label=label,
                    last_error="Doris label already exists; recorded for status checking",
                )
                logger.info("Doris label already exists, treating as idempotent success: %s", label)
                results.append(
                    {"bucket": object_event.bucket, "key": object_event.key, "label": label, "status": "already_exists"}
                )
                continue

            record_submit_failed_task(
                config=config,
                bucket=object_event.bucket,
                key=object_event.key,
                object_identity=object_event.object_identity,
                label=label,
                last_error=str(exc),
            )
            raise

    return {"processed": len(results), "results": results}
