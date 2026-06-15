import logging
from typing import Any

from core.processor import process_object_created_events
from providers.aws import task_store
from providers.aws.events import parse_object_created_events
from providers.aws.secrets import load_app_config

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    config = load_app_config()
    events = parse_object_created_events(event)
    return process_object_created_events(config=config, events=events, task_store=task_store)
