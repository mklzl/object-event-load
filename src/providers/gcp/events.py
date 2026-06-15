import json
from typing import Any

from core.models import ObjectCreatedEvent


FINALIZED_EVENT_TYPE = "google.cloud.storage.object.v1.finalized"


def parse_object_created_events(event: Any) -> list[ObjectCreatedEvent]:
    payload = decode_event(event)
    event_type = str(payload.get("type") or payload.get("eventType") or "")
    data = payload.get("data", payload)

    if event_type and event_type != FINALIZED_EVENT_TYPE and "finalized" not in event_type.lower():
        return []
    if not isinstance(data, dict):
        return []

    bucket = data.get("bucket")
    key = data.get("name") or data.get("objectId") or data.get("object")
    if not bucket or not key:
        return []

    object_identity = data.get("generation") or data.get("metageneration") or data.get("etag") or ""
    return [
        ObjectCreatedEvent(
            provider="gcp",
            bucket=str(bucket),
            key=str(key),
            object_identity=str(object_identity),
        )
    ]


def decode_event(event: Any) -> dict[str, Any]:
    if hasattr(event, "data"):
        return {"type": getattr(event, "type", ""), "data": event.data}
    if isinstance(event, bytes):
        event = event.decode("utf-8")
    if isinstance(event, str):
        event = json.loads(event)
    if not isinstance(event, dict):
        raise ValueError("GCP Cloud Storage event must be a dict, CloudEvent, JSON string, or bytes")
    return event
