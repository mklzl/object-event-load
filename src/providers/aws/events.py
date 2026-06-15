import urllib.parse
from typing import Any

from core.models import ObjectCreatedEvent


def parse_object_created_events(event: dict[str, Any]) -> list[ObjectCreatedEvent]:
    parsed: list[ObjectCreatedEvent] = []
    for record in event.get("Records", []):
        if not record.get("eventName", "").startswith("ObjectCreated:"):
            continue

        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        obj = record["s3"]["object"]
        object_identity = obj.get("versionId", "") or obj.get("sequencer", "") or obj.get("eTag", "")
        parsed.append(
            ObjectCreatedEvent(
                provider="aws",
                bucket=bucket,
                key=key,
                object_identity=object_identity,
            )
        )
    return parsed
