import json
import urllib.parse
from typing import Any

from core.models import ObjectCreatedEvent


def parse_object_created_events(event: Any) -> list[ObjectCreatedEvent]:
    payload = decode_event(event)
    records = payload.get("events") or payload.get("Records") or []
    parsed: list[ObjectCreatedEvent] = []

    for record in records:
        event_name = str(record.get("eventName") or record.get("event") or record.get("eventType") or "")
        if event_name and "ObjectCreated" not in event_name and "ObjectCreated" not in str(record):
            continue

        oss = record.get("oss", record)
        bucket = extract_bucket(oss)
        key = extract_object_key(oss)
        if not bucket or not key:
            continue

        object_identity = extract_object_identity(oss)
        parsed.append(
            ObjectCreatedEvent(
                provider="aliyun",
                bucket=bucket,
                key=urllib.parse.unquote_plus(key),
                object_identity=object_identity,
            )
        )

    return parsed


def decode_event(event: Any) -> dict[str, Any]:
    if isinstance(event, bytes):
        event = event.decode("utf-8")
    if isinstance(event, str):
        event = json.loads(event)
    if not isinstance(event, dict):
        raise ValueError("Aliyun OSS event must be a dict, JSON string, or bytes")
    return event


def extract_bucket(oss: dict[str, Any]) -> str:
    bucket = oss.get("bucket")
    if isinstance(bucket, dict):
        name = bucket.get("name")
        return str(name) if name else ""
    return str(bucket) if bucket else ""


def extract_object_key(oss: dict[str, Any]) -> str:
    obj = oss.get("object")
    if isinstance(obj, dict):
        key = obj.get("key")
        return str(key) if key else ""
    key = oss.get("objectKey") or oss.get("key")
    return str(key) if key else ""


def extract_object_identity(oss: dict[str, Any]) -> str:
    obj = oss.get("object")
    if isinstance(obj, dict):
        value = obj.get("versionId") or obj.get("sequencer") or obj.get("eTag") or obj.get("etag") or obj.get("size")
        return str(value) if value is not None else ""
    value = oss.get("versionId") or oss.get("sequencer") or oss.get("eTag") or oss.get("etag")
    return str(value) if value is not None else ""
