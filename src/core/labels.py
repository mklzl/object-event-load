import hashlib
import os
import re

SAFE_LABEL_RE = re.compile(r"[^A-Za-z0-9_]")


def build_label(bucket: str, key: str, object_identity: str = "") -> str:
    label_prefix = os.environ.get("LABEL_PREFIX", "s3load")
    label_prefix = SAFE_LABEL_RE.sub("_", label_prefix).strip("_") or "s3load"
    digest = hashlib.sha256(f"{bucket}\n{key}\n{object_identity}".encode("utf-8")).hexdigest()[:32]
    return f"{label_prefix}_{digest}"
