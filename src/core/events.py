import os

from core.models import ObjectCreatedEvent


def should_process_key(key: str) -> bool:
    key_prefix = os.environ.get("KEY_PREFIX", "")
    key_suffix = os.environ.get("KEY_SUFFIX", "")
    if key_prefix and not key.startswith(key_prefix):
        return False
    if key_suffix and not key.endswith(key_suffix):
        return False
    return True
