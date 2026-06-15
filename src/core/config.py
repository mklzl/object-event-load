import json
import os
import re
from typing import Any, Callable

from core.models import AppConfig, DorisConfig, LoadConfig, ObjectStorageLoadConfig

IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ConfigError(ValueError):
    pass


SecretReader = Callable[[str], str | None]


def load_app_config(secret_reader: SecretReader) -> AppConfig:
    secret_id = os.environ.get("SECRET_ID")
    if not secret_id:
        raise ConfigError("SECRET_ID environment variable is required")

    secret_string = secret_reader(secret_id)
    if secret_string is None:
        raise ConfigError("unable to retrieve secret; check secret configuration and permissions")
    return parse_app_config(secret_string)


def parse_app_config(secret_string: str) -> AppConfig:
    try:
        secret = json.loads(secret_string)
    except json.JSONDecodeError as exc:
        raise ConfigError("secret value must be valid JSON") from exc

    if not isinstance(secret, dict):
        raise ConfigError("secret JSON root must be an object")

    doris_raw = require_dict(secret, "doris")
    storage_raw = require_dict(secret, "s3")
    load_raw = secret.get("load", {})
    if not isinstance(load_raw, dict):
        raise ConfigError("secret field 'load' must be an object when present")

    doris = DorisConfig(
        host=require_str(doris_raw, "host"),
        port=int(doris_raw.get("port", 9030)),
        user=require_str(doris_raw, "user"),
        password=require_str(doris_raw, "password"),
        database=require_identifier(doris_raw, "database"),
        table=require_identifier(doris_raw, "table"),
    )
    storage = ObjectStorageLoadConfig(
        region=require_str(storage_raw, "region"),
        endpoint=require_str(storage_raw, "endpoint"),
        access_key=require_str(storage_raw, "access_key"),
        secret_key=require_str(storage_raw, "secret_key"),
        provider=str(storage_raw.get("provider", "S3")),
        uri_scheme=str(storage_raw.get("uri_scheme", "s3")),
    )
    load = LoadConfig(
        file_format=str(load_raw.get("format", "CSV")).upper(),
        column_separator=optional_str(load_raw, "column_separator", ","),
        line_delimiter=optional_str(load_raw, "line_delimiter"),
        columns=parse_columns(load_raw.get("columns", [])),
        timeout=str(load_raw.get("timeout", "3600")),
        max_filter_ratio=optional_str(load_raw, "max_filter_ratio"),
        strict_mode=optional_str(load_raw, "strict_mode"),
    )

    return AppConfig(doris=doris, storage=storage, load=load)


def require_dict(payload: dict[str, Any], key: str) -> dict[str, Any]:
    value = payload.get(key)
    if not isinstance(value, dict):
        raise ConfigError(f"secret field '{key}' must be an object")
    return value


def require_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ConfigError(f"secret field '{key}' must be a non-empty string")
    return value


def optional_str(payload: dict[str, Any], key: str, default: str | None = None) -> str | None:
    value = payload.get(key, default)
    if value is None:
        return None
    return str(value)


def require_identifier(payload: dict[str, Any], key: str) -> str:
    value = require_str(payload, key)
    if not IDENTIFIER_RE.match(value):
        raise ConfigError(f"secret field '{key}' must be a Doris identifier")
    return value


def parse_columns(value: Any) -> tuple[str, ...]:
    if value in (None, ""):
        return ()
    if not isinstance(value, list):
        raise ConfigError("secret field 'load.columns' must be a list")
    columns = []
    for column in value:
        if not isinstance(column, str) or not IDENTIFIER_RE.match(column):
            raise ConfigError(f"invalid column name in load.columns: {column}")
        columns.append(column)
    return tuple(columns)
