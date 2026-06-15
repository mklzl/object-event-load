from core.config import (
    ConfigError,
    IDENTIFIER_RE,
    load_app_config as load_app_config_with_reader,
    optional_str,
    parse_app_config,
    parse_columns,
    require_dict,
    require_identifier,
    require_str,
)
from core.doris import (
    build_s3_load_sql,
    create_doris_connection,
    format_properties,
    get_case_insensitive,
    is_duplicate_label_error,
    quote_identifier,
    sql_string,
    submit_load,
    validate_label,
)
from core.labels import build_label
from core.models import AppConfig, DorisConfig, LoadConfig, ObjectStorageLoadConfig, ObjectStorageLoadConfig as S3LoadConfig
from providers.aws.secrets import (
    get_secret_string_from_boto3,
    get_secret_string_from_extension,
)


def get_secret_string(secret_id: str) -> str | None:
    import os

    secret_string = get_secret_string_from_extension(secret_id)
    if secret_string is None and os.environ.get("ALLOW_BOTO3_SECRET_FALLBACK", "").lower() == "true":
        secret_string = get_secret_string_from_boto3(secret_id)
    return secret_string


def get_secret_json(secret_id: str) -> dict:
    import json

    secret_string = get_secret_string(secret_id)
    if secret_string is None:
        raise ConfigError("unable to retrieve secret; check Lambda extension layer and permissions")
    try:
        value = json.loads(secret_string)
    except json.JSONDecodeError as exc:
        raise ConfigError("secret value must be valid JSON") from exc
    if not isinstance(value, dict):
        raise ConfigError("secret JSON root must be an object")
    return value


def load_app_config() -> AppConfig:
    return load_app_config_with_reader(get_secret_string)


def query_load_status(doris: DorisConfig, label: str) -> dict | None:
    validate_label(label)
    sql = f'SHOW LOAD WHERE Label = "{sql_string(label)}"'
    connection = create_doris_connection(doris)
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
            columns = [column[0] for column in cursor.description or []]
            rows = cursor.fetchall()
    finally:
        connection.close()

    for row in rows:
        load_row = row if isinstance(row, dict) else dict(zip(columns, row))
        if str(get_case_insensitive(load_row, "Label", "")) == label:
            return load_row
    return None
