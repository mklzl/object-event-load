import re
from typing import Any

import pymysql

from core.config import ConfigError, IDENTIFIER_RE
from core.models import AppConfig, DorisConfig


def build_s3_load_sql(config: AppConfig, bucket: str, key: str, label: str) -> str:
    validate_label(label)

    load = config.load
    storage = config.storage
    data_uri = f"{storage.uri_scheme}://{bucket}/{key}"
    data_clauses = [
        f'DATA INFILE("{sql_string(data_uri)}")',
        f"INTO TABLE {quote_identifier(config.doris.table)}",
    ]

    if load.column_separator is not None:
        data_clauses.append(f'COLUMNS TERMINATED BY "{sql_string(load.column_separator)}"')
    if load.line_delimiter is not None:
        data_clauses.append(f'LINES TERMINATED BY "{sql_string(load.line_delimiter)}"')
    if load.file_format:
        data_clauses.append(f'FORMAT AS "{sql_string(load.file_format)}"')
    if load.columns:
        columns_sql = ", ".join(quote_identifier(column) for column in load.columns)
        data_clauses.append(f"({columns_sql})")

    s3_properties = {
        "provider": storage.provider,
        "s3.endpoint": storage.endpoint,
        "s3.region": storage.region,
        "s3.access_key": storage.access_key,
        "s3.secret_key": storage.secret_key,
    }
    load_properties = {"timeout": load.timeout}
    if load.max_filter_ratio is not None:
        load_properties["max_filter_ratio"] = load.max_filter_ratio
    if load.strict_mode is not None:
        load_properties["strict_mode"] = load.strict_mode

    return "\n".join(
        [
            f"LOAD LABEL {quote_identifier(config.doris.database)}.{label}",
            "(",
            "    " + "\n    ".join(data_clauses),
            ")",
            "WITH S3",
            "(",
            format_properties(s3_properties, indent="    "),
            ")",
            "PROPERTIES",
            "(",
            format_properties(load_properties, indent="    "),
            ");",
        ]
    )


def submit_load(doris: DorisConfig, sql: str) -> None:
    connection = create_doris_connection(doris)
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql)
    finally:
        connection.close()


def query_load_status(doris: DorisConfig, label: str) -> dict[str, Any] | None:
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


def create_doris_connection(doris: DorisConfig) -> Any:
    return pymysql.connect(
        host=doris.host,
        port=doris.port,
        user=doris.user,
        password=doris.password,
        database=doris.database,
        connect_timeout=10,
        read_timeout=20,
        write_timeout=20,
        autocommit=True,
    )


def format_properties(properties: dict[str, str], indent: str) -> str:
    lines = []
    items = list(properties.items())
    for idx, (key, value) in enumerate(items):
        comma = "," if idx < len(items) - 1 else ""
        lines.append(f'{indent}"{sql_string(key)}" = "{sql_string(value)}"{comma}')
    return "\n".join(lines)


def quote_identifier(identifier: str) -> str:
    if not IDENTIFIER_RE.match(identifier):
        raise ConfigError(f"invalid Doris identifier: {identifier}")
    return f"`{identifier}`"


def validate_label(label: str) -> None:
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$", label):
        raise ConfigError(f"invalid Doris load label: {label}")


def sql_string(value: str) -> str:
    return (
        str(value)
        .replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
        .replace('"', '\\"')
    )


def is_duplicate_label_error(exc: Exception) -> bool:
    message = str(exc).lower()
    return "label" in message and ("already" in message or "exist" in message or "used" in message)


def get_case_insensitive(row: dict[str, Any], key: str, default: Any = None) -> Any:
    key_lower = key.lower()
    for row_key, value in row.items():
        if str(row_key).lower() == key_lower:
            return value
    return default
