import json
import logging
import os
import urllib.error
import urllib.parse
import urllib.request

from core.config import ConfigError, load_app_config as load_config_with_reader
from core.models import AppConfig

logger = logging.getLogger()


def load_app_config() -> AppConfig:
    return load_config_with_reader(get_secret_string)


def get_secret_json(secret_id: str) -> dict:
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


def get_secret_string(secret_id: str) -> str | None:
    secret_string = get_secret_string_from_extension(secret_id)
    if secret_string is None and os.environ.get("ALLOW_BOTO3_SECRET_FALLBACK", "").lower() == "true":
        secret_string = get_secret_string_from_boto3(secret_id)
    return secret_string


def get_secret_string_from_extension(secret_id: str) -> str | None:
    token = os.environ.get("AWS_SESSION_TOKEN")
    if not token:
        return None

    port = os.environ.get("PARAMETERS_SECRETS_EXTENSION_HTTP_PORT", "2773")
    query = urllib.parse.urlencode({"secretId": secret_id, "versionStage": "AWSCURRENT"})
    url = f"http://localhost:{port}/secretsmanager/get?{query}"
    req = urllib.request.Request(url, headers={"X-Aws-Parameters-Secrets-Token": token})

    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
        logger.warning("Secrets extension request failed: %s", exc)
        return None

    secret_string = payload.get("SecretString")
    if not isinstance(secret_string, str):
        raise ConfigError("Secrets Manager response does not contain SecretString")
    return secret_string


def get_secret_string_from_boto3(secret_id: str) -> str:
    import boto3

    client = boto3.client("secretsmanager")
    payload = client.get_secret_value(SecretId=secret_id)
    secret_string = payload.get("SecretString")
    if not isinstance(secret_string, str):
        raise ConfigError("Secrets Manager response does not contain SecretString")
    return secret_string
