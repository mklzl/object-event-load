import json
import os

from core.config import ConfigError, load_app_config as load_config_with_reader
from core.models import AppConfig


def load_app_config() -> AppConfig:
    return load_config_with_reader(get_secret_string)


def get_secret_string(secret_id: str) -> str | None:
    secret = get_secret_string_from_env(secret_id)
    if secret is not None:
        return secret
    return get_secret_string_from_kms(secret_id)


def get_secret_string_from_env(secret_id: str) -> str | None:
    env_name = os.environ.get("ALIYUN_SECRET_JSON_ENV", "DORIS_LOAD_SECRET_JSON")
    value = os.environ.get(env_name)
    if value:
        return value

    secret_file = os.environ.get("ALIYUN_SECRET_FILE")
    if secret_file:
        with open(secret_file, encoding="utf-8") as file:
            return file.read()
    return None


def get_secret_string_from_kms(secret_id: str) -> str:
    try:
        from aliyunsdkcore.client import AcsClient
        from aliyunsdkkms.request.v20160120.GetSecretValueRequest import GetSecretValueRequest
    except ImportError as exc:
        raise ConfigError(
            "Aliyun KMS SDK is required; install aliyun-python-sdk-core and aliyun-python-sdk-kms"
        ) from exc

    region = os.environ.get("ALIBABA_CLOUD_REGION_ID") or os.environ.get("ALIYUN_REGION_ID")
    if not region:
        raise ConfigError("ALIBABA_CLOUD_REGION_ID or ALIYUN_REGION_ID environment variable is required")

    access_key_id = os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_ID") or os.environ.get("ALIYUN_ACCESS_KEY_ID")
    access_key_secret = os.environ.get("ALIBABA_CLOUD_ACCESS_KEY_SECRET") or os.environ.get(
        "ALIYUN_ACCESS_KEY_SECRET"
    )

    client = AcsClient(access_key_id, access_key_secret, region) if access_key_id and access_key_secret else AcsClient(
        region_id=region
    )
    request = GetSecretValueRequest()
    request.set_accept_format("json")
    request.set_SecretName(secret_id)

    response = client.do_action_with_exception(request)
    payload = json.loads(response.decode("utf-8") if isinstance(response, bytes) else response)
    secret_data = payload.get("SecretData")
    if not isinstance(secret_data, str):
        raise ConfigError("Aliyun KMS GetSecretValue response does not contain SecretData")
    return secret_data
