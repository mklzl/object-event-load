import os

from core.config import ConfigError, load_app_config as load_config_with_reader
from core.models import AppConfig


def load_app_config() -> AppConfig:
    return load_config_with_reader(get_secret_string)


def get_secret_string(secret_id: str) -> str | None:
    secret = get_secret_string_from_env(secret_id)
    if secret is not None:
        return secret
    return get_secret_string_from_secret_manager(secret_id)


def get_secret_string_from_env(secret_id: str) -> str | None:
    env_name = os.environ.get("GCP_SECRET_JSON_ENV", "DORIS_LOAD_SECRET_JSON")
    value = os.environ.get(env_name)
    if value:
        return value

    secret_file = os.environ.get("GCP_SECRET_FILE")
    if secret_file:
        with open(secret_file, encoding="utf-8") as file:
            return file.read()
    return None


def get_secret_string_from_secret_manager(secret_id: str) -> str:
    try:
        from google.cloud import secretmanager
    except ImportError as exc:
        raise ConfigError("GCP Secret Manager SDK is required; install google-cloud-secret-manager") from exc

    client = secretmanager.SecretManagerServiceClient()
    name = build_secret_version_name(secret_id)
    response = client.access_secret_version(request={"name": name})
    return response.payload.data.decode("utf-8")


def build_secret_version_name(secret_id: str) -> str:
    if "/versions/" in secret_id:
        return secret_id
    if secret_id.startswith("projects/"):
        return f"{secret_id}/versions/latest"

    project_id = os.environ.get("GOOGLE_CLOUD_PROJECT") or os.environ.get("GCP_PROJECT")
    if not project_id:
        raise ConfigError("GOOGLE_CLOUD_PROJECT or GCP_PROJECT environment variable is required")
    return f"projects/{project_id}/secrets/{secret_id}/versions/latest"
