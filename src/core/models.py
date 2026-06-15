from dataclasses import dataclass


@dataclass(frozen=True)
class DorisConfig:
    host: str
    port: int
    user: str
    password: str
    database: str
    table: str


@dataclass(frozen=True)
class ObjectStorageLoadConfig:
    region: str
    endpoint: str
    access_key: str
    secret_key: str
    provider: str = "S3"
    uri_scheme: str = "s3"


@dataclass(frozen=True)
class LoadConfig:
    file_format: str = "CSV"
    column_separator: str | None = ","
    line_delimiter: str | None = None
    columns: tuple[str, ...] = ()
    timeout: str = "3600"
    max_filter_ratio: str | None = None
    strict_mode: str | None = None


class AppConfig:
    def __init__(
        self,
        doris: DorisConfig,
        storage: ObjectStorageLoadConfig | None = None,
        load: LoadConfig | None = None,
        s3: ObjectStorageLoadConfig | None = None,
    ) -> None:
        self.doris = doris
        self.storage = storage or s3
        if self.storage is None:
            raise TypeError("AppConfig requires storage or s3")
        self.load = load or LoadConfig()

    @property
    def s3(self) -> ObjectStorageLoadConfig:
        return self.storage


@dataclass(frozen=True)
class ObjectCreatedEvent:
    provider: str
    bucket: str
    key: str
    object_identity: str = ""

    @property
    def uri(self) -> str:
        return f"s3://{self.bucket}/{self.key}"
