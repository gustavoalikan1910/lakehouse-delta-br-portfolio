"""Configurações lidas do ambiente de execução."""

from dataclasses import dataclass
import os


def _required(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ValueError(f"A variável obrigatória {name} não foi definida.")
    return value


@dataclass(frozen=True)
class MinioSettings:
    endpoint: str
    access_key: str
    secret_key: str
    buckets: tuple[str, ...]
    landing_prefix: str

    @classmethod
    def from_env(cls) -> "MinioSettings":
        endpoint = _required("MINIO_ENDPOINT").rstrip("/")
        access_key = _required("MINIO_ROOT_USER")
        secret_key = _required("MINIO_ROOT_PASSWORD")
        buckets = tuple(
            bucket.strip()
            for bucket in _required("MINIO_BUCKETS").split(",")
            if bucket.strip()
        )
        if not buckets:
            raise ValueError("MINIO_BUCKETS deve conter pelo menos um bucket.")

        prefix = os.getenv("MINIO_LANDING_PREFIX", "landing/").strip("/")

        return cls(
            endpoint=endpoint,
            access_key=access_key,
            secret_key=secret_key,
            buckets=buckets,
            landing_prefix=f"{prefix}/" if prefix else "landing/",
        )
