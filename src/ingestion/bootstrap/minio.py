"""Cria os recursos iniciais do MinIO de forma idempotente."""

import logging

import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError

from ingestion.settings import MinioSettings


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
LOGGER = logging.getLogger(__name__)


def create_s3_client(settings: MinioSettings) -> BaseClient:
    return boto3.client(
        "s3",
        endpoint_url=settings.endpoint,
        aws_access_key_id=settings.access_key,
        aws_secret_access_key=settings.secret_key,
        region_name="us-east-1",
    )


def ensure_bucket(client: BaseClient, bucket: str) -> bool:
    """Garante a existência do bucket e informa se ele foi criado."""
    try:
        client.head_bucket(Bucket=bucket)
        LOGGER.info("Bucket '%s' já existe.", bucket)
        return False
    except ClientError as error:
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status not in {403, 404}:
            raise

    client.create_bucket(Bucket=bucket)
    LOGGER.info("Bucket '%s' criado com sucesso.", bucket)
    return True


def ensure_prefix(client: BaseClient, bucket: str, prefix: str) -> None:
    """Cria um marcador vazio para representar a pasta no console S3."""
    client.put_object(Bucket=bucket, Key=prefix, Body=b"")
    LOGGER.info("Prefixo '%s' garantido no bucket '%s'.", prefix, bucket)


def main() -> None:
    settings = MinioSettings.from_env()
    client = create_s3_client(settings)
    for bucket in settings.buckets:
        ensure_bucket(client, bucket)
        ensure_prefix(client, bucket, settings.landing_prefix)


if __name__ == "__main__":
    main()
