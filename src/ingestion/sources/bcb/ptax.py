"""Pipeline de teste da cotação PTAX do Banco Central do Brasil."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import time
from typing import Any
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from ingestion.settings import MinioSettings


LOGGER = logging.getLogger(__name__)
SOURCE = "bcb_ptax"
PTAX_ENDPOINT = (
    "https://olinda.bcb.gov.br/olinda/servico/PTAX/versao/v1/odata/"
    "CotacaoDolarPeriodo(dataInicial=@dataInicial,dataFinalCotacao=@dataFinalCotacao)"
)


def build_url(start_date: date, end_date: date) -> str:
    params = {
        "@dataInicial": f"'{start_date:%m-%d-%Y}'",
        "@dataFinalCotacao": f"'{end_date:%m-%d-%Y}'",
        "$format": "json",
        "$select": "cotacaoCompra,cotacaoVenda,dataHoraCotacao",
    }
    return f"{PTAX_ENDPOINT}?{urlencode(params)}"


def fetch_records(start_date: date, end_date: date, attempts: int = 3) -> list[dict[str, Any]]:
    request = Request(
        build_url(start_date, end_date),
        headers={"Accept": "application/json", "User-Agent": "deltalake-eng-dados/1.0"},
    )
    for attempt in range(1, attempts + 1):
        try:
            with urlopen(request, timeout=30) as response:
                payload = json.load(response)
            records = payload.get("value")
            if not isinstance(records, list):
                raise ValueError("A resposta do BCB não contém uma lista em 'value'.")
            records.sort(key=lambda item: str(item.get("dataHoraCotacao", "")))
            return records
        except (TimeoutError, URLError) as error:
            if attempt == attempts:
                raise RuntimeError("Não foi possível consultar a API do BCB.") from error
            LOGGER.warning("Tentativa %s falhou; uma nova tentativa será feita.", attempt)
            time.sleep(2 ** (attempt - 1))
    raise AssertionError("Fluxo de tentativas terminou de forma inesperada.")


def validate_records(records: list[dict[str, Any]]) -> None:
    if not records:
        raise ValueError("A API do BCB não retornou cotações para o período.")
    required = {"cotacaoCompra", "cotacaoVenda", "dataHoraCotacao"}
    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise ValueError(f"Registro {index} precisa ser um objeto JSON.")
        missing = required - record.keys()
        if missing:
            raise ValueError(f"Registro {index} sem campos obrigatórios: {sorted(missing)}")


def build_payload(
    records: list[dict[str, Any]],
    start_date: date,
    end_date: date,
    extracted_at: datetime,
) -> dict[str, Any]:
    return {
        "metadata": {
            "source": SOURCE,
            "source_system": "Banco Central do Brasil - PTAX",
            "extracted_at_utc": extracted_at.astimezone(timezone.utc).isoformat(),
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "record_count": len(records),
        },
        "data": records,
    }


def destination(start_date: date, end_date: date, landing_path: Path) -> tuple[Path, str]:
    filename = f"ptax_{start_date:%Y%m%d}_{end_date:%Y%m%d}.json"
    relative = Path(SOURCE) / f"reference_date={end_date.isoformat()}" / filename
    return landing_path / relative, relative.as_posix()


def write_atomically(path: Path, payload: dict[str, Any]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(content, encoding="utf-8")
    temporary.replace(path)
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def upload_and_validate(path: Path, object_key: str, checksum: str) -> None:
    settings = MinioSettings.from_env()
    bucket = os.getenv("MINIO_TARGET_BUCKET", "eng-dev").strip() or "eng-dev"
    prefix = os.getenv("MINIO_LANDING_PREFIX", settings.landing_prefix).strip("/")
    key = f"{prefix}/{object_key}"

    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=settings.endpoint,
        aws_access_key_id=settings.access_key,
        aws_secret_access_key=settings.secret_key,
        region_name="us-east-1",
    )
    client.upload_file(
        str(path),
        bucket,
        key,
        ExtraArgs={
            "ContentType": "application/json",
            "Metadata": {"sha256": checksum, "source": SOURCE},
        },
    )
    head = client.head_object(Bucket=bucket, Key=key)
    if head.get("Metadata", {}).get("sha256") != checksum:
        raise RuntimeError("O checksum do objeto no MinIO não corresponde ao arquivo local.")
    LOGGER.info("Arquivo validado no MinIO: s3://%s/%s", bucket, key)


def parse_args() -> argparse.Namespace:
    today = date.today()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date", type=date.fromisoformat, default=today - timedelta(days=7))
    parser.add_argument("--end-date", type=date.fromisoformat, default=today)
    parser.add_argument("--input-json", type=Path, help="Usa um arquivo no formato de resposta da API.")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()
    if args.start_date > args.end_date:
        raise ValueError("A data inicial não pode ser posterior à data final.")

    if args.input_json is None:
        records = fetch_records(args.start_date, args.end_date)
    else:
        with args.input_json.open(encoding="utf-8") as source:
            payload = json.load(source)
        records = payload.get("value") if isinstance(payload, dict) else None
        if not isinstance(records, list):
            raise ValueError("O arquivo de entrada precisa conter uma lista em 'value'.")
    validate_records(records)
    extracted_at = datetime.now(timezone.utc)
    payload = build_payload(records, args.start_date, args.end_date, extracted_at)
    local_path, object_key = destination(
        args.start_date,
        args.end_date,
        Path(os.getenv("LANDING_PATH", "data/landing")),
    )
    checksum = write_atomically(local_path, payload)
    LOGGER.info("Landing local criada: %s (%s registros)", local_path, len(records))
    upload_and_validate(local_path, object_key, checksum)


if __name__ == "__main__":
    main()
