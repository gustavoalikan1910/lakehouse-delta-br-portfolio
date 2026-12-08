"""Extrator incremental da FIPE para landing bruta e manifestos retomáveis."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import logging
import os
from pathlib import Path
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from ingestion.settings import MinioSettings

LOGGER = logging.getLogger(__name__)
API_BASE_URL = "https://fipe.parallelum.com.br/api/v2"
TIMEZONE = ZoneInfo("America/Sao_Paulo")
DEFAULT_MAX_REQUESTS = 800
ENTITY_ORDER = ("references", "brands", "models", "model_years", "prices")


@dataclass(frozen=True)
class RequestItem:
    entity: str
    relative_path: str
    endpoint: str


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} e obrigatorio para a carga FIPE.")
    return value


def json_bytes(payload: Any) -> bytes:
    """Mantém o JSON da API sem envelope ou transformação semântica."""
    return (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


class FipeClient:
    def __init__(self, token: str, max_requests: int, attempts: int = 4) -> None:
        self.token = token
        self.max_requests = max_requests
        self.attempts = attempts
        self.requests = 0

    def get(self, endpoint: str, reference_code: str | None = None) -> Any:
        if self.requests >= self.max_requests:
            raise StopIteration("Orcamento de requisicoes FIPE atingido.")
        query = urlencode({"reference": reference_code}) if reference_code else ""
        url = f"{API_BASE_URL}/{endpoint.lstrip('/')}" + (f"?{query}" if query else "")
        request = Request(url, headers={"Accept": "application/json", "X-Subscription-Token": self.token})
        for attempt in range(1, self.attempts + 1):
            try:
                with urlopen(request, timeout=45) as response:
                    self.requests += 1
                    return json.load(response)
            except HTTPError as error:
                self.requests += 1
                if error.code in {401, 404}:
                    raise RuntimeError(f"FIPE respondeu HTTP {error.code} para {endpoint}.") from error
                if error.code == 429:
                    raise StopIteration("Limite da FIPE atingido; retomar no proximo ciclo.") from error
                if attempt == self.attempts or not 500 <= error.code < 600:
                    raise RuntimeError(f"FIPE respondeu HTTP {error.code} para {endpoint}.") from error
            except (TimeoutError, URLError) as error:
                if attempt == self.attempts:
                    raise RuntimeError(f"Falha de rede na FIPE para {endpoint}.") from error
            time.sleep(min(30, 2 ** (attempt - 1)))
        raise AssertionError("Tentativas da FIPE encerradas inesperadamente.")


class LandingStore:
    def __init__(self, landing_root: Path, snapshot_date: str, reference_code: str) -> None:
        self.landing_root = landing_root
        self.snapshot_date = snapshot_date
        self.reference_code = reference_code
        self.manifest_path = (
            landing_root / "fipe_manifests" / f"reference_date={snapshot_date}" /
            f"reference_code={reference_code}" / "manifest.json"
        )
        self.manifest = self._read_manifest()
        self.settings = MinioSettings.from_env()
        self.bucket = os.getenv("MINIO_TARGET_BUCKET", "eng-dev").strip() or "eng-dev"
        self.prefix = os.getenv("MINIO_LANDING_PREFIX", self.settings.landing_prefix).strip("/")

    def _read_manifest(self) -> dict[str, dict[str, Any]]:
        if not self.manifest_path.exists():
            return {}
        loaded = json.loads(self.manifest_path.read_text(encoding="utf-8"))
        return loaded.get("items", {}) if isinstance(loaded, dict) else {}

    def _local_path(self, item: RequestItem) -> Path:
        return self.landing_root / item.relative_path

    def completed_payload(self, item: RequestItem) -> Any | None:
        entry = self.manifest.get(item.relative_path)
        path = self._local_path(item)
        if entry and entry.get("status") == "success" and path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
        return None

    def save(self, item: RequestItem, payload: Any) -> None:
        path = self._local_path(item)
        content = json_bytes(payload)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_bytes(content)
        temporary.replace(path)
        checksum = hashlib.sha256(content).hexdigest()
        self._upload(path, item.relative_path, checksum)
        self.manifest[item.relative_path] = {
            "status": "success", "endpoint": item.endpoint, "checksum": checksum,
            "saved_at": datetime.now(TIMEZONE).isoformat(),
        }
        self._write_manifest()

    def _upload(self, path: Path, relative_path: str, checksum: str) -> None:
        import boto3
        key = f"{self.prefix}/{relative_path}"
        client = boto3.client("s3", endpoint_url=self.settings.endpoint, aws_access_key_id=self.settings.access_key, aws_secret_access_key=self.settings.secret_key, region_name="us-east-1")
        client.upload_file(str(path), self.bucket, key, ExtraArgs={"ContentType": "application/json", "Metadata": {"sha256": checksum, "source": "fipe"}})
        if client.head_object(Bucket=self.bucket, Key=key).get("Metadata", {}).get("sha256") != checksum:
            raise RuntimeError(f"Checksum invalido no MinIO para {relative_path}.")

    def _write_manifest(self) -> None:
        document = {"reference_code": self.reference_code, "reference_date": self.snapshot_date, "items": self.manifest}
        self.write_json_document(self.manifest_path.relative_to(self.landing_root).as_posix(), document)

    def write_json_document(self, relative_path: str, document: dict[str, Any]) -> None:
        path = self.landing_root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        content = json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8") + b"\n"
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_bytes(content)
        temporary.replace(path)
        self._upload(path, relative_path, hashlib.sha256(content).hexdigest())


class ModelYearsCursor:
    """Progresso durável do backfill de anos, independente do snapshot diário."""

    def __init__(self, store: LandingStore, vehicle_type: str) -> None:
        self.store = store
        self.vehicle_type = vehicle_type
        self.relative_path = (
            f"fipe_progress/reference_code={store.reference_code}/"
            f"vehicle_type={vehicle_type}/model_years.json"
        )
        self.path = store.landing_root / self.relative_path
        self.completed_model_keys = self._load_or_bootstrap()

    @staticmethod
    def model_key(brand_code: str, model_code: str) -> str:
        return f"{brand_code}/{model_code}"

    def is_completed(self, brand_code: str, model_code: str) -> bool:
        return self.model_key(brand_code, model_code) in self.completed_model_keys

    def mark_completed(self, brand_code: str, model_code: str) -> None:
        key = self.model_key(brand_code, model_code)
        if key in self.completed_model_keys:
            return
        self.completed_model_keys.add(key)
        self._persist()

    def _load_or_bootstrap(self) -> set[str]:
        if self.path.exists():
            loaded = json.loads(self.path.read_text(encoding="utf-8"))
            keys = loaded.get("completed_model_keys", []) if isinstance(loaded, dict) else []
            if not isinstance(keys, list) or not all(isinstance(key, str) for key in keys):
                raise RuntimeError(f"Cursor FIPE invalido em {self.relative_path}.")
            return set(keys)
        completed = self._bootstrap_from_landing()
        self.completed_model_keys = completed
        self._persist()
        return completed

    def _bootstrap_from_landing(self) -> set[str]:
        pattern = (
            "fipe_model_years/reference_date=*/"
            f"reference_code={self.store.reference_code}/"
            f"vehicle_type={self.vehicle_type}/brand_code=*/model_code=*/years.json"
        )
        completed: set[str] = set()
        for years_path in self.store.landing_root.glob(pattern):
            parts = years_path.relative_to(self.store.landing_root).parts
            brand_part = next((part for part in parts if part.startswith("brand_code=")), "")
            model_part = next((part for part in parts if part.startswith("model_code=")), "")
            brand_code = brand_part.removeprefix("brand_code=")
            model_code = model_part.removeprefix("model_code=")
            if brand_code and model_code:
                completed.add(self.model_key(brand_code, model_code))
        return completed

    def _persist(self) -> None:
        self.store.write_json_document(
            self.relative_path,
            {
                "entity": "model_years",
                "reference_code": self.store.reference_code,
                "vehicle_type": self.vehicle_type,
                "completed_model_keys": sorted(self.completed_model_keys),
                "updated_at": datetime.now(TIMEZONE).isoformat(),
            },
        )


def item(entity: str, snapshot: str, reference: str, suffix: str, endpoint: str) -> RequestItem:
    return RequestItem(entity, f"fipe_{entity}/reference_date={snapshot}/reference_code={reference}/{suffix}", endpoint)


def as_list(payload: Any, endpoint: str) -> list[dict[str, Any]]:
    if not isinstance(payload, list) or not all(isinstance(row, dict) for row in payload):
        raise RuntimeError(f"Resposta invalida da FIPE para {endpoint}: lista esperada.")
    return payload


def fetch(client: FipeClient, store: LandingStore, request: RequestItem, reference: str | None, through: str) -> Any:
    if ENTITY_ORDER.index(request.entity) > ENTITY_ORDER.index(through):
        raise RuntimeError(f"Entidade {request.entity} bloqueada pelo limite {through}.")
    resumed = store.completed_payload(request)
    if resumed is not None:
        return resumed
    payload = client.get(request.endpoint, reference)
    store.save(request, payload)
    return payload


def latest_reference(references: list[dict[str, Any]]) -> str:
    codes = [str(row.get("code")) for row in references if str(row.get("code", "")).isdigit()]
    if not codes:
        raise RuntimeError("A FIPE nao retornou codigo de referencia valido.")
    return str(max(map(int, codes)))


def crawl(client: FipeClient, store: LandingStore, vehicle_type: str, through: str) -> None:
    reference = store.reference_code
    brands_request = item("brands", store.snapshot_date, reference, f"vehicle_type={vehicle_type}/brands.json", f"{vehicle_type}/brands")
    brands = as_list(fetch(client, store, brands_request, reference, through), brands_request.endpoint)
    if through == "brands":
        return
    model_years_cursor = ModelYearsCursor(store, vehicle_type) if through == "model_years" else None
    for brand in brands:
        brand_code = str(brand.get("code", ""))
        if not brand_code:
            continue
        models_request = item("models", store.snapshot_date, reference, f"vehicle_type={vehicle_type}/brand_code={brand_code}/models.json", f"{vehicle_type}/brands/{brand_code}/models")
        models = as_list(fetch(client, store, models_request, reference, through), models_request.endpoint)
        if through == "models":
            continue
        for model in models:
            model_code = str(model.get("code", ""))
            if not model_code:
                continue
            if model_years_cursor and model_years_cursor.is_completed(brand_code, model_code):
                continue
            years_endpoint = f"{vehicle_type}/brands/{brand_code}/models/{model_code}/years"
            years_request = item("model_years", store.snapshot_date, reference, f"vehicle_type={vehicle_type}/brand_code={brand_code}/model_code={model_code}/years.json", years_endpoint)
            years = as_list(fetch(client, store, years_request, reference, through), years_endpoint)
            if model_years_cursor:
                model_years_cursor.mark_completed(brand_code, model_code)
                continue
            if through == "model_years":
                continue
            for year in years:
                year_id = str(year.get("code", ""))
                if not year_id:
                    continue
                price_endpoint = f"{years_endpoint}/{year_id}"
                price_request = item("prices", store.snapshot_date, reference, f"vehicle_type={vehicle_type}/brand_code={brand_code}/model_code={model_code}/year_id={year_id}/price.json", price_endpoint)
                fetch(client, store, price_request, reference, through)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", help="Referencia FIPE; padrao: vigente.")
    parser.add_argument("--vehicle-type", default="cars", choices=("cars", "motorcycles", "trucks"))
    parser.add_argument("--max-requests", type=int, default=int(os.getenv("FIPE_MAX_REQUESTS", DEFAULT_MAX_REQUESTS)))
    parser.add_argument("--through", choices=("brands", "models", "model_years", "prices"), default="prices", help="Ultima entidade permitida neste ciclo.")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    if not 1 <= args.max_requests <= 1000:
        raise ValueError("--max-requests deve estar entre 1 e 1000.")
    client = FipeClient(required_env("FIPE_API_TOKEN"), args.max_requests)
    snapshot = datetime.now(TIMEZONE).date().isoformat()
    initial_references = as_list(client.get("references"), "references")
    reference = args.reference or latest_reference(initial_references)
    store = LandingStore(Path(os.getenv("LANDING_PATH", "data/landing")), snapshot, reference)
    references_request = item("references", snapshot, reference, "references.json", "references")
    store.save(references_request, initial_references)
    try:
        crawl(client, store, args.vehicle_type, args.through)
    except StopIteration as stop:
        LOGGER.warning("FIPE pausada apos %s chamadas: %s", client.requests, stop)
        return
    LOGGER.info("FIPE concluida para referencia %s com %s chamadas.", reference, client.requests)


if __name__ == "__main__":
    main()