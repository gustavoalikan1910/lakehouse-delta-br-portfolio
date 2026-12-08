"""Captura diária do calendário e resultados da Série A masculina via FBref."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import unicodedata
from typing import Any

from ingestion.settings import MinioSettings


LOGGER = logging.getLogger(__name__)
SOURCE = "soccerdata_fbref"
SOURCE_SYSTEM = "FBref via soccerdata"
LEAGUE_KEY = "BRA-Serie A"
PIPELINE = "fbref_brasileirao_serie_a_schedule"
REQUIRED_FIELDS = {"league", "season", "home_team", "away_team"}


def _managed_league_config() -> dict[str, Any]:
    path = Path(__file__).with_name("league_dict.json")
    content = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(content, dict) or LEAGUE_KEY not in content:
        raise RuntimeError(f"Configuracao da liga {LEAGUE_KEY} nao encontrada em {path}.")
    return content


def ensure_league_config(data_dir: Path) -> Path:
    """Garante a configuracao versionada da Serie A no cache do soccerdata."""
    destination = data_dir / "config" / "league_dict.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    configuration: dict[str, Any] = {}
    if destination.exists():
        loaded = json.loads(destination.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ValueError(f"O arquivo de ligas {destination} deve conter um objeto JSON.")
        configuration = loaded

    managed = _managed_league_config()
    if configuration.get(LEAGUE_KEY) != managed[LEAGUE_KEY]:
        configuration[LEAGUE_KEY] = managed[LEAGUE_KEY]
        temporary = destination.with_suffix(".tmp")
        temporary.write_text(
            json.dumps(configuration, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        temporary.replace(destination)
        LOGGER.info("[EXTRACT][%s] configuracao da liga atualizada: %s", PIPELINE, destination)
    return destination


def _column_name(value: object) -> str:
    if isinstance(value, tuple):
        value = "_".join(str(part) for part in value if str(part).strip())
    normalized = unicodedata.normalize("NFKD", str(value)).encode("ascii", "ignore").decode()
    normalized = re.sub(r"[^a-zA-Z0-9]+", "_", normalized).strip("_").lower()
    if not normalized:
        raise ValueError(f"Nome de coluna invalido: {value!r}.")
    return normalized


def dataframe_to_records(dataframe: Any) -> list[dict[str, Any]]:
    """Converte o DataFrame do soccerdata em registros JSON com colunas estáveis."""
    flattened = dataframe.reset_index().copy()
    columns = [_column_name(column) for column in flattened.columns]
    if len(columns) != len(set(columns)):
        raise ValueError("A normalizacao gerou nomes de colunas duplicados.")
    flattened.columns = columns
    records = json.loads(
        flattened.to_json(orient="records", date_format="iso", force_ascii=False)
    )
    if not isinstance(records, list) or not all(isinstance(item, dict) for item in records):
        raise ValueError("Nao foi possivel converter o calendario em registros JSON.")
    return records


def _fbref_reader(
    soccerdata: Any,
    season: int,
    data_dir: Path,
    browser_path: str | None,
) -> Any:
    """Cria o leitor FBref com opções compatíveis com Chrome em container."""
    from seleniumbase import Driver

    def init_docker_webdriver(self: Any) -> Any:
        proxy = self.proxy()
        resolver_rules = None
        if proxy is not None:
            resolver_rules = "MAP * ~NOTFOUND , EXCLUDE 127.0.0.1"
        driver = Driver(
            uc=True,
            headless=self.headless,
            binary_location=self.path_to_browser,
            host_resolver_rules=resolver_rules,
            proxy=proxy,
            no_sandbox=True,
            disable_gpu=True,
            chromium_arg="--disable-dev-shm-usage,--user-data-dir=/tmp/chrome-profile",
            driver_version="keep",
        )
        if self.headers:
            driver.execute_cdp_cmd("Network.setExtraHTTPHeaders", {"headers": self.headers})
        return driver

    soccerdata.FBref._init_webdriver = init_docker_webdriver
    return soccerdata.FBref(
        leagues=LEAGUE_KEY,
        seasons=season,
        data_dir=data_dir / "data" / "FBref",
        path_to_browser=browser_path or None,
        headless=True,
    )


def fetch_records(season: int, data_dir: Path, browser_path: str | None) -> list[dict[str, Any]]:
    """Consulta somente o calendário/resultados solicitado ao FBref."""
    ensure_league_config(data_dir)
    try:
        import soccerdata as sd
    except ImportError as error:
        raise RuntimeError("A dependencia soccerdata nao esta instalada no python-runner.") from error

    LOGGER.info("[EXTRACT][%s] inicio: liga=%s temporada=%s", PIPELINE, LEAGUE_KEY, season)
    reader = _fbref_reader(sd, season, data_dir, browser_path)
    return dataframe_to_records(reader.read_schedule(force_cache=False))


def validate_records(records: list[dict[str, Any]], season: int) -> None:
    if not records:
        raise ValueError("O FBref nao retornou partidas para a temporada solicitada.")
    for index, record in enumerate(records):
        missing = REQUIRED_FIELDS - record.keys()
        if missing:
            raise ValueError(f"Registro {index} sem campos obrigatorios: {sorted(missing)}")
        if str(record["season"]) != str(season):
            raise ValueError(f"Registro {index} possui temporada inesperada: {record['season']!r}.")


def build_payload(records: list[dict[str, Any]], season: int, extracted_at: datetime) -> dict[str, Any]:
    return {
        "metadata": {
            "source": SOURCE,
            "source_system": SOURCE_SYSTEM,
            "league": LEAGUE_KEY,
            "season": season,
            "dataset": "schedule",
            "extracted_at_utc": extracted_at.astimezone(timezone.utc).isoformat(),
            "record_count": len(records),
        },
        "data": records,
    }


def destination(season: int, reference_date: date, landing_path: Path) -> tuple[Path, str]:
    filename = f"schedule_{season}_{reference_date:%Y%m%d}.json"
    relative = (
        Path("soccerdata")
        / PIPELINE
        / f"season={season}"
        / f"reference_date={reference_date.isoformat()}"
        / filename
    )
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
        raise RuntimeError("O checksum do objeto no MinIO nao corresponde ao arquivo local.")
    LOGGER.info("[EXTRACT][%s] MinIO validado: s3://%s/%s", PIPELINE, bucket, key)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--season", type=int, default=date.today().year)
    parser.add_argument("--reference-date", type=date.fromisoformat, default=date.today())
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parse_args()
    data_dir = Path(os.getenv("SOCCERDATA_DIR", "/app/soccerdata"))
    records = fetch_records(args.season, data_dir, os.getenv("SOCCERDATA_BROWSER_PATH"))
    validate_records(records, args.season)
    payload = build_payload(records, args.season, datetime.now(timezone.utc))
    local_path, object_key = destination(
        args.season,
        args.reference_date,
        Path(os.getenv("LANDING_PATH", "data/landing")),
    )
    checksum = write_atomically(local_path, payload)
    LOGGER.info(
        "[EXTRACT][%s] landing criada: registros=%s caminho=%s",
        PIPELINE,
        len(records),
        local_path,
    )
    upload_and_validate(local_path, object_key, checksum)



if __name__ == "__main__":
    main()
