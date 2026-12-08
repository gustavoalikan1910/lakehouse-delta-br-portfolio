"""Dispatch active objects from load control to supported local Spark handlers.

The load control service remains the source of truth for which tables and layers are active.
Source-specific transformations stay in handlers so that Silver never relies
on unsafe schema or type inference.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from ptax_pipeline import (
    create_spark,
    publish_raw,
    publish_silver,
    required_env,
    s3a_path,
)


def load_control_get(base_url: str, path: str) -> Any:
    """Read a JSON document from the internal load control API."""

    url = f"{base_url.rstrip('/')}{path}"
    try:
        with urlopen(url, timeout=15) as response:
            if response.status != 200:
                raise RuntimeError(f"Controle de Cargas respondeu HTTP {response.status} para {path}")
            return json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError) as error:
        raise RuntimeError(f"Falha ao consultar o Controle de Cargas em {path}: {error}") from error


def active_tables(base_url: str) -> list[dict[str, Any]]:
    tables = load_control_get(base_url, "/api/objects?active_only=true")
    requested_id = os.getenv("LOAD_CONTROL_OBJECT_ID")
    if requested_id is None:
        return tables

    try:
        table_id = int(requested_id)
    except ValueError as error:
        raise RuntimeError("LOAD_CONTROL_OBJECT_ID precisa ser inteiro.") from error
    return [table for table in tables if table["id_object"] == table_id]


def layer_map(base_url: str, table_id: int) -> dict[str, dict[str, Any]]:
    layers = load_control_get(base_url, f"/api/objects/{table_id}/instances?active_only=true")
    mapped = {layer["nm_stage"]: layer for layer in layers}
    missing = {"raw", "silver"} - mapped.keys()
    if missing:
        missing_names = ", ".join(sorted(missing))
        raise RuntimeError(f"Objeto cadastrado {table_id} sem camada(s) ativa(s): {missing_names}.")
    return mapped


def validate_ptax_layers(layers: dict[str, dict[str, Any]]) -> None:
    raw = layers["raw"]
    silver = layers["silver"]
    if raw["nm_instance_type"] != "raw_autoloader_explode_data":
        raise RuntimeError(f"Tipo raw PTAX nao suportado: {raw['nm_instance_type']}.")
    if raw["nm_source_format"] != "json":
        raise RuntimeError(f"Formato raw PTAX nao suportado: {raw['nm_source_format']}.")
    if silver["nm_instance_type"] != "silver_delta_merge":
        raise RuntimeError(f"Tipo silver PTAX nao suportado: {silver['nm_instance_type']}.")
    if not silver["ds_key_columns"]:
        raise RuntimeError("A camada silver PTAX exige chave primaria no Controle de Cargas.")


def run_ptax(table: dict[str, Any], layers: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Run the validated PTAX transformation using local Delta paths."""

    validate_ptax_layers(layers)
    landing_root = Path(required_env("LANDING_ROOT"))
    landing_path = landing_root / f"{table['nm_object_schema']}_{table['nm_object']}"
    if not landing_path.is_dir():
        raise FileNotFoundError(
            f"Landing nao encontrada para {table['nm_object_schema']}.{table['nm_object']}: {landing_path}"
        )

    bucket = required_env("MINIO_TARGET_BUCKET")
    identity = f"{table['nm_object_schema']}/{table['nm_object']}"
    raw_path = s3a_path(bucket, f"delta/raw/{identity}")
    silver_path = s3a_path(bucket, f"delta/silver/{identity}")
    checkpoint_path = s3a_path(bucket, f"checkpoints/{identity}/landing_to_raw")

    spark = create_spark()
    try:
        publish_raw(spark, str(landing_path), raw_path, checkpoint_path)
        silver_rows = publish_silver(spark, raw_path, silver_path)
    finally:
        spark.stop()

    return {
        "table": f"{table['nm_object_schema']}.{table['nm_object']}",
        "raw_path": raw_path,
        "silver_path": silver_path,
        "silver_rows": silver_rows,
    }


HANDLERS = {
    ("bcb", "ptax"): run_ptax,
}


def dispatch_table(base_url: str, table: dict[str, Any]) -> dict[str, Any]:
    identity = (table["nm_object_schema"], table["nm_object"])
    handler = HANDLERS.get(identity)
    if handler is None:
        raise RuntimeError(
            "Nao existe handler local para "
            f"{table['nm_object_schema']}.{table['nm_object']}. "
            "Implemente a transformacao antes de ativar a tabela."
        )
    return handler(table, layer_map(base_url, table["id_object"]))


def main() -> None:
    base_url = required_env("LOAD_CONTROL_API_URL")
    tables = active_tables(base_url)
    if not tables:
        raise RuntimeError("O Controle de Cargas nao retornou nenhuma tabela ativa para processar.")

    results = [dispatch_table(base_url, table) for table in tables]
    print(json.dumps({"processed_tables": results}, ensure_ascii=False))


if __name__ == "__main__":
    main()
