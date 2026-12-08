"""Registro idempotente das tabelas Delta ativas no catalogo Trino."""

from __future__ import annotations

import json
import os
import re
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Variavel obrigatoria ausente: {name}")
    return value


def load_control_get(base_url: str, path: str) -> Any:
    try:
        with urlopen(f"{base_url.rstrip('/')}{path}", timeout=15) as response:
            return json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError) as error:
        raise RuntimeError(f"Falha ao consultar o Controle de Cargas em {path}: {error}") from error


def identifier(value: str, field: str) -> str:
    if not IDENTIFIER_PATTERN.fullmatch(value):
        raise RuntimeError(f"{field} precisa ser um identificador SQL seguro: {value!r}.")
    return value


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def s3a_path(bucket: str, path: str) -> str:
    normalized = path.strip("/")
    if not normalized or normalized.startswith("../") or "/../" in normalized:
        raise RuntimeError(f"ds_target_path precisa ser um path relativo seguro: {path!r}.")
    return f"s3a://{bucket}/{normalized}"


def trino_query(statement: str) -> list[list[Any]]:
    endpoint = os.getenv("TRINO_URL", "http://trino:8080").rstrip("/")
    headers = {
        "X-Trino-User": os.getenv("TRINO_PIPELINE_USER", "load_control_pipeline"),
        "X-Trino-Catalog": os.getenv("TRINO_CATALOG", "lakehouse"),
    }
    request = Request(f"{endpoint}/v1/statement", data=statement.encode("utf-8"), headers=headers, method="POST")
    rows: list[list[Any]] = []
    try:
        with urlopen(request, timeout=30) as response:
            payload = json.loads(response.read().decode("utf-8"))
        while True:
            if "error" in payload:
                raise RuntimeError(f"Trino recusou a operacao: {payload['error']['message']}")
            rows.extend(payload.get("data", []))
            next_uri = payload.get("nextUri")
            if not next_uri:
                return rows
            with urlopen(Request(next_uri, headers=headers), timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError) as error:
        raise RuntimeError(f"Falha ao registrar tabela no Trino: {error}") from error


def register_layer(bucket: str, table: dict[str, Any], layer: dict[str, Any]) -> str:
    catalog = identifier(os.getenv("TRINO_CATALOG", "lakehouse"), "TRINO_CATALOG")
    schema_name = f"{identifier(layer['nm_stage'], 'nm_stage')}_{identifier(table['nm_object_schema'], 'nm_object_schema')}"
    table_name = identifier(table["nm_object"], "nm_object")
    location = s3a_path(bucket, layer["ds_target_path"])
    trino_query(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}")
    exists = trino_query(
        f"SELECT 1 FROM {catalog}.information_schema.tables "
        f"WHERE table_schema = {sql_literal(schema_name)} AND table_name = {sql_literal(table_name)} LIMIT 1"
    )
    if not exists:
        trino_query(
            f"CALL {catalog}.system.register_table(schema_name => {sql_literal(schema_name)}, "
            f"table_name => {sql_literal(table_name)}, table_location => {sql_literal(location)})"
        )
    return f"{catalog}.{schema_name}.{table_name}"


def main() -> None:
    base_url = required_env("LOAD_CONTROL_API_URL")
    bucket = required_env("MINIO_TARGET_BUCKET")
    tables = load_control_get(base_url, "/api/objects?active_only=true")
    registered: list[str] = []
    for table in tables:
        layers = load_control_get(base_url, f"/api/objects/{table['id_object']}/instances?active_only=true")
        active = {layer["nm_stage"]: layer for layer in layers}
        for layer_name in ("raw", "silver"):
            if layer_name not in active:
                raise RuntimeError(f"{table['nm_object_schema']}.{table['nm_object']} nao possui camada {layer_name} ativa.")
            registered.append(register_layer(bucket, table, active[layer_name]))
    print(json.dumps({"registered_tables": registered}, ensure_ascii=False))


if __name__ == "__main__":
    main()
