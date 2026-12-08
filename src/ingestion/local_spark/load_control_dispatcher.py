"""Generic local Spark executor driven by load-control metadata."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, explode, input_file_name, regexp_extract, regexp_replace, to_date, trim
from pyspark.sql.types import ArrayType, DataType, DecimalType, MapType, StructField, StructType

from ptax_pipeline import create_spark, required_env, s3a_path


RAW_TYPE = "landing_to_raw"
SILVER_TYPE = "raw_to_silver"
PROVENANCE_COLUMNS = {"record_file_name", "record_file_path", "source_file", "ingested_at"}
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
SILVER_TRANSFORMS = {"identity", "fipe_vehicle", "fipe_reference", "fipe_brand", "fipe_model", "fipe_model_year", "fipe_price"}




def load_control_get(base_url: str, path: str) -> Any:
    try:
        with urlopen(f"{base_url.rstrip('/')}{path}", timeout=15) as response:
            if response.status != 200:
                raise RuntimeError(f"Controle de Cargas respondeu HTTP {response.status} para {path}.")
            return json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError) as error:
        raise RuntimeError(f"Falha ao consultar o Controle de Cargas em {path}: {error}") from error


def relative_path(value: str, field: str) -> str:
    normalized = value.strip("/")
    if not normalized or normalized.startswith("../") or "/../" in normalized:
        raise RuntimeError(f"{field} precisa ser um path relativo seguro: {value!r}.")
    return normalized


def storage_path(bucket: str, value: str, field: str) -> str:
    return s3a_path(bucket, relative_path(value, field))


def landing_path(value: str) -> str:
    normalized = relative_path(value, "ds_source_path")
    prefix = "landing/"
    if not normalized.startswith(prefix):
        raise RuntimeError(
            f"Input Raw deve iniciar com {prefix!r}; recebido: {value!r}."
        )
    path = Path(required_env("LANDING_ROOT")) / normalized.removeprefix(prefix)
    if not path.is_dir():
        raise FileNotFoundError(f"Landing nao encontrada: {path}")
    return str(path)


def path_exists(spark: SparkSession, path: str) -> bool:
    jpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = jpath.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(filesystem.exists(jpath))


def delete_path(spark: SparkSession, path: str) -> None:
    jpath = spark._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = jpath.getFileSystem(spark._jsc.hadoopConfiguration())
    if filesystem.exists(jpath):
        filesystem.delete(jpath, True)


def write_schema(spark: SparkSession, schema: StructType, path: str) -> None:
    spark.createDataFrame([(schema.json(),)], ["value"]).write.mode("overwrite").text(path)


def merge_compatible_schema(saved: DataType, discovered: DataType, path: str = "root") -> DataType:
    """Permite evolucao aditiva e rejeita remocao ou mudanca de tipo."""
    if isinstance(saved, StructType) and isinstance(discovered, StructType):
        discovered_fields = {field.name: field for field in discovered.fields}
        merged_fields: list[StructField] = []
        for saved_field in saved.fields:
            discovered_field = discovered_fields.pop(saved_field.name, None)
            if discovered_field is None:
                merged_fields.append(saved_field)
                continue
            merged_fields.append(
                StructField(
                    saved_field.name,
                    merge_compatible_schema(saved_field.dataType, discovered_field.dataType, f"{path}.{saved_field.name}"),
                    saved_field.nullable or discovered_field.nullable,
                    saved_field.metadata,
                )
            )
        for discovered_field in discovered.fields:
            if discovered_field.name in discovered_fields:
                merged_fields.append(discovered_field)
        return StructType(merged_fields)
    if isinstance(saved, ArrayType) and isinstance(discovered, ArrayType):
        return ArrayType(merge_compatible_schema(saved.elementType, discovered.elementType, f"{path}[]"), saved.containsNull or discovered.containsNull)
    if isinstance(saved, MapType) and isinstance(discovered, MapType):
        if saved.keyType != discovered.keyType:
            raise RuntimeError(f"Evolucao de schema incompativel em {path}: tipo da chave do mapa mudou.")
        return MapType(saved.keyType, merge_compatible_schema(saved.valueType, discovered.valueType, f"{path}{{}}"), saved.valueContainsNull or discovered.valueContainsNull)
    if saved != discovered:
        raise RuntimeError(f"Evolucao de schema incompativel em {path}: {saved.simpleString()} -> {discovered.simpleString()}.")
    return saved


def persist_compatible_schema(spark: SparkSession, schema: StructType, path: str) -> StructType:
    if not path_exists(spark, path):
        write_schema(spark, schema, path)
        return schema
    saved = StructType.fromJson(json.loads(spark.read.text(path).first()["value"]))
    merged = merge_compatible_schema(saved, schema)
    if merged.json() != saved.json():
        write_schema(spark, merged, path)
    return merged


def source_options(file_format: str) -> dict[str, str]:
    if file_format in {"json_as_is", "json_exploded"}:
        return {"multiLine": "true", "recursiveFileLookup": "true"}
    if file_format == "csv":
        return {"header": "true", "recursiveFileLookup": "true"}
    raise RuntimeError(f"Formato Raw nao suportado: {file_format}.")


def spark_format(file_format: str) -> str:
    return "json" if file_format in {"json_as_is", "json_exploded"} else file_format


def source_schema(spark: SparkSession, input_path: str, file_format: str, schema_path: str) -> StructType:
    reader = spark.read.format(spark_format(file_format))
    for key, value in source_options(file_format).items():
        reader = reader.option(key, value)
    discovered = reader.load(input_path).schema
    return persist_compatible_schema(spark, discovered, schema_path)


def read_active_tables(base_url: str) -> list[dict[str, Any]]:
    tables = load_control_get(base_url, "/api/objects?active_only=true")
    requested_id = os.getenv("LOAD_CONTROL_OBJECT_ID")
    if requested_id is None:
        return tables
    try:
        requested = int(requested_id)
    except ValueError as error:
        raise RuntimeError("LOAD_CONTROL_OBJECT_ID precisa ser inteiro.") from error
    return [table for table in tables if table["id_object"] == requested]


def layers_for_table(base_url: str, table: dict[str, Any]) -> dict[str, dict[str, Any]]:
    rows = load_control_get(base_url, f"/api/objects/{table['id_object']}/instances?active_only=true")
    layers = {row["nm_stage"]: row for row in rows}
    if {"raw", "silver"} - layers.keys():
        raise RuntimeError(f"{table['nm_object_schema']}.{table['nm_object']} precisa de Raw e Silver ativas.")
    raw, silver = layers["raw"], layers["silver"]
    if raw["id_instance_type"] != 1 or raw["nm_instance_type"] != RAW_TYPE:
        raise RuntimeError("Raw deve usar id_instance_type=1 e nm_instance_type=landing_to_raw.")
    if silver["id_instance_type"] != 2 or silver["nm_instance_type"] != SILVER_TYPE:
        raise RuntimeError("Silver deve usar id_instance_type=2 e nm_instance_type=raw_to_silver.")
    if silver["nm_source_format"] != "delta":
        raise RuntimeError("Silver deve usar nm_source_format=delta.")
    if not silver["ds_key_columns"]:
        raise RuntimeError("Silver exige ds_key_columns.")
    if silver.get("ds_transform_rule", "identity") not in SILVER_TRANSFORMS:
        raise RuntimeError(f"Transformacao Silver nao suportada: {silver.get('ds_transform_rule')!r}.")
    return layers


def qualified_name(table: dict[str, Any], layer: dict[str, Any]) -> str:
    return f"{layer['nm_stage']}.{table['nm_object_schema']}.{table['nm_object']}"


def trino_identifier(value: str, field: str) -> str:
    if not IDENTIFIER_PATTERN.fullmatch(value):
        raise RuntimeError(f"{field} precisa ser um identificador SQL seguro: {value!r}.")
    return value


def trino_schema(table: dict[str, Any], layer: dict[str, Any]) -> str:
    return f"{trino_identifier(layer['nm_stage'], 'nm_stage')}_{trino_identifier(table['nm_object_schema'], 'nm_object_schema')}"


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def trino_query(statement: str) -> list[list[Any]]:
    endpoint = os.getenv("TRINO_URL", "http://trino:8080").rstrip("/")
    headers = {"X-Trino-User": os.getenv("TRINO_PIPELINE_USER", "load_control_pipeline"), "X-Trino-Catalog": os.getenv("TRINO_CATALOG", "lakehouse")}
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


def register_layer_in_trino(bucket: str, table: dict[str, Any], layer: dict[str, Any]) -> str:
    catalog = trino_identifier(os.getenv("TRINO_CATALOG", "lakehouse"), "TRINO_CATALOG")
    schema_name = trino_schema(table, layer)
    table_name = trino_identifier(table["nm_object"], "nm_object")
    location = storage_path(bucket, layer["ds_target_path"], "ds_target_path")
    trino_query(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}")
    existing = trino_query(f"SELECT 1 FROM {catalog}.information_schema.tables WHERE table_schema = {sql_literal(schema_name)} AND table_name = {sql_literal(table_name)} LIMIT 1")
    if not existing:
        trino_query(f"CALL {catalog}.system.register_table(schema_name => {sql_literal(schema_name)}, table_name => {sql_literal(table_name)}, table_location => {sql_literal(location)})")
    return f"{catalog}.{schema_name}.{table_name}"

def fipe_context(batch: Any) -> Any:
    """Extrai chaves de navegação do caminho, sem alterar o JSON Raw."""
    result = batch
    for column_name in ("reference_date", "reference_code", "vehicle_type", "brand_code", "model_code", "year_id"):
        result = result.withColumn(column_name, regexp_extract(col("record_file_path"), rf"{column_name}=([^/]+)", 1))
    return result


def validate_fipe(result: Any, fields: list[str], transform: str) -> Any:
    invalid = " OR ".join(f"`{field}` IS NULL OR trim(CAST(`{field}` AS STRING)) = ''" for field in fields)
    if result.filter(invalid).limit(1).count():
        raise RuntimeError(f"FIPE possui registro invalido para transformacao {transform}.")
    return result


def fipe_payload(batch: Any, transform: str) -> Any:
    context = fipe_context(batch)
    if transform == "fipe_reference":
        return validate_fipe(context.select(col("code").cast("string").alias("reference_code"), col("month").alias("reference_month")), ["reference_code", "reference_month"], transform)
    if transform == "fipe_brand":
        return validate_fipe(context.select("reference_code", "vehicle_type", col("code").cast("string").alias("brand_code"), col("name").alias("brand_name")), ["reference_code", "vehicle_type", "brand_code", "brand_name"], transform)
    if transform == "fipe_model":
        return validate_fipe(context.select("reference_code", "vehicle_type", "brand_code", col("code").cast("string").alias("model_code"), col("name").alias("model_name")), ["reference_code", "vehicle_type", "brand_code", "model_code", "model_name"], transform)
    if transform == "fipe_model_year":
        return validate_fipe(context.select("reference_code", "vehicle_type", "brand_code", "model_code", col("code").cast("string").alias("year_id"), col("name").alias("year_name")), ["reference_code", "vehicle_type", "brand_code", "model_code", "year_id", "year_name"], transform)
    if transform == "fipe_price":
        price = regexp_replace(regexp_replace(trim(col("price")), r"^R\$\s*", ""), r"\.", "")
        return validate_fipe(context.select("reference_code", "vehicle_type", "brand_code", "model_code", "year_id", col("referenceMonth").alias("reference_month"), col("codeFipe").alias("code_fipe"), col("brand").alias("brand"), col("model").alias("model"), col("modelYear").cast("int").alias("model_year"), col("fuel").alias("fuel"), col("fuelAcronym").alias("fuel_acronym"), regexp_replace(price, ",", ".").cast(DecimalType(18, 2)).alias("price_brl")), ["reference_code", "vehicle_type", "brand_code", "model_code", "year_id", "code_fipe", "price_brl"], transform)
    raise RuntimeError(f"Transformacao Silver nao suportada: {transform!r}.")


def silver_payload(batch: Any, transform: str) -> Any:
    if transform == "identity":
        return batch.select(*[name for name in batch.columns if name not in PROVENANCE_COLUMNS])
    if transform in {"fipe_reference", "fipe_brand", "fipe_model", "fipe_model_year", "fipe_price"}:
        return fipe_payload(batch, transform)
    if transform != "fipe_vehicle":
        raise RuntimeError(f"Transformacao Silver nao suportada: {transform!r}.")
    price = regexp_replace(regexp_replace(trim(col("api_response.price")), r"^R\$\s*", ""), r"\.", "")
    result = batch.select(col("reference_code").alias("reference_code"), to_date(col("reference_date")).alias("reference_date"), col("reference_month").alias("reference_month"), col("source_vehicle_type").alias("vehicle_type"), col("source_brand_code").alias("source_brand_code"), col("source_model_code").alias("source_model_code"), col("source_year_code").alias("source_year_code"), col("api_response.codeFipe").alias("code_fipe"), col("api_response.brand").alias("brand"), col("api_response.model").alias("model"), col("api_response.modelYear").cast("int").alias("model_year"), col("api_response.fuel").alias("fuel"), col("api_response.fuelAcronym").alias("fuel_acronym"), regexp_replace(price, ",", ".").cast(DecimalType(18, 2)).alias("price_brl"))
    if result.filter(col("reference_code").isNull() | col("reference_date").isNull() | col("vehicle_type").isNull() | col("code_fipe").isNull() | col("model_year").isNull() | col("fuel_acronym").isNull() | col("price_brl").isNull()).limit(1).count():
        raise RuntimeError("FIPE possui registro invalido para a camada Silver.")
    return result
def run_raw(
    spark: SparkSession, bucket: str, table: dict[str, Any], layer: dict[str, Any]
) -> None:
    input_path = landing_path(layer["ds_source_path"])
    checkpoint = storage_path(bucket, layer["ds_checkpoint_location"], "ds_checkpoint_location")
    schema_path = storage_path(bucket, layer["ds_schema_location"], "ds_schema_location")
    target = storage_path(bucket, layer["ds_target_path"], "ds_target_path")
    file_format = layer["nm_source_format"]
    schema = source_schema(spark, input_path, file_format, schema_path)

    source = spark.readStream.schema(schema).format(spark_format(file_format))
    for key, value in source_options(file_format).items():
        source = source.option(key, value)
    stream = source.load(input_path)

    if file_format == "json_exploded":
        records = stream.select(
            explode("data").alias("record"),
            input_file_name().alias("record_file_path"),
            current_timestamp().alias("ingested_at"),
        ).select("record.*", "record_file_path", "ingested_at")
    else:
        records = stream.withColumn("record_file_path", input_file_name()).withColumn(
            "ingested_at", current_timestamp()
        )

    (
        records.writeStream.format("delta")
        .outputMode("append")
        .option("mergeSchema", "true")
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start(target)
        .awaitTermination()
    )


def run_silver(
    spark: SparkSession, bucket: str, table: dict[str, Any], layer: dict[str, Any]
) -> None:
    input_path = storage_path(bucket, layer["ds_source_path"], "ds_source_path")
    checkpoint = storage_path(bucket, layer["ds_checkpoint_location"], "ds_checkpoint_location")
    schema_path = storage_path(bucket, layer["ds_schema_location"], "ds_schema_location")
    target = storage_path(bucket, layer["ds_target_path"], "ds_target_path")
    keys = [key.strip() for key in layer["ds_key_columns"].split(",") if key.strip()]
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    def upsert(batch: Any, _: int) -> None:
        payload = silver_payload(batch, layer.get("ds_transform_rule", "identity"))
        missing = set(keys) - set(payload.columns)
        if missing:
            raise RuntimeError(
                f"Chave(s) {sorted(missing)} ausente(s) da Raw de {qualified_name(table, layer)}."
            )
        deduplicated = payload.dropDuplicates(keys)
        persist_compatible_schema(spark, deduplicated.schema, schema_path)
        if not DeltaTable.isDeltaTable(spark, target):
            deduplicated.limit(0).write.format("delta").mode("overwrite").save(target)
        condition = " AND ".join(f"target.`{key}` = source.`{key}`" for key in keys)
        (
            DeltaTable.forPath(spark, target)
            .alias("target")
            .merge(deduplicated.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    (
        spark.readStream.format("delta")
        .load(input_path)
        .writeStream.foreachBatch(upsert)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


def reload_table(
    spark: SparkSession, bucket: str, layers: dict[str, dict[str, Any]]
) -> None:
    for layer_name in ("raw", "silver"):
        layer = layers[layer_name]
        for field in ("ds_target_path", "ds_checkpoint_location", "ds_schema_location"):
            delete_path(spark, storage_path(bucket, layer[field], field))


def execute_table(spark: SparkSession, bucket: str, base_url: str, table: dict[str, Any], reload_full: bool) -> dict[str, str]:
    layers = layers_for_table(base_url, table)
    if reload_full:
        reload_table(spark, bucket, layers)
    run_raw(spark, bucket, table, layers["raw"])
    run_silver(spark, bucket, table, layers["silver"])
    return {
        "raw": qualified_name(table, layers["raw"]),
        "silver": qualified_name(table, layers["silver"]),
        "raw_path": storage_path(bucket, layers["raw"]["ds_target_path"], "ds_target_path"),
        "silver_path": storage_path(bucket, layers["silver"]["ds_target_path"], "ds_target_path"),
    }


def main() -> None:
    reload_value = os.getenv("RELOAD_FULL", "0")
    if reload_value not in {"0", "1"}:
        raise RuntimeError("RELOAD_FULL deve ser 0 ou 1.")
    base_url = required_env("LOAD_CONTROL_API_URL")
    bucket = required_env("MINIO_TARGET_BUCKET")
    tables = read_active_tables(base_url)
    if not tables:
        raise RuntimeError("O Controle de Cargas nao retornou tabelas ativas.")

    spark = create_spark()
    try:
        processed = [
            execute_table(spark, bucket, base_url, table, reload_value == "1")
            for table in tables
        ]
    finally:
        spark.stop()
    print(json.dumps({"processed_tables": processed}, ensure_ascii=False))


if __name__ == "__main__":
    main()
