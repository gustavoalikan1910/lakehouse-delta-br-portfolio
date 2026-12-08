"""Incrementally publish PTAX files from landing into local Delta layers."""

from __future__ import annotations

import json
import os
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, explode, input_file_name, regexp_replace, to_timestamp
from pyspark.sql.types import ArrayType, DecimalType, StringType, StructField, StructType


SOURCE_SCHEMA = StructType(
    [
        StructField(
            "data",
            ArrayType(
                StructType(
                    [
                        StructField("cotacaoCompra", StringType(), True),
                        StructField("cotacaoVenda", StringType(), True),
                        StructField("dataHoraCotacao", StringType(), True),
                    ]
                )
            ),
            True,
        )
    ]
)


def required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Variavel obrigatoria ausente: {name}")
    return value


def s3a_path(bucket: str, suffix: str) -> str:
    return f"s3a://{bucket}/{suffix.strip('/')}"


def create_spark() -> SparkSession:
    endpoint = required_env("MINIO_ENDPOINT").rstrip("/")
    builder = (
        SparkSession.builder.appName("local-spark-ptax-pilot")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", required_env("MINIO_ROOT_USER"))
        .config("spark.hadoop.fs.s3a.secret.key", required_env("MINIO_ROOT_PASSWORD"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY")
    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)

    return builder.getOrCreate()


def publish_raw(spark: SparkSession, landing_path: str, raw_path: str, checkpoint_path: str) -> None:
    stream = (
        spark.readStream.schema(SOURCE_SCHEMA)
        .option("multiLine", "true")
        .option("recursiveFileLookup", "true")
        .json(landing_path)
    )
    raw_records = (
        stream.select(explode("data").alias("quote"))
        .select(
            col("quote.cotacaoCompra").alias("purchase_rate_raw"),
            col("quote.cotacaoVenda").alias("sale_rate_raw"),
            col("quote.dataHoraCotacao").alias("quote_at_raw"),
            input_file_name().alias("source_file"),
            current_timestamp().alias("ingested_at"),
        )
    )
    query = (
        raw_records.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .start(raw_path)
    )
    query.awaitTermination()


def publish_silver(spark: SparkSession, raw_path: str, silver_path: str) -> int:
    raw = spark.read.format("delta").load(raw_path)
    silver = (
        raw.select(
            to_timestamp("quote_at_raw").alias("quote_at"),
            regexp_replace(col("purchase_rate_raw"), ",", ".").cast(DecimalType(18, 6)).alias("purchase_rate"),
            regexp_replace(col("sale_rate_raw"), ",", ".").cast(DecimalType(18, 6)).alias("sale_rate"),
            col("source_file"),
            col("ingested_at"),
        )
        .dropDuplicates(["quote_at"])
    )
    invalid_rows = silver.filter(
        col("quote_at").isNull() | col("purchase_rate").isNull() | col("sale_rate").isNull()
    ).count()
    if invalid_rows:
        raise ValueError(f"PTAX possui {invalid_rows} registro(s) invalido(s) para Silver")

    if DeltaTable.isDeltaTable(spark, silver_path):
        target = DeltaTable.forPath(spark, silver_path)
        (
            target.alias("target")
            .merge(silver.alias("source"), "target.quote_at = source.quote_at")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        silver.write.format("delta").mode("overwrite").save(silver_path)
    return silver.count()


def main() -> None:
    landing_path = required_env("PTAX_LANDING_PATH")
    if not Path(landing_path).is_dir():
        raise FileNotFoundError(f"Landing PTAX nao encontrada: {landing_path}")

    bucket = required_env("MINIO_TARGET_BUCKET")
    raw_path = s3a_path(bucket, "delta/raw/bcb/ptax")
    silver_path = s3a_path(bucket, "delta/silver/bcb/ptax")
    checkpoint_path = s3a_path(bucket, "checkpoints/bcb/ptax/landing_to_raw")

    spark = create_spark()
    try:
        publish_raw(spark, landing_path, raw_path, checkpoint_path)
        silver_rows = publish_silver(spark, raw_path, silver_path)
        print(json.dumps({"raw_path": raw_path, "silver_path": silver_path, "silver_rows": silver_rows}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
