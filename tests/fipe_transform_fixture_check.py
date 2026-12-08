"""Verifica fixtures FIPE no Spark sem chamar a API nem escrever no lake."""
import os
from pathlib import Path

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name
from load_control_dispatcher import silver_payload

ROOT = Path("/opt/spark-app/fixtures/fipe")
EXPECTED = {
    "fipe_references": ("fipe_reference", {"reference_code": "9901", "reference_month": "setembro de 2026"}),
    "fipe_brands": ("fipe_brand", {"reference_code": "9901", "vehicle_type": "cars", "brand_code": "901", "brand_name": "Marca Exemplo"}),
    "fipe_models": ("fipe_model", {"reference_code": "9901", "vehicle_type": "cars", "brand_code": "901", "model_code": "9001"}),
    "fipe_model_years": ("fipe_model_year", {"reference_code": "9901", "vehicle_type": "cars", "brand_code": "901", "model_code": "9001", "year_id": "32000-5"}),
    "fipe_prices": ("fipe_price", {"reference_code": "9901", "vehicle_type": "cars", "brand_code": "901", "model_code": "9001", "year_id": "2020-5", "price_brl": "123456.78"}),
}

spark = SparkSession.builder.master("local[1]").appName("fipe-fixtures").config("spark.driver.host", "127.0.0.1").getOrCreate()
try:
    for directory, (transform, expected) in EXPECTED.items():
        raw = spark.read.option("multiLine", "true").option("recursiveFileLookup", "true").json(str(ROOT / directory))
        batch = raw.withColumn("record_file_path", input_file_name()).withColumn("ingested_at", current_timestamp())
        rows = [row.asDict(recursive=True) for row in silver_payload(batch, transform).collect()]
        assert rows, f"{directory} nao produziu Silver"
        selected = next((row for row in rows if all(str(row.get(key)) == value for key, value in expected.items())), None)
        assert selected is not None, f"{directory} nao produziu {expected}; obtido={rows}"
    print("fipe_spark_fixtures=ok")
finally:
    spark.stop()