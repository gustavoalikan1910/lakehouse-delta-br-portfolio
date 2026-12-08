FROM spark:4.0.2-scala2.13-java17-python3-ubuntu

USER root
RUN groupadd --gid 1001 landing-reader && useradd --uid 1001 --gid 1001 --no-create-home --shell /usr/sbin/nologin landing-reader

RUN python3 -m pip install --no-cache-dir pyspark==4.0.2 delta-spark==4.0.0
RUN install -d -o spark -g 1001 -m 0775 /tmp/.ivy2

WORKDIR /opt/spark-app

COPY src/ingestion/local_spark /opt/spark-app
COPY tests/fipe_transform_fixture_check.py /opt/spark-app/fipe_transform_fixture_check.py
COPY tests/fixtures/fipe /opt/spark-app/fixtures/fipe

USER spark

ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--packages", "io.delta:delta-spark_2.13:4.0.0,org.apache.hadoop:hadoop-aws:3.4.1", "--conf", "spark.jars.ivy=/tmp/.ivy2", "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension", "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"]
CMD ["ptax_pipeline.py"]
