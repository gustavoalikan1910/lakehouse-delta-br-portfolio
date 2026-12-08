FROM curlimages/curl:8.12.1 AS drivers
RUN curl --fail --location --retry 3 --output /tmp/postgres.jar \
      https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar && \
    curl --fail --location --retry 3 --output /tmp/hadoop-aws.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar && \
    curl --fail --location --retry 3 --output /tmp/aws-sdk-bundle.jar \
      https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.42.25/bundle-2.42.25.jar

FROM apache/hive:standalone-metastore-4.2.1
COPY --from=drivers /tmp/postgres.jar /opt/hive/lib/postgres.jar
COPY --from=drivers /tmp/hadoop-aws.jar /opt/hadoop/share/hadoop/tools/lib/hadoop-aws.jar
COPY --from=drivers /tmp/aws-sdk-bundle.jar /opt/hadoop/share/hadoop/tools/lib/aws-sdk-bundle.jar
COPY --from=drivers /tmp/hadoop-aws.jar /opt/hive/lib/hadoop-aws.jar
COPY --from=drivers /tmp/aws-sdk-bundle.jar /opt/hive/lib/aws-sdk-bundle.jar
