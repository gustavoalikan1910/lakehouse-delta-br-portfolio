FROM apache/airflow:3.3.1

USER root
RUN install -d -o airflow -g 0 -m 0770 /opt/airflow/simple-auth
USER airflow
