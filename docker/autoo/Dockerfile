FROM python:3.13.15-slim-trixie

RUN apt-get update \
    && apt-get install --no-install-recommends -y curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir 'boto3>=1.40,<2'

ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1
COPY src/ingestion/__init__.py src/ingestion/settings.py /app/src/ingestion/
COPY src/ingestion/sources/__init__.py src/ingestion/sources/autoo_registrations.py /app/src/ingestion/sources/
USER 10001:10001
