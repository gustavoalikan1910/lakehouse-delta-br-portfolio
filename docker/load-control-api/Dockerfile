FROM python:3.13.15-slim-trixie

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

RUN groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --create-home app

COPY docker/load-control-api/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir --requirement requirements.txt

COPY src/load_control_api/ ./load_control_api/
RUN chown -R app:app /app \
    && chmod -R a+rX /app

USER app

CMD ["uvicorn", "load_control_api.main:app", "--host", "0.0.0.0", "--port", "8010"]
