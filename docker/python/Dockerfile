FROM python:3.13.15-slim-trixie AS ptax

ENV PYTHONPATH=/app/src PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
RUN groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --create-home app \
    && install -d -o app -g app /app/landing \
    && pip install --no-cache-dir 'boto3>=1.40,<2'

COPY src/ ./src/
USER app

FROM python:3.13.15-slim-trixie

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HOME=/tmp \
    XDG_CONFIG_HOME=/tmp/.config \
    XDG_CACHE_HOME=/tmp/.cache

WORKDIR /app

RUN apt-get update \
    && apt-get install --no-install-recommends -y chromium chromium-driver \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --create-home app

COPY docker/python/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir --requirement requirements.txt

# O servidor e ARM64. O SeleniumBase tenta baixar um driver x86 se este
# executável não existir; usamos o driver ARM fornecido pelo próprio Ubuntu.
RUN cp /usr/bin/chromedriver /usr/local/lib/python3.13/site-packages/seleniumbase/drivers/uc_driver

COPY src/ ./src/
RUN chown -R app:app /app \
    && chown -R app:app /usr/local/lib/python3.13/site-packages/seleniumbase/drivers \
    && chmod -R a+rwx /usr/local/lib/python3.13/site-packages/seleniumbase/drivers \
    && chmod -R a+rX /app

USER app
ENV PYTHONPATH=/app/src

CMD ["python", "--version"]
