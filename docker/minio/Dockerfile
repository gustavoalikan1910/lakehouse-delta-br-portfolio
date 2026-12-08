FROM golang:1.24-bookworm AS build

# MinIO Community RELEASE.2025-10-15T17-29-55Z.
RUN CGO_ENABLED=0 GOBIN=/out go install -trimpath \
    github.com/minio/minio@v0.0.0-20251015172955-9e49d5e7a648

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install --no-install-recommends -y ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /out/minio /usr/local/bin/minio
ENTRYPOINT ["minio"]
