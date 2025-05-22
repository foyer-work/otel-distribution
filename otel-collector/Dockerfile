FROM golang:1.27.4 AS build-stage
WORKDIR /build

COPY builder-config.yaml fnox.toml ./

RUN grep -Eq '^CLICKHOUSE_PASSWORD[[:space:]]*=.*value[[:space:]]*=[[:space:]]*"[A-Za-z0-9+/]{40,}={0,2}"' fnox.toml \
    || { echo 'Provision CLICKHOUSE_PASSWORD with the fnox production provider before building.' >&2; exit 1; } \
 && grep -Eq '^OTEL_INGEST_TOKEN[[:space:]]*=.*value[[:space:]]*=[[:space:]]*"[A-Za-z0-9+/]{40,}={0,2}"' fnox.toml \
    || { echo 'Provision OTEL_INGEST_TOKEN with the fnox production provider before building.' >&2; exit 1; }
RUN go install go.opentelemetry.io/collector/cmd/builder@v0.166.0
RUN builder --config builder-config.yaml

# Install fnox on musl so mise picks the static release for distroless.
FROM alpine:3.25.0 AS fnox-stage
ARG FNOX_VERSION=1.52.0
COPY --from=ghcr.io/jdx/mise:2026.12.5@sha256:afb28a46627138fce24ecdb91bf0747ace1f2b23285c2fa3a4d1c2d537036b50 /usr/local/bin/mise /usr/local/bin/mise
RUN apk add --no-cache ca-certificates
RUN mise install "fnox@${FNOX_VERSION}" \
    && install -m 0755 "$(mise where "fnox@${FNOX_VERSION}")/fnox" /fnox

FROM gcr.io/distroless/base-debian13:latest@sha256:c2a088eab6618548f6f9077d9db72fe5a8ddc4829e20c7d4a93d1e1bd3105cec

ARG USER_UID=10001
USER ${USER_UID}

COPY collector-config.yaml /otelcol/collector-config.yaml
COPY fnox.toml /otelcol/fnox.toml
COPY --from=build-stage /build/_build/foyer-otel /otelcol/foyer-otel
COPY --from=fnox-stage /fnox /otelcol/fnox

# fnox decrypts the ClickHouse password and ingest token, then execs the collector as PID 1.
ENTRYPOINT ["/otelcol/fnox", "-c", "/otelcol/fnox.toml", "exec", "--replace", "--if-missing", "error", "--", "/otelcol/foyer-otel"]
CMD ["--config", "/otelcol/collector-config.yaml"]

EXPOSE 4318
