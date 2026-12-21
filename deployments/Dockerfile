# Copyright 2026 Cohavora Authors.
# SPDX-License-Identifier: Apache-2.0

FROM golang:1.22-alpine AS builder

WORKDIR /src

ARG GOPROXY=https://proxy.golang.org,direct
ARG VERSION=dev
ENV GOPROXY=${GOPROXY}

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags "-s -w -X main.Version=${VERSION}" \
    -o /out/cohavora-server ./cmd/cohavora-server

FROM alpine:3.20

ARG ALPINE_MIRROR=""
RUN if [ -n "${ALPINE_MIRROR}" ]; then \
        mirror="${ALPINE_MIRROR%/}"; \
        sed -i -e "s#https://dl-cdn.alpinelinux.org#${mirror}#g" \
               -e "s#http://dl-cdn.alpinelinux.org#${mirror}#g" \
               /etc/apk/repositories; \
    fi \
    && apk add --no-cache ca-certificates tzdata \
    && addgroup -S cohavora \
    && adduser -S -G cohavora cohavora

WORKDIR /app

COPY --from=builder /out/cohavora-server /usr/local/bin/cohavora-server
COPY config/server.example.yml /app/config/server.yml

RUN mkdir -p /app/logs && chown -R cohavora:cohavora /app

USER cohavora

EXPOSE 11102 11022 17880 21100

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:11102/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/cohavora-server"]
CMD ["-config", "/app/config/server.yml", "-mode", "all"]
