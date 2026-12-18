# Copyright 2026 ClarityNxt
# SPDX-License-Identifier: Apache-2.0

FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
# Limit parallel compiles: Arrow and SQLite are large packages and can exhaust the memory
# of Docker Desktop's VM. Raise for faster builds on bigger machines.
ARG BUILD_PARALLELISM=2
# cgo-free: lance-go embeds and loads its native library at runtime.
RUN CGO_ENABLED=0 go build -p ${BUILD_PARALLELISM} -trimpath \
      -ldflags "-s -w -X github.com/linuxmanju/claritynxt-observe/internal/server.Version=${VERSION}" \
      -o /out/logsearch ./cmd/logsearch \
 && mkdir -p /out/data/cache /out/shared

# The Lance native library needs glibc: use distroless/cc, not static or Alpine.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /out/logsearch /usr/local/bin/logsearch
COPY --from=build --chown=65532:65532 /out/data /data
# /shared: storage root shared by the nodes of the local cluster (docker-compose.cluster.yml);
# a named volume mounted here starts with this directory's (non-root) ownership.
COPY --from=build --chown=65532:65532 /out/shared /shared
# HOME / XDG_CACHE_HOME: lance-go unpacks its native library into the user cache dir.
ENV HOME=/data \
    XDG_CACHE_HOME=/data/cache \
    LOGSEARCH_DATA_DIR=/data \
    LOGSEARCH_LISTEN=:7280
VOLUME /data
EXPOSE 7280
USER 65532:65532
HEALTHCHECK --interval=5s --timeout=3s --retries=12 CMD ["/usr/local/bin/logsearch", "health"]
ENTRYPOINT ["/usr/local/bin/logsearch"]
CMD ["serve"]
