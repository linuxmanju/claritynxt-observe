# Copyright 2026 ClarityNxt
# SPDX-License-Identifier: Apache-2.0

VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X github.com/linuxmanju/claritynxt-observe/internal/server.Version=$(VERSION)
export CGO_ENABLED = 0

.PHONY: build test race lint docker up down

build:
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/logsearch ./cmd/logsearch

test:
	go test ./... -count=1

race:
	CGO_ENABLED=1 go test -race ./... -count=1

lint:
	@test -z "$$(gofmt -l .)" || (gofmt -l . && echo "run: gofmt -w ." && exit 1)
	go vet ./...

docker:
	docker build --build-arg VERSION=$(VERSION) -t claritynxt/observe:$(VERSION) -t claritynxt/observe:dev .

up:
	docker compose up -d --build

down:
	docker compose down
