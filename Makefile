BINARY := bin/neoflow
VERSION ?= dev
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
IMAGE ?= ghcr.io/neopen/neoflow
IMAGE_TAG ?= $(VERSION)
IMAGE_REF := $(IMAGE):$(IMAGE_TAG)
LDFLAGS := -X github.com/neopen/neoflow/internal/version.Version=$(VERSION) \
	-X github.com/neopen/neoflow/internal/version.Commit=$(COMMIT) \
	-X github.com/neopen/neoflow/internal/version.BuildDate=$(BUILD_DATE)

.PHONY: build run migrate test test-race vet fmt check lint tidy docker-build docker-push up up-build down logs

build:
	go build -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/neoflow

run:
	go run ./cmd/neoflow

migrate:
	go run ./cmd/neoflow migrate

test:
	go test ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

check: vet test

lint:
	golangci-lint run

tidy:
	go mod tidy

docker-build:
	docker build \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t $(IMAGE_REF) .

docker-push:
	docker push $(IMAGE_REF)

up:
	docker compose up -d

up-build:
	docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build

down:
	docker compose down

logs:
	docker compose logs -f neoflow
