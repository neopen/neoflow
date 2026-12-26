# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build

WORKDIR /src

ARG TARGETOS=linux
ARG TARGETARCH=amd64

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown
ARG CONTRACTS_VERSION=0.4.0
ARG CONTRACTS_BASE_URL=https://contracts.helpenx.com

# 镜像内嵌契约：源码未预生成时从版本化站点拉取并校验。
RUN go run ./cmd/contractsync \
    --version "${CONTRACTS_VERSION}" \
    --base-url "${CONTRACTS_BASE_URL}" \
    --if-missing

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath \
    -ldflags "-s -w \
      -X github.com/neopen/neoflow/internal/version.Version=${VERSION} \
      -X github.com/neopen/neoflow/internal/version.Commit=${COMMIT} \
      -X github.com/neopen/neoflow/internal/version.BuildDate=${BUILD_DATE}" \
    -o /out/neoflow ./cmd/neoflow

FROM gcr.io/distroless/static-debian12:nonroot

ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

LABEL org.opencontainers.image.title="NeoFlow" \
      org.opencontainers.image.description="Distributed workflow control plane for AI and automation" \
      org.opencontainers.image.url="https://flow.helpenx.com" \
      org.opencontainers.image.source="https://github.com/neopen/neoflow" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${COMMIT}" \
      org.opencontainers.image.created="${BUILD_DATE}" \
      org.opencontainers.image.licenses="Apache-2.0"

WORKDIR /app
COPY --from=build /out/neoflow /app/neoflow

USER nonroot:nonroot
EXPOSE 8080

ENV NEOFLOW_HTTP_ADDR=:8080

ENTRYPOINT ["/app/neoflow"]
