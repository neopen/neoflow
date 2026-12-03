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

ENV NEOFLOW_HTTP_ADDR=:8080 \
    NEOFLOW_CONTRACTS_DIR=/contracts/schemas \
    NEOFLOW_CONTRACTS_PROFILE=neoflow

ENTRYPOINT ["/app/neoflow"]
