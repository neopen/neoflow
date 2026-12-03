# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags "-s -w \
      -X github.com/neopen/neoflow/internal/version.Version=${VERSION} \
      -X github.com/neopen/neoflow/internal/version.Commit=${COMMIT} \
      -X github.com/neopen/neoflow/internal/version.BuildDate=${BUILD_DATE}" \
    -o /out/neoflow ./cmd/neoflow

FROM gcr.io/distroless/static-debian12:nonroot

WORKDIR /app
COPY --from=build /out/neoflow /app/neoflow

USER nonroot:nonroot
EXPOSE 8080

ENV NEOFLOW_HTTP_ADDR=:8080 \
    NEOFLOW_CONTRACTS_DIR=/contracts/schemas \
    NEOFLOW_CONTRACTS_PROFILE=neoflow

ENTRYPOINT ["/app/neoflow"]
