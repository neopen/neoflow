# Generated Contract Bundle

This directory is generated at build time; do not commit contract files here.

Run `make contracts` or `go run ./cmd/contractsync --version 0.4.0` to fetch the
pinned Shared Contracts bundle from https://contracts.helpenx.com and embed it
into packaged builds. Source checkouts without a generated bundle load the same
version from the site into the local cache on first start.
