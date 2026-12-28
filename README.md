<p align="center">
  <h1 align="center">🧭 NeoFlow</h1>
  <p align="center">
    <strong>Distributed Workflow Control Plane · DAG orchestration, execution authorization, and reliable state convergence</strong>
  </p>
  <p align="center">
    <a href="https://go.dev/" target="_blank"><img src="https://img.shields.io/badge/go-1.26+-00ADD8.svg?style=flat-square&logo=go&logoColor=white" alt="Go"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg?style=flat-square" alt="License"></a>
    <a href="https://github.com/neopen/neoflow" target="_blank"><img src="https://img.shields.io/github/stars/neopen/neoflow?style=flat-square&logo=github" alt="GitHub Stars"></a>
  </p>
  <p align="center">
    <a href="https://flow.helpenx.com">Website</a> •
    <a href="./README_zh.md">中文文档</a> •
    <a href="https://flow.helpenx.com/en/docs">Documentation</a> •
    <a href="https://flow.helpenx.com/en/docs/architecture">Architecture</a> •
    <a href="https://flow.helpenx.com/en/docs/roadmap">Roadmap</a> •
    <a href="https://github.com/neopen/neoflow/issues">Issues</a>
  </p>
</p>



> - 🧭 **Control plane, not executor**: NeoFlow owns workflow lifecycle, DAG progression, scheduling, and execution authorization; NeoTask runs the actual work.
> - 🧱 **PostgreSQL is the source of truth**: Redis is transport and cache only, never the basis for execution authority.
> - 📨 **Transport-agnostic messaging**: a `Transport` port decouples business logic from Redis Streams; MQ/RPC adapters can be added without touching the domain.
> - 🧩 **Contract-first**: every cross-service message is validated against Shared Contracts JSON Schema, with no private field extensions.

---

## 💡 Why NeoFlow?

Modern AI and media pipelines are long-running, fan out across many workers, and must survive retries, restarts, and duplicate messages. A task queue alone cannot decide *what* may run next, *who* may run it, and *which* result is still authoritative.

| Pain Point | NeoFlow Solution |
| :--- | :--- |
| **DAG coordination across services** | Validated YAML definitions, dependency waves, fan-out/fan-in, and deterministic completion semantics |
| **Lost or duplicate execution state** | PostgreSQL-authoritative state, optimistic concurrency, transactional outbox, and idempotent inbox deduplication |
| **Unsafe retries and stale workers** | Contract-based registration and heartbeat, assignment/lease/fencing tokens, and stale-result rejection |
| **Coupling to one message broker** | A dedicated Transport port with a Redis Streams adapter and room for MQ/RPC |

---

## Features

- **Workflow definitions as code** — `neoflow.io/v1alpha1` YAML with strict loading, normalization, and structured validation errors
- **Definition API** — create, query the current definition view, publish new versions, and validate without side effects
- **DAG engine** — dependency resolution, node readiness, parallel waves, completion propagation, and failure short-circuiting, driven by the real execution plane since v0.2
- **Durable persistence** — `workflows`, `workflow_versions`, `workflow_nodes`, `node_dependencies`, outbox, and inbox tables managed by embedded migrations
- **Unit of Work + Transactional Outbox** — state changes and events commit in the same transaction, with retry, exponential backoff, and dead-letter handling
- **Optimistic concurrency** — revision-based updates reject conflicting writers
- **Transport abstraction** — `ports.Transport` with Redis Streams delivery, consumer groups, ACK, pending reclaim, retry limits, and a dead-letter stream
- **NeoTask runtime registry (NeoFlow side)** — `runtime.register` and `runtime.heartbeat` handling with schema validation, registration idempotency, monotonic heartbeat sequences, `RECEIVED`/`REJECTED` acknowledgements, and sandbox capability reporting; NeoTask 2.0's four-port, HTTPS Webhook, and multi-target adapters are implemented and have passed real success, cancel, lease renewal, checkpoint/inventory reporting, and pause-resume integration; the pinned-version cross-repo CI workflow, six-node two-worker acceptance, and six-scenario cross-plane fault matrix (duplicate messages, lost assignment, worker crash/stale fencing, control-plane restart, Redis restart, and contract version mismatch) are delivered and passed locally on real PostgreSQL/Redis.
- **Scheduler and assignment loop** — READY node selection, capability matching, assignment dispatch, ACK/rejection handling, lease and FencingToken issuance
- **Execution management** — execution results advance the DAG, failures terminate the run, stale FencingTokens are ignored, and cancel/pause/resume requests are dispatched as fenced control messages with ACK/result tracking
- **Lease renewal** — fenced renewal requests extend the active lease with idempotent `renewal_id` handling, a bounded renewal window, and a targeted `execution.lease.renew` response
- **Control failure containment** — pause/resume commands carry an apply deadline; rejection, failure, or timeout terminates the run fail-closed instead of leaving it stuck between states
- **Execution timeout backstop** — running nodes are terminated as `TIMED_OUT` after their configured or default timeout; late results are rejected, and resuming a paused run restarts the timeout clock
- **Checkpoint lifecycle** — checkpoint references are validated against the active assignment, lease, running generation, and monotonic sequence, and state versions cannot regress; newer checkpoints supersede the previous `ACTIVE` one for the same node, terminal-run checkpoints are expired by background reconciliation, and only the latest `ACTIVE` checkpoint is dispatched as recovery context
- **Recovery decisions and deep reconciliation** — recovery requests are recorded idempotently with replay safety and audit records; terminal executions return `ABORT`, automatic requeue requires `SAFE` replay safety, no open manual recovery, a compatible checkpoint, and remaining attempts; expired leases fail closed for non-`SAFE` agents; worker inventory can acknowledge `PENDING` assignments whose ACK was lost, while generation/terminal/checkpoint conflicts go to `MANUAL`; operators can inspect recovery records and close open `MANUAL` records with `REQUEUE` (new assignment and fencing token) or `ABORT` (fail-closed run termination)
- **Version compatibility matrix and release gate (NF-252)** — pins the supported NeoFlow 0.3.x × NeoTask 2.0.x × Shared Contracts 0.4.0 matrix; the gate validates the NeoTask 1.x standalone baseline, 2.0 contract/schema compatibility, rollback without `FlowIntegration`, and migration/rollback documentation; see the [compatibility matrix](docs/compatibility-matrix.md)
- **Sandbox admission** — trust levels and sandbox policies are propagated, unsupported instances are filtered out, and execution attestations are verified and audited
- **Instance health** — expired heartbeats mark a worker `UNAVAILABLE` and stop new dispatch; re-registration and a fresh heartbeat restore availability
- **Inbox deduplication** — at-least-once delivery becomes effectively-once processing per message ID
- **Operational readiness** — `/healthz`, `/readyz` (contracts, database, Redis), `/version`, `/metrics`, structured JSON logs, and graceful shutdown
- **Layered configuration** — defaults < YAML (`NEOFLOW_CONFIG`) < environment variables, with unknown-field rejection
- **Production engineering** — distroless non-root image, Compose, GitHub Actions, CodeQL, Dependabot, GoReleaser, and contract validation



---

## Architecture & Evolution

```mermaid
flowchart TB
    subgraph ACCESS["Access & Contracts"]
        direction LR
        CALLER(["Business API / CI / Ops"])
        HTTP["HTTP API<br/>workflows · runs<br/>control · query"]
        PROBES["Health Probes<br/>healthz · readyz · version"]
        CLI["NeoFlow CLI<br/>validate · migrate · outbox"]
    end

    subgraph ORCH["Orchestration & Application"]
        direction LR
        WF["Workflow Service<br/>definitions · lifecycle"]
        RUN["Run / Control<br/>start · cancel<br/>pause · resume"]
        REG["Runtime Registry<br/>register · heartbeat<br/>capabilities"]
        DAG["DAG Engine<br/>ready nodes · routing"]
    end

    subgraph EXECUTION["Scheduling & Execution Management"]
        direction LR
        SCHED["Scheduler<br/>priority · capacity<br/>capability"]
        ASSIGN["Assignment Manager<br/>dispatch · ack · timeout"]
        LEASE["Lease & Fencing<br/>issue · renew<br/>expire · revoke"]
        EXEC["Execution Manager<br/>progress · result<br/>timeout finalization"]
        CP["Checkpoint<br/>reference · sequence<br/>targeted ack"]
        SAND["Sandbox Admission<br/>policy · attestation"]
    end

    subgraph REL["Reliability & Recovery"]
        direction LR
        INBOX["Inbox Deduplication<br/>message idempotency"]
        OUTBOX["Transactional Outbox<br/>retry · backoff<br/>dead letter · replay"]
        REC["Recovery & Reconciliation<br/>ReplaySafety<br/>auto requeue / manual"]
    end

    subgraph OPS["Observability & Ops"]
        direction LR
        METRICS["Prometheus /metrics<br/>outbox delivery counters"]
        LOGS["Structured Logs<br/>requests · state<br/>transitions"]
    end

    subgraph DATA["State, Ports & Messaging"]
        direction LR
        PORTS["Ports<br/>Store · Outbox · Transport"]
        PG[("PostgreSQL<br/>authoritative<br/>control state")]
        RS[("Redis Streams<br/>transport / cache only")]
    end

    CONTRACTS[["Shared Contracts<br/>JSON Schema<br/>HEPX-SC-INT-002"]]:::contract
    NT["NeoTask 2.0 Execution Plane<br/>consume · execute · report<br/>events / active updates"]:::external

    CALLER --> HTTP
    CALLER -. "operate" .-> CLI
    CONTRACTS -. "validate requests / messages" .-> HTTP
    CONTRACTS -. "validate registration" .-> REG
    HTTP --> WF
    HTTP --> REG
    HTTP --> PROBES
    WF --> DAG
    WF --> RUN
    WF --> SCHED
    WF --> OUTBOX
    RUN --> ASSIGN
    DAG --> SCHED
    SCHED --> ASSIGN
    SCHED -. "admission policy" .-> SAND
    ASSIGN --> LEASE
    ASSIGN --> EXEC
    ASSIGN --> OUTBOX
    EXEC --> DAG
    EXEC -. "attestation check" .-> SAND
    REG --> OUTBOX
    INBOX --> WF
    INBOX --> EXEC
    INBOX --> CP
    INBOX --> REC
    CP --> OUTBOX
    CP -. "recovery context" .-> ASSIGN
    REC --> OUTBOX
    REC -. "requeue / manual" .-> ASSIGN
    OUTBOX --> PORTS
    OUTBOX --> METRICS
    PORTS --> INBOX
    PORTS --> PG
    PORTS <-->|consume / publish| RS
    RS <-->|assignment · result · control · active updates| NT

    classDef entry fill:#EEF2FF,stroke:#6366F1,color:#1E1B4B,stroke-width:1.4px
    classDef api fill:#E0F2FE,stroke:#0284C7,color:#0C4A6E,stroke-width:1.4px
    classDef core fill:#ECFDF5,stroke:#059669,color:#064E3B,stroke-width:1.4px
    classDef context fill:#FFF7ED,stroke:#EA580C,color:#7C2D12,stroke-width:1.4px
    classDef reliability fill:#FEF2F2,stroke:#DC2626,color:#7F1D1D,stroke-width:1.4px
    classDef ops fill:#F5F3FF,stroke:#7C3AED,color:#4C1D95,stroke-width:1.4px
    classDef storage fill:#F8FAFC,stroke:#475569,color:#0F172A,stroke-width:1.4px
    classDef contract fill:#FFF7ED,stroke:#EA580C,color:#7C2D12,stroke-width:1.4px,stroke-dasharray:4 3
    classDef external fill:#FFFFFF,stroke:#94A3B8,color:#475569,stroke-dasharray:5 3

    class CALLER entry
    class HTTP,CLI api
    class WF,RUN,REG,DAG,SCHED,ASSIGN,LEASE,EXEC core
    class CP,SAND context
    class INBOX,OUTBOX,REC reliability
    class METRICS,LOGS,PROBES ops
    class PORTS,PG,RS storage

    style ACCESS fill:#F8FAFF,stroke:#C7D2FE,stroke-width:1px
    style ORCH fill:#F0FDF4,stroke:#A7F3D0,stroke-width:1px
    style EXECUTION fill:#ECFDF5,stroke:#86EFAC,stroke-width:1px
    style REL fill:#FFF7F7,stroke:#FECACA,stroke-width:1px
    style OPS fill:#FAF8FF,stroke:#DDD6FE,stroke-width:1px
    style DATA fill:#F8FAFC,stroke:#CBD5E1,stroke-width:1px
```

> Solid lines show the main control-plane call paths; dashed lines show contract validation, policy constraints, recovery context, or operator branches. PostgreSQL is the authoritative state source, Redis Streams is transport/cache only, and NeoTask 2.0 acts only as the execution plane: it consumes assignments and control commands, reports events, and sends active lease-renewal / checkpoint / inventory updates.
>
> Dependency direction is fixed: `api / infrastructure → application → domain`; `platform` is shared by all layers, and `domain` depends on no framework, database, or transport SDK.

**Development Roadmap**

```mermaid
timeline
    title NeoFlow Architecture Evolution Roadmap

    section v0.1 (Delivered)
        Engineering Foundation : Layered config, logging, probes
                               : PostgreSQL & migrations
                               : YAML definitions and DAG engine
                               : Shared Contracts offline validation
                               : Unified errors & request logs

    section v0.2 (Delivered)
        Execution Plane Loop : Redis Streams transport
                             : Registry, heartbeat, inbox
                             : Scheduler, priority, capacity
                             : Assignment timeout and retry
                             : Progress, results and outbox

    section v0.3 (Delivered)
        Reliable Execution : Sandbox admission and attestation
                           : Lease expiry and renewal
                           : Instance heartbeat expiry
                           : Execution timeout and finalization
                           : Control and checkpoint ACK
                           : Recovery records and manual resolution
                           : Restart recovery and safe reassignment

    section v0.4
        Execution Semantics : Run inputs, node I/O, result store
                            : Run event history, timeline rebuild
                            : Durable timers, incidents, DLQ replay
                            : Worker / task versioning
                            : Sandbox execution plane (neotask-sandbox 1.0)

    section v0.5
        Advanced Orchestration : Complex DAG
                               : Reconciliation
                               : Human interaction, approval signal
                               : Failure policies (fallback, human)
                               : Run-scoped memory context
                               : Cron / event / asset triggers
                               : Dynamic fan-out & cleanup

    section v0.9
        High Availability : Multi-instance control plane
                          : Health monitoring
                          : Redis cache layer
                          : Fair scheduling & quotas
                          : Budget & cost quotas
                          : Identity · policy · audit

    section v1.0
        Production Control Plane : Backfill and SLA
                                 : Multi-tenancy
                                 : Redis Streams GA
                                 : Chaos fault matrix & soak tests
                                 : Data lifecycle · PITR & archive
                                 : Evaluation projections, quality signals

    section v2.0
        Visual Authoring UI : Embedded React console (single binary)
                            : Drag-and-drop workflow design
                            : Interactive run visualization
                            : Run timeline & step diagnostics
                            : Definition diff & template reuse
```

> Control-plane capability and embedded React UI sequencing are detailed in the [evolution roadmap](docs/evolution-roadmap.md).

---

## Quick Start

### Requirements

- **Go 1.26+** (see `go.mod`)
- **PostgreSQL 17** for workflow storage (optional for validation-only usage)
- **Redis 7** for the transport adapter (optional)

[Shared Contracts `v0.4.0`](https://contracts.helpenx.com/) is no longer committed to this repository: builds (`make build`, Docker images, GoReleaser artifacts) fetch, verify, and embed the pinned bundle from the versioned site, while source runs or binaries without an embedded bundle fetch the pinned version into a local cache at startup. No contracts checkout or sibling directory is required.

### Install from Docker

```bash
docker pull neotems/neoflow:latest
# or
docker pull ghcr.io/neopen/neoflow:latest
```

Run the pulled image directly (embedded contracts, no directory mount required):

```bash
docker run --rm -p 8080:8080 neotems/neoflow:latest
```

### Build and run

```bash
git clone https://github.com/neopen/neoflow.git
cd neoflow

export NEOFLOW_DB_DSN='postgres://neoflow:neoflow@localhost:5432/neoflow?sslmode=disable'
export NEOFLOW_REDIS_URL='redis://localhost:6379/0'

docker compose up -d postgres redis
make migrate        # explicit migration; startup never migrates automatically
make run
```

Use a custom contracts directory only when overriding the built-in bundle:

```bash
export NEOFLOW_CONTRACTS_DIR=/path/to/helpenx-community-contracts/schemas
```

To pre-generate the embedded contracts bundle locally, run `make contracts` (or `go run ./cmd/contractsync --version 0.4.0`); generated files are gitignored.

One-command container startup (pulls the public image from Docker Hub or GHCR; no contracts checkout required):

```bash
docker compose up -d
```

Compose starts PostgreSQL/Redis, runs migrations, and starts NeoFlow. See the [deployment guide](https://flow.helpenx.com/en/docs/deployment).

Or use `go` directly:

```bash
go run ./cmd/neoflow migrate
go run ./cmd/neoflow validate workflow.yaml
go run ./cmd/neoflow
```

`validate` prints a structured JSON report. Invalid definitions include stable `code` values in `issues` and exit non-zero, which makes it suitable for CI gates.

### Inspect and replay dead-lettered Outbox messages

```bash
go run ./cmd/neoflow outbox list --limit 50
go run ./cmd/neoflow outbox replay --ids 01J...,01K...
go run ./cmd/neoflow outbox replay --all --limit 100
```

`outbox list` prints dead-lettered messages with attempts, dead-letter time, and the last delivery error. `outbox replay` resets the selected messages to due immediately with `attempts=0`; `--ids` and `--all` are mutually exclusive, and `--all` only replays up to `--limit`. Both commands require `NEOFLOW_DB_DSN` (or `database.dsn`).

### Validate a definition

```bash
go run ./cmd/neoflow validate workflow.yaml
```

```json
{
  "valid": true,
  "node_count": 2,
  "edge_count": 3,
  "issues": []
}
```

### Create a workflow through the API

```bash
curl -X POST http://localhost:8080/v1/workflows \
  -H 'X-NeoFlow-Tenant-ID: tenant-1' \
  -H 'Content-Type: application/json' \
  -d '{
    "definition_format": "yaml",
    "definition_document": "apiVersion: neoflow.io/v1alpha1\nkind: Workflow\nmetadata:\n  name: demo\n  version: 1\nspec:\n  nodes:\n    - id: a\n      taskType: noop\n  edges:\n    - from: START\n      to: a\n    - from: a\n      to: END\n"
  }'
```

> Tenant identity comes exclusively from the gateway-injected `X-NeoFlow-Tenant-ID` header. Deploy NeoFlow behind a gateway that authenticates requests and strips any client-supplied header of the same name.
>

---

## API Reference

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/healthz` | Liveness probe; returns 200 whenever the process can respond |
| `GET` | `/readyz` | Readiness probe; aggregates contracts, database, and Redis checks |
| `GET` | `/version` | Build information and loaded contract schema count |
| `GET` | `/metrics` | Prometheus text metrics; currently Outbox publish attempts, successes, retries, and dead letters |
| `POST` | `/v1/workflows` | Create a workflow and its first definition version |
| `GET` | `/v1/workflows/{workflow_id}` | Get the current definition summary and projection |
| `POST` | `/v1/workflows/{workflow_id}/definition-versions` | Publish a higher definition version |
| `POST` | `/v1/workflow-definition-validations` | Validate a definition document without side effects |
| `POST` | `/v1/workflows/{workflow_id}/runs` | Start a run; returns the active run idempotently |
| `GET` | `/v1/workflows/{workflow_id}/runs` | List recent runs (`limit` defaults to 20, max 100) |
| `GET` | `/v1/workflows/{workflow_id}/runs/{run_id}` | Get a run with node execution states and progress |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/cancel` | Cancel a run; repeated cancels are idempotent |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/pause` | Request pause; PAUSED after execution-plane confirmation |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/resume` | Resume a PAUSED run and dispatch RESUME |
| `GET` | `/v1/workflows/{workflow_id}/runs/{run_id}/recoveries` | List recovery audit records for a run, including decision, status, and resolved generation |
| `GET` | `/v1/workflows/{workflow_id}/runs/{run_id}/recoveries/{recovery_id}` | Get one recovery audit record |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/recoveries/{recovery_id}/resolve` | Close an open `MANUAL` recovery with `REQUEUE` or `ABORT`; same-action retries are idempotent |

Errors use a fixed shape:

```json
{
  "error": {
    "code": "not_found",
    "message": "resource not found"
  }
}
```

> See the [HTTP API reference](https://flow.helpenx.com/en/docs/api) for status codes, payload limits, and validation error mapping. Request and response bodies follow the Shared Contracts `workflow` schemas (`0.4.0`).
>

---

## Configuration

Configuration precedence: built-in defaults < YAML file < environment variables. Set `NEOFLOW_CONFIG` to load YAML; see [configs/config.example.yaml](configs/config.example.yaml) and [.env.example](.env.example).

| Variable | Default | Description |
| :--- | :--- | :--- |
| `NEOFLOW_CONFIG` | empty | YAML configuration file path |
| `NEOFLOW_ENV` | `development` | Environment label |
| `NEOFLOW_HTTP_ADDR` | `:8080` | HTTP listen address |
| `NEOFLOW_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `NEOFLOW_SHUTDOWN_TIMEOUT` | `10s` | Graceful shutdown timeout |
| `NEOFLOW_DB_DSN` | empty | PostgreSQL DSN; database features are disabled when empty |
| `NEOFLOW_DB_MAX_CONNS` | `10` | Connection pool size (1–1000) |
| `NEOFLOW_DB_CONNECT_TIMEOUT` | `5s` | Initial connection timeout |
| `NEOFLOW_CONTRACTS_DIR` | empty | Optional external Shared Contracts schema root; overrides the embedded and fetched bundle |
| `NEOFLOW_CONTRACTS_PROFILE` | `neoflow` | Consumer profile under `profiles/`; empty loads every schema |
| `NEOFLOW_CONTRACTS_BASE_URL` | `https://contracts.helpenx.com` | Versioned contracts site used by build-time sync and runtime cache fetch |
| `NEOFLOW_CONTRACTS_VERSION` | `0.4.0` | Pinned contracts version; never tracks `latest` |
| `NEOFLOW_CONTRACTS_CACHE_DIR` | OS user cache | Root for runtime-fetched contracts; final directory is `<cache>/v<version>` |
| `NEOFLOW_REDIS_URL` | empty | Redis Streams URL; requires a database DSN when set |
| `NEOFLOW_REDIS_PREFIX` | `neoflow` | Stream key prefix |
| `NEOFLOW_REDIS_CONSUMER_GROUP` | `neoflow` | Consumer group |
| `NEOFLOW_REDIS_CONSUMER_NAME` | hostname-PID | Consumer name; must be unique per replica |
| `NEOFLOW_REDIS_CLAIM_MIN_IDLE` | `30s` | Idle threshold before pending messages are reclaimed |
| `NEOFLOW_REDIS_MAX_DELIVERIES` | `5` | Delivery attempts before moving to the dead-letter stream |

> Blank environment variables are treated as unset. See the [transport guide](https://flow.helpenx.com/en/docs/transport) for the key layout and delivery semantics.
>



---

## Development

```bash
make contracts    # fetch and verify the embedded contracts bundle
make build        # build bin/neoflow with version metadata
make test         # unit tests
make test-race    # race detector (requires a CGO toolchain)
make vet          # go vet
make lint         # golangci-lint (must be installed)
make tidy         # go mod tidy
```

Integration tests are opt-in:

```bash
NEOFLOW_TEST_DSN='postgres://neoflow:neoflow@localhost:5432/neoflow?sslmode=disable' \
NEOFLOW_TEST_REDIS_URL='redis://localhost:16379/0' \
go test -count=1 ./...
```

- PostgreSQL tests cover migrations, repositories, transactional outbox, and restart recovery.
- Redis tests cover publish/subscribe, ACK, and dead-letter routing.
- Contract tests load the build-time embedded Shared Contracts bundle by default; source builds without a generated bundle fetch and cache the pinned version from the versioned site, and `NEOFLOW_CONTRACTS_DIR` verifies against an external checkout.

---

## Contributing

Contributions are welcome through Issues and Pull Requests.

1. Fork the repository.
2. Create a feature branch (`git checkout -b feature/amazing`).
3. Keep changes scoped to one concern and add tests.
4. Run `gofmt`, `go vet`, and the relevant test suites.
5. Commit using [Conventional Commits](https://www.conventionalcommits.org/).
6. Open a Pull Request with the motivation, behavior changes, and test evidence.

Cross-service fields and messages must be changed in the authoritative contracts repository first. Do not extend wire contracts inside NeoFlow.

---

## Issue Reporting

- **Issues**: https://github.com/neopen/neoflow/issues
- **Feature requests**: use the Enhancement label
- **Bug reports**: use the Bug label and include reproduction steps
- **Security vulnerabilities**: report privately by email instead of opening a public issue

---

## License

Apache License 2.0 © 2026 neopen (余一叶知秋尽)

---

## Contact

- Website: https://flow.helpenx.com
- GitHub: https://github.com/neopen/neoflow
- Email: neopen.dev@gmail.com
- HelpenX: https://helpenx.com/
