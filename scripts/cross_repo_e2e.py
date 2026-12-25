#!/usr/bin/env python3
"""NeoFlow x NeoTask x Shared Contracts cross-repo E2E acceptance (NF-250).

The orchestrator starts two real NeoTask worker processes, drives a six-node
(fan-out + join) DAG through the NeoFlow HTTP API, verifies both workers
executed tasks, and validates every cross-plane Redis Streams message against
the Shared Contracts JSON Schemas.

Usage:
  python scripts/cross_repo_e2e.py            # orchestrator
  python scripts/cross_repo_e2e.py worker     # worker entry (spawned by orchestrator)

Required environment:
  NEOFLOW_E2E_BASE_URL  NeoFlow HTTP base URL (or NEOFLOW_CROSS_REPO_BASE_URL)
  NEOFLOW_E2E_REDIS_URL Redis URL shared with NeoFlow (or NEOFLOW_REDIS_URL)
  NEOFLOW_CONTRACTS_DIR Shared Contracts schemas directory
Optional:
  NEOFLOW_REDIS_PREFIX (default neoflow)
  NEOFLOW_ENV (default development)
  CROSS_REPO_E2E_LOG_DIR directory for worker/server logs
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Mapping

WORKER_COUNT = 2
HANDLER_DELAY_SECONDS = 0.2
NODE_IDS = ("a", "b", "c", "d", "e", "f")

MESSAGE_SCHEMAS: dict[str, str] = {
    "runtime.register": "capability/runtime-registration.schema.json",
    "runtime.heartbeat": "heartbeat/worker-heartbeat.schema.json",
    "heartbeat.acknowledgement": "heartbeat/heartbeat-acknowledgement.schema.json",
    "execution.assign": "assignment/assignment-dispatch.schema.json",
    "execution.assignment.accepted": "assignment/assignment-acknowledgement.schema.json",
    "execution.assignment.rejected": "assignment/assignment-acknowledgement.schema.json",
    "execution.progress": "execution/execution-progress.schema.json",
    "execution.succeeded": "execution/execution-result.schema.json",
    "execution.failed": "execution/execution-result.schema.json",
    "execution.inventory.reported": "execution/execution-inventory.schema.json",
    "execution.checkpoint.persisted": "recovery/checkpoint.schema.json",
    "execution.checkpoint.acknowledged": "recovery/checkpoint-acknowledgement.schema.json",
    "execution.recovery.requested": "recovery/recovery-request.schema.json",
    "execution.recovery.decided": "recovery/recovery-decision.schema.json",
    "execution.recovery.aborted": "recovery/recovery-decision.schema.json",
    "execution.lease.renewal": "assignment/lease-renewal.schema.json",
    "execution.lease.renew": "assignment/lease-renewal.schema.json",
    "execution.cancel": "control/control-request.schema.json",
    "execution.pause": "control/control-request.schema.json",
    "execution.resume": "control/control-request.schema.json",
    "control.request": "control/control-request.schema.json",
    "control.acknowledgement": "control/control-acknowledgement.schema.json",
    "control.result": "control/control-result.schema.json",
}

REQUIRED_MESSAGE_TYPES = {
    "runtime.register",
    "runtime.heartbeat",
    "heartbeat.acknowledgement",
    "execution.assign",
    "execution.assignment.accepted",
    "execution.succeeded",
    "execution.inventory.reported",
}

CROSS_PLANE_TOPIC_PREFIXES = (
    "in:runtime.",
    "out:heartbeat.",
    "in:execution.",
    "out:execution.",
)

WORKFLOW_DOCUMENT = """apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: {name}
  version: 1
spec:
  nodes:
    - id: a
      taskType: noop
      agent: {agent}
    - id: b
      taskType: noop
      agent: {agent}
    - id: c
      taskType: noop
      agent: {agent}
    - id: d
      taskType: noop
      agent: {agent}
    - id: e
      taskType: noop
      agent: {agent}
    - id: f
      taskType: noop
      agent: {agent}
  edges:
    - from: START
      to: a
    - from: START
      to: b
    - from: a
      to: c
    - from: a
      to: d
    - from: b
      to: e
    - from: c
      to: f
    - from: d
      to: f
    - from: e
      to: f
    - from: f
      to: END
"""


def _required_env(name: str, fallback: str | None = None) -> str:
    value = os.environ.get(name) or (os.environ.get(fallback) if fallback else None)
    if not value:
        raise RuntimeError(f"missing required environment variable: {name}")
    return value


def _wait_until(predicate: Callable[[], bool], timeout: float, interval: float = 0.1) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def _http_json(
    method: str,
    base_url: str,
    path: str,
    *,
    tenant: str | None = None,
    body: Mapping[str, Any] | None = None,
) -> tuple[int, Any]:
    data = None
    headers: dict[str, str] = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if tenant:
        headers["X-NeoFlow-Tenant-ID"] = tenant
    request = urllib.request.Request(base_url + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        raise RuntimeError(
            f"HTTP {exc.code} {method} {path}: {raw.decode('utf-8', 'replace')}"
        ) from exc


def _stream_id_tuple(stream_id: str) -> tuple[int, int]:
    left, _, right = stream_id.partition("-")
    return int(left), int(right or 0)


def _entries_after(client: Any, stream: str, start_id: str | None) -> list[tuple[str, dict[str, str]]]:
    entries: list[tuple[str, dict[str, str]]] = []
    for entry_id, fields in client.xrange(stream):
        if start_id is not None and _stream_id_tuple(entry_id) <= _stream_id_tuple(start_id):
            continue
        decoded: dict[str, str] = {}
        for key, value in fields.items():
            decoded[str(key)] = value.decode() if isinstance(value, bytes) else value
        entries.append((entry_id, decoded))
    return entries


def _snapshot_stream_ids(client: Any, prefix: str, environment: str) -> dict[str, str]:
    snapshot: dict[str, str] = {}
    pattern = f"{prefix}:{environment}:*"
    for key in client.scan_iter(pattern):
        if isinstance(key, bytes):
            key = key.decode()
        latest = client.xrevrange(key, count=1)
        if latest:
            snapshot[key] = latest[0][0]
    return snapshot


class _DelayedTaskSource:
    def __init__(self, inner: Any, delay_seconds: float) -> None:
        self._inner = inner
        self._delay_seconds = max(0.0, delay_seconds)

    async def _wait_once(self) -> None:
        delay = self._delay_seconds
        if delay > 0:
            self._delay_seconds = 0.0
            await asyncio.sleep(delay)

    async def start(self) -> None:
        await self._inner.start()

    async def stop(self) -> None:
        await self._inner.stop()

    async def receive(self, *, max_messages: int, block_seconds: float) -> Any:
        await self._wait_once()
        return await self._inner.receive(max_messages=max_messages, block_seconds=block_seconds)

    async def ack(self, message: Any) -> None:
        await self._inner.ack(message)

    async def retry(self, message: Any, *, delay_seconds: float = 0.0) -> None:
        await self._inner.retry(message, delay_seconds=delay_seconds)

    async def dead_letter(self, message: Any, *, error_code: str, detail: str = "") -> None:
        await self._inner.dead_letter(message, error_code=error_code, detail=detail)

    async def list_dead_letters(self, *, limit: int = 100, cursor: str | None = None) -> Any:
        return await self._inner.list_dead_letters(limit=limit, cursor=cursor)

    async def replay_dead_letter(self, dead_letter_id: str) -> bool:
        return await self._inner.replay_dead_letter(dead_letter_id)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def run_worker() -> int:
    from neotask import TaskPool, TaskPoolConfig
    from neotask.flow import (
        ExecutionConfig,
        FlowConfig,
        FlowIntegration,
        InboundConfig,
        OutboundConfig,
        RegistryConfig,
    )
    from neotask.flow.adapters import NeoFlowAdapter, NeoFlowAdapterConfig
    from neotask.models.config import EventStoreConfig, StorageType

    worker_instance_id = _required_env("NEOTASK_WORKER_INSTANCE_ID")
    worker_id = _required_env("NEOTASK_WORKER_ID")
    neotask_instance_id = _required_env("NEOTASK_INSTANCE_ID")
    agent_id = _required_env("NEOTASK_AGENT_ID")
    redis_url = _required_env("NEOTASK_REDIS_URL")
    prefix = _required_env("NEOTASK_REDIS_PREFIX")
    environment = _required_env("NEOTASK_REDIS_ENVIRONMENT")
    sqlite_path = _required_env("NEOTASK_SQLITE_PATH")
    activity_log = Path(_required_env("NEOTASK_ACTIVITY_LOG"))
    ready_file = Path(_required_env("NEOTASK_READY_FILE"))
    delay = float(os.environ.get("NEOTASK_HANDLER_DELAY", str(HANDLER_DELAY_SECONDS)))
    inbound_start_delay = float(os.environ.get("NEOTASK_INBOUND_START_DELAY", "0") or 0)
    contract_version = os.environ.get("NEOTASK_CONTRACT_VERSION") or ""
    runtime_version = os.environ.get("NEOTASK_RUNTIME_VERSION") or ""
    replay_safety = os.environ.get("NEOTASK_REPLAY_SAFETY") or ""

    async def handler(data: dict[str, Any]) -> dict[str, Any]:
        meta = data.get("__helpenx__") or {}
        await asyncio.sleep(delay)
        record = {
            "worker_instance_id": worker_instance_id,
            "worker_id": worker_id,
            "task_id": meta.get("task_id"),
            "execution_id": meta.get("execution_id"),
            "assignment_id": meta.get("assignment_id"),
            "node_id": meta.get("node_id"),
            "recorded_at": time.time(),
        }
        activity_log.parent.mkdir(parents=True, exist_ok=True)
        with activity_log.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        return {
            "ok": True,
            "node_id": record["node_id"],
            "worker_instance_id": worker_instance_id,
        }

    Path(sqlite_path).parent.mkdir(parents=True, exist_ok=True)
    pool = TaskPool(
        executor=handler,
        config=TaskPoolConfig(
            storage_type=StorageType.SQLITE,
            sqlite_path=sqlite_path,
            worker_concurrency=1,
            event_store=EventStoreConfig(enabled=True),
            running_persist_delay=0.0,
            enable_metrics=False,
            enable_health_check=False,
            enable_reclaimer=False,
            enable_heartbeat=False,
            maintenance_enabled=False,
        ),
    )
    adapter_options: dict[str, Any] = {
        "redis_url": redis_url,
        "worker_instance_id": worker_instance_id,
        "worker_id": worker_id,
        "neotask_instance_id": neotask_instance_id,
        "capability_types": ["noop"],
        "agent_id": agent_id,
        "agent_version": "1.0.0",
        "prefix": prefix,
        "environment": environment,
    }
    if contract_version:
        adapter_options["contract_version"] = contract_version
    if runtime_version:
        adapter_options["runtime_version"] = runtime_version
    if replay_safety:
        adapter_options["advertised_replay_safety"] = replay_safety
    adapter = NeoFlowAdapter(NeoFlowAdapterConfig(**adapter_options))
    inbound_source: Any = adapter.task_source
    if inbound_start_delay > 0:
        inbound_source = _DelayedTaskSource(inbound_source, inbound_start_delay)
    FlowIntegration.attach(
        pool,
        FlowConfig(
            inbound=InboundConfig(source=inbound_source, block_seconds=0.1),
            outbound=OutboundConfig(
                sink=adapter.event_sink,
                poll_interval=0.1,
                flush_interval_seconds=0.1,
                retry_base_delay=0.1,
                retry_max_delay=1.0,
                retry_jitter=0.0,
            ),
            registry=RegistryConfig(
                transport=adapter.instance_registry,
                instance_id=neotask_instance_id,
                heartbeat_interval_seconds=0.5,
                collect_resources=True,
            ),
            execution=ExecutionConfig(
                transport=adapter.execution_channel,
                poll_interval_seconds=0.05,
                response_block_seconds=0.05,
                inventory_interval_seconds=1.0,
                lease_retry_seconds=0.2,
                checkpoint_retry_seconds=0.2,
            ),
        ),
    )

    stop_event = threading.Event()

    def _request_stop(signum: int, _frame: Any) -> None:
        stop_event.set()

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            signal.signal(sig, _request_stop)

    pool.start()
    ready_file.parent.mkdir(parents=True, exist_ok=True)
    ready_file.write_text(
        json.dumps(
            {
                "pid": os.getpid(),
                "worker_instance_id": worker_instance_id,
                "worker_id": worker_id,
                "neotask_instance_id": neotask_instance_id,
                "agent_id": agent_id,
            }
        ),
        encoding="utf-8",
    )
    try:
        while not stop_event.wait(0.5):
            pass
    finally:
        pool.shutdown(graceful=False, timeout=5)
    return 0


def _load_schema_validators(contracts_dir: Path) -> dict[str, Any]:
    from jsonschema import Draft202012Validator
    from referencing import Registry, Resource

    resources: list[tuple[str, Any]] = []
    for path in contracts_dir.rglob("*.schema.json"):
        document = json.loads(path.read_text(encoding="utf-8"))
        schema_id = document.get("$id")
        if schema_id:
            resources.append((schema_id, Resource.from_contents(document)))
    if not resources:
        raise RuntimeError(f"no Shared Contracts schemas found under {contracts_dir}")
    registry = Registry().with_resources(resources)
    validators: dict[str, Any] = {}
    for message_type, relative in MESSAGE_SCHEMAS.items():
        document = json.loads((contracts_dir / relative).read_text(encoding="utf-8"))
        validators[message_type] = Draft202012Validator(document, registry=registry)
    return validators


def _validate_messages(
    *,
    client: Any,
    prefix: str,
    environment: str,
    start_ids: Mapping[str, str],
    contracts_dir: Path,
    worker_instance_ids: set[str],
) -> tuple[dict[str, int], list[str]]:
    validators = _load_schema_validators(contracts_dir)
    type_counts: dict[str, int] = {}
    failures: list[str] = []
    for key in sorted(client.scan_iter(f"{prefix}:{environment}:*")):
        if isinstance(key, bytes):
            key = key.decode()
        topic = key[len(prefix) + len(environment) + 2 :]
        if not topic.startswith(CROSS_PLANE_TOPIC_PREFIXES):
            continue
        for entry_id, fields in _entries_after(client, key, start_ids.get(key)):
            message_type = fields.get("message_type") or ""
            if message_type not in MESSAGE_SCHEMAS:
                failures.append(f"{topic} {entry_id}: unknown message_type {message_type!r}")
                continue
            payload_text = fields.get("payload") or "{}"
            try:
                payload = json.loads(payload_text)
            except json.JSONDecodeError as exc:
                failures.append(f"{topic} {entry_id} {message_type}: invalid payload JSON: {exc}")
                continue
            validator = validators[message_type]
            errors = sorted(validator.iter_errors(payload), key=lambda item: list(item.path))
            if errors:
                first = errors[0]
                location = ".".join(str(part) for part in first.path) or "<root>"
                failures.append(
                    f"{topic} {entry_id} {message_type} violates schema at {location}: {first.message}"
                )
                continue
            type_counts[message_type] = type_counts.get(message_type, 0) + 1
            if message_type == "runtime.register":
                registered = payload.get("worker_instance_id")
                if registered not in worker_instance_ids:
                    failures.append(f"runtime.register unknown worker {registered!r}")
            if message_type in {"execution.assign", "execution.assignment.accepted", "runtime.heartbeat", "heartbeat.acknowledgement"}:
                if message_type == "execution.assign":
                    worker_instance = (
                        (payload.get("assignment") or {}).get("target") or {}
                    ).get("worker_instance_id")
                else:
                    worker_instance = payload.get("worker_instance_id")
                if worker_instance not in worker_instance_ids:
                    failures.append(
                        f"{message_type} references unknown worker_instance_id {worker_instance!r}"
                    )
    missing = sorted(REQUIRED_MESSAGE_TYPES - type_counts.keys())
    if missing:
        failures.append(f"missing required cross-plane message types: {', '.join(missing)}")
    return type_counts, failures


class _WorkerProcess:
    def __init__(
        self,
        *,
        name: str,
        env: dict[str, str],
        log_path: Path,
        ready_path: Path,
        activity_path: Path,
    ) -> None:
        self.name = name
        self.env = env
        self.log_path = log_path
        self.ready_path = ready_path
        self.activity_path = activity_path
        self.process: subprocess.Popen[bytes] | None = None

    def start(self, script: Path) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.log_path.open("wb") as output:
            self.process = subprocess.Popen(
                [sys.executable, str(script), "worker"],
                cwd=str(script.parents[1]),
                env=self.env,
                stdout=output,
                stderr=subprocess.STDOUT,
            )

    def stop(self) -> None:
        process = self.process
        if process is None or process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)

    def tail_log(self, lines: int = 80) -> str:
        if not self.log_path.exists():
            return ""
        content = self.log_path.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join(content[-lines:])


def orchestrate(log_dir_arg: str | None) -> int:
    import redis

    script = Path(__file__).resolve()
    repo_root = script.parents[1]
    base_url = _required_env("NEOFLOW_E2E_BASE_URL", "NEOFLOW_CROSS_REPO_BASE_URL").rstrip("/")
    redis_url = _required_env("NEOFLOW_E2E_REDIS_URL", "NEOFLOW_REDIS_URL")
    contracts_dir = Path(
        _required_env("NEOFLOW_CONTRACTS_DIR") if os.environ.get("NEOFLOW_CONTRACTS_DIR") else repo_root.parent / "helpenx-community-contracts" / "schemas"
    )
    if not contracts_dir.is_dir():
        raise RuntimeError(f"Shared Contracts schemas not found: {contracts_dir}")
    prefix = os.environ.get("NEOFLOW_REDIS_PREFIX") or "neoflow"
    environment = os.environ.get("NEOFLOW_ENV") or "development"

    suffix = uuid.uuid4().hex[:8]
    tenant = f"tenant-cross-repo-{suffix}"
    agent_id = f"neotask-agent-cross-repo-{suffix}"

    temp_context: tempfile.TemporaryDirectory[str] | None = None
    if log_dir_arg:
        log_dir = Path(log_dir_arg)
        log_dir.mkdir(parents=True, exist_ok=True)
    else:
        temp_context = tempfile.TemporaryDirectory(prefix="neoflow-cross-repo-")
        log_dir = Path(temp_context.name)

    client = redis.Redis.from_url(redis_url, decode_responses=True)
    if not _wait_until(lambda: bool(client.ping()), timeout=15):
        raise RuntimeError(f"Redis not reachable at {redis_url}")

    workers: list[_WorkerProcess] = []
    worker_ids: list[str] = []
    processes_started = False
    try:
        start_ids = _snapshot_stream_ids(client, prefix, environment)
        for index in range(WORKER_COUNT):
            worker_instance_id = f"worker-instance-cross-{suffix}-{index}"
            worker_id = f"worker-cross-{suffix}-{index}"
            neotask_instance_id = f"neotask-cross-{suffix}-{index}"
            worker_ids.append(worker_instance_id)
            env = dict(os.environ)
            env.update(
                {
                    "NEOTASK_WORKER_INSTANCE_ID": worker_instance_id,
                    "NEOTASK_WORKER_ID": worker_id,
                    "NEOTASK_INSTANCE_ID": neotask_instance_id,
                    "NEOTASK_AGENT_ID": agent_id,
                    "NEOTASK_REDIS_URL": redis_url,
                    "NEOTASK_REDIS_PREFIX": prefix,
                    "NEOTASK_REDIS_ENVIRONMENT": environment,
                    "NEOTASK_SQLITE_PATH": str(log_dir / f"{worker_id}.sqlite"),
                    "NEOTASK_ACTIVITY_LOG": str(log_dir / f"{worker_id}.activity.jsonl"),
                    "NEOTASK_READY_FILE": str(log_dir / f"{worker_id}.ready.json"),
                    "NEOTASK_HANDLER_DELAY": str(HANDLER_DELAY_SECONDS),
                    "PYTHONUNBUFFERED": "1",
                }
            )
            worker = _WorkerProcess(
                name=worker_id,
                env=env,
                log_path=log_dir / f"{worker_id}.log",
                ready_path=log_dir / f"{worker_id}.ready.json",
                activity_path=log_dir / f"{worker_id}.activity.jsonl",
            )
            workers.append(worker)
        for worker in workers:
            worker.start(script)
        processes_started = True

        def ready() -> bool:
            for worker in workers:
                if worker.process is not None and worker.process.poll() is not None:
                    raise RuntimeError(
                        f"worker {worker.name} exited early with code {worker.process.returncode}\n"
                        f"{worker.tail_log()}"
                    )
                if not worker.ready_path.exists():
                    return False
            return True

        if not _wait_until(ready, timeout=30):
            raise RuntimeError("NeoTask worker processes did not become ready in time")

        ack_stream = f"{prefix}:{environment}:out:heartbeat.acknowledgement"

        def both_heartbeats_acked() -> bool:
            acknowledged: set[str] = set()
            for _entry_id, fields in _entries_after(client, ack_stream, start_ids.get(ack_stream)):
                if fields.get("message_type") != "heartbeat.acknowledgement":
                    continue
                try:
                    payload = json.loads(fields.get("payload") or "{}")
                except json.JSONDecodeError:
                    continue
                if payload.get("acknowledgement_status") == "RECEIVED":
                    acknowledged.add(payload.get("worker_instance_id"))
            return set(worker_ids).issubset(acknowledged)

        if not _wait_until(both_heartbeats_acked, timeout=30):
            raise RuntimeError("NeoFlow did not acknowledge heartbeats from both NeoTask workers")

        print(f"[cross-repo] two workers registered and heartbeats acknowledged: {', '.join(worker_ids)}")
        _, workflow = _http_json(
            "POST",
            base_url,
            "/v1/workflows",
            tenant=tenant,
            body={
                "definition_format": "yaml",
                "definition_document": WORKFLOW_DOCUMENT.format(
                    name=f"cross-repo-{suffix}", agent=agent_id
                ),
            },
        )
        workflow_id = workflow["workflow_id"]
        _, run_view = _http_json(
            "POST", base_url, f"/v1/workflows/{workflow_id}/runs", tenant=tenant
        )
        run_id = run_view["run"]["run_id"]
        print(f"[cross-repo] started six-node workflow={workflow_id} run={run_id}")

        last_view: dict[str, Any] = run_view
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            _, last_view = _http_json(
                "GET", base_url, f"/v1/workflows/{workflow_id}/runs/{run_id}", tenant=tenant
            )
            state = last_view["run"]["state"]
            if state in {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "ABORTED"}:
                break
            time.sleep(0.25)
        if last_view["run"]["state"] != "SUCCEEDED":
            raise RuntimeError(f"workflow run did not succeed: {json.dumps(last_view, ensure_ascii=False)}")

        nodes = last_view.get("nodes") or []
        node_states = {node["node_id"]: node["state"] for node in nodes}
        if set(node_states) != set(NODE_IDS):
            raise RuntimeError(f"unexpected workflow nodes: {node_states}")
        for node_id in NODE_IDS:
            if node_states[node_id] != "SUCCEEDED":
                raise RuntimeError(f"node {node_id} is {node_states[node_id]}, want SUCCEEDED")
        for node in nodes:
            if node.get("attempt") != 1:
                raise RuntimeError(f"node {node['node_id']} attempt = {node.get('attempt')}, want 1")

        records: list[dict[str, Any]] = []
        for worker in workers:
            if worker.activity_path.exists():
                for line in worker.activity_path.read_text(encoding="utf-8").splitlines():
                    if line.strip():
                        records.append(json.loads(line))
        executed_node_ids = {record.get("node_id") for record in records}
        used_workers = {record.get("worker_instance_id") for record in records}
        if executed_node_ids != set(NODE_IDS):
            raise RuntimeError(f"worker activity nodes = {sorted(executed_node_ids)}, want {list(NODE_IDS)}")
        if len(records) != len(NODE_IDS) or len(used_workers) != WORKER_COUNT:
            raise RuntimeError(
                f"multiple-process proof failed: records={len(records)} workers={used_workers}"
            )
        if used_workers != set(worker_ids):
            raise RuntimeError(f"unexpected workers used: {used_workers}, want {set(worker_ids)}")

        type_counts, schema_failures = _validate_messages(
            client=client,
            prefix=prefix,
            environment=environment,
            start_ids=start_ids,
            contracts_dir=contracts_dir,
            worker_instance_ids=set(worker_ids),
        )
        if schema_failures:
            raise RuntimeError(
                "Shared Contracts schema validation failed:\n" + "\n".join(schema_failures[:20])
            )
        if type_counts.get("execution.assign") != len(NODE_IDS):
            raise RuntimeError(
                f"execution.assign count = {type_counts.get('execution.assign')}, want {len(NODE_IDS)}"
            )
        if type_counts.get("execution.succeeded") != len(NODE_IDS):
            raise RuntimeError(
                f"execution.succeeded count = {type_counts.get('execution.succeeded')}, "
                f"want {len(NODE_IDS)}"
            )
        print(
            "[cross-repo] PASS: 6-node DAG succeeded on 2 worker processes; "
            f"cross-plane messages validated against Shared Contracts: {dict(sorted(type_counts.items()))}"
        )
        return 0
    except Exception:
        if not processes_started:
            raise
        for worker in workers:
            if worker.process is not None and worker.process.poll() is not None:
                print(f"--- worker {worker.name} log ---", file=sys.stderr)
                print(worker.tail_log(), file=sys.stderr)
        raise
    finally:
        for worker in workers:
            worker.stop()
        client.close()
        if temp_context is not None:
            temp_context.cleanup()
        else:
            print(f"[cross-repo] logs written to {log_dir}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NeoFlow x NeoTask cross-repo E2E acceptance")
    parser.add_argument("--log-dir", default=os.environ.get("CROSS_REPO_E2E_LOG_DIR") or None)
    args = parser.parse_args(argv)
    return orchestrate(args.log_dir)


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "worker":
        raise SystemExit(run_worker())
    raise SystemExit(main())
