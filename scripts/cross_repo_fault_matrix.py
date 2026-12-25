#!/usr/bin/env python3
"""NeoFlow x NeoTask x Shared Contracts cross-plane fault matrix (NF-251).

Runs real NeoFlow and NeoTask processes against real PostgreSQL and Redis while
injecting cross-plane faults: duplicate messages, lost assignments, worker
crashes with stale fencing results, control-plane restart, Redis restart, and
contract version mismatch.

Required environment:
  NEOFLOW_DB_DSN or NEOFLOW_E2E_DB_DSN       PostgreSQL DSN for NeoFlow
  NEOFLOW_REDIS_URL or NEOFLOW_E2E_REDIS_URL Redis URL shared by all processes
  NEOFLOW_CONTRACTS_DIR                      Shared Contracts schemas directory
Optional:
  NEOFLOW_BIN                                NeoFlow binary (default bin/neoflow[.exe])
  NEOFLOW_REDIS_PREFIX                       Base stream prefix (default neoflow)
  NEOFLOW_ENV                                Environment tag (default development)
  NEOFLOW_E2E_REDIS_CONTAINER                Redis container name/id for restart
  NEOFLOW_FAULT_LOG_DIR                      Persistent log directory
  NEOFLOW_FAULT_SCENARIOS                    Comma-separated subset for local runs
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import cross_repo_e2e as e2e  # noqa: E402

WORKER_SCRIPT = SCRIPT_DIR / "cross_repo_e2e.py"
TERMINAL_RUN_STATES = {"SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT", "ABORTED"}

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
      retry:
        maxAttempts: 2
  edges:
    - from: START
      to: a
    - from: a
      to: END
"""


def _iso_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _required_env(name: str, fallback: str | None = None) -> str:
    value = os.environ.get(name) or (os.environ.get(fallback) if fallback else None)
    if not value:
        raise RuntimeError(f"missing required environment variable: {name}")
    return value


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _stream_key(ctx: "_FaultContext", topic: str) -> str:
    return f"{ctx.prefix}:{ctx.environment}:{topic}"


def _entries(client: Any, key: str) -> list[tuple[str, dict[str, str]]]:
    if not client.exists(key):
        return []
    return e2e._entries_after(client, key, None)


def _publish_envelope(
    client: Any,
    key: str,
    *,
    message_id: str,
    message_type: str,
    subject: str,
    payload: Mapping[str, Any],
) -> str:
    return str(
        client.xadd(
            key,
            {
                "message_id": message_id,
                "message_type": message_type,
                "subject": subject,
                "payload": json.dumps(payload, ensure_ascii=False),
                "headers": "{}",
            },
        )
    )


def _duplicate_entry(client: Any, key: str, fields: Mapping[str, str], label: str) -> str:
    duplicated = dict(fields)
    duplicated["message_id"] = f"{label}-{uuid.uuid4().hex}"
    return str(client.xadd(key, duplicated))


def _wait_heartbeat_ack(
    client: Any,
    prefix: str,
    environment: str,
    worker_instance_ids: set[str],
    timeout: float = 20,
) -> bool:
    stream = f"{prefix}:{environment}:out:heartbeat.acknowledgement"

    def acknowledged() -> bool:
        seen: set[str] = set()
        for _, fields in _entries(client, stream):
            if fields.get("message_type") != "heartbeat.acknowledgement":
                continue
            try:
                payload = json.loads(fields.get("payload") or "{}")
            except json.JSONDecodeError:
                continue
            if payload.get("acknowledgement_status") == "RECEIVED":
                seen.add(str(payload.get("worker_instance_id") or ""))
        return worker_instance_ids.issubset(seen)

    if not e2e._wait_until(acknowledged, timeout=timeout, interval=0.1):
        raise RuntimeError(
            f"NeoFlow did not acknowledge heartbeats for {sorted(worker_instance_ids)}"
        )
    return True


def _find_assignments(
    ctx: "_FaultContext", worker_instance_ids: set[str]
) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    for worker_instance_id in sorted(worker_instance_ids):
        key = _stream_key(ctx, f"out:execution.assign.{worker_instance_id}")
        for stream_id, fields in _entries(ctx.client, key):
            if fields.get("message_type") != "execution.assign":
                continue
            try:
                payload = json.loads(fields.get("payload") or "{}")
            except json.JSONDecodeError:
                continue
            assignment = payload.get("assignment") or {}
            target = assignment.get("target") or {}
            if target.get("worker_instance_id") != worker_instance_id:
                continue
            found.append(
                {
                    "stream": key,
                    "stream_id": stream_id,
                    "fields": fields,
                    "payload": payload,
                    "assignment_id": assignment.get("assignment_id"),
                    "execution_id": assignment.get("execution_id"),
                    "task_id": assignment.get("task_id"),
                    "node_id": assignment.get("node_id"),
                    "fencing_token": (assignment.get("lease") or {}).get("fencing_token"),
                    "worker_instance_id": worker_instance_id,
                }
            )
    found.sort(key=lambda item: e2e._stream_id_tuple(item["stream_id"]))
    return found


def _wait_for_assignment(
    ctx: "_FaultContext",
    worker_instance_ids: set[str],
    *,
    exclude_assignment_ids: set[str] | None = None,
    timeout: float = 30,
) -> dict[str, Any]:
    excluded = exclude_assignment_ids or set()
    match: dict[str, Any] = {}

    def ready() -> bool:
        for item in _find_assignments(ctx, worker_instance_ids):
            if item["assignment_id"] in excluded:
                continue
            match.update(item)
            return True
        return False

    if not e2e._wait_until(ready, timeout=timeout, interval=0.1):
        raise RuntimeError(
            f"no new assignment dispatched to {sorted(worker_instance_ids)} "
            f"after excluding {sorted(excluded)}"
        )
    return match


def _wait_for_ack(
    ctx: "_FaultContext",
    assignment_id: str,
    worker_instance_id: str,
    timeout: float = 20,
) -> dict[str, Any]:
    key = _stream_key(ctx, "in:execution.assignment")
    match: dict[str, Any] = {}

    def ready() -> bool:
        for stream_id, fields in _entries(ctx.client, key):
            if fields.get("message_type") not in {
                "execution.assignment.accepted",
                "execution.assignment.rejected",
            }:
                continue
            try:
                payload = json.loads(fields.get("payload") or "{}")
            except json.JSONDecodeError:
                continue
            if (
                payload.get("assignment_id") == assignment_id
                and payload.get("worker_instance_id") == worker_instance_id
                and payload.get("status") == "ACCEPTED"
            ):
                match.update({"stream": key, "stream_id": stream_id, "fields": fields, "payload": payload})
                return True
        return False

    if not e2e._wait_until(ready, timeout=timeout, interval=0.05):
        raise RuntimeError(
            f"worker {worker_instance_id} did not acknowledge assignment {assignment_id}"
        )
    return match


def _wait_for_result_message(
    ctx: "_FaultContext", execution_id: str, timeout: float = 20
) -> dict[str, Any]:
    key = _stream_key(ctx, "in:execution.result")
    match: dict[str, Any] = {}

    def ready() -> bool:
        for stream_id, fields in _entries(ctx.client, key):
            if fields.get("message_type") not in {"execution.succeeded", "execution.failed"}:
                continue
            try:
                payload = json.loads(fields.get("payload") or "{}")
            except json.JSONDecodeError:
                continue
            if payload.get("execution_id") == execution_id:
                match.update(
                    {"stream": key, "stream_id": stream_id, "fields": fields, "payload": payload}
                )
                return True
        return False

    if not e2e._wait_until(ready, timeout=timeout, interval=0.1):
        raise RuntimeError(f"no result message found for execution {execution_id}")
    return match


def _wait_for_dlq(
    ctx: "_FaultContext", predicate: Callable[[dict[str, Any], dict[str, Any]], bool], timeout: float = 20
) -> dict[str, Any]:
    key = _stream_key(ctx, "dlq")
    match: dict[str, Any] = {}

    def ready() -> bool:
        for stream_id, fields in _entries(ctx.client, key):
            try:
                payload = json.loads(fields.get("payload") or "{}")
            except json.JSONDecodeError:
                payload = {}
            if predicate(fields, payload):
                match.update({"stream": key, "stream_id": stream_id, "fields": fields, "payload": payload})
                return True
        return False

    if not e2e._wait_until(ready, timeout=timeout, interval=0.1):
        raise RuntimeError("expected dead-letter entry was not written")
    return match


def _create_run(
    ctx: "_FaultContext", *, tenant: str, name: str, agent: str
) -> tuple[str, str]:
    _, workflow = e2e._http_json(
        "POST",
        ctx.base_url,
        "/v1/workflows",
        tenant=tenant,
        body={
            "definition_format": "yaml",
            "definition_document": WORKFLOW_DOCUMENT.format(name=name, agent=agent),
        },
    )
    workflow_id = workflow["workflow_id"]
    _, run_view = e2e._http_json(
        "POST", ctx.base_url, f"/v1/workflows/{workflow_id}/runs", tenant=tenant
    )
    return workflow_id, run_view["run"]["run_id"]


def _get_run(ctx: "_FaultContext", tenant: str, workflow_id: str, run_id: str) -> dict[str, Any]:
    _, view = e2e._http_json(
        "GET", ctx.base_url, f"/v1/workflows/{workflow_id}/runs/{run_id}", tenant=tenant
    )
    return view


def _wait_run_terminal(
    ctx: "_FaultContext",
    tenant: str,
    workflow_id: str,
    run_id: str,
    *,
    timeout: float = 90,
) -> dict[str, Any]:
    view: dict[str, Any] = {}

    def terminal() -> bool:
        nonlocal view
        view = _get_run(ctx, tenant, workflow_id, run_id)
        return view["run"]["state"] in TERMINAL_RUN_STATES

    if not e2e._wait_until(terminal, timeout=timeout, interval=0.25):
        raise RuntimeError(f"run {run_id} did not reach terminal state: {view}")
    return view


def _wait_run_succeeded(
    ctx: "_FaultContext",
    tenant: str,
    workflow_id: str,
    run_id: str,
    *,
    timeout: float = 90,
) -> dict[str, Any]:
    view = _wait_run_terminal(ctx, tenant, workflow_id, run_id, timeout=timeout)
    if view["run"]["state"] != "SUCCEEDED":
        raise RuntimeError(
            f"run {run_id} state = {view['run']['state']}, want SUCCEEDED: "
            f"{json.dumps(view, ensure_ascii=False)}"
        )
    return view


def _node_view(view: Mapping[str, Any], node_id: str = "a") -> dict[str, Any]:
    for node in view.get("nodes") or []:
        if node.get("node_id") == node_id:
            return dict(node)
    raise RuntimeError(f"node {node_id} missing from run view: {view}")


@dataclass
class _FaultContext:
    base_url: str
    redis_url: str
    contracts_dir: Path
    prefix: str
    environment: str
    log_dir: Path
    repo_root: Path
    server: "_NeoFlowServer"
    client: Any
    redis_container: str = ""
    workers: list["_FaultWorker"] = field(default_factory=list)


class _NeoFlowServer:
    def __init__(
        self,
        binary: Path,
        repo_root: Path,
        env: Mapping[str, str],
        base_url: str,
        log_path: Path,
    ) -> None:
        self.binary = binary
        self.repo_root = repo_root
        self.env = dict(env)
        self.base_url = base_url
        self.log_path = log_path
        self.process: subprocess.Popen[bytes] | None = None

    def migrate(self) -> None:
        result = subprocess.run(
            [str(self.binary), "migrate"],
            cwd=str(self.repo_root),
            env=self.env,
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"neoflow migrate failed (exit {result.returncode}):\n{result.stdout}\n{result.stderr}"
            )

    def _ready(self) -> bool:
        try:
            with urllib.request.urlopen(self.base_url + "/readyz", timeout=2) as response:
                return response.status == 200
        except (urllib.error.URLError, TimeoutError, OSError):
            return False

    def start(self, timeout: float = 30) -> None:
        if self.process is not None and self.process.poll() is None:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        output = self.log_path.open("ab")
        try:
            self.process = subprocess.Popen(
                [str(self.binary)],
                cwd=str(self.repo_root),
                env=self.env,
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        finally:
            output.close()

        def ready() -> bool:
            process = self.process
            if process is not None and process.poll() is not None:
                raise RuntimeError(
                    f"NeoFlow server exited early with code {process.returncode}\n"
                    f"{self.tail_log()}"
                )
            return self._ready()

        if not e2e._wait_until(ready, timeout=timeout, interval=0.2):
            self.stop()
            raise RuntimeError(f"NeoFlow server not ready in time\n{self.tail_log()}")

    def stop(self) -> None:
        process = self.process
        self.process = None
        if process is None or process.poll() is not None:
            return
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)

    def restart(self) -> None:
        self.stop()
        time.sleep(0.5)
        self.start()

    def tail_log(self, lines: int = 80) -> str:
        if not self.log_path.exists():
            return ""
        content = self.log_path.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join(content[-lines:])


class _FaultWorker:
    def __init__(
        self,
        *,
        ctx: _FaultContext,
        scenario: str,
        token: str,
        index: int,
        agent_id: str,
        handler_delay: float,
        replay_safety: str = "SAFE",
        inbound_start_delay: float = 0.0,
        contract_version: str = "",
    ) -> None:
        tag = f"{scenario}-{token}-{index}"
        self.ctx = ctx
        self.worker_instance_id = f"worker-instance-fault-{tag}"
        self.worker_id = f"worker-fault-{tag}"
        self.neotask_instance_id = f"neotask-fault-{tag}"
        self.agent_id = agent_id
        self.ready_path = ctx.log_dir / f"{tag}.ready.json"
        self.activity_path = ctx.log_dir / f"{tag}.activity.jsonl"
        env = dict(os.environ)
        env.update(
            {
                "NEOTASK_WORKER_INSTANCE_ID": self.worker_instance_id,
                "NEOTASK_WORKER_ID": self.worker_id,
                "NEOTASK_INSTANCE_ID": self.neotask_instance_id,
                "NEOTASK_AGENT_ID": agent_id,
                "NEOTASK_REDIS_URL": ctx.redis_url,
                "NEOTASK_REDIS_PREFIX": ctx.prefix,
                "NEOTASK_REDIS_ENVIRONMENT": ctx.environment,
                "NEOTASK_SQLITE_PATH": str(ctx.log_dir / f"{tag}.sqlite"),
                "NEOTASK_ACTIVITY_LOG": str(self.activity_path),
                "NEOTASK_READY_FILE": str(self.ready_path),
                "NEOTASK_HANDLER_DELAY": str(handler_delay),
                "NEOTASK_REPLAY_SAFETY": replay_safety,
                "PYTHONUNBUFFERED": "1",
            }
        )
        if inbound_start_delay > 0:
            env["NEOTASK_INBOUND_START_DELAY"] = str(inbound_start_delay)
        if contract_version:
            env["NEOTASK_CONTRACT_VERSION"] = contract_version
        self.process = e2e._WorkerProcess(
            name=self.worker_id,
            env=env,
            log_path=ctx.log_dir / f"{tag}.log",
            ready_path=self.ready_path,
            activity_path=self.activity_path,
        )

    def start(self, timeout: float = 20) -> None:
        self.process.start(WORKER_SCRIPT)

        def ready() -> bool:
            proc = self.process.process
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(
                    f"worker {self.worker_id} exited early with code {proc.returncode}\n"
                    f"{self.process.tail_log()}"
                )
            return self.ready_path.exists()

        if not e2e._wait_until(ready, timeout=timeout, interval=0.1):
            raise RuntimeError(f"worker {self.worker_id} did not become ready in time")

    def stop(self) -> None:
        self.process.stop()

    def kill(self) -> None:
        proc = self.process.process
        if proc is not None and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    def records(self) -> list[dict[str, Any]]:
        if not self.activity_path.exists():
            return []
        rows: list[dict[str, Any]] = []
        for line in self.activity_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rows.append(json.loads(line))
        return rows


@contextlib.contextmanager
def _running_worker(ctx: _FaultContext, **kwargs: Any) -> Any:
    worker = _FaultWorker(ctx=ctx, **kwargs)
    ctx.workers.append(worker)
    try:
        worker.start()
        yield worker
    finally:
        worker.stop()
        if worker in ctx.workers:
            ctx.workers.remove(worker)


def _scenario_token() -> str:
    return uuid.uuid4().hex[:8]


def scenario_duplicate_messages(ctx: _FaultContext) -> None:
    token = _scenario_token()
    agent = f"neotask-agent-dup-{token}"
    tenant = f"tenant-fault-dup-{token}"
    with contextlib.ExitStack() as stack:
        worker = _FaultWorker(
            ctx=ctx,
            scenario="duplicate",
            token=token,
            index=0,
            agent_id=agent,
            handler_delay=1.0,
        )
        stack.callback(worker.stop)
        worker.start()
        _wait_heartbeat_ack(ctx.client, ctx.prefix, ctx.environment, {worker.worker_instance_id})

        workflow_id, run_id = _create_run(
            ctx, tenant=tenant, name=f"fault-dup-{token}", agent=agent
        )
        first = _wait_for_assignment(ctx, {worker.worker_instance_id}, timeout=20)
        _duplicate_entry(ctx.client, first["stream"], first["fields"], "dup-assign")

        view = _wait_run_succeeded(ctx, tenant, workflow_id, run_id, timeout=30)
        node = _node_view(view)
        if node["state"] != "SUCCEEDED" or node["attempt"] != 1:
            raise RuntimeError(f"duplicate assignment changed node state: {node}")
        if len(worker.records()) != 1:
            raise RuntimeError(
                f"duplicate assignment executed handler {len(worker.records())} times, want 1"
            )

        ack = _wait_for_ack(ctx, first["assignment_id"], worker.worker_instance_id, timeout=10)
        result = _wait_for_result_message(ctx, first["execution_id"], timeout=10)
        _duplicate_entry(ctx.client, ack["stream"], ack["fields"], "dup-ack")
        _duplicate_entry(ctx.client, result["stream"], result["fields"], "dup-result")
        time.sleep(2.0)

        after = _get_run(ctx, tenant, workflow_id, run_id)
        node_after = _node_view(after)
        if after["run"]["state"] != "SUCCEEDED" or node_after["attempt"] != 1:
            raise RuntimeError(f"duplicate ACK/result changed state: {after}")
        if len(worker.records()) != 1:
            raise RuntimeError(
                f"duplicate ACK/result re-executed handler: {len(worker.records())} records"
            )


def scenario_lost_assignment(ctx: _FaultContext) -> None:
    token = _scenario_token()
    agent = f"neotask-agent-lost-{token}"
    tenant = f"tenant-fault-lost-{token}"
    with contextlib.ExitStack() as stack:
        worker = _FaultWorker(
            ctx=ctx,
            scenario="lost",
            token=token,
            index=0,
            agent_id=agent,
            handler_delay=0.2,
            inbound_start_delay=8.0,
        )
        stack.callback(worker.stop)
        worker.start()
        _wait_heartbeat_ack(ctx.client, ctx.prefix, ctx.environment, {worker.worker_instance_id})

        workflow_id, run_id = _create_run(
            ctx, tenant=tenant, name=f"fault-lost-{token}", agent=agent
        )
        first = _wait_for_assignment(ctx, {worker.worker_instance_id}, timeout=20)
        deleted = ctx.client.xdel(first["stream"], first["stream_id"])
        if deleted != 1:
            raise RuntimeError(
                f"failed to delete first assignment {first['assignment_id']} from Redis stream"
            )

        second = _wait_for_assignment(
            ctx,
            {worker.worker_instance_id},
            exclude_assignment_ids={first["assignment_id"]},
            timeout=110,
        )
        if second["fencing_token"] == first["fencing_token"]:
            raise RuntimeError("requeued assignment reused the previous fencing token")

        view = _wait_run_succeeded(ctx, tenant, workflow_id, run_id, timeout=30)
        node = _node_view(view)
        if node["state"] != "SUCCEEDED" or node["attempt"] != 2:
            raise RuntimeError(f"lost assignment recovery state unexpected: {node}")
        records = worker.records()
        if len(records) != 1:
            raise RuntimeError(f"lost assignment executed {len(records)} times, want 1")
        if records[0].get("assignment_id") != second["assignment_id"]:
            raise RuntimeError(
                f"worker executed assignment {records[0].get('assignment_id')}, "
                f"want recovered {second['assignment_id']}"
            )


def scenario_worker_crash_stale_fencing(ctx: _FaultContext) -> None:
    token = _scenario_token()
    agent = f"neotask-agent-crash-{token}"
    tenant = f"tenant-fault-crash-{token}"
    with contextlib.ExitStack() as stack:
        workers: list[_FaultWorker] = []
        for index in range(2):
            worker = _FaultWorker(
                ctx=ctx,
                scenario="crash",
                token=token,
                index=index,
                agent_id=agent,
                handler_delay=10.0,
            )
            stack.callback(worker.stop)
            worker.start()
            workers.append(worker)
        worker_by_id = {worker.worker_instance_id: worker for worker in workers}
        _wait_heartbeat_ack(
            ctx.client, ctx.prefix, ctx.environment, set(worker_by_id), timeout=20
        )

        workflow_id, run_id = _create_run(
            ctx, tenant=tenant, name=f"fault-crash-{token}", agent=agent
        )
        first = _wait_for_assignment(ctx, set(worker_by_id), timeout=20)
        victim = worker_by_id[first["worker_instance_id"]]
        survivor = next(worker for worker in workers if worker is not victim)
        _wait_for_ack(ctx, first["assignment_id"], victim.worker_instance_id, timeout=10)
        victim.kill()

        second = _wait_for_assignment(
            ctx,
            set(worker_by_id),
            exclude_assignment_ids={first["assignment_id"]},
            timeout=75,
        )
        if second["worker_instance_id"] == victim.worker_instance_id:
            raise RuntimeError("crashed worker received the recovered assignment")
        if second["worker_instance_id"] != survivor.worker_instance_id:
            raise RuntimeError(
                f"recovered assignment went to {second['worker_instance_id']}, "
                f"want {survivor.worker_instance_id}"
            )

        stale_result = {
            "execution_id": first["execution_id"],
            "task_id": first["task_id"],
            "result_status": "SUCCEEDED",
            "result_data": {"stale_fencing_token": first["fencing_token"]},
            "reported_at": _iso_now(),
            "finished_at": _iso_now(),
        }
        _publish_envelope(
            ctx.client,
            _stream_key(ctx, "in:execution.result"),
            message_id=f"stale-result-{uuid.uuid4().hex}",
            message_type="execution.succeeded",
            subject=first["execution_id"],
            payload=stale_result,
        )
        time.sleep(1.0)
        mid = _get_run(ctx, tenant, workflow_id, run_id)
        mid_node = _node_view(mid)
        if mid["run"]["state"] != "RUNNING" or mid_node["state"] != "RUNNING":
            raise RuntimeError(f"stale fencing result was applied: {mid}")
        if mid_node["attempt"] != 2:
            raise RuntimeError(f"recovered node attempt = {mid_node['attempt']}, want 2")

        view = _wait_run_succeeded(ctx, tenant, workflow_id, run_id, timeout=35)
        node = _node_view(view)
        if node["attempt"] != 2:
            raise RuntimeError(f"final node attempt = {node['attempt']}, want 2")
        victim_records = victim.records()
        survivor_records = survivor.records()
        if victim_records:
            raise RuntimeError(f"crashed worker recorded completed task: {victim_records}")
        if len(survivor_records) != 1:
            raise RuntimeError(f"survivor completed {len(survivor_records)} tasks, want 1")
        if survivor_records[0].get("assignment_id") != second["assignment_id"]:
            raise RuntimeError(
                f"survivor executed assignment {survivor_records[0].get('assignment_id')}, "
                f"want {second['assignment_id']}"
            )


def scenario_control_plane_restart(ctx: _FaultContext) -> None:
    token = _scenario_token()
    agent = f"neotask-agent-restart-{token}"
    tenant = f"tenant-fault-restart-{token}"
    with _running_worker(
        ctx,
        scenario="restart",
        token=token,
        index=0,
        agent_id=agent,
        handler_delay=5.0,
    ) as worker:
        _wait_heartbeat_ack(ctx.client, ctx.prefix, ctx.environment, {worker.worker_instance_id})
        workflow_id, run_id = _create_run(
            ctx, tenant=tenant, name=f"fault-restart-{token}", agent=agent
        )
        first = _wait_for_assignment(ctx, {worker.worker_instance_id}, timeout=20)
        _wait_for_ack(ctx, first["assignment_id"], worker.worker_instance_id, timeout=10)
        before = _get_run(ctx, tenant, workflow_id, run_id)
        if before["run"]["state"] in TERMINAL_RUN_STATES:
            raise RuntimeError(f"run finished before control-plane restart: {before}")

        ctx.server.restart()
        view = _wait_run_succeeded(ctx, tenant, workflow_id, run_id, timeout=40)
        node = _node_view(view)
        if node["attempt"] != 1:
            raise RuntimeError(f"control-plane restart changed attempt: {node}")
        records = worker.records()
        if len(records) != 1 or records[0].get("assignment_id") != first["assignment_id"]:
            raise RuntimeError(f"control-plane restart lost worker result: {records}")


def _discover_redis_container(ctx: _FaultContext) -> str:
    if ctx.redis_container:
        return ctx.redis_container
    port = urllib.parse.urlparse(ctx.redis_url).port or 6379
    result = subprocess.run(
        ["docker", "ps", "--format", "{{.ID}}\t{{.Ports}}"],
        capture_output=True,
        text=True,
        timeout=15,
    )
    if result.returncode != 0:
        raise RuntimeError(f"docker ps failed: {result.stderr}")
    for line in result.stdout.splitlines():
        container_id, _, ports = line.partition("\t")
        if f":{port}->" in ports:
            return container_id
    raise RuntimeError(
        f"could not find Redis container publishing port {port}; "
        "set NEOFLOW_E2E_REDIS_CONTAINER"
    )


def _restart_redis(ctx: _FaultContext) -> None:
    container = _discover_redis_container(ctx)
    result = subprocess.run(
        ["docker", "restart", container],
        capture_output=True,
        text=True,
        timeout=60,
    )
    if result.returncode != 0:
        raise RuntimeError(f"docker restart {container} failed: {result.stderr}")
    if not e2e._wait_until(lambda: _redis_ping(ctx.client), timeout=20, interval=0.2):
        raise RuntimeError(f"Redis did not become reachable after restarting {container}")


def _redis_ping(client: Any) -> bool:
    try:
        return bool(client.ping())
    except Exception:
        return False


def scenario_redis_restart(ctx: _FaultContext) -> None:
    token = _scenario_token()
    agent = f"neotask-agent-redis-{token}"
    tenant = f"tenant-fault-redis-{token}"
    with _running_worker(
        ctx,
        scenario="redis",
        token=token,
        index=0,
        agent_id=agent,
        handler_delay=6.0,
    ) as worker:
        _wait_heartbeat_ack(ctx.client, ctx.prefix, ctx.environment, {worker.worker_instance_id})
        workflow_id, run_id = _create_run(
            ctx, tenant=tenant, name=f"fault-redis-{token}", agent=agent
        )
        first = _wait_for_assignment(ctx, {worker.worker_instance_id}, timeout=20)
        _wait_for_ack(ctx, first["assignment_id"], worker.worker_instance_id, timeout=10)
        _restart_redis(ctx)
        view = _wait_run_succeeded(ctx, tenant, workflow_id, run_id, timeout=45)
        node = _node_view(view)
        if node["attempt"] != 1:
            raise RuntimeError(f"Redis restart changed attempt: {node}")
        records = worker.records()
        if len(records) != 1 or records[0].get("assignment_id") != first["assignment_id"]:
            raise RuntimeError(f"Redis restart lost worker result: {records}")


def scenario_version_mismatch(ctx: _FaultContext) -> None:
    token = _scenario_token()
    agent = f"neotask-agent-version-{token}"
    tenant = f"tenant-fault-version-{token}"
    with contextlib.ExitStack() as stack:
        incompatible = _FaultWorker(
            ctx=ctx,
            scenario="version",
            token=token,
            index=0,
            agent_id=agent,
            handler_delay=0.2,
            contract_version="0.3.0",
        )
        stack.callback(incompatible.stop)
        incompatible.start()
        dlq = _wait_for_dlq(
            ctx,
            lambda fields, payload: (
                fields.get("message_type") == "runtime.register"
                and payload.get("worker_instance_id") == incompatible.worker_instance_id
                and "contract_version" in str(fields.get("failure_reason") or "")
            ),
            timeout=20,
        )
        reason = str(dlq["fields"].get("failure_reason") or "")
        if "0.3.0" not in reason:
            raise RuntimeError(f"DLQ failure reason does not mention contract version: {reason}")

        workflow_id, run_id = _create_run(
            ctx, tenant=tenant, name=f"fault-version-{token}", agent=agent
        )
        time.sleep(3.0)
        before = _get_run(ctx, tenant, workflow_id, run_id)
        node_before = _node_view(before)
        if node_before["state"] != "READY" or node_before["attempt"] != 0:
            raise RuntimeError(f"incompatible worker advanced the node: {before}")
        if _find_assignments(ctx, {incompatible.worker_instance_id}):
            raise RuntimeError("incompatible worker received an assignment")
        if incompatible.records():
            raise RuntimeError(f"incompatible worker executed tasks: {incompatible.records()}")

        incompatible.stop()
        compatible = _FaultWorker(
            ctx=ctx,
            scenario="version",
            token=token,
            index=1,
            agent_id=agent,
            handler_delay=0.2,
        )
        stack.callback(compatible.stop)
        compatible.start()
        _wait_heartbeat_ack(ctx.client, ctx.prefix, ctx.environment, {compatible.worker_instance_id})
        view = _wait_run_succeeded(ctx, tenant, workflow_id, run_id, timeout=40)
        node = _node_view(view)
        if node["attempt"] != 1:
            raise RuntimeError(f"compatible worker attempt = {node['attempt']}, want 1")
        records = compatible.records()
        if len(records) != 1 or records[0].get("worker_instance_id") != compatible.worker_instance_id:
            raise RuntimeError(f"compatible worker result unexpected: {records}")


def _validate_all_messages(ctx: _FaultContext, stage: str) -> dict[str, int]:
    validators = e2e._load_schema_validators(ctx.contracts_dir)
    counts: dict[str, int] = {}
    failures: list[str] = []
    pattern = f"{ctx.prefix}:{ctx.environment}:*"
    for key in sorted(ctx.client.scan_iter(pattern)):
        if isinstance(key, bytes):
            key = key.decode()
        topic = key[len(ctx.prefix) + len(ctx.environment) + 2 :]
        if not topic.startswith(e2e.CROSS_PLANE_TOPIC_PREFIXES):
            continue
        for entry_id, fields in _entries(ctx.client, key):
            message_type = fields.get("message_type") or ""
            if message_type not in e2e.MESSAGE_SCHEMAS:
                failures.append(f"{topic} {entry_id}: unknown message_type {message_type!r}")
                continue
            try:
                payload = json.loads(fields.get("payload") or "{}")
            except json.JSONDecodeError as exc:
                failures.append(f"{topic} {entry_id} {message_type}: invalid payload JSON: {exc}")
                continue
            errors = sorted(validators[message_type].iter_errors(payload), key=lambda item: list(item.path))
            if errors:
                first = errors[0]
                location = ".".join(str(part) for part in first.path) or "<root>"
                failures.append(
                    f"{topic} {entry_id} {message_type} violates schema at {location}: {first.message}"
                )
                continue
            counts[message_type] = counts.get(message_type, 0) + 1
    if failures:
        raise RuntimeError(
            f"Shared Contracts schema validation failed after {stage}:\n" + "\n".join(failures[:20])
        )
    return counts


SCENARIOS: dict[str, Callable[[_FaultContext], None]] = {
    "duplicate": scenario_duplicate_messages,
    "lost": scenario_lost_assignment,
    "crash": scenario_worker_crash_stale_fencing,
    "control-restart": scenario_control_plane_restart,
    "redis-restart": scenario_redis_restart,
    "version-mismatch": scenario_version_mismatch,
}


def _cleanup_redis_prefix(client: Any, prefix: str, environment: str) -> None:
    keys = [key for key in client.scan_iter(f"{prefix}:{environment}:*")]
    if keys:
        client.delete(*keys)


def run_matrix(selected: list[str], log_dir_arg: str | None) -> int:
    import redis

    repo_root = SCRIPT_DIR.parent
    base_url_host = "127.0.0.1"
    port = int(os.environ.get("NEOFLOW_FAULT_PORT") or _free_port())
    base_url = f"http://{base_url_host}:{port}"
    redis_url = _required_env("NEOFLOW_REDIS_URL", "NEOFLOW_E2E_REDIS_URL")
    dsn = _required_env("NEOFLOW_DB_DSN", "NEOFLOW_E2E_DB_DSN")
    contracts_dir = Path(
        _required_env("NEOFLOW_CONTRACTS_DIR")
        if os.environ.get("NEOFLOW_CONTRACTS_DIR")
        else repo_root.parent / "helpenx-community-contracts" / "schemas"
    )
    if not contracts_dir.is_dir():
        raise RuntimeError(f"Shared Contracts schemas not found: {contracts_dir}")
    default_binary = repo_root / "bin" / ("neoflow.exe" if os.name == "nt" else "neoflow")
    binary = Path(os.environ.get("NEOFLOW_BIN") or default_binary)
    if not binary.is_file():
        raise RuntimeError(f"NeoFlow binary not found: {binary}")

    base_prefix = os.environ.get("NEOFLOW_REDIS_PREFIX") or "neoflow"
    environment = os.environ.get("NEOFLOW_ENV") or "development"
    prefix = f"{base_prefix}-fault-{uuid.uuid4().hex[:8]}"

    temp_context: tempfile.TemporaryDirectory[str] | None = None
    if log_dir_arg:
        log_dir = Path(log_dir_arg)
        log_dir.mkdir(parents=True, exist_ok=True)
    else:
        temp_context = tempfile.TemporaryDirectory(prefix="neoflow-fault-matrix-")
        log_dir = Path(temp_context.name)

    server_env = dict(os.environ)
    server_env.update(
        {
            "NEOFLOW_CONTRACTS_DIR": str(contracts_dir),
            "NEOFLOW_CONTRACTS_PROFILE": os.environ.get("NEOFLOW_CONTRACTS_PROFILE") or "neoflow",
            "NEOFLOW_ENV": environment,
            "NEOFLOW_HTTP_ADDR": f"{base_url_host}:{port}",
            "NEOFLOW_DB_DSN": dsn,
            "NEOFLOW_REDIS_URL": redis_url,
            "NEOFLOW_REDIS_PREFIX": prefix,
            "NEOFLOW_LOG_LEVEL": os.environ.get("NEOFLOW_LOG_LEVEL") or "info",
        }
    )
    server = _NeoFlowServer(
        binary=binary,
        repo_root=repo_root,
        env=server_env,
        base_url=base_url,
        log_path=log_dir / "neoflow-server.log",
    )
    client = redis.Redis.from_url(redis_url, decode_responses=True)
    if not e2e._wait_until(lambda: _redis_ping(client), timeout=15, interval=0.2):
        raise RuntimeError(f"Redis not reachable at {redis_url}")

    ctx = _FaultContext(
        base_url=base_url,
        redis_url=redis_url,
        contracts_dir=contracts_dir,
        prefix=prefix,
        environment=environment,
        log_dir=log_dir,
        repo_root=repo_root,
        server=server,
        client=client,
        redis_container=os.environ.get("NEOFLOW_E2E_REDIS_CONTAINER") or "",
    )
    try:
        server.migrate()
        server.start()
        for name in selected:
            scenario = SCENARIOS[name]
            started = time.monotonic()
            print(f"[fault-matrix] --- scenario {name} ---")
            scenario(ctx)
            counts = _validate_all_messages(ctx, name)
            elapsed = time.monotonic() - started
            print(
                f"[fault-matrix] PASS {name} ({elapsed:.1f}s); "
                f"validated message types={dict(sorted(counts.items()))}"
            )
        print(f"[fault-matrix] PASS all scenarios: {', '.join(selected)}")
        return 0
    except Exception:
        print("--- NeoFlow server log tail ---", file=sys.stderr)
        print(server.tail_log(), file=sys.stderr)
        for worker_log in sorted(log_dir.glob("worker-fault-*.log")):
            content = worker_log.read_text(encoding="utf-8", errors="replace").splitlines()
            if not content:
                continue
            print(f"--- {worker_log.name} tail ---", file=sys.stderr)
            print("\n".join(content[-80:]), file=sys.stderr)
        raise
    finally:
        for worker in list(ctx.workers):
            worker.stop()
        server.stop()
        with contextlib.suppress(Exception):
            _cleanup_redis_prefix(client, prefix, environment)
        client.close()
        if temp_context is not None:
            temp_context.cleanup()
        else:
            print(f"[fault-matrix] logs written to {log_dir}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="NeoFlow cross-plane fault matrix (NF-251)")
    parser.add_argument("--log-dir", default=os.environ.get("NEOFLOW_FAULT_LOG_DIR") or None)
    parser.add_argument(
        "--scenarios",
        default=os.environ.get("NEOFLOW_FAULT_SCENARIOS") or "",
        help="comma-separated subset of scenarios to run",
    )
    args = parser.parse_args(argv)
    selected = [item.strip() for item in args.scenarios.split(",") if item.strip()]
    if not selected:
        selected = list(SCENARIOS)
    unknown = [item for item in selected if item not in SCENARIOS]
    if unknown:
        parser.error(f"unknown scenarios: {', '.join(unknown)}; choose from {', '.join(SCENARIOS)}")
    return run_matrix(selected, args.log_dir)


if __name__ == "__main__":
    raise SystemExit(main())
