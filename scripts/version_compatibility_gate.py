#!/usr/bin/env python3
"""NeoFlow x NeoTask version compatibility gate (NF-252).

Pre-release gate that verifies:
- The machine-readable compatibility matrix and contract profile agree.
- Pinned workflow inputs (contracts version and NeoTask 1.x reference) agree.
- NeoTask 1.x stays standalone-compatible without a flow adapter.
- NeoTask 2.x exposes the matching flow contract and validates against the
  Shared Contracts JSON Schemas.
- Rolling back to standalone 1.x semantics (no FlowIntegration attach) keeps
  core task execution working without importing neotask.flow or creating
  flow storage tables.
- Migration and rollback documentation is present in both repositories.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

PROBE_MARKER = "COMPAT_PROBE="
SEMVER_PATTERN = re.compile(r"^\d+\.\d+\.\d+$")


def _required(value: str, name: str) -> str:
    if not value:
        raise RuntimeError(f"missing required value: {name}")
    return value


def _load_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise RuntimeError(f"file not found: {path}")
    document = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise RuntimeError(f"expected a JSON object in {path}")
    return document


def _workflow_env_value(workflow_text: str, name: str) -> str:
    match = re.search(rf'^\s*{re.escape(name)}:\s*"([^"]+)"', workflow_text, re.MULTILINE)
    if match is None:
        raise RuntimeError(f"workflow env {name} is not defined")
    return match.group(1)


def _run_probe(
    *,
    source_dir: Path,
    code: str,
    extra_env: dict[str, str] | None = None,
) -> dict[str, Any]:
    src = source_dir / "src"
    if not src.is_dir():
        raise RuntimeError(f"NeoTask src directory not found: {src}")
    env = dict(os.environ)
    env["PYTHONPATH"] = str(src)
    env["PYTHONNOUSERSITE"] = "1"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    if extra_env:
        env.update(extra_env)
    with tempfile.TemporaryDirectory(prefix="neoflow-compat-") as cwd:
        completed = subprocess.run(
            [sys.executable, "-c", code],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
    output = completed.stdout + "\n" + completed.stderr
    if completed.returncode != 0:
        raise RuntimeError(
            f"probe failed for {source_dir} (exit {completed.returncode}):\n{output.strip()}"
        )
    marker_lines = [line for line in output.splitlines() if line.strip().startswith(PROBE_MARKER)]
    if not marker_lines:
        raise RuntimeError(f"probe for {source_dir} produced no marker:\n{output.strip()}")
    payload = json.loads(marker_lines[-1].strip()[len(PROBE_MARKER) :])
    if not isinstance(payload, dict):
        raise RuntimeError(f"probe payload for {source_dir} is not an object")
    return payload


def _is_under(path: str, root: Path) -> bool:
    try:
        Path(path).resolve().relative_to(root.resolve())
        return True
    except ValueError:
        return False


NEOTASK_1X_PROBE = r"""
import asyncio
import importlib.util
import json
from pathlib import Path

import neotask
from neotask import HelpenXContractAdapter, TaskPool, TaskPoolConfig


async def handler(data):
    return {"value": data["value"] * 2}


async def run_core():
    async with TaskPool(
        executor=handler,
        config=TaskPoolConfig(storage_type="memory", worker_concurrency=1),
    ) as pool:
        task_id = await pool.submit_async({"value": 21})
        return await pool.wait_all_async([task_id], timeout=10)


results = asyncio.run(run_core())
core_ok = (
    len(results) == 1
    and results[0].get("status") == "success"
    and (results[0].get("result") or {}).get("value") == 42
)
payload = {
    "version": neotask.__version__,
    "module_path": str(Path(neotask.__file__).resolve()),
    "flow_spec_found": importlib.util.find_spec("neotask.flow") is not None,
    "adapter_available": HelpenXContractAdapter is not None,
    "core_smoke_ok": core_ok,
}
print("COMPAT_PROBE=" + json.dumps(payload, sort_keys=True))
"""

NEOTASK_2X_PROBE = r"""
import asyncio
import json
import os
import sqlite3
import sys
from pathlib import Path

import neotask
from neotask import TaskPool, TaskPoolConfig

sqlite_path = os.environ["COMPAT_SQLITE_PATH"]


async def handler(data):
    return {"value": data["value"] * 2}


async def run_core():
    async with TaskPool(
        executor=handler,
        config=TaskPoolConfig(
            storage_type="sqlite",
            sqlite_path=sqlite_path,
            worker_concurrency=1,
        ),
    ) as pool:
        task_id = await pool.submit_async({"value": 21})
        return await pool.wait_all_async([task_id], timeout=10)


results = asyncio.run(run_core())
core_ok = (
    len(results) == 1
    and results[0].get("status") == "success"
    and (results[0].get("result") or {}).get("value") == 42
)
flow_imported_without_attach = "neotask.flow" in sys.modules

conn = sqlite3.connect(sqlite_path)
try:
    tables = [
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()
    ]
finally:
    conn.close()
flow_tables = sorted(name for name in tables if name.startswith("flow_"))

from neotask.flow import protocol
from neotask.flow.adapters import (
    NeoFlowAdapter,
    NeoFlowAdapterConfig,
    WebhookEventSink,
    WebhookInstanceRegistry,
)

advertisement = protocol.build_capability_advertisement(
    worker_id="worker-compat",
    worker_instance_id="worker-instance-compat",
    agent_id="agent-compat",
    agent_version="1.0.0",
    capability_types=["noop"],
    reported_at="2026-12-25T00:00:00Z",
)
registration = protocol.build_runtime_registration(
    registration_id="registration-compat",
    neotask_instance_id="neotask-compat",
    worker_id="worker-compat",
    worker_instance_id="worker-instance-compat",
    runtime_version="2.0.0",
    advertisements=[advertisement],
    registered_at="2026-12-25T00:00:00Z",
    contract_version=protocol.CONTRACT_VERSION,
)
heartbeat = protocol.build_worker_heartbeat(
    heartbeat_id="heartbeat-compat",
    worker_id="worker-compat",
    worker_instance_id="worker-instance-compat",
    sequence=1,
    sent_at="2026-12-25T00:00:00Z",
    worker_version="2.0.0",
)
payload = {
    "version": neotask.__version__,
    "module_path": str(Path(neotask.__file__).resolve()),
    "flow_contract_version": protocol.CONTRACT_VERSION,
    "core_smoke_ok": core_ok,
    "flow_imported_without_attach": flow_imported_without_attach,
    "flow_tables_without_attach": flow_tables,
    "adapters_available": all(
        item is not None
        for item in (
            NeoFlowAdapter,
            NeoFlowAdapterConfig,
            WebhookEventSink,
            WebhookInstanceRegistry,
        )
    ),
    "registration": registration,
    "heartbeat": heartbeat,
}
print("COMPAT_PROBE=" + json.dumps(payload, sort_keys=True))
"""


def _load_schema_validators(contracts_dir: Path, relative_paths: list[str]) -> dict[str, Any]:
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
    for relative in relative_paths:
        document = json.loads((contracts_dir / relative).read_text(encoding="utf-8"))
        validators[relative] = Draft202012Validator(document, registry=registry)
    return validators


def _validate_matrix(matrix: dict[str, Any]) -> tuple[str, str]:
    if matrix.get("schema_version") != 1:
        raise RuntimeError("compatibility matrix schema_version must be 1")
    contracts_version = _required(str(matrix.get("contracts_version") or ""), "matrix contracts_version")
    if not SEMVER_PATTERN.match(contracts_version):
        raise RuntimeError(f"matrix contracts_version is not semver: {contracts_version!r}")
    neotask_1x_version = _required(
        str(matrix.get("neotask_1x_version") or ""), "matrix neotask_1x_version"
    )
    if not SEMVER_PATTERN.match(neotask_1x_version):
        raise RuntimeError(f"matrix neotask_1x_version is not semver: {neotask_1x_version!r}")
    entries = matrix.get("entries")
    if not isinstance(entries, list) or not entries:
        raise RuntimeError("compatibility matrix entries must be a non-empty list")
    by_id = {entry.get("id"): entry for entry in entries if isinstance(entry, dict)}
    supported = by_id.get("neoflow-0.3-neotask-2.0")
    unsupported = by_id.get("neoflow-0.3-neotask-1.x")
    if not supported or supported.get("execution_plane") != "SUPPORTED":
        raise RuntimeError("matrix must mark NeoFlow 0.3.x x NeoTask 2.0.x as SUPPORTED")
    if supported.get("shared_contracts") != contracts_version:
        raise RuntimeError("matrix NeoTask 2.0.x entry must match matrix contracts_version")
    if not unsupported or unsupported.get("execution_plane") != "NOT_SUPPORTED":
        raise RuntimeError("matrix must mark NeoTask 1.x as NOT_SUPPORTED for the execution plane")
    if unsupported.get("standalone") != "SUPPORTED":
        raise RuntimeError("matrix must keep NeoTask 1.x standalone usage SUPPORTED")
    return contracts_version, neotask_1x_version


def run_gate(args: argparse.Namespace) -> list[str]:
    neoflow_dir = Path(args.neoflow_dir).resolve()
    contracts_dir = Path(_required(args.contracts_dir, "--contracts-dir")).resolve()
    neotask_1x_dir = Path(_required(args.neotask_1x_dir, "--neotask-1x-dir")).resolve()
    neotask_2x_dir = Path(_required(args.neotask_2x_dir, "--neotask-2x-dir")).resolve()
    matrix_path = Path(args.matrix or (neoflow_dir / "scripts" / "compatibility_matrix.json")).resolve()
    workflow_path = Path(args.workflow or (neoflow_dir / ".github" / "workflows" / "cross-repo-ci.yml")).resolve()

    if not contracts_dir.is_dir():
        raise RuntimeError(f"Shared Contracts schemas directory not found: {contracts_dir}")
    matrix = _load_json(matrix_path)
    contracts_version, neotask_1x_version = _validate_matrix(matrix)
    profile_name = _required(
        str(matrix.get("neoflow_contract_profile") or ""), "matrix neoflow_contract_profile"
    )

    profile_path = contracts_dir.parent / "profiles" / f"{profile_name}.profile.json"
    profile = _load_json(profile_path)
    if profile.get("contract_version") != contracts_version:
        raise RuntimeError(
            f"contracts profile {profile_name} version {profile.get('contract_version')!r} "
            f"does not match matrix {contracts_version!r}"
        )

    workflow_text = workflow_path.read_text(encoding="utf-8")
    pinned_contracts = _workflow_env_value(workflow_text, "CONTRACTS_VERSION")
    if pinned_contracts != contracts_version:
        raise RuntimeError(
            f"workflow CONTRACTS_VERSION {pinned_contracts!r} does not match matrix {contracts_version!r}"
        )
    pinned_1x_ref = _workflow_env_value(workflow_text, "NEOTASK_1X_REF")
    if pinned_1x_ref != f"v{neotask_1x_version}":
        raise RuntimeError(
            f"workflow NEOTASK_1X_REF {pinned_1x_ref!r} does not match matrix v{neotask_1x_version}"
        )
    if "compatibility-gate:" not in workflow_text:
        raise RuntimeError("workflow does not define the compatibility-gate job")

    docs = matrix.get("docs") if isinstance(matrix.get("docs"), dict) else {}
    matrix_doc = neoflow_dir / _required(str(docs.get("matrix") or ""), "matrix docs.matrix")
    matrix_doc_text = matrix_doc.read_text(encoding="utf-8") if matrix_doc.is_file() else ""
    if not matrix_doc_text:
        raise RuntimeError(f"compatibility matrix document not found: {matrix_doc}")
    for keyword in ("迁移", "回退"):
        if keyword not in matrix_doc_text:
            raise RuntimeError(f"compatibility matrix document lacks {keyword!r} guidance")
    upgrade_doc = neotask_2x_dir / _required(
        str(docs.get("neotask_upgrade_guide") or ""), "matrix docs.neotask_upgrade_guide"
    )
    upgrade_text = upgrade_doc.read_text(encoding="utf-8") if upgrade_doc.is_file() else ""
    if not upgrade_text:
        raise RuntimeError(f"NeoTask upgrade guide not found: {upgrade_doc}")
    for keyword in ("升级", "回退"):
        if keyword not in upgrade_text:
            raise RuntimeError(f"NeoTask upgrade guide lacks {keyword!r} guidance")

    report: list[str] = []
    report.append(
        f"matrix contracts={contracts_version} neotask_1x={neotask_1x_version} "
        f"supported=NeoFlow 0.3.x x NeoTask 2.0.x"
    )

    one_x = _run_probe(source_dir=neotask_1x_dir, code=NEOTASK_1X_PROBE)
    if one_x.get("version") != neotask_1x_version:
        raise RuntimeError(
            f"NeoTask 1.x probe version {one_x.get('version')!r} != {neotask_1x_version!r}"
        )
    if not _is_under(str(one_x.get("module_path") or ""), neotask_1x_dir):
        raise RuntimeError(f"NeoTask 1.x probe imported module outside checkout: {one_x.get('module_path')}")
    if one_x.get("flow_spec_found") is not False:
        raise RuntimeError("NeoTask 1.x must not expose neotask.flow")
    if one_x.get("adapter_available") is not True:
        raise RuntimeError("NeoTask 1.x must keep HelpenXContractAdapter available")
    if one_x.get("core_smoke_ok") is not True:
        raise RuntimeError("NeoTask 1.x core TaskPool smoke test failed")
    report.append(
        "NeoTask 1.x standalone PASS: core TaskPool works, adapter available, no flow adapter"
    )

    with tempfile.TemporaryDirectory(prefix="neoflow-compat-db-") as db_dir:
        two_x = _run_probe(
            source_dir=neotask_2x_dir,
            code=NEOTASK_2X_PROBE,
            extra_env={"COMPAT_SQLITE_PATH": str(Path(db_dir) / "tasks.sqlite3")},
        )
    if not _is_under(str(two_x.get("module_path") or ""), neotask_2x_dir):
        raise RuntimeError(f"NeoTask 2.x probe imported module outside checkout: {two_x.get('module_path')}")
    if two_x.get("flow_contract_version") != contracts_version:
        raise RuntimeError(
            f"NeoTask 2.x flow contract_version {two_x.get('flow_contract_version')!r} "
            f"!= {contracts_version!r}"
        )
    if two_x.get("core_smoke_ok") is not True:
        raise RuntimeError("NeoTask 2.x rollback core TaskPool smoke test failed")
    if two_x.get("flow_imported_without_attach") is not False:
        raise RuntimeError("NeoTask 2.x must not import neotask.flow without FlowIntegration.attach")
    if two_x.get("flow_tables_without_attach") != []:
        raise RuntimeError(
            f"NeoTask 2.x created flow tables without attach: {two_x.get('flow_tables_without_attach')}"
        )
    if two_x.get("adapters_available") is not True:
        raise RuntimeError("NeoTask 2.x flow adapters are incomplete")
    report.append(
        f"NeoTask 2.x flow PASS: contract_version={contracts_version}, adapters available"
    )
    report.append("NeoTask 2.x rollback PASS: core SQLite execution works without flow import/tables")

    validators = _load_schema_validators(
        contracts_dir,
        [
            "capability/runtime-registration.schema.json",
            "heartbeat/worker-heartbeat.schema.json",
        ],
    )
    registration = two_x.get("registration")
    heartbeat = two_x.get("heartbeat")
    if not isinstance(registration, dict) or not isinstance(heartbeat, dict):
        raise RuntimeError("NeoTask 2.x probe did not return registration/heartbeat payloads")
    validators["capability/runtime-registration.schema.json"].validate(registration)
    validators["heartbeat/worker-heartbeat.schema.json"].validate(heartbeat)
    if registration.get("contract_version") != contracts_version:
        raise RuntimeError("NeoTask 2.x registration payload contract_version mismatch")
    if heartbeat.get("worker_version") != "2.0.0":
        raise RuntimeError("NeoTask 2.x heartbeat payload is missing worker_version")
    report.append(
        "Shared Contracts Schema PASS: runtime.register + worker-heartbeat "
        f"(contract_version={contracts_version})"
    )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    repo_root = Path(__file__).resolve().parent.parent
    parser.add_argument("--neoflow-dir", default=str(repo_root))
    parser.add_argument("--contracts-dir", default=os.environ.get("NEOFLOW_CONTRACTS_DIR", ""))
    parser.add_argument("--neotask-1x-dir", default=os.environ.get("NEOTASK_1X_DIR", ""))
    parser.add_argument(
        "--neotask-2x-dir", default=os.environ.get("NEOTASK_2X_DIR", str(repo_root.parent / "neotask"))
    )
    parser.add_argument("--matrix", default="")
    parser.add_argument("--workflow", default="")
    args = parser.parse_args(argv)
    try:
        report = run_gate(args)
    except Exception as exc:  # noqa: BLE001 - CLI reports gate failures concisely
        print(f"[compat] FAIL: {exc}", file=sys.stderr)
        return 1
    for line in report:
        print(f"[compat] PASS: {line}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
