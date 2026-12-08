"""Probe public start identity against explicitly supplied native Dapr binaries.

Unlike the SDK loopback recorder, this runs daprd, Placement, Scheduler and a
real workflow worker. It never uses an existing cluster or external state store.
The pinned runtime is known to fail the compatibility assertion (#1071); an
explicit invocation must not interpret that failure as duplicate-safe delivery.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import uuid4

import grpc
import pytest
from dapr.conf import settings
from dapr.ext.workflow import DaprWorkflowContext, WorkflowActivityContext
from dapr.ext.workflow._durabletask.internal import protos

from custos_workflow.runtime import (
    GetRunStateRequest,
    RaiseRunEventRequest,
    RunStatus,
    ScheduleWorkflowRequest,
    WorkflowClient,
    WorkflowRuntime,
)
from custos_workflow.runtime import dapr as transport

pytestmark = pytest.mark.integration


def _ports(count: int) -> list[int]:
    """Reserve distinct loopback ports together, releasing them just before launch."""
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


def _stop(process: subprocess.Popen[bytes]) -> None:
    """Stop only a process created by this fixture, escalating after bounded shutdown."""
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


@pytest.fixture
def native_dapr(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[tuple[str, str, str]]:
    """Own three loopback-only native processes and isolated disposable actor history.

    CUSTOS_DAPR_TEST_BIN must contain daprd, placement and scheduler. The daprd
    version is checked before launch; use all three from the same verified
    release. No download, Docker, deployment or shared daemon is started by
    this fixture. Missing opt-in skips; a configured broken
    prerequisite fails rather than becoming a successful compatibility result.
    """
    configured = os.environ.get("CUSTOS_DAPR_TEST_BIN")
    if not configured:
        pytest.skip("set CUSTOS_DAPR_TEST_BIN to run the real public-start compatibility probe")
    binaries = Path(configured).resolve()
    runtime_version = subprocess.check_output(
        [str(binaries / "daprd"), "--version"], text=True, timeout=10
    ).strip()
    expected = os.environ.get("CUSTOS_DAPR_TEST_VERSION", "1.18.9")
    assert runtime_version == expected, "native runtime differs from the requested exact version"
    (
        placement_port,
        raft_port,
        placement_health,
        scheduler_port,
        scheduler_health,
        etcd_client,
        etcd_peer,
        grpc_port,
        http_port,
        internal_port,
    ) = _ports(10)
    endpoint = f"127.0.0.1:{grpc_port}"
    token = uuid4().hex
    monkeypatch.setattr(settings, "DAPR_GRPC_ENDPOINT", endpoint + "?tls=false")
    monkeypatch.setattr(settings, "DAPR_API_TOKEN", token)
    monkeypatch.setattr(settings, "DAPR_API_TIMEOUT_SECONDS", "5")
    resources = tmp_path / "resources"
    resources.mkdir()
    (resources / "state.yaml").write_text(
        "apiVersion: dapr.io/v1alpha1\nkind: Component\n"
        "metadata:\n  name: identity-state\nspec:\n  type: state.in-memory\n"
        '  version: v1\n  metadata:\n  - name: actorStateStore\n    value: "true"\n'
    )
    commands = [
        [
            str(binaries / "placement"),
            "--listen-address=127.0.0.1",
            f"--port={placement_port}",
            f"--initial-cluster=dapr-placement-0=127.0.0.1:{raft_port}",
            "--healthz-listen-address=127.0.0.1",
            f"--healthz-port={placement_health}",
            "--enable-metrics=false",
            "--log-level=error",
        ],
        [
            str(binaries / "scheduler"),
            "--listen-address=127.0.0.1",
            f"--port={scheduler_port}",
            f"--override-broadcast-host-port=127.0.0.1:{scheduler_port}",
            "--healthz-listen-address=127.0.0.1",
            f"--healthz-port={scheduler_health}",
            "--etcd-client-listen-address=127.0.0.1",
            f"--etcd-client-port={etcd_client}",
            f"--etcd-initial-cluster=dapr-scheduler-server-0=http://127.0.0.1:{etcd_peer}",
            f"--etcd-data-dir={tmp_path / 'scheduler'}",
            "--enable-metrics=false",
            "--log-level=error",
        ],
        [
            str(binaries / "daprd"),
            "--app-id=public-start-identity-probe",
            "--dapr-listen-addresses=127.0.0.1",
            "--dapr-internal-grpc-listen-address=127.0.0.1",
            f"--dapr-grpc-port={grpc_port}",
            f"--dapr-http-port={http_port}",
            f"--dapr-internal-grpc-port={internal_port}",
            f"--placement-host-address=127.0.0.1:{placement_port}",
            f"--scheduler-host-address=127.0.0.1:{scheduler_port}",
            f"--resources-path={resources}",
            "--enable-metrics=false",
            "--log-level=error",
        ],
    ]
    with ExitStack() as stack:
        processes = []
        for command in commands:
            process = subprocess.Popen(
                command,
                cwd=tmp_path,
                env={"PATH": os.defpath, "DAPR_HOST_IP": "127.0.0.1", "DAPR_API_TOKEN": token},
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            processes.append(process)
            stack.callback(_stop, process)
        deadline = time.monotonic() + 30
        request = urllib.request.Request(
            f"http://127.0.0.1:{http_port}/v1.0/healthz/outbound",
            headers={"dapr-api-token": token},
        )
        while True:
            assert all(p.poll() is None for p in processes), "owned native Dapr process exited"
            if time.monotonic() >= deadline:
                raise TimeoutError("owned Dapr outbound readiness timed out")
            try:
                with urllib.request.urlopen(request, timeout=1) as response:
                    if response.status == 204:
                        break
            except urllib.error.URLError:
                pass
            time.sleep(0.1)
        yield endpoint, token, runtime_version


def _execution(endpoint: str, token: str, instance: str) -> tuple[str, int]:
    """Read the real runtime history without exposing IDs, input or metadata in output."""
    with grpc.insecure_channel(endpoint) as channel:
        history = channel.unary_unary(
            "/TaskHubSidecarService/GetInstanceHistory",
            request_serializer=protos.GetInstanceHistoryRequest.SerializeToString,
            response_deserializer=protos.GetInstanceHistoryResponse.FromString,
        )(
            protos.GetInstanceHistoryRequest(instanceId=instance),
            metadata=(("dapr-api-token", token),),
            timeout=5,
        )
    started = [e.executionStarted for e in history.events if e.HasField("executionStarted")]
    assert len(started) == 1, "runtime history must contain exactly one execution-start event"
    return str(started[0].workflowInstance.executionId.value), len(history.events)


async def _wait_state(instance: str, expected: RunStatus) -> None:
    """Wait for a bounded real runtime transition using a fresh production client."""
    client = WorkflowClient()
    try:
        async with asyncio.timeout(20):
            while True:
                state = await client.get_workflow_state(GetRunStateRequest(instance_id=instance))
                if state is not None and state.status is expected:
                    return
                await asyncio.sleep(0.05)
    finally:
        await client.aclose()


@pytest.mark.parametrize("terminal", [False, True], ids=["active", "completed"])
async def test_public_start_preserves_accepted_execution(
    native_dapr: tuple[str, str, str], monkeypatch: pytest.MonkeyPatch, terminal: bool
) -> None:
    """Require same-execution retries, unchanged input and one real activity effect.

    The diagnostic report has only fixed labels, versions, equality flags,
    counts and SHA-256 digests. Native RPC failures are retained by status
    without recording exception text. The assertion deliberately fails on an
    incompatible runtime, even when the SDK sends the correct protobuf field.
    """
    endpoint, token, runtime_version = native_dapr
    instance = str(uuid4())
    accepted_execution = str(uuid4())
    accepted_input = {"synthetic": "accepted"}
    effects = 0
    lock = Lock()
    outgoing: list[tuple[bool, bool]] = []
    intercept = transport._StartExecutionId.intercept_unary_unary

    def capture(self: Any, continuation: Any, details: Any, request: Any) -> Any:
        """Observe the unchanged production interceptor immediately before the real RPC."""

        def record(call_details: Any, wire: Any) -> Any:
            """Retain only equality flags; forward the original request to the actual sidecar."""
            outgoing.append(
                (
                    wire.executionId.value == accepted_execution,
                    json.loads(wire.input.value) == accepted_input,
                )
            )
            return continuation(call_details, wire)

        return intercept(self, record, details, request)

    monkeypatch.setattr(transport._StartExecutionId, "intercept_unary_unary", capture)

    def effect(_ctx: WorkflowActivityContext, payload: Any) -> None:
        """Count actual dispatched activity effects, not workflow replay invocations."""
        nonlocal effects
        assert payload == accepted_input
        with lock:
            effects += 1

    def waiting(ctx: DaprWorkflowContext, payload: Any) -> Any:
        """Dispatch one measurable effect and keep the execution active until released."""
        yield ctx.call_activity(effect, input=payload)
        yield ctx.wait_for_external_event("finish")

    async def schedule() -> str:
        """Schedule the immutable request through a newly constructed production adapter."""
        client = WorkflowClient()
        try:
            return await client.schedule_new_workflow(
                ScheduleWorkflowRequest(
                    workflow="identity_probe",
                    instance_id=instance,
                    input=accepted_input,
                    execution_id=accepted_execution,
                    preserve_existing=True,
                )
            )
        finally:
            await client.aclose()

    worker = WorkflowRuntime()
    worker.register_workflow(waiting, name="identity_probe")
    worker.register_activity(effect)
    try:
        await worker.start()
        assert await worker.wait_for_worker_ready(timeout=15), "native workflow worker not ready"
        assert await schedule() == instance
        await _wait_state(instance, RunStatus.RUNNING)
        async with asyncio.timeout(20):
            while effects != 1:
                await asyncio.sleep(0.05)
        first_execution, first_history_count = await asyncio.to_thread(
            _execution, endpoint, token, instance
        )
        if terminal:
            client = WorkflowClient()
            try:
                await client.raise_workflow_event(
                    RaiseRunEventRequest(instance_id=instance, event_name="finish")
                )
            finally:
                await client.aclose()
            await _wait_state(instance, RunStatus.COMPLETED)

        async def retry() -> str:
            """Retain the native status of each concurrent real scheduling attempt."""
            try:
                assert await schedule() == instance
                return "OK"
            except grpc.RpcError as error:
                return str(error.code().name)

        statuses = await asyncio.gather(retry(), retry())
        final_execution, final_history_count = await asyncio.to_thread(
            _execution, endpoint, token, instance
        )
        if final_execution != first_execution:
            async with asyncio.timeout(20):
                while effects < 2:
                    await asyncio.sleep(0.05)
        report = {
            "operation": "completed-retry" if terminal else "active-retry",
            "runtime": runtime_version,
            "probeSha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "sdk": version("dapr-ext-workflow"),
            "coreSdk": version("dapr"),
            "nativeStatuses": statuses,
            "outgoingExecutionMatches": all(row[0] for row in outgoing),
            "outgoingInputMatches": all(row[1] for row in outgoing),
            "runtimeExecutionMatches": first_execution == accepted_execution,
            "runtimeExecutionRetained": final_execution == first_execution,
            "acceptedExecutionDigest": hashlib.sha256(accepted_execution.encode()).hexdigest(),
            "runtimeExecutionDigest": hashlib.sha256(first_execution.encode()).hexdigest(),
            "finalExecutionDigest": hashlib.sha256(final_execution.encode()).hexdigest(),
            "initialHistoryCount": first_history_count,
            "finalHistoryCount": final_history_count,
            "activityEffects": effects,
        }
        print("DAPR_PUBLIC_START_EVIDENCE " + json.dumps(report, sort_keys=True))
        assert len(outgoing) == 3, "missing outgoing public request observations"
        assert report["outgoingExecutionMatches"] and report["outgoingInputMatches"]
        assert report["runtimeExecutionMatches"], "public runtime replaced accepted execution ID"
        assert all(status == "OK" for status in statuses), "same-execution retry rejected"
        assert report["runtimeExecutionRetained"], "retry replaced retained runtime history"
        assert effects == 1, "same accepted execution ran more than once"
    except grpc.RpcError as error:
        raise AssertionError(f"native public runtime status: {error.code().name}") from None
    finally:
        await worker.shutdown()
