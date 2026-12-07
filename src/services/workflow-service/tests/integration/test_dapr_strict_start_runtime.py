"""Option 1 public-path proof, distinct from the preserved 1.18.9 identity failure.

The owned fixture is the only writer to isolated in-memory actor history. It
never purges that history while retries are possible. This proves runtime
feasibility, not production receipt reconciliation or deployed acceptance.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from importlib.metadata import version
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import uuid4

import grpc
import pytest
from dapr.ext.workflow import DaprWorkflowContext, WorkflowActivityContext
from dapr.ext.workflow._durabletask.internal import protos

from custos_workflow.runs.orchestrator import RunInput
from custos_workflow.runtime import (
    GetRunStateRequest,
    RaiseRunEventRequest,
    RunStatus,
    ScheduleWorkflowRequest,
    WorkflowClient,
    WorkflowRuntime,
)
from custos_workflow.runtime import dapr as transport
from tests.integration.test_dapr_public_start_runtime import (
    _wait_state,
)
from tests.integration.test_dapr_public_start_runtime import (
    native_dapr as native_dapr,
)

pytestmark = pytest.mark.integration


@pytest.fixture
def strict_scope(monkeypatch: pytest.MonkeyPatch) -> None:
    """Attest only this fixture's owned app, homogeneous runtime and retained history."""
    monkeypatch.setenv("CUSTOS_DAPR_TEST_VERSION", "1.19.3")
    monkeypatch.setenv("WF_ACCEPTED_START_SCOPE", "public-start-identity-probe")
    monkeypatch.setenv("WF_ACCEPTED_START_HISTORY_RETAINED", "true")
    monkeypatch.setenv("WF_ACCEPTED_START_WRITERS_CONTROLLED", "true")


@pytest.fixture
def strict_runtime(strict_scope: None, native_dapr: tuple[str, str, str]) -> tuple[str, str, str]:
    """Launch the exact candidate only after establishing the isolated safety scope."""
    return native_dapr


def _digest(payload: Any) -> str:
    """Hash canonical synthetic envelope data without retaining its values in evidence."""
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def _history(endpoint: str, token: str, instance: str) -> tuple[str, int, str]:
    """Read public history; return native identity plus stable event-count/digest evidence."""
    with grpc.insecure_channel(endpoint) as channel:
        read = channel.unary_unary(
            "/TaskHubSidecarService/GetInstanceHistory",
            request_serializer=protos.GetInstanceHistoryRequest.SerializeToString,
            response_deserializer=protos.GetInstanceHistoryResponse.FromString,
        )
        deadline = time.monotonic() + 10
        while True:
            history = read(
                protos.GetInstanceHistoryRequest(instanceId=instance),
                metadata=(("dapr-api-token", token),),
                timeout=5,
            )
            # The activity effect precedes its completion checkpoint. Do not
            # mistake that normal history advance for retry replacement.
            if any(event.HasField("taskCompleted") for event in history.events):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("native activity completion history did not persist")
            time.sleep(0.05)
    starts = [
        event.executionStarted for event in history.events if event.HasField("executionStarted")
    ]
    assert len(starts) == 1, "expected exactly one native execution"
    return (
        str(starts[0].workflowInstance.executionId.value),
        len(history.events),
        hashlib.sha256(history.SerializeToString(deterministic=True)).hexdigest(),
    )


@pytest.mark.parametrize("terminal", [False, True], ids=["active", "completed"])
async def test_strict_public_start_never_replaces_accepted_execution(
    strict_runtime: tuple[str, str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    terminal: bool,
) -> None:
    """Require one real effect and identical native history under concurrent strict retries."""
    endpoint, token, runtime_version = strict_runtime
    instance, logical_id = str(uuid4()), str(uuid4())
    accepted = RunInput(
        "proof",
        "proof-version",
        "{}",
        {"synthetic": "accepted"},
        delivery_protocol=2,
        runtime_execution_id=logical_id,
    ).to_dict()
    snapshot = tmp_path / "accepted.json"
    snapshot.write_text(json.dumps(accepted))
    snapshot_digest = _digest(json.loads(snapshot.read_text()))
    effects = 0
    lock = Lock()
    outgoing: list[bool] = []
    intercept = transport._StartExecutionId.intercept_unary_unary

    def capture(self: Any, continuation: Any, details: Any, request: Any) -> Any:
        """Inspect the actual production request without replacing the public RPC."""

        def record(call_details: Any, wire: Any) -> Any:
            """Record equality only, including the official strict flag on the wire."""
            outgoing.append(
                wire.enforceUniqueInstanceId
                and wire.executionId.value == logical_id
                and _digest(json.loads(wire.input.value)) == snapshot_digest
            )
            return continuation(call_details, wire)

        return intercept(self, record, details, request)

    monkeypatch.setattr(transport._StartExecutionId, "intercept_unary_unary", capture)

    def effect(_ctx: WorkflowActivityContext, payload: Any) -> None:
        """Count actual dispatched activity effects, excluding orchestrator replay."""
        nonlocal effects
        assert _digest(payload) == snapshot_digest
        with lock:
            effects += 1

    def waiting(ctx: DaprWorkflowContext, payload: Any) -> Any:
        """Dispatch one measurable effect and wait for an explicit completion event."""
        yield ctx.call_activity(effect, input=payload)
        yield ctx.wait_for_external_event("finish")

    async def schedule() -> str:
        """Load the persisted envelope and use a fresh, non-mocked production adapter."""
        saved = RunInput.from_dict(json.loads(snapshot.read_text()))
        client = WorkflowClient()
        try:
            return await client.schedule_new_workflow(
                ScheduleWorkflowRequest(
                    workflow="strict_probe",
                    instance_id=instance,
                    input=saved.to_dict(),
                    execution_id=saved.runtime_execution_id,
                    preserve_existing=True,
                )
            )
        finally:
            await client.aclose()

    worker = WorkflowRuntime()
    worker.register_workflow(waiting, name="strict_probe")
    worker.register_activity(effect)
    try:
        await worker.start()
        assert await worker.wait_for_worker_ready(timeout=15), "native worker not ready"
        assert await schedule() == instance
        await _wait_state(instance, RunStatus.RUNNING)
        async with asyncio.timeout(20):
            while effects != 1:
                await asyncio.sleep(0.05)
        if terminal:
            client = WorkflowClient()
            try:
                await client.raise_workflow_event(
                    RaiseRunEventRequest(instance_id=instance, event_name="finish")
                )
            finally:
                await client.aclose()
            await _wait_state(instance, RunStatus.COMPLETED)
        before = await asyncio.to_thread(_history, endpoint, token, instance)

        async def retry() -> str:
            """Retain native status, never unrestricted exception or payload text."""
            try:
                await schedule()
                return "OK"
            except grpc.RpcError as error:
                return str(error.code().name)

        statuses = await asyncio.gather(retry(), retry())
        after = await asyncio.to_thread(_history, endpoint, token, instance)
        client = WorkflowClient()
        try:
            retained = await client.get_workflow_state(GetRunStateRequest(instance))
        finally:
            await client.aclose()
        input_matches = (
            retained is not None
            and retained.name == "strict_probe"
            and retained.serialized_input is not None
            and _digest(json.loads(retained.serialized_input)) == snapshot_digest
        )
        report = {
            "operation": "completed-strict-retry" if terminal else "active-strict-retry",
            "runtime": runtime_version,
            "coreSdk": version("dapr"),
            "runtimeSource": "e2d5bfdff0ae1fc04be0ec72a96a195b6564dc70",
            "runtimeDependency": "durabletask-go@v0.15.1",
            "sdkSource": "1928aa1c0de0d21acf365218f41bf95ea3329698",
            "probeSha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "nativeStatuses": statuses,
            "outgoingMatches": len(outgoing) == 3 and all(outgoing),
            "retainedInputMatches": input_matches,
            "snapshotDigest": snapshot_digest,
            "logicalNativeIdentityEqual": before[0] == logical_id,
            "nativeExecutionRetained": before[0] == after[0],
            "historyRetained": before[2] == after[2],
            "initialHistoryCount": before[1],
            "finalHistoryCount": after[1],
            "activityEffects": effects,
        }
        print("DAPR_STRICT_START_EVIDENCE " + json.dumps(report, sort_keys=True))
        assert all(status == "ALREADY_EXISTS" for status in statuses), (
            "strict retries must refuse creation"
        )
        assert report["outgoingMatches"] and input_matches, "accepted envelope changed"
        assert report["nativeExecutionRetained"], "strict retry replaced native execution"
        assert report["historyRetained"], "strict retry replaced native history"
        assert effects == 1, "accepted workflow executed more than once"
    except grpc.RpcError as error:
        raise AssertionError(f"native public runtime status: {error.code().name}") from None
    finally:
        await worker.shutdown()
