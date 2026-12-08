"""Option 1 public-path proof, distinct from the preserved 1.18.9 identity failure.

The owned fixture is the only writer to isolated in-memory actor history. It
never purges that history while retries are possible. This proves runtime
feasibility and fresh PostgreSQL-provider receipt recovery with a synthetic
workflow worker, not deployed application acceptance.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from contextlib import AsyncExitStack
from datetime import timedelta
from importlib.metadata import version
from pathlib import Path
from threading import Lock
from typing import Any
from uuid import uuid4

import grpc
import pytest
from custos_callctx.execution import ExecutionIdentity
from custos_spl.errors import LeaseBusy
from custos_spl.interfaces.delivery import DeliveryStateProvider
from dapr.ext.workflow import DaprWorkflowContext, WorkflowActivityContext
from dapr.ext.workflow._durabletask.internal import protos

from custos_workflow.bindings.registry import InMemoryActivityTypeRegistry
from custos_workflow.runs.controller import InMemoryLifecycleEventPublisher, RunRef
from custos_workflow.runs.errors import WorkflowRuntimeUnavailableError
from custos_workflow.runs.ids import derive_run_id
from custos_workflow.runs.orchestrator import WORKFLOW_NAME, RunInput
from custos_workflow.runs.store import InProcessRunStore
from custos_workflow.runs.trigger_delivery import TriggerDeliveryController
from custos_workflow.runtime import (
    GetRunStateRequest,
    RaiseRunEventRequest,
    RunStatus,
    ScheduleWorkflowRequest,
    WorkflowClient,
    WorkflowRuntime,
)
from custos_workflow.runtime import dapr as transport
from tests.integration.conftest import ProviderFactory
from tests.integration.test_dapr_public_start_runtime import (
    _wait_state,
)
from tests.integration.test_dapr_public_start_runtime import (
    native_dapr as native_dapr,
)
from tests.integration.test_trigger_delivery import WS
from tests.integration.test_trigger_delivery import version as delivery_version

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


@pytest.mark.parametrize("terminal", [False, True], ids=["active", "completed"])
@pytest.mark.parametrize("execution", [False, True], ids=["trigger", "caller-bound"])
async def test_lost_ack_recovers_with_fresh_providers_and_native_history(
    strict_runtime: tuple[str, str, str],
    metadata_provider_factory: ProviderFactory,
    terminal: bool,
    execution: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recover real acceptance via fresh public clients and independent PostgreSQL pools.

    Only the acknowledged-response loss is injected. Real strict creation,
    retained-input reads, durable snapshot/receipt storage and activity effects
    must converge without replacing native history or recompiling accepted input.
    """
    endpoint, token, runtime_version = strict_runtime
    key = str(uuid4())
    instance = str(derive_run_id(str(WS), key))
    effects = 0
    lock = Lock()
    duplicate_statuses: list[str] = []
    identity = ExecutionIdentity(str(WS), "executor", "stable") if execution else None
    real_schedule = WorkflowClient.schedule_new_workflow

    async def observe(self: WorkflowClient, request: ScheduleWorkflowRequest) -> str:
        """Retain native statuses only, without substituting scheduling or readback."""
        try:
            return await real_schedule(self, request)
        except grpc.RpcError as error:
            duplicate_statuses.append(error.code().name)
            raise

    monkeypatch.setattr(WorkflowClient, "schedule_new_workflow", observe)

    def effect(_ctx: WorkflowActivityContext, _payload: Any) -> None:
        """Count actual activity dispatch rather than orchestrator replay."""
        nonlocal effects
        with lock:
            effects += 1

    def waiting(ctx: DaprWorkflowContext, payload: Any) -> Any:
        """Perform one synthetic effect and retain history until explicitly completed."""
        yield ctx.call_activity(effect, input=payload)
        yield ctx.wait_for_external_event("finish")

    class LostAckClient(WorkflowClient):
        """Discard the initial scheduling response only after actual runtime acceptance."""

        acknowledgement_lost = False

        async def schedule_new_workflow(self, request: ScheduleWorkflowRequest) -> str:
            """Keep durable acceptance pending even when native history has completed."""
            result = await super().schedule_new_workflow(request)
            await _wait_state(result, RunStatus.RUNNING)
            async with asyncio.timeout(20):
                while effects != 1:
                    await asyncio.sleep(0.05)
            if terminal:
                await self.raise_workflow_event(
                    RaiseRunEventRequest(instance_id=result, event_name="finish")
                )
                await _wait_state(result, RunStatus.COMPLETED)
            self.acknowledgement_lost = True
            raise OSError("controlled loss after real accepted scheduling")

    worker = WorkflowRuntime()
    worker.register_workflow(waiting, name=WORKFLOW_NAME)
    worker.register_activity(effect)
    try:
        await worker.start()
        assert await worker.wait_for_worker_ready(timeout=15), "native worker not ready"
        async with AsyncExitStack() as cleanup:
            initial_metadata = await metadata_provider_factory()
            assert isinstance(initial_metadata, DeliveryStateProvider)
            lossy = LostAckClient()
            cleanup.push_async_callback(lossy.aclose)
            publisher = InMemoryLifecycleEventPublisher()
            initial = TriggerDeliveryController(
                initial_metadata,
                InProcessRunStore(initial_metadata),
                lossy,
                InMemoryActivityTypeRegistry({}),
                publisher,
            )
            until = await initial_metadata.delivery_now() + timedelta(days=30)
            with pytest.raises(WorkflowRuntimeUnavailableError) as lost:
                await initial.start(
                    str(WS),
                    delivery_version(),
                    {"order": 1},
                    key,
                    until,
                    execution_identity=identity,
                )
            assert lossy.acknowledgement_lost, "did not reach injected acknowledgement loss"
            assert type(lost.value.__cause__) is OSError, "unexpected scheduling failure"
            expected_status = RunStatus.COMPLETED if terminal else RunStatus.RUNNING
            accepted_state = await lossy.get_workflow_state(GetRunStateRequest(instance))
            assert accepted_state is not None and accepted_state.status is expected_status
            saved = await initial_metadata.get_workflow_start(WS, instance)
            pending = await initial_metadata.get_delivery(WS, "workflow-start", instance)
            assert saved is not None and pending is not None and not pending.completed
            queued = await initial.store.get_run(str(WS), derive_run_id(str(WS), key))
            assert queued is not None and queued.status.value == "queued"
            before = await asyncio.to_thread(_history, endpoint, token, instance)
            await lossy.aclose()
            controllers = []
            for _ in range(2):
                metadata = await metadata_provider_factory()
                assert isinstance(metadata, DeliveryStateProvider)
                assert metadata is not initial_metadata
                client = WorkflowClient()
                cleanup.push_async_callback(client.aclose)
                controllers.append(
                    TriggerDeliveryController(
                        metadata,
                        InProcessRunStore(metadata),
                        client,
                        InMemoryActivityTypeRegistry({}),
                        publisher,
                    )
                )
            outcomes = await asyncio.gather(
                *(
                    controller.lookup_start(
                        str(WS),
                        "version",
                        {"order": 1},
                        key,
                        until,
                        execution_identity=identity,
                    )
                    for controller in controllers
                ),
                return_exceptions=True,
            )
            recovered = [outcome for outcome in outcomes if isinstance(outcome, RunRef)]
            assert recovered, "no fresh provider recovered the original acceptance"
            assert all(isinstance(outcome, (RunRef, LeaseBusy)) for outcome in outcomes)
            for controller in controllers:
                result = await controller.lookup_start(
                    str(WS), "version", {"order": 1}, key, until, execution_identity=identity
                )
                assert result == recovered[0] and str(result.run_id) == instance
                assert await controller.provider.get_workflow_start(WS, instance) == saved
                done = await controller.provider.get_delivery(WS, "workflow-start", instance)
                assert done is not None and done.completed and done.epoch > pending.epoch
                assert done.retain_until >= pending.retain_until
            after = await asyncio.to_thread(_history, endpoint, token, instance)
            recovered_state = await controllers[0].runtime.get_workflow_state(
                GetRunStateRequest(instance)
            )
            assert recovered_state is not None and recovered_state.status is expected_status
            assert before == after, "recovery replaced native execution or changed history"
            assert effects == 1, "recovery duplicated the actual activity effect"
            assert duplicate_statuses and all(s == "ALREADY_EXISTS" for s in duplicate_statuses)
            print(
                "DAPR_ACCEPTED_RECOVERY_EVIDENCE "
                + json.dumps(
                    {
                        "operation": "completed-recovery" if terminal else "active-recovery",
                        "runtime": runtime_version,
                        "coreSdk": version("dapr"),
                        "deliveryProtocol": 3 if execution else 2,
                        "freshPostgresProviders": len(controllers),
                        "nativeStatuses": duplicate_statuses,
                        "nativeStatusBeforeRecovery": accepted_state.status.value,
                        "nativeStatusAfterRecovery": recovered_state.status.value,
                        "acknowledgementLossInjected": lossy.acknowledgement_lost,
                        "snapshotDigest": _digest(json.loads(saved.input_json)),
                        "nativeExecutionRetained": before[0] == after[0],
                        "nativeHistoryRetained": before[2] == after[2],
                        "receiptCompleted": True,
                        "activityEffects": effects,
                    },
                    sort_keys=True,
                )
            )
    except grpc.RpcError as error:
        raise AssertionError(f"native public runtime status: {error.code().name}") from None
    finally:
        await worker.shutdown()
