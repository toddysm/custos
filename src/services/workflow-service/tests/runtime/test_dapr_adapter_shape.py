"""Shape + import-safety tests for the real Dapr adapter (WF-IMPL-029).

These tests intentionally do **not** require a live Dapr sidecar. They
exercise three guarantees:

1. Importing :mod:`custos_workflow.runtime` and constructing
   :class:`WorkflowRuntime` / :class:`WorkflowClient` does not open a
   gRPC connection or attempt to reach the sidecar.
2. Ordinary :class:`WorkflowClient` methods delegate to the underlying
   :class:`dapr.ext.workflow.DaprWorkflowClient` with the expected
   args, and return whatever the SDK returns (transformed to a
   :class:`RunState` for :meth:`get_workflow_state`). Accepted starts
   and their evidence reads instead use the bundled public TaskHub protocol.
3. Every :class:`WorkflowRuntime` method delegates to the underlying
   :class:`dapr.ext.workflow.WorkflowRuntime` and respects the
   idempotent start / shutdown contract.

Lifecycle delegation uses SDK doubles. Durable-start and accepted-read tests
instead send the actual installed SDK request to a loopback gRPC recorder;
they do not certify a deployed Dapr runtime.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any
from unittest.mock import MagicMock

import grpc
import pytest
from dapr.clients.grpc.interceptors import _ClientCallDetails
from dapr.conf import settings
from dapr.ext.workflow import WorkflowStatus
from dapr.ext.workflow._durabletask.internal import protos as workflow_pb
from dapr.proto.runtime.v1.metadata_pb2 import GetMetadataRequest, GetMetadataResponse
from google.protobuf.json_format import ParseDict

from custos_workflow.runtime import (
    GetRunStateRequest,
    PauseRunRequest,
    RaiseRunEventRequest,
    ResumeRunRequest,
    RunStatus,
    ScheduleWorkflowRequest,
    TerminateRunRequest,
    WorkflowClient,
    WorkflowRuntime,
)
from custos_workflow.runtime import dapr as transport
from custos_workflow.runtime._common import (
    AcceptedStartDisabledError,
    AcceptedStartUnverifiableError,
)
from custos_workflow.runtime.dapr import dapr_status_to_run_status

# ---------------------------------------------------------------------------
# Import safety
# ---------------------------------------------------------------------------


def test_import_does_not_open_sidecar_connection() -> None:
    """Importing the module and constructing the adapter is side-effect free."""

    # The module imports symbols from ``dapr.ext.workflow`` but does
    # not instantiate :class:`DaprWorkflowClient` or
    # :class:`WorkflowRuntime` at module load. Constructing the
    # adapter with no injected client must also be inert.
    client = WorkflowClient()
    runtime = WorkflowRuntime()
    assert client._client is None
    assert runtime._runtime is None
    assert runtime.is_started is False


# ---------------------------------------------------------------------------
# Status mapping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("dapr_status", "expected"),
    [
        (WorkflowStatus.UNKNOWN, RunStatus.UNKNOWN),
        (WorkflowStatus.PENDING, RunStatus.PENDING),
        (WorkflowStatus.RUNNING, RunStatus.RUNNING),
        (WorkflowStatus.SUSPENDED, RunStatus.SUSPENDED),
        (WorkflowStatus.COMPLETED, RunStatus.COMPLETED),
        (WorkflowStatus.FAILED, RunStatus.FAILED),
        (WorkflowStatus.TERMINATED, RunStatus.TERMINATED),
        (WorkflowStatus.STALLED, RunStatus.STALLED),
    ],
)
def test_dapr_status_translation_covers_every_member(
    dapr_status: WorkflowStatus, expected: RunStatus
) -> None:
    assert dapr_status_to_run_status(dapr_status) is expected


def test_dapr_status_translation_falls_back_to_unknown_for_unmapped() -> None:
    # A sentinel that isn't in the mapping dict — exercises the
    # ``.get(..., RunStatus.UNKNOWN)`` fallback. Cast through ``Any``
    # because mypy will reject the literal type mismatch.
    sentinel: Any = object()
    assert dapr_status_to_run_status(sentinel) is RunStatus.UNKNOWN


# ---------------------------------------------------------------------------
# WorkflowClient delegation
# ---------------------------------------------------------------------------


async def test_schedule_new_workflow_delegates_with_request_fields() -> None:
    inner = MagicMock()
    inner.schedule_new_workflow.return_value = "inst-1"
    client = WorkflowClient(client=inner)

    start_at = datetime(2026, 5, 28, tzinfo=UTC)
    req = ScheduleWorkflowRequest(
        workflow="my_wf",
        input={"k": "v"},
        instance_id="inst-1",
        start_at=start_at,
    )
    instance_id = await client.schedule_new_workflow(req)
    assert instance_id == "inst-1"
    inner.schedule_new_workflow.assert_called_once_with(
        "my_wf",
        input={"k": "v"},
        instance_id="inst-1",
        start_at=start_at,
    )


async def test_get_workflow_state_returns_none_when_sdk_returns_none() -> None:
    inner = MagicMock()
    inner.get_workflow_state.return_value = None
    client = WorkflowClient(client=inner)

    result = await client.get_workflow_state(GetRunStateRequest(instance_id="missing"))
    assert result is None
    inner.get_workflow_state.assert_called_once_with("missing", fetch_payloads=True)


@pytest.mark.parametrize(
    ("status", "exists", "unknown", "timeout", "wire_id"),
    [
        (None, True, False, "0.5", "accepted-run"),
        (None, False, False, "0.5", "accepted-run"),
        (grpc.StatusCode.UNAVAILABLE, False, False, "0.5", "accepted-run"),
        (grpc.StatusCode.NOT_FOUND, False, False, "0.5", "accepted-run"),
        (None, True, True, "0.5", "accepted-run"),
        (None, True, False, None, "accepted-run"),
        (None, True, False, "0.5", ""),
        (None, True, False, "0.5", "different-run"),
    ],
)
async def test_accepted_read_uses_actual_sdk_without_private_error_output(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
    status: grpc.StatusCode | None,
    exists: bool,
    unknown: bool,
    timeout: str | None,
    wire_id: str,
) -> None:
    """Preserve wire identity/deadlines/cleanup and reject missing evidence privately."""
    private = "synthetic-private-read-detail"
    channels: list[grpc.Channel] = []
    real_channel = grpc.insecure_channel

    def open_channel(target: str, **kwargs: Any) -> grpc.Channel:
        """Retain the real owned channel to verify teardown after every outcome."""
        channel = real_channel(target, **kwargs)
        channels.append(channel)
        return channel

    def read(request: Any, context: grpc.ServicerContext) -> Any:
        """Return real SDK state or fail with private backend text on the wire."""
        assert request.instanceId == "accepted-run" and request.getInputsAndOutputs
        assert ("dapr-api-token", "synthetic-read-token") in context.invocation_metadata()
        remaining = context.time_remaining()
        expected = 5.0 if timeout is None else float(timeout)
        assert remaining is not None and 0 < remaining <= expected + 0.05
        if status is not None:
            detail = private + (
                " no such instance exists" if status == grpc.StatusCode.NOT_FOUND else ""
            )
            context.abort(status, detail)
        response = workflow_pb.GetInstanceResponse(exists=exists)
        if exists:
            response.workflowState.instanceId = wire_id
            response.workflowState.name = "workflow"
            response.workflowState.workflowStatus = workflow_pb.ORCHESTRATION_STATUS_RUNNING
            if unknown:
                ParseDict({"workflowStatus": 999}, response.workflowState)
            response.workflowState.input.value = '{"accepted":true}'
        return response

    monkeypatch.setattr(grpc, "insecure_channel", open_channel)
    caplog.set_level("WARNING")
    with ThreadPoolExecutor(max_workers=1) as executor:
        server = grpc.server(executor)
        server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "TaskHubSidecarService",
                    {
                        "GetInstance": grpc.unary_unary_rpc_method_handler(
                            read,
                            request_deserializer=workflow_pb.GetInstanceRequest.FromString,
                            response_serializer=workflow_pb.GetInstanceResponse.SerializeToString,
                        )
                    },
                ),
            )
        )
        port = server.add_insecure_port("127.0.0.1:0")
        assert port
        monkeypatch.setattr(settings, "DAPR_GRPC_ENDPOINT", f"127.0.0.1:{port}?tls=false")
        monkeypatch.setattr(settings, "DAPR_API_TOKEN", "synthetic-read-token")
        monkeypatch.setattr(settings, "DAPR_API_TIMEOUT_SECONDS", timeout)
        server.start()
        client = WorkflowClient()
        try:
            request = GetRunStateRequest("accepted-run", accepted_start=True)
            if status is not None:
                with pytest.raises(grpc.RpcError) as failed:
                    await client.get_workflow_state(request)
                assert isinstance(failed.value, grpc.Call) and failed.value.code() == status
                assert f"accepted-start state read failed: {status.name}" in caplog.text
            elif unknown:
                with pytest.raises(AcceptedStartUnverifiableError, match="cannot be decoded"):
                    await client.get_workflow_state(request)
            elif exists and not wire_id:
                with pytest.raises(AcceptedStartUnverifiableError, match="identity is missing"):
                    await client.get_workflow_state(request)
            else:
                state = await client.get_workflow_state(request)
                if exists:
                    assert state is not None and state.status is RunStatus.RUNNING
                    assert state.instance_id == wire_id
                    assert state.serialized_input == '{"accepted":true}'
                else:
                    assert state is None
        finally:
            await client.aclose()
            server.stop(0).wait(timeout=5)
    assert len(channels) == 1
    closed_read: grpc.UnaryUnaryMultiCallable[bytes, bytes] = channels[0].unary_unary(
        "/TaskHubSidecarService/GetInstance"
    )
    with pytest.raises(ValueError, match="closed"):
        closed_read(b"", timeout=0.1)
    captured = capfd.readouterr()
    assert private not in caplog.text + captured.out + captured.err


@pytest.fixture
def runtime_metadata() -> GetMetadataResponse:
    """Supply mutable target metadata so mixed-server failures use the real wire."""
    return GetMetadataResponse(id="strict-test-scope", runtime_version="1.19.3")


@pytest.fixture
def start_requests(
    monkeypatch: pytest.MonkeyPatch, runtime_metadata: GetMetadataResponse
) -> Iterator[list[tuple[Any, tuple[tuple[str, str | bytes], ...]]]]:
    """Record actual SDK protobufs and authentication on an owned loopback-only server."""
    requests: list[tuple[Any, tuple[tuple[str, str | bytes], ...]]] = []

    def record(request: Any, context: grpc.ServicerContext) -> Any:
        """Check strict creation's wire deadline without modeling runtime deduplication."""
        requests.append((request, tuple(context.invocation_metadata())))
        if request.enforceUniqueInstanceId:
            timeout = (
                5.0
                if settings.DAPR_API_TIMEOUT_SECONDS is None
                else float(settings.DAPR_API_TIMEOUT_SECONDS)
            )
            remaining = context.time_remaining()
            assert remaining is not None and 0 < remaining <= timeout + 0.05
        return workflow_pb.CreateInstanceResponse(instanceId=request.instanceId)

    def metadata(_request: Any, context: grpc.ServicerContext) -> GetMetadataResponse:
        """Require authentication and a bounded deadline on capability discovery too."""
        assert ("dapr-api-token", "synthetic-sidecar-token") in context.invocation_metadata()
        remaining = context.time_remaining()
        timeout = (
            5.0
            if settings.DAPR_API_TIMEOUT_SECONDS is None
            else float(settings.DAPR_API_TIMEOUT_SECONDS)
        )
        # gRPC rounds wire deadlines up when encoding their timeout units.
        assert remaining is not None and 0 < remaining <= timeout + 0.05
        return runtime_metadata

    with ThreadPoolExecutor(max_workers=2) as executor:
        server = grpc.server(executor)
        server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "TaskHubSidecarService",
                    {
                        "StartInstance": grpc.unary_unary_rpc_method_handler(
                            record,
                            request_deserializer=workflow_pb.CreateInstanceRequest.FromString,
                            response_serializer=workflow_pb.CreateInstanceResponse.SerializeToString,
                        )
                    },
                ),
                grpc.method_handlers_generic_handler(
                    "dapr.proto.runtime.v1.Dapr",
                    {
                        "GetMetadata": grpc.unary_unary_rpc_method_handler(
                            metadata,
                            request_deserializer=GetMetadataRequest.FromString,
                            response_serializer=GetMetadataResponse.SerializeToString,
                        )
                    },
                ),
            )
        )
        port = server.add_insecure_port("127.0.0.1:0")
        assert port
        monkeypatch.setattr(settings, "DAPR_GRPC_ENDPOINT", f"127.0.0.1:{port}?tls=false")
        monkeypatch.setattr(settings, "DAPR_API_TOKEN", "synthetic-sidecar-token")
        monkeypatch.setattr(settings, "DAPR_API_TIMEOUT_SECONDS", "5")
        monkeypatch.setenv("WF_ACCEPTED_START_SCOPE", "strict-test-scope")
        monkeypatch.setenv("WF_ACCEPTED_START_HISTORY_RETAINED", "true")
        monkeypatch.setenv("WF_ACCEPTED_START_WRITERS_CONTROLLED", "true")
        server.start()
        try:
            yield requests
        finally:
            server.stop(0).wait(timeout=5)


async def test_versioned_start_sends_stable_execution_identity_through_actual_sdk(
    start_requests: list[tuple[Any, tuple[tuple[str, str | bytes], ...]]],
) -> None:
    """Fresh adapters send the saved execution ID and unchanged inputs through the real SDK."""
    for instance in ("stable-id", "stable-id", "other-id"):
        client = WorkflowClient()
        try:
            assert (
                await client.schedule_new_workflow(
                    ScheduleWorkflowRequest(
                        workflow="workflow",
                        instance_id=instance,
                        input={"accepted": "snapshot"},
                        preserve_existing=True,
                        execution_id="accepted-execution-" + instance,
                    )
                )
                == instance
            )
        finally:
            await client.aclose()
    requests = [request for request, _ in start_requests]
    assert len(requests) == 3
    execution_ids = [request.executionId.value for request in requests]
    assert execution_ids[0]
    assert execution_ids[0] == execution_ids[1]
    assert execution_ids[0] != execution_ids[2]
    assert execution_ids == [
        "accepted-execution-stable-id",
        "accepted-execution-stable-id",
        "accepted-execution-other-id",
    ]
    assert all(request.name == "workflow" for request in requests)
    assert all(request.enforceUniqueInstanceId for request in requests)
    assert all(json.loads(request.input.value) == {"accepted": "snapshot"} for request in requests)
    assert all(("dapr-api-token", "synthetic-sidecar-token") in meta for _, meta in start_requests)


@pytest.mark.parametrize("runtime", ["1.18.9", "1.18.12", "1.19.2", "1.19.4", "1.19.3-custom", ""])
async def test_preserved_start_rejects_unverified_runtime_before_creation(
    start_requests: list[Any], runtime_metadata: GetMetadataResponse, runtime: str
) -> None:
    """A local flag cannot establish support on an older, mixed or untested server."""
    runtime_metadata.runtime_version = runtime
    with pytest.raises(AcceptedStartDisabledError, match="verified scope"):
        await WorkflowClient().schedule_new_workflow(
            ScheduleWorkflowRequest(
                workflow="workflow",
                instance_id="saved",
                execution_id="logical",
                preserve_existing=True,
            )
        )
    assert not start_requests


@pytest.mark.parametrize(
    "setting",
    [
        "WF_ACCEPTED_START_SCOPE",
        "WF_ACCEPTED_START_HISTORY_RETAINED",
        "WF_ACCEPTED_START_WRITERS_CONTROLLED",
    ],
)
async def test_preserved_start_is_default_off_without_each_safety_assertion(
    start_requests: list[Any], monkeypatch: pytest.MonkeyPatch, setting: str
) -> None:
    """Missing retention or writer control must never fall back to ordinary scheduling."""
    monkeypatch.delenv(setting)
    with pytest.raises(AcceptedStartDisabledError, match="safety scope"):
        await WorkflowClient().schedule_new_workflow(
            ScheduleWorkflowRequest(
                workflow="workflow",
                instance_id="saved",
                execution_id="logical",
                preserve_existing=True,
            )
        )
    assert not start_requests


async def test_preserved_start_rejects_wrong_app_and_mixed_protocol(
    start_requests: list[Any],
    runtime_metadata: GetMetadataResponse,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even a compatible release must target the attested app and bundled protocol."""
    request = ScheduleWorkflowRequest(
        workflow="workflow", instance_id="saved", execution_id="logical", preserve_existing=True
    )
    runtime_metadata.id = "different-app"
    with pytest.raises(AcceptedStartDisabledError, match="verified scope"):
        await WorkflowClient().schedule_new_workflow(request)
    runtime_metadata.id = "strict-test-scope"
    monkeypatch.setattr(transport, "version", lambda _distribution: "1.18.3")
    with pytest.raises(AcceptedStartDisabledError, match="bundled Dapr"):
        await WorkflowClient().schedule_new_workflow(request)
    monkeypatch.setattr(transport, "version", lambda _distribution: "1.19.0")
    missing_flag = MagicMock()
    missing_flag.DESCRIPTOR.fields_by_name = {}
    monkeypatch.setattr(transport, "CreateInstanceRequest", missing_flag)
    with pytest.raises(AcceptedStartDisabledError, match="bundled Dapr"):
        await WorkflowClient().schedule_new_workflow(request)
    assert not start_requests


async def test_preserved_start_requires_authenticated_safety_scope(
    start_requests: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Writer-control assertions cannot enable unauthenticated accepted creation."""
    monkeypatch.setattr(settings, "DAPR_API_TOKEN", "")
    with pytest.raises(AcceptedStartDisabledError, match="safety scope"):
        await WorkflowClient().schedule_new_workflow(
            ScheduleWorkflowRequest(
                workflow="workflow",
                instance_id="saved",
                execution_id="logical",
                preserve_existing=True,
            )
        )
    assert not start_requests


@pytest.mark.parametrize("timeout", [None, "0.5"])
async def test_preserved_start_metadata_and_creation_always_have_finite_deadlines(
    start_requests: list[Any], monkeypatch: pytest.MonkeyPatch, timeout: str | None
) -> None:
    """Check both real RPC deadlines with an unset or explicit SDK setting."""
    monkeypatch.setattr(settings, "DAPR_API_TIMEOUT_SECONDS", timeout)
    await WorkflowClient().schedule_new_workflow(
        ScheduleWorkflowRequest(
            workflow="workflow", instance_id="saved", execution_id="logical", preserve_existing=True
        )
    )
    assert len(start_requests) == 1


def test_preserved_start_keeps_an_explicit_creation_deadline() -> None:
    """A caller's shorter deadline and other call options survive strict interception."""
    details = _ClientCallDetails(
        "/TaskHubSidecarService/StartInstance",
        0.125,
        (("dapr-api-token", "synthetic-token"),),
        None,
        True,
        grpc.Compression.Gzip,
    )
    continuation = MagicMock()
    request = workflow_pb.CreateInstanceRequest(instanceId="saved")
    transport._StartExecutionId("logical").intercept_unary_unary(continuation, details, request)
    assert continuation.call_args.args[0] is details


@pytest.mark.parametrize("timeout", ["0", "-1", "inf", "nan", "5s", ""])
async def test_preserved_start_rejects_unbounded_or_invalid_metadata_timeout(
    start_requests: list[Any], monkeypatch: pytest.MonkeyPatch, timeout: str
) -> None:
    """A bad configured timeout must never permit unbounded capability discovery."""
    monkeypatch.setattr(settings, "DAPR_API_TIMEOUT_SECONDS", timeout)
    with pytest.raises(AcceptedStartDisabledError, match="finite and positive"):
        await WorkflowClient().schedule_new_workflow(
            ScheduleWorkflowRequest(
                workflow="workflow",
                instance_id="saved",
                execution_id="logical",
                preserve_existing=True,
            )
        )
    assert not start_requests


async def test_ordinary_sdk_start_keeps_existing_wire_behavior(
    start_requests: list[tuple[Any, tuple[tuple[str, str | bytes], ...]]],
) -> None:
    """The scoped recovery change does not add strict uniqueness to unrelated new runs."""
    client = WorkflowClient()
    try:
        await client.schedule_new_workflow(
            ScheduleWorkflowRequest(workflow="workflow", instance_id="ordinary-new-run")
        )
    finally:
        await client.aclose()
    assert len(start_requests) == 1
    assert not start_requests[0][0].enforceUniqueInstanceId
    assert not start_requests[0][0].HasField("executionId")


@pytest.mark.parametrize(
    "instance_id,execution_id", [(None, "saved-execution"), ("saved-instance", None)]
)
async def test_versioned_start_requires_explicit_instance_identity(
    instance_id: str | None, execution_id: str | None
) -> None:
    """Missing persisted identity is rejected before any sidecar connection."""
    client = WorkflowClient()
    try:
        with pytest.raises(ValueError, match="instance"):
            await client.schedule_new_workflow(
                ScheduleWorkflowRequest(
                    workflow="workflow",
                    instance_id=instance_id,
                    execution_id=execution_id,
                    preserve_existing=True,
                )
            )
    finally:
        await client.aclose()


async def test_get_workflow_state_maps_dapr_state_to_run_state() -> None:
    state = MagicMock()
    state.instance_id = "inst-7"
    state.name = "wf"
    state.runtime_status = WorkflowStatus.RUNNING
    state.created_at = datetime(2026, 5, 1, tzinfo=UTC)
    state.last_updated_at = datetime(2026, 5, 2, tzinfo=UTC)
    state.serialized_input = '{"a":1}'
    state.serialized_output = None
    state.failure_details = None

    inner = MagicMock()
    inner.get_workflow_state.return_value = state
    client = WorkflowClient(client=inner)

    snapshot = await client.get_workflow_state(
        GetRunStateRequest(instance_id="inst-7", fetch_payloads=False)
    )
    assert snapshot is not None
    assert snapshot.instance_id == "inst-7"
    assert snapshot.name == "wf"
    assert snapshot.status is RunStatus.RUNNING
    assert snapshot.serialized_input == '{"a":1}'
    assert snapshot.serialized_output is None
    assert snapshot.failure_message is None
    inner.get_workflow_state.assert_called_once_with("inst-7", fetch_payloads=False)


async def test_get_workflow_state_includes_failure_details_when_present() -> None:
    failure = MagicMock()
    failure.message = "boom"
    failure.error_type = "RuntimeError"

    state = MagicMock()
    state.instance_id = "inst-8"
    state.name = "wf"
    state.runtime_status = WorkflowStatus.FAILED
    state.created_at = None
    state.last_updated_at = None
    state.serialized_input = None
    state.serialized_output = None
    state.failure_details = failure

    inner = MagicMock()
    inner.get_workflow_state.return_value = state
    client = WorkflowClient(client=inner)

    snapshot = await client.get_workflow_state(GetRunStateRequest(instance_id="inst-8"))
    assert snapshot is not None
    assert snapshot.status is RunStatus.FAILED
    assert snapshot.failure_message == "boom"
    assert snapshot.failure_type == "RuntimeError"


async def test_terminate_workflow_passes_output_and_recursive() -> None:
    inner = MagicMock()
    client = WorkflowClient(client=inner)
    await client.terminate_workflow(
        TerminateRunRequest(instance_id="i", output={"reason": "user"}, recursive=False)
    )
    inner.terminate_workflow.assert_called_once_with(
        "i", output={"reason": "user"}, recursive=False
    )


async def test_pause_workflow_delegates() -> None:
    inner = MagicMock()
    client = WorkflowClient(client=inner)
    await client.pause_workflow(PauseRunRequest(instance_id="i"))
    inner.pause_workflow.assert_called_once_with("i")


async def test_resume_workflow_delegates() -> None:
    inner = MagicMock()
    client = WorkflowClient(client=inner)
    await client.resume_workflow(ResumeRunRequest(instance_id="i"))
    inner.resume_workflow.assert_called_once_with("i")


async def test_raise_workflow_event_delegates_with_data_keyword() -> None:
    inner = MagicMock()
    client = WorkflowClient(client=inner)
    await client.raise_workflow_event(
        RaiseRunEventRequest(instance_id="i", event_name="ev", data={"a": 1})
    )
    inner.raise_workflow_event.assert_called_once_with("i", "ev", data={"a": 1})


async def test_aclose_releases_underlying_client_and_is_idempotent() -> None:
    inner = MagicMock()
    client = WorkflowClient(client=inner)
    await client.aclose()
    inner.close.assert_called_once()
    # Second close is a no-op (client was released).
    inner.close.reset_mock()
    await client.aclose()
    inner.close.assert_not_called()


async def test_lazy_client_construction_on_first_use(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Constructing :class:`WorkflowClient` with no ``client=`` should lazily
    instantiate the real :class:`DaprWorkflowClient` on first method call."""

    constructed: list[MagicMock] = []

    class _StubDaprWorkflowClient:
        def __init__(self) -> None:
            self.calls: list[tuple[Any, ...]] = []
            constructed.append(self)  # type: ignore[arg-type]

        def schedule_new_workflow(
            self,
            workflow: Any,
            *,
            input: Any = None,
            instance_id: Any = None,
            start_at: Any = None,
        ) -> str:
            self.calls.append((workflow, input, instance_id, start_at))
            return "auto-generated-id"

    monkeypatch.setattr("custos_workflow.runtime.dapr.DaprWorkflowClient", _StubDaprWorkflowClient)
    client = WorkflowClient()
    assert client._client is None  # not constructed yet
    instance_id = await client.schedule_new_workflow(ScheduleWorkflowRequest(workflow="wf"))
    assert instance_id == "auto-generated-id"
    assert len(constructed) == 1
    assert client._client is constructed[0]


# ---------------------------------------------------------------------------
# WorkflowRuntime delegation
# ---------------------------------------------------------------------------


async def test_runtime_registers_and_starts_idempotently() -> None:
    inner = MagicMock()
    runtime = WorkflowRuntime(runtime=inner)

    def wf(_ctx: Any, _i: Any) -> Any:
        return None

    def act(_ctx: Any, _i: Any) -> Any:
        return None

    runtime.register_workflow(wf, name="my_wf")
    runtime.register_activity(act, name="my_act")
    inner.register_workflow.assert_called_once_with(wf, name="my_wf")
    inner.register_activity.assert_called_once_with(act, name="my_act")

    await runtime.start()
    inner.start.assert_called_once()
    assert runtime.is_started is True

    # Second start is a no-op.
    await runtime.start()
    inner.start.assert_called_once()


async def test_runtime_shutdown_is_safe_before_start_and_idempotent() -> None:
    inner = MagicMock()
    runtime = WorkflowRuntime(runtime=inner)
    # shutdown before start does nothing.
    await runtime.shutdown()
    inner.shutdown.assert_not_called()

    await runtime.start()
    await runtime.shutdown()
    inner.shutdown.assert_called_once()
    assert runtime.is_started is False
    # Second shutdown does nothing.
    await runtime.shutdown()
    inner.shutdown.assert_called_once()


async def test_runtime_wait_for_worker_ready_delegates_timeout() -> None:
    inner = MagicMock()
    inner.wait_for_worker_ready.return_value = True
    runtime = WorkflowRuntime(runtime=inner)
    result = await runtime.wait_for_worker_ready(timeout=1.5)
    assert result is True
    inner.wait_for_worker_ready.assert_called_once_with(1.5)


async def test_runtime_lazy_construction_on_first_registration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    constructed: list[MagicMock] = []

    class _StubRuntime:
        def __init__(self) -> None:
            self.registered_workflows: list[Any] = []
            self.registered_activities: list[Any] = []
            self.started = 0
            self.shut = 0
            constructed.append(self)  # type: ignore[arg-type]

        def register_workflow(self, fn: Any, *, name: Any = None) -> None:
            self.registered_workflows.append((fn, name))

        def register_activity(self, fn: Any, *, name: Any = None) -> None:
            self.registered_activities.append((fn, name))

        def start(self) -> None:
            self.started += 1

        def shutdown(self) -> None:
            self.shut += 1

        def wait_for_worker_ready(self, timeout: float) -> bool:
            del timeout
            return True

    monkeypatch.setattr("custos_workflow.runtime.dapr._DaprWorkflowRuntime", _StubRuntime)
    runtime = WorkflowRuntime()
    assert runtime._runtime is None

    def wf(_ctx: Any, _i: Any) -> Any:
        return None

    runtime.register_workflow(wf, name="lazy")
    assert len(constructed) == 1
    assert runtime._runtime is constructed[0]
    assert constructed[0].registered_workflows == [(wf, "lazy")]


# ---------------------------------------------------------------------------
# Signature smoke — proves the adapter exposes the methods later
# Run Controller tasks (WF-IMPL-037 ... WF-IMPL-040) expect.
# ---------------------------------------------------------------------------


def test_workflow_client_exposes_full_lifecycle_surface() -> None:
    client = WorkflowClient()
    for name in (
        "schedule_new_workflow",
        "get_workflow_state",
        "terminate_workflow",
        "pause_workflow",
        "resume_workflow",
        "raise_workflow_event",
        "aclose",
    ):
        assert hasattr(client, name), f"WorkflowClient is missing {name}"


def test_workflow_runtime_exposes_full_lifecycle_surface() -> None:
    runtime = WorkflowRuntime()
    for name in (
        "register_workflow",
        "register_activity",
        "start",
        "shutdown",
        "wait_for_worker_ready",
        "is_started",
    ):
        assert hasattr(runtime, name), f"WorkflowRuntime is missing {name}"
