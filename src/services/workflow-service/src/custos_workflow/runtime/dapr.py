"""Async adapter around the synchronous bundled Dapr Workflow SDK.

The Dapr Workflow Python SDK exposes a synchronous client and runtime.
Both make blocking gRPC calls to the Dapr sidecar, which is unacceptable
on the FastAPI event loop. This module wraps every public surface the
Run Controller uses in :func:`asyncio.to_thread` so the loop never
blocks.

Two invariants matter for downstream callers:

1. **Import-safe.** Importing this module — and constructing
   :class:`WorkflowRuntime` or :class:`WorkflowClient` — must not
   attempt a sidecar connection. The underlying
   :class:`dapr.ext.workflow.DaprWorkflowClient` and
   :class:`dapr.ext.workflow.WorkflowRuntime` are constructed lazily on
   first use, and even their construction does not open a connection;
   the gRPC channel comes up on the first RPC call. Tests in
   :mod:`tests.runtime.test_dapr_adapter_shape` assert the import-safety.
2. **Frozen request payloads.** Every :class:`WorkflowClient` method
   takes a single ``@dataclass(frozen=True)`` request from
   :mod:`custos_workflow.runtime._common`. Immutability matters because
   the request crosses the async boundary into a worker thread.

The translation layer between Dapr's :class:`WorkflowStatus` enum and
the Run-Controller-public :class:`RunStatus` enum lives here too — the
two enums have identical members but differ on the underlying values
(``WorkflowStatus`` uses sequential integers; :class:`RunStatus` uses
lowercase string names that surface in audit payloads).

Preserved starts use the persisted logical accepted identity, not equality
with Dapr's generated native execution ID. Strict uniqueness protects retained
instances only; the capability check verifies runtime/app metadata and operator
assertions, not history retention or the absence of alternate writers.
ALREADY_EXISTS propagates to the delivery controller for exact retained-input
verification. This adapter cannot make a purged instance safe to recreate.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable
from importlib.metadata import version
from math import isfinite
from typing import TYPE_CHECKING, Any, Final, TypeVar

import grpc
from dapr.clients.grpc.interceptors import DaprClientTimeoutInterceptor, _ClientCallDetails
from dapr.conf import settings
from dapr.conf.helpers import GrpcEndpoint

# The Dapr SDK is import-safe (no sidecar connection at import time);
# we import the symbols we need at module load to keep type annotations
# in this file accurate.
from dapr.ext.workflow import (
    DaprWorkflowClient,
    DaprWorkflowContext,
    WorkflowActivityContext,
    WorkflowStatus,
)
from dapr.ext.workflow import (
    WorkflowRuntime as _DaprWorkflowRuntime,
)
from dapr.ext.workflow import (
    when_all as _dapr_when_all,
)
from dapr.ext.workflow import (
    when_any as _dapr_when_any,
)
from dapr.ext.workflow._durabletask.client import TaskHubGrpcClient, new_orchestration_state
from dapr.ext.workflow._durabletask.internal.protos import (
    CreateInstanceRequest,
    GetInstanceRequest,
    GetInstanceResponse,
)
from dapr.ext.workflow.util import get_grpc_channel_options, getAddress
from dapr.ext.workflow.workflow_state import WorkflowState
from dapr.proto.runtime.v1.metadata_pb2 import GetMetadataRequest, GetMetadataResponse
from google.protobuf.descriptor import FieldDescriptor

from custos_workflow.runtime._common import (
    AcceptedStartDisabledError,
    AcceptedStartUnverifiableError,
    GetRunStateRequest,
    PauseRunRequest,
    RaiseRunEventRequest,
    ResumeRunRequest,
    RunState,
    RunStatus,
    ScheduleWorkflowRequest,
    TerminateRunRequest,
)
from custos_workflow.runtime.dapr_activities import (
    BIND_FOR_STEP_ACTIVITY_NAME,
    SCHEDULE_ACTIVITY_ACTIVITY_NAME,
    build_arm_schedule_activity,
    build_connector_bind_for_step_activity,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime, timedelta

    from grpc import _CallFuture

    from custos_workflow.clients.activity_runtime import ActivityRuntimeClient
    from custos_workflow.clients.connector import ConnectorClient

__all__ = [
    "ActivityFn",
    "DaprWorkflowContextAdapter",
    "WorkflowClient",
    "WorkflowFn",
    "WorkflowRuntime",
    "dapr_status_to_run_status",
]


#: A workflow function as expected by ``dapr-ext-workflow``: a generator
#: function that yields ``durabletask.task.Task`` objects from
#: :meth:`DaprWorkflowContext.call_activity` and friends. The first
#: positional arg is the :class:`DaprWorkflowContext`; the second is
#: the input payload.
WorkflowFn = Callable[[DaprWorkflowContext, Any], Any]

#: An activity function: a sync callable taking
#: :class:`WorkflowActivityContext` plus an input payload and returning
#: a JSON-serialisable result.
ActivityFn = Callable[[WorkflowActivityContext, Any], Any]


# ---------------------------------------------------------------------------
# Status mapping
# ---------------------------------------------------------------------------


_DAPR_TO_RUN: Final[dict[WorkflowStatus, RunStatus]] = {
    WorkflowStatus.UNKNOWN: RunStatus.UNKNOWN,
    WorkflowStatus.PENDING: RunStatus.PENDING,
    WorkflowStatus.RUNNING: RunStatus.RUNNING,
    WorkflowStatus.SUSPENDED: RunStatus.SUSPENDED,
    WorkflowStatus.COMPLETED: RunStatus.COMPLETED,
    WorkflowStatus.FAILED: RunStatus.FAILED,
    WorkflowStatus.TERMINATED: RunStatus.TERMINATED,
    WorkflowStatus.STALLED: RunStatus.STALLED,
}


def dapr_status_to_run_status(status: WorkflowStatus) -> RunStatus:
    """Translate Dapr's :class:`WorkflowStatus` to the Run Controller's :class:`RunStatus`.

    Falls back to :attr:`RunStatus.UNKNOWN` for any future Dapr enum
    member we have not mapped explicitly.
    """

    return _DAPR_TO_RUN.get(status, RunStatus.UNKNOWN)


# ---------------------------------------------------------------------------
# Workflow-context adapter
# ---------------------------------------------------------------------------


class DaprWorkflowContextAdapter:
    """Thin wrapper that adds the Sub-Orchestration primitives to a real ctx.

    The real :class:`dapr.ext.workflow.DaprWorkflowContext` natively
    exposes :meth:`call_activity`, :meth:`wait_for_external_event`,
    :meth:`create_timer`, and :meth:`call_child_workflow`, but the
    ``when_all`` / ``when_any`` fan-in combinators are *module-level*
    functions in ``dapr.ext.workflow`` rather than context methods.
    Run Controller code targets a single
    :class:`~custos_workflow.runs.step_handler.WorkflowContext`
    Protocol so the in-memory
    :class:`~custos_workflow.runtime.FakeWorkflowContext` can be
    dropped in interchangeably; this adapter closes the gap by
    re-exposing the two combinators as methods (WF-IMPL-084) while
    delegating every other call straight through to the wrapped
    context with **zero behaviour change**.

    Construction is cheap and side-effect-free; wrap the context the
    Dapr runtime hands the orchestrator entrypoint and pass the
    adapter down the step walk.
    """

    __slots__ = ("_ctx",)

    def __init__(self, ctx: DaprWorkflowContext) -> None:
        self._ctx = ctx

    @property
    def unwrap(self) -> DaprWorkflowContext:
        """Return the wrapped :class:`DaprWorkflowContext`."""

        return self._ctx

    @property
    def instance_id(self) -> str:
        return self._ctx.instance_id

    @property
    def current_utc_datetime(self) -> datetime:
        return self._ctx.current_utc_datetime

    @property
    def is_replaying(self) -> bool:
        return self._ctx.is_replaying

    def set_custom_status(self, custom_status: str) -> None:
        self._ctx.set_custom_status(custom_status)

    def call_activity(
        self,
        activity: Callable[..., Any] | str,
        *,
        input: Any = None,
    ) -> Any:
        return self._ctx.call_activity(activity, input=input)

    def wait_for_external_event(self, name: str) -> Any:
        return self._ctx.wait_for_external_event(name)

    def create_timer(self, fire_at: datetime | timedelta) -> Any:
        return self._ctx.create_timer(fire_at)

    def call_child_workflow(
        self,
        workflow: Callable[..., Any] | str,
        *,
        input: Any = None,
        instance_id: str | None = None,
    ) -> Any:
        return self._ctx.call_child_workflow(workflow, input=input, instance_id=instance_id)

    def when_all(self, tasks: Sequence[Any]) -> Any:
        """Fan-in: resolve once every task in ``tasks`` has completed."""

        return _dapr_when_all(list(tasks))

    def when_any(self, tasks: Sequence[Any]) -> Any:
        """Fan-in: resolve as soon as any task in ``tasks`` completes."""

        return _dapr_when_any(list(tasks))


def _run_state_from_dapr(state: WorkflowState) -> RunState:
    """Build a :class:`RunState` snapshot from a Dapr :class:`WorkflowState`.

    :class:`WorkflowState` proxies the underlying ``OrchestrationState``
    via ``__getattr__``, so the field reads below are safe even though
    the proxy declares no explicit attributes.
    """

    failure_message: str | None = None
    failure_type: str | None = None
    failure_details = getattr(state, "failure_details", None)
    if failure_details is not None:
        failure_message = getattr(failure_details, "message", None)
        failure_type = getattr(failure_details, "error_type", None)

    return RunState(
        instance_id=state.instance_id,
        name=state.name,
        status=dapr_status_to_run_status(state.runtime_status),
        created_at=getattr(state, "created_at", None),
        last_updated_at=getattr(state, "last_updated_at", None),
        serialized_input=getattr(state, "serialized_input", None),
        serialized_output=getattr(state, "serialized_output", None),
        failure_message=failure_message,
        failure_type=failure_type,
    )


# ---------------------------------------------------------------------------
# Workflow runtime
# ---------------------------------------------------------------------------


class WorkflowRuntime:
    """Async-friendly wrapper around :class:`dapr.ext.workflow.WorkflowRuntime`.

    Owns the worker that registers workflow + activity functions and
    pulls work from the Dapr sidecar. Lifecycle:

    1. Construct (no side effects).
    2. :meth:`register_workflow` / :meth:`register_activity` (any order
       and any number of times — must happen before :meth:`start`).
    3. :meth:`start` once at service boot (idempotent — repeated calls
       are no-ops).
    4. :meth:`shutdown` once at service stop.

    All four lifecycle methods are coroutines so the FastAPI
    ``lifespan`` can ``await`` them without blocking the event loop.
    The underlying SDK calls are sync.
    """

    def __init__(
        self,
        *,
        runtime: _DaprWorkflowRuntime | None = None,
        activity_runtime_client: ActivityRuntimeClient | None = None,
        connector_client: ConnectorClient | None = None,
    ) -> None:
        # ``runtime`` is constructor-injectable for tests; production
        # callers should pass nothing and let the lazy constructor
        # build the real runtime on first registration.
        self._runtime = runtime
        self._started = False
        # ``_worker_ready`` flips to True the first time
        # :meth:`wait_for_worker_ready` resolves truthy. It is the
        # signal :attr:`is_ready` gates ``/readyz`` on (WF-IMPL-043).
        # Kept distinct from ``_started`` so callers can observe the
        # "worker started but not yet pulling work" window without a
        # race on the SDK's internal threads.
        self._worker_ready = False
        # WF-IMPL-079: injected outbound clients the Run Controller
        # orchestrator (WF-IMPL-080) yields against via
        # ``ctx.call_activity(SCHEDULE_ACTIVITY_ACTIVITY_NAME, ...)``
        # / ``ctx.call_activity(BIND_FOR_STEP_ACTIVITY_NAME, ...)``.
        # :meth:`start` registers each bridge activity
        # independently when its corresponding client is non-
        # ``None`` (so a worker may expose only the ARM bridge,
        # only the Connector bridge, both, or neither). Early-boot
        # tests that don't exercise either RPC path may leave both
        # ``None``; callers that need a bridge whose client they
        # don't have can register the activity themselves via
        # :meth:`register_activity`.
        self._activity_runtime_client = activity_runtime_client
        self._connector_client = connector_client
        # Track registered activity names so callers (and tests)
        # can introspect which activity bridges the worker exposes
        # without round-tripping through the Dapr SDK's internals.
        self._registered_activities: list[str] = []

    def _ensure_runtime(self) -> _DaprWorkflowRuntime:
        if self._runtime is None:
            self._runtime = _DaprWorkflowRuntime()
        return self._runtime

    def register_workflow(self, fn: WorkflowFn, *, name: str | None = None) -> None:
        """Register a workflow generator function with the Dapr runtime."""

        self._ensure_runtime().register_workflow(fn, name=name)

    def register_activity(self, fn: ActivityFn, *, name: str | None = None) -> None:
        """Register an activity callable with the Dapr runtime."""

        self._ensure_runtime().register_activity(fn, name=name)
        # Track the effective registered name so
        # :attr:`registered_activities` reflects the worker surface
        # without re-querying the SDK.
        effective_name = name or getattr(fn, "__name__", "")
        if effective_name:
            self._registered_activities.append(effective_name)

    @property
    def registered_activities(self) -> tuple[str, ...]:
        """Names of activities registered on this runtime, in registration order.

        Used by the FastAPI lifespan (WF-IMPL-043) and tests to
        verify the WF-IMPL-079 ARM + Connector bridge activities
        appear on the worker once :meth:`start` has run.
        """

        return tuple(self._registered_activities)

    async def start(self) -> None:
        """Start the worker. Idempotent — subsequent calls are no-ops.

        On the first call, each WF-IMPL-079 bridge activity is
        registered independently when its corresponding client
        was supplied to the constructor:
        :data:`SCHEDULE_ACTIVITY_ACTIVITY_NAME` when
        ``activity_runtime_client`` is non-``None``, and
        :data:`BIND_FOR_STEP_ACTIVITY_NAME` when
        ``connector_client`` is non-``None``. Registration is
        skipped (per bridge) when its client is ``None`` or when
        an activity with the same name was already registered
        via :meth:`register_activity`.
        """

        if self._started:
            return
        self._register_outbound_bridge_activities(loop=asyncio.get_running_loop())
        runtime = self._ensure_runtime()
        await asyncio.to_thread(runtime.start)
        self._started = True

    def _register_outbound_bridge_activities(
        self, *, loop: asyncio.AbstractEventLoop | None = None
    ) -> None:
        """Register the WF-IMPL-079 ARM + Connector bridge activities.

        Idempotent on the runtime side (registering the same
        activity name twice would raise from the Dapr SDK), so we
        gate on whether the names are already present in
        :attr:`registered_activities`. This lets callers register
        the activities manually for tests without :meth:`start`
        double-registering them.
        """

        already_registered = set(self._registered_activities)
        if (
            self._activity_runtime_client is not None
            and SCHEDULE_ACTIVITY_ACTIVITY_NAME not in already_registered
        ):
            self.register_activity(
                build_arm_schedule_activity(self._activity_runtime_client, loop=loop),
                name=SCHEDULE_ACTIVITY_ACTIVITY_NAME,
            )
        if (
            self._connector_client is not None
            and BIND_FOR_STEP_ACTIVITY_NAME not in already_registered
        ):
            self.register_activity(
                build_connector_bind_for_step_activity(self._connector_client, loop=loop),
                name=BIND_FOR_STEP_ACTIVITY_NAME,
            )

    async def shutdown(self) -> None:
        """Stop the worker. Idempotent — safe to call before :meth:`start`."""

        if not self._started or self._runtime is None:
            return
        runtime = self._runtime
        await asyncio.to_thread(runtime.shutdown)
        self._started = False
        self._worker_ready = False

    async def wait_for_worker_ready(self, *, timeout: float = 30.0) -> bool:
        """Block (in a worker thread) until the worker is ready or ``timeout`` elapses.

        Latches :attr:`is_ready` to ``True`` on the first truthy
        return so subsequent ``/readyz`` polls do not re-cross the
        thread boundary. Subsequent timed-out calls do **not** flip
        the flag back to ``False`` — once ready, always ready until
        :meth:`shutdown`.
        """

        runtime = self._ensure_runtime()
        result = await asyncio.to_thread(runtime.wait_for_worker_ready, timeout)
        if result:
            self._worker_ready = True
        return bool(result)

    @property
    def is_started(self) -> bool:
        """``True`` between :meth:`start` and :meth:`shutdown`."""

        return self._started

    @property
    def is_ready(self) -> bool:
        """``True`` once :meth:`wait_for_worker_ready` has returned truthy.

        This is the signal the FastAPI lifespan in
        :mod:`custos_workflow.app` gates ``/readyz`` on per
        WF-IMPL-043's design.md § Configuration entry.
        """

        return self._started and self._worker_ready


# ---------------------------------------------------------------------------
# Workflow client
# ---------------------------------------------------------------------------

_Response = TypeVar("_Response")
_LOGGER = logging.getLogger(__name__)


def _accepted_start_timeout() -> float:
    """Bound accepted-start RPCs to configured seconds or five seconds."""
    try:
        timeout = (
            5.0
            if settings.DAPR_API_TIMEOUT_SECONDS is None
            else float(settings.DAPR_API_TIMEOUT_SECONDS)
        )
    except ValueError:
        raise AcceptedStartDisabledError(
            "accepted-start timeout must be finite and positive"
        ) from None
    if not isfinite(timeout) or timeout <= 0:
        raise AcceptedStartDisabledError("accepted-start timeout must be finite and positive")
    return timeout


def _verify_accepted_start_capability(
    endpoint: GrpcEndpoint, metadata: list[tuple[str, str]] | None
) -> None:
    """Fail closed before creation unless the scoped, retained-history contract holds.

    The three operator assertions are necessary, not automatic certification:
    the named app must have retained history, no alternate replacing writer or
    purge path, and homogeneous official 1.19.3 sidecars. No profile enables
    them by default. Check the actual authenticated target on every attempt;
    old servers can silently ignore the new protobuf field. Invalid or disabled
    configuration raises AcceptedStartDisabledError, not a transport failure.
    Metadata reads use the configured SDK timeout or a five-second fallback.
    """
    scope = os.environ.get("WF_ACCEPTED_START_SCOPE", "")
    if (
        not scope
        or not metadata
        or os.environ.get("WF_ACCEPTED_START_HISTORY_RETAINED") != "true"
        or os.environ.get("WF_ACCEPTED_START_WRITERS_CONTROLLED") != "true"
    ):
        raise AcceptedStartDisabledError(
            "accepted starts require an explicitly verified safety scope"
        )
    field = CreateInstanceRequest.DESCRIPTOR.fields_by_name.get("enforceUniqueInstanceId")
    if (
        version("dapr") != "1.19.0"
        or field is None
        or field.number != 10
        or field.type != FieldDescriptor.TYPE_BOOL
    ):
        raise AcceptedStartDisabledError("accepted starts require the bundled Dapr 1.19.0 protocol")
    timeout = _accepted_start_timeout()
    channel = (
        grpc.secure_channel(endpoint.endpoint, grpc.ssl_channel_credentials())
        if endpoint.tls
        else grpc.insecure_channel(endpoint.endpoint)
    )
    with channel:
        authenticated = grpc.intercept_channel(channel, DaprClientTimeoutInterceptor())
        read: grpc.UnaryUnaryMultiCallable[GetMetadataRequest, GetMetadataResponse] = (
            authenticated.unary_unary(
                "/dapr.proto.runtime.v1.Dapr/GetMetadata",
                request_serializer=GetMetadataRequest.SerializeToString,
                response_deserializer=GetMetadataResponse.FromString,
            )
        )
        actual = read(GetMetadataRequest(), metadata=tuple(metadata), timeout=timeout)
    if actual.runtime_version != "1.19.3" or actual.id != scope:
        raise AcceptedStartDisabledError("accepted-start target does not match the verified scope")


class _StartExecutionId(grpc.UnaryUnaryClientInterceptor):
    """Send logical accepted identity and strict uniqueness through public StartInstance."""

    def __init__(self, execution_id: str) -> None:
        """Bind this short-lived scheduling channel to one accepted execution."""
        self.execution_id = execution_id

    def intercept_unary_unary(
        self,
        continuation: Callable[[grpc.ClientCallDetails, Any], _CallFuture[_Response]],
        client_call_details: grpc.ClientCallDetails,
        request: Any,
    ) -> _CallFuture[_Response]:
        """Set official protobuf fields, not the deprecated no-op reuse policy.

        Dapr generates its own native execution ID. The supplied logical ID is
        also in immutable input; equality with native identity is not promised.
        Supply a finite creation deadline only when the caller has none.
        """
        if not isinstance(request, CreateInstanceRequest):
            raise TypeError("preserved-start channel only accepts workflow creation")
        request.executionId.value = self.execution_id
        request.enforceUniqueInstanceId = True
        if client_call_details.timeout is None:
            client_call_details = _ClientCallDetails(
                client_call_details.method,
                _accepted_start_timeout(),
                client_call_details.metadata,
                client_call_details.credentials,
                client_call_details.wait_for_ready,
                client_call_details.compression,
            )
        return continuation(client_call_details, request)


class WorkflowClient:
    """Async-friendly wrapper around :class:`dapr.ext.workflow.DaprWorkflowClient`.

    Each public method takes a single frozen request from
    :mod:`custos_workflow.runtime._common` and delegates to the sync
    SDK via :func:`asyncio.to_thread`.
    """

    def __init__(self, *, client: DaprWorkflowClient | None = None) -> None:
        # ``client`` is constructor-injectable for tests; production
        # callers should pass nothing and let the lazy constructor
        # build the real client on first use.
        self._client = client

    def _ensure_client(self) -> DaprWorkflowClient:
        if self._client is None:
            self._client = DaprWorkflowClient()
        return self._client

    async def schedule_new_workflow(self, request: ScheduleWorkflowRequest) -> str:
        """Schedule ordinary work unchanged, or a scoped strict-unique accepted start.

        Preserved starts require persisted identity, explicit history/writer
        assertions and the verified runtime/client pair. ALREADY_EXISTS is
        propagated, not acknowledged: accepted-envelope reconciliation is a
        separate controller obligation. Metadata and creation use finite
        configured deadlines, or five seconds when unset; explicit creation
        deadlines are preserved. Authentication, TLS and owned-channel cleanup
        apply to both calls. Disabled or incompatible configuration raises
        AcceptedStartDisabledError before creation; transport failures retain
        their native RPC status.
        """
        if request.preserve_existing and (not request.instance_id or not request.execution_id):
            raise ValueError("preserved start requires instance and persisted execution IDs")
        ordinary_client = None if request.preserve_existing else self._ensure_client()

        def _call() -> str:
            """Keep synchronous SDK calls and channel ownership off the event loop."""
            if request.preserve_existing:
                assert request.execution_id is not None
                endpoint = GrpcEndpoint(getAddress())
                metadata = (
                    [("dapr-api-token", settings.DAPR_API_TOKEN)]
                    if settings.DAPR_API_TOKEN
                    else None
                )
                _verify_accepted_start_capability(endpoint, metadata)
                client = TaskHubGrpcClient(
                    host_address=endpoint.endpoint,
                    secure_channel=endpoint.tls,
                    metadata=metadata,
                    interceptors=[
                        _StartExecutionId(request.execution_id),
                        DaprClientTimeoutInterceptor(),
                    ],
                )
                with client:
                    return client.schedule_new_orchestration(
                        request.workflow,  # type: ignore[arg-type, unused-ignore]
                        input=request.input,
                        instance_id=request.instance_id,
                        start_at=request.start_at,
                    )
            assert ordinary_client is not None
            return ordinary_client.schedule_new_workflow(
                request.workflow,  # type: ignore[arg-type, unused-ignore]
                input=request.input,
                instance_id=request.instance_id,
                start_at=request.start_at,
            )

        return await asyncio.to_thread(_call)

    async def get_workflow_state(self, request: GetRunStateRequest) -> RunState | None:
        """Fetch the current snapshot for ``request.instance_id``.

        Accepted-start evidence uses the public SDK transport directly: only
        an explicit absent-state response returns None, and RPC errors log only
        a bounded status before propagating. This avoids high-level SDK logging
        of raw backend details and text-based missing-instance detection.
        Evidence reads have the same finite timeout as capability metadata.
        Missing wire identity or undecodable retained state raises
        AcceptedStartUnverifiableError. Returned state preserves the wire
        instance ID so callers can reject a different instance.
        Endpoint/TLS, authentication, message-size limits and owned-channel
        cleanup are preserved. Ordinary reads are unchanged.
        """
        if request.accepted_start:

            def _read() -> RunState | None:
                """Preserve retained wire identity without emitting SDK error details."""
                timeout = _accepted_start_timeout()
                endpoint = GrpcEndpoint(getAddress())
                metadata = (
                    [("dapr-api-token", settings.DAPR_API_TOKEN)]
                    if settings.DAPR_API_TOKEN
                    else None
                )
                options = get_grpc_channel_options()
                channel = (
                    grpc.secure_channel(
                        endpoint.endpoint, grpc.ssl_channel_credentials(), options=options
                    )
                    if endpoint.tls
                    else grpc.insecure_channel(endpoint.endpoint, options=options)
                )
                with channel:
                    read: grpc.UnaryUnaryMultiCallable[GetInstanceRequest, GetInstanceResponse] = (
                        channel.unary_unary(
                            "/TaskHubSidecarService/GetInstance",
                            request_serializer=GetInstanceRequest.SerializeToString,
                            response_deserializer=GetInstanceResponse.FromString,
                        )
                    )
                    try:
                        response = read(
                            GetInstanceRequest(
                                instanceId=request.instance_id,
                                getInputsAndOutputs=request.fetch_payloads,
                            ),
                            metadata=tuple(metadata) if metadata else None,
                            timeout=timeout,
                        )
                    except grpc.RpcError as error:
                        status = error.code().name if isinstance(error, grpc.Call) else "UNKNOWN"
                        _LOGGER.warning("accepted-start state read failed: %s", status)
                        raise
                instance_id = response.workflowState.instanceId
                if response.exists and not instance_id:
                    raise AcceptedStartUnverifiableError(
                        "retained runtime instance identity is missing"
                    )
                try:
                    state = new_orchestration_state(instance_id, response)
                    return _run_state_from_dapr(WorkflowState(state)) if state is not None else None
                except ValueError:
                    raise AcceptedStartUnverifiableError(
                        "retained runtime state cannot be decoded"
                    ) from None

            return await asyncio.to_thread(_read)
        client = self._ensure_client()
        state = await asyncio.to_thread(
            client.get_workflow_state,
            request.instance_id,
            fetch_payloads=request.fetch_payloads,
        )
        if state is None:
            return None
        return _run_state_from_dapr(state)

    async def terminate_workflow(self, request: TerminateRunRequest) -> None:
        """Terminate a running workflow instance."""

        client = self._ensure_client()
        await asyncio.to_thread(
            client.terminate_workflow,
            request.instance_id,
            output=request.output,
            recursive=request.recursive,
        )

    async def pause_workflow(self, request: PauseRunRequest) -> None:
        """Suspend a running workflow instance."""

        client = self._ensure_client()
        await asyncio.to_thread(client.pause_workflow, request.instance_id)

    async def resume_workflow(self, request: ResumeRunRequest) -> None:
        """Resume a suspended workflow instance."""

        client = self._ensure_client()
        await asyncio.to_thread(client.resume_workflow, request.instance_id)

    async def raise_workflow_event(self, request: RaiseRunEventRequest) -> None:
        """Deliver an external event to a workflow instance."""

        client = self._ensure_client()
        await asyncio.to_thread(
            client.raise_workflow_event,
            request.instance_id,
            request.event_name,
            data=request.data,
        )

    async def aclose(self) -> None:
        """Close the underlying gRPC channel if one was opened.

        Safe to call without ever having issued an RPC.
        """

        client = self._client
        if client is None:
            return
        await asyncio.to_thread(client.close)
        self._client = None
