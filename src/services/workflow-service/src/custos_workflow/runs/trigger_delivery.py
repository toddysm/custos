"""Version-2 Trigger delivery: durable receipts and restart-safe runtime effects.

Starts persist a logical accepted identity. Strict runtime uniqueness refuses
replacement while history is retained; native execution identity may differ.
ALREADY_EXISTS is acknowledged only after exact retained-envelope verification.
Resumes use a distinct channel per logical step and a consumer acknowledgement,
so replay of an uncertain send cannot satisfy a later same-name wait.
Opted-in caller-bound public starts share this durable primitive without
sharing private Trigger authentication. Legacy development runs retain their
existing controller path.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import uuid4

from custos_callctx.execution import ExecutionIdentity
from custos_spl.errors import ImmutableViolation
from custos_spl.ids import RunId as SplRunId
from custos_spl.ids import WorkflowId, WorkspaceId
from custos_spl.interfaces.delivery import (
    DeliveryReceipt,
    DeliveryStateProvider,
    WorkflowStart,
    delivery_fingerprint,
    resume_channel,
    resume_identity,
)
from custos_spl.interfaces.metadata_store import Run
from grpc import Call, RpcError, StatusCode

from custos_workflow.bindings.registry import ActivityTypeRegistry
from custos_workflow.compiler import RunMeta
from custos_workflow.compiler import compile as compile_workflow
from custos_workflow.graph.serialize import to_json
from custos_workflow.runs.controller import (
    LIFECYCLE_KIND_WORKFLOW_STARTED,
    LifecycleEvent,
    LifecycleEventPublisher,
    RunRef,
    WorkflowVersion,
    _WorkflowClient,
)
from custos_workflow.runs.errors import (
    RunNotFoundError,
    RunStateConflictError,
    WorkflowRuntimeUnavailableError,
)
from custos_workflow.runs.events import LifecycleEventPublishError
from custos_workflow.runs.ids import RunId, derive_run_id
from custos_workflow.runs.model import TERMINAL_STATUSES, RunStatus
from custos_workflow.runs.orchestrator import WORKFLOW_NAME, RunInput
from custos_workflow.runs.store import RunStore
from custos_workflow.runtime._common import (
    TERMINAL_STATUSES as RUNTIME_TERMINAL_STATUSES,
)
from custos_workflow.runtime._common import (
    AcceptedStartDisabledError,
    AcceptedStartUnverifiableError,
    GetRunStateRequest,
    RaiseRunEventRequest,
    ScheduleWorkflowRequest,
)
from custos_workflow.runtime._common import (
    RunStatus as RuntimeRunStatus,
)


def _unique_input_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Reject ambiguous JSON keys at every level of retained accepted input."""
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate accepted input field")
        result[key] = value
    return result


def _accepted_start_input(serialized: str) -> RunInput:
    """Decode a complete protocol-2/3 envelope without defaults, coercion or dropped fields.

    Compare the canonical original object with the wire round trip, not just
    business input. The compiled graph remains its immutable byte-stable string.
    Legacy identity absence is left to the caller's replay-unsafe guard.
    """
    payload = json.loads(serialized, object_pairs_hook=_unique_input_fields)
    if not isinstance(payload, dict) or payload.get("delivery_protocol") not in (2, 3):
        raise ValueError("accepted input requires a supported durable envelope")
    request = RunInput.from_dict(payload)
    if delivery_fingerprint(payload) != delivery_fingerprint(request.to_dict()):
        raise ValueError("accepted input is incomplete or noncanonical")
    return request


class TriggerDeliveryController:
    """Coordinate durable Trigger receipts with an existing run store and workflow runtime."""

    def __init__(
        self,
        provider: DeliveryStateProvider,
        store: RunStore,
        runtime: _WorkflowClient,
        registry: ActivityTypeRegistry,
        publisher: LifecycleEventPublisher,
    ) -> None:
        """Share production providers; never substitute an in-memory receipt store on failure."""
        self.provider, self.store, self.runtime = provider, store, runtime
        self.registry = registry
        self.publisher = publisher

    async def lookup_start(
        self,
        workspace_id: str,
        workflow_version_id: str,
        inputs: Mapping[str, Any],
        idempotency_key: str,
        retain_until: datetime,
        *,
        execution_identity: ExecutionIdentity | None = None,
    ) -> RunRef | None:
        """Recover previously validated work without Catalog or a new accepted identity.

        A matching completed receipt returns its original reference without
        scheduling; terminal run metadata can finish pending publication too.
        Other saved starts must pass strict scheduling/reconciliation, so a
        pending legacy snapshot without logical identity fails replay_unsafe.
        Neither a missing snapshot for an existing run nor a changed request
        permits a fresh start under the same key.
        """
        run_id = derive_run_id(workspace_id, idempotency_key)
        row = await self.provider.get_delivery(WorkspaceId(workspace_id), "workflow-start", run_id)
        expected = self._start_fingerprint(workflow_version_id, inputs, execution_identity)
        if row is not None and row.request_hash != expected:
            raise ImmutableViolation("trigger start key is bound to another request")
        if row is not None and row.completed:
            extended = await self.provider.reserve_delivery(
                WorkspaceId(workspace_id), "workflow-start", run_id, expected, retain_until
            )
            return self._ref(extended)
        saved = await self.provider.get_workflow_start(WorkspaceId(workspace_id), run_id)
        if saved is not None:
            if saved.request_hash != expected:
                raise ImmutableViolation("trigger start key is bound to another request")
            claim = await self.provider.reserve_delivery(
                WorkspaceId(workspace_id),
                "workflow-start",
                run_id,
                expected,
                retain_until,
                lease_seconds=30,
            )
            if claim.completed:
                return self._ref(claim)
            current = await self.store.get_run(workspace_id, run_id)
            if current is not None and current.status in TERMINAL_STATUSES:
                return await self._complete_start(saved, claim)
            return await self._schedule(saved, claim)
        if await self.store.get_run(workspace_id, run_id) is not None:
            raise RunStateConflictError(
                "replay_unsafe: existing run has no versioned start snapshot", run_id=run_id
            )
        return None

    @staticmethod
    def _start_fingerprint(
        version_id: str, inputs: Mapping[str, Any], identity: ExecutionIdentity | None
    ) -> str:
        """Bind accepted identity while preserving the exact legacy version-two request hash."""
        request: dict[str, Any] = {"workflowVersionId": version_id, "inputs": inputs}
        if identity is not None:
            request["executionIdentity"] = identity.to_dict()
        return delivery_fingerprint(request)

    @staticmethod
    def _ref(row: DeliveryReceipt) -> RunRef:
        """Decode the stored result identity, not current mutable subscription configuration."""
        if row.result_json is None:
            raise ValueError("pending delivery has no run result")
        result = json.loads(row.result_json)
        return RunRef(
            workspace_id=row.workspace_id,
            run_id=RunId(result["runId"]),
            workflow_version_id=result["workflowVersionId"],
            status=RunStatus(result["status"]),
        )

    async def start(
        self,
        workspace_id: str,
        version: WorkflowVersion,
        inputs: Mapping[str, Any],
        idempotency_key: str | None,
        retain_until: datetime,
        *,
        execution_identity: ExecutionIdentity | None = None,
        keyless_run_id: RunId | None = None,
    ) -> RunRef:
        """Persist a start atomically, retaining keyed IDs or a caller-generated keyless UUID.

        Keyless public callers supply their single request-local run ID and
        pinned identity. Private Trigger callers retain the existing keyed
        contract. The immutable snapshot survives receipt expiry.
        """
        await self.provider.check_delivery_ready()
        if keyless_run_id is not None:
            if idempotency_key is not None or execution_identity is None:
                raise ValueError("keyless start requires a pinned identity and no key")
            run_id = keyless_run_id
        else:
            if not idempotency_key:
                raise ValueError("durable start requires a key or explicit keyless run ID")
            run_id = derive_run_id(workspace_id, idempotency_key)
        if execution_identity is not None and execution_identity.workspace_id != workspace_id:
            raise ImmutableViolation("execution identity workspace does not match the run")
        fingerprint = self._start_fingerprint(version.id, inputs, execution_identity)
        claim = await self.provider.reserve_delivery(
            WorkspaceId(workspace_id),
            "workflow-start",
            str(run_id),
            fingerprint,
            retain_until,
            lease_seconds=30,
        )
        if claim.completed:
            return self._ref(claim)
        now = await self.provider.delivery_now()
        graph = compile_workflow(
            version.document,
            RunMeta(
                workspace_id=workspace_id,
                workflow_version_id=version.id,
                workflow_name=version.name,
                workflow_version_label=version.version_label,
                started_at_default=now,
            ),
            version.activity_registry or self.registry,
        )
        request = RunInput(
            workspace_id,
            version.id,
            to_json(graph),
            dict(inputs),
            idempotency_key or "",
            delivery_protocol=3 if execution_identity is not None else 2,
            execution_identity=execution_identity,
            runtime_execution_id=str(uuid4()),
        )
        saved = await self.provider.put_workflow_start(
            Run(
                WorkspaceId(workspace_id),
                SplRunId(run_id),
                WorkflowId(version.workflow_id),
                version.id,
                "queued",
                None,
                now,
                now,
            ),
            WorkflowStart(
                WorkspaceId(workspace_id), run_id, fingerprint, json.dumps(request.to_dict())
            ),
        )
        return await self._schedule(saved, claim)

    async def _schedule(self, saved: WorkflowStart, claim: DeliveryReceipt) -> RunRef:
        """Create strictly or verify retained acceptance before completing the receipt.

        Only ALREADY_EXISTS permits readback; it is never sufficient by itself.
        Invalid evidence/configuration releases the claim and returns a permanent
        conflict. Transport/read uncertainty remains retryable, never success.
        Native history retention is a prerequisite: a runtime that has forgotten
        an instance can accept creation rather than return ALREADY_EXISTS. This
        method cannot infer whether missing history was purged or never existed.
        """
        run_id = RunId(saved.run_id)
        try:
            request = _accepted_start_input(saved.input_json)
        except (ValueError, TypeError, KeyError):
            await self.provider.release_delivery(claim)
            raise RunStateConflictError(
                "replay_unsafe: accepted start payload is malformed", run_id=str(run_id)
            ) from None
        if not request.runtime_execution_id:
            await self.provider.release_delivery(claim)
            raise RunStateConflictError(
                "replay_unsafe: accepted start has no persisted runtime execution ID",
                run_id=str(run_id),
            )
        try:
            try:
                scheduled = await self.runtime.schedule_new_workflow(
                    ScheduleWorkflowRequest(
                        workflow=WORKFLOW_NAME,
                        instance_id=str(run_id),
                        input=request.to_dict(),
                        preserve_existing=True,
                        execution_id=request.runtime_execution_id,
                    )
                )
            except RpcError as exc:
                if not isinstance(exc, Call) or exc.code() != StatusCode.ALREADY_EXISTS:
                    raise
                await self._verify_accepted_start(saved, request)
                scheduled = str(run_id)
        except AcceptedStartDisabledError as exc:
            await self.provider.release_delivery(claim)
            raise RunStateConflictError(
                f"accepted_start_disabled: {exc}", run_id=str(run_id)
            ) from exc
        except RunStateConflictError:
            await self.provider.release_delivery(claim)
            raise
        except (OSError, TimeoutError, RpcError) as exc:
            await self.provider.release_delivery(claim)
            raise WorkflowRuntimeUnavailableError(
                "trigger start scheduling is uncertain; retry the same delivery",
                run_id=str(run_id),
                cause=type(exc).__name__,
            ) from exc
        if scheduled != str(run_id):
            raise WorkflowRuntimeUnavailableError(
                "runtime returned a different delivery identity", run_id=str(run_id)
            )
        return await self._complete_start(saved, claim)

    async def _verify_accepted_start(self, saved: WorkflowStart, request: RunInput) -> None:
        """Require public retained state to match the entire saved request after a duplicate.

        Never compare through the legacy defaulting parser alone. Missing state,
        unknown status, wrong instance/name, malformed or divergent envelopes are
        conflicts with fixed diagnostics, not permission to create or acknowledge.
        Native read failures use status-only diagnostics and propagate to the
        existing retryable transport mapping.
        """
        try:
            state = await self.runtime.get_workflow_state(
                GetRunStateRequest(
                    instance_id=saved.run_id, fetch_payloads=True, accepted_start=True
                )
            )
        except AcceptedStartUnverifiableError:
            raise RunStateConflictError(
                "accepted_start_unverifiable: retained runtime state is malformed",
                run_id=saved.run_id,
            ) from None
        if (
            state is None
            or state.status is RuntimeRunStatus.UNKNOWN
            or state.serialized_input is None
        ):
            raise RunStateConflictError(
                "accepted_start_unverifiable: retained runtime evidence is missing",
                run_id=saved.run_id,
            )
        if state.instance_id != saved.run_id or state.name != WORKFLOW_NAME:
            raise RunStateConflictError(
                "accepted_start_conflict: retained runtime identity differs", run_id=saved.run_id
            )
        try:
            retained = _accepted_start_input(state.serialized_input)
        except (ValueError, TypeError, KeyError):
            raise RunStateConflictError(
                "accepted_start_unverifiable: retained runtime input is malformed",
                run_id=saved.run_id,
            ) from None
        if not retained.runtime_execution_id:
            raise RunStateConflictError(
                "accepted_start_unverifiable: retained accepted identity is missing",
                run_id=saved.run_id,
            )
        if delivery_fingerprint(retained.to_dict()) != delivery_fingerprint(request.to_dict()):
            raise RunStateConflictError(
                "accepted_start_conflict: retained accepted envelope differs", run_id=saved.run_id
            )

    async def _complete_start(self, saved: WorkflowStart, claim: DeliveryReceipt) -> RunRef:
        """Acknowledge lifecycle publication without rescheduling an already-terminal run."""
        request = RunInput.from_dict(json.loads(saved.input_json))
        run_id, workspace_id = RunId(saved.run_id), str(saved.workspace_id)
        current = await self.store.get_run(workspace_id, run_id)
        if current is None:
            raise RunNotFoundError("durable run metadata is missing", run_id=str(run_id))
        if current.status is RunStatus.QUEUED:
            current = await self.store.update_run_status(workspace_id, run_id, RunStatus.RUNNING)
        try:
            await self.publisher.publish(
                LifecycleEvent(
                    kind=LIFECYCLE_KIND_WORKFLOW_STARTED,
                    workspace_id=workspace_id,
                    run_id=run_id,
                    workflow_version_id=request.workflow_version_id,
                    occurred_at=current.started_at,
                )
            )
        except LifecycleEventPublishError as exc:
            await self.provider.release_delivery(claim)
            raise WorkflowRuntimeUnavailableError(
                "workflow start event was not acknowledged; retry the same delivery",
                run_id=str(run_id),
                cause=type(exc).__name__,
            ) from exc
        result = json.dumps(
            {
                "runId": str(run_id),
                "workflowVersionId": request.workflow_version_id,
                "status": current.status.value,
            }
        )
        return self._ref(await self.provider.complete_delivery(claim, result))

    async def resume(
        self,
        workspace_id: str,
        run_id: str,
        step_id: str,
        event_name: str,
        payload: Mapping[str, Any],
        idempotency_key: str,
        retain_until: datetime,
        *,
        execution_identity: ExecutionIdentity | None = None,
    ) -> bool:
        """Submit to a versioned wait; return True only for durable consumer acknowledgement."""
        await self.provider.check_delivery_ready()
        ws = WorkspaceId(workspace_id)
        key, fingerprint = resume_identity(
            workspace_id,
            run_id,
            step_id,
            event_name,
            idempotency_key,
            payload,
            execution_identity=execution_identity.to_dict()
            if execution_identity is not None
            else None,
        )
        prior = await self.provider.get_delivery(ws, "workflow-resume", key)
        if prior is not None and prior.completed:
            await self.provider.reserve_delivery(
                ws, "workflow-resume", key, fingerprint, retain_until
            )
            return True
        mirrors = await self.provider.query_workflow_mirrors(
            ws, run_id=run_id, step_id=step_id, limit=2
        )
        if len(mirrors.items) != 1:
            if await self._completed_resume(ws, key, fingerprint, retain_until):
                return True
            if await self.store.get_run(workspace_id, RunId(run_id)) is None:
                raise RunNotFoundError(
                    "resume target does not exist in this workspace", run_id=run_id
                )
            raise RunStateConflictError(
                "replay_unsafe: wait has no unique durable mirror", run_id=run_id
            )
        from custos_workflow.steps.resume.mirror import ResumeSubscriptionMirror

        mirror = ResumeSubscriptionMirror.from_json(mirrors.items[0].payload_json)
        if (
            mirror.workspace_id != workspace_id
            or mirror.delivery_protocol != 2
            or mirror.event_key != event_name
            or mirror.expires_at <= await self.provider.delivery_now()
            or mirror.execution_identity != execution_identity
        ):
            if await self._completed_resume(ws, key, fingerprint, retain_until):
                return True
            raise RunStateConflictError(
                "replay_unsafe: wait is expired or does not match the delivery", run_id=run_id
            )
        runtime = await self.runtime.get_workflow_state(GetRunStateRequest(run_id))
        original = (
            json.loads(runtime.serialized_input) if runtime and runtime.serialized_input else None
        )
        expected_protocol = 3 if execution_identity is not None else 2
        if (
            not isinstance(original, dict)
            or original.get("delivery_protocol", 1) != expected_protocol
            or original.get("execution_identity")
            != (execution_identity.to_dict() if execution_identity is not None else None)
        ):
            raise RunStateConflictError(
                "replay_unsafe: run has no version-2 delivery contract",
                run_id=run_id,
                current_status="legacy",
                attempted_status="durable_resume",
            )
        if original.get("workspace_id") != workspace_id:
            raise RunNotFoundError("resume target does not exist in this workspace", run_id=run_id)
        if runtime is not None and runtime.status in RUNTIME_TERMINAL_STATUSES:
            acknowledged = await self.provider.get_delivery(ws, "workflow-resume", key)
            if acknowledged is not None and acknowledged.completed:
                await self.provider.reserve_delivery(
                    ws, "workflow-resume", key, fingerprint, retain_until
                )
                return True
            raise RunStateConflictError(
                "resume runtime is terminal without acknowledgement", run_id=run_id
            )
        claim = await self.provider.reserve_delivery(
            ws, "workflow-resume", key, fingerprint, retain_until, lease_seconds=30
        )
        if claim.completed:
            return True
        run = await self.store.get_run(workspace_id, RunId(run_id))
        if run is not None and run.status in TERMINAL_STATUSES:
            await self.provider.release_delivery(claim)
            raise RunStateConflictError(
                "resume target is terminal",
                run_id=run_id,
                current_status=run.status.value,
                attempted_status="durable_resume",
            )
        envelope = {
            "deliveryProtocol": 2,
            "deliveryKey": key,
            "requestHash": fingerprint,
            "idempotencyKey": idempotency_key,
            "payload": dict(payload),
        }
        try:
            await self.runtime.raise_workflow_event(
                RaiseRunEventRequest(
                    instance_id=run_id,
                    event_name=resume_channel(workspace_id, run_id, step_id, event_name),
                    data=envelope,
                )
            )
        except (OSError, TimeoutError, RpcError) as exc:
            completed = await self.provider.get_delivery(ws, "workflow-resume", key)
            if completed is not None and completed.completed:
                return True
            await self.provider.release_delivery(claim)
            raise WorkflowRuntimeUnavailableError(
                "resume delivery is uncertain; retry the same delivery",
                run_id=run_id,
                cause=type(exc).__name__,
            ) from exc
        await self.provider.mark_delivery_submitted(claim)
        return await self._completed_resume(ws, key, fingerprint, retain_until)

    async def _completed_resume(
        self,
        workspace_id: WorkspaceId,
        key: str,
        fingerprint: str,
        retain_until: datetime,
    ) -> bool:
        """Close the read/mirror-cleanup race without accepting a mismatched fingerprint."""
        completed = await self.provider.get_delivery(workspace_id, "workflow-resume", key)
        if completed is None or not completed.completed:
            return False
        await self.provider.reserve_delivery(
            workspace_id, "workflow-resume", key, fingerprint, retain_until
        )
        return True
