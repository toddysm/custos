"""Probe durable Trigger recovery using real PostgreSQL and signed deployed Workflow calls.

Run inside the disposable Trigger container. Only the test process's client
can lose an acknowledgement or reject a selected send; successful sends always
use the production Dapr client. No service configuration, tenant identity,
provider read, receipt, replay implementation or external-effect fence is
replaced. The runner verifies runtime output in the Workflow container before
acknowledging each completion over private stdin; Trigger needs no Workflow
package, new runtime endpoint or additional network permission. Reports contain
fixed scenario names, not retained requests.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

if TYPE_CHECKING:
    from custos_spl.interfaces.metadata_store import MetadataStoreProvider
    from custos_trigger.clients.workflow import (
        RaiseExternalEventRequest,
        RunRef,
        StartRunRequest,
        WorkflowServiceClient,
    )
    from custos_trigger.events import NormalizedEvent
    from custos_trigger.pipeline.match_start import StartMatch
    from custos_trigger.pipeline.reliable import ReliableDispatcher

WORKSPACE = "workspace-default"
WORKFLOW = "receiver-certification"
PREFIX = "RECEIVER_RECOVERY_EVIDENCE "
VERIFY_PREFIX = "RECEIVER_RECOVERY_VERIFY "
VERIFIED_PREFIX = "RECEIVER_RECOVERY_VERIFIED "
SCENARIOS = (
    "real-start-acknowledgement-loss-durably-captured",
    "fresh-production-provider-concurrent-replay-retains-original-run",
    "partial-remote-success-replays-only-failed-target",
)


class RecoveryFailure(RuntimeError):
    """Reject missing real effects with a fixed, payload-free probe message."""


@dataclass(frozen=True)
class Probe:
    """Borrow typed production collaborators only while their application lifespan is open."""

    reliable: ReliableDispatcher
    metadata: MetadataStoreProvider


class FaultingClient:
    """Inject one bounded send fault while delegating real successes and every resume."""

    def __init__(
        self,
        delegate: WorkflowServiceClient,
        mode: Literal["lost-ack", "reject-second", "hold-first", "observe"],
    ) -> None:
        """Borrow the production client; retain only test-private run handles and send counts."""
        self.delegate = delegate
        self.mode = mode
        self.calls = 0
        self.runs: list[str] = []
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def start_run(self, request: StartRunRequest) -> RunRef:
        """Lose the first real success response or fail the second target before transmission."""
        from custos_trigger.clients.workflow import WorkflowClientTransportError

        self.calls += 1
        if self.mode == "hold-first" and self.calls == 1:
            self.entered.set()
            await self.release.wait()
        if self.mode == "reject-second" and self.calls == 2:
            raise WorkflowClientTransportError("controlled pre-send failure")
        result = await self.delegate.start_run(request)
        self.runs.append(result.run_id)
        if self.mode == "lost-ack" and self.calls == 1:
            raise WorkflowClientTransportError("controlled lost acknowledgement")
        return result

    async def raise_external_event(
        self, run_id: str, step_id: str, request: RaiseExternalEventRequest
    ) -> None:
        """Preserve the real versioned, signed resume transport without injecting a fake response."""
        await self.delegate.raise_external_event(run_id, step_id, request)


@asynccontextmanager
async def production() -> AsyncIterator[Probe]:
    """Open and close fresh production providers in this probe process without background admission."""
    from custos_pg import PgMetadataAdapter
    from custos_trigger.app import create_app
    from custos_trigger.clients.workflow import DaprWorkflowServiceClient
    from custos_trigger.pipeline.reliable import ReliableDispatcher

    old = os.environ.get("TRIGGER_RECEIVER_WORKERS_ENABLED")
    os.environ["TRIGGER_RECEIVER_WORKERS_ENABLED"] = "false"
    try:
        app = create_app()
        async with app.router.lifespan_context(app):
            reliable = app.state.dispatcher.reliable
            if (
                not isinstance(reliable, ReliableDispatcher)
                or not isinstance(reliable.store, PgMetadataAdapter)
                or not isinstance(reliable.client, DaprWorkflowServiceClient)
                or reliable.execution_bindings is None
            ):
                raise RecoveryFailure(
                    "recovery requires real configured production collaborators"
                )
            reliable.max_retries = 0
            yield Probe(reliable, app.state.providers.metadata_store)
    finally:
        if old is None:
            del os.environ["TRIGGER_RECEIVER_WORKERS_ENABLED"]
        else:
            os.environ["TRIGGER_RECEIVER_WORKERS_ENABLED"] = old


def fixture(identifier: str, subscription: str) -> tuple[NormalizedEvent, StartMatch]:
    """Build synthetic manual intent; the real dispatcher must persist its identity before sending."""
    from custos_trigger.events import EventSource, NormalizedEvent
    from custos_trigger.models import SourceType, Subscription
    from custos_trigger.pipeline.match_start import StartMatch

    now = datetime.now(UTC)
    return (
        NormalizedEvent(
            event_id=identifier,
            kind="custom.receiver-certification",
            source=EventSource(type=SourceType.MANUAL, occurred_at=now.isoformat()),
        ),
        StartMatch(
            Subscription(
                workspace_id=WORKSPACE,
                subscription_id=subscription,
                workflow_id=WORKFLOW,
                target_workflow_version_id=f"{WORKSPACE}/{WORKFLOW}@1",
                source_type=SourceType.MANUAL,
                created_at=now,
                updated_at=now,
            )
        ),
    )


async def completed(_app: Probe, run_id: str) -> None:
    """Block until the runner verifies this run's real output in the Workflow container."""
    print(VERIFY_PREFIX + run_id, flush=True)
    async with asyncio.timeout(200):
        acknowledgement = await asyncio.to_thread(sys.stdin.readline)
    if acknowledgement != VERIFIED_PREFIX + run_id + "\n":
        raise RecoveryFailure("recovery workflow completion was not verified")


async def verify_runtime_completion(run_id: str) -> None:
    """Require SDK completion and a successful RunOutput containing the fixture's actual effect."""
    from custos_workflow.runs.orchestrator import RunOutput
    from custos_workflow.runtime._common import GetRunStateRequest, RunStatus
    from custos_workflow.runtime.dapr import WorkflowClient

    client = WorkflowClient()
    try:
        async with asyncio.timeout(180):
            while True:
                state = await client.get_workflow_state(
                    GetRunStateRequest(instance_id=run_id, fetch_payloads=True)
                )
                if state is not None and state.status == RunStatus.COMPLETED:
                    if state.instance_id != run_id or state.serialized_output is None:
                        raise RecoveryFailure("recovery runtime output is missing")
                    raw: object = json.loads(state.serialized_output)
                    if not isinstance(raw, dict):
                        raise RecoveryFailure("recovery runtime output is invalid")
                    outcome = RunOutput.model_validate(raw)
                    if (
                        outcome.status != "succeeded"
                        or outcome.outputs.get("effect", {}).get("observed") is not True
                    ):
                        raise RecoveryFailure("recovery workflow did not succeed")
                    return
                if state is not None and state.status in {
                    RunStatus.FAILED,
                    RunStatus.TERMINATED,
                }:
                    raise RecoveryFailure("recovery workflow did not succeed")
                await asyncio.sleep(1)
    finally:
        await client.aclose()


async def lost_ack() -> None:
    """Reopen real providers after an accepted remote start loses its producer acknowledgement."""
    from custos_spl.ids import WorkspaceId
    from custos_spl.interfaces.dead_letters import DeadLetterFilter
    from custos_trigger.dead_letters import DeadLetterAdmin, DeadLetterAdminError
    from custos_trigger.pipeline.dispatch import DispatchStatus

    identifier = "receiver-lost-ack-" + uuid4().hex
    event, match = fixture(identifier, identifier)
    async with production() as app:
        reliable = app.reliable
        fault = FaultingClient(reliable.client, "lost-ack")
        reliable.client = fault
        outcome = await reliable.dispatch_start(event, match)
        if outcome.status is not DispatchStatus.DEAD_LETTERED or len(fault.runs) != 1:
            raise RecoveryFailure(
                "lost real start acknowledgement was not durably captured"
            )
        page = await reliable.store.query_dead_letters(
            WorkspaceId(WORKSPACE), DeadLetterFilter(subscription_id=identifier)
        )
        if len(page.items) != 1 or page.next_cursor is not None:
            raise RecoveryFailure(
                "lost acknowledgement did not produce one scoped capture"
            )
        original = page.items[0]
        run_id = fault.runs[0]
        await completed(app, run_id)
    async with production() as restarted:
        reliable = restarted.reliable
        held = FaultingClient(reliable.client, "hold-first")
        reliable.client = held
        admin = DeadLetterAdmin(reliable)

        async def replay(actor: str) -> str:
            """Allow explicit claim contention, never mask transport, storage or contract failures."""
            try:
                return await admin.replay(WORKSPACE, original.data.entry_id, actor)
            except DeadLetterAdminError as error:
                if error.code != "trigger.replay_in_progress":
                    raise
                return "in_progress"

        first = asyncio.create_task(replay("receiver-a"))
        try:
            async with asyncio.timeout(30):
                await held.entered.wait()
                contender = await replay("receiver-b")
        finally:
            held.release.set()
            replay_outcome = await first
        if (
            replay_outcome != "replayed"
            or contender != "in_progress"
            or held.calls != 1
        ):
            raise RecoveryFailure(
                "concurrent recovery did not establish a successful replay"
            )
        current = await reliable.store.get_dead_letter(
            WorkspaceId(WORKSPACE), original.data.entry_id
        )
        if (
            current is None
            or current.status != "replayed"
            or current.result_id != run_id
            or held.runs != [run_id]
            or current.data.target != original.data.target
            or current.data.idempotency_key != original.data.idempotency_key
        ):
            raise RecoveryFailure("replay changed the accepted target or real run")
        if (
            await admin.replay(WORKSPACE, original.data.entry_id, "receiver-retry")
            != "replayed"
        ) or held.calls != 1:
            raise RecoveryFailure("terminal replay was not idempotent")
        await completed(restarted, run_id)


async def partial_success() -> None:
    """Persist a two-target event before real remote effects and recover only its failed arm."""
    from custos_spl.ids import WorkspaceId
    from custos_spl.interfaces.dead_letters import DeadLetterData, DeadLetterFilter
    from custos_trigger.dead_letters import DeadLetterAdmin
    from custos_trigger.pipeline.dispatch import DispatchStatus
    from custos_trigger.pipeline.reliable import build_start_target

    identifier = "receiver-partial-" + uuid4().hex
    event, first = fixture(identifier, identifier + "-a")
    _, second = fixture(identifier, identifier + "-b")
    async with production() as app:
        reliable = app.reliable
        delegate = reliable.client
        fault = FaultingClient(delegate, "reject-second")
        reliable.client = fault

        async def select() -> AsyncIterator[DeadLetterData]:
            """Use production snapshot construction so identities, bounds and retention are real."""
            for match in (first, second):
                request = await reliable.prepare_request(
                    event,
                    WORKSPACE,
                    match.subscription.subscription_id,
                    build_start_target(match.subscription),
                )
                if request is None:
                    raise RecoveryFailure(
                        "fresh partial-success target was already completed"
                    )
                yield request

        outcomes = await reliable.dispatch_event(event, WORKSPACE, select)
        if [outcome.status for _, outcome in outcomes] != [
            DispatchStatus.DISPATCHED,
            DispatchStatus.DEAD_LETTERED,
        ] or len(fault.runs) != 1:
            raise RecoveryFailure(
                "partial remote success did not retain both distinct outcomes"
            )
        first_run = fault.runs[0]
        observed = FaultingClient(delegate, "observe")
        reliable.client = observed
        page = await reliable.store.query_dead_letters(
            WorkspaceId(WORKSPACE),
            DeadLetterFilter(subscription_id=second.subscription.subscription_id),
        )
        if len(page.items) != 1:
            raise RecoveryFailure("failed partial target was not retained")
        admin = DeadLetterAdmin(reliable)
        if (
            await admin.replay(
                WORKSPACE, page.items[0].data.entry_id, "receiver-partial"
            )
            != "replayed"
        ):
            raise RecoveryFailure("partial target replay did not complete")
        current = await reliable.store.get_dead_letter(
            WorkspaceId(WORKSPACE), page.items[0].data.entry_id
        )
        if (
            current is None
            or current.result_id is None
            or current.result_id == first_run
            or observed.runs != [current.result_id]
        ):
            raise RecoveryFailure(
                "partial replay did not preserve distinct real target effects"
            )

        async def must_not_rematch() -> AsyncIterator[DeadLetterData]:
            """A redelivered source must reuse accepted selection, not rerun mutable matching."""
            raise RecoveryFailure("redelivery rematched an accepted source")
            yield

        retried = await reliable.dispatch_event(event, WORKSPACE, must_not_rematch)
        if (
            len(retried) != 2
            or any(
                outcome.status is not DispatchStatus.DUPLICATE for _, outcome in retried
            )
            or observed.calls != 1
        ):
            raise RecoveryFailure("redelivery did not retain original producer results")
        await completed(app, first_run)
        await completed(app, current.result_id)


async def run() -> dict[str, Any]:
    """Require every controlled recovery case before emitting exact-source partial evidence."""
    started = time.monotonic()
    await lost_ack()
    await partial_success()
    return {
        "sha": os.environ["GITHUB_SHA"],
        "phase": "recovery",
        "completedScenarios": list(SCENARIOS),
        "elapsedSeconds": round(time.monotonic() - started, 3),
        "fullReceiverCertification": False,
    }


if __name__ == "__main__":
    try:
        if len(sys.argv) == 3 and sys.argv[1] == "--verify-runtime":
            asyncio.run(verify_runtime_completion(sys.argv[2]))
            print(VERIFIED_PREFIX + sys.argv[2], flush=True)
        else:
            print(PREFIX + json.dumps(asyncio.run(run()), allow_nan=False), flush=True)
    except (RuntimeError, ValueError, OSError, TimeoutError) as error:
        print(
            "RECEIVER_RECOVERY_FAILED " + type(error).__name__,
            file=sys.stderr,
            flush=True,
        )
        sys.exit(1)
