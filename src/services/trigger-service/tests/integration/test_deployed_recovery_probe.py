"""Test controlled faults and evidence checks without claiming deployed certification."""

from __future__ import annotations

import importlib.util
import io
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import ModuleType, SimpleNamespace
from uuid import NAMESPACE_URL, uuid5

import pytest

from custos_trigger.clients.workflow import (
    FakeWorkflowServiceClient,
    RunRef,
    StartRunRequest,
)
from custos_trigger.pipeline.dispatch import NoopAuditSink
from custos_trigger.pipeline.reliable import ReliableDispatcher, ReliableStorage
from custos_trigger.providers import InMemoryTriggerMetadataStore


@pytest.fixture
def probe(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Load the in-container script so changed recovery contracts fail locally."""
    root = Path(__file__).resolve().parents[5]
    spec = importlib.util.spec_from_file_location(
        "deployed_receiver_recovery", root / "tests/helm/smoke/receiver_recovery.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.integration)])
def probe_dsn(request: pytest.FixtureRequest) -> str | None:
    """Reset only the explicitly selected test database before opening loop-local providers."""
    return None if request.param == "memory" else str(request.getfixturevalue("pg_dsn"))


@pytest.fixture
async def probe_store(probe_dsn: str | None) -> AsyncIterator[ReliableStorage]:
    """Run the same probe assertions against native memory and real PostgreSQL capabilities."""
    if probe_dsn is None:
        yield InMemoryTriggerMetadataStore()
    else:
        import asyncpg
        from custos_pg import PgMetadataAdapter

        async with asyncpg.create_pool(dsn=probe_dsn, min_size=1, max_size=4) as pool:
            yield PgMetadataAdapter(pool=pool)


class IdempotentClient(FakeWorkflowServiceClient):
    """Model remote calls while preserving real selection, capture and replay logic."""

    async def start_run(self, request: StartRunRequest) -> RunRef:
        """Record every send and return a distinct stable run per accepted idempotency key."""
        self.start_run_calls.append(request)
        return RunRef(
            run_id=str(uuid5(NAMESPACE_URL, request.idempotency_key or "")),
            workspace_id=request.workspace_id,
            workflow_version_id=request.workflow_version_id,
            status="queued",
        )


@pytest.mark.parametrize("scenario", ["lost_ack", "partial_success"])
async def test_probe_uses_real_receipt_engine_across_fresh_dispatchers(
    probe: ModuleType,
    probe_store: ReliableStorage,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
) -> None:
    """Exercise exact probe assertions against real retained selections, claims and replay logic."""
    store = probe_store
    client = IdempotentClient()
    opened: list[ReliableDispatcher] = []
    completed: list[str] = []

    @asynccontextmanager
    async def production() -> AsyncIterator[object]:
        """Reopen dispatchers while preserving provider state."""
        dispatcher = ReliableDispatcher(client, store, NoopAuditSink(), max_retries=0)
        opened.append(dispatcher)
        yield probe.Probe(dispatcher, store)

    async def terminal(_application: object, run_id: str) -> None:
        """Require polling of returned run handles, not invented successes."""
        assert run_id in {
            str(uuid5(NAMESPACE_URL, request.idempotency_key or ""))
            for request in client.start_run_calls
        }
        completed.append(run_id)

    monkeypatch.setattr(probe, "production", production)
    monkeypatch.setattr(probe, "completed", terminal)
    await getattr(probe, scenario)()
    assert len(opened) == (2 if scenario == "lost_ack" else 1)
    assert len(completed) == 2
    assert len(set(completed)) == (1 if scenario == "lost_ack" else 2)
    assert len(client.start_run_calls) == 2


async def test_probe_rejects_replay_that_retargets_an_existing_run(
    probe: ModuleType, probe_store: ReliableStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second apparent success with another run must fail the lost-ack certification assertion."""
    store = probe_store
    client = FakeWorkflowServiceClient()
    openings = 0

    @asynccontextmanager
    async def production() -> AsyncIterator[object]:
        """Return a different remote run after restart while preserving actual dead-letter state."""
        nonlocal openings
        openings += 1
        client.run_ref = RunRef(
            run_id="original-run" if openings == 1 else "incorrect-new-run",
            workspace_id=probe.WORKSPACE,
            workflow_version_id="version",
            status="queued",
        )
        yield probe.Probe(ReliableDispatcher(client, store, NoopAuditSink(), max_retries=0), store)

    async def terminal(_application: object, _run_id: str) -> None:
        """Exclude real runtime polling so this case isolates the immutable-result assertion."""

    monkeypatch.setattr(probe, "production", production)
    monkeypatch.setattr(probe, "completed", terminal)
    with pytest.raises(probe.RecoveryFailure, match="accepted target or real run"):
        await probe.lost_ack()


@pytest.mark.parametrize("verified", [False, True])
async def test_probe_requires_runner_verified_runtime_before_continuing(
    probe: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    verified: bool,
) -> None:
    """A stale metadata row cannot bypass the private per-run runtime-verification handshake."""
    monkeypatch.setattr(
        sys, "stdin", io.StringIO(probe.VERIFIED_PREFIX + "run\n" if verified else "")
    )
    application = probe.Probe(SimpleNamespace(), SimpleNamespace(status="succeeded"))
    if verified:
        await probe.completed(application, "run")
    else:
        with pytest.raises(probe.RecoveryFailure, match="completion was not verified"):
            await probe.completed(application, "run")
    assert capsys.readouterr().out == probe.VERIFY_PREFIX + "run\n"
