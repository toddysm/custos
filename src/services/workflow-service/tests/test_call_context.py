"""Regress Gateway trust, real public handlers and private Trigger provenance.

Actual factories, routers, controllers and local storage run against a
sidecar-free runtime; these tests do not certify deployed transport.
"""

from __future__ import annotations

import base64
import json
import time
from collections.abc import Iterator
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from custos_callctx import CallContextVerifier, InvalidCallContextError, InvalidReason, JwksCache
from custos_callctx.execution import ExecutionBinding, ExecutionBindings, ExecutionIdentity
from custos_spl.delivery_memory import MemoryDeliveryState
from custos_spl.errors import BackendUnavailable, LeaseBusy, LeaseExpired, MigrationRequired
from custos_spl.ids import WorkspaceId
from custos_spl.interfaces.delivery import DeliveryStateProvider
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import Response
from starlette.requests import Request
from starlette.responses import JSONResponse

from custos_workflow.call_context import (
    PRINCIPAL_HEADER,
    WORKSPACE_HEADER,
    CallContext,
    CallContextMiddleware,
)
from custos_workflow.clients._errors import (
    OutboundRpcDecodeError,
    OutboundRpcStatusError,
    OutboundRpcTransportError,
)
from custos_workflow.clients.trigger import FakeTriggerServiceClient
from custos_workflow.document import WorkflowDocument
from custos_workflow.providers import RunComponents, load_run_components
from custos_workflow.runs.controller import WorkflowVersion
from custos_workflow.runs.errors import RunStateConflictError
from custos_workflow.runs.ids import RunId, derive_run_id
from custos_workflow.runs.model import RunStatus
from custos_workflow.runs.public_start import PublicRunStarter
from custos_workflow.runtime._common import GetRunStateRequest, ScheduleWorkflowRequest
from custos_workflow.runtime._common import RunStatus as RuntimeRunStatus
from custos_workflow.validator.errors import WorkspaceUnauthorizedError


def test_signed_gateway_context_reaches_public_handler_without_execution_bindings(
    monkeypatch: pytest.MonkeyPatch,
    fake_run_components: RunComponents,
) -> None:
    """Public verification must not depend on activating background execution bindings."""
    import custos_workflow.app as app_module

    key = Ed25519PrivateKey.generate()
    public = base64.urlsafe_b64encode(key.public_key().public_bytes_raw()).decode().rstrip("=")

    async def fetch(url: str) -> tuple[dict[str, str], dict[str, Any]]:
        """Serve the real verifier's synthetic signing key without network I/O."""
        assert url == "http://auth/.well-known/jwks.json"
        return {}, {
            "keys": [{"kty": "OKP", "crv": "Ed25519", "kid": "unit", "x": public}],
        }

    verifier = CallContextVerifier(
        jwks_cache=JwksCache(jwks_url="http://auth/.well-known/jwks.json", fetcher=fetch)
    )
    monkeypatch.setattr(app_module, "CallContextVerifier", lambda **kwargs: verifier)
    monkeypatch.setenv("WF_AUTHZ_ENDPOINT", "http://auth")
    monkeypatch.setenv("APP_API_TOKEN", "unit-sidecar-token")
    monkeypatch.setenv("WF_GATEWAY_NAMESPACE", "custos")
    monkeypatch.delenv("CUSTOS_EXECUTION_IDENTITY_ENABLED", raising=False)
    now = int(time.time())
    token = jwt.encode(
        {
            "iss": "custos-auth",
            "aud": "custos.internal",
            "iat": now,
            "exp": now + 300,
            "jti": "unit",
            "workspaceId": "ws",
            "actingPrincipalId": "operator",
            "callerComponent": "api-gateway",
            "permissions": ["run:read"],
        },
        key,
        algorithm="EdDSA",
        headers={"kid": "unit"},
    )
    app = app_module.create_app(require_call_context=True, run_components=fake_run_components)
    assert app.state.execution_bindings is None
    with TestClient(app) as client:
        response = client.get(
            "/v1/workspaces/ws/runs",
            headers={
                "x-custos-callctx": token,
                "x-correlation-id": "unit-correlation",
                "dapr-api-token": "unit-sidecar-token",
                "dapr-caller-app-id": "api-gateway",
                "dapr-caller-namespace": "custos",
            },
        )
    assert response.status_code == 200
    assert response.json() == {"items": [], "nextCursor": None}


def _mount_echo_app(*, require_call_context: bool) -> FastAPI:
    app = FastAPI()
    app.add_middleware(CallContextMiddleware, require_call_context=require_call_context)

    @app.get("/echo")
    async def echo(request: Request) -> JSONResponse:
        ctx = request.state.call_context
        assert isinstance(ctx, CallContext)
        return JSONResponse({"workspace": ctx.workspace, "principal": ctx.principal})

    @app.get("/healthz")
    async def healthz(request: Request) -> JSONResponse:
        # Bypassed by the middleware — request.state.call_context is NOT set.
        return JSONResponse({"has_ctx": hasattr(request.state, "call_context")})

    @app.get("/readyz")
    async def readyz(request: Request) -> JSONResponse:
        return JSONResponse({"has_ctx": hasattr(request.state, "call_context")})

    return app


# ---- Dev-mode behaviour -----------------------------------------------------


def test_dev_mode_missing_headers_yield_none_context() -> None:
    app = _mount_echo_app(require_call_context=False)
    with TestClient(app) as client:
        response = client.get("/echo")
    assert response.status_code == 200
    assert response.json() == {"workspace": None, "principal": None}


def test_dev_mode_present_headers_populate_context() -> None:
    app = _mount_echo_app(require_call_context=False)
    with TestClient(app) as client:
        response = client.get(
            "/echo",
            headers={
                WORKSPACE_HEADER: "ws-42",
                PRINCIPAL_HEADER: "alice",
            },
        )
    assert response.status_code == 200
    assert response.json() == {"workspace": "ws-42", "principal": "alice"}


def test_dev_mode_partial_headers_populate_what_is_present() -> None:
    app = _mount_echo_app(require_call_context=False)
    with TestClient(app) as client:
        response = client.get("/echo", headers={WORKSPACE_HEADER: "ws-42"})
    assert response.status_code == 200
    assert response.json() == {"workspace": "ws-42", "principal": None}


# ---- Production-mode behaviour ---------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [{}, {PRINCIPAL_HEADER: "alice"}, {WORKSPACE_HEADER: "ws-42", PRINCIPAL_HEADER: "alice"}],
)
def test_required_context_without_verifier_never_falls_back_to_plain_headers(
    headers: dict[str, str],
) -> None:
    """Direct middleware users also fail closed when production verification is missing."""
    app = _mount_echo_app(require_call_context=True)
    with TestClient(app) as client:
        response = client.get("/echo", headers=headers)
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "callctx_unavailable"


# ---- Probe bypass -----------------------------------------------------------


@pytest.mark.parametrize("probe", ["/healthz", "/readyz"])
def test_probes_bypass_middleware_in_dev_mode(probe: str) -> None:
    app = _mount_echo_app(require_call_context=False)
    with TestClient(app) as client:
        response = client.get(probe)
    assert response.status_code == 200
    assert response.json() == {"has_ctx": False}


@pytest.mark.parametrize("probe", ["/healthz", "/readyz"])
def test_probes_bypass_middleware_in_production_mode(probe: str) -> None:
    app = _mount_echo_app(require_call_context=True)
    with TestClient(app) as client:
        # No headers — production mode still lets probes through.
        response = client.get(probe)
    assert response.status_code == 200
    assert response.json() == {"has_ctx": False}


# ---- Dataclass invariants ---------------------------------------------------


def test_call_context_is_frozen_dataclass() -> None:
    ctx = CallContext(workspace="ws-42", principal="alice")
    with pytest.raises(AttributeError):
        ctx.workspace = "other"  # type: ignore[misc]


def test_call_context_accepts_both_none() -> None:
    ctx = CallContext(workspace=None, principal=None)
    assert ctx.workspace is None
    assert ctx.principal is None


def _gateway_claims() -> dict[str, Any]:
    """Construct synthetic ordinary user claims, not private execution authority."""
    now = int(time.time())
    return {
        "iss": "custos-auth",
        "aud": "custos.internal",
        "iat": now,
        "exp": now + 300,
        "jti": "unit",
        "workspaceId": "ws",
        "actingPrincipalId": "operator",
        "callerComponent": "api-gateway",
        "permissions": ["run:read"],
    }


def _gateway_headers(key: Ed25519PrivateKey, claims: dict[str, Any]) -> list[tuple[str, str]]:
    """Model signed Gateway metadata plus identity supplied by its authenticated Dapr hop."""
    return [
        ("x-custos-callctx", jwt.encode(claims, key, algorithm="EdDSA", headers={"kid": "unit"})),
        ("x-correlation-id", "unit-correlation"),
        ("dapr-api-token", "unit-sidecar-token"),
        ("dapr-caller-app-id", "api-gateway"),
        ("dapr-caller-namespace", "custos"),
    ]


class _CallerCatalog:
    """Reject legacy reads and record the actual pinned identity selected by the public route."""

    def __init__(self) -> None:
        """Provide a pure Workflow, optionally kept running for cancellation checks."""
        self.calls: list[ExecutionIdentity] = []
        self.denied = False
        self.waiting = False

    async def get_workflow_version(self, workspace: str, version: str) -> WorkflowVersion:
        """Make any validator/controller unsigned lookup fail this regression immediately."""
        raise AssertionError("public execution used the legacy Catalog path")

    async def get_execution_workflow_version(
        self, workspace: str, version: str, identity: ExecutionIdentity
    ) -> WorkflowVersion:
        """Return a scoped executable or waiting Workflow, unless Catalog access is denied."""
        self.calls.append(identity)
        if self.denied:
            raise WorkspaceUnauthorizedError("execution account cannot read Catalog")
        document = WorkflowDocument.model_validate(
            {
                "apiVersion": "custos.dev/v1",
                "kind": "Workflow",
                "metadata": {"name": "public", "workspace": workspace},
                "spec": {
                    "steps": [
                        {
                            "id": "proof",
                            "waitFor": {"eventKey": "${{ 'never' }}", "ttl": "PT5M"},
                        }
                        if self.waiting
                        else {"id": "proof", "let": {"ok": "${{ true }}"}}
                    ]
                },
            }
        )
        return WorkflowVersion(version, workspace + "/public", "public", "1", document)


def _caller_bindings(*principals: str) -> ExecutionBindings:
    """Keep the background default distinct, including when a public caller lacks a binding."""
    entries = [
        ExecutionBinding(ExecutionIdentity("ws", principal, f"binding-{index}"), "secret", "token")
        for index, principal in enumerate(("background", *principals))
    ]
    return ExecutionBindings(tuple(entries), {"ws": "binding-0"})


@pytest.fixture
def caller_start(
    fake_run_components: RunComponents,
) -> Iterator[tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog]]:
    """Use actual signed routing and durable graph hydration with a sidecar-free runtime."""
    from custos_workflow.app import create_app

    catalog = _CallerCatalog()
    components = load_run_components(
        env={"WF_TRIGGER_DELIVERY_ENABLED": "true", "WF_TS_ENDPOINT": "trigger-service"},
        workflow_runtime=fake_run_components.workflow_runtime,
        lifecycle_publisher=fake_run_components.lifecycle_publisher,
        replay_reconciler=fake_run_components.replay_reconciler,
        catalog=catalog,
        metadata_store=fake_run_components.metadata_store,
    )
    components.durable_resume_client = FakeTriggerServiceClient()
    key = Ed25519PrivateKey.generate()
    public = base64.urlsafe_b64encode(key.public_key().public_bytes_raw()).decode().rstrip("=")

    async def fetch(url: str) -> tuple[dict[str, str], dict[str, Any]]:
        """Publish the actual generated key to the shared signature verifier."""
        return {}, {"keys": [{"kty": "OKP", "crv": "Ed25519", "kid": "unit", "x": public}]}

    verifier = CallContextVerifier(
        jwks_cache=JwksCache(jwks_url="http://auth/.well-known/jwks.json", fetcher=fetch)
    )
    app = create_app(
        public_execution_enabled=True,
        run_components=components,
        execution_bindings=_caller_bindings("operator"),
        call_context_verifier=verifier,
        app_api_token="unit-sidecar-token",
        gateway_namespace="custos",
        trigger_namespace="custos",
    )
    with TestClient(app) as client:
        yield client, key, components, catalog


def _start_public(
    client: TestClient,
    key: Ed25519PrivateKey,
    *,
    principal: str = "operator",
    idempotency_key: str | None = "public-key",
    extra: dict[str, Any] | None = None,
    correlation_id: str | None = None,
) -> Response:
    """Issue a real signed public POST, retaining body/key validation at the HTTP boundary."""
    claims = _gateway_claims()
    claims.update(actingPrincipalId=principal, permissions=["workflow:execute"])
    body: dict[str, Any] = {"workflowVersionId": "ws/public@1"}
    if idempotency_key is not None:
        body["idempotencyKey"] = idempotency_key
    body.update(extra or {})
    headers = _gateway_headers(key, claims)
    if correlation_id is not None:
        headers = [(name, value) for name, value in headers if name != "x-correlation-id"]
        headers.append(("x-correlation-id", correlation_id))
    response = client.post("/v1/workspaces/ws/runs", headers=headers, json=body)
    assert isinstance(response, Response)
    return response


def test_signed_public_start_pins_caller_and_never_uses_background_default(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
) -> None:
    """Public entry reaches protocol3 with the caller pin, not either unsigned Catalog lookup."""
    client, key, components, catalog = caller_start
    first = _start_public(client, key)
    assert first.status_code == 202, first.text
    assert first.json()["runId"] == derive_run_id("ws", "public-key")
    assert catalog.calls == [ExecutionIdentity("ws", "operator", "binding-1")]
    controller = components.trigger_delivery_controller
    assert controller is not None and client.portal is not None
    saved = client.portal.call(
        controller.provider.get_workflow_start, WorkspaceId("ws"), first.json()["runId"]
    )
    assert saved is not None
    snapshot = json.loads(saved.input_json)
    assert snapshot["delivery_protocol"] == 3
    assert snapshot["execution_identity"] == catalog.calls[0].to_dict()
    second = _start_public(client, key)
    assert second.status_code == 202 and second.json()["runId"] == first.json()["runId"]
    assert len(catalog.calls) == 1
    conflict = _start_public(client, key, principal="background")
    assert conflict.status_code == 409
    changed = _start_public(client, key, extra={"inputs": {"edited": True}})
    assert changed.status_code == 409
    assert len(catalog.calls) == 1


def test_signed_public_cancel_terminates_running_work_and_preserves_accepted_input(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real public handler cancels a live run using its exact signed route grant."""
    client, key, components, catalog = caller_start
    catalog.waiting = True
    started = _start_public(client, key)
    assert started.status_code == 202, started.text
    run_id = RunId(started.json()["runId"])
    assert client.portal is not None
    before_runtime = client.portal.call(
        components.workflow_client.get_workflow_state, GetRunStateRequest(str(run_id))
    )
    assert before_runtime is not None and before_runtime.status is RuntimeRunStatus.RUNNING
    provider = components.metadata_store
    assert isinstance(provider, DeliveryStateProvider)
    accepted = client.portal.call(provider.get_workflow_start, WorkspaceId("ws"), str(run_id))
    assert accepted is not None
    cancel = AsyncMock(wraps=components.run_controller.cancel_run)
    monkeypatch.setattr(components.run_controller, "cancel_run", cancel)
    claims = _gateway_claims()
    claims.update(actingPrincipalId="cancelling-operator", permissions=["run:cancel"])
    headers = [
        *_gateway_headers(key, claims),
        (WORKSPACE_HEADER, "spoofed-workspace"),
        (PRINCIPAL_HEADER, "spoofed-principal"),
    ]

    response = client.post(
        f"/v1/workspaces/ws/runs/{run_id}:cancel",
        headers=headers,
        json={"reason": "operator request"},
    )

    assert response.status_code == 202, response.text
    assert response.json()["runId"] == str(run_id)
    assert response.json()["status"] == "cancelled"
    cancel.assert_awaited_once_with(workspace_id="ws", run_id=run_id, reason="operator request")
    stored = client.portal.call(components.run_store.get_run, "ws", run_id)
    assert stored is not None and stored.status is RunStatus.CANCELLED
    assert stored.reason == "operator request"
    runtime = client.portal.call(
        components.workflow_client.get_workflow_state, GetRunStateRequest(str(run_id))
    )
    assert runtime is not None and runtime.status is RuntimeRunStatus.TERMINATED
    assert (
        client.portal.call(provider.get_workflow_start, WorkspaceId("ws"), str(run_id)) == accepted
    )
    readback = client.get(
        f"/v1/workspaces/ws/runs/{run_id}",
        headers=_gateway_headers(key, _gateway_claims()),
    )
    assert readback.status_code == 200 and readback.json()["status"] == "cancelled"


def test_signed_public_step_read_projects_the_actual_persisted_graph(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The signed read reaches the real controller and projects its stored compiled step."""
    client, key, components, _ = caller_start
    started = _start_public(client, key)
    assert started.status_code == 202, started.text
    run_id = RunId(started.json()["runId"])
    assert client.portal is not None
    before = client.portal.call(components.run_store.get_run, "ws", run_id)
    assert before is not None and before.compiled_graph is not None
    read = AsyncMock(wraps=components.run_controller.get_run)
    monkeypatch.setattr(components.run_controller, "get_run", read)
    headers = [
        *_gateway_headers(key, _gateway_claims()),
        (WORKSPACE_HEADER, "spoofed-workspace"),
        (PRINCIPAL_HEADER, "spoofed-principal"),
    ]

    response = client.get(f"/v1/workspaces/ws/runs/{run_id}/steps/proof", headers=headers)

    assert response.status_code == 200, response.text
    assert response.json() == {
        "stepId": "proof",
        "kind": "let",
        "status": "pending",
        "attempts": [],
        "startedAt": None,
        "finishedAt": None,
        "outputs": None,
    }
    read.assert_awaited_once_with(workspace_id="ws", run_id=run_id)
    assert client.portal.call(components.run_store.get_run, "ws", run_id) == before


@pytest.mark.parametrize("operation", ["cancel", "step-read"])
@pytest.mark.parametrize("rejected", ["grant", "workspace"])
def test_signed_public_cancel_and_step_read_reject_before_protected_work(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
    rejected: str,
) -> None:
    """Wrong signed grants or tenants never reach a run lookup or mutate running work."""
    client, key, components, catalog = caller_start
    catalog.waiting = True
    started = _start_public(client, key)
    assert started.status_code == 202, started.text
    run_id = RunId(started.json()["runId"])
    assert client.portal is not None
    original_lookup = components.run_store.get_run
    before = client.portal.call(original_lookup, "ws", run_id)
    assert before is not None and before.status is RunStatus.RUNNING
    lookup = AsyncMock(wraps=original_lookup)
    monkeypatch.setattr(components.run_store, "get_run", lookup)
    claims = _gateway_claims()
    if rejected == "grant":
        claims["permissions"] = ["workflow:execute"]
    else:
        claims["permissions"] = ["run:cancel" if operation == "cancel" else "run:read"]
        claims["workspaceId"] = "other-workspace"
    headers = [
        *_gateway_headers(key, claims),
        (WORKSPACE_HEADER, "ws"),
        (PRINCIPAL_HEADER, "operator"),
    ]
    path = f"/v1/workspaces/ws/runs/{run_id}"

    response = (
        client.post(path + ":cancel", headers=headers, json={"reason": "must not apply"})
        if operation == "cancel"
        else client.get(path + "/steps/proof", headers=headers)
    )

    assert response.status_code == 403, response.text
    lookup.assert_not_awaited()
    assert client.portal.call(original_lookup, "ws", run_id) == before
    runtime = client.portal.call(
        components.workflow_client.get_workflow_state, GetRunStateRequest(str(run_id))
    )
    assert runtime is not None and runtime.status is RuntimeRunStatus.RUNNING


@pytest.mark.parametrize("principals", [(), ("operator", "operator")])
def test_public_start_rejects_missing_or_ambiguous_caller_binding(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    principals: tuple[str, ...],
) -> None:
    """Even a configured background default cannot authorize an unprovisioned public caller."""
    client, key, components, catalog = caller_start
    assert isinstance(client.app, FastAPI)
    controller = components.trigger_delivery_controller
    assert controller is not None
    client.app.state.public_run_starter = PublicRunStarter(
        _caller_bindings(*principals), controller, components.start_run_validator, timedelta(days=1)
    )
    response = _start_public(client, key)
    assert response.status_code == 503
    assert catalog.calls == []


def test_public_start_keyless_requests_keep_distinct_uuid4_ids(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
) -> None:
    """Sharing durable start must not turn keyless public calls into UUIDv5 deduplicated runs."""
    client, key, _, catalog = caller_start
    first = _start_public(client, key, idempotency_key=None)
    second = _start_public(client, key, idempotency_key=None)
    assert first.status_code == second.status_code == 202
    assert first.json()["runId"] != second.json()["runId"]
    assert UUID(first.json()["runId"]).version == UUID(second.json()["runId"]).version == 4
    assert len(catalog.calls) == 2


class _PrivateMarkerError(ValueError):
    """Model a private exception type that must not escape the closed diagnostic taxonomy."""


@pytest.mark.parametrize(
    "error,status",
    [
        (ValueError("private-start-value"), 409),
        (_PrivateMarkerError("private-start-value"), 409),
        (RunStateConflictError("private-start-value"), 409),
        (OutboundRpcStatusError("private-start-value", status_code=503), 503),
        (OutboundRpcTransportError("private-start-value"), 503),
        (OutboundRpcDecodeError("private-start-value"), 503),
    ],
)
def test_public_start_failure_logs_only_its_source(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: ValueError | RunStateConflictError,
    status: int,
) -> None:
    """Emit one bounded record: upstream faults are 503, conflicts 409, private types excluded."""
    client, key, components, _ = caller_start

    async def reject(request: ScheduleWorkflowRequest) -> str:
        """Model a conflict or dependency fault containing private diagnostic data."""
        raise error

    monkeypatch.setattr(components.workflow_client, "schedule_new_workflow", reject)
    response = _start_public(client, key)
    assert response.status_code == status
    records = [row for row in caplog.records if row.name == "custos_workflow.runs.public_start"]
    assert len(records) == 1
    assert records[0].getMessage().startswith("WORKFLOW_PUBLIC_START_FAILURE ")
    record = json.loads(records[0].getMessage().split("WORKFLOW_PUBLIC_START_FAILURE ")[1])
    assert record["runId"] == str(derive_run_id("ws", "public-key"))
    assert record["phase"] == "durable-start"
    assert record["errorType"] == (
        "unrecognized" if isinstance(error, _PrivateMarkerError) else type(error).__name__
    )
    assert record["frames"][-1]["function"] == "reject"
    assert record["httpStatus"] == (503 if isinstance(error, OutboundRpcStatusError) else None)
    assert "_PrivateMarkerError" not in caplog.text
    assert "private-start-value" not in caplog.text


def test_public_start_denied_catalog_grant_never_schedules(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
) -> None:
    """Gateway start authority cannot substitute for a denied scoped downstream read."""
    client, key, components, catalog = caller_start
    catalog.denied = True
    response = _start_public(client, key)
    assert response.status_code == 403
    assert client.portal is not None
    assert (
        client.portal.call(components.run_store.get_run, "ws", derive_run_id("ws", "public-key"))
        is None
    )


def test_public_start_uncertain_schedule_logs_cause_and_preserves_acceptance(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A scheduling503 retains its source/correlation while the immutable acceptance survives."""
    client, key, components, _ = caller_start

    async def fail(request: ScheduleWorkflowRequest) -> str:
        """Fail the actual schedule seam after durable acceptance, without exposing private text."""
        raise OSError("credential=syntheticCredentialError")

    monkeypatch.setattr(components.workflow_client, "schedule_new_workflow", fail)
    correlation = "00000000-0000-5000-8000-000000000000"
    response = _start_public(client, key, correlation_id=correlation)
    assert response.status_code == 503
    records = [
        json.loads(row.getMessage().split("WORKFLOW_PUBLIC_START_FAILURE ")[1])
        for row in caplog.records
        if "WORKFLOW_PUBLIC_START_FAILURE " in row.getMessage()
    ]
    assert len(records) == 1
    assert records[0]["correlationId"] == correlation
    assert records[0]["phase"] == "durable-start"
    assert records[0]["errorType"] == "OSError"
    assert records[0]["frames"][-1]["function"] == "fail"
    assert "syntheticCredentialError" not in caplog.text
    controller = components.trigger_delivery_controller
    assert controller is not None and client.portal is not None
    assert (
        client.portal.call(
            controller.provider.get_workflow_start,
            WorkspaceId("ws"),
            derive_run_id("ws", "public-key"),
        )
        is not None
    )


def test_caller_bound_invalid_input_preserves_422_without_acceptance(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real scoped validation returns its field-level422 before durable acceptance or scheduling."""
    client, key, components, catalog = caller_start

    async def version(
        workspace: str, version_id: str, identity: ExecutionIdentity
    ) -> WorkflowVersion:
        """Return a real published integer input schema through the caller-bound Catalog seam."""
        catalog.calls.append(identity)
        document = WorkflowDocument.model_validate(
            {
                "apiVersion": "custos.dev/v1",
                "kind": "Workflow",
                "metadata": {"name": "public", "workspace": workspace},
                "spec": {
                    "inputs": {"count": {"type": "integer", "required": True}},
                    "steps": [{"id": "proof", "let": {"ok": "${{ true }}"}}],
                },
            }
        )
        return WorkflowVersion(version_id, workspace + "/public", "public", "1", document)

    monkeypatch.setattr(catalog, "get_execution_workflow_version", version)
    schedule = AsyncMock()
    monkeypatch.setattr(components.workflow_client, "schedule_new_workflow", schedule)
    response = _start_public(client, key, extra={"inputs": {"count": "not-an-integer"}})
    assert response.status_code == 422, response.text
    body = response.json()
    assert body["code"] == "workflow.validator.inputs_schema_error"
    assert body["workspaceId"] == "ws"
    assert body["validation"] == [
        {"loc": "/count", "code": "type", "message": "'not-an-integer' is not of type 'integer'"}
    ]
    assert catalog.calls == [ExecutionIdentity("ws", "operator", "binding-1")]
    schedule.assert_not_awaited()
    controller = components.trigger_delivery_controller
    assert controller is not None and client.portal is not None
    assert (
        client.portal.call(
            controller.provider.get_workflow_start,
            WorkspaceId("ws"),
            derive_run_id("ws", "public-key"),
        )
        is None
    )
    assert (
        client.portal.call(components.run_store.get_run, "ws", derive_run_id("ws", "public-key"))
        is None
    )


@pytest.mark.parametrize("field", ["executionIdentity", "permissions", "token"])
def test_public_start_rejects_forged_execution_fields(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    field: str,
) -> None:
    """The unchanged public schema cannot select another account or assert downstream grants."""
    client, key, _, catalog = caller_start
    response = _start_public(client, key, extra={field: "forged"})
    assert response.status_code == 400
    assert catalog.calls == []


def test_public_replay_retains_original_binding_when_selection_becomes_ambiguous(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
) -> None:
    """Accepted work resolves its original pin instead of selecting from edited configuration."""
    client, key, components, catalog = caller_start
    first = _start_public(client, key)
    assert first.status_code == 202
    assert isinstance(client.app, FastAPI)
    controller = components.trigger_delivery_controller
    assert controller is not None
    client.app.state.public_run_starter = PublicRunStarter(
        _caller_bindings("operator", "operator"),
        controller,
        components.start_run_validator,
        timedelta(days=1),
    )
    replay = _start_public(client, key)
    assert replay.status_code == 202 and replay.json()["runId"] == first.json()["runId"]
    assert len(catalog.calls) == 1
    assert _start_public(client, key, idempotency_key="new-key").status_code == 503


def test_public_replay_missing_original_binding_never_retargets_or_schedules(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Removing the accepted caller binding returns 503 without changing or rescheduling work."""
    client, key, components, catalog = caller_start
    assert _start_public(client, key).status_code == 202
    assert isinstance(client.app, FastAPI)
    controller = components.trigger_delivery_controller
    assert controller is not None and client.portal is not None
    run_id = derive_run_id("ws", "public-key")
    accepted = client.portal.call(controller.provider.get_workflow_start, WorkspaceId("ws"), run_id)
    assert accepted is not None
    client.app.state.public_run_starter = PublicRunStarter(
        _caller_bindings(), controller, components.start_run_validator, timedelta(days=1)
    )
    schedule = AsyncMock()
    monkeypatch.setattr(components.workflow_client, "schedule_new_workflow", schedule)

    response = _start_public(client, key)
    assert response.status_code == 503
    assert response.json()["code"] == "workflow.workflow_runtime_unavailable"
    assert len(catalog.calls) == 1
    schedule.assert_not_awaited()
    assert (
        client.portal.call(controller.provider.get_workflow_start, WorkspaceId("ws"), run_id)
        == accepted
    )


@pytest.mark.parametrize(
    "error",
    [
        BackendUnavailable("private-provider-value"),
        LeaseBusy("private-provider-value"),
        LeaseExpired("private-provider-value"),
        MigrationRequired([("private-provider-value", 1)]),
    ],
)
def test_public_start_provider_failure_prevents_acceptance_and_scheduling(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: BackendUnavailable | LeaseBusy | LeaseExpired | MigrationRequired,
) -> None:
    """Provider failures return bounded 503 diagnostics before validation or durable acceptance."""
    client, key, components, catalog = caller_start
    controller = components.trigger_delivery_controller
    assert controller is not None and client.portal is not None
    monkeypatch.setattr(controller.provider, "delivery_now", AsyncMock(side_effect=error))
    schedule = AsyncMock()
    monkeypatch.setattr(components.workflow_client, "schedule_new_workflow", schedule)

    response = _start_public(client, key)
    assert response.status_code == 503
    assert response.json()["code"] == "workflow.workflow_runtime_unavailable"
    assert catalog.calls == []
    schedule.assert_not_awaited()
    records = [row for row in caplog.records if row.name == "custos_workflow.runs.public_start"]
    assert len(records) == 1
    record = json.loads(records[0].getMessage().split("WORKFLOW_PUBLIC_START_FAILURE ")[1])
    assert record["phase"] == "retention"
    assert record["errorType"] == type(error).__name__
    assert "private-provider-value" not in caplog.text
    assert "private-provider-value" not in response.text
    run_id = derive_run_id("ws", "public-key")
    assert (
        client.portal.call(controller.provider.get_workflow_start, WorkspaceId("ws"), run_id)
        is None
    )
    assert client.portal.call(components.run_store.get_run, "ws", run_id) is None


def test_public_start_recovers_lost_runtime_ack_without_another_catalog_read(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A signed public retry recovers accepted immutable work after a lost scheduling response."""
    client, key, components, catalog = caller_start
    original = components.workflow_client.schedule_new_workflow
    calls = 0
    scheduled: list[ScheduleWorkflowRequest] = []

    async def lose_first_ack(request: ScheduleWorkflowRequest) -> str:
        """Lose the response after the real repository runtime has accepted the instance."""
        nonlocal calls
        scheduled.append(request)
        result = await original(request)
        calls += 1
        if calls == 1:
            raise OSError("synthetic response loss")
        return result

    monkeypatch.setattr(components.workflow_client, "schedule_new_workflow", lose_first_ack)
    assert _start_public(client, key).status_code == 503
    recovered = _start_public(client, key)
    assert recovered.status_code == 202
    assert recovered.json()["runId"] == derive_run_id("ws", "public-key")
    assert calls == 2 and len(catalog.calls) == 1
    assert scheduled[0].execution_id
    assert scheduled[0].execution_id == scheduled[1].execution_id
    assert scheduled[0].input == scheduled[1].input
    assert scheduled[0].input["runtime_execution_id"] == scheduled[0].execution_id


def test_public_completed_replay_survives_missing_receipt_without_scheduling(
    caller_start: tuple[TestClient, Ed25519PrivateKey, RunComponents, _CallerCatalog],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Receipt garbage collection cannot cause completed public work to execute again."""
    client, key, components, catalog = caller_start
    assert _start_public(client, key).status_code == 202
    run_id = derive_run_id("ws", "public-key")
    assert client.portal is not None
    client.portal.call(components.run_store.update_run_status, "ws", run_id, RunStatus.SUCCEEDED)
    provider = components.metadata_store
    assert isinstance(provider, MemoryDeliveryState)
    provider._delivery_rows.pop(("ws", "workflow-start", run_id))
    schedule = AsyncMock(side_effect=AssertionError("completed work was scheduled again"))
    monkeypatch.setattr(components.workflow_client, "schedule_new_workflow", schedule)
    response = _start_public(client, key)
    assert response.status_code == 202 and response.json()["runId"] == run_id
    assert response.json()["status"] == "succeeded"
    schedule.assert_not_awaited()
    assert len(catalog.calls) == 1


def _handler_entries(client: TestClient) -> int:
    """Read the typed test application's downstream-entry counter."""
    assert isinstance(client.app, FastAPI)
    entries = client.app.state.entered
    assert isinstance(entries, int)
    return entries


@pytest.fixture
def public_boundary() -> Iterator[tuple[TestClient, Ed25519PrivateKey, CallContextVerifier]]:
    """Use real signature verification and count every downstream handler entry."""
    key = Ed25519PrivateKey.generate()
    public = base64.urlsafe_b64encode(key.public_key().public_bytes_raw()).decode().rstrip("=")

    async def fetch(url: str) -> tuple[dict[str, str], dict[str, Any]]:
        """Publish only the generated public key for the real shared verifier."""
        return {}, {
            "keys": [{"kty": "OKP", "crv": "Ed25519", "kid": "unit", "x": public}],
        }

    verifier = CallContextVerifier(
        jwks_cache=JwksCache(jwks_url="http://auth/.well-known/jwks.json", fetcher=fetch)
    )
    app = FastAPI()
    app.state.entered = 0
    app.add_middleware(
        CallContextMiddleware,
        # A configured verifier must enforce trust even without the legacy flag.
        require_call_context=False,
        call_context_verifier=verifier,
        app_api_token="unit-sidecar-token",
        gateway_namespace="custos",
    )

    @app.api_route("/{path:path}", methods=["GET", "POST", "DELETE"])
    async def echo(request: Request) -> JSONResponse:
        """Expose only the identity actually accepted by the middleware."""
        app.state.entered += 1
        context = request.state.call_context
        return JSONResponse(
            {
                "workspace": context.workspace,
                "principal": context.principal,
                "executionVerified": context.execution_verified,
            }
        )

    with TestClient(app) as client:
        yield client, key, verifier


@pytest.mark.parametrize(
    "method,path,permission",
    [
        ("POST", "/v1/workspaces/ws/runs", "workflow:execute"),
        ("GET", "/v1/workspaces/ws/runs", "run:read"),
        ("GET", "/v1/workspaces/ws/runs/opaque", "run:read"),
        ("POST", "/v1/workspaces/ws/runs/opaque:cancel", "run:cancel"),
        ("GET", "/v1/workspaces/ws/runs/opaque/steps/one", "run:read"),
        ("GET", "/v1/workspaces/ws/runs/opaque/steps/one/logs", "run:read"),
    ],
)
def test_public_routes_require_their_exact_grant_and_ignore_plain_identity(
    public_boundary: tuple[TestClient, Ed25519PrivateKey, CallContextVerifier],
    method: str,
    path: str,
    permission: str,
) -> None:
    """Each public operation rejects a different grant before accepting verified identity."""
    client, key, _ = public_boundary
    claims = _gateway_claims()
    claims["permissions"] = ["trigger:admin"]
    denied = client.request(method, path, headers=_gateway_headers(key, claims))
    assert denied.status_code == 403
    assert _handler_entries(client) == 0
    claims["permissions"] = [permission]
    headers = [
        *_gateway_headers(key, claims),
        (WORKSPACE_HEADER, "spoofed-workspace"),
        (PRINCIPAL_HEADER, "spoofed-principal"),
    ]
    response = client.request(method, path, headers=headers)
    assert response.status_code == 200
    assert response.json() == {
        "workspace": "ws",
        "principal": "operator",
        "executionVerified": False,
    }
    assert _handler_entries(client) == 1


@pytest.mark.parametrize(
    "claim,value,status",
    [
        ("workspaceId", "other", 403),
        ("workspaceId", None, 403),
        ("callerComponent", "trigger-service", 403),
        ("permissions", [], 403),
        ("exp", 1, 401),
        ("aud", "other-service", 401),
        ("iss", "untrusted", 401),
        ("executionOperation", "workflow-cancel", 403),
    ],
)
def test_public_claim_rejections_precede_any_handler(
    public_boundary: tuple[TestClient, Ed25519PrivateKey, CallContextVerifier],
    claim: str,
    value: Any,
    status: int,
) -> None:
    """Invalid authority and valid-but-wrong tenant/grants never reach protected work."""
    client, key, _ = public_boundary
    claims = _gateway_claims()
    claims[claim] = value
    if claim == "executionOperation":
        claims["permissions"] = ["run:cancel"]
    response = client.get("/v1/workspaces/ws/runs", headers=_gateway_headers(key, claims))
    assert response.status_code == status
    assert _handler_entries(client) == 0


@pytest.mark.parametrize(
    "name,value,duplicate,status",
    [
        ("dapr-api-token", None, False, 401),
        ("dapr-api-token", "wrong", False, 401),
        ("dapr-api-token", "unit-sidecar-token", True, 401),
        ("dapr-caller-app-id", None, False, 403),
        ("dapr-caller-app-id", "trigger-service", False, 403),
        ("dapr-caller-app-id", "api-gateway", True, 403),
        ("dapr-caller-namespace", None, False, 403),
        ("dapr-caller-namespace", "other", False, 403),
        ("dapr-caller-namespace", "custos", True, 403),
        ("x-custos-callctx", None, False, 401),
        ("x-custos-callctx", "malformed", False, 401),
        ("x-custos-callctx", "duplicate", True, 401),
    ],
)
def test_public_header_rejections_cannot_fall_back_to_legacy_identity(
    public_boundary: tuple[TestClient, Ed25519PrivateKey, CallContextVerifier],
    name: str,
    value: str | None,
    duplicate: bool,
    status: int,
) -> None:
    """Authentication uses duplicate-preserving headers, not caller-provided identity hints."""
    client, key, _ = public_boundary
    headers = _gateway_headers(key, _gateway_claims())
    if not duplicate:
        headers = [(key, entry) for key, entry in headers if key != name]
    if value is not None:
        headers.append((name, value))
    headers += [(WORKSPACE_HEADER, "ws"), (PRINCIPAL_HEADER, "operator")]
    response = client.get("/v1/workspaces/ws/runs", headers=headers)
    assert response.status_code == status
    assert _handler_entries(client) == 0


@pytest.mark.parametrize(
    "failure,error_type,http_status",
    [
        ("status", "HTTPStatusError", 500),
        ("transport", "ConnectError", None),
        ("decode", "JSONDecodeError", None),
        ("unknown", "unrecognized", None),
    ],
)
def test_cold_jwks_failure_is_correlated_before_handler_and_recovers_without_post_retry(
    monkeypatch: pytest.MonkeyPatch,
    fake_run_components: RunComponents,
    caplog: pytest.LogCaptureFixture,
    failure: str,
    error_type: str,
    http_status: int | None,
) -> None:
    """Keep first-request key failures observable while preserving readiness and fail-closed503."""
    from custos_callctx import dapr_http

    from custos_workflow import create_app

    key = Ed25519PrivateKey.generate()
    public = base64.urlsafe_b64encode(key.public_key().public_bytes_raw()).decode().rstrip("=")
    calls: list[httpx.Request] = []
    marker = "syntheticCredentialError"
    payload = "syntheticPayloadException"

    def boundary(request: httpx.Request) -> httpx.Response:
        """Fail one actual JWKS HTTP fetch, then publish the signing key for a later GET."""
        calls.append(request)
        assert request.headers["dapr-api-token"] == marker
        if len(calls) == 1:
            if failure == "status":
                return httpx.Response(500, text=payload)
            if failure == "transport":
                raise httpx.ConnectError(payload, request=request)
            if failure == "decode":
                return httpx.Response(200, text=payload)
            raise _PrivateMarkerError(payload)
        return httpx.Response(
            200,
            json={"keys": [{"kty": "OKP", "crv": "Ed25519", "kid": "unit", "x": public}]},
        )

    factory = dapr_http.dapr_http_client

    def http_client(*, timeout: float) -> httpx.AsyncClient:
        """Retain production token scoping and default JWKS decoding over a hermetic boundary."""
        return factory(
            timeout=timeout,
            env={"DAPR_API_TOKEN": marker},
            transport=httpx.MockTransport(boundary),
        )

    monkeypatch.setattr(dapr_http, "dapr_http_client", http_client)
    verifier = CallContextVerifier(
        jwks_url="http://127.0.0.1:3500/v1.0/invoke/custos-auth/method/"
        ".well-known/jwks.json?credential=" + marker
    )
    app = create_app(
        require_call_context=True,
        call_context_verifier=verifier,
        run_components=fake_run_components,
        app_api_token="unit-sidecar-token",
        gateway_namespace="custos",
        public_execution_enabled=False,
    )
    correlation = "00000000-0000-5000-8000-000000000000"
    claims = _gateway_claims()
    claims["permissions"] = ["workflow:execute", "run:read"]
    headers = [
        (name, value) for name, value in _gateway_headers(key, claims) if name != "x-correlation-id"
    ]
    headers.append(("x-correlation-id", correlation))
    with TestClient(app) as client:
        assert client.get("/readyz").status_code == 200 and calls == []
        response = client.post(
            "/v1/workspaces/ws/runs",
            headers=headers,
            json={"workflowVersionId": payload, "inputs": {"private": marker}},
        )
        assert response.status_code == 503
        assert response.json() == {
            "error": {"code": "callctx_invalid", "detail": "public context verification failed"}
        }
        assert len(calls) == 1
        assert client.get("/readyz").status_code == 200 and len(calls) == 1
        records = [
            json.loads(record.getMessage().split("WORKFLOW_PUBLIC_START_FAILURE ", 1)[1])
            for record in caplog.records
            if "WORKFLOW_PUBLIC_START_FAILURE " in record.getMessage()
        ]
        assert len(records) == 1
        record = records[0]
        assert record["correlationId"] == correlation
        assert record["correlationUnavailable"] is False
        assert record["runId"] is None
        assert record["phase"] == "jwks"
        assert record["reason"] == "jwks_unavailable"
        assert record["responseStatus"] == 503 and record["httpStatus"] == http_status
        assert record["errorType"] == error_type
        assert 1 <= len(record["frames"]) <= 5
        assert all("/" not in frame["file"] for frame in record["frames"])
        assert marker not in caplog.text and payload not in caplog.text
        assert "_PrivateMarkerError" not in caplog.text
        assert "credential=" not in caplog.text and "http://" not in caplog.text
        assert client.get("/v1/workspaces/ws/runs", headers=headers).status_code == 200
        assert len(calls) == 2


@pytest.mark.parametrize(
    "failure,status,reason",
    [
        ("mesh", 401, "mesh_unauthenticated"),
        ("missing", 401, "missing_header"),
        ("duplicate", 401, "duplicate_header"),
        ("expired", 401, "expired"),
        ("scope", 403, "scope_denied"),
        ("route", 403, "route_denied"),
    ],
)
def test_public_auth_rejections_retain_safe_reason_before_handler(
    public_boundary: tuple[TestClient, Ed25519PrivateKey, CallContextVerifier],
    caplog: pytest.LogCaptureFixture,
    failure: str,
    status: int,
    reason: str,
) -> None:
    """Distinguish trust and scope failures without logging supplied identity or signed tokens."""
    client, key, _ = public_boundary
    claims = _gateway_claims()
    if failure == "expired":
        claims["exp"] = 1
    elif failure == "scope":
        claims["workspaceId"] = "other"
    headers = [
        (name, value) for name, value in _gateway_headers(key, claims) if name != "x-correlation-id"
    ]
    if failure in {"mesh", "missing"}:
        excluded = "dapr-api-token" if failure == "mesh" else "x-custos-callctx"
        headers = [(name, value) for name, value in headers if name != excluded]
    elif failure == "duplicate":
        headers.append(("x-custos-callctx", "syntheticCredentialError"))
    correlation = "00000000-0000-5000-8000-000000000000"
    headers.append(("x-correlation-id", correlation))
    path = "/unknown" if failure == "route" else "/v1/workspaces/ws/runs"
    response = client.get(path, headers=headers)
    assert response.status_code == status and _handler_entries(client) == 0
    records = [
        json.loads(record.getMessage().split("WORKFLOW_PUBLIC_START_FAILURE ", 1)[1])
        for record in caplog.records
        if "WORKFLOW_PUBLIC_START_FAILURE " in record.getMessage()
    ]
    assert len(records) == 1
    assert records[0]["correlationId"] == correlation
    assert records[0]["phase"] == "authentication"
    assert records[0]["reason"] == reason
    assert records[0]["responseStatus"] == status
    assert "syntheticCredentialError" not in caplog.text
    assert "unit-sidecar-token" not in caplog.text
    assert all(value not in caplog.text for name, value in headers if name == "x-custos-callctx")


@pytest.mark.parametrize(
    "correlations",
    [
        [],
        ["syntheticCredentialError"],
        [
            "00000000-0000-5000-8000-000000000000",
            "00000000-0000-5000-8000-000000000001",
        ],
    ],
)
def test_auth_diagnostics_mark_missing_invalid_or_duplicate_correlation_unavailable(
    public_boundary: tuple[TestClient, Ed25519PrivateKey, CallContextVerifier],
    caplog: pytest.LogCaptureFixture,
    correlations: list[str],
) -> None:
    """Ambiguous or unvalidated caller correlation is never copied into diagnostic records."""
    client, _, _ = public_boundary
    response = client.get(
        "/v1/workspaces/ws/runs",
        headers=[("x-correlation-id", value) for value in correlations],
    )
    assert response.status_code == 401 and _handler_entries(client) == 0
    records = [
        json.loads(record.getMessage().split("WORKFLOW_PUBLIC_START_FAILURE ", 1)[1])
        for record in caplog.records
        if "WORKFLOW_PUBLIC_START_FAILURE " in record.getMessage()
    ]
    assert len(records) == 1
    assert records[0]["correlationId"] is None
    assert records[0]["correlationUnavailable"] is True
    assert "syntheticCredentialError" not in caplog.text


def test_public_wrong_signature_and_jwks_outage_remain_distinct(
    public_boundary: tuple[TestClient, Ed25519PrivateKey, CallContextVerifier],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invalid credentials return 401; unavailable verification keys return explicit 503."""
    client, key, verifier = public_boundary
    response = client.get(
        "/v1/workspaces/ws/runs",
        headers=_gateway_headers(Ed25519PrivateKey.generate(), _gateway_claims()),
    )
    assert response.status_code == 401
    monkeypatch.setattr(
        verifier,
        "verify",
        AsyncMock(side_effect=InvalidCallContextError(InvalidReason.JWKS_UNAVAILABLE, "private")),
    )
    response = client.get(
        "/v1/workspaces/ws/runs", headers=_gateway_headers(key, _gateway_claims())
    )
    assert response.status_code == 503
    assert "private" not in response.text
    assert _handler_entries(client) == 0


@pytest.mark.parametrize(
    "method,path",
    [
        ("POST", "/internal/runs:start"),
        ("POST", "/internal/runs/opaque/steps/one:raiseEvent"),
        ("POST", "/v1/workspaces/ws/runs/opaque/steps/one"),
        ("DELETE", "/v1/workspaces/ws/runs"),
        ("GET", "/v1/workspaces/ws/runs/opaque/extra"),
    ],
)
def test_public_context_cannot_authorize_private_or_unrecognized_operations(
    public_boundary: tuple[TestClient, Ed25519PrivateKey, CallContextVerifier],
    method: str,
    path: str,
) -> None:
    """A signed public grant is not a private execution grant or a route-prefix bypass."""
    client, key, _ = public_boundary
    claims = _gateway_claims()
    claims["permissions"] = ["workflow:execute", "run:read", "run:cancel"]
    response = client.request(method, path, headers=_gateway_headers(key, claims))
    assert response.status_code == 403
    assert _handler_entries(client) == 0


@pytest.mark.parametrize(
    "operation,permission,path,expected_status",
    [
        (None, "workflow:execute", "/internal/runs:start", 403),
        ("workflow-start", "workflow:execute", "/internal/runs:start", 200),
        ("workflow-resume", "workflow:execute", "/internal/runs:start", 403),
        ("workflow-cancel", "run:cancel", "/internal/runs/root:cancel", 200),
        ("workflow-start", "workflow:execute", "/internal/runs/root:cancel", 403),
        (None, "run:cancel", "/internal/runs/root:cancel", 403),
        ("workflow-cancel", "workflow:execute", "/internal/runs/root:cancel", 401),
        ("workflow-cancel", "run:cancel", "/internal/runs:start", 403),
        ("workflow-cancel", "run:cancel", "/internal/runs:raiseEvent", 403),
    ],
)
def test_private_delivery_requires_signed_operation_provenance(
    operation: str | None, permission: str, path: str, expected_status: int
) -> None:
    """Only a valid operation-specific grant can cross its matching private boundary."""
    key = Ed25519PrivateKey.generate()
    public = base64.urlsafe_b64encode(key.public_key().public_bytes_raw()).decode().rstrip("=")

    async def fetch(url: str) -> tuple[dict[str, str], dict[str, Any]]:
        """Serve the actual signing key's public portion without a network dependency."""
        assert url == "http://auth/.well-known/jwks.json"
        return {"cache-control": "max-age=300"}, {
            "keys": [{"kty": "OKP", "crv": "Ed25519", "kid": "unit", "x": public}],
        }

    app = FastAPI()
    app.state.entered = 0
    app.add_middleware(
        CallContextMiddleware,
        require_call_context=True,
        execution_verifier=CallContextVerifier(
            jwks_cache=JwksCache(
                jwks_url="http://auth/.well-known/jwks.json",
                fetcher=fetch,
            )
        ),
        app_api_token="unit-sidecar-token",
        trigger_namespace="custos",
    )

    @app.post("/internal/{route:path}")
    async def start(request: Request) -> JSONResponse:
        """Record entry only after the actual private-delivery authentication boundary."""
        app.state.entered += 1
        context = request.state.call_context
        return JSONResponse(
            {
                "principal": context.principal,
                "workspace": context.workspace,
                "verified": context.execution_verified,
            }
        )

    now = int(time.time())
    claims: dict[str, Any] = {
        "iss": "custos-auth",
        "aud": "custos.internal",
        "iat": now,
        "exp": now + 300,
        "jti": "unit",
        "workspaceId": "ws",
        "actingPrincipalId": "executor",
        "callerComponent": "trigger-service",
        "permissions": [permission],
    }
    if operation is not None:
        claims["executionOperation"] = operation
    token = jwt.encode(claims, key, algorithm="EdDSA", headers={"kid": "unit"})
    with TestClient(app) as client:
        response = client.post(
            path,
            headers={
                "x-custos-callctx": token,
                "dapr-api-token": "unit-sidecar-token",
                "dapr-caller-app-id": "trigger-service",
                "dapr-caller-namespace": "custos",
            },
        )
    assert response.status_code == expected_status
    assert app.state.entered == int(expected_status == 200)
    if expected_status == 200:
        assert response.json() == {"principal": "executor", "workspace": "ws", "verified": True}
