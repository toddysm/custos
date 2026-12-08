"""WF-IMPL-035 — ``run_orchestrator`` Dapr Workflow function.

The Python function the Workflow Service registers with the Dapr
Workflow runtime under the workflow name ``"custos.workflow.run"``.
Every Custos run is an instance of this function: it walks the
topologically-sorted compiled :class:`~custos_workflow.graph.model.ExecutionGraph`,
evaluates each node's ``if:`` / ``when:`` / ``unless:`` guards through
:func:`custos_cel.evaluate` against a :class:`~custos_cel.BindingScope`
derived from the per-run output bag + the workflow context's
``current_utc_datetime`` clock (Dapr-replay-safe per WF-IMPL-006),
dispatches surviving nodes through :meth:`StepHandler.execute`, and
collects outputs.

Replay safety
-------------

The Dapr Workflow runtime re-drives an orchestrator function from the
top whenever a worker re-loads its state (pod restart, host migration,
etc.). The orchestrator body MUST produce an identical dispatch
sequence on every replay or the runtime aborts the instance with a
non-determinism error. Three pieces of input pin that contract:

* The compiled graph is supplied as a JSON envelope on
  :attr:`RunInput.compiled_graph_json` and re-hydrated through
  :func:`custos_workflow.graph.serialize.from_json` on every entry —
  the orchestrator NEVER consults the Catalog Service at run time
  (design.md § Pod Restart / Dapr Replay).
* Wall-clock time is sourced exclusively from
  :class:`custos_cel.DaprWorkflowClock` (which wraps
  :attr:`WorkflowContext.current_utc_datetime`) — a guarantee that
  carries through both the CEL evaluator and any handler that
  resolves a ``now()`` call.
* Iteration uses
  :attr:`~custos_workflow.graph.model.ExecutionGraph.topological_order`,
  a tuple of step ids the compiler emits in a deterministic order
  (WF-IMPL-019).

Step-result dispatch
--------------------

The orchestrator dispatches on the four :data:`StepResult` variants:

* :class:`StepSucceeded` — write outputs into the per-run bag, advance.
* :class:`StepSkipped` — write an empty entry, advance.
* :class:`StepWaiting` — return a partial :class:`RunOutput` with
  ``status="waiting"`` so the Run Controller can suspend the workflow;
  the Step Coordinator (Phase E) owns the resume path.
* :class:`StepFailed` — short-circuit and return
  :class:`RunOutput` ``(status="failed", failed_step=..., failure_envelope=...)``.

The module-level :data:`_STEP_RESULT_VARIANTS` assertion pins the
match arms below against the union: adding a fifth variant in
:mod:`custos_workflow.runs.step_handler` without extending the
dispatch sites here trips the assertion at import time.

Replay hook
-----------

The orchestrator fires an optional :data:`ReplayHook` callback
exactly once per orchestrator entry, BEFORE the first node is
dispatched. Phase E (WF-IMPL-046) plugs the ``ReplayReconciler``
into this hook so the Step Coordinator can re-register resume
subscriptions on Dapr replay (design.md § Resume Subscription Replay
Protocol).
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Generator, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType, SimpleNamespace
from typing import TYPE_CHECKING, Any, Final, cast, get_args

import custos_cel
from custos_callctx.execution import ExecutionIdentity
from custos_cel import (
    BindingScope,
    DaprWorkflowClock,
    RunInfo,
    StepBinding,
    WorkflowInfo,
)
from custos_cel.clock import Clock

from custos_workflow._telemetry import observe_run_replay, observe_sub_orchestration
from custos_workflow.document import ApprovalStep, WorkflowStep
from custos_workflow.graph.model import (
    ExecutionGraph,
    ExecutionNode,
    PrimitiveHandler,
    StepKind,
)
from custos_workflow.graph.serialize import from_json
from custos_workflow.runs.ids import RunId
from custos_workflow.runs.model import RunStatus
from custos_workflow.runs.step_handler import (
    _STEP_RESULT_VARIANTS,
    StepExecutionContext,
    StepFailed,
    StepHandler,
    StepResult,
    StepSkipped,
    StepSucceeded,
    StepWaiting,
    WorkflowContext,
)
from custos_workflow.runs.wait import WaitStepHandler

if TYPE_CHECKING:
    # ``ActivityStepHandler`` lives under ``custos_workflow.steps``,
    # which itself transitively imports ``runs.orchestrator`` via
    # ``runs.controller`` during package initialisation. Defer the
    # import to ``TYPE_CHECKING`` so the runtime hint resolves
    # without closing the cycle; the orchestrator never instantiates
    # an :class:`ActivityStepHandler` itself — callers inject a
    # constructed instance via the ``activity_handler`` kwarg — so
    # the runtime only ever duck-types ``iter_calls`` on the
    # supplied object.
    from custos_workflow.steps.activity_step import ActivityStepHandler
    from custos_workflow.steps.resume import WaitForStepHandler
    from custos_workflow.steps.sub_orchestration import SubOrchestrationManager

__all__ = [
    "WORKFLOW_NAME",
    "ChildGraphResolver",
    "ReplayHook",
    "RunInput",
    "RunOutput",
    "make_run_orchestrator",
]


# Build-time exhaustiveness guard.
#
# Adding a fifth variant to :data:`StepResult` without extending
# :data:`_STEP_RESULT_VARIANTS` AND the dispatch in
# :func:`make_run_orchestrator` trips this assertion the moment the
# module is imported — i.e. before any orchestrator instance starts.
assert get_args(StepResult) == _STEP_RESULT_VARIANTS, (
    "StepResult union changed without updating _STEP_RESULT_VARIANTS;"
    " update run_orchestrator dispatch arms too."
)


#: Wire-stable Dapr workflow name. The Run Controller's
#: :meth:`WorkflowClient.schedule_new_workflow` call site
#: (WF-IMPL-037) passes this constant; production wiring registers
#: the function the factory below returns under this name.
WORKFLOW_NAME: Final[str] = "custos.workflow.run"


# ---------------------------------------------------------------------------
# Workflow inputs / outputs
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RunInput:
    """Inputs the ``run_orchestrator`` workflow consumes.

    The five original fields retain their shape; ``inputs`` and
    ``idempotency_key`` carry sensible defaults so tests that don't
    care about either can construct a minimal instance.

    Attributes:
        workspace_id: The owning workspace.
        workflow_version_id: The Catalog Workflow Version id this
            run was started against (frozen at start time).
        compiled_graph_json: The byte-stable JSON envelope produced
            by :func:`custos_workflow.graph.serialize.to_json`.
            Re-hydrated on every orchestrator entry — the
            orchestrator never consults the Catalog Service post-start.
        inputs: User-supplied run inputs (e.g. the values keyed off
            ``inputs.*`` in CEL expressions).
        idempotency_key: Optional client-supplied de-duplication
            key; surfaced in audit envelopes downstream. Empty
            string when not supplied.
        delivery_protocol: Persisted execution contract. Version 1 preserves
            legacy behavior; version 2 drives scoped durable waits.
        runtime_execution_id: Non-secret logical accepted-start identity,
            persisted once and never regenerated during recovery. It remains in
            accepted runtime input; Dapr may assign a different native execution
            ID. Absent on older snapshots without retry protection.
    """

    workspace_id: str
    workflow_version_id: str
    compiled_graph_json: str
    inputs: Mapping[str, Any] = field(default_factory=dict)
    idempotency_key: str = ""
    delivery_protocol: int = 1
    execution_identity: ExecutionIdentity | None = None
    runtime_execution_id: str | None = None

    def __post_init__(self) -> None:
        """Never reinterpret an unknown persisted delivery protocol during runtime replay."""
        if type(self.delivery_protocol) is not int or self.delivery_protocol not in (1, 2, 3):
            raise ValueError("unsupported workflow delivery protocol")
        if (self.delivery_protocol == 3) != (self.execution_identity is not None):
            raise ValueError("execution-aware runs require protocol 3 and a pinned identity")
        if (
            self.execution_identity is not None
            and self.execution_identity.workspace_id != self.workspace_id
        ):
            raise ValueError("execution identity belongs to another workspace")
        if self.runtime_execution_id is not None and (
            not isinstance(self.runtime_execution_id, str)
            or not self.runtime_execution_id.strip()
            or len(self.runtime_execution_id) > 64
        ):
            raise ValueError("invalid persisted runtime execution ID")

    def to_dict(self) -> dict[str, Any]:
        """Render to a JSON-serializable dict for the Dapr boundary."""

        result: dict[str, Any] = {
            "workspace_id": self.workspace_id,
            "workflow_version_id": self.workflow_version_id,
            "compiled_graph_json": self.compiled_graph_json,
            "inputs": dict(self.inputs),
            "idempotency_key": self.idempotency_key,
        }
        if self.delivery_protocol != 1:
            result["delivery_protocol"] = self.delivery_protocol
        if self.execution_identity is not None:
            result["execution_identity"] = self.execution_identity.to_dict()
        if self.runtime_execution_id is not None:
            result["runtime_execution_id"] = self.runtime_execution_id
        return result

    def model_dump(self, *, mode: str = "json") -> dict[str, Any]:
        """Use Dapr's supported model protocol rather than automatic dataclass reconstruction."""
        return self.to_dict()

    @classmethod
    def model_validate(cls, payload: Mapping[str, Any]) -> RunInput:
        """Rehydrate plain runtime input through the existing version-aware parser."""
        return cls.from_dict(payload)

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any] | SimpleNamespace) -> RunInput:
        """Reconstruct from a JSON-decoded mapping."""
        if isinstance(payload, SimpleNamespace):
            payload = vars(payload)
        return cls(
            workspace_id=str(payload["workspace_id"]),
            workflow_version_id=str(payload["workflow_version_id"]),
            compiled_graph_json=str(payload["compiled_graph_json"]),
            inputs=dict(payload.get("inputs") or {}),
            idempotency_key=str(payload.get("idempotency_key") or ""),
            delivery_protocol=payload.get("delivery_protocol", 1),
            execution_identity=(
                ExecutionIdentity.from_dict(payload["execution_identity"])
                if payload.get("execution_identity") is not None
                else None
            ),
            runtime_execution_id=payload.get("runtime_execution_id"),
        )


@dataclass(frozen=True, slots=True)
class RunOutput:
    """Output of one ``run_orchestrator`` invocation.

    :attr:`status` is the wire-stable string from
    :class:`~custos_workflow.runs.model.RunStatus` (``"succeeded"``
    or ``"failed"``), plus the transitional ``"waiting"`` sentinel
    the orchestrator returns when a :class:`StepWaiting` arm fires
    (Step Coordinator owns the resume path; full Dapr suspension
    integration lands in WF-IMPL-036+).

    Attributes:
        status: ``"succeeded"`` | ``"failed"`` | ``"waiting"``.
        outputs: Per-step output bag, keyed by step id. Each value
            is the outputs mapping the corresponding step's
            :class:`StepSucceeded` reported (or an empty mapping
            for skipped / let / waiting steps).
        failed_step: The step id that returned :class:`StepFailed`
            and short-circuited the run. ``None`` unless
            ``status == "failed"``.
        failure_envelope: The canonical error envelope the failed
            step reported (``{"kind": ..., "message": ..., ...}``).
            ``None`` unless ``status == "failed"``.
        waiting_step: The step id that returned :class:`StepWaiting`
            and suspended the run. ``None`` unless
            ``status == "waiting"``.
        waiting_reason: A short, log-safe summary of the wait
            condition (e.g. ``"timer"``, ``"event:approval"``).
            ``None`` unless ``status == "waiting"``.
    """

    status: str
    outputs: Mapping[str, Mapping[str, Any]]
    failed_step: str | None = None
    failure_envelope: Mapping[str, Any] | None = None
    waiting_step: str | None = None
    waiting_reason: str | None = None

    def model_dump(self, *, mode: str = "json") -> dict[str, Any]:
        """Serialize immutable mappings through Dapr's model protocol, not dataclass deep-copy."""
        return self.to_dict()

    @classmethod
    def model_validate(cls, payload: Mapping[str, Any]) -> RunOutput:
        """Rehydrate a valid runtime outcome while preserving the original field names."""
        if payload.get("status") not in {"succeeded", "failed", "waiting"}:
            raise ValueError("invalid workflow outcome status")
        outputs = payload.get("outputs")
        if not isinstance(outputs, Mapping) or any(
            not isinstance(key, str) or not isinstance(value, Mapping)
            for key, value in outputs.items()
        ):
            raise ValueError("workflow outputs must map step identifiers to objects")
        return cls(
            status=payload["status"],
            outputs=outputs,
            failed_step=payload.get("failed_step"),
            failure_envelope=payload.get("failure_envelope"),
            waiting_step=payload.get("waiting_step"),
            waiting_reason=payload.get("waiting_reason"),
        )

    def to_dict(self) -> dict[str, Any]:
        """Render to a JSON-serializable dict for the Dapr boundary."""

        return {
            "status": self.status,
            "outputs": {sid: dict(out) for sid, out in self.outputs.items()},
            "failed_step": self.failed_step,
            "failure_envelope": (
                dict(self.failure_envelope) if self.failure_envelope is not None else None
            ),
            "waiting_step": self.waiting_step,
            "waiting_reason": self.waiting_reason,
        }


# ---------------------------------------------------------------------------
# Replay hook
# ---------------------------------------------------------------------------


#: Callable fired exactly once per orchestrator entry, BEFORE the
#: first step is dispatched. Phase E (WF-IMPL-046) plugs the
#: ``ReplayReconciler`` Protocol into this hook so the Step
#: Coordinator can re-register resume subscriptions on Dapr replay.
#: ``None`` (the default) skips the hook entirely.
ReplayHook = Callable[[StepExecutionContext, ExecutionGraph], None]

#: Resolves a ``workflow:`` step's fully-qualified sub-workflow
#: reference (``WorkflowStep.workflow``) to the compiled child
#: :class:`~custos_workflow.graph.model.ExecutionGraph` the child Run
#: executes. WF-IMPL-093 threads this resolver through the
#: orchestrator so the ``workflow:`` inline-dispatch path can spawn a
#: child Run; the production resolver (Catalog Service lookup) is
#: wired in WF-IMPL-094. ``None`` (the default) leaves the
#: ``workflow:`` path unwired — a ``workflow:`` node then fails with a
#: structured ``step.sub_orchestration_spawn_error`` rather than
#: silently producing no child.
ChildGraphResolver = Callable[[str], ExecutionGraph]


# ---------------------------------------------------------------------------
# Gate kinds
# ---------------------------------------------------------------------------


#: ``(slot_label, skip_if_truthy, skip_reason)`` for every guard
#: kind the orchestrator evaluates. ``skip_if_truthy`` flips the
#: comparison for ``unless:`` (skip when the expression is true)
#: relative to ``if:`` / ``when:`` (skip when false).
_GATE_SLOTS: Final[tuple[tuple[str, bool, str], ...]] = (
    ("if", False, "if=false"),
    ("when", False, "when=false"),
    ("unless", True, "unless=true"),
)


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


def make_run_orchestrator(
    handler: StepHandler,
    *,
    on_replay: ReplayHook | None = None,
    expression_timeout_ms: int | None = None,
    wait_handler: WaitStepHandler | None = None,
    activity_handler: ActivityStepHandler | None = None,
    sub_orchestration_manager: SubOrchestrationManager | None = None,
    child_graph_resolver: ChildGraphResolver | None = None,
    resume_handler: WaitForStepHandler | None = None,
) -> Callable[[WorkflowContext, Any], Generator[Any, Any, RunOutput]]:
    """Build the workflow function bound to a concrete :class:`StepHandler`.

    The returned callable matches the shape Dapr's Python SDK
    expects from a generator-style workflow function:
    ``Callable[[ctx, input], Generator[Any, Any, Any]]``. Tests
    register it on a :class:`~custos_workflow.runtime.FakeWorkflowRuntime`;
    production wiring (WF-IMPL-037) registers it on the real
    :class:`~custos_workflow.runtime.WorkflowRuntime` under
    :data:`WORKFLOW_NAME`.

    The orchestrator is a Python generator function: every
    invocation returns a generator, which the Dapr runtime drives
    forward by sending it the resolved value of each task token
    the body yields. Today the body only yields when a
    :attr:`~custos_workflow.graph.model.StepKind.WAIT` node opens
    a durable timer through :class:`WaitStepHandler` (WF-IMPL-036);
    every other path returns via :class:`StopIteration` immediately
    after the topological walk completes. The generator shape is
    fixed so future kinds the Run Controller adopts inline
    (``approval:``) can land without changing the dispatch surface.

    Args:
        handler: The :class:`StepHandler` every surviving non-wait
            node is dispatched through.
        on_replay: Optional callback fired exactly once per
            orchestrator entry, BEFORE the first dispatch. Phase E
            uses this for resume-subscription re-registration.
        expression_timeout_ms: Per-call CEL evaluation budget. Defaults
            to whatever :func:`custos_cel.evaluate` picks
            (``WF_EXPR_TIMEOUT_MS`` env var or
            :data:`custos_cel.DEFAULT_TIMEOUT_MS`).
        wait_handler: Optional :class:`WaitStepHandler` override.
            Tests inject a stub to assert dispatch routing; the
            default is a stateless module-level instance that opens
            a Dapr durable timer per :attr:`WaitStep.wait`.
        activity_handler: Optional
            :class:`~custos_workflow.steps.activity_step.ActivityStepHandler`
            override. When supplied, every
            :attr:`~custos_workflow.graph.model.StepKind.ACTIVITY`
            node is dispatched via ``yield from
            activity_handler.iter_calls(...)`` (the WF-IMPL-074
            yield protocol), bypassing the generic ``handler``
            (typically :class:`StepCoordinator`) for that kind so
            each ``bind_for_step`` /
            ``schedule_activity`` call is a separately-yielded
            :data:`~custos_workflow.runtime.dapr_activities.ActivityCallToken`
            the runtime resolves as a durable Dapr activity (the
            production resolver lands in WF-IMPL-079). When
            ``None`` (the default), ACTIVITY nodes flow through
            the legacy synchronous ``handler.execute`` adapter
            and bind / schedule happen inline within the
            orchestrator generator — fine for tests but not
            durable enough for production.
        sub_orchestration_manager: Optional
            :class:`~custos_workflow.steps.sub_orchestration.SubOrchestrationManager`
            override. Every
            :attr:`~custos_workflow.graph.model.PrimitiveHandler.SUB_ORCHESTRATION`
            node (``forEach`` loop, ``workflow:`` invocation,
            ``approval:`` gate) is driven inline through this
            manager via ``yield from`` (WF-IMPL-093), mirroring the
            ``wait:`` inline path. The manager is stateless, so the
            default is a fresh module-local instance.
        child_graph_resolver: Optional
            :data:`ChildGraphResolver` that maps a ``workflow:``
            step's fully-qualified reference to the compiled child
            :class:`~custos_workflow.graph.model.ExecutionGraph`.
            Required only for graphs that contain a ``workflow:``
            node; the production Catalog-backed resolver is wired in
            WF-IMPL-094. When ``None`` and a ``workflow:`` node is
            reached, that step fails with a structured
            ``step.sub_orchestration_spawn_error``.
        resume_handler: Optional
            :class:`~custos_workflow.steps.resume.WaitForStepHandler`
            override (WF-IMPL-107). When supplied, every
            :attr:`~custos_workflow.graph.model.PrimitiveHandler.RESUME_SUBSCRIPTION`
            node (``waitFor:``) is dispatched inline through this
            handler instead of the generic ``handler`` dispatcher: the
            handler resolves the ``eventKey`` / ``selector`` / TTL and
            the orchestrator parks the run as ``status="waiting"`` via a
            :class:`StepWaiting`. The handler's full register / suspend /
            resume lifecycle and the production ``trigger_client`` /
            mirror-repository wiring land in WF-IMPL-108; until then a
            ``waitFor:`` node with no ``resume_handler`` wired flows
            through the generic dispatcher, which raises
            ``step.kind_not_implemented``.

    Returns:
        The workflow function. Its ``__name__`` is :data:`WORKFLOW_NAME`,
        so :meth:`WorkflowRuntime.register_workflow` picks up the
        Dapr workflow name automatically.
    """
    wait_dispatcher: WaitStepHandler = (
        wait_handler if wait_handler is not None else WaitStepHandler()
    )
    # Function-scope import — ``SubOrchestrationManager`` lives under
    # ``custos_workflow.steps``, which transitively imports this module
    # during package initialisation (see the ``ActivityStepHandler``
    # TYPE_CHECKING note above). Importing inside the factory defers the
    # resolution until after package init, so the runtime import never
    # closes the cycle.
    from custos_workflow.steps.errors import StepCoordinatorError
    from custos_workflow.steps.sub_orchestration import SubOrchestrationManager

    sub_dispatcher: SubOrchestrationManager = (
        sub_orchestration_manager
        if sub_orchestration_manager is not None
        else SubOrchestrationManager()
    )

    def run_orchestrator(ctx: WorkflowContext, raw: Any) -> Generator[Any, Any, RunOutput]:
        run_input = raw if isinstance(raw, RunInput) else RunInput.from_dict(raw)
        graph = from_json(run_input.compiled_graph_json)
        clock = DaprWorkflowClock(ctx)

        # Per-run output bag. One entry per visited node; empty
        # mapping for skipped / waiting / let nodes that produced no
        # outputs. The CEL scope re-reads this on every gate
        # evaluation, so downstream ``steps.<id>.outputs.*``
        # references always resolve.
        output_bag: dict[str, dict[str, Any]] = {}

        run_info = RunInfo(id=ctx.instance_id, workspace=run_input.workspace_id)
        workflow_info = WorkflowInfo(
            name=graph.metadata.workflow_name,
            version=run_input.workflow_version_id,
        )

        # Phase E hook — fire once, BEFORE the first dispatch, even
        # when there is zero work to do (so a stale-state sweep can
        # run on an empty graph). Wrapped in the WF-IMPL-044
        # ``observe_run_replay`` span so the replay-path latency is
        # observable alongside the user-facing lifecycle operations
        # in the same ``custos_workflow_run_lifecycle_call_duration_ms``
        # histogram (operation label ``replay``). The reconciler
        # MUST NOT raise per its Protocol contract, so in practice
        # this wrapper only emits ``outcome=ok`` samples; a buggy
        # reconciler that does raise still surfaces on the
        # ``internal_error`` outcome via the shared error path.
        if on_replay is not None and run_input.delivery_protocol == 1:
            with observe_run_replay():
                on_replay(_step_ctx(ctx, run_input, output_bag, clock), graph)

        nodes_by_id: dict[str, ExecutionNode] = {node.step_id: node for node in graph.nodes}

        for step_id in graph.topological_order:
            node = nodes_by_id[step_id]

            skip_reason = _evaluate_gates(
                node=node,
                run_input=run_input,
                run_info=run_info,
                workflow_info=workflow_info,
                clock=clock,
                output_bag=output_bag,
                timeout_ms=expression_timeout_ms,
            )
            if skip_reason is not None:
                # A gate excluded the step. Record an empty entry so
                # downstream references still resolve, then advance.
                output_bag[step_id] = {}
                continue

            if node.kind is StepKind.WAIT:
                # Run Controller owns ``wait:`` inline (design.md §
                # Workflow Schema: Step Kinds Handled — Wait /
                # sleep → Run Controller → Durable timer). The
                # WaitStepHandler is a generator that yields a Dapr
                # durable timer token; we re-yield it via
                # ``yield from`` so the runtime suspends the workflow
                # instance until the timer fires.
                wait_result = yield from wait_dispatcher.execute(ctx, node)
                output_bag[step_id] = copy.deepcopy(dict(wait_result.outputs))
                continue

            if node.primitive_handler is PrimitiveHandler.SUB_ORCHESTRATION:
                # Sub-Orchestration Manager owns ``forEach`` / ``workflow:``
                # / ``approval:`` inline (WF-IMPL-093), mirroring the
                # ``wait:`` path above: each manager method is a generator
                # that yields Dapr child-workflow / external-event / timer
                # tokens, so we re-drive it via ``yield from`` to suspend
                # the parent instance until those durable operations
                # resolve. The manager raises a
                # :class:`StepCoordinatorError` on a terminal step
                # failure; we translate that into the same
                # ``status="failed"`` short-circuit the
                # :class:`StepFailed` arm below produces, keeping the
                # failure envelope shape identical across both dispatch
                # surfaces.
                try:
                    sub_outputs = yield from _dispatch_sub_orchestration(
                        sub_dispatcher,
                        _step_ctx(ctx, run_input, output_bag, clock),
                        graph,
                        node,
                        step_id,
                        child_graph_resolver,
                    )
                except StepCoordinatorError as exc:
                    return RunOutput(
                        status=RunStatus.FAILED.value,
                        outputs=_frozen_output_bag(output_bag),
                        failed_step=step_id,
                        failure_envelope=MappingProxyType(dict(exc.to_dict())),
                    )
                output_bag[step_id] = copy.deepcopy(sub_outputs)
                continue

            if (
                node.primitive_handler is PrimitiveHandler.RESUME_SUBSCRIPTION
                and resume_handler is not None
            ):
                # WF-IMPL-107: Resume Subscription Manager owns
                # ``waitFor:`` inline, mirroring the ``wait:`` /
                # sub-orchestration paths above. The handler resolves
                # the eventKey / selector / TTL and signals its intent
                # to register a Trigger Service subscription and suspend
                # on the resume event; the orchestrator then parks the
                # run as ``status="waiting"`` through the
                # :class:`StepWaiting` arm below. Driving the register +
                # durable ``wait_for_external_event`` suspend / resume
                # lifecycle, plus the production ``trigger_client`` /
                # mirror-repository wiring, lands in WF-IMPL-108. A
                # ``waitFor:`` node reached without a ``resume_handler``
                # wired falls through to the generic dispatcher, which
                # raises ``step.kind_not_implemented``.
                if run_input.delivery_protocol >= 2:
                    from custos_workflow.steps.resume.durable import drive_durable_resume

                    result = yield from drive_durable_resume(
                        resume_handler, _step_ctx(ctx, run_input, output_bag, clock), graph, step_id
                    )
                else:
                    result = _dispatch_resume_subscription(
                        resume_handler,
                        _step_ctx(ctx, run_input, output_bag, clock),
                        graph,
                        step_id,
                    )
            elif node.kind is StepKind.ACTIVITY and activity_handler is not None:
                # WF-IMPL-074 yield protocol: drive the activity
                # handler's generator via ``yield from`` so every
                # ``bind_for_step`` / ``schedule_activity`` call
                # surfaces as its own yielded
                # :data:`~custos_workflow.runtime.dapr_activities.ActivityCallToken`,
                # which the runtime resolves as a durable Dapr
                # activity (production resolver: WF-IMPL-079;
                # test resolver:
                # :class:`~custos_workflow.runtime.dapr_activities.FakeDaprActivityDispatcher`
                # wired into :class:`FakeWorkflowRuntime`). The
                # generator's terminal ``return StepResult`` lands
                # as ``result`` here, so the existing exhaustive
                # dispatch arms below cover it without change.
                result = yield from activity_handler.iter_calls(
                    _step_ctx(ctx, run_input, output_bag, clock),
                    graph,
                    step_id,
                )
            else:
                result = handler.execute(
                    _step_ctx(ctx, run_input, output_bag, clock),
                    graph,
                    step_id,
                )

            # Exhaustive dispatch over StepResult. The module-level
            # ``get_args(StepResult) == _STEP_RESULT_VARIANTS``
            # assertion guarantees the four arms below cover the
            # whole union — a future fifth variant trips that guard
            # at import time so this match-block must be updated
            # before the new variant can ship.
            if isinstance(result, StepSucceeded):
                # Deep-copy at the ingest boundary so handlers that
                # retain references to the mappings/lists they emit
                # cannot mutate ``output_bag`` after the fact. This
                # is the replay-determinism guarantee for the Step
                # Coordinator boundary: every dispatch must observe
                # outputs as they were at the moment the producing
                # step completed.
                output_bag[step_id] = copy.deepcopy(dict(result.outputs))
                continue
            if isinstance(result, StepSkipped):
                output_bag[step_id] = {}
                continue
            if isinstance(result, StepWaiting):
                output_bag[step_id] = {}
                return RunOutput(
                    status="waiting",
                    outputs=_frozen_output_bag(output_bag),
                    waiting_step=step_id,
                    waiting_reason=result.reason,
                )
            if isinstance(result, StepFailed):
                return RunOutput(
                    status=RunStatus.FAILED.value,
                    outputs=_frozen_output_bag(output_bag),
                    failed_step=step_id,
                    failure_envelope=MappingProxyType(dict(result.envelope)),
                )
            # Unreachable per the module-level exhaustiveness guard,
            # but defensive in case the guard is bypassed (e.g. a
            # caller subclasses one of the variants).
            raise TypeError(  # pragma: no cover
                f"unknown StepResult variant: {type(result).__name__}"
            )

        return RunOutput(
            status=RunStatus.SUCCEEDED.value,
            outputs=_frozen_output_bag(output_bag),
        )

    run_orchestrator.__name__ = WORKFLOW_NAME
    # Surface the bound :class:`StepHandler` for introspection
    # (e.g. the WF-IMPL-057 lifespan-wiring test asserts the
    # registered orchestrator is bound to a :class:`StepCoordinator`,
    # not the default :class:`NoopStepHandler`). The attribute is a
    # one-liner read-only handle — the orchestrator function itself
    # still closes over ``handler`` so removing this attribute would
    # not change runtime behaviour.
    run_orchestrator.step_handler = handler  # type: ignore[attr-defined]
    return run_orchestrator


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _dispatch_resume_subscription(
    resume_handler: WaitForStepHandler,
    step_ctx: StepExecutionContext,
    graph: ExecutionGraph,
    step_id: str,
) -> StepResult:
    """Dispatch one ``RESUME_SUBSCRIPTION`` (``waitFor:``) node inline.

    Drives the :class:`WaitForStepHandler` generator
    (:meth:`~custos_workflow.steps.resume.WaitForStepHandler.iter_resume`)
    just far enough to learn the handler's decision, then maps it to a
    :class:`StepResult` for the orchestrator's dispatch arms:

    * The handler resolves the ``eventKey`` / ``selector`` / TTL before
      it yields its first effect. If that resolution fails the generator
      returns a :class:`StepFailed` *without yielding*, which surfaces
      here as the generator's ``StopIteration.value`` — we return it
      unchanged so the orchestrator short-circuits the run into
      ``status="failed"`` exactly like every other step failure.
    * Otherwise the handler yields its first effect (the pending-mirror
      persist), signalling it is ready to register the Trigger Service
      subscription and suspend on the resume event. We close the
      generator and park the run with a :class:`StepWaiting`. Driving
      the register + durable ``wait_for_external_event`` suspend /
      resume lifecycle (and the production ``trigger_client`` /
      mirror-repository wiring) lands in WF-IMPL-108; closing the
      generator here discards the deferred effects without running them.

    :returns: :class:`StepFailed` when the handler's resolution failed
        before any effect, otherwise :class:`StepWaiting`.
    """
    # Function-scope import — ``custos_workflow.steps.resume`` imports
    # this module transitively during package initialisation, so a
    # module-level import would close the cycle (see the
    # ``SubOrchestrationManager`` factory-scope import above).
    from custos_workflow.steps.resume import PersistMirrorCall

    gen = resume_handler.iter_resume(step_ctx, graph, step_id)
    try:
        first_effect = next(gen)
    except StopIteration as stop:
        # Resolution failed before the first effect — the generator
        # returned a StepFailed (or, defensively, some other terminal
        # StepResult). Surface it unchanged.
        return cast(StepResult, stop.value)

    # The handler resolved the wait parameters and is ready to register
    # + suspend. ``gen.close()`` raises ``GeneratorExit`` at the
    # suspended ``yield``; the handler's effect ``try`` / ``except
    # Exception`` blocks do not catch it (``GeneratorExit`` is a
    # ``BaseException``), so the generator unwinds cleanly without
    # resolving the deferred effects.
    gen.close()

    # Derive a log-safe waiting reason from the resolved event key when
    # the first effect carries it (it always does today — the pending
    # mirror persist — but the ``isinstance`` keeps the reason robust to
    # a future re-ordering of the handler's effect sequence). The event
    # key can be derived from user inputs / CEL, so sanitise control
    # characters and cap the length before interpolating it into the
    # reason to avoid log injection / noisy telemetry downstream.
    if isinstance(first_effect, PersistMirrorCall):
        reason = f"waitFor:{_sanitize_reason_token(first_effect.mirror.event_key)}"
    else:  # pragma: no cover - defensive: iter_resume persists first
        reason = f"waitFor:{step_id}"
    return StepWaiting(reason=reason)


_MAX_REASON_TOKEN_LEN: Final = 200


def _sanitize_reason_token(token: str) -> str:
    """Make a user-derived token safe to embed in a log-able reason.

    Replaces control characters (newlines, tabs, etc.) with ``?`` and
    caps the length, so a hostile or oversized event key cannot inject
    log lines or balloon telemetry when the waiting reason is emitted.
    """
    sanitized = "".join(ch if ch.isprintable() else "?" for ch in token)
    if len(sanitized) > _MAX_REASON_TOKEN_LEN:
        sanitized = sanitized[:_MAX_REASON_TOKEN_LEN] + "…"
    return sanitized


def _dispatch_sub_orchestration(
    manager: SubOrchestrationManager,
    step_ctx: StepExecutionContext,
    graph: ExecutionGraph,
    node: ExecutionNode,
    step_id: str,
    child_graph_resolver: ChildGraphResolver | None,
) -> Generator[Any, Any, dict[str, Any]]:
    """Drive one ``SUB_ORCHESTRATION`` node through the manager inline.

    Discriminates the three sub-orchestration shapes that share the
    :attr:`PrimitiveHandler.SUB_ORCHESTRATION` tag and re-drives the
    selected manager generator via ``yield from`` so its child /
    event / timer yields suspend the parent instance:

    * ``forEach`` (``node.step_source.for_each`` set or a ``forEach``
      call site present, any inner kind)
      → :meth:`SubOrchestrationManager.run_loop`. The ordered
      per-child output list is bound under a single ``results`` key so
      the step's outputs stay a mapping (``steps.<id>.outputs.results``
      is the list).
    * ``workflow:`` (:class:`WorkflowStep`) →
      :meth:`SubOrchestrationManager.run_sub_workflow`. The child
      graph is resolved through ``child_graph_resolver`` (Catalog
      wiring: WF-IMPL-094); the child run's per-step output bag binds
      directly.
    * ``approval:`` (:class:`ApprovalStep`) →
      :meth:`SubOrchestrationManager.run_approval`. The approval
      decision payload binds directly.

    :returns: The step's outputs mapping. Delivered as the generator's
        ``StopIteration.value``.

    :raises StepCoordinatorError: Any terminal sub-orchestration
        failure (loop expansion, spawn, child failure, approval
        timeout) — surfaced unchanged for the orchestrator to convert
        into a ``status="failed"`` :class:`RunOutput`.
    """
    if node.step_source.for_each is not None or "forEach" in node.call_sites:
        with observe_sub_orchestration("loop") as observation:
            loop_result = yield from manager.run_loop(step_ctx, graph, step_id)
            observation.children = len(loop_result)
        return {"results": loop_result}
    if isinstance(node.step_source, ApprovalStep):
        with observe_sub_orchestration("approval"):
            decision = yield from manager.run_approval(step_ctx, graph, step_id)
        return dict(decision)
    if isinstance(node.step_source, WorkflowStep):
        if child_graph_resolver is None:
            # The orchestrator was built without a child-graph resolver
            # (WF-IMPL-094 wires the Catalog-backed one). Fail the step
            # with the locked spawn-error kind rather than silently
            # producing no child.
            from custos_workflow.steps.errors import SubOrchestrationSpawnError

            raise SubOrchestrationSpawnError(
                f"workflow: step {step_id!r} cannot spawn a sub-workflow: "
                "no child-graph resolver is wired into the orchestrator",
                run_id=str(step_ctx.run_id),
                step_id=step_id,
            )
        child_graph = child_graph_resolver(node.step_source.workflow)
        with observe_sub_orchestration("sub_workflow") as observation:
            child_bag = yield from manager.run_sub_workflow(step_ctx, graph, step_id, child_graph)
            observation.children = 1
        return dict(child_bag)
    # Defensive: the compiler only tags forEach / workflow: / approval:
    # nodes SUB_ORCHESTRATION, so any other source is a compile-time bug.
    from custos_workflow.steps.errors import SubOrchestrationSpawnError

    raise SubOrchestrationSpawnError(  # pragma: no cover
        f"step {step_id!r} is tagged sub_orchestration but its source "
        f"{type(node.step_source).__name__} is not a forEach loop, "
        "workflow: invocation, or approval: gate",
        run_id=str(step_ctx.run_id),
        step_id=step_id,
    )


def _step_ctx(
    ctx: WorkflowContext,
    run_input: RunInput,
    output_bag: Mapping[str, Mapping[str, Any]],
    clock: Clock,
) -> StepExecutionContext:
    """Build a frozen :class:`StepExecutionContext` snapshot.

    A fresh snapshot is produced before every handler dispatch so
    the handler observes the outputs of every preceding step.

    The snapshot's outer surface is read-only: the top-level
    mapping and every per-step mapping are wrapped in
    :class:`MappingProxyType`, so handlers cannot rebind step ids
    or output keys through this view. Nested values are not deeply
    frozen, but they are deep-copies of what handlers originally
    returned (see the :class:`StepSucceeded` ingest path in
    ``run_orchestrator``), so any in-place mutation a handler
    performs on its own retained references — or on values it
    fishes out of ``ctx.outputs`` — cannot affect the orchestrator's
    ``output_bag`` or subsequent gate evaluation.
    """

    snapshot: dict[str, Mapping[str, Any]] = {
        sid: MappingProxyType(dict(out)) for sid, out in output_bag.items()
    }
    return StepExecutionContext(
        run_id=cast(RunId, ctx.instance_id),
        workspace_id=run_input.workspace_id,
        workflow_version_id=run_input.workflow_version_id,
        inputs=MappingProxyType(dict(run_input.inputs)),
        workflow_context=ctx,
        outputs=MappingProxyType(snapshot),
        clock=clock,
        delivery_protocol=run_input.delivery_protocol,
        execution_identity=run_input.execution_identity,
    )


def _evaluate_gates(
    *,
    node: ExecutionNode,
    run_input: RunInput,
    run_info: RunInfo,
    workflow_info: WorkflowInfo,
    clock: Clock,
    output_bag: Mapping[str, Mapping[str, Any]],
    timeout_ms: int | None,
) -> str | None:
    """Evaluate every ``if:`` / ``when:`` / ``unless:`` gate on ``node``.

    Returns the skip reason string (``"if=false"``,
    ``"when=false"``, or ``"unless=true"``) the moment any gate
    excludes the node; ``None`` when every gate passes (or when
    the node has no gates at all).
    """

    # Fast path: most nodes have no gates. Skip BindingScope
    # construction entirely in that case — it's the hot path.
    if not any(slot in node.call_sites for slot, _, _ in _GATE_SLOTS):
        return None

    scope = BindingScope(
        run=run_info,
        workflow=workflow_info,
        now=clock.now,
        inputs=run_input.inputs,
        steps={sid: StepBinding(out, sealed=True) for sid, out in output_bag.items()},
    )

    for slot, skip_if_truthy, reason in _GATE_SLOTS:
        call_site = node.call_sites.get(slot)
        if call_site is None:
            continue
        value = custos_cel.evaluate(
            call_site.typed_ast,
            scope,
            clock,
            timeout_ms=timeout_ms,
        )
        if bool(value) == skip_if_truthy:
            return reason
    return None


def _frozen_output_bag(
    output_bag: Mapping[str, Mapping[str, Any]],
) -> Mapping[str, Mapping[str, Any]]:
    """Wrap the orchestrator's mutable output bag for return."""

    return MappingProxyType({sid: MappingProxyType(dict(out)) for sid, out in output_bag.items()})
