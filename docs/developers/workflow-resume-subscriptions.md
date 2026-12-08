# Workflow Resume Subscriptions (`waitFor:`)

Last Updated: 2026-06-05

## Audience

Workflow Service contributors and Run Controller / Step Coordinator
implementers wiring the **Resume Subscription Manager** — the
sub-component that backs the `waitFor:` step kind (REQ-081), letting a
run park on an external event and resume when the Trigger Service
delivers it. Workflow *authors* only need the
[`waitFor:` schema](#the-waitfor-schema) and
[worked examples](#worked-examples) sections; the rest documents the
internal register / replay / cancel / sweep contract.

This page assumes familiarity with the
[CEL Expressions](cel-expressions.md) binding model (the `eventKey` and
`selector` are CEL tokens) and the
[Workflow Run Controller](workflow-run-controller.md) replay-determinism
contract.

## Cross-references

- Design: [`design/components/workflow-service/design.md` § Operation:
  Step Resume on External
  Event](../../design/components/workflow-service/design.md) — the
  canonical, locked contract, including the **Resume Subscription
  Replay Protocol**.
- Implementation plan:
  [`design/components/workflow-service/implementation-plan-resume-subscription-manager.md`](../../design/components/workflow-service/implementation-plan-resume-subscription-manager.md).
- Architecture:
  [`design/architecture/components.md`](../../design/architecture/components.md)
  — COMP-003 (Workflow Service) and COMP-004 (Trigger Service).
- Step error taxonomy:
  [Workflow Step Coordinator § error
  taxonomy](workflow-step-coordinator.md).

## Overview

A `waitFor:` step suspends its run until a named external event
arrives. The Resume Subscription Manager is the WF-side half of that
contract; the [Trigger Service](../../design/architecture/components.md)
(COMP-004) is the event broker. Because the Workflow Service runs on
Dapr Workflow — whose orchestrator code is **replayed** from an event
history on every resume — the manager is built around a durable
*mirror* row and an idempotent replay protocol so that re-entrant
execution never double-registers or loses a subscription.

The manager has four collaborators, each a separately testable unit:

| Collaborator | Role |
|---|---|
| `WaitForStepHandler` | Drives one `waitFor:` step: persist mirror → register with Trigger Service → park on the external event → on resume, cancel + delete the mirror. |
| `ResumeSubscriptionReplayReconciler` | On every orchestrator replay, re-registers each open mirror (idempotently) and reconciles divergence / TTL-expiry. |
| `ResumeSubscriptionCanceller` | On step or run terminal transition, cancels every open subscription and deletes the mirror rows. |
| `ResumeSubscriptionTtlSweeper` | Background task that garbage-collects mirror rows whose TTL has expired. |

All four share one `ResumeSubscriptionMirrorRepository` and one
`TriggerServiceClient` instance, wired together in
[`providers.py`](../../src/services/workflow-service/src/custos_workflow/providers.py).

> **Status.** Legacy protocol-1 execution retains its previous placeholder behavior.
> The opt-in version-2 path drives the complete durable wait lifecycle through
> [`durable.py`](../../src/services/workflow-service/src/custos_workflow/steps/resume/durable.py):
> mirror persistence, authenticated registration, durable suspension, receipt
> acknowledgement, cancellation and cleanup. Mirrors and immutable runtime inputs
> use PostgreSQL metadata revision 8 rather than process-local maps.
> `WF_TRIGGER_DELIVERY_ENABLED` defaults to `false`. Scoped registration still
> fails closed until the Workflow caller verifier and upgraded-writer gate are
> configured. Production activation and deployed-runtime certification remain
> the rollout/integration items; component tests are not a deployed certification.
> See the [durable dispatch contract](trigger-api.md#durable-dispatch-and-replay-opt-in).

The chosen delivery protocol is persisted in each run's input. Version-2
registrations carry an explicit workspace even for internal events; a live or
expired registration cannot be rebound to another protocol. Resume channel names
bind workspace/run/step/event identity, so a delayed duplicate cannot consume a
later wait with the same user-facing event name. The consumer verifies and
acknowledges the original receipt before binding payload outputs.

New internal requests opt into `deliveryProtocol: 2` with their original
`idempotencyKey` and an aware `retainUntil` timestamp. Protocol-1 envelopes omit
these fields and keep their original serialization/normalization. A version-2
event name preserves its exact resolved whitespace and case. Legacy runs are
not automatically migrated; unsafe replay is refused explicitly.

The worker activity bridge executes pooled asynchronous clients on their owning
application event loop rather than creating a new loop in each worker thread.
The tested Dapr Python SDK range is 1.18.x: the supported `reuse_id_policy`
parameter uses policy types from that SDK's bundled durable-task module, which
is not re-exported publicly. The minor-version bound and adapter tests protect
this dependency seam. Runtime input/output models use the SDK's model
serialization protocol, including compatibility with older decoded inputs.

Durable waits report `step.resume_wait_expired` at their persisted deadline and
`step.resume_delivery_failed` when an event cannot be validated or durably
acknowledged. Both preserve the standard structured step-error envelope.
Transient acknowledgement failures do not terminate a wait after consumption:
the worker retries through durable timers with a capped 60-second backoff and
an observable pending status. Submission and consumer completion are distinct
receipt states. Timeout and rejected envelopes execute durable
cancellation/deletion instead of relying on the legacy in-memory sweeper.
Exhausted setup retries also clean up possibly accepted mirror writes and
registrations before completing the failed step.
The opaque `custos.resume.v2.` event-channel namespace is reserved
case-insensitively; legacy direct delivery cannot inject an event into it.
Version-2 resume uses the fixed internal `runs:raiseEvent` method, carrying
opaque `runId` and `stepId` values in JSON. Child addresses such as
`parent/invoke/workflow` retain their identity without putting encoded
separators into method paths rejected by secure Dapr runtimes.

### Deterministic registration time and failure evidence

The handler derives `registeredAt` and the persisted deadline from the existing
[`DaprWorkflowClock`](../../src/libs/custos-cel/src/custos_cel/clock.py), not the
SDK's raw `current_utc_datetime`. The tested SDK can decode UTC history time as
a naive datetime. Using that value directly violates the mirror's awareness
guard before the first persistence activity. The clock attaches UTC while
retaining the history time; `PT5M` still expires exactly 300 seconds later.
Do not replace it with wall-clock time, remove mirror validation or globally
modify SDK timestamps. The
[actual-SDK regression](../../src/services/workflow-service/tests/runs/test_orchestrator_resume.py)
checks first persistence, history replay and the unchanged execution pin without
opening RPC channels. This is local causal evidence, not deployed certification.

#### Choose the correct evidence

The [deployment smoke workflow](../../.github/workflows/deploy-smoke.yml)
uploads existing safe reports as `runtime-smoke-evidence` before owned cleanup,
including on failure. Download the artifact from the **exact run and attempt**,
not an unrelated green run:

1. Open the approved Actions run and select the approved attempt. Confirm its
   tested source and inspect that attempt's evidence-upload job log.
2. Record the `runtime-smoke-evidence` artifact ID and download link emitted by
   that upload. Follow that exact artifact's link, saving and extracting it into
   a new directory owned by this investigation.
3. If the upload did not produce an artifact ID/link, or that artifact has expired
   or been deleted, stop and record the missing evidence. Do not substitute an
   earlier attempt's artifact with the same name.
4. Compare the downloaded reports' tested source and hashes with the retained
   checkpoint, and retain the run ID, attempt and artifact ID together.

[`gh run download`](https://cli.github.com/manual/gh_run_download) selects a run
and artifact name, not an attempt. Reruns share the run ID, so name-based download
cannot establish which attempt uploaded the evidence. Artifact metadata includes
the run ID and source SHA but no attempt number; the approved attempt's upload
log supplies that association.

Preserve artifact identity, report hashes and tested source
before the artifact expires under the repository's Actions retention policy.
The upload step warns if no files exist; an upload warning or missing file is
not successful verification.

| Report | Meaning when present |
|---|---|
| `runtime-evidence.json` | Successful scheduler/dependency readiness, not public lifecycle or receiver certification. |
| `runtime-readiness-diagnostics.json` | Failed readiness probe and safe collection evidence. |
| `public-workflow-evidence.json` | Completed ordinary public lifecycle, live wait and signed cancellation proof. |
| `public-workflow-diagnostics.json` | Failure in the ordinary lifecycle/cancellation proof; inspect `failedPhase` and collection gaps. |
| `controlled-failure-evidence.json` | Successful verification of the deliberately failed wait, not a cancellation outcome or historical-503 correction. |
| `controlled-failure-diagnostics.json` | Diagnostics for the separate controlled proof, including its expected failed step or a failed proof attempt. |

When `failedPhase` is `runtime-start-recovery`, inspect `recoveryProbeFailure`
for the exec exit code and exact-source correlation:

- `operation` identifies a fixed stage, `waiting` or `recovery` instance role,
  instance ID and UTC start/failure window. Concurrent calls annotate their own
  original exception; diagnostics do not retry or replace the failing operation.
- Each exception includes an allowlisted native `grpcStatus` (or `null` for
  non-gRPC exceptions or when gRPC itself cannot be imported), up to four
  relevant probe/application frames plus the
  deepest frame, and explicit `framesTruncated`. At most five exceptions are
  retained, with `chainTruncated` identifying an incomplete chain.
- `podName` identifies the actual tested-image probe pod, not an arbitrary
  deployment replica. `recoverySidecarDiagnostics` reads only its Dapr sidecar,
  reading forward from the failed operation's start, bounded to the first
  64 KiB and then the first 200 lines locally, rather than a tail of newer
  logs that could discard the failure window. It retains up
  to five known gRPC status enums whose log line contains the exact instance
  ID and a timestamp in the operation window (with five seconds of delivery
  tolerance after failure).

Sidecar `captured` records are correlated diagnostic candidates, not a causal
server explanation. Standard `code = CamelCase` gRPC text is supported; other
formats, missing instance/time matches, absent operation/pod identity and failed
collection are explicitly `uncorrelated` or `unavailable`, with a fixed reason
and safe collection-error type where applicable. These gaps must not be inferred
as transport, authentication or duplicate-instance causes. `no-status-match`
means an instance/time-matched line has no recognized status, including ordinary
non-error lines; it does not assert an unsupported log format. A missing gRPC
import still produces the native import-error record and failing child exit.

Messages, request payloads, metadata, locals, source text and private stdout/stderr
are excluded; unknown status values are never copied. Collection happens before
the existing owned cleanup, without changing its lifetime or acceptance gates.
`exec-exit` or `invalid-record` explicitly means no valid causal record was
retained; neither category nor a diagnostic record is recovery-success evidence.
Local tests use an actual failing gRPC server and the installed SDK through the
CLI/exec/artifact path; this verifies diagnostic plumbing, not deployed recovery.

The controlled step runs after the ordinary lifecycle step. If an earlier step
fails, the controlled step can be skipped and its files absent. Conversely, a
green controlled proof deliberately retains `diagnosticOnly: true` and
`lifecycleProofFailed: true` for the injected run. Those fields do not turn the
ordinary lifecycle proof or overall job into a failure. Keep both diagnostic
filenames separate; neither may overwrite the other.

#### Correlate a failed proof

For a failed deployed proof:

1. Retain `runtime-smoke-evidence` before the disposable cluster is removed.
   If scheduler readiness fails before public execution, inspect
   `runtime-readiness-diagnostics.json` instead: it records the tested SHA,
   command exit code and a closed exec/probe failure category. The single
   trusted HTTPS check distinguishes configuration, TLS, timeout, transport,
   HTTP status and invalid response failures without retaining response bodies,
   environment values, URLs or exception messages. It does not retry readiness
   or the public POST.
   Current and previous ARM logs are collected even when Kubernetes reports
   the Pod Ready; raw log lines are not retained.
   `serviceLogs` also retains validated `ARM_READINESS_FAILURE` records as
   `componentFailures`: a closed component/reason/type, numeric upstream status,
   at most five source frames, `startup`/`readiness` phase and an opaque probe-cycle ID.
   Components cover metadata/schema checks, artifacts, execution authorization,
   Catalog/Connector readiness and Kubernetes Job/Pod reads. Readiness rejections
   distinguish a closed lifecycle gate, missing scheduler and failed dependency
   cycle. Member failures are logged **before** concurrent errors are grouped;
   sibling cancellation alone is not a component failure.
   Secret resolution and Auth exchange share the `execution-authorization`
   boundary: the existing client deliberately sanitizes their errors, so this
   label does not distinguish those two operations or recover hidden status.
   Cycles are independent, and previous-instance records are historical;
   neither source-only locations nor an unrelated cycle proves the active
   HTTP request's cause. A group deadline without a member failure does not
   identify a failed component. Collection requests each stream's last 200 lines,
   capped at the **first** 32 KiB of that tail. `logByteLimitReached` marks a
   sample that may omit the newest lines; an unterminated final line at the cap
   is discarded so it cannot invalidate earlier complete records. Log-only
   replacement decoding tolerates a cap inside a UTF-8 character; other
   command consumers still decode strictly.
   The last 50 component records **within that sample** are retained.
   `componentFailuresTruncated` marks either the byte cap or the 50-record cap;
   it does not claim that the newest records in the original stream survived.
   Other invalid or oversized retained records still fail collection explicitly.
   No private error
   text, resource names, endpoints, payloads or credentials are retained.
   Missing previous logs and other collection errors remain explicit in
   `collectionErrors`; diagnostic-only output is never readiness success.
   If artifact writing fails, the same sanitized report remains in the runner
   log with an explicit artifact error; the original probe failure still fails
   verification.
   The success-only `runtime-evidence.json` contract is unchanged.
   Inspect `public-workflow-diagnostics.json` for the tested SHA, `failedPhase`,
   `publicRequests`, `dependencyFailures`, `candidateRuns`, `terminalRuns`,
   `causalFailures` and `collectionErrors`.
   `candidateRuns` may have `status: null`: an accepted identity or runtime
   metadata observation is **not** a public terminal observation.
2. Correlate the candidate UUID and step with `WORKFLOW_RESUME_FAILURE` records.
   `phase: generator` covers lazy handler failures before effect dispatch;
   `operation: unknown` means no effect has yet identified an operation.
   When present, `taskId`, `attempt`, `operation` and `phase` locate the failed
   effect or retry within that same run and step; they are not globally unique
   operation identities. Source frames alone do not establish that association.
   Activity, final retry and driver records retain their original exception,
   timers and durable inputs. Replay suppresses duplicate source diagnostics.
3. If the first public POST fails before returning a run ID, match its validated
   `PUBLIC_WORKFLOW_REQUEST` correlation ID to `GATEWAY_DEPENDENCY_FAILURE` and
   `WORKFLOW_PUBLIC_START_FAILURE`. Gateway records distinguish Auth verification,
   context signing, durable request-key reservation and Dapr routing failures;
   Workflow records distinguish lookup, caller selection, validation and durable
   start, including bounded causal source and HTTP/gRPC status when available.
   A public `503 downstream-unavailable` alone does not identify which boundary
   failed, and absence of a returned run ID does not prove no durable acceptance.
   A Workflow `attemptedRunId` identifies the local start attempt, not confirmed
   acceptance or a cancellation candidate.
4. Use only allowlisted identity, operation/phase, **structured** exception type,
   closed RPC taxonomy/status and bounded filename/function/line frames. Never copy raw
   exception messages, response bodies, inputs/outputs, selectors, credentials,
   headers or absolute paths into an issue. Types are not inferred from arbitrary
   log text or SDK failure messages; `failureLocations` contains source frames only,
   not `exceptionTypes`. Ready Gateway, Auth, Workflow and their Dapr logs are
   summarized too, not just logs from failed pods. Only matching structured
   request records count as causal evidence; generic source frames remain
   uncorrelated. Missing or noncanonical ingress IDs are explicitly marked
   unavailable without changing the Gateway's public correlation contract.
5. Check `collectionErrors` separately. Capture covers initial public execution,
   private cancellation, independent runtime reads and public readback. A
   collector failure is explicit and cannot replace the original proof failure.
   Metadata diagnostics use `fetch_payloads=False`; an unsupported history API
   or null failure details is a limitation, not evidence of an absent error.
   Collection samples the last 300 lines from each selected Gateway/Auth/Workflow
   deployment container and sidecar, including Ready services. Records outside
   that sample or from another replica may be absent. An empty `collectionErrors`
   does not prove complete log coverage or establish an otherwise missing cause.
6. Record source/tested merge/image/run identities and exact owned cleanup.
   Follow the approved run cap and stop for authorization after a failed final
   verification; do not dispatch another diagnostic run automatically.

The privacy correction and early503 instrumentation require their own publication
and deployed evidence gates. Local fault-injection tests distinguish boundaries,
but do not establish the cause of an earlier deployed503 or prove cancellation.

Success requires separate public completion/get/list, the real no-event wait,
actual Trigger-signed cancellation, independent runtime `TERMINATED`, and public
`cancelled` readback with unchanged accepted identity/input. Failure artifacts,
local tests, or cancellation acceptance alone do not prove that sequence.
The Workflow-container probe checks the registered, unexpired 300-second mirror
and its caller pin before cancellation. It compares the durable accepted
snapshot's SHA-256 before and after cancellation, retaining only the digest and
verification flags; neither database access nor snapshot contents reach the
public client.
Receiver/recovery/replay/isolation certification remains a separate gate.

#### Controlled failure and safe recovery

The separate controlled proof requires the injected wait's domain outcome
`failed`, `step.resume_delivery_failed`, and matching causal diagnostics for
`await-cancellation`, `operation: wait`, `phase: driver`, with a structured
`ValueError` and nonempty bounded source frames. It also requires unchanged
accepted input, mirror removal and no collection errors. The private SDK probe
reads the outcome for this assertion; it does not publish raw output or payloads.
Synthetic marker exclusion is a regression check, not a guarantee that arbitrary
raw logs are safe to share.

The runtime can report `completed` when an orchestrator returns a failed step;
the current public projection can report `succeeded` for that same controlled
run. Retain `runtimeStatus`, `stepOutcome`, `failureKind` and `publicStatus`
separately. Neither runtime completion nor this public projection proves domain
success, actual cancellation, or the cause of an earlier public 503.

For a failed or uncertain ordinary start, retain the original idempotency key,
caller, workspace and request content. Inspect supported public GET/list readback
when a confirmed run identity is available; `attemptedRunId` alone is not one.
Do not blindly retry POST, invent a replacement identity, cancel an unconfirmed
candidate, or treat a fresh invalid-input `422` as an accepted run. The original
[field-level validation contract](workflow-api.md#caller-bound-public-execution)
remains distinct from accepted-work `409` conflicts and unavailable-dependency
`503` responses.

Record actual run results and limitations in the linked issue checkpoints,
including the source commit, tested checkout/merge, image identities, artifact
and report hashes, and cleanup evidence. A main dispatch has no synthetic PR
merge to report. Require evidence upload followed by removal of the exact owned
registry and cluster/node resources; preserve unrelated local runtimes,
contexts and credentials. A build/download failure before application deployment
is not public-start or cancellation evidence, and must not be worked around by
disabling TLS or other security controls.

Stop at the approved run/publication cap or a missing causal/collection result.
Further investigation, publication, retry, merge or certification needs its
own authorization; a passing later run does not reset the cap or close unresolved
causal work. Do not close documentation or parent repair work while a required
dependency remains unverified.

## The `waitFor:` schema

A `waitFor:` step carries a single `waitFor:` block
(`WaitForSpec`):

```
- id: <step id>
  waitFor:
    eventKey: ${{ <CEL> }}    # required — CEL token resolving the resume event key
    selector: ${{ <CEL> }}    # optional — CEL token narrowing which events match
    ttl: <ISO-8601 duration>  # optional — constant string, e.g. PT24H; default WF_RESUME_SUB_DEFAULT_TTL
```

| Field | Wire key | Type | Required | Notes |
|---|---|---|---|---|
| `event_key` | `eventKey` | CEL token `${{ … }}` | **Yes** | Resolves the resume event key at run time (e.g. from `inputs` or earlier `steps.*.outputs`). Must be a `${{ … }}` token. |
| `selector` | `selector` | CEL token `${{ … }}` | No | Narrows which external events match. Must be a `${{ … }}` token when present; when omitted the subscription matches on `eventKey` alone. |
| `ttl` | `ttl` | ISO-8601 duration string | No | How long the subscription stays open. A **constant** string resolved at compile time — *not* a CEL expression. Must be a valid `P[nD][T[nH][nM][nS]]` / `PnW` duration with at least one non-zero component. When omitted, the manager applies `WF_RESUME_SUB_DEFAULT_TTL` (`PT24H`). |
| `source` | `source` | Object | No | External connector association. Requires a constant `connectorInstanceId`, nonempty `deliveryModes` (`push`/`pull`) and a selector. Optional `pollIntervalSeconds` requires `pull` and is at least 10. |

Validation rules (enforced by `WaitForSpec`):

- `eventKey` rejected unless it matches the `${{ … }}` CEL token
  pattern.
- `selector`, when present, must match the same token pattern.
- `ttl`, when present, must be a constant ISO-8601 duration (a CEL
  token is rejected), and must specify a positive (non-zero) duration.
- A source-associated selector must resolve to a nonblank string; otherwise
  the step fails with `step.with_input_resolution_error` before any effects.
- `source` cannot contain `workspaceId`, credentials, or a dynamic connector
  expression. Workspace comes from the immutable run context.

For an external source, add:

```
source:
  connectorInstanceId: registry
  deliveryModes: [push, pull]
  pollIntervalSeconds: 60
```

Catalog's normal workflow/template publication path accepts this declaration,
validates both wait expressions and checks the constant source reference in the
publication workspace using existence-only storage reads, not the stronger
`ValidateConnector` operation. The publisher needs the normal Catalog
publication permission, not `connector:validate`; installed type versions,
activation and capabilities remain Connector Service concerns.
The compiler and graph serializer preserve the association. Registration,
mirror serialization, replay and cancellation propagate the run workspace.
Legacy graphs, mirror records and request envelopes omit the additive fields.
Replay preserves the original persisted source and audits a changed graph
association; a mirror from another workspace fails reconciliation before any
registration. Trigger rejects source rebinding with `409
trigger.resume_divergent`, even after expiry.

Wait steps may declare a nonempty `needs` array of unique step identifiers.
Dependencies must name earlier, distinct steps; publication rejects missing,
self and forward references before storing a version.
Activity-only `retry` and `on_error` fields are rejected on waits. Authored
fractional time-to-live values use identical microsecond rounding in Workflow
mirrors and Trigger registrations using exact ties-to-even arithmetic.
Unrepresentable durations and values rounding to zero microseconds are rejected
at publication. Runtime deadline overflow
fails the step explicitly before mirror persistence or registration.

Whole string placeholders in template `waitFor.eventKey` and `selector` slots
are materialized as safely quoted CEL string expressions, not raw strings.
Unicode characters are preserved, and this transformation applies only to
direct wait-step fields, never similarly named nested application data.
Compound placeholder expressions and known non-string placeholder types are
rejected for these slots during template publication.

## Register / replay / cancel sequence

```mermaid
sequenceDiagram
    autonumber
    participant Orch as Orchestrator
    participant H as WaitForStepHandler
    participant M as MirrorRepository
    participant TS as TriggerServiceClient
    participant Dapr as Dapr Workflow

    Note over Orch,Dapr: Register + park
    Orch->>H: iter_resume(ctx, graph, stepId)
    H->>M: put(mirror, tsSubscriptionId="pending")
    H->>TS: RegisterResumeSubscription(runId, stepId, eventKey, selector, ttl)
    TS-->>H: tsSubscriptionId
    H->>M: put(mirror, tsSubscriptionId=<real id>)
    H->>Dapr: wait_for_external_event(eventKey)
    Note over Orch: run status = "waiting"

    Note over Orch,Dapr: Replay (every re-entry)
    Orch->>+Reconciler: reconcile(ctx, graph)
    Reconciler->>M: list_open(runId)
    loop each open mirror
        Reconciler->>TS: RegisterResumeSubscription(... same key ...)
        TS-->>Reconciler: tsSubscriptionId (same, or new after TTL expiry)
        alt selector diverged
            Reconciler->>Reconciler: keep original + emit divergent audit
        else id changed
            Reconciler->>M: put(mirror, tsSubscriptionId=<new id>)
        end
    end
    Reconciler-->>-Orch: ReplayReconcileReport

    Note over Orch,Dapr: Resume (event delivered)
    Dapr-->>H: external event payload
    H->>TS: CancelResumeSubscription(runId, stepId, eventKey)
    H->>M: delete(mirrorId)
    H-->>Orch: StepSucceeded(outputs=payload)
```

Cancellation on a *run* terminal transition (not a single step
resuming) is driven by `ResumeSubscriptionCanceller`:
`list_open(runId)` → `CancelResumeSubscription` per row → `delete` each
mirror. The `ResumeSubscriptionTtlSweeper` independently reaps any
orphaned row via `list_expired(now)` → `delete`.

## `ResumeSubscriptionMirror`

The durable mirror is a frozen, slotted value object
([`steps/resume/mirror.py`](../../src/services/workflow-service/src/custos_workflow/steps/resume/mirror.py)).
It is the WF-side record that makes replay re-registration possible —
WF persists it **before** calling the Trigger Service.

| Field | Wire key (`to_dict()`) | Type | Notes |
|---|---|---|---|
| `mirror_id` | `mirrorId` | `str` | Replay-stable primary key, derived as `rsm-<sha256(runId\|stepId\|eventKey)[:32]>` so a replay re-derives the same id and the repository upsert collapses to one row. |
| `run_id` | `runId` | `str` | Owning run. |
| `step_id` | `stepId` | `str` | Owning `waitFor:` step. |
| `event_key` | `eventKey` | `str` | Resolved resume event key. |
| `ts_subscription_id` | `tsSubscriptionId` | `str` | Id returned by the Trigger Service (the sentinel `"pending"` between the pre-register persist and the real id stamp). |
| `registered_at` | `registeredAt` | `datetime` (UTC) | Registration timestamp; serialized as an ISO-8601 string canonicalized to UTC. |
| `expires_at` | `expiresAt` | `datetime` (UTC) | TTL deadline; drives the sweeper. |
| `selector` | `selector` | `str \| None` | The resolved selector when present (else `null`). |

`to_json()` produces a byte-stable canonical encoding
(`sort_keys=True`, compact separators); `from_dict()` / `from_json()`
round-trip exactly.

Repository Protocol (`ResumeSubscriptionMirrorRepository`, all async):

| Method | Signature | Purpose |
|---|---|---|
| `put` | `put(mirror) -> ResumeSubscriptionMirror` | Upsert on `mirror_id`; re-put overwrites (used by replay to stamp a new `tsSubscriptionId`). |
| `list_open` | `list_open(run_id) -> tuple[…]` | Every open mirror for a run (drives replay + run cancel). |
| `list_open_for_step` | `list_open_for_step(run_id, step_id) -> tuple[…]` | Open mirrors for one `(run_id, step_id)` (drives step cancel). |
| `delete` | `delete(mirror_id) -> None` | Delete by id; no-op if absent. |
| `list_expired` | `list_expired(before) -> tuple[…]` | Every mirror with `expires_at <= before` (drives the TTL sweep). |

## Resume Subscription Replay Protocol

The protocol makes re-entrant orchestrator execution safe. The rules
below are the locked contract from `design.md`:

| # | Rule | Behaviour |
|---|---|---|
| 1 | **Idempotency key** | `(runId, stepId, eventKey)`. The Trigger Service treats `RegisterResumeSubscription` as idempotent on this tuple — a re-registration with the same key returns the *existing* `tsSubscriptionId` rather than minting a duplicate. |
| 2 | **Divergence policy** | If `selector` differs between the original registration and the replay, the **original wins**. Replay must be deterministic, so a divergent selector signals a bug; the manager keeps the original registration, raises `step.resume_subscription_divergent`, and emits the matching audit event so the divergence is observable. |
| 3 | **TTL expiry** | The Trigger Service garbage-collects on `expiresAt` independently of WF mirror state. A re-registration arriving after TTL expiry is a fresh registration (new `tsSubscriptionId`, fresh TTL); the manager updates the mirror to point at the new id. |
| 4 | **Mirror sequencing** | WF persists the `ResumeSubscriptionMirror` (with the `"pending"` sentinel) **before** calling the Trigger Service, so a crash between mirror-write and TS-call still leaves WF aware the registration is pending. On replay WF re-registers every open mirror and updates the row if the returned id differs. |
| 5 | **Cancellation** | On step or run terminal transition WF calls `CancelResumeSubscription(runId, stepId, eventKey)` per open mirror, then deletes the rows. The Trigger Service treats cancel as idempotent — cancelling an unknown / already-expired key is a no-op. |

## Error taxonomy

Resume-specific locked `kind` strings
([`steps/errors.py`](../../src/services/workflow-service/src/custos_workflow/steps/errors.py)):

| `kind` | Error class | Trigger | Retryable |
|---|---|---|---|
| `step.resume_registration_failed` | `ResumeRegistrationFailedError` | `RegisterResumeSubscription` stays unreachable after the bounded backoff loop (`WF_REGISTER_SUB_MAX_RETRIES`, default 5). | **Yes** — fails the step `class: retryable` so the workflow-level retry policy decides whether to give up (prevents a step that silently never resumes). |
| `step.resume_subscription_divergent` | `ResumeSubscriptionDivergentError` | Replay re-registration finds `selector` differs from the original mirror (Replay Protocol rule 2); original kept. | **No** — an observability signal, not a step failure. |
| `step.resume_mirror_persist_error` | `ResumeMirrorPersistError` | The mirror write that must precede registration cannot be issued; registration is skipped and the step fails loudly rather than risk a subscription with no recoverable mirror. | **No** (structural). |

All three serialize through the canonical Custos error envelope
(`StepFailed.envelope`). `step.resume_registration_failed` carries the
extra fields `event_key`, `max_retries`, and `cause` alongside the base
`kind` / `message` / `run_id` / `step_id` / `attempt`;
`step.resume_subscription_divergent` carries `event_key`,
`original_selector`, and `replay_selector`.

## Configuration knobs

Environment variables resolved at lifespan startup in
[`providers.py`](../../src/services/workflow-service/src/custos_workflow/providers.py):

| Env var | Default | Type | Notes |
|---|---|---|---|
| `WF_TS_ENDPOINT` | _unset_ | `str` | Trigger Service Dapr app-id. **Required for production startup**: the env-driven lifespan path fails fast with a `RuntimeError` when it is unset or blank ([`app.py` `_resolve_run_components`](../../src/services/workflow-service/src/custos_workflow/app.py)), since the replay reconciler re-registers surviving `waitFor:` subscriptions against the Trigger Service. Only tests/dev that inject a `RunComponents` bundle bypass the check and wire the in-process Noop trigger client. |
| `WF_RESUME_SUB_DEFAULT_TTL` | `PT24H` | ISO-8601 duration | Applied when a `waitFor:` step omits `ttl:`. Validated as a positive ISO-8601 duration (fractional seconds rejected). |
| `WF_REGISTER_SUB_MAX_RETRIES` | `5` | `int` | Upper bound on the exponential-backoff retry loop for `RegisterResumeSubscription`; on exhaustion the step fails with `step.resume_registration_failed` (`class: retryable`). |
| `WF_RESUME_SUB_SWEEP_INTERVAL` | `300.0` | `float` (seconds) | Wall-clock interval between TTL garbage-collection sweeps run by the background `ResumeSubscriptionTtlSweeper`. Must be a positive, finite float. |

## Observability

The manager emits four OpenTelemetry counters and three spans
([`_telemetry.py`](../../src/services/workflow-service/src/custos_workflow/_telemetry.py),
WF-IMPL-110). Like the rest of the module the instrumentation imports
`opentelemetry-api` only, so a deployment without an OTel SDK gets
silent no-ops.

| Counter | Labels | Bumped when |
|---|---|---|
| `custos_workflow_resume_subscriptions_registered_total` | `outcome` = `success` \| `error` | Each `RegisterResumeSubscription` call (first registration + every replay re-registration). |
| `custos_workflow_resume_subscriptions_cancelled_total` | `outcome` = `success` \| `error` | Each `CancelResumeSubscription` call (post-resume cleanup + run cancellation sweeps). |
| `custos_workflow_resumes_total` | — | Each time a parked `waitFor:` step is resumed by a delivered event. |
| `custos_workflow_resume_subscription_divergent_total` | — | Each replay-detected selector divergence (Replay Protocol rule 2). |

| Span | Wraps |
|---|---|
| `custos_workflow.resume.register` | One `RegisterResumeSubscription` call (carries an `outcome` attribute). |
| `custos_workflow.resume.cancel` | One `CancelResumeSubscription` call (carries an `outcome` attribute). |
| `custos_workflow.resume.replay` | One per-run replay reconciliation pass. |

> The locked step-lifecycle event taxonomy
> (`StepLifecyclePublisher`) is unchanged — full Dapr Pub/Sub
> `step.resumed` lifecycle wiring is deferred until the Trigger
> Service exists.

## Worked examples

The workflows below are exactly the ones exercised by
[`tests/test_docs_resume_examples.py`](../../src/services/workflow-service/tests/test_docs_resume_examples.py),
which parses every fenced `yaml` block on this page, compiles it, and
asserts the resulting graph shape. Copy-paste them into a workflow YAML
and they will compile.

### Example 1 — minimal `waitFor:` (event key only)

```yaml
apiVersion: custos.dev/v1
kind: Workflow
metadata:
  name: resume-minimal
  workspace: example
spec:
  inputs:
    orderId:
      type: string
      required: true
  steps:
    - id: await-approval
      waitFor:
        eventKey: ${{ inputs.orderId }}
```

The single `await-approval` node compiles to a
`PrimitiveHandler.RESUME_SUBSCRIPTION` step. With no `ttl:` the manager
applies the configured default (`WF_RESUME_SUB_DEFAULT_TTL`, `PT24H`),
and with no `selector:` the subscription matches on `eventKey` alone.

### Example 2 — `selector` + explicit `ttl`

```yaml
apiVersion: custos.dev/v1
kind: Workflow
metadata:
  name: resume-full
  workspace: example
spec:
  inputs:
    orderId:
      type: string
      required: true
    region:
      type: string
      required: true
  steps:
    - id: await-payment
      waitFor:
        eventKey: ${{ inputs.orderId }}
        selector: ${{ inputs.region }}
        ttl: PT48H
```

The `selector` narrows which delivered events resume the run; both
`eventKey` and `selector` are CEL tokens type-checked against the
declared `spec.inputs` schema. The `ttl: PT48H` overrides the default
expiry.

### Example 3 — `waitFor:` after an upstream `let:` step

```yaml
apiVersion: custos.dev/v1
kind: Workflow
metadata:
  name: resume-after-let
  workspace: example
spec:
  inputs:
    orderId:
      type: string
      required: true
  steps:
    - id: prepare
      let:
        ready: ${{ true }}
    - id: await-shipment
      needs:
        - prepare
      waitFor:
        eventKey: ${{ inputs.orderId }}
        ttl: P7D
```

Topology: `prepare → await-shipment`, the edge carrying
`kind = explicit_needs`. The compiled graph's `topological_order` is
`("prepare", "await-shipment")`, and `await-shipment` resolves to a
`RESUME_SUBSCRIPTION` primitive with a 7-day (`P7D`) subscription TTL.
