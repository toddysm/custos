# Restart-safe dispatch and replay certification plan

Status: **Proposed for review; implementation not started.**

Task: [#1079](https://github.com/toddysm/custos/issues/1079), C2 under
[#1018](https://github.com/toddysm/custos/issues/1018) and
[#988](https://github.com/toddysm/custos/issues/988).
Contract: D05/D06 in the approved
[receiver requirements](../../requirements/trigger-m2-receivers.md).

## Purpose and scope

Complete the existing durable replay obligations through real Workflow effects,
production providers and service-process restart boundaries. Extend the
existing controlled-fault probe rather than add another deployment harness.
Preserve accepted target/version, workspace-scoped execution identity,
idempotency key and successful result association throughout recovery.

The owner selected **local disposable kind deployment tests**, retaining
GitHub-hosted continuous integration (CI) quality checks and Copilot-only
hosted review. This changes the execution location, not the approved replay
contract, original delivery criteria or historical attempt budgets.

This plan does not introduce a new feature, epic or prerequisite issue. Final
user/operator documentation remains
[#1019](https://github.com/toddysm/custos/issues/1019); capability close-out
remains separate. Updating directly affected runner instructions is part of
this task and does not replace that final documentation.

## Starting evidence and dependency

The baseline tooling merged in
[#1087](https://github.com/toddysm/custos/pull/1087) at
`ef592315ae46ac800cac1d986f5b7ef98db739d9`. The
[recovery probe](../../../tests/helm/smoke/receiver_recovery.py) already covers
lost acknowledgement, fresh-provider concurrent replay and partial remote
success. Those scenarios are starting evidence, not completed deployed
restart/retention certification.

[#1078](https://github.com/toddysm/custos/issues/1078) remains an implementation
prerequisite. Its merged tooling is not proof of actual four-receiver deployment
acceptance. Verify its delivered evidence before starting C2; do not silently
waive the dependency or absorb its outstanding acceptance into this task.

## Implementation sequence

These are phases within the existing task, not new delivery issues.

| Phase | Work | Exit evidence |
| --- | --- | --- |
| 1. Ownership and prerequisites | Verify #1078 deployment acceptance, explicit implementation approval, current main and active claims. Create a uniquely owned implementation worktree; do not reuse another session's checkout. | Verified prerequisite evidence and authorized ownership recorded in the designated state comment. |
| 2. Focused contracts | Trace production replay, claim fencing, downstream result retention and wait consumption. Extend existing memory/PostgreSQL race and negative tests; repair production behavior only for demonstrated, tightly coupled defects. | Failing requirement reproduced, focused regression cases passing against real providers where applicable. |
| 3. Real restart recovery | Extend the existing probe and deployment runner for lost responses, fresh providers, relevant service-process restarts, forced overlap, stale-owner completion and partial-success recovery. | Real runtime output, restart identities, original target/account/key/result readback and independent effect counts. |
| 4. Retention and resume | Exercise beyond-24-hour replay and the approved thirty-day/in-flight boundary; verify that an old wait's duplicate cannot satisfy a later same-name wait. | Controlled-time method disclosed; production retention unchanged; real provider/transport effects and step-scoped wait observations verified. |
| 5. Local kind integration | Add explicit opt-in recovery execution to the existing local runner and extend closed-schema evidence validation. Preserve baseline-only defaults and shared installation steps. | Recovery invocation documented and tested; complete exact-source recovery evidence and verified owner-scoped cleanup. |
| 6. Review and delivery | Run applicable local checks and authorized deployed tests, publish an implementation pull request only with separate approval, satisfy hosted checks/Copilot review, and obtain merge approval. | Current-head evidence and state/checkpoint links; original criteria checked only when fully delivered. |

Phases run in order; focused validation can run incrementally. This planning
pull request does not start phase 1 or authorize an implementation pull request.

## Acceptance-to-evidence matrix

| Requirement | Required observation |
| --- | --- |
| Lost response after success | Drop the acknowledgement only after the real remote effect succeeds. Replay returns or reconciles the original run/result; exactly one effect exists. |
| Restart durability | Verify distinct service process/container identities and fresh providers, retaining accepted target/version, execution account/binding reference, key and result association. Reopening providers alone is not a service restart. |
| Overlap and claim fencing | Use barriers to prove overlap. After claim handoff, the stale worker cannot overwrite the newer claim/result; total effects remain exactly one. Do not rely on scheduling luck. |
| Partial multi-target success | Observe each arm independently. Recovery does not resend the already-successful arm; both arms ultimately have one effect each. Changing current subscription/account configuration does not rematch or retarget accepted intent. |
| Retention | Exercise real provider/transport operations beyond 24 hours and just before, at and after the approved thirty-day boundary. Active in-flight claims remain protected; expiry cannot create a fresh replay or new key. |
| Step-scoped resume | Persist/restart across successive waits with the same event name. An old wait's duplicate leaves the later wait pending; the later wait's correctly scoped event completes it once. |
| Uncertainty safety | Preserve uncertain-effect fences and explicit unsafe outcomes. Never clear a fence, manufacture a key, silently fall back or count refusal alone as successful replay certification. |

### Controlled time

Select the smallest existing-compatible clock/age control after tracing
provider expiry, PostgreSQL time, claim leases and downstream result lifetimes.
Keep real provider reads/writes and signed transport effects. Do not shorten
production retention, alter unrelated records or present accelerated boundaries
as days of wall-clock soak.

Test the approved replay horizon plus in-flight completion protection, including
expiry/refusal and stale-claim cases. Existing tests that shorten fixture
retention can inform race coverage but cannot substitute for proving the
approved horizon.

If a bounded safe method cannot preserve these semantics, report the specific
evidence gap rather than claim retention certification.

## Local runner and evidence

Extend [the local runner](../../../tests/helm/smoke/local.py) and
[receiver orchestration](../../../tests/helm/smoke/receivers.py), reusing the
reviewed installation steps and the real PostgreSQL, Dapr and Workflow services.
The current local invocation appends `--baseline-only`; keep that default.
Introduce and document an explicit recovery invocation rather than silently
making baseline tests run the new recovery matrix.

For each scenario, retain sanitized evidence of:

- The exact committed source and actual engine architecture.
- Original accepted identities/result association and independent before/after
  effect counts, with explicit bounded observation intervals.
- Actual restart boundaries, forced overlap and stale-claim disposition.
- Controlled-time setup and its limitations.
- Completed scenarios, unavailable/skipped cases and owner-scoped cleanup.

Extend existing closed-schema validation so missing scenarios, mismatched source,
failed restart/effect verification, interrupted execution or failed cleanup
cannot produce a successful report. Test those negative paths in existing
test modules. Job completion and accepted requests alone are insufficient.

Keep `fullReceiverCertification: false`: completing C2 does not certify the other
[#1018](https://github.com/toddysm/custos/issues/1018) matrices. Do not persist
credentials, signed call-context tokens, retained requests or raw private
command streams in evidence.

## Local runtime safety

Follow the [existing local baseline procedure](../../../docs/users/evaluation/local-cluster.md).
Use a dedicated idle local Docker-compatible engine, a new owner-scoped kind
cluster/registry, private kubeconfig and unused evidence directory. Never attach
to an existing cluster, use a remote Docker context, or stop/prune unrelated
containers to pass preflight.

Preserve the current preflight minimum of 4 CPUs, 8 GiB, free local port 5001 and
Helm 3.16.2. These are minima, not measured capacity guarantees. Selecting kind
does not authorize starting or reconfiguring a runtime; obtain separate approval
if a suitable idle engine is unavailable. Record architecture accurately:
Apple Silicon deployment evidence is not AMD64 certification.

Preserve cleanup on success, failure and interruption, limited to verified
owned resources. A deployed run cannot pass without verified cleanup.
No Azure/Bicep provisioning or hosted deployment dispatch is part of this plan.

## Validation

Preserve supported Python 3.11/3.12 and the existing real-PostgreSQL and
cross-service CI coverage. Start with the affected cases in the existing
[smoke contract tests](../../../tests/helm/test_deploy_smoke.py) and
[local runner tests](../../../tests/helm/test_local_receiver_smoke.py).
The current smoke quality gates, from the owned repository root, are:

```bash
ruff check tests/helm/smoke
ruff format --check tests/helm/smoke
MYPYPATH=src/libs/custos-postgres/src:src/jobs/bootstrap/src \
  mypy --strict --follow-imports=silent tests/helm/smoke
pytest -q tests/helm/test_deploy_smoke.py tests/helm/test_local_receiver_smoke.py
```

For changed service code/tests, use each service's configured lint, format and
strict type checks plus focused reliable-dispatch, dead-letter and Workflow
replay tests. Supply the existing `CUSTOS_PG_DSN` contract privately so real
PostgreSQL cases execute rather than skip. Use only approved disposable
resources or the existing hosted PostgreSQL jobs, not an ambient database.
Expand validation when affected paths or failures require it; retain all
required hosted checks.

Follow the shared source-documentation contract for changed/new files and named
declarations, including internal code and test helpers, without rewriting
unrelated legacy documentation. Record exact commands, results, tested commit,
sanitization and remaining coverage gaps in the designated state evidence.

## Approval and completion gates

The owner authorized publishing this plan for review, not implementation,
runtime startup/reconfiguration, deployment, workflow dispatch or merge.
Implementation requires plan approval and verified
[#1078](https://github.com/toddysm/custos/issues/1078) acceptance. Publication
of an implementation pull request and merge retain separate approval gates.

Retain the historical parent budget of two failed fixes and three failed hosted
deployment runs; local testing and this planning pull request do not reset it
or authorize another hosted attempt. Keep issues-only tracking and preserve the
frozen task body. Record the selected testing policy, ownership, approval and
evidence in the designated state comment and concise checkpoints.

This planning pull request does not complete
[#1079](https://github.com/toddysm/custos/issues/1079). Complete its original
criteria only through evidence-linked completion after verified delivery.
[#1018](https://github.com/toddysm/custos/issues/1018),
[#988](https://github.com/toddysm/custos/issues/988), final documentation and
capability inventory close-out remain separate.
