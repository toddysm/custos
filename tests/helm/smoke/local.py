"""Replay the managed smoke workflow locally against an exclusively owned kind cluster.

Run from an isolated Python environment with Helm 3.16.2, kind and a working
local Docker API. No runtime is started/reconfigured and no existing cluster is
used. The checked-out workflow remains the source of installation commands.
Only named deployment steps are replayed; hosted actions, login, raw diagnostics
and dependency installation are intentionally not executed.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from types import FrameType
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[3]
STEPS = (
    "Install enforcing certification CNI",
    "Connect owned registry",
    "Install Gateway API CRDs",
    "Install CNPG operator",
    "Install cert-manager",
    "Install External Secrets Operator",
    "Install Dapr control plane",
    "Build + load Custos images",
    "Build actual digest-pinned sandbox helpers",
    "Build reference receiver connector",
    "Vendor chart dependencies",
    "Pre-provision Postgres (CNPG Cluster)",
    "Install Redis broker",
    "Provision actual managed runtime prerequisites and execution identity",
    "Seed scoped receiver certification prerequisites",
    "Install Custos (managed connected-eval)",
    "Verify actual scheduler and dependency readiness",
    "Run helm test",
    "Enable receiver admission after managed readiness",
    "Exercise actual deployed receiver Workflow effects",
    "Verify real public lifecycle and signed private cancellation",
    "Verify controlled durable-wait failure diagnostics",
)


class LocalFailure(RuntimeError):
    """Expose a fixed operation label, never captured commands, secrets or response bodies."""


def command(args: list[str], env: dict[str, str], *, timeout: int = 1800) -> str:
    """Capture private streams and terminate this process group on timeout or interruption."""
    with subprocess.Popen(
        args,
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    ) as process:
        try:
            stdout, _ = process.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt, InterruptedError):
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            raise
        if process.returncode:
            raise LocalFailure(
                f"{args[0]} failed (exit {process.returncode}); no success claimed"
            )
        return stdout


def workflow_steps() -> list[tuple[str, str]]:
    """Require each reviewed step exactly once, in workflow order, without Actions expressions."""
    document = yaml.safe_load((ROOT / ".github/workflows/deploy-smoke.yml").read_text())
    selected = [
        (step["name"], step["run"])
        for step in document["jobs"]["smoke"]["steps"]
        if step.get("name") in STEPS
    ]
    if tuple(name for name, _ in selected) != STEPS or any(
        "${{" in script for _, script in selected
    ):
        raise LocalFailure(
            "workflow deployment steps changed; review local replay before running"
        )
    return selected


def preflight(env: dict[str, str]) -> tuple[str, str]:
    """Require a clean exact-source checkout and sufficient existing local Docker capacity."""
    if env.get("GITHUB_ACTIONS") == "true":
        raise LocalFailure("local deployment runner refuses GitHub-hosted execution")
    if sys.prefix == sys.base_prefix:
        raise LocalFailure("activate an isolated Python environment before running")
    context = env.get("DOCKER_CONTEXT")
    endpoint = (
        command(
            [
                "docker",
                "context",
                "inspect",
                context,
                "--format",
                "{{.Endpoints.docker.Host}}",
            ],
            env,
        ).strip()
        if context
        else env.get("DOCKER_HOST")
        or command(
            ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
            env,
        ).strip()
    )
    if not endpoint.startswith("unix://"):
        raise LocalFailure(
            "a local Unix-socket Docker API is required; remote engines are refused"
        )
    env.pop("DOCKER_CONTEXT", None)
    env["DOCKER_HOST"] = endpoint
    if command(["git", "status", "--porcelain"], env).strip():
        raise LocalFailure("commit the tested source first; checkout must be clean")
    sha = command(["git", "rev-parse", "HEAD"], env).strip()
    if not re.fullmatch(r"[a-f0-9]{40}", sha):
        raise LocalFailure("exact tested commit is required")
    if not command(["helm", "version", "--short"], env).startswith("v3.16.2+"):
        raise LocalFailure(
            "isolated Helm 3.16.2 is required; global Helm is not modified"
        )
    info = json.loads(command(["docker", "info", "--format", "{{json .}}"], env))
    if info.get("NCPU", 0) < 4 or info.get("MemTotal", 0) < 8 * 1024**3:
        raise LocalFailure(
            "existing Docker runtime needs at least 4 CPUs and 8 GiB; not reconfigured"
        )
    architecture = info.get("Architecture")
    if not isinstance(architecture, str) or architecture not in (
        "amd64",
        "x86_64",
        "arm64",
        "aarch64",
    ):
        raise LocalFailure("Docker engine architecture was not verified")
    if command(["docker", "ps", "-q"], env).strip():
        raise LocalFailure(
            "use a dedicated idle Docker runtime; existing workloads are not touched"
        )
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 5001))
    return sha, {"x86_64": "amd64", "aarch64": "arm64"}.get(architecture, architecture)


def wait_registry() -> None:
    """Require the newly started local registry to serve its API before building helper images."""
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        connection = http.client.HTTPConnection("127.0.0.1", 5001, timeout=2)
        try:
            connection.request("GET", "/v2/")
            if connection.getresponse().status == 200:
                return
        except (OSError, http.client.HTTPException):
            pass
        finally:
            connection.close()
        time.sleep(1)
    raise LocalFailure("owned registry readiness deadline exceeded")


def helper_environment(path: Path, env: dict[str, str]) -> None:
    """Accept only the three digest-pinned helper image outputs, never arbitrary environment writes."""
    allowed = {
        "SMOKE_SIDECAR_IMAGE": "smoke-sidecar",
        "SMOKE_HOOK_HELPER_IMAGE": "smoke-hook-helper",
        "SMOKE_CONNECTOR_IMAGE": "smoke-oci-registry",
    }
    for line in path.read_text().splitlines():
        key, separator, value = line.partition("=")
        if (
            not separator
            or key not in allowed
            or not re.fullmatch(
                rf"localhost:5001/{allowed[key]}@sha256:[a-f0-9]{{64}}", value
            )
        ):
            raise LocalFailure("workflow produced an unsupported environment output")
        env[key] = value
    path.write_text("")


def cleanup(
    env: dict[str, str],
    token: str,
    *,
    cluster_attempted: bool,
    registry_attempted: bool,
) -> None:
    """Delete only the exclusively named cluster and owner-labeled registry, and verify removal."""
    if (
        re.fullmatch(r"[a-f0-9]{12}", token) is None
        or env["CLUSTER"] != f"custos-c1-{token}"
        or env["SMOKE_REGISTRY_NAME"] != f"custos-smoke-registry-{token}"
    ):
        raise LocalFailure("cleanup identity mismatch; resources preserved")
    failures: list[str] = []
    if cluster_attempted:
        try:
            command(["kind", "delete", "cluster", "--name", env["CLUSTER"]], env)
            clusters = command(["kind", "get", "clusters"], env).splitlines()
            nodes = command(
                [
                    "docker",
                    "ps",
                    "-aq",
                    "--filter",
                    f"label=io.x-k8s.kind.cluster={env['CLUSTER']}",
                ],
                env,
            ).strip()
            if env["CLUSTER"] in clusters or nodes:
                raise LocalFailure("owned kind cleanup was not verified")
        except (LocalFailure, OSError, subprocess.TimeoutExpired):
            failures.append("kind")
    if registry_attempted:
        try:
            ids = command(
                [
                    "docker",
                    "ps",
                    "-aq",
                    "--filter",
                    f"name=^/{env['SMOKE_REGISTRY_NAME']}$",
                ],
                env,
            ).splitlines()
            for identifier in ids:
                owner = command(
                    [
                        "docker",
                        "inspect",
                        "--format",
                        '{{index .Config.Labels "custos.test.owner"}}',
                        identifier,
                    ],
                    env,
                ).strip()
                if owner != token:
                    raise LocalFailure(
                        "registry ownership mismatch; resource preserved"
                    )
                command(["docker", "rm", "-f", identifier], env)
            if command(
                ["docker", "ps", "-aq", "--filter", f"label=custos.test.owner={token}"],
                env,
            ).strip():
                raise LocalFailure("owned registry cleanup was not verified")
        except (LocalFailure, OSError, subprocess.TimeoutExpired):
            failures.append("registry")
    if failures:
        raise LocalFailure("owned cleanup failed: " + ", ".join(failures))


def run(output: Path) -> None:
    """Build and test the actual deployment; persist safe outcome metadata even when cleanup fails."""
    import receivers

    env = dict(os.environ)
    env["KIND_EXPERIMENTAL_PROVIDER"] = "docker"
    env["PATH"] = str(Path(sys.executable).parent) + os.pathsep + env["PATH"]
    steps = workflow_steps()
    sha, architecture = preflight(env)
    token = uuid.uuid4().hex[:12]
    env.update(
        CLUSTER=f"custos-c1-{token}",
        SMOKE_REGISTRY_NAME=f"custos-smoke-registry-{token}",
        RELEASE="custos",
        NS="custos-system",
        CHART="deploy/helm/custos",
        VALUES="deploy/helm/custos/values-connected-eval.yaml",
        IMAGE_PREFIX="ghcr.io/toddysm/custos",
        GITHUB_SHA=sha,
        DOCKER_BUILDKIT="1",
        SMOKE_ARCHITECTURE=architecture,
    )
    output.mkdir(parents=True, exist_ok=False)
    output = output.resolve()
    report: dict[str, Any] = {
        "sha": sha,
        "deployment": "local-kind",
        "baselineComplete": False,
        "cleanupVerified": False,
        "fullReceiverCertification": False,
        "completedSteps": [],
        "cluster": env["CLUSTER"],
        "registry": env["SMOKE_REGISTRY_NAME"],
        "engineArchitecture": architecture,
        "receiverEvidenceAvailable": False,
    }
    cluster_attempted = registry_attempted = False
    try:
        with tempfile.TemporaryDirectory(prefix="custos-c1-") as directory:
            private = Path(directory)
            for key in list(env):
                if key.startswith("HELM_") or key == "KUBERNETES_MASTER":
                    del env[key]
            env.update(
                KUBECONFIG=str(private / "kubeconfig"),
                HELM_KUBECONTEXT="kind-" + env["CLUSTER"],
                RUNNER_TEMP=directory,
                GITHUB_ENV=str(private / "environment"),
                HELM_CACHE_HOME=str(private / "helm-cache"),
                HELM_CONFIG_HOME=str(private / "helm-config"),
                HELM_DATA_HOME=str(private / "helm-data"),
            )
            Path(env["GITHUB_ENV"]).touch()
            clusters = command(["kind", "get", "clusters"], env).splitlines()
            containers = command(
                [
                    "docker",
                    "ps",
                    "-aq",
                    "--filter",
                    f"name=^/{env['SMOKE_REGISTRY_NAME']}$",
                ],
                env,
            ).strip()
            if env["CLUSTER"] in clusters or containers:
                raise LocalFailure(
                    "owned resource name collision; no existing resource used"
                )
            config = (ROOT / "tests/helm/smoke/kind-certification.yaml").read_text()
            config_path = private / "kind.yaml"
            config_path.write_text(
                config.replace("custos-smoke-registry", env["SMOKE_REGISTRY_NAME"])
            )
            try:
                registry_attempted = True
                command(
                    [
                        "docker",
                        "run",
                        "-d",
                        "--name",
                        env["SMOKE_REGISTRY_NAME"],
                        "--label",
                        f"custos.test.owner={token}",
                        "-p",
                        "127.0.0.1:5001:5000",
                        "registry:2.8",
                    ],
                    env,
                )
                wait_registry()
                cluster_attempted = True
                command(
                    [
                        "kind",
                        "create",
                        "cluster",
                        "--name",
                        env["CLUSTER"],
                        "--image",
                        "kindest/node:v1.31.2",
                        "--config",
                        str(config_path),
                        "--kubeconfig",
                        env["KUBECONFIG"],
                        "--wait",
                        "0s",
                    ],
                    env,
                )
                context = command(["kubectl", "config", "current-context"], env).strip()
                if context != "kind-" + env["CLUSTER"]:
                    raise LocalFailure("isolated Kubernetes context mismatch")
                for name, script in steps:
                    print(f"local-kind: {name}", flush=True)
                    script = script.replace(
                        "custos-smoke-registry", env["SMOKE_REGISTRY_NAME"]
                    )
                    if name == "Exercise actual deployed receiver Workflow effects":
                        script = script.rstrip() + " --baseline-only\n"
                    command(["bash", "-eu", "-o", "pipefail", "-c", script], env)
                    helper_environment(Path(env["GITHUB_ENV"]), env)
                    report["completedSteps"].append(name)
                evidence = json.loads((private / "receiver-evidence.json").read_text())
                try:
                    receivers.validate_evidence(evidence, sha, recovery=False)
                except receivers.CertificationFailure:
                    raise LocalFailure(
                        "invalid receiver evidence; no success claimed"
                    ) from None
                (output / "receiver-evidence.json").write_text(
                    json.dumps(evidence, indent=2)
                )
                report["baselineComplete"] = True
            except (
                LocalFailure,
                OSError,
                ValueError,
                subprocess.TimeoutExpired,
                KeyboardInterrupt,
            ) as error:
                report["failureCategory"] = type(error).__name__
                raise
            finally:
                try:
                    evidence_path = private / "receiver-evidence.json"
                    if evidence_path.exists():
                        partial = json.loads(evidence_path.read_text())
                        try:
                            receivers.validate_evidence(
                                partial, sha, recovery=False, complete=False
                            )
                        except receivers.CertificationFailure:
                            report["baselineComplete"] = False
                            report["failureCategory"] = "LocalFailure"
                            raise LocalFailure(
                                "invalid partial receiver evidence; no success claimed"
                            ) from None
                        (output / "receiver-evidence.json").write_text(
                            json.dumps(partial, indent=2)
                        )
                        report["receiverEvidenceAvailable"] = True
                finally:
                    cleanup(
                        env,
                        token,
                        cluster_attempted=cluster_attempted,
                        registry_attempted=registry_attempted,
                    )
                    report["cleanupVerified"] = True
    finally:
        (output / "result.json").write_text(json.dumps(report, indent=2))


def interrupted(_signum: int, _frame: FrameType | None) -> None:
    """Unwind owned-resource cleanup on termination rather than abandoning a live cluster."""
    raise InterruptedError("local deployment interrupted")


def main() -> None:
    """Accept a new evidence directory and report only closed failures, not private subprocess output."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupted)
    try:
        run(args.output)
    except LocalFailure as error:
        print(f"LOCAL_CERTIFICATION_FAILED {error}", file=sys.stderr)
        raise SystemExit(1) from None
    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(
            f"LOCAL_CERTIFICATION_FAILED {type(error).__name__}; no success claimed",
            file=sys.stderr,
        )
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
