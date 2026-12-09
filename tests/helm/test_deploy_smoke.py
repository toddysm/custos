"""Regress smoke runtime activation, public admission and controlled failure evidence."""

import asyncio
import io
import json
import runpy
import ssl
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock, Mock

import grpc
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
smoke = SimpleNamespace(**runpy.run_path(str(ROOT / "tests/helm/smoke/runtime.py")))
public = SimpleNamespace(
    **runpy.run_path(str(ROOT / "tests/helm/smoke/public_workflow.py"))
)
receivers = SimpleNamespace(
    **runpy.run_path(str(ROOT / "tests/helm/smoke/receivers.py"))
)
TAG = "a" * 40
SIDECAR = "localhost:5001/smoke-sidecar@sha256:" + "b" * 64
HELPER = "localhost:5001/smoke-hook-helper@sha256:" + "c" * 64


@pytest.fixture(autouse=True)
def smoke_cli_import_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give runpy-loaded scripts the sibling imports supplied by normal CLI execution."""
    monkeypatch.syspath_prepend(str(ROOT / "tests/helm/smoke"))


@pytest.fixture
def recovery_failure() -> dict[str, Any]:
    """Use native chained failures carrying private values to exercise metadata-only projection."""
    try:
        try:
            raise OSError("synthetic-credential-Error")
        except OSError as cause:
            raise ValueError("synthetic-payload-Exception") from cause
    except ValueError as error:
        record: dict[str, Any] = public.recovery_probe_failure(
            error, TAG, "00000000-0000-5000-8000-000000000000"
        )
    record["commandExitCode"] = 1
    return record


def managed_render(*, public_execution: bool = False) -> list[dict[str, Any]]:
    """Render the actual profile with the exact overlay used by hosted smoke setup."""
    overlay = smoke.settings(TAG, "custos-system", ["10.96.0.1"], SIDECAR, HELPER)
    if public_execution:
        public.configure_public_execution(overlay)
    result = subprocess.run(
        [
            "helm",
            "template",
            "custos",
            str(ROOT / "deploy/helm/custos"),
            "-n",
            "custos-system",
            "-f",
            str(ROOT / "deploy/helm/custos/values-connected-eval.yaml"),
            "-f",
            "-",
        ],
        input=yaml.safe_dump(overlay),
        text=True,
        capture_output=True,
        check=True,
    )
    return [row for row in yaml.safe_load_all(result.stdout) if row]


def test_smoke_activates_actual_scheduler_with_only_secret_references() -> None:
    """The failed default-off/S3 projection becomes real CSI/identity/TLS runtime wiring."""
    documents = managed_render()
    arm = next(
        row
        for row in documents
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-activity-runtime-manager"
    )
    pod = arm["spec"]["template"]["spec"]
    container = pod["containers"][0]
    env = {entry["name"]: entry for entry in container["env"]}
    assert env["ARM_RUNTIME_ENABLED"]["value"] == "true"
    assert env["ARM_ARTIFACT_STORE"]["value"] == "csi"
    assert env["ARM_SANDBOX_NAMESPACE"]["value"] == "custos-system-activities"
    assert (
        env["ARM_METADATA_STORE"]["valueFrom"]["secretKeyRef"]["name"] == "custos-app"
    )
    assert env["APP_API_TOKEN"]["valueFrom"]["secretKeyRef"]["name"].startswith(
        "smoke-"
    )
    assert container["readinessProbe"]["httpGet"] == {
        "path": "/readyz",
        "port": "https",
        "scheme": "HTTPS",
    }
    assert any(
        row.get("persistentVolumeClaim", {}).get("claimName") == "smoke-artifacts"
        for row in pod["volumes"]
    )
    refs = json.loads(env["CUSTOS_EXECUTION_BINDINGS"]["value"])
    assert refs["bindings"][0]["secretRef"] == smoke.EXECUTION_SECRET
    trigger = next(
        row
        for row in documents
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-trigger-service"
    )
    trigger_env = {
        row["name"]: row
        for row in trigger["spec"]["template"]["spec"]["containers"][0]["env"]
    }
    assert trigger_env["TRIGGER_RECEIVER_WORKERS_ENABLED"]["value"] == "false"
    workflow = next(
        row
        for row in documents
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-workflow-service"
    )
    workflow_env = {
        row["name"]: row
        for row in workflow["spec"]["template"]["spec"]["containers"][0]["env"]
    }
    assert workflow_env["WF_GATEWAY_NAMESPACE"]["value"] == "custos-system"
    assert workflow_env["WF_AUTHZ_ENDPOINT"]["value"].endswith("/custos-auth/method")
    assert workflow_env["WF_REQUIRE_CALL_CONTEXT"]["value"] == "1"
    assert workflow_env["WF_PUBLIC_EXECUTION_ENABLED"]["value"] == "false"
    assert all(not row.get("stringData") for row in documents)


def test_managed_smoke_client_has_only_dns_and_public_gateway_access() -> None:
    """The actual Helm client escapes deny-all for its public checks, not backend/mesh access."""
    documents = managed_render()
    pod = next(
        row
        for row in documents
        if row["kind"] == "Pod" and row["metadata"]["name"] == "custos-smoke-test"
    )
    policies = {
        row["metadata"]["name"]: row
        for row in documents
        if row["kind"] == "NetworkPolicy"
    }
    egress = policies["custos-smoke-test-egress"]["spec"]
    ingress = policies["custos-smoke-test-gateway"]["spec"]
    assert all(
        pod["metadata"]["labels"][key] == value
        for key, value in egress["podSelector"]["matchLabels"].items()
    )
    assert egress["policyTypes"] == ["Egress"]
    assert len(egress["egress"]) == 2
    dns, gateway = egress["egress"]
    assert dns["to"] == [
        {
            "namespaceSelector": {
                "matchLabels": {
                    "kubernetes.io/metadata.name": "kube-system",
                }
            }
        }
    ]
    assert dns["ports"] == [
        {"protocol": "UDP", "port": 53},
        {"protocol": "TCP", "port": 53},
    ]
    assert gateway["to"] == [{"podSelector": ingress["podSelector"]}]
    assert gateway["ports"] == [{"protocol": "TCP", "port": 8080}]
    assert ingress["policyTypes"] == ["Ingress"]
    assert ingress["ingress"] == [
        {
            "from": [{"podSelector": egress["podSelector"]}],
            "ports": [{"protocol": "TCP", "port": 8080}],
        }
    ]
    assert "annotations" not in policies["custos-smoke-test-egress"]["metadata"]


@pytest.mark.parametrize(
    "tag,sidecar,addresses",
    [
        ("dev", SIDECAR, ["10.96.0.1"]),
        (TAG, "sidecar:mutable", ["10.96.0.1"]),
        (TAG, SIDECAR, []),
        (TAG, SIDECAR, ["0.0.0.0/0"]),
    ],
)
def test_smoke_refuses_unpinned_or_unscoped_inputs(
    tag: str,
    sidecar: str,
    addresses: list[str],
) -> None:
    """Mutable builds and unspecified API scope cannot silently produce a smoke configuration."""
    with pytest.raises(ValueError):
        smoke.settings(tag, "custos-system", addresses, sidecar, HELPER)


def test_preseed_uses_real_bootstrap_image_and_secret_projection() -> None:
    """Pre-admission seeding preserves production database/permissions inputs and hook behavior."""
    documents = managed_render()
    original = next(
        row
        for row in documents
        if row["kind"] == "Job" and row["metadata"]["name"] == "custos-bootstrap"
    )
    job = smoke.seed_job(documents, TAG)
    container = job["spec"]["template"]["spec"]["containers"][0]
    assert (
        container["image"]
        == original["spec"]["template"]["spec"]["containers"][0]["image"]
    )
    assert container["command"] == ["python", "/smoke/runtime.py", "seed"]
    assert container["envFrom"] == [{"secretRef": {"name": "custos-app"}}]
    assert next(
        row for row in container["env"] if row["name"] == "SMOKE_EXECUTION_TOKEN"
    ) == {
        "name": "SMOKE_EXECUTION_TOKEN",
        "valueFrom": {"secretKeyRef": {"name": smoke.EXECUTION_SECRET, "key": "token"}},
    }
    assert "annotations" not in job["metadata"]
    assert (
        original["metadata"]["annotations"]["helm.sh/hook"]
        == "post-install,post-upgrade"
    )
    assert job["spec"]["activeDeadlineSeconds"] == 180


@pytest.mark.parametrize("architecture", ["amd64", "arm64"])
def test_prepare_migrates_before_identity_and_keeps_secrets_out_of_values(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    architecture: str,
) -> None:
    """Pre-admission jobs run in dependency order; only Secret references reach the overlay."""
    documents = managed_render()
    calls: list[tuple[list[str], Any]] = []

    def run(args: list[str], payload: Any = None) -> str:
        """Stub cluster I/O and certificate files, leaving actual render/domain data intact."""
        calls.append((args, payload))
        if args[:4] == ["kubectl", "get", "service", "kubernetes"]:
            return json.dumps({"spec": {"clusterIP": "10.96.0.1"}})
        if args[:4] == ["kubectl", "get", "endpoints", "kubernetes"]:
            return json.dumps({"subsets": [{"addresses": [{"ip": "172.18.0.2"}]}]})
        if args[:2] == ["docker", "inspect"]:
            return "172.18.0.3"
        if args[0] == "openssl":
            Path(args[args.index("-out") + 1]).write_text("synthetic certificate")
            Path(args[args.index("-keyout") + 1]).write_text("synthetic private key")
        if args[:2] == ["helm", "template"]:
            return yaml.safe_dump_all(documents)
        return ""

    monkeypatch.setitem(smoke.prepare.__globals__, "command", run)
    for key, value in {
        "NS": "custos-system",
        "GITHUB_SHA": TAG,
        "SMOKE_SIDECAR_IMAGE": SIDECAR,
        "SMOKE_HOOK_HELPER_IMAGE": HELPER,
        "CHART": "unused-chart",
        "VALUES": "unused-profile",
        "RELEASE": "custos",
        "SMOKE_ARCHITECTURE": architecture,
    }.items():
        monkeypatch.setenv(key, value)
    output = tmp_path / "values.yaml"
    smoke.prepare(output)
    config = yaml.safe_load(output.read_text())
    hooks = config["connector-service"]["hookRuntime"]
    assert hooks["architecture"] == architecture
    registry = hooks["registryUrl"].removeprefix("http://").removesuffix(":5000")
    resources = {
        payload["kind"]: payload
        for _, payload in calls
        if isinstance(payload, dict)
        and payload.get("kind") in ("Service", "Endpoints", "NetworkPolicy")
    }
    assert registry == resources["Service"]["metadata"]["name"] + ".custos-system.svc"
    assert resources["Service"]["spec"]["clusterIP"] == "None"
    assert resources["Endpoints"]["subsets"] == [
        {"addresses": [{"ip": "172.18.0.3"}], "ports": [{"port": 5000}]}
    ]
    connector = next(
        row
        for row in documents
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-connector-service"
    )
    labels = connector["spec"]["template"]["metadata"]["labels"]
    policy = resources["NetworkPolicy"]["spec"]
    assert all(
        labels[key] == value
        for key, value in policy["podSelector"]["matchLabels"].items()
    )
    assert policy["policyTypes"] == ["Egress"]
    assert policy["egress"] == [
        {
            "to": [{"ipBlock": {"cidr": "172.18.0.3/32"}}],
            "ports": [{"protocol": "TCP", "port": 5000}],
        }
    ]
    import tomllib

    for kind in ("kind.yaml", "kind-certification.yaml"):
        kind_config = yaml.safe_load((ROOT / "tests/helm/smoke" / kind).read_text())
        containerd = tomllib.loads("\n".join(kind_config["containerdConfigPatches"]))
        mirrors = containerd["plugins"]["io.containerd.grpc.v1.cri"]["registry"][
            "mirrors"
        ]
        assert mirrors[registry + ":5000"]["endpoint"] == [
            "http://custos-smoke-registry:5000"
        ]
    jobs = [
        payload
        for _, payload in calls
        if isinstance(payload, dict) and payload.get("kind") == "Job"
    ]
    assert [job["metadata"]["name"] for job in jobs] == [
        "smoke-schema-migrate",
        "smoke-execution-bootstrap",
    ]
    migration_wait = next(
        index
        for index, (args, _) in enumerate(calls)
        if "job/smoke-schema-migrate" in args
    )
    identity_create = next(
        index for index, (_, payload) in enumerate(calls) if payload is jobs[1]
    )
    assert migration_wait < identity_create
    for _, payload in calls:
        if isinstance(payload, dict) and payload.get("kind") == "Secret":
            assert "stringData" in payload
            assert all(
                value not in output.read_text()
                for value in payload["stringData"].values()
            )


def test_command_failure_does_not_echo_private_process_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Secret-bearing stdout/stderr cannot be included in the raised operator error."""
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *args, **kwargs: subprocess.CompletedProcess(
            args[0],
            1,
            stdout="sensitive fixture output",
            stderr="sensitive fixture error",
        ),
    )
    with pytest.raises(
        RuntimeError, match="smoke prerequisite command failed"
    ) as result:
        smoke.command(
            ["kubectl", "create", "-f", "-"], {"stringData": {"token": "private"}}
        )
    assert "sensitive" not in str(result.value)
    assert "private" not in str(result.value)


@pytest.mark.parametrize("address", ["", "127.0.0.1", "0.0.0.0", "8.8.8.8"])
def test_prepare_refuses_an_unusable_or_public_registry_address(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    address: str,
) -> None:
    """A missing/private-network mismatch cannot create a broad registry network allowance."""
    command = Mock(
        side_effect=[
            json.dumps({"spec": {"clusterIP": "10.96.0.1"}}),
            json.dumps({"subsets": [{"addresses": [{"ip": "172.18.0.2"}]}]}),
            address,
        ]
    )
    monkeypatch.setitem(smoke.prepare.__globals__, "command", command)
    for key, value in {
        "NS": "custos-system",
        "GITHUB_SHA": TAG,
        "SMOKE_SIDECAR_IMAGE": SIDECAR,
        "SMOKE_HOOK_HELPER_IMAGE": HELPER,
    }.items():
        monkeypatch.setenv(key, value)
    with pytest.raises(ValueError):
        smoke.prepare(tmp_path / "values.yaml")
    assert not (tmp_path / "values.yaml").exists()
    assert command.call_count == 3


@pytest.mark.parametrize("architecture", ["amd64", "arm64"])
def test_detected_architecture_reaches_the_actual_connector_runtime(
    monkeypatch: pytest.MonkeyPatch,
    architecture: str,
) -> None:
    """Render the real chart to prevent a verified ARM engine falling back to AMD64 hook settings."""
    monkeypatch.setenv("SMOKE_ARCHITECTURE", architecture)
    config = next(
        row
        for row in managed_render()
        if row["kind"] == "ConfigMap"
        and "CONN_HOOK_ARCHITECTURE" in row.get("data", {})
    )
    assert config["data"]["CONN_HOOK_ARCHITECTURE"] == architecture


def test_readiness_failure_retains_probe_cause_and_ready_arm_logs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Keep a real child probe's HTTP failure and both log streams, never private content."""
    from contextlib import redirect_stdout

    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("ARM_RUNTIME_ENABLED", "true")
    monkeypatch.setenv("ARM_ARTIFACT_STORE", "csi")
    monkeypatch.setattr(ssl, "create_default_context", Mock())
    body = io.BytesIO(b"syntheticPrivateBody")
    calls: list[list[str]] = []

    def reject(*args: Any, **kwargs: Any) -> None:
        """Simulate a real HTTP rejection with private URL, headers and body."""
        raise urllib.error.HTTPError(
            "https://private/?token=syntheticPrivateURL",
            503,
            "syntheticPrivateMessage",
            Message(),
            body,
        )

    def run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        """Execute the actual serialized probe; supply logs without a Pod-readiness filter."""
        calls.append(args)
        if "exec" in args:
            stream = io.StringIO()
            program = tmp_path / "readiness_probe.py"
            program.write_text(args[-1])
            with redirect_stdout(stream), pytest.raises(SystemExit) as exited:
                runpy.run_path(str(program))
            code = exited.value.code
            assert isinstance(code, int)
            return subprocess.CompletedProcess(
                args, code, stream.getvalue(), "syntheticPrivateStderr"
            )
        assert "logs" in args and "activity-runtime-manager" in args
        assert "--tail=200" in args and "--limit-bytes=32768" in args
        return subprocess.CompletedProcess(
            args,
            0,
            'File "/private/resources.py", line 221, in probe_dependencies\n'
            "syntheticPrivateMessage",
            "",
        )

    monkeypatch.setattr(urllib.request, "urlopen", reject)
    monkeypatch.setattr(subprocess, "run", run)
    output = tmp_path / "runtime-evidence.json"
    with pytest.raises(RuntimeError):
        smoke.verify(output)
    report = json.loads((tmp_path / "runtime-readiness-diagnostics.json").read_text())
    assert report["sha"] == TAG and report["readinessProofFailed"] is True
    assert report["probe"]["category"] == "http_status"
    assert report["probe"]["httpStatus"] == 503
    assert report["probe"]["errorType"] == "HTTPError"
    assert report["probe"]["frames"]
    assert report["collectionErrors"] == []
    assert set(report["serviceLogs"]) == {"arm-current", "arm-previous"}
    assert all(
        row["frames"]
        == [{"file": "resources.py", "line": 221, "function": "probe_dependencies"}]
        for row in report["serviceLogs"].values()
    )
    assert len(calls) == 3 and "--previous" in calls[-1]
    assert body.closed
    assert not output.exists()
    retained = json.dumps(report) + capsys.readouterr().out
    assert "syntheticPrivate" not in retained and "/private/" not in retained


@pytest.mark.parametrize(
    "error,category",
    [
        (
            subprocess.TimeoutExpired(["private"], 30, output="syntheticPrivate"),
            "exec_timeout",
        ),
        (FileNotFoundError("syntheticPrivate"), "exec_unavailable"),
        (None, "exec_exit"),
    ],
)
def test_readiness_exec_failures_survive_secondary_collection_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    error: Exception | None,
    category: str,
) -> None:
    """Retain the primary exec failure when current/previous log collection also fails."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)

    def run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        """Reject exec separately from the independently failing log commands."""
        if "exec" in args:
            if error is not None:
                raise error
            return subprocess.CompletedProcess(args, 1, "", "syntheticPrivate")
        raise OSError("syntheticPrivate")

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises((RuntimeError, OSError, subprocess.TimeoutExpired)) as raised:
        smoke.verify(tmp_path / "runtime-evidence.json")
    if error is not None:
        assert raised.value is error
    text = (tmp_path / "runtime-readiness-diagnostics.json").read_text()
    report = json.loads(text)
    assert report["failure"]["category"] == category
    assert report["probe"] is None
    assert [row["source"] for row in report["collectionErrors"]] == [
        "arm-current",
        "arm-previous",
    ]
    assert "syntheticPrivate" not in text


@pytest.mark.parametrize(
    "kind,category,error_type",
    [
        ("tls", "tls", "SSLCertVerificationError"),
        ("timeout", "timeout", "TimeoutError"),
        ("ca-file", "tls", "FileNotFoundError"),
        ("configuration", "configuration", "AssertionError"),
        ("json", "invalid_response", "JSONDecodeError"),
        ("status", "invalid_response", "AssertionError"),
        ("oversized", "invalid_response", "ValueError"),
    ],
)
def test_readiness_probe_categorizes_failures_without_response_or_exception_text(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    category: str,
    error_type: str,
) -> None:
    """Distinguish trusted-probe failures and cap response reads without retaining private data."""
    monkeypatch.setenv(
        "ARM_RUNTIME_ENABLED", "true" if kind != "configuration" else "false"
    )
    monkeypatch.setenv("ARM_ARTIFACT_STORE", "csi")
    tls = Mock()
    if kind == "ca-file":
        tls.side_effect = FileNotFoundError("syntheticPrivateCA")
    monkeypatch.setattr(ssl, "create_default_context", tls)
    response = MagicMock(status=200)
    response.__enter__.return_value = response
    response.read.return_value = {
        "json": b"syntheticPrivateBody",
        "status": b'{"status":"syntheticPrivateStatus"}',
        "oversized": b"x" * 4097,
    }.get(kind, b'{"status":"ready"}')
    urlopen = Mock(return_value=response)
    if kind in {"tls", "timeout"}:
        root = (
            ssl.SSLCertVerificationError("syntheticPrivateCertificate")
            if kind == "tls"
            else TimeoutError("syntheticPrivateTimeout")
        )
        urlopen.side_effect = urllib.error.URLError(root)
    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    report = smoke.readiness_probe()
    assert report["ready"] is False
    assert report["category"] == category and report["errorType"] == error_type
    assert report["frames"] and len(report["frames"]) <= 5
    if kind in {"json", "status", "oversized"}:
        response.read.assert_called_once_with(4097)
        response.__exit__.assert_called_once()
    assert "syntheticPrivate" not in json.dumps(report)


def test_successful_readiness_keeps_original_evidence_and_skips_failure_collection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A trusted ready response emits only the existing success artifact and executes once."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("ARM_RUNTIME_ENABLED", "true")
    monkeypatch.setenv("ARM_ARTIFACT_STORE", "csi")
    monkeypatch.setattr(ssl, "create_default_context", Mock())
    response = MagicMock(status=200)
    response.__enter__.return_value = response
    body = b'{"status":"ready","private":"syntheticPrivate"}'
    response.read.return_value = body + b" " * (4096 - len(body))
    monkeypatch.setattr(urllib.request, "urlopen", Mock(return_value=response))
    probe = smoke.readiness_probe()
    assert probe["ready"] is True
    run = Mock(
        return_value=subprocess.CompletedProcess(
            [], 0, "RUNTIME_READINESS_PROBE " + json.dumps(probe), ""
        )
    )
    monkeypatch.setattr(subprocess, "run", run)
    output = tmp_path / "runtime-evidence.json"
    smoke.verify(output)
    report = json.loads(output.read_text())
    assert report["actualSchedulerReady"] is True and report["sha"] == TAG
    assert run.call_count == 1
    assert "syntheticPrivate" not in output.read_text()
    assert not (tmp_path / "runtime-readiness-diagnostics.json").exists()


def test_public_success_only_emits_a_runner_runtime_candidate(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Public projection never supplies backend authority or proves the Workflow's domain outcome."""
    gateway = object.__new__(receivers.Gateway)
    monkeypatch.setattr(gateway, "request", Mock(return_value={"status": "succeeded"}))
    run_id = "00000000-0000-4000-8000-000000000001"
    gateway.wait_terminal(run_id)
    assert capsys.readouterr().out == receivers.RUNTIME_PREFIX + run_id + "\n"


@pytest.mark.parametrize(
    "defect", [None, "missing-candidate", "missing-proof", "failed-runtime"]
)
def test_receiver_phase_requires_runner_output_verification(
    monkeypatch: pytest.MonkeyPatch,
    defect: str | None,
) -> None:
    """A successful public Job/report cannot mask absent or failed actual start/resume effects."""
    import receiver_recovery

    phase = "pull-resume"
    run_id = "00000000-0000-4000-8000-000000000001"
    report = {
        "sha": TAG,
        "phase": phase,
        "completedScenarios": list(receivers.PHASE_SCENARIOS[phase]),
        "elapsedSeconds": 1.0,
        "fullReceiverCertification": False,
    }
    logs = receivers.REPORT_PREFIX + json.dumps(report)
    if defect != "missing-candidate":
        logs += "\n" + receivers.RUNTIME_PREFIX + run_id
    result: str | Exception = (
        RuntimeError("controlled failed Workflow output")
        if defect == "failed-runtime"
        else ""
        if defect == "missing-proof"
        else receiver_recovery.VERIFIED_PREFIX + run_id
    )
    command = Mock(
        side_effect=[
            "created",
            json.dumps({"status": {"succeeded": 1}}),
            logs,
            result,
        ]
    )
    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    if defect:
        with pytest.raises(RuntimeError):
            receivers.run_client("synthetic:tested", "10.244.0.12", phase=phase)
    else:
        assert (
            receivers.run_client("synthetic:tested", "10.244.0.12", phase=phase)
            == report
        )
        args = command.call_args.args[0]
        assert args[4:8] == [
            "deployment/custos-workflow-service",
            "-c",
            "workflow-service",
            "--",
        ]
        assert args[-2:] == ["--verify-runtime", run_id]
        assert command.call_args.kwargs["timeout"] == 200


@pytest.mark.parametrize(
    "change",
    [
        {"httpStatus": True},
        {"phase": ["syntheticPrivate"]},
        {"errorType": "syntheticPrivate"},
        {"frames": [{"file": "/private/source.py", "function": "probe", "line": 1}]},
        {"private": "syntheticPrivate" * 700},
    ],
)
def test_malformed_readiness_record_is_an_explicit_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    change: dict[str, Any],
) -> None:
    """Reject malformed producer records without retaining their unsafe fields or claiming success."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    row = {
        "ready": False,
        "phase": "request",
        "category": "http_status",
        "errorType": "HTTPError",
        "httpStatus": 503,
        "frames": [],
    } | change
    run = Mock(
        return_value=subprocess.CompletedProcess(
            [], 0, "RUNTIME_READINESS_PROBE " + json.dumps(row), ""
        )
    )
    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(ValueError):
        smoke.verify(tmp_path / "runtime-evidence.json")
    text = (tmp_path / "runtime-readiness-diagnostics.json").read_text()
    report = json.loads(text)
    assert report["failure"]["category"] == "invalid_probe_record"
    assert report["probe"] is None
    assert "syntheticPrivate" not in text and "/private/" not in text
    assert not (tmp_path / "runtime-evidence.json").exists()


def test_readiness_artifact_write_failure_preserves_the_original_probe_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Keep the original error and safe stdout evidence when the artifact cannot be written."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    error = subprocess.TimeoutExpired(["private"], 30, stderr="syntheticPrivate")
    monkeypatch.setattr(subprocess, "run", Mock(side_effect=error))
    with pytest.raises(subprocess.TimeoutExpired) as raised:
        smoke.verify(tmp_path / "absent" / "runtime-evidence.json")
    assert raised.value is error
    text = capsys.readouterr().out
    report = json.loads(text)
    assert report["failure"]["category"] == "exec_timeout"
    assert report["collectionErrors"][-1] == {
        "source": "artifact",
        "errorType": "OSError",
    }
    assert "syntheticPrivate" not in text


@pytest.mark.parametrize(
    ("invalid", "count"),
    [
        (None, 1),
        (None, 51),
        ({"component": ["syntheticPrivate"]}, 1),
        ({"httpStatus": True}, 1),
        (
            {
                "frames": [
                    {"file": "/private/source.py", "function": "probe", "line": 1}
                ]
            },
            1,
        ),
        ({"message": "syntheticPrivate" * 400}, 1),
    ],
)
def test_ready_arm_component_evidence_is_bounded_and_collection_errors_are_explicit(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    invalid: dict[str, Any] | None,
    count: int,
) -> None:
    """Collect components from both Ready-ARM streams, excluding private fields and bad records."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    record = {
        "probeId": "a" * 32,
        "phase": "readiness",
        "component": "artifacts",
        "reason": "error",
        "errorType": "BackendUnavailable",
        "httpStatus": None,
        "frames": [
            {"file": "resources.py", "function": "probe_artifacts", "line": 125}
        ],
        "message": "syntheticPrivateMessage",
        "url": "https://private/?token=syntheticPrivate",
    }

    def run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        """Return primary exec failure, then bounded current/previous structured logs."""
        if "exec" in args:
            return subprocess.CompletedProcess(args, 1, "", "syntheticPrivate")
        row = {**record, "phase": "startup"} if "--previous" in args else record
        if invalid is not None:
            row = {**row, **invalid}
        logs = "\n".join(
            "WARNING ARM_READINESS_FAILURE "
            + json.dumps(row if count == 1 else {**row, "probeId": f"{index:032x}"})
            for index in range(count)
        )
        return subprocess.CompletedProcess(args, 0, logs)

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(RuntimeError):
        smoke.verify(tmp_path / "runtime-evidence.json")
    text = (tmp_path / "runtime-readiness-diagnostics.json").read_text()
    report = json.loads(text)
    assert report["failure"] == {"category": "exec_exit"}
    assert "syntheticPrivate" not in text and "https://" not in text
    if invalid is not None:
        assert [row["source"] for row in report["collectionErrors"]] == [
            "arm-current",
            "arm-previous",
        ]
    else:
        assert report["collectionErrors"] == []
        evidence = report["serviceLogs"]["arm-current"]
        rows = evidence["componentFailures"]
        assert len(rows) == min(count, 50)
        assert evidence["componentFailuresTruncated"] is (count > 50)
        current = rows[0]
        previous = report["serviceLogs"]["arm-previous"]["componentFailures"][0]
        assert current["component"] == "artifacts" and current["phase"] == "readiness"
        assert previous["phase"] == "startup"
        assert current["frames"] == record["frames"]
        assert current["probeId"] == (
            record["probeId"] if count == 1 else f"{count - 50:032x}"
        )


@pytest.mark.parametrize(
    ("limit_reached", "partial"),
    [(True, True), (True, False), (False, True)],
)
def test_readiness_byte_capped_logs_preserve_complete_component_records(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    limit_reached: bool,
    partial: bool,
) -> None:
    """Keep complete records before a byte-cut final line, but do not excuse uncapped invalid JSON."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    record = {
        "probeId": "a" * 32,
        "phase": "readiness",
        "component": "artifacts",
        "reason": "error",
        "errorType": "BackendUnavailable",
        "httpStatus": None,
        "frames": [],
    }
    lines = [
        "WARNING ARM_READINESS_FAILURE "
        + json.dumps({**record, "probeId": f"{index:032x}"})
        + "\n"
        for index in range(4)
    ]
    logs = "".join(lines[:3]) + (
        'WARNING ARM_READINESS_FAILURE {"probeId": "syntheticPrivateTail'
        if partial
        else lines[3]
    )
    if limit_reached:
        padding_bytes = 32768 - len(logs.encode()) - 1
        # Multibyte filler checks the byte cap rather than a character-count proxy.
        logs = "\u00e9" * (padding_bytes // 2) + "x" * (padding_bytes % 2) + "\n" + logs
        assert len(logs.encode()) == 32768
    log_file = tmp_path / "arm-log.bin"
    payload = logs.encode()
    if limit_reached and partial:
        payload = payload[:-1] + "\u00e9".encode() + b"syntheticPrivateTail"
        assert payload[32767:32769] == b"\xc3\xa9"
    log_file.write_bytes(payload)
    original_run = subprocess.run

    def run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        """Decode real child bytes with the collector's options, including a split UTF-8 character."""
        if "exec" in args:
            return subprocess.CompletedProcess(args, 1, "", "syntheticPrivate")
        assert "--tail=200" in args and "--limit-bytes=32768" in args
        return original_run(
            [
                sys.executable,
                "-c",
                "import pathlib,sys; sys.stdout.buffer.write(pathlib.Path(sys.argv[1]).read_bytes()[:32768])",
                str(log_file),
            ],
            **kwargs,
        )

    monkeypatch.setattr(subprocess, "run", run)
    with pytest.raises(RuntimeError):
        smoke.verify(tmp_path / "runtime-evidence.json")
    text = (tmp_path / "runtime-readiness-diagnostics.json").read_text()
    report = json.loads(text)
    assert report["failure"] == {"category": "exec_exit"}
    assert "syntheticPrivate" not in text + capsys.readouterr().out
    if not limit_reached:
        assert report["collectionErrors"] == [
            {"source": source, "errorType": "ValueError"}
            for source in ("arm-current", "arm-previous")
        ]
    else:
        assert report["collectionErrors"] == []
        for evidence in report["serviceLogs"].values():
            assert evidence["logByteLimitReached"] is True
            assert evidence["componentFailuresTruncated"] is True
            assert [row["probeId"] for row in evidence["componentFailures"]] == [
                f"{index:032x}" for index in range(3 if partial else 4)
            ]


def test_preseed_grants_only_workspace_execution_and_closes_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real adapter boundary receives a scoped executor, not a platform-admin shortcut."""
    monkeypatch.syspath_prepend(str(ROOT / "src/jobs/bootstrap/src"))
    import custos_bootstrap.__main__ as bootstrap
    from custos_auth.roles import ROLE_WORKSPACE_EXECUTOR
    from custos_auth.tokens import mint_token
    from custos_pg import PgAuthAdapter
    from custos_pg.pool import LazyPool
    from custos_spl.interfaces.auth_store import WorkspaceScope

    seed = AsyncMock()
    grant, principal, credential, close = (
        AsyncMock(),
        AsyncMock(),
        AsyncMock(),
        AsyncMock(),
    )
    monkeypatch.setattr(bootstrap, "seed_platform", seed)
    monkeypatch.setattr(PgAuthAdapter, "put_role_binding", grant)
    monkeypatch.setattr(PgAuthAdapter, "put_principal", principal)
    monkeypatch.setattr(PgAuthAdapter, "put_service_token", credential)
    monkeypatch.setattr(LazyPool, "aclose", close)
    pool_factory = Mock(wraps=LazyPool)
    monkeypatch.setattr("custos_pg.pool.LazyPool", pool_factory)
    token, hashed = mint_token()
    monkeypatch.setenv("SMOKE_EXECUTION_TOKEN", token)
    monkeypatch.setenv("CUSTOS_PG_DSN", "postgresql://unused/synthetic")
    asyncio.run(smoke.seed_execution())
    binding = grant.call_args.args[0]
    assert binding.role_id == ROLE_WORKSPACE_EXECUTOR
    assert binding.scope == WorkspaceScope(smoke.WORKSPACE)
    assert principal.call_args.args[0].workspace_id == smoke.WORKSPACE
    assert binding.bound_by == principal.call_args.args[0].principal_id
    assert credential.call_args.args[0].hash == hashed
    assert token not in repr(credential.call_args.args[0])
    assert seed.call_args.kwargs["admin_oidc_issuer"] is None
    close.assert_awaited_once()
    connection = SimpleNamespace(set_type_codec=AsyncMock())
    asyncio.run(pool_factory.call_args.kwargs["init"](connection))
    codec = connection.set_type_codec.call_args
    assert codec.args == ("jsonb",)
    scope = {"type": "workspace", "workspace_id": smoke.WORKSPACE}
    encoded = codec.kwargs["encoder"](scope)
    assert isinstance(encoded, str)
    assert codec.kwargs["decoder"](encoded) == scope


def test_real_gateway_minted_metadata_reaches_real_workflow_list_handler() -> None:
    """Keep actual minter/signer/verifier defaults compatible without legacy identity headers."""
    import base64

    from custos_auth.callctx_signer import (
        CallContextSigner,
        SigningKey,
        StaticSigningKeyResolver,
    )
    from custos_callctx import CallContextVerifier, JwksCache
    from custos_gateway.clients.auth import (
        CallctxSignRequest,
        CallctxSignResponse,
        FakeAuthServiceClient,
    )
    from custos_gateway.middleware.auth import AuthorizedCaller
    from custos_gateway.middleware.callctx_mint import mint_call_context
    from custos_workflow import create_app
    from custos_workflow.providers import load_run_components
    from custos_workflow.runtime import FakeWorkflowRuntime
    from fastapi import FastAPI, Request
    from fastapi.testclient import TestClient

    key = SigningKey.generate()
    signer = CallContextSigner(StaticSigningKeyResolver(key))

    class SigningClient(FakeAuthServiceClient):
        """Replace only the remote signing RPC with its actual domain signer."""

        async def callctx_sign(
            self, request: CallctxSignRequest
        ) -> CallctxSignResponse:
            """Honor the Gateway's exact authorized sign request and signer defaults."""
            result = await signer.sign(
                principal_id=request.principal_id,
                workspace_id=request.workspace_id,
                caller_component=request.caller_component,
                permissions=request.permissions,
            )
            return CallctxSignResponse(
                token=result.token,
                kid=result.kid,
                jti=result.jti,
                iat=result.iat,
                exp=result.exp,
            )

    gateway = FastAPI()
    gateway.state.auth_client = SigningClient()
    outbound = Request(
        {"type": "http", "method": "GET", "path": "/", "headers": [], "app": gateway}
    )
    outbound.state.auth = AuthorizedCaller(
        principal_id="operator",
        audit_event_id="synthetic",
        permission="run:read",
        workspace_id="ws",
    )
    outbound.state.correlation_id = "synthetic-correlation"
    minted = asyncio.run(mint_call_context(outbound))
    assert set(minted.metadata) == {"x-custos-callctx", "x-correlation-id"}

    async def fetch(url: str) -> tuple[dict[str, str], dict[str, Any]]:
        """Expose the real signing key's public portion to the shared JWKS verifier."""
        encoded = (
            base64.urlsafe_b64encode(key.public_key.public_bytes_raw())
            .decode()
            .rstrip("=")
        )
        return {}, {
            "keys": [{"kty": "OKP", "crv": "Ed25519", "kid": key.kid, "x": encoded}]
        }

    app = create_app(
        require_call_context=True,
        run_components=load_run_components(
            env={}, workflow_runtime=FakeWorkflowRuntime()
        ),
        call_context_verifier=CallContextVerifier(
            jwks_cache=JwksCache(
                jwks_url="http://auth/.well-known/jwks.json", fetcher=fetch
            ),
        ),
        app_api_token="synthetic-app-token",
        gateway_namespace="custos",
    )
    with TestClient(app) as client:
        response = client.get(
            "/v1/workspaces/ws/runs",
            headers={
                **minted.metadata,
                "dapr-api-token": "synthetic-app-token",
                "dapr-caller-app-id": "api-gateway",
                "dapr-caller-namespace": "custos",
            },
        )
    assert response.status_code == 200
    assert response.json() == {"items": [], "nextCursor": None}


def test_public_execution_opt_in_keeps_background_default_and_separate_secret_scope() -> (
    None
):
    """The actual rendered public opt-in adds its caller pin without sharing its client token."""
    documents = managed_render(public_execution=True)
    workflow = next(
        row
        for row in documents
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-workflow-service"
    )
    env = {
        row["name"]: row
        for row in workflow["spec"]["template"]["spec"]["containers"][0]["env"]
    }
    assert env["WF_PUBLIC_EXECUTION_ENABLED"]["value"] == "true"
    bindings = json.loads(env["CUSTOS_EXECUTION_BINDINGS"]["value"])
    assert bindings["defaults"] == {smoke.WORKSPACE: "smoke-v1"}
    caller = next(
        row for row in bindings["bindings"] if row["principalId"] == public.OPERATOR
    )
    assert caller["secretRef"] == public.EXECUTION_RESOURCE
    configuration = next(
        row
        for row in documents
        if row["kind"] == "Configuration"
        and row["metadata"]["name"] == "custos-receivers-workflow-service"
    )
    scopes = configuration["spec"]["secrets"]["scopes"]
    secrets = next(row for row in scopes if row["storeName"] == "kubernetes")
    assert public.EXECUTION_RESOURCE in secrets["allowedSecrets"]
    assert public.RESOURCE not in secrets["allowedSecrets"]


def test_public_preparation_preserves_dsn_and_separates_credentials(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Seed before activation without dropping DSN settings or sharing execution credentials."""
    documents = managed_render(public_execution=True)
    overlay = tmp_path / "values.yaml"
    overlay.write_text(
        yaml.safe_dump(
            smoke.settings(TAG, "custos-system", ["10.96.0.1"], SIDECAR, HELPER)
        )
    )
    wait = Mock()
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setitem(
        sys.modules, "runtime", SimpleNamespace(command=Mock(), seed_job=smoke.seed_job)
    )
    monkeypatch.setitem(public.prepare.__globals__, "rendered", lambda path: documents)
    monkeypatch.setitem(public.prepare.__globals__, "wait_job", wait)
    public.prepare(overlay)
    seed = wait.call_args.args[0]
    container = seed["spec"]["template"]["spec"]["containers"][0]
    original = smoke.seed_job(documents, TAG)["spec"]["template"]["spec"]["containers"][
        0
    ]
    for row in original["env"]:
        if row["name"] != "SMOKE_EXECUTION_TOKEN":
            assert row in container["env"]
    env = {row["name"]: row for row in container["env"]}
    assert (
        env["CUSTOS_TEST_TOKEN"]["valueFrom"]["secretKeyRef"]["name"] == public.RESOURCE
    )
    assert (
        env["CUSTOS_TEST_EXECUTION_TOKEN"]["valueFrom"]["secretKeyRef"]["name"]
        == public.EXECUTION_RESOURCE
    )
    assert "SMOKE_EXECUTION_TOKEN" not in env
    assert yaml.safe_load(overlay.read_text())["global"]["receiverRuntime"][
        "publicExecutionEnabled"
    ]


def test_public_fixture_enables_only_its_matching_disposable_safety_scope() -> None:
    """The owned overlay renders the actual app ID and both attestations, not profile defaults."""
    documents = managed_render(public_execution=True)
    deployment = next(
        row
        for row in documents
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-workflow-service"
    )
    data = next(
        row["data"]
        for row in documents
        if row["kind"] == "ConfigMap"
        and row["metadata"]["name"] == "custos-workflow-service"
    )
    assert (
        data["WF_ACCEPTED_START_SCOPE"]
        == deployment["spec"]["template"]["metadata"]["annotations"]["dapr.io/app-id"]
    )
    assert data["WF_ACCEPTED_START_HISTORY_RETAINED"] == "true"
    assert data["WF_ACCEPTED_START_WRITERS_CONTROLLED"] == "true"
    unconfigured = next(
        row["data"]
        for row in managed_render()
        if row["kind"] == "ConfigMap"
        and row["metadata"]["name"] == "custos-workflow-service"
    )
    assert unconfigured["WF_ACCEPTED_START_SCOPE"] == ""
    assert unconfigured["WF_ACCEPTED_START_HISTORY_RETAINED"] == "false"
    assert unconfigured["WF_ACCEPTED_START_WRITERS_CONTROLLED"] == "false"


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("deploymentId", "production"),
        ("enabled", False),
        ("executionBindingsBundle", "external-bundle"),
    ],
)
def test_public_fixture_refuses_non_owned_safety_assertions(
    key: str, value: Any
) -> None:
    """A general receiver configuration is not permission to attest history or writers."""
    config = smoke.settings(TAG, "custos-system", ["10.96.0.1"], SIDECAR, HELPER)
    config["global"]["receiverRuntime"][key] = value
    with pytest.raises(ValueError, match="owned inline overlay"):
        public.configure_public_execution(config)
    assert "workflow-service" not in config


@pytest.mark.parametrize("status", ["ALREADY_EXISTS", "UNAVAILABLE", "OK"])
def test_strict_retry_requires_native_already_exists(status: str) -> None:
    """Only native duplicate refusal is expected; transport failures and successful replacement fail."""

    class NativeError(grpc.RpcError):
        """Supply a native status without retaining error text."""

        def code(self) -> grpc.StatusCode:
            """Expose the actual rejection category used by the probe."""
            return getattr(grpc.StatusCode, status)

    async def retry() -> str:
        """Model one wire result, not a workflow deduplication implementation."""
        if status != "OK":
            raise NativeError()
        return "existing-instance"

    pending = public.strict_start_retry(
        "active-retry", "waiting", "existing-instance", retry()
    )
    if status == "ALREADY_EXISTS":
        asyncio.run(pending)
    elif status == "UNAVAILABLE":
        with pytest.raises(NativeError):
            asyncio.run(pending)
    else:
        with pytest.raises(RuntimeError, match="unexpectedly scheduled"):
            asyncio.run(pending)


@pytest.mark.parametrize("run_id", [None, "cancelled-root"])
def test_public_workflow_client_inherits_only_public_policy_identity(
    monkeypatch: pytest.MonkeyPatch,
    run_id: str | None,
) -> None:
    """The lifecycle probe has no seed/mesh authority despite using a production image."""
    monkeypatch.setenv("GITHUB_SHA", TAG)
    original = next(
        row
        for row in managed_render()
        if row["kind"] == "Pod" and row["metadata"]["name"] == "custos-smoke-test"
    )
    job = public.client_job(original, "public-client:" + TAG, run_id=run_id)
    pod = job["spec"]["template"]
    assert set(pod) == {"metadata", "spec"}
    assert pod["metadata"] == {"labels": original["metadata"]["labels"]}
    spec = pod["spec"]
    assert spec["automountServiceAccountToken"] is False
    assert "serviceAccountName" not in spec
    container = spec["containers"][0]
    env = {row["name"]: row for row in container["env"]}
    assert set(env) == {"GITHUB_SHA", "PYTHONDONTWRITEBYTECODE", "CUSTOS_TEST_TOKEN"}
    assert "envFrom" not in container
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    assert container["resources"]["limits"]


def test_public_start_acceptance_does_not_count_as_runtime_completion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An accepted start that never completes cannot produce a successful proof."""
    calls = 0

    def request(method: str, path: str, body: object = None) -> dict[str, str]:
        """Return HTTP-shaped acceptance and pending state without real completion."""
        nonlocal calls
        calls += 1
        return (
            {"runId": "074171de-bc84-5ea4-b636-1135477620e1"}
            if method == "POST"
            else {"status": "pending"}
        )

    monkeypatch.setitem(public.exercise.__globals__, "request", request)
    times = iter((0.0, 121.0))
    monkeypatch.setitem(
        public.exercise.__globals__,
        "time",
        SimpleNamespace(monotonic=lambda: next(times)),
    )
    with pytest.raises(RuntimeError, match="did not complete"):
        public.exercise()
    assert calls == 2


@pytest.mark.parametrize(
    "field,value",
    [
        ("sha", "stale"),
        ("publicWorkflowCompleted", False),
        ("publicReadbackVerified", False),
        ("fullReceiverCertification", True),
        ("runId", None),
        ("cancellationRunId", None),
    ],
)
def test_public_lifecycle_evidence_rejects_stale_or_incomplete_reports(
    field: str,
    value: object,
) -> None:
    """Job success cannot hide stale commit attribution or missing actual effects."""
    report = {
        "sha": TAG,
        "publicWorkflowCompleted": True,
        "publicReadbackVerified": True,
        "fullReceiverCertification": False,
        "runId": "synthetic",
        "cancellationRunId": "synthetic-waiting",
    }
    report[field] = value
    with pytest.raises(ValueError, match="stale or incomplete"):
        public.report_from_logs(public.REPORT_PREFIX + json.dumps(report), TAG)


@pytest.mark.parametrize("status", ["cancelled", "cancelling"])
def test_private_probe_uses_real_execution_client_and_requires_terminal_cancellation(
    monkeypatch: pytest.MonkeyPatch, status: str
) -> None:
    """Keep actual credential exchange and reject in-progress cancellation without forging peers."""
    import time

    import httpx

    trigger = next(
        row
        for row in managed_render(public_execution=True)
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-trigger-service"
    )
    for row in trigger["spec"]["template"]["spec"]["containers"][0]["env"]:
        if "value" in row:
            monkeypatch.setenv(row["name"], row["value"])
    monkeypatch.setenv("DAPR_API_TOKEN", "synthetic-sidecar-api-token")
    calls: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        """Double only local Dapr I/O; no caller app/namespace headers may originate in the client."""
        calls.append(request)
        assert request.url.host == "127.0.0.1"
        assert request.headers["dapr-api-token"] == "synthetic-sidecar-api-token"
        assert "dapr-caller-app-id" not in request.headers
        assert "dapr-caller-namespace" not in request.headers
        if request.method == "GET":
            assert public.EXECUTION_RESOURCE in request.url.path
            return httpx.Response(200, json={"token": "synthetic-server-credential"})
        if request.url.path.endswith("/rpc/callctx.exchangeExecution"):
            assert json.loads(request.content) == {
                "token": "synthetic-server-credential",
                "workspaceId": public.WORKSPACE,
                "principalId": public.OPERATOR,
                "operation": "workflow-cancel",
            }
            now = int(time.time())
            return httpx.Response(
                200,
                json={"token": "e30.e30.test", "iat": now, "exp": now + 300},
            )
        assert request.url.path.endswith("/internal/runs/root:cancel")
        return httpx.Response(
            202,
            json={"runId": "root", "workspaceId": public.WORKSPACE, "status": status},
        )

    original = httpx.AsyncClient

    def client(**kwargs: Any) -> httpx.AsyncClient:
        """Retain the production client's ownership/timeouts while replacing only its sockets."""
        return original(transport=httpx.MockTransport(respond), **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", client)
    if status == "cancelling":
        with pytest.raises(ValueError, match="terminal run"):
            asyncio.run(public.private_cancellation("root", TAG))
    else:
        result = asyncio.run(public.private_cancellation("root", TAG))
        assert result["privateCancellationVerified"] is True
    assert len(calls) == 3


def test_failed_public_job_reports_only_payload_free_rejection_locations(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Failed candidate state and ready-service logs are retained without payloads or success evidence."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    monkeypatch.setitem(
        public.run.__globals__,
        "rendered",
        lambda _: [{"kind": "Pod", "metadata": {"name": "custos-smoke-test"}}],
    )
    monkeypatch.setitem(
        public.run.__globals__, "client_job", lambda *args, **kwargs: {}
    )

    def wait(job: dict[str, Any]) -> None:
        """Fail at the same orchestration boundary as an unsuccessful initial public Job."""
        raise RuntimeError("public Job failed")

    diagnostic = (
        "PUBLIC_START_REJECTED run=00000000-0000-5000-8000-000000000000 "
        "cause=OutboundRpcStatusError origin=reject:123 status=503"
    )
    run_id = "00000000-0000-5000-8000-000000000000"
    terminal = {
        "sha": TAG,
        "runId": run_id,
        "status": "failed",
        "token": "private-candidate-payload",
    }
    causal = {
        "runId": run_id,
        "stepId": "await-cancellation",
        "operation": "register",
        "phase": "activity",
        "errorType": "OutboundRpcStatusError",
        "kind": "workflow.client.status",
        "httpStatus": 403,
        "frames": [{"file": "trigger.py", "function": "register", "line": 10}],
        "message": "private-message",
    }
    inspected: list[list[str]] = []

    def command(args: list[str]) -> str:
        """Expose ready-service and client logs with private data that must not leave the collector."""
        inspected.append(args)
        if "job/" + public.RESOURCE in args:
            return str(public.DIAGNOSTIC_PREFIX) + json.dumps(terminal)
        return (
            "unrelated-private-value\nWARNING "
            + diagnostic
            + '\n  File "/app/runner.py", line 42, in execute\n'
            + "TypeError: private-tail"
            + "\nWORKFLOW_RESUME_FAILURE "
            + json.dumps(causal)
        )

    def probe(service: str, phase: str, candidate: str, sha: str) -> dict[str, Any]:
        """Return the sanitized runtime diagnostic from the exact Workflow container."""
        assert (service, phase, candidate, sha) == (
            "workflow-service",
            "diagnose",
            run_id,
            TAG,
        )
        return {"sha": TAG, "runId": run_id, "runtimeStatus": "FAILED"}

    monkeypatch.setitem(public.run.__globals__, "wait_job", wait)
    monkeypatch.setitem(public.run.__globals__, "service_probe", probe)
    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    output = tmp_path / "evidence.json"
    with pytest.raises(RuntimeError, match="public Job failed"):
        public.run(output, tmp_path / "values.yaml")
    captured = capsys.readouterr().out
    report = json.loads(captured)
    assert report["publicStartRejections"] == [diagnostic]
    assert report["terminalRuns"][0]["status"] == "failed"
    assert report["terminalRuns"][0]["runtime"]["runtimeStatus"] == "FAILED"
    assert set(report["serviceLogs"]) == {
        "api-gateway",
        "api-gateway-daprd",
        "auth-service",
        "auth-service-daprd",
        "workflow-service",
        "daprd",
    }
    assert report["serviceLogs"]["workflow-service"]["frames"] == [
        {"file": "runner.py", "line": 42, "function": "execute"}
    ]
    assert len(inspected) == 8
    assert report["causalFailures"][0]["operation"] == "register"
    assert report["causalFailures"][0]["httpStatus"] == 403
    assert "private" not in captured
    assert (
        json.loads((tmp_path / "public-workflow-diagnostics.json").read_text())
        == report
    )
    assert not output.exists()


def test_terminal_candidate_logs_only_identity_and_status(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """An early terminal observation emits a correlation record, never the public response body."""
    monkeypatch.setenv("GITHUB_SHA", TAG)
    run_id = "00000000-0000-5000-8000-000000000000"
    responses = iter(
        [
            {"runId": run_id},
            {"status": "failed", "inputs": {"token": "private-input"}},
        ]
    )
    monkeypatch.setitem(
        public.start_waiting_run.__globals__, "request", lambda *args: next(responses)
    )
    with pytest.raises(RuntimeError, match="terminated before"):
        public.start_waiting_run()
    captured = capsys.readouterr().out
    assert (
        captured
        == public.CANDIDATE_PREFIX
        + json.dumps({"sha": TAG, "runId": run_id})
        + "\n"
        + public.DIAGNOSTIC_PREFIX
        + json.dumps({"sha": TAG, "runId": run_id, "status": "failed"})
        + "\n"
    )
    assert "private-input" not in captured


@pytest.mark.parametrize(
    "phase",
    [
        "runtime-wait",
        "runtime-start-recovery",
        "private-cancellation",
        "runtime-state",
        "public-readback",
        "snapshot-change",
    ],
)
def test_later_proof_failure_retains_nonterminal_candidate(
    phase: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    recovery_failure: dict[str, Any],
) -> None:
    """Every later proof failure retains candidate metadata, never terminal or success fabrication."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    run_id = "00000000-0000-5000-8000-000000000000"
    initial = {
        "sha": TAG,
        "runId": "completed",
        "cancellationRunId": run_id,
        "publicWorkflowCompleted": True,
        "publicReadbackVerified": True,
        "fullReceiverCertification": False,
    }
    error = (
        public.RecoveryProbeFailure(recovery_failure)
        if phase == "runtime-start-recovery"
        else ValueError("private-proof-detail")
    )
    monkeypatch.setitem(
        public.run.__globals__,
        "rendered",
        lambda _: [{"kind": "Pod", "metadata": {"name": "custos-smoke-test"}}],
    )
    monkeypatch.setitem(
        public.run.__globals__, "client_job", lambda *args, **kwargs: kwargs
    )

    def wait(job: dict[str, Any]) -> None:
        """Fail only the final readback Job when that phase is under test."""
        if phase == "public-readback" and job.get("run_id"):
            raise error

    def probe(
        service: str, probe_phase: str, candidate: str, sha: str
    ) -> dict[str, Any]:
        """Separate real proof failure from the collector's metadata-only runtime observation."""
        assert candidate == run_id
        if probe_phase == "diagnose":
            return {"sha": sha, "runId": candidate, "runtimeStatus": "RUNNING"}
        if probe_phase == ("cancel" if phase == "private-cancellation" else phase):
            raise error
        if probe_phase == "runtime-wait":
            return {"liveWaitVerified": True, "acceptedInputHash": "a" * 64}
        return {
            "privateCancellationVerified": True,
            "runtimeTerminationVerified": True,
            "lostStartAckRecoveryVerified": True,
            "activeConcurrentRetryVerified": True,
            "terminalConcurrentRetryVerified": True,
            "freshProductionProvidersVerified": True,
            "acceptedInputUnchanged": True,
            "acceptedInputHash": ("b" if phase == "snapshot-change" else "a") * 64,
        }

    monkeypatch.setitem(public.run.__globals__, "wait_job", wait)
    monkeypatch.setitem(public.run.__globals__, "service_probe", probe)
    monkeypatch.setitem(
        sys.modules,
        "runtime",
        SimpleNamespace(
            command=lambda args: (
                public.REPORT_PREFIX + json.dumps(initial)
                if "job/" + public.RESOURCE in args
                else ""
            )
        ),
    )
    output = tmp_path / "evidence.json"
    with pytest.raises(type(error)) as raised:
        public.run(output, tmp_path / "values.yaml")
    if phase == "snapshot-change":
        assert "changed the accepted wait snapshot" in str(raised.value)
    else:
        assert raised.value is error
    report = json.loads((tmp_path / "public-workflow-diagnostics.json").read_text())
    assert report["failedPhase"] == (
        "runtime-state" if phase == "snapshot-change" else phase
    )
    assert report["candidateRuns"] == [
        {
            "runId": run_id,
            "status": None,
            "runtime": {"sha": TAG, "runId": run_id, "runtimeStatus": "RUNNING"},
        }
    ]
    assert report["terminalRuns"] == []
    assert not output.exists()
    assert "private-proof-detail" not in json.dumps(report)
    if phase == "runtime-start-recovery":
        assert report["recoveryProbeFailure"] == recovery_failure
        assert report["recoverySidecarDiagnostics"]["status"] == "unavailable"
        assert report["recoverySidecarDiagnostics"]["reason"] == "missing-operation"
        assert all(
            marker not in json.dumps(report) for marker in public.FAILURE_MARKERS
        )


@pytest.mark.parametrize(
    "missing",
    [
        None,
        "lostStartAckRecoveryVerified",
        "activeConcurrentRetryVerified",
        "terminalConcurrentRetryVerified",
        "freshProductionProvidersVerified",
        "acceptedInputUnchanged",
    ],
)
def test_runtime_recovery_evidence_requires_all_actual_effects(
    missing: str | None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A successful Job cannot certify recovery with an incomplete runtime-effects report."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    run_id = "00000000-0000-5000-8000-000000000000"
    initial = {
        "sha": TAG,
        "runId": "completed-pure-workflow",
        "cancellationRunId": run_id,
        "publicWorkflowCompleted": True,
        "publicReadbackVerified": True,
        "fullReceiverCertification": False,
    }
    recovery = {
        "lostStartAckRecoveryVerified": True,
        "activeConcurrentRetryVerified": True,
        "terminalConcurrentRetryVerified": True,
        "freshProductionProvidersVerified": True,
        "acceptedInputUnchanged": True,
    }
    if missing is not None:
        recovery.pop(missing)
    monkeypatch.setitem(
        public.run.__globals__,
        "rendered",
        lambda _: [{"kind": "Pod", "metadata": {"name": "custos-smoke-test"}}],
    )
    monkeypatch.setitem(
        public.run.__globals__, "client_job", lambda *args, **kwargs: kwargs
    )
    monkeypatch.setitem(public.run.__globals__, "wait_job", lambda _: None)
    monkeypatch.setitem(
        public.run.__globals__,
        "collect_failure_diagnostics",
        lambda *args, **kwargs: None,
    )

    def probe(service: str, phase: str, candidate: str, sha: str) -> dict[str, Any]:
        """Expose independently selected effects, never replace incomplete recovery with readiness."""
        assert candidate == run_id and sha == TAG
        if phase == "runtime-start-recovery":
            return recovery
        return {
            "liveWaitVerified": True,
            "privateCancellationVerified": True,
            "runtimeTerminationVerified": True,
            "acceptedInputHash": "a" * 64,
        }

    def command(args: list[str]) -> str:
        """Return the matching public lifecycle or terminal readback, not a recovery assertion."""
        report = (
            {"sha": TAG, "runId": run_id, "publicCancellationReadback": True}
            if args[-1].endswith("-readback")
            else initial
        )
        return public.REPORT_PREFIX + json.dumps(report)

    monkeypatch.setitem(public.run.__globals__, "service_probe", probe)
    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    output = tmp_path / "evidence.json"
    if missing is not None:
        with pytest.raises(ValueError, match="recovery proof is incomplete"):
            public.run(output, tmp_path / "values.yaml")
        assert not output.exists()
    else:
        public.run(output, tmp_path / "values.yaml")
        report = json.loads(output.read_text())
        assert report["startRecovery"] == recovery
        assert report["fullReceiverCertification"] is False


@pytest.mark.parametrize("ttl_seconds", [300, 299])
def test_live_wait_snapshot_requires_registered_exact_ttl_and_preserves_pin(
    ttl_seconds: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only an exact live caller-bound mirror permits proof; output is a digest, not runtime input."""
    import hashlib
    from datetime import UTC, datetime, timedelta

    from custos_callctx.execution import ExecutionIdentity
    from custos_spl.interfaces.delivery import DeliveryStateProvider
    from custos_workflow.providers import MetadataStorePool
    from custos_workflow.runs import RunInput
    from custos_workflow.steps.resume.durable import DurableResumeMirrorRepository
    from custos_workflow.steps.resume.mirror import ResumeSubscriptionMirror

    monkeypatch.setenv("WF_METADATA_STORE", "postgresql://localhost/synthetic")
    now = datetime(2026, 11, 21, tzinfo=UTC)
    run_id = "00000000-0000-5000-8000-000000000000"
    identity = ExecutionIdentity(public.WORKSPACE, public.OPERATOR, "public-context-v1")
    accepted = RunInput(
        workspace_id=public.WORKSPACE,
        workflow_version_id=f"{public.WORKSPACE}/{public.WAITING_WORKFLOW}@1",
        compiled_graph_json="{}",
        inputs={},
        delivery_protocol=3,
        execution_identity=identity,
    )
    encoded = json.dumps(accepted.to_dict())
    provider = Mock(spec=DeliveryStateProvider)
    provider.get_workflow_start = AsyncMock(
        return_value=SimpleNamespace(input_json=encoded)
    )
    provider.delivery_now = AsyncMock(return_value=now)
    opened = AsyncMock(return_value=provider)
    closed = AsyncMock()
    monkeypatch.setattr(MetadataStorePool, "open", opened)
    monkeypatch.setattr(MetadataStorePool, "aclose", closed)
    mirror = ResumeSubscriptionMirror(
        mirror_id="synthetic-mirror",
        run_id=run_id,
        step_id="await-cancellation",
        event_key="never-sent",
        ts_subscription_id="registered",
        registered_at=now,
        expires_at=now + timedelta(seconds=ttl_seconds),
        workspace_id=public.WORKSPACE,
        delivery_protocol=2,
        execution_identity=identity,
    )
    monkeypatch.setattr(
        DurableResumeMirrorRepository,
        "list_open_for_step",
        AsyncMock(return_value=(mirror,)),
    )
    if ttl_seconds == 300:
        digest = asyncio.run(
            public.accepted_wait_snapshot(run_id, require_live_mirror=True)
        )
        assert digest == hashlib.sha256(encoded.encode()).hexdigest()
        assert identity.principal_id not in digest
    else:
        with pytest.raises(ValueError, match="bounded caller wait"):
            asyncio.run(public.accepted_wait_snapshot(run_id, require_live_mirror=True))
    opened.assert_awaited_once()
    closed.assert_awaited_once()
    if ttl_seconds == 300:
        with pytest.raises(RuntimeError, match="left its durable wait mirror"):
            asyncio.run(
                public.accepted_wait_snapshot(
                    run_id, require_live_mirror=False, require_no_mirror=True
                )
            )
        assert closed.await_count == 2


@pytest.mark.parametrize(
    "collector_error",
    [
        RuntimeError("private-collector"),
        subprocess.TimeoutExpired(
            ["private-command"], 30, output=b"private-output", stderr=b"private-stderr"
        ),
    ],
)
def test_collector_failure_does_not_replace_original_proof_error(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    collector_error: RuntimeError | subprocess.TimeoutExpired,
) -> None:
    """Explicit collector failure still propagates the original proof exception and never success."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace())
    monkeypatch.setitem(
        public.run.__globals__,
        "rendered",
        Mock(side_effect=ValueError("private-proof")),
    )
    monkeypatch.setitem(
        public.run.__globals__,
        "collect_failure_diagnostics",
        Mock(side_effect=collector_error),
    )
    with pytest.raises(ValueError) as raised:
        public.run(tmp_path / "evidence.json", tmp_path / "values.yaml")
    assert str(raised.value) == "private-proof"
    report = json.loads(capsys.readouterr().out)
    assert report["collectionErrors"] == [
        {"source": "collector", "errorType": type(collector_error).__name__}
    ]
    assert report["lifecycleProofFailed"] is True
    assert "private" not in json.dumps(report)
    assert not (tmp_path / "evidence.json").exists()


def test_controlled_probe_timeout_collects_evidence_and_preserves_original_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A timed-out controlled exec still collects its candidate before propagating the timeout."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    run_id = "00000000-0000-5000-8000-000000000000"
    initial = {
        "sha": TAG,
        "runId": "completed-pure-workflow",
        "cancellationRunId": run_id,
        "publicWorkflowCompleted": True,
        "publicReadbackVerified": True,
        "fullReceiverCertification": False,
    }
    monkeypatch.setitem(
        public.run.__globals__,
        "rendered",
        Mock(return_value=[{"kind": "Pod", "metadata": {"name": "custos-smoke-test"}}]),
    )
    monkeypatch.setitem(public.run.__globals__, "client_job", Mock(return_value={}))
    monkeypatch.setitem(public.run.__globals__, "wait_job", Mock())
    monkeypatch.setitem(
        sys.modules,
        "runtime",
        SimpleNamespace(
            command=Mock(return_value=public.REPORT_PREFIX + json.dumps(initial))
        ),
    )
    timeout = subprocess.TimeoutExpired(
        ["private-command"], 30, output=b"private-output"
    )
    probe = Mock(
        side_effect=[{"liveWaitVerified": True, "acceptedInputHash": "a" * 64}, timeout]
    )
    collector = Mock()
    monkeypatch.setitem(public.run.__globals__, "service_probe", probe)
    monkeypatch.setitem(
        public.run.__globals__, "collect_failure_diagnostics", collector
    )
    output = tmp_path / "controlled-failure-evidence.json"
    with pytest.raises(subprocess.TimeoutExpired) as raised:
        public.run(output, tmp_path / "values.yaml", controlled_failure=True)
    assert raised.value is timeout
    assert probe.call_args.args == ("workflow-service", "fail-wait", run_id, TAG)
    collector.assert_called_once_with(
        output,
        TAG,
        run_id=run_id,
        phase="controlled-wait-failure",
        job_name=public.RESOURCE + "-failure",
        filename="controlled-failure-diagnostics.json",
        probe_failure=None,
    )
    assert not output.exists()


@pytest.mark.parametrize("marker", public.FAILURE_MARKERS)
@pytest.mark.parametrize("field", ["file", "function", "stepId", "phase"])
def test_collector_rejects_schema_valid_markers_before_any_output(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    marker: str,
    field: str,
) -> None:
    """Even schema-valid private markers are replaced before artifact or log publication."""
    monkeypatch.setenv("NS", "custos-system")
    run_id = "00000000-0000-5000-8000-000000000000"
    frame = {"file": "durable.py", "function": "drive_durable_resume", "line": 502}
    record: dict[str, Any] = {
        "runId": run_id,
        "stepId": marker if field == "stepId" else "await-cancellation",
        "operation": "wait",
        "phase": "driver",
        "errorType": "ValueError",
        "frames": [frame],
    }
    if field in {"file", "function"}:
        frame[field] = marker + ".py" if field == "file" else marker

    def command(args: list[str]) -> str:
        """Expose the marker only in an owned Workflow-container structured failure."""
        if (
            "deployment/custos-workflow-service" in args
            and args[args.index("-c") + 1] == "workflow-service"
        ):
            return "WORKFLOW_RESUME_FAILURE " + json.dumps(record)
        return ""

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    monkeypatch.setitem(
        public.collect_failure_diagnostics.__globals__,
        "public_start_diagnostics",
        Mock(return_value=[]),
    )
    monkeypatch.setitem(
        public.collect_failure_diagnostics.__globals__,
        "service_probe",
        Mock(return_value={}),
    )
    writes: list[str] = []
    original_write = Path.write_text

    def write_text(
        path: Path,
        data: str,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
    ) -> int:
        """Reject private markers at every write, not only in the final artifact."""
        assert all(value not in data for value in public.FAILURE_MARKERS)
        writes.append(data)
        return original_write(
            path, data, encoding=encoding, errors=errors, newline=newline
        )

    monkeypatch.setattr(Path, "write_text", write_text)
    public.collect_failure_diagnostics(
        tmp_path / "evidence.json",
        TAG,
        run_id=run_id,
        phase=marker if field == "phase" else "controlled-wait-failure",
        filename="controlled-failure-diagnostics.json",
    )
    text = (tmp_path / "controlled-failure-diagnostics.json").read_text()
    assert not (tmp_path / "public-workflow-diagnostics.json").exists()
    logged = capsys.readouterr().out
    report = json.loads(text)
    assert report["collectionErrors"] == [
        {"source": "privacy", "errorType": "ValueError"}
    ]
    assert report["diagnosticOnly"] is True and report["lifecycleProofFailed"] is True
    assert writes == [text]
    assert all(
        value not in text and value not in logged for value in public.FAILURE_MARKERS
    )
    with pytest.raises(ValueError):
        public.verify_controlled_failure_diagnostics(report, run_id, TAG)


def test_collector_rejects_private_source_identity_without_echoing_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Invalid source identity cannot be reflected in the privacy-rejection report."""
    monkeypatch.setenv("NS", "custos-system")
    command = Mock()
    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    with pytest.raises(ValueError, match="exact tested commit"):
        public.collect_failure_diagnostics(
            tmp_path / "evidence.json", public.FAILURE_MARKERS[0]
        )
    assert not (tmp_path / "public-workflow-diagnostics.json").exists()
    assert capsys.readouterr().out == ""
    command.assert_not_called()


def test_cli_timeout_excludes_injected_command_and_private_streams(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The actual CLI exits nonzero without exposing an exec-shaped timeout's source or streams."""
    script = ROOT / "tests/helm/smoke/public_workflow.py"
    timeout = subprocess.TimeoutExpired(
        ["kubectl", "exec", "proof-pod", "--", "python", "-c", script.read_text()],
        150,
        output=public.FAILURE_MARKERS[0].encode(),
        stderr=public.FAILURE_MARKERS[1].encode(),
    )
    monkeypatch.setitem(
        sys.modules, "runtime", SimpleNamespace(command=Mock(side_effect=timeout))
    )
    for key, value in (
        ("NS", "custos-system"),
        ("GITHUB_SHA", TAG),
        ("CHART", "unused-chart"),
        ("VALUES", "unused-values"),
    ):
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            "run",
            "--controlled-failure",
            "--values",
            str(tmp_path / "values.yaml"),
            "--output",
            str(tmp_path / "evidence.json"),
        ],
    )
    with pytest.raises(SystemExit) as raised:
        runpy.run_path(str(script), run_name="__main__")
    assert raised.value.code == 1
    captured = capsys.readouterr()
    assert json.loads(captured.err) == {"source": "cli", "errorType": "TimeoutExpired"}
    text = (tmp_path / "controlled-failure-diagnostics.json").read_text()
    assert not (tmp_path / "public-workflow-diagnostics.json").exists()
    assert all(
        marker not in captured.out + captured.err + text
        for marker in public.FAILURE_MARKERS
    )
    assert "Traceback" not in captured.err
    assert not (tmp_path / "evidence.json").exists()


@pytest.mark.parametrize(
    "source", ["public-start", "client-job", "api-gateway", "runtime-state"]
)
def test_diagnostic_command_timeout_retains_only_safe_error_metadata(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    source: str,
) -> None:
    """A collector timeout retains its source/type while omitting command, stdout and stderr."""
    monkeypatch.setenv("NS", "custos-system")
    timeout = subprocess.TimeoutExpired(
        ["private-command"], 30, output=b"private-output", stderr=b"private-stderr"
    )
    monkeypatch.setitem(
        public.collect_failure_diagnostics.__globals__,
        "public_start_diagnostics",
        Mock(side_effect=timeout)
        if source == "public-start"
        else Mock(return_value=[]),
    )
    monkeypatch.setitem(
        public.collect_failure_diagnostics.__globals__,
        "service_probe",
        Mock(side_effect=timeout)
        if source == "runtime-state"
        else Mock(return_value={}),
    )
    commands = (
        [timeout, "", "", "", "", "", ""]
        if source == "client-job"
        else ["", timeout, "", "", "", "", ""]
        if source == "api-gateway"
        else [""] * 7
    )
    monkeypatch.setitem(
        sys.modules, "runtime", SimpleNamespace(command=Mock(side_effect=commands))
    )
    public.collect_failure_diagnostics(
        tmp_path / "evidence.json", TAG, run_id="00000000-0000-5000-8000-000000000000"
    )
    text = (tmp_path / "public-workflow-diagnostics.json").read_text()
    report = json.loads(text)
    assert report["collectionErrors"] == [
        {"source": source, "errorType": "TimeoutExpired"}
    ]
    assert report["lifecycleProofFailed"] is True
    assert "private" not in text
    assert "private" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "error_type,expected_type",
    [("TypeError", "TypeError"), ("syntheticStructuredError", "unrecognized")],
)
def test_runtime_diagnostic_excludes_payloads_and_failure_messages(
    monkeypatch: pytest.MonkeyPatch,
    error_type: str,
    expected_type: str,
) -> None:
    """Fetch only metadata and keep stack locations/type, excluding exception values and raw paths."""
    from dapr.ext import workflow

    client = Mock(spec=workflow.DaprWorkflowClient)
    client.get_workflow_state.return_value = SimpleNamespace(
        runtime_status=SimpleNamespace(name="FAILED"),
        failure_details=SimpleNamespace(
            error_type=error_type,
            message="credential=syntheticCredentialError",
            stack_trace=(
                '  File "/private/worker.py", line 123, in run\n'
                "TypeError: payload=syntheticPayloadException"
            ),
        ),
        serialized_input="private-input",
        serialized_output="private-output",
    )
    monkeypatch.setattr(workflow, "DaprWorkflowClient", lambda: client)
    result = asyncio.run(public.runtime_diagnostics("root", TAG))
    client.get_workflow_state.assert_called_once_with("root", fetch_payloads=False)
    client.close.assert_called_once_with()
    assert result["runtimeStatus"] == "FAILED"
    assert result["failureType"] == expected_type
    assert result["historyCapability"] == "available-not-queried"
    client.get_workflow_history.assert_not_called()
    assert result["failureLocations"]["frames"] == [
        {"file": "worker.py", "line": 123, "function": "run"}
    ]
    assert "exceptionTypes" not in result["failureLocations"]
    assert "syntheticCredentialError" not in json.dumps(result)
    assert "syntheticPayloadException" not in json.dumps(result)
    assert "syntheticStructuredError" not in json.dumps(result)
    assert "private" not in json.dumps(result)


def test_service_log_diagnostics_excludes_error_suffixed_private_values(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Ready-pod collection never derives exception names from credential or payload text."""
    monkeypatch.setenv("NS", "custos-system")
    logs = (
        "credential=syntheticCredentialError payload=syntheticPayloadException\n"
        '  File "/app/worker.py", line 12, in execute\n'
        "PUBLIC_START_REJECTED run=00000000-0000-5000-8000-000000000000 "
        "cause=syntheticCredentialError origin=execute:12 status=503\n"
    )
    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=lambda _: logs))
    output = tmp_path / "evidence.json"
    public.collect_failure_diagnostics(output, TAG)
    report = json.loads((tmp_path / "public-workflow-diagnostics.json").read_text())
    assert report["collectionErrors"] == []
    assert report["publicStartRejections"] == []
    assert report["serviceLogs"]["workflow-service"]["frames"] == [
        {"file": "worker.py", "line": 12, "function": "execute"}
    ]
    assert "exceptionTypes" not in json.dumps(report)
    assert "syntheticCredentialError" not in json.dumps(report)
    assert "syntheticPayloadException" not in json.dumps(report)
    assert not output.exists()


def test_first_public_503_retains_request_correlated_gateway_cause(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A503 before acceptance is correlated without a run ID and preserves the original failure."""
    import urllib.error
    import urllib.request

    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("CUSTOS_TEST_TOKEN", "syntheticTokenError")
    outbound: list[Any] = []

    def reject(request: urllib.request.Request, *, timeout: int) -> Any:
        """Expose a real HTTP error at the public transport seam, not a synthesized run result."""
        outbound.append(request)
        raise urllib.error.HTTPError(
            request.full_url,
            503,
            "privateRemoteException",
            Message(),
            io.BytesIO(
                b'{"code":"downstream-unavailable","detail":"syntheticPayloadException"}'
            ),
        )

    monkeypatch.setattr(urllib.request, "urlopen", reject)
    with pytest.raises(RuntimeError, match="public POST: HTTP 503"):
        public.request("POST", "/v1/workspaces/workspace-default/runs", {"inputs": {}})
    client_logs = capsys.readouterr().out
    request_rows = [
        json.loads(line.removeprefix(public.REQUEST_PREFIX))
        for line in client_logs.splitlines()
    ]
    correlation = request_rows[0]["correlationId"]
    assert outbound[0].get_header("X-correlation-id") == correlation
    assert request_rows[-1]["httpStatus"] == 503
    causal = {
        "correlationId": correlation,
        "phase": "dapr-route",
        "kind": "status",
        "httpStatus": 500,
        "message": "syntheticCredentialError",
    }
    inspected = []

    def command(args: list[str]) -> str:
        """Return correlated Ready-Gateway records and unrelated ready-service errors."""
        inspected.append(args)
        if "job/" + public.RESOURCE in args:
            return client_logs
        if (
            "deployment/custos-api-gateway" in args
            and args[args.index("-c") + 1] == "api-gateway"
        ):
            return "WARNING GATEWAY_DEPENDENCY_FAILURE " + json.dumps(causal)
        return "unrelated syntheticCredentialError"

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    output = tmp_path / "evidence.json"
    public.collect_failure_diagnostics(output, TAG)
    report = json.loads((tmp_path / "public-workflow-diagnostics.json").read_text())
    assert report["collectionErrors"] == []
    assert report["candidateRuns"] == []
    assert report["publicRequests"] == [
        {"correlationId": correlation, "method": "POST", "httpStatus": 503}
    ]
    assert len(report["dependencyFailures"]) == 1
    assert report["dependencyFailures"][0]["source"] == "api-gateway"
    assert report["dependencyFailures"][0]["phase"] == "dapr-route"
    assert report["dependencyFailures"][0]["httpStatus"] == 500
    assert any("deployment/custos-auth-service" in args for args in inspected)
    assert "synthetic" not in json.dumps(report)
    assert "synthetic" not in client_logs
    assert not output.exists()


@pytest.mark.parametrize(
    "override",
    [
        {"responseEnvelope": "syntheticCredentialError"},
        {"responseEnvelope": []},
        {"upstreamErrorCode": "syntheticPayloadException"},
        {"upstreamErrorCode": []},
        {"upstreamErrorCode": "workflow.workflow_runtime_unavailable"},
        {"phase": "auth-verify"},
        {"kind": "transport"},
        {"httpStatus": None},
        {"httpStatus": 200},
    ],
)
def test_dependency_collector_rejects_unclosed_envelope_evidence(
    override: dict[str, Any],
) -> None:
    """Reject private, malformed or mismatched envelope fields instead of retaining them."""
    correlation = "00000000-0000-5000-8000-000000000000"
    record = {
        "correlationId": correlation,
        "phase": "dapr-route",
        "kind": "status",
        "httpStatus": 503,
        "responseEnvelope": "dapr-error-envelope",
        "upstreamErrorCode": "ERR_DIRECT_INVOKE",
        **override,
    }
    with pytest.raises(ValueError, match="invalid envelope evidence"):
        public.dependency_failure_records(
            "GATEWAY_DEPENDENCY_FAILURE " + json.dumps(record),
            {correlation},
            "api-gateway",
        )


@pytest.mark.parametrize(
    "kind,error_type,envelope",
    [
        ("status", "ConnectError", "dapr-error-envelope"),
        ("status", "unrecognized", None),
        ("decode", "ReadTimeout", None),
        (None, "ConnectError", None),
    ],
)
def test_dependency_collector_rejects_route_transport_type_without_transport(
    kind: str | None, error_type: str, envelope: str | None
) -> None:
    """Reject Gateway route exception types on status and legacy nontransport rows."""
    correlation = "00000000-0000-5000-8000-000000000000"
    record = {
        "correlationId": correlation,
        "phase": "dapr-route",
        "kind": kind,
        "errorType": error_type,
        "httpStatus": 503,
        "responseEnvelope": envelope,
        "upstreamErrorCode": "ERR_DIRECT_INVOKE" if envelope else None,
    }
    with pytest.raises(ValueError, match="invalid taxonomy"):
        public.dependency_failure_records(
            "GATEWAY_DEPENDENCY_FAILURE " + json.dumps(record),
            {correlation},
            "api-gateway",
        )


@pytest.mark.parametrize(
    "source,phase,kind,error_type",
    [
        ("api-gateway", "dapr-route", "transport", "ConnectError"),
        ("api-gateway", "dapr-route", "status", None),
        ("api-gateway", "auth-client", "status", "HTTPStatusError"),
        ("workflow-service", "durable-start", None, "OSError"),
    ],
)
def test_dependency_collector_preserves_scoped_error_type_pairings(
    source: str, phase: str, kind: str | None, error_type: str | None
) -> None:
    """Preserve valid route evidence and exception semantics at other boundaries."""
    correlation = "00000000-0000-5000-8000-000000000000"
    record = {
        "correlationId": correlation,
        "phase": phase,
        "kind": kind,
        "errorType": error_type,
        "httpStatus": 503 if kind == "status" else None,
    }
    prefix = (
        "GATEWAY_DEPENDENCY_FAILURE "
        if source == "api-gateway"
        else "WORKFLOW_PUBLIC_START_FAILURE "
    )
    captured = public.dependency_failure_records(
        prefix + json.dumps(record), {correlation}, source
    )
    assert len(captured) == 1
    assert captured[0]["kind"] == kind
    assert captured[0]["errorType"] == error_type


def test_dependency_records_reject_invalid_fields_and_ignore_other_requests() -> None:
    """Only the selected request's closed taxonomy and source fields can reach the artifact."""
    correlation = "00000000-0000-5000-8000-000000000000"
    valid = {
        "correlationId": correlation,
        "phase": "auth-verify",
        "kind": "transport",
        "httpStatus": None,
        "token": "syntheticCredentialError",
    }
    unrelated = {**valid, "correlationId": "unrelated"}
    prefix = "GATEWAY_DEPENDENCY_FAILURE "
    captured = public.dependency_failure_records(
        prefix + json.dumps(unrelated) + "\n" + prefix + json.dumps(valid),
        {correlation},
        "api-gateway",
    )
    assert len(captured) == 1
    assert captured[0]["kind"] == "transport"
    assert "synthetic" not in json.dumps(captured)
    workflow = public.dependency_failure_records(
        "WORKFLOW_PUBLIC_START_FAILURE "
        + json.dumps(
            {
                "correlationId": correlation,
                "phase": "durable-start",
                "errorType": "OSError",
                "runId": correlation,
                "frames": [
                    {
                        "file": "runtime.py",
                        "function": "schedule",
                        "line": 10,
                        "token": "private",
                    }
                ],
            }
        ),
        {correlation},
        "workflow-service",
    )
    assert workflow[0]["attemptedRunId"] == correlation
    assert "private" not in json.dumps(workflow)
    for field, value in (("kind", "syntheticCredentialError"), ("httpStatus", True)):
        with pytest.raises(ValueError, match="invalid taxonomy"):
            public.dependency_failure_records(
                prefix + json.dumps({**valid, field: value}),
                {correlation},
                "api-gateway",
            )


def test_prehandler_jwks_failure_is_retained_from_ready_service_without_a_run(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Collect a real producer's pre-handler cause without a run, ignoring private extra fields."""
    import httpx
    from custos_workflow._public_diagnostics import log_public_start_failure

    monkeypatch.setenv("NS", "custos-system")
    correlation = "00000000-0000-5000-8000-000000000000"
    url = "http://private/?credential=syntheticCredentialError"
    with pytest.raises(httpx.HTTPStatusError) as raised:
        httpx.Response(
            500,
            request=httpx.Request("GET", url),
            text="syntheticPayloadException",
        ).raise_for_status()
    log_public_start_failure(
        None,
        correlation,
        "jwks",
        raised.value,
        reason="jwks_unavailable",
        response_status=503,
    )
    assert "private" not in caplog.text and "synthetic" not in caplog.text
    record = json.loads(
        caplog.records[-1].getMessage().split("WORKFLOW_PUBLIC_START_FAILURE ", 1)[1]
    )
    record.update(
        message="syntheticPayloadException",
        url=url,
        kid="syntheticCredentialError",
    )

    def command(args: list[str]) -> str:
        """Supply Ready-Workflow and client logs without accepting any private extra fields."""
        if "job/" + public.RESOURCE in args:
            prefix = public.REQUEST_PREFIX
            assert isinstance(prefix, str)
            return prefix + json.dumps(
                {
                    "sha": TAG,
                    "correlationId": correlation,
                    "method": "POST",
                    "httpStatus": 503,
                }
            )
        if "deployment/custos-workflow-service" in args and "workflow-service" in args:
            return "\n".join(
                "WARNING WORKFLOW_PUBLIC_START_FAILURE " + json.dumps(row)
                for row in ({**record, "correlationId": "unrelated"}, record)
            )
        return ""

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    public.collect_failure_diagnostics(tmp_path / "evidence.json", TAG)
    report = json.loads((tmp_path / "public-workflow-diagnostics.json").read_text())
    assert report["collectionErrors"] == [] and report["candidateRuns"] == []
    assert len(report["dependencyFailures"]) == 1
    retained = report["dependencyFailures"][0]
    assert (
        retained["source"] == "workflow-service" and retained["attemptedRunId"] is None
    )
    assert retained["correlationId"] == correlation
    assert retained["reason"] == "jwks_unavailable"
    assert retained["responseStatus"] == 503 and retained["httpStatus"] == 500
    assert retained["frames"] == record["frames"]
    assert "synthetic" not in json.dumps(report) and "private" not in json.dumps(report)
    assert not (tmp_path / "evidence.json").exists()


@pytest.mark.parametrize(
    "field,value",
    [
        ("reason", "syntheticCredentialError"),
        ("reason", None),
        ("responseStatus", True),
        ("responseStatus", 200),
        ("runId", "00000000-0000-5000-8000-000000000000"),
    ],
)
def test_auth_diagnostics_reject_malformed_reason_status_or_premature_run(
    field: str, value: Any
) -> None:
    """Fail collection explicitly instead of retaining an invalid pre-handler causal record."""
    correlation = "00000000-0000-5000-8000-000000000000"
    record = {
        "correlationId": correlation,
        "phase": "jwks",
        "reason": "jwks_unavailable",
        "responseStatus": 503,
        "errorType": "HTTPStatusError",
        "httpStatus": 500,
        field: value,
    }
    with pytest.raises(ValueError, match="invalid"):
        public.dependency_failure_records(
            "WORKFLOW_PUBLIC_START_FAILURE " + json.dumps(record),
            {correlation},
            "workflow-service",
        )


def test_resume_causal_records_are_correlated_and_allowlisted() -> None:
    """Retain only the candidate's typed status/source record, not extra remote/private fields."""
    run_id = "00000000-0000-5000-8000-000000000000"
    record = {
        "runId": run_id,
        "stepId": "await-cancellation",
        "operation": "register",
        "phase": "activity",
        "attempt": None,
        "errorType": "OutboundRpcStatusError",
        "kind": "workflow.client.status",
        "httpStatus": 403,
        "grpcStatus": None,
        "frames": [
            {
                "file": "trigger.py",
                "function": "register",
                "line": 10,
                "token": "private-frame",
            }
        ],
        "message": "private-error",
        "code": "private-code",
    }
    unrelated = {**record, "runId": "unrelated"}
    logs = "\n".join(
        "WARNING WORKFLOW_RESUME_FAILURE " + json.dumps(row)
        for row in (unrelated, record)
    )
    captured = public.resume_failure_records(logs, {run_id})
    assert len(captured) == 1
    assert captured[0]["operation"] == "register"
    assert captured[0]["httpStatus"] == 403
    assert captured[0]["frames"] == [
        {"file": "trigger.py", "function": "register", "line": 10}
    ]
    assert "private" not in json.dumps(captured)
    record["httpStatus"] = "private-status"
    with pytest.raises(ValueError, match="invalid fields"):
        public.resume_failure_records(
            "WORKFLOW_RESUME_FAILURE " + json.dumps(record), {run_id}
        )


def test_private_proof_executes_only_in_an_actual_ready_tested_container(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Wrong images fail before exec; the valid program is Python source, not a quoted JSON input."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    image = "localhost:5001/custos/trigger-service:" + TAG
    pod: dict[str, Any] = {
        "metadata": {"name": "actual-trigger"},
        "spec": {"containers": [{"name": "trigger-service", "image": "unreviewed"}]},
        "status": {"containerStatuses": [{"name": "trigger-service", "ready": True}]},
    }
    executed: list[list[str]] = []

    def command(args: list[str], payload: object = None, *, timeout: int = 360) -> str:
        """Serve deployment/pod discovery and inspect the bounded exact-container exec."""
        if "deployment/custos-trigger-service" in args:
            return json.dumps(
                {"spec": {"selector": {"matchLabels": {"app": "trigger"}}}}
            )
        if "pods" in args:
            return json.dumps({"items": [pod]})
        assert payload is None and timeout == 150
        assert args[3:7] == ["exec", "actual-trigger", "-c", "trigger-service"]
        compile(args[args.index("--") + 3], "<actual-container-proof>", "exec")
        executed.append(args)
        return f"{public.REPORT_PREFIX}{json.dumps({'sha': TAG, 'runId': 'root'})}"

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    with pytest.raises(RuntimeError, match="no ready actual"):
        public.service_probe("trigger-service", "cancel", "root", TAG)
    assert not executed
    pod["spec"]["containers"][0]["image"] = image
    assert (
        public.service_probe("trigger-service", "cancel", "root", TAG)["runId"]
        == "root"
    )
    assert len(executed) == 1


@pytest.mark.parametrize("failure", ["known", "unknown-type", "missing-grpc"])
def test_recovery_cli_failure_stays_nonzero_without_private_traceback(
    failure: str,
) -> None:
    """A failing child retains native metadata even when the exception hook cannot import gRPC."""
    program = f"""
import runpy, sys
namespace = runpy.run_path({str(ROOT / "tests/helm/smoke/public_workflow.py")!r})
async def fail_probe(*args):
    private_local = "synthetic-credential-Error"
    if {failure == "missing-grpc"!r}:
        sys.modules["grpc"] = None
        import grpc
    try:
        raise OSError(private_local)
    except OSError as cause:
        kind = type("synthetic-payload-Exception", (ValueError,), {{}}) if {failure == "unknown-type"!r} else ValueError
        raise kind("synthetic-payload-Exception") from cause
main = namespace["main"]
main.__globals__["runtime_start_recovery"] = fail_probe
sys.argv = ["probe", "runtime-start-recovery", "--run-id", "root", "--sha", {TAG!r}]
main()
"""
    result = subprocess.run(
        [sys.executable, "-c", program],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert result.returncode == 1
    records = [
        json.loads(line.removeprefix(public.PROBE_FAILURE_PREFIX))
        for line in result.stdout.splitlines()
        if line.startswith(public.PROBE_FAILURE_PREFIX)
    ]
    assert len(records) == 1
    record = public.validate_recovery_probe_failure(records[0], TAG, "root")
    assert [row["errorType"] for row in record["exceptions"]] == (
        ["ModuleNotFoundError"]
        if failure == "missing-grpc"
        else ["unrecognized" if failure == "unknown-type" else "ValueError", "OSError"]
    )
    assert all(row["grpcStatus"] is None for row in record["exceptions"])
    assert 0 < max(len(row["frames"]) for row in record["exceptions"]) <= 5
    assert "Traceback" not in result.stderr
    assert "Error in sys.excepthook" not in result.stderr
    assert all(
        marker not in result.stdout + result.stderr for marker in public.FAILURE_MARKERS
    )


@pytest.mark.parametrize(
    "mode", ["valid", "missing", "stale", "malformed", "zero-exit"]
)
def test_recovery_exec_failure_cannot_promote_output_to_success(
    mode: str,
    recovery_failure: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retain only correlated closed-schema metadata; failed or invalid exec output always raises."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    run_id = recovery_failure["runId"]
    record = {
        **recovery_failure,
        "message": "synthetic-payload-Exception",
        "stdout": "synthetic-credential-Error",
    }
    if mode == "stale":
        record["sha"] = "b" * 40
    output = (
        ""
        if mode == "missing"
        else public.PROBE_FAILURE_PREFIX
        + ("not-json" if mode == "malformed" else json.dumps(record))
    )
    pod = {
        "metadata": {"name": "actual-workflow"},
        "spec": {
            "containers": [
                {
                    "name": "workflow-service",
                    "image": "localhost:5001/custos/workflow-service:" + TAG,
                }
            ]
        },
        "status": {"containerStatuses": [{"name": "workflow-service", "ready": True}]},
    }

    def command(args: list[str]) -> str:
        """Resolve the actual-image pod while requiring the recovery exec's separate checked boundary."""
        assert "exec" not in args
        return json.dumps(
            {"items": [pod]}
            if "pods" in args
            else {"spec": {"selector": {"matchLabels": {"app": "workflow"}}}}
        )

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda args, **kwargs: subprocess.CompletedProcess(
            args,
            0 if mode == "zero-exit" else 1,
            output,
            "synthetic-credential-Error",
        ),
    )
    with pytest.raises(public.RecoveryProbeFailure) as raised:
        public.service_probe("workflow-service", "runtime-start-recovery", run_id, TAG)
    diagnostic = raised.value.diagnostic
    assert diagnostic["category"] == (
        "exec-exit"
        if mode == "missing"
        else "invalid-record"
        if mode in {"stale", "malformed"}
        else "probe-exception"
    )
    assert diagnostic["commandExitCode"] == (0 if mode == "zero-exit" else 1)
    assert diagnostic["sha"] == TAG and diagnostic["runId"] == run_id
    assert all(
        marker not in str(raised.value) + json.dumps(diagnostic)
        for marker in public.FAILURE_MARKERS
    )


def test_recovery_exception_chain_has_a_measured_bound() -> None:
    """Pathological cause chains cannot grow the uploaded diagnostic beyond five typed records."""
    error: BaseException = RuntimeError("private")
    for _ in range(8):
        wrapper = ValueError("private")
        wrapper.__cause__ = error
        error = wrapper
    record = public.recovery_probe_failure(error, TAG, "root")
    assert len(record["exceptions"]) == 5
    assert record["chainTruncated"] is True
    assert "private" not in json.dumps(record)


@pytest.fixture
def failing_start_rpc(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """Attest an isolated capable scope, then reject actual starts without creating work."""
    from dapr.ext.workflow._durabletask.internal import protos as workflow_pb2
    from dapr.proto.runtime.v1.metadata_pb2 import (
        GetMetadataRequest,
        GetMetadataResponse,
    )

    calls: list[str] = []

    def reject(request: Any, context: grpc.ServicerContext) -> None:
        """Return a native status with synthetic private details and metadata that must be omitted."""
        calls.append(request.instanceId)
        context.set_trailing_metadata((("private-token", public.FAILURE_MARKERS[0]),))
        context.abort(grpc.StatusCode.ALREADY_EXISTS, public.FAILURE_MARKERS[1])

    def metadata(_request: Any, _context: grpc.ServicerContext) -> Any:
        """Allow the new capability gate to reach the deliberately failing real RPC."""
        return GetMetadataResponse(id="diagnostic-test-scope", runtime_version="1.19.3")

    with ThreadPoolExecutor(max_workers=2) as executor:
        server = grpc.server(executor)
        server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "TaskHubSidecarService",
                    {
                        "StartInstance": grpc.unary_unary_rpc_method_handler(
                            reject,
                            request_deserializer=workflow_pb2.CreateInstanceRequest.FromString,
                            response_serializer=workflow_pb2.CreateInstanceResponse.SerializeToString,
                        ),
                    },
                ),
                grpc.method_handlers_generic_handler(
                    "dapr.proto.runtime.v1.Dapr",
                    {
                        "GetMetadata": grpc.unary_unary_rpc_method_handler(
                            metadata,
                            request_deserializer=GetMetadataRequest.FromString,
                            response_serializer=GetMetadataResponse.SerializeToString,
                        ),
                    },
                ),
            )
        )
        port = server.add_insecure_port("127.0.0.1:0")
        assert port
        monkeypatch.setenv("DAPR_GRPC_ENDPOINT", f"127.0.0.1:{port}?tls=false")
        monkeypatch.setenv("DAPR_API_TOKEN", public.FAILURE_MARKERS[0])
        monkeypatch.setenv("DAPR_API_TIMEOUT_SECONDS", "5")
        monkeypatch.setenv("WF_ACCEPTED_START_SCOPE", "diagnostic-test-scope")
        monkeypatch.setenv("WF_ACCEPTED_START_HISTORY_RETAINED", "true")
        monkeypatch.setenv("WF_ACCEPTED_START_WRITERS_CONTROLLED", "true")
        server.start()
        try:
            yield calls
        finally:
            server.stop(0).wait(timeout=5)


@pytest.mark.parametrize(
    ("operation", "role"), [("active-retry", "waiting"), ("terminal-retry", "recovery")]
)
def test_native_rpc_failure_survives_cli_exec_and_artifact_pipeline(
    operation: str,
    role: str,
    failing_start_rpc: list[str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Actual SDK/gRPC failure keeps status, operation and application origin through artifact upload input."""
    run_id = "00000000-0000-5000-8000-000000000000"
    program = f"""
import asyncio, json, runpy, sys
from custos_workflow.runs.ids import derive_run_id
from custos_workflow.runtime.dapr import WorkflowClient
from custos_workflow.runtime._common import ScheduleWorkflowRequest
namespace = runpy.run_path({str(ROOT / "tests/helm/smoke/public_workflow.py")!r})
async def fail_probe(run_id, sha):
    target = run_id if {role!r} == "waiting" else str(derive_run_id(namespace["WORKSPACE"], "public-recovery-proof-" + sha))
    client = WorkflowClient()
    try:
        await namespace["recovery_call"]({operation!r}, {role!r}, target,
            client.schedule_new_workflow(ScheduleWorkflowRequest(
                workflow="workflow", instance_id=target,
                input={{"private": {public.FAILURE_MARKERS[0]!r}}},
                preserve_existing=True,
                execution_id="00000000-0000-4000-8000-000000000000")))
    finally:
        await client.aclose()
main = namespace["main"]
main.__globals__["runtime_start_recovery"] = fail_probe
sys.argv = ["probe", "runtime-start-recovery", "--run-id", {run_id!r}, "--sha", {TAG!r}]
main()
"""
    child = subprocess.run(
        [sys.executable, "-c", program],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert child.returncode == 1
    records = [
        json.loads(line.removeprefix(public.PROBE_FAILURE_PREFIX))
        for line in child.stdout.splitlines()
        if line.startswith(public.PROBE_FAILURE_PREFIX)
    ]
    assert len(records) == 1
    native = records[0]
    rpc = next(row for row in native["exceptions"] if row["grpcStatus"] is not None)
    assert rpc["grpcStatus"] == "ALREADY_EXISTS"
    assert rpc["errorType"] == "_InactiveRpcError"
    assert rpc["framesTruncated"] is True
    assert any(
        frame["file"] == "dapr.py" and frame["function"] == "_call"
        for frame in rpc["frames"]
    )
    assert any(frame["file"] == "public_workflow.py" for frame in rpc["frames"])
    assert len(rpc["frames"]) <= 5
    context = native["operation"]
    assert context["name"] == operation and context["instanceRole"] == role
    assert failing_start_rpc == [context["instanceId"]]
    assert (context["instanceId"] == run_id) == (role == "waiting")
    assert not any(
        marker in child.stdout + child.stderr for marker in public.FAILURE_MARKERS
    )
    pod_name = "custos-workflow-service-abc-def"
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    pod = {
        "metadata": {"name": pod_name},
        "spec": {
            "containers": [
                {
                    "name": "workflow-service",
                    "image": f"localhost:5001/custos/workflow-service:{TAG}",
                }
            ]
        },
        "status": {"containerStatuses": [{"name": "workflow-service", "ready": True}]},
    }
    prefix: str = public.REPORT_PREFIX

    def command(args: list[str], *, errors: str = "strict") -> str:
        """Select the tested pod and supply correlated sidecar evidence without a real cluster."""
        if "get" in args:
            return json.dumps(
                {"items": [pod]}
                if "pods" in args
                else {"spec": {"selector": {"matchLabels": {"app": "workflow"}}}}
            )
        if "logs" in args and pod_name in args:
            assert errors == "replace"
            assert not any(arg.startswith("--tail") for arg in args)
            assert "--limit-bytes=65536" in args
            assert "--since-time=" + context["startedAt"] in args
            return (
                f"{context['failedAt'].replace('+00:00', 'Z')}"
                f' msg="instance {context["instanceId"]} rpc error: code = AlreadyExists desc = {public.FAILURE_MARKERS[0]}"'
            )
        if "exec" in args:
            return prefix + json.dumps(
                {"sha": TAG, "runId": run_id, "runtimeStatus": "RUNNING"}
            )
        return ""

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    with monkeypatch.context() as exec_patch:
        exec_patch.setattr(subprocess, "run", lambda *args, **kwargs: child)
        with pytest.raises(public.RecoveryProbeFailure) as raised:
            public.service_probe(
                "workflow-service", "runtime-start-recovery", run_id, TAG
            )
    public.collect_failure_diagnostics(
        tmp_path / "evidence.json",
        TAG,
        run_id=run_id,
        phase="runtime-start-recovery",
        probe_failure=raised.value.diagnostic,
    )
    report = json.loads((tmp_path / "public-workflow-diagnostics.json").read_text())
    assert report["recoveryProbeFailure"]["operation"] == context
    assert report["recoveryProbeFailure"]["exceptions"] == native["exceptions"]
    assert report["recoveryProbeFailure"]["commandExitCode"] == 1
    assert report["recoveryProbeFailure"]["podName"] == pod_name
    server = report["recoverySidecarDiagnostics"]
    assert server["status"] == "captured"
    assert server["records"] == [
        {"timestamp": context["failedAt"], "grpcStatus": "ALREADY_EXISTS"}
    ]
    assert server["operation"] == context and server["sha"] == TAG
    assert report["diagnosticOnly"] is True and report["lifecycleProofFailed"] is True
    assert not (tmp_path / "evidence.json").exists()
    assert not any(
        marker in json.dumps(report) + capsys.readouterr().out
        for marker in public.FAILURE_MARKERS
    )


@pytest.mark.parametrize(
    "mode",
    ["wrong-instance", "old", "bad-time", "unknown-status", "no-status", "bounded"],
)
def test_recovery_sidecar_rejects_uncorrelated_or_private_text(mode: str) -> None:
    """A nearby status or arbitrary message is not attributable; matched output stays within five enums."""
    run_id = "00000000-0000-5000-8000-000000000000"
    context = {
        "name": "initial-state-read",
        "instanceRole": "waiting",
        "instanceId": run_id,
        "startedAt": "2026-12-03T03:00:00.000000+00:00",
        "failedAt": "2026-12-03T03:00:01.000000+00:00",
    }
    timestamp = "2026-12-03T03:00:00.500000Z"
    target = run_id
    code = "Unavailable"
    if mode == "wrong-instance":
        target = "10000000-0000-5000-8000-000000000000"
    elif mode == "old":
        timestamp = "2026-12-03T02:59:59Z"
    elif mode == "bad-time":
        timestamp = "2026-13-03T03:00:00Z"
    elif mode == "unknown-status":
        code = public.FAILURE_MARKERS[1]
    logs = (
        f"{timestamp} instance={target} rpc error: code = {code} desc = {public.FAILURE_MARKERS[0]}\n"
    ) * 9
    if mode == "no-status":
        logs = f"{timestamp} instance={target} processing workflow\n"
    result = public.recovery_sidecar_records(logs, context)
    assert result["status"] == ("captured" if mode == "bounded" else "uncorrelated")
    assert len(result["records"]) == (5 if mode == "bounded" else 0)
    if mode in {"no-status", "unknown-status"}:
        assert result["reason"] == "no-status-match"
    assert not any(marker in json.dumps(result) for marker in public.FAILURE_MARKERS)


@pytest.mark.parametrize("limit", ["lines", "bytes"])
def test_recovery_sidecar_preserves_earliest_bounded_window(limit: str) -> None:
    """Later log volume must neither displace the initial failure nor extend the local scan bounds."""
    run_id = "00000000-0000-5000-8000-000000000000"
    context = {
        "name": "initial-state-read",
        "instanceRole": "waiting",
        "instanceId": run_id,
        "startedAt": "2026-12-03T03:00:00.000000+00:00",
        "failedAt": "2026-12-03T03:00:01.000000+00:00",
    }
    prefix = f"2026-12-03T03:00:00.500000Z instance={run_id}"
    first = (
        f"{prefix} rpc error: code = Unavailable desc = {public.FAILURE_MARKERS[0]}\n"
    )
    noise = "later unrelated log\n" * 200 if limit == "lines" else "x" * 65536 + "\n"
    late = f"{prefix} rpc error: code = PermissionDenied\n"
    result = public.recovery_sidecar_records(first + noise + late, context)
    assert result["status"] == "captured"
    assert result["records"] == [
        {"timestamp": "2026-12-03T03:00:00.500000+00:00", "grpcStatus": "UNAVAILABLE"}
    ]
    assert public.FAILURE_MARKERS[0] not in json.dumps(result)


def test_recovery_sidecar_command_failure_is_explicit(
    recovery_failure: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unavailable sidecar evidence names only the safe collector failure, not its private command."""
    recovery_failure["operation"] = {
        "name": "initial-state-read",
        "instanceRole": "waiting",
        "instanceId": recovery_failure["runId"],
        "startedAt": "2026-12-03T03:00:00.000000+00:00",
        "failedAt": "2026-12-03T03:00:01.000000+00:00",
    }
    recovery_failure["podName"] = "custos-workflow-service-abc-def"
    monkeypatch.setenv("NS", "custos-system")

    def unavailable(args: list[str], *, errors: str = "strict") -> str:
        """Represent a failed private kubectl read with synthetic sensitive text."""
        raise RuntimeError(public.FAILURE_MARKERS[0])

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=unavailable))
    result = public.recovery_sidecar_diagnostics(recovery_failure)
    assert result["status"] == "unavailable" and result["reason"] == "command-failed"
    assert result["collectionErrorType"] == "RuntimeError" and result["records"] == []
    assert public.FAILURE_MARKERS[0] not in json.dumps(result)


@pytest.mark.parametrize(
    "mode",
    ["status", "missing-status", "operation", "instance", "role", "window", "frames"],
)
def test_rpc_diagnostic_validator_rejects_unsafe_context(
    mode: str,
    recovery_failure: dict[str, Any],
) -> None:
    """Unknown enums, mismatched identities and unbounded frame/time records cannot enter artifacts."""
    recovery_failure["operation"] = {
        "name": "initial-state-read",
        "instanceRole": "waiting",
        "instanceId": recovery_failure["runId"],
        "startedAt": "2026-12-03T03:00:00.000000+00:00",
        "failedAt": "2026-12-03T03:00:01.000000+00:00",
    }
    if mode == "status":
        recovery_failure["exceptions"][0]["grpcStatus"] = public.FAILURE_MARKERS[0]
    elif mode == "missing-status":
        del recovery_failure["exceptions"][0]["grpcStatus"]
    elif mode == "operation":
        recovery_failure["operation"]["name"] = public.FAILURE_MARKERS[0]
    elif mode == "role":
        recovery_failure["operation"]["instanceRole"] = "recovery"
    elif mode == "instance":
        recovery_failure["operation"]["instanceId"] = (
            "10000000-0000-5000-8000-000000000000"
        )
    elif mode == "window":
        recovery_failure["operation"]["failedAt"] = "2026-12-03T03:04:00.000000+00:00"
    else:
        recovery_failure["exceptions"][0]["frames"] *= 6
    with pytest.raises(ValueError):
        public.validate_recovery_probe_failure(
            recovery_failure, TAG, recovery_failure["runId"]
        )


@pytest.mark.asyncio
async def test_concurrent_probe_operations_preserve_independent_native_errors() -> None:
    """Concurrent failures retain their own stage/instance and original identity without retrying."""
    root = "00000000-0000-5000-8000-000000000000"
    recovered = "10000000-0000-5000-8000-000000000000"
    errors = [OSError(public.FAILURE_MARKERS[0]), ValueError(public.FAILURE_MARKERS[1])]

    async def fail(error: Exception) -> None:
        """Yield once to interleave tasks, then propagate the caller's exact error."""
        await asyncio.sleep(0)
        raise error

    results = await asyncio.gather(
        public.recovery_call("active-retry", "waiting", root, fail(errors[0])),
        public.recovery_call("terminal-retry", "recovery", recovered, fail(errors[1])),
        return_exceptions=True,
    )
    assert results[0] is errors[0] and results[1] is errors[1]
    records = [public.recovery_probe_failure(error, TAG, root) for error in errors]
    assert [row["operation"]["name"] for row in records] == [
        "active-retry",
        "terminal-retry",
    ]
    assert [row["operation"]["instanceId"] for row in records] == [root, recovered]
    assert not any(marker in json.dumps(records) for marker in public.FAILURE_MARKERS)


@pytest.mark.parametrize("outcome_status", ["failed", "succeeded"])
def test_controlled_event_uses_real_sdk_contract_and_requires_failed_step(
    outcome_status: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SDK completion alone cannot pass the fault proof; require domain failure and removed mirror."""
    from custos_spl.interfaces.delivery import resume_channel
    from custos_workflow.runtime import dapr
    from custos_workflow.runtime._common import RunStatus

    run_id = "00000000-0000-5000-8000-000000000000"
    client = AsyncMock(spec=dapr.WorkflowClient)
    client.get_workflow_state.return_value = SimpleNamespace(
        status=RunStatus.COMPLETED,
        serialized_output=json.dumps(
            {
                "status": outcome_status,
                "outputs": {},
                "failed_step": "await-cancellation",
                "failure_envelope": {"kind": "step.resume_delivery_failed"},
            }
        ),
    )
    monkeypatch.setattr(dapr, "WorkflowClient", Mock(return_value=client))
    snapshot = AsyncMock(return_value="a" * 64)
    monkeypatch.setitem(
        public.controlled_wait_failure.__globals__, "accepted_wait_snapshot", snapshot
    )
    if outcome_status == "failed":
        report = asyncio.run(public.controlled_wait_failure(run_id, TAG))
        assert report["runtimeStatus"] == "completed"
        assert report["stepOutcome"] == "failed"
        assert report["mirrorCleanupVerified"] is True
        assert not any(
            marker in json.dumps(report) for marker in public.FAILURE_MARKERS
        )
        assert snapshot.await_args_list[-1].kwargs == {
            "require_live_mirror": False,
            "require_no_mirror": True,
        }
    else:
        with pytest.raises(ValueError, match="intended wait step"):
            asyncio.run(public.controlled_wait_failure(run_id, TAG))
        assert snapshot.await_count == 1
    client.raise_workflow_event.assert_awaited_once()
    event = client.raise_workflow_event.await_args.args[0]
    assert event.instance_id == run_id
    assert event.event_name == resume_channel(
        public.WORKSPACE, run_id, "await-cancellation", "never-sent"
    )
    assert event.data["deliveryProtocol"] == 1
    assert all(marker in json.dumps(event.data) for marker in public.FAILURE_MARKERS)
    client.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "uncorrelated",
        "missing-frame",
        "collector-error",
        "private-marker",
        "stale",
    ],
)
def test_controlled_failure_requires_complete_safe_causal_evidence(fault: str) -> None:
    """Missing correlation, source frames, privacy or collection integrity cannot look successful."""
    run_id = "00000000-0000-5000-8000-000000000000"
    record = {
        "runId": run_id,
        "stepId": "await-cancellation",
        "operation": "wait",
        "phase": "driver",
        "errorType": "ValueError",
        "frames": [{"file": "durable.py", "function": "drive", "line": 1}],
    }
    report: dict[str, Any] = {
        "sha": TAG,
        "diagnosticOnly": True,
        "lifecycleProofFailed": True,
        "failedPhase": "controlled-wait-failure",
        "causalFailures": [record],
        "collectionErrors": [],
    }
    if fault == "uncorrelated":
        record["runId"] = "different-run"
    elif fault == "missing-frame":
        record["frames"] = []
    elif fault == "collector-error":
        report["collectionErrors"] = [
            {"source": "workflow-service", "errorType": "OSError"}
        ]
    elif fault == "private-marker":
        report["serviceLogs"] = {"unexpected": public.FAILURE_MARKERS[0]}
    elif fault == "stale":
        report["sha"] = "b" * 40
    if fault == "none":
        public.verify_controlled_failure_diagnostics(report, run_id, TAG)
    else:
        with pytest.raises(ValueError):
            public.verify_controlled_failure_diagnostics(report, run_id, TAG)


def test_controlled_proof_keeps_public_projection_separate_and_uses_distinct_jobs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Controlled output and diagnostics stay distinct from public status and lifecycle failures."""
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("IMAGE_PREFIX", "localhost:5001/custos")
    run_id = "00000000-0000-5000-8000-000000000000"
    initial = {
        "sha": TAG,
        "runId": "completed-pure-workflow",
        "cancellationRunId": run_id,
        "publicWorkflowCompleted": True,
        "publicReadbackVerified": True,
        "fullReceiverCertification": False,
    }
    readback = {
        "sha": TAG,
        "runId": run_id,
        "publicFailureReadbackObserved": True,
        "publicStatus": "succeeded",
    }
    monkeypatch.setitem(
        public.run.__globals__,
        "rendered",
        lambda _: [
            {
                "kind": "Pod",
                "metadata": {"name": "custos-smoke-test", "labels": {}},
                "spec": {},
            }
        ],
    )
    jobs: list[dict[str, Any]] = []
    monkeypatch.setitem(public.run.__globals__, "wait_job", jobs.append)

    def command(args: list[str]) -> str:
        """Return only the selected owned Job's source-bound public report."""
        resource = args[-1]
        assert resource in {
            "job/" + public.RESOURCE + "-failure",
            "job/" + public.RESOURCE + "-failure-readback",
        }
        return f"{public.REPORT_PREFIX}{json.dumps(readback if resource.endswith('-readback') else initial)}"

    def probe(service: str, phase: str, candidate: str, sha: str) -> dict[str, Any]:
        """Model the separate registered-wait and actual failed-step observations."""
        assert service == "workflow-service" and candidate == run_id and sha == TAG
        if phase == "runtime-wait":
            return {"liveWaitVerified": True, "acceptedInputHash": "a" * 64}
        assert phase == "fail-wait"
        return {
            "sha": TAG,
            "runId": run_id,
            "controlledWaitFailureVerified": True,
            "mirrorCleanupVerified": True,
            "acceptedInputHash": "a" * 64,
            "runtimeStatus": "completed",
            "stepOutcome": "failed",
            "failedStep": "await-cancellation",
            "failureKind": "step.resume_delivery_failed",
        }

    def collect(output: Path, sha: str, **kwargs: Any) -> None:
        """Persist failure-only evidence from the selected failure Job, never ordinary lifecycle logs."""
        assert kwargs == {
            "run_id": run_id,
            "phase": "controlled-wait-failure",
            "job_name": public.RESOURCE + "-failure",
            "filename": "controlled-failure-diagnostics.json",
        }
        output.with_name(kwargs["filename"]).write_text(
            json.dumps(
                {
                    "sha": sha,
                    "diagnosticOnly": True,
                    "lifecycleProofFailed": True,
                    "failedPhase": "controlled-wait-failure",
                    "collectionErrors": [],
                    "causalFailures": [
                        {
                            "runId": run_id,
                            "stepId": "await-cancellation",
                            "operation": "wait",
                            "phase": "driver",
                            "errorType": "ValueError",
                            "frames": [
                                {"file": "durable.py", "line": 1, "function": "drive"}
                            ],
                        }
                    ],
                }
            )
        )

    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    monkeypatch.setitem(public.run.__globals__, "service_probe", probe)
    monkeypatch.setitem(public.run.__globals__, "collect_failure_diagnostics", collect)
    output = tmp_path / "controlled-failure-evidence.json"
    ordinary_diagnostics = tmp_path / "public-workflow-diagnostics.json"
    ordinary_diagnostics.write_text('{"ordinaryFailure": true}')
    public.run(output, tmp_path / "values.yaml", controlled_failure=True)
    assert ordinary_diagnostics.read_text() == '{"ordinaryFailure": true}'
    assert (tmp_path / "controlled-failure-diagnostics.json").exists()
    report = json.loads(output.read_text())
    assert report["controlledFailureVerification"] is True
    assert report["stepOutcome"] == "failed" and report["publicStatus"] == "succeeded"
    assert report["original503CauseEstablished"] is False
    assert "privateCancellationVerified" not in report
    assert "publicWorkflowCompleted" not in report
    assert report["pureWorkflowRunId"] == initial["runId"]
    assert [job["metadata"]["name"] for job in jobs] == [
        public.RESOURCE + "-failure",
        public.RESOURCE + "-failure-readback",
    ]
    assert (
        jobs[0]["spec"]["template"]["spec"]["containers"][0]["command"][-1]
        == "failure-client"
    )


@pytest.mark.parametrize(
    "waiting,delivery_mode", [(False, "push"), (True, "push"), (True, "pull")]
)
def test_receiver_certification_definitions_use_actual_workflow_contracts(
    waiting: bool,
    delivery_mode: Literal["push", "pull"],
) -> None:
    """Synthetic start/wait definitions must pass the real compiler, not just JSON construction."""
    from datetime import UTC, datetime

    from custos_workflow.bindings.registry import InMemoryActivityTypeRegistry
    from custos_workflow.compiler import RunMeta, compile
    from custos_workflow.document import WorkflowDocument

    document = WorkflowDocument.model_validate(
        receivers.workflow_document(waiting=waiting, delivery_mode=delivery_mode)
    )
    graph = compile(
        document,
        RunMeta(
            workspace_id=receivers.WORKSPACE,
            workflow_version_id="synthetic",
            workflow_name=document.metadata.name,
            workflow_version_label="1",
            started_at_default=datetime(2026, 1, 1, tzinfo=UTC),
        ),
        InMemoryActivityTypeRegistry({}),
    )
    assert graph.topological_order == (
        ("await-source", "effect") if waiting else ("effect",)
    )


def test_receiver_client_cannot_access_backend_secrets_or_kubernetes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only one workspace token and upstream test keys are projected, never backend credentials."""
    monkeypatch.setenv("GITHUB_SHA", TAG)
    job = receivers.client_job("synthetic:tested", "10.244.0.12")
    pod = job["spec"]["template"]["spec"]
    container = pod["containers"][0]
    assert pod["automountServiceAccountToken"] is False
    assert "serviceAccountName" not in pod
    projected = [
        row["valueFrom"]["secretKeyRef"]
        for row in container["env"]
        if "valueFrom" in row
    ]
    assert {(row["name"], row["key"]) for row in projected} == {
        (receivers.OPERATOR_SECRET, key)
        for key in ("token", "webhook-key", "rotated-webhook-key")
    }
    assert "envFrom" not in container
    assert container["securityContext"]["readOnlyRootFilesystem"] is True
    assert pod["volumes"] == [
        {"name": "script", "configMap": {"name": "receiver-certification-script"}}
    ]


def test_receiver_client_refuses_a_successful_job_without_effect_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Job completion alone is never reported as receiver-to-Workflow certification."""
    import sys

    monkeypatch.setenv("NS", "synthetic")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setenv("IMAGE_PREFIX", "synthetic")
    monkeypatch.setitem(
        sys.modules,
        "runtime",
        SimpleNamespace(
            command=Mock(
                side_effect=[
                    "created",
                    json.dumps({"status": {"succeeded": 1}}),
                    "no evidence",
                ]
            )
        ),
    )
    with pytest.raises(
        receivers.CertificationFailure, match="no certification claimed"
    ):
        receivers.run_client("synthetic:tested", "10.244.0.12", phase="exercise")


@pytest.mark.parametrize("outcome", ["reachable", "refused", "dns-failure"])
def test_receiver_isolation_does_not_confuse_unavailability_with_filtering(
    monkeypatch: pytest.MonkeyPatch,
    outcome: str,
) -> None:
    """An absent listener, bad address or successful TCP session cannot certify policy denial."""
    connect = Mock()
    if outcome == "reachable":
        connect.return_value = MagicMock()
    elif outcome == "refused":
        connect.side_effect = ConnectionRefusedError()
    else:
        import socket

        connect.side_effect = socket.gaierror()
    monkeypatch.setattr("socket.create_connection", connect)
    with pytest.raises(receivers.CertificationFailure, match="network-policy"):
        receivers.check_network_isolation("10.244.0.12")


def test_receiver_isolation_requires_every_backend_port_to_be_filtered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One filtered connection cannot hide an exposed app or Dapr listener."""
    connect = Mock(side_effect=[TimeoutError(), MagicMock()])
    monkeypatch.setattr("socket.create_connection", connect)
    with pytest.raises(receivers.CertificationFailure, match="3500 is reachable"):
        receivers.check_network_isolation("10.244.0.12")
    connect.side_effect = TimeoutError()
    connect.reset_mock()
    receivers.check_network_isolation("10.244.0.12")
    assert connect.call_count == 4


def test_receiver_webhook_signs_the_exact_anonymous_request_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Public upstream signatures must cover transmitted JSON without leaking the operator token."""
    import hashlib
    import hmac

    monkeypatch.setenv("CUSTOS_TEST_TOKEN", "synthetic-operator")
    monkeypatch.setenv("CUSTOS_GATEWAY_URL", "http://custos-api-gateway:8080")
    monkeypatch.setenv("CUSTOS_TEST_PHASE", "exercise")
    response = MagicMock()
    response.__enter__.return_value = response
    response.status = 200
    response.read.return_value = b'{"accepted": 1, "rejected": 0}'
    send = Mock(return_value=response)
    monkeypatch.setattr("urllib.request.urlopen", send)
    gateway = receivers.Gateway()
    gateway.webhook(
        [{"eventId": "synthetic", "value": "quoted \\"}], "synthetic-upstream"
    )
    request = send.call_args.args[0]
    headers = {key.lower(): value for key, value in request.header_items()}
    assert "authorization" not in headers
    assert (
        headers["x-custos-signature"]
        == "sha256="
        + hmac.new(
            b"synthetic-upstream",
            request.data,
            hashlib.sha256,
        ).hexdigest()
    )


def test_receiver_http_failure_records_only_a_closed_problem_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep enough evidence to classify a real 503 without leaking upstream detail fields."""
    import io
    import urllib.error
    from email.message import Message

    monkeypatch.setenv("CUSTOS_TEST_TOKEN", "synthetic-operator")
    monkeypatch.setenv("CUSTOS_GATEWAY_URL", "http://custos-api-gateway:8080")
    monkeypatch.setenv("CUSTOS_TEST_PHASE", "exercise")
    failure = urllib.error.HTTPError(
        "http://custos-api-gateway:8080/synthetic",
        503,
        "unavailable",
        Message(),
        io.BytesIO(
            b'{"code":"trigger.dispatch_unavailable","detail":"sensitive-upstream"}'
        ),
    )
    monkeypatch.setattr("urllib.request.urlopen", Mock(side_effect=failure))
    with pytest.raises(receivers.CertificationFailure) as caught:
        receivers.Gateway().request("POST", "/synthetic", {})
    assert (
        str(caught.value) == "POST /synthetic: HTTP 503 (trigger.dispatch_unavailable)"
    )
    assert "sensitive-upstream" not in str(caught.value)
    assert failure.closed


def test_receiver_effect_reads_page_past_the_first_workflow_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A redelivery or missing deep-page run must not disappear behind the public page boundary."""
    from urllib.parse import parse_qs, urlsplit

    monkeypatch.setenv("CUSTOS_TEST_TOKEN", "synthetic-operator")
    monkeypatch.setenv("CUSTOS_GATEWAY_URL", "http://custos-api-gateway:8080")
    monkeypatch.setenv("CUSTOS_TEST_PHASE", "exercise")
    gateway = receivers.Gateway()
    request = Mock(
        side_effect=[
            {"items": [{"runId": "first"}], "nextCursor": "cursor+with/slash"},
            {"items": [{"runId": "second"}], "nextCursor": None},
        ]
    )
    monkeypatch.setattr(gateway, "request", request)
    assert [row["runId"] for row in gateway.runs("synthetic")] == ["first", "second"]
    query = parse_qs(urlsplit(request.call_args.args[1]).query)
    assert query == {
        "cursor": ["cursor+with/slash"],
        "workflowVersionId": [receivers.WORKSPACE + "/synthetic@1"],
    }


@pytest.mark.parametrize(
    "overrides",
    [
        {"fullReceiverCertification": True},
        {"completedScenarios": []},
        {"sha": "b" * 40},
        {"phase": "rotation"},
    ],
)
def test_receiver_evidence_cannot_promote_partial_or_mismatched_execution(
    monkeypatch: pytest.MonkeyPatch,
    overrides: dict[str, Any],
) -> None:
    """A completed Job is insufficient if its report overclaims scope or names a different run."""
    import sys

    monkeypatch.setenv("NS", "synthetic")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    report = {
        "sha": TAG,
        "phase": "exercise",
        "fullReceiverCertification": False,
        "completedScenarios": ["synthetic-completed-scenario"],
        "elapsedSeconds": 1,
        **overrides,
    }
    monkeypatch.setitem(
        sys.modules,
        "runtime",
        SimpleNamespace(
            command=Mock(
                side_effect=[
                    "created",
                    json.dumps({"status": {"succeeded": 1}}),
                    receivers.REPORT_PREFIX + json.dumps(report),
                ]
            )
        ),
    )
    with pytest.raises(receivers.CertificationFailure, match="receiver evidence"):
        receivers.run_client("synthetic:tested", "10.244.0.12", phase="exercise")


@pytest.mark.parametrize("rotating", [False, True])
@pytest.mark.parametrize("extra_during_completion", [False, True])
def test_webhook_completion_keeps_the_single_verified_effect_set(
    monkeypatch: pytest.MonkeyPatch,
    rotating: bool,
    extra_during_completion: bool,
) -> None:
    """Polling completion cannot absorb another effect into the redelivery baseline."""
    monkeypatch.setenv("CUSTOS_WEBHOOK_KEY", "synthetic-initial")
    monkeypatch.setenv("CUSTOS_ROTATED_WEBHOOK_KEY", "synthetic-rotated")
    monkeypatch.setenv("CUSTOS_WAIT_RUN_ID", "synthetic-wait")
    gateway = Mock()
    gateway.phase = "rotation" if rotating else "exercise"
    gateway.webhook.return_value = {"accepted": 2, "rejected": 4}
    before = [{"runId": "synthetic-previous"}]
    verified = [*before, {"runId": "synthetic-start"}]
    after_completion = (
        [*verified, {"runId": "synthetic-extra"}]
        if extra_during_completion
        else verified
    )
    gateway.runs.side_effect = [
        before,
        verified,
        after_completion,
        after_completion,
    ]
    monkeypatch.setitem(
        receivers.exercise_webhook.__globals__,
        "time",
        SimpleNamespace(monotonic=Mock(side_effect=[0, 0, 0, 0, 11]), sleep=Mock()),
    )
    if extra_during_completion:
        with pytest.raises(
            receivers.CertificationFailure, match="unexpected workflow effect count"
        ):
            receivers.exercise_webhook(gateway, rotating=rotating)
        assert gateway.webhook.call_count == 3
    else:
        assert receivers.exercise_webhook(gateway, rotating=rotating)
        assert gateway.webhook.call_count == 4
    assert [call.args[0] for call in gateway.wait_terminal.call_args_list] == (
        ["synthetic-start"] if rotating else ["synthetic-start", "synthetic-wait"]
    )


@pytest.mark.parametrize("scheduled_effect", [False, True])
def test_scheduled_receiver_cannot_accept_an_unrelated_workflow(
    monkeypatch: pytest.MonkeyPatch,
    scheduled_effect: bool,
) -> None:
    """Only new runs of the scheduled-specific version can certify the scheduled receiver."""
    gateway = Mock()
    gateway.request.return_value = {"runId": "synthetic-manual"}
    reads: dict[str | None, int] = {}

    def runs(workflow: str | None = None) -> list[dict[str, str]]:
        """Expose a late unrelated run, and optionally the actual scheduled effect."""
        reads[workflow] = reads.get(workflow, 0) + 1
        if workflow == receivers.SCHEDULED_WORKFLOW:
            return (
                [{"runId": "synthetic-scheduled"}]
                if scheduled_effect and reads[workflow] > 1
                else []
            )
        return [] if reads[workflow] < 3 else [{"runId": "synthetic-unrelated"}]

    gateway.runs.side_effect = runs
    globals_ = receivers.exercise.__globals__
    monkeypatch.setitem(globals_, "Gateway", Mock(return_value=gateway))
    monkeypatch.setitem(globals_, "check_network_isolation", Mock())
    monkeypatch.setitem(globals_, "exercise_webhook", Mock(return_value=[]))
    report = Mock()
    monkeypatch.setitem(globals_, "emit_report", report)
    monkeypatch.setitem(
        globals_,
        "time",
        SimpleNamespace(monotonic=Mock(side_effect=[0, 0, 0, 181]), sleep=Mock()),
    )
    monkeypatch.setenv("CUSTOS_BACKEND_POD_IP", "10.244.0.12")
    if scheduled_effect:
        receivers.exercise()
        assert [call.args[0] for call in gateway.wait_terminal.call_args_list] == [
            "synthetic-manual",
            "synthetic-scheduled",
        ]
        report.assert_called_once()
    else:
        with pytest.raises(
            receivers.CertificationFailure, match="scheduled: no workflow effect"
        ):
            receivers.exercise()
        report.assert_not_called()
        assert [call.args[0] for call in gateway.wait_terminal.call_args_list] == [
            "synthetic-manual"
        ]
    assert gateway.subscription.call_args.kwargs == {
        "workflow": receivers.SCHEDULED_WORKFLOW
    }


def test_vendor_public_effect_deadline_does_not_accept_a_producer_acknowledgement(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """No effect report is emitted when a real-producer phase is followed by no Workflow start."""
    monkeypatch.setenv("CUSTOS_WAIT_RUN_ID", "synthetic-wait")
    gateway = Mock()
    gateway.runs.return_value = []
    monkeypatch.setitem(
        receivers.exercise_vendor.__globals__,
        "Gateway",
        Mock(return_value=gateway),
    )
    monkeypatch.setitem(
        receivers.exercise_vendor.__globals__,
        "time",
        SimpleNamespace(
            monotonic=Mock(side_effect=[0, 0, 0, 181]),
            sleep=Mock(),
        ),
    )
    with pytest.raises(receivers.CertificationFailure, match="no workflow effect"):
        receivers.exercise_vendor(redelivery=False)
    gateway.wait_terminal.assert_not_called()
    assert receivers.REPORT_PREFIX not in capsys.readouterr().out


def test_pull_effect_report_requires_the_real_resume_to_complete(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Acknowledged unpause and polling cannot certify a wait that failed to resume."""
    monkeypatch.setenv("CUSTOS_WAIT_RUN_ID", "synthetic-pull-wait")
    gateway = Mock()
    gateway.wait_terminal.side_effect = receivers.CertificationFailure(
        "synthetic resume failed"
    )
    monkeypatch.setitem(
        receivers.exercise_pull.__globals__, "Gateway", Mock(return_value=gateway)
    )
    with pytest.raises(receivers.CertificationFailure, match="resume failed"):
        receivers.exercise_pull("pull-resume")
    gateway.pull_cursor.assert_not_called()
    assert receivers.REPORT_PREFIX not in capsys.readouterr().out


def test_pull_pause_rejects_a_cursor_advance(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A public pause acknowledgement cannot hide a later committed upstream effect."""
    gateway = Mock()
    gateway.pull_cursor.side_effect = ["synthetic-before", "synthetic-after"]
    monkeypatch.setitem(
        receivers.exercise_pull.__globals__, "Gateway", Mock(return_value=gateway)
    )
    with pytest.raises(receivers.CertificationFailure, match="operator-paused"):
        receivers.exercise_pull("pull-pause")
    assert receivers.REPORT_PREFIX not in capsys.readouterr().out


def test_pull_cursor_requires_a_real_committed_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An acquired but never-committed cursor remains uninitialized, not progress proof."""
    gateway = object.__new__(receivers.Gateway)
    monkeypatch.setattr(
        gateway,
        "request",
        Mock(
            return_value={
                "workspaceId": receivers.WORKSPACE,
                "instanceId": receivers.PULL_CONNECTOR,
                "encoding": "oci-list-tags-v1",
                "valueFingerprint": None,
                "valueLength": None,
                "leaseHolder": "synthetic-holder",
            }
        ),
    )
    monkeypatch.setitem(
        receivers.Gateway.pull_cursor.__globals__,
        "time",
        SimpleNamespace(monotonic=Mock(side_effect=[0, 0, 181]), sleep=Mock()),
    )
    with pytest.raises(receivers.CertificationFailure, match="cursor observation"):
        gateway.pull_cursor()


def test_vendor_completion_requires_the_registered_wait_to_resume(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A successful started Workflow cannot hide a missing source-associated resume effect."""
    monkeypatch.setenv("CUSTOS_WAIT_RUN_ID", "synthetic-wait")
    gateway = Mock()
    gateway.runs.return_value = [{"runId": "synthetic-start"}]
    gateway.wait_terminal.side_effect = [
        None,
        receivers.CertificationFailure("synthetic wait did not complete"),
    ]
    monkeypatch.setitem(
        receivers.exercise_vendor.__globals__,
        "Gateway",
        Mock(return_value=gateway),
    )
    with pytest.raises(receivers.CertificationFailure, match="wait did not complete"):
        receivers.exercise_vendor(redelivery=False)
    assert [call.args[0] for call in gateway.wait_terminal.call_args_list] == [
        "synthetic-start",
        "synthetic-wait",
    ]
    assert receivers.REPORT_PREFIX not in capsys.readouterr().out


def test_receiver_public_waits_have_a_separate_caller_bound_execution_secret() -> None:
    """Public wait creation must not borrow the autonomous default or the caller's bearer."""
    from custos_callctx.execution import ExecutionBindings

    config = smoke.settings(TAG, "custos-system", ["10.96.0.1"], SIDECAR, HELPER)
    public.configure_public_execution(config)
    defaults = dict(
        config["global"]["receiverRuntime"]["executionBindings"]["defaults"]
    )
    receivers.configure_public_execution(config)
    registry = config["global"]["receiverRuntime"]["executionBindings"]
    bindings = ExecutionBindings.from_json(json.dumps(registry))
    caller = next(
        row
        for row in bindings.bindings
        if row.identity.principal_id == receivers.OPERATOR
    )
    assert caller.secret_ref == receivers.OPERATOR_SECRET
    assert caller.secret_key == "execution-token"
    assert registry["defaults"] == defaults
    assert bindings.select(receivers.WORKSPACE).principal_id == smoke.PRINCIPAL
    with pytest.raises(receivers.CertificationFailure, match="already exists"):
        receivers.configure_public_execution(config)


def test_receiver_seed_separates_native_json_pools_and_caller_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only Auth needs the native codec; definitions and Connector serialize JSON in their adapters."""
    import custos_pg
    import custos_pg.pool
    from custos_auth.tokens import mint_token

    token, _ = mint_token()
    execution, _ = mint_token()
    monkeypatch.setenv("CUSTOS_TEST_TOKEN", token)
    monkeypatch.setenv("CUSTOS_TEST_EXECUTION_TOKEN", execution)
    monkeypatch.setenv(
        "SMOKE_CONNECTOR_IMAGE", "localhost:5001/smoke-oci-registry@sha256:" + "d" * 64
    )
    monkeypatch.setenv("CUSTOS_PG_DSN", "postgresql://synthetic.invalid/unused")
    pools: list[tuple[dict[str, Any], SimpleNamespace]] = []

    def pool(_dsn: str, **kwargs: Any) -> SimpleNamespace:
        """Track codec and cleanup ownership without opening a socket."""
        value = SimpleNamespace(aclose=AsyncMock())
        pools.append((kwargs, value))
        return value

    auth = SimpleNamespace(
        put_principal=AsyncMock(),
        put_role_binding=AsyncMock(),
        put_service_token=AsyncMock(),
    )
    definitions = SimpleNamespace(put_workflow_version=AsyncMock())
    catalog = SimpleNamespace(put_connector_type_version=AsyncMock())
    instances = SimpleNamespace(put_connector_instance=AsyncMock())
    factories = [
        ("PgAuthAdapter", auth),
        ("PgDefinitionAdapter", definitions),
        ("PgCatalogAdapter", catalog),
        ("PgConnectorInstanceAdapter", instances),
    ]
    constructors = {}
    for name, value in factories:
        constructor = Mock(return_value=value)
        constructors[name] = constructor
        monkeypatch.setattr(custos_pg, name, constructor)
    monkeypatch.setattr(custos_pg.pool, "LazyPool", pool)
    manifest = ROOT / "extensions/connectors/oci-registry/connector-manifest.json"
    original = Path.read_text

    def read(path: Path, *args: Any, **kwargs: Any) -> str:
        """Replace only the mounted manifest path used by the in-cluster seed."""
        return original(
            manifest if str(path) == "/smoke/connector-manifest.json" else path,
            *args,
            **kwargs,
        )

    monkeypatch.setattr(Path, "read_text", read)
    asyncio.run(receivers.seed())
    assert len(pools) == 3
    assert pools[0][0]["init"] is custos_pg.pool.register_jsonb_codec
    assert pools[1][0] == {}
    assert pools[2][0] == {}
    assert constructors["PgDefinitionAdapter"].call_args.kwargs["lazy"] is pools[1][1]
    assert constructors["PgCatalogAdapter"].call_args.kwargs["lazy"] is pools[2][1]
    assert (
        constructors["PgConnectorInstanceAdapter"].call_args.kwargs["lazy"]
        is pools[2][1]
    )
    from custos_connector.loader.registry import Loader

    reference = catalog.put_connector_type_version.call_args.kwargs["image_ref"]
    assert Loader._parse_image_ref(reference) == (
        "smoke-oci-registry",
        "sha256:" + "d" * 64,
    )
    assert definitions.put_workflow_version.await_count == 7
    scheduled = next(
        call
        for call in definitions.put_workflow_version.await_args_list
        if call.args[1] == receivers.SCHEDULED_WORKFLOW
    )
    assert scheduled.args[3]["metadata"]["name"] == receivers.SCHEDULED_WORKFLOW
    credentials = [call.args[0] for call in auth.put_service_token.await_args_list]
    assert len(credentials) == 2 and credentials[0].hash != credentials[1].hash
    assert all(row.service_account_id == receivers.OPERATOR for row in credentials)
    for _, value in pools:
        value.aclose.assert_awaited_once()


def test_receiver_baseline_selects_the_actual_rendered_connector_pod_labels(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """The actual orchestration must reach pull phases with two Pods from the chart's label contract."""
    import runtime

    documents = managed_render()
    connector = next(
        row
        for row in documents
        if row["kind"] == "Deployment"
        and row["metadata"]["name"] == "custos-connector-service"
    )
    labels = connector["spec"]["template"]["metadata"]["labels"]
    seen: list[str] = []

    def command(args: list[str], payload: object = None, **kwargs: Any) -> str:
        """Return Pods only when the selector actually matches rendered labels."""
        if "pods" in args:
            selector = args[args.index("-l") + 1]
            if "connector-service" in selector:
                seen.append(selector)
                matches = all(
                    labels.get(key) == value
                    for key, value in (
                        part.split("=", 1) for part in selector.split(",")
                    )
                )
                items = [
                    {
                        "metadata": {},
                        "status": {"conditions": [{"type": "Ready", "status": "True"}]},
                    }
                ] * (2 if matches else 0)
            else:
                items = [
                    {
                        "status": {
                            "podIP": "10.244.0.2",
                            "conditions": [{"type": "Ready", "status": "True"}],
                        }
                    }
                ]
            return json.dumps({"items": items})
        if any(value.startswith("secret/") for value in args):
            return json.dumps(
                {
                    "data": {
                        key: "synthetic"
                        for key in (
                            "webhook-key",
                            "other-webhook-key",
                            "rotated-webhook-key",
                            "token",
                        )
                    }
                }
            )
        return ""

    def client(
        _image: str, _address: str, *, phase: str, **kwargs: Any
    ) -> dict[str, Any]:
        """Model per-phase claims solely to test orchestration, never deployed effects."""
        report: dict[str, Any] = {
            "sha": TAG,
            "phase": phase,
            "elapsedSeconds": 1,
            "completedScenarios": list(receivers.PHASE_SCENARIOS[phase]),
            "fullReceiverCertification": False,
        }
        if phase in ("wait-setup", "vendor-setup", "pull-setup"):
            report["waitingRunId"] = "00000000-0000-4000-8000-000000000001"
        return report

    for key, value in {
        "NS": "custos-system",
        "RELEASE": "custos",
        "GITHUB_SHA": TAG,
        "IMAGE_PREFIX": "synthetic",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(runtime, "command", command)
    monkeypatch.setitem(receivers.run.__globals__, "run_client", client)
    monkeypatch.setitem(receivers.run.__globals__, "observe_wait", Mock())
    monkeypatch.setitem(receivers.run.__globals__, "publish_vendor_event", Mock())
    output = tmp_path / "evidence.json"
    receivers.run(output, baseline_only=True)
    assert seen
    assert receivers.validate_evidence(
        json.loads(output.read_text()), TAG, recovery=False
    )["baselineComplete"]


@pytest.mark.parametrize(
    "change",
    [
        {"completedScenarios": ["unexecuted-scenario"]},
        {"completedScenarios": list(reversed(receivers.PHASE_SCENARIOS["exercise"]))},
        {"elapsedSeconds": True},
        {"elapsedSeconds": float("nan")},
        {"elapsedSeconds": float("inf")},
        {"privateCredential": "synthetic-secret-must-not-be-retained"},
        {"waitingRunId": "unexpected"},
    ],
)
def test_receiver_evidence_rejects_unproven_or_private_report_fields(
    change: dict[str, Any],
) -> None:
    """A real Job's exit code cannot authorize arbitrary scenario claims or private data."""
    valid = {
        "sha": TAG,
        "phase": "exercise",
        "fullReceiverCertification": False,
        "completedScenarios": list(receivers.PHASE_SCENARIOS["exercise"]),
        "elapsedSeconds": 1.5,
    }
    assert receivers.validate_report(valid, "exercise", TAG) == valid
    with pytest.raises(receivers.CertificationFailure, match="invalid phase report"):
        receivers.validate_report({**valid, **change}, "exercise", TAG)


@pytest.mark.parametrize(
    "change",
    [
        {"sha": "b" * 40},
        {"fullReceiverCertification": True},
        {"completedScenarios": []},
        {"privateCredential": "synthetic-private-value"},
        {"elapsedSeconds": -1},
    ],
)
def test_receiver_recovery_retains_only_exact_source_complete_evidence(
    monkeypatch: pytest.MonkeyPatch, change: dict[str, Any]
) -> None:
    """Run the actual orchestration parser; reject private or unsupported in-container claims."""
    import receiver_recovery

    record = {
        "sha": TAG,
        "phase": "recovery",
        "completedScenarios": list(receiver_recovery.SCENARIOS),
        "elapsedSeconds": 1.0,
        "fullReceiverCertification": False,
    }
    logs = AsyncMock(return_value=receiver_recovery.PREFIX + json.dumps(record))
    monkeypatch.setitem(receivers.run_recovery.__globals__, "recovery_logs", logs)
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    assert receivers.run_recovery() == record
    assert (
        logs.call_args.args[0]
        == (ROOT / "tests/helm/smoke/receiver_recovery.py").read_text()
    )
    logs.return_value = receiver_recovery.PREFIX + json.dumps({**record, **change})
    with pytest.raises(receivers.CertificationFailure, match="invalid phase report"):
        receivers.run_recovery()


@pytest.mark.parametrize(
    "defect",
    [None, "failed-step", "runtime-failed", "missing-output", "missing-effect"],
)
def test_receiver_recovery_reads_actual_runtime_output(
    monkeypatch: pytest.MonkeyPatch,
    defect: str | None,
) -> None:
    """Runtime completion must contain the successful expected effect, with the SDK always closed."""
    import receiver_recovery
    from custos_workflow.runtime import dapr
    from custos_workflow.runtime._common import RunState, RunStatus

    run_id = "00000000-0000-4000-8000-000000000001"
    client = AsyncMock(spec=dapr.WorkflowClient)
    client.get_workflow_state.side_effect = [
        None,
        RunState(
            instance_id=run_id,
            name="run_orchestrator",
            status=RunStatus.FAILED
            if defect == "runtime-failed"
            else RunStatus.COMPLETED,
            created_at=None,
            last_updated_at=None,
            serialized_input=None,
            serialized_output=None
            if defect == "missing-output"
            else json.dumps(
                {
                    "status": "failed" if defect == "failed-step" else "succeeded",
                    "outputs": {}
                    if defect == "missing-effect"
                    else {"effect": {"observed": True}},
                }
            ),
        ),
    ]
    monkeypatch.setattr(dapr, "WorkflowClient", Mock(return_value=client))
    monkeypatch.setitem(
        receiver_recovery.verify_runtime_completion.__globals__,
        "asyncio",
        SimpleNamespace(timeout=asyncio.timeout, sleep=AsyncMock()),
    )
    if defect:
        with pytest.raises(receiver_recovery.RecoveryFailure):
            asyncio.run(receiver_recovery.verify_runtime_completion(run_id))
    else:
        asyncio.run(receiver_recovery.verify_runtime_completion(run_id))
    assert all(
        call.args[0].instance_id == run_id and call.args[0].fetch_payloads
        for call in client.get_workflow_state.await_args_list
    )
    client.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    "defect", [None, "missing-proof", "runtime-failure", "no-requests"]
)
def test_receiver_recovery_verifies_each_effect_before_acknowledging_the_probe(
    monkeypatch: pytest.MonkeyPatch,
    defect: str | None,
) -> None:
    """Exercise the real subprocess/stdin handshake; a failed verifier cannot release the probe."""
    import receiver_recovery

    record = {
        "sha": TAG,
        "phase": "recovery",
        "completedScenarios": list(receiver_recovery.SCENARIOS),
        "elapsedSeconds": 1.0,
        "fullReceiverCertification": False,
    }
    ids = ["00000000-0000-4000-8000-" + f"{index:012d}" for index in (1, 1, 2, 3)]
    script = (
        "import asyncio, json, sys\n"
        f"sys.path.insert(0, {str(ROOT / 'tests/helm/smoke')!r})\n"
        "import receiver_recovery as probe\n"
        "async def main():\n"
        f"    for run_id in {[] if defect == 'no-requests' else ids!r}:\n"
        "        await probe.completed(None, run_id)\n"
        f"    print(probe.PREFIX + json.dumps({record!r}), flush=True)\n"
        "asyncio.run(main())\n"
    )
    create = asyncio.create_subprocess_exec
    processes: list[asyncio.subprocess.Process] = []
    invocations: list[tuple[str, ...]] = []

    async def create_probe(*args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        """Replace only kubectl transport, preserving the actual private stream protocol."""
        invocations.append(args)
        process = await create(sys.executable, "-c", script, **kwargs)
        processes.append(process)
        return process

    def verify(args: list[str], **_kwargs: Any) -> str:
        """Model a Workflow-container verifier response, never a persisted status read."""
        assert args[4:8] == [
            "deployment/custos-workflow-service",
            "-c",
            "workflow-service",
            "--",
        ]
        assert args[-2] == "--verify-runtime"
        if defect == "runtime-failure":
            raise RuntimeError("controlled runtime verification failure")
        return (
            ""
            if defect == "missing-proof"
            else receiver_recovery.VERIFIED_PREFIX + args[-1]
        )

    command = Mock(side_effect=verify)
    monkeypatch.setitem(sys.modules, "runtime", SimpleNamespace(command=command))
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", create_probe)
    if defect:
        with pytest.raises((receivers.CertificationFailure, RuntimeError)):
            asyncio.run(receivers.recovery_logs("synthetic-program"))
    else:
        logs = asyncio.run(receivers.recovery_logs("synthetic-program"))
        assert json.loads(logs.removeprefix(receiver_recovery.PREFIX)) == record
        assert [call.args[0][-1] for call in command.call_args_list] == ids
    assert invocations[0][3:9] == (
        "exec",
        "-i",
        "deployment/custos-trigger-service",
        "-c",
        "trigger-service",
        "--",
    )
    assert processes[0].returncode is not None


@pytest.mark.parametrize("reports", [0, 2])
def test_receiver_recovery_requires_exactly_one_completed_report(
    monkeypatch: pytest.MonkeyPatch, reports: int
) -> None:
    """Missing or duplicated evidence cannot be promoted merely because exec returned success."""
    import receiver_recovery

    logs = AsyncMock(return_value=(receiver_recovery.PREFIX + "{}\n") * reports)
    monkeypatch.setitem(receivers.run_recovery.__globals__, "recovery_logs", logs)
    monkeypatch.setenv("NS", "custos-system")
    monkeypatch.setenv("GITHUB_SHA", TAG)
    with pytest.raises(receivers.CertificationFailure, match="exactly one"):
        receivers.run_recovery()
