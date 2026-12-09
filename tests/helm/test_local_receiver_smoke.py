"""Verify local deployment ownership, false-success rejection and hosted/non-hosted separation."""

from __future__ import annotations

import json
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
local = SimpleNamespace(**runpy.run_path(str(ROOT / "tests/helm/smoke/local.py")))
receivers = SimpleNamespace(
    **runpy.run_path(str(ROOT / "tests/helm/smoke/receivers.py"))
)
SHA = "a" * 40
TOKEN = "a" * 12


@pytest.fixture
def isolated_python(monkeypatch: pytest.MonkeyPatch) -> None:
    """Model the runner prerequisite without depending on pytest's host interpreter being a venv."""
    monkeypatch.setitem(
        local.preflight.__globals__,
        "sys",
        SimpleNamespace(prefix="/synthetic/venv", base_prefix="/synthetic/python"),
    )


def baseline() -> dict[str, Any]:
    """Build complete synthetic phase claims to test the parser, not deployed success."""
    phases = []
    for phase in receivers.CLIENT_PHASES:
        record: dict[str, Any] = {
            "sha": SHA,
            "phase": phase,
            "elapsedSeconds": 1.0,
            "fullReceiverCertification": False,
            "completedScenarios": list(receivers.PHASE_SCENARIOS[phase]),
        }
        if phase in ("wait-setup", "vendor-setup", "pull-setup"):
            record["waitingRunId"] = "00000000-0000-4000-8000-000000000001"
        phases.append(record)
    return {
        "sha": SHA,
        "phases": phases,
        "elapsedSeconds": 12,
        "baselineComplete": True,
        "fullReceiverCertification": False,
    }


@pytest.mark.parametrize(
    "defect", ["missing", "reordered", "duplicate", "private", "stale"]
)
def test_aggregate_requires_every_ordered_exact_source_phase(defect: str) -> None:
    """Successful individual jobs cannot hide aggregate omissions, ordering defects or private fields."""
    value = baseline()
    assert receivers.validate_evidence(value, SHA, recovery=False) is value
    if defect == "missing":
        value["phases"].pop()
    elif defect == "reordered":
        value["phases"][0], value["phases"][1] = value["phases"][1], value["phases"][0]
    elif defect == "duplicate":
        value["phases"][-1] = value["phases"][-2]
    elif defect == "private":
        value["phases"][3]["credential"] = "synthetic-private-value"
    else:
        value["phases"][-1]["sha"] = "b" * 40
    with pytest.raises(receivers.CertificationFailure):
        receivers.validate_evidence(value, SHA, recovery=False)


def test_partial_evidence_is_retained_but_never_accepted_as_baseline_success() -> None:
    """Partial artifacts remain useful after failure without becoming a success-shaped fallback."""
    value = baseline()
    value["phases"] = value["phases"][:2]
    value["baselineComplete"] = False
    assert (
        receivers.validate_evidence(value, SHA, recovery=False, complete=False) is value
    )
    with pytest.raises(receivers.CertificationFailure):
        receivers.validate_evidence(value, SHA, recovery=False)


def test_hosted_unit_checks_remain_automatic_without_cluster_creation() -> None:
    """The actual workflow triggers preserve normal CI but require explicit hosted cluster opt-in."""
    for name in ("deploy-smoke", "receiver-bindings"):
        workflow = yaml.safe_load((ROOT / f".github/workflows/{name}.yml").read_text())
        events = workflow.get("on", workflow.get(True))
        assert set(events) == {"workflow_dispatch"}
    workflow = yaml.safe_load((ROOT / ".github/workflows/helm-test.yml").read_text())
    events = workflow.get("on", workflow.get(True))
    assert "tests/helm/**" in events["pull_request"]["paths"]
    assert "render-tests" in workflow["jobs"]
    workflow = yaml.safe_load(
        (ROOT / ".github/workflows/python-services.yml").read_text()
    )
    assert (
        "workflow_dispatch"
        in workflow["jobs"]["activity-runtime-manager-integration"]["if"]
    )
    assert "if" not in workflow["jobs"]["trigger-service"]


def test_replay_uses_the_reviewed_workflow_instead_of_duplicated_setup() -> None:
    """Workflow drift must fail local replay rather than silently dropping a required install phase."""
    assert len(local.workflow_steps()) == len(local.STEPS)


def test_postgres_manifest_uses_run_owned_temporary_storage(tmp_path: Path) -> None:
    """Replaying the real shell step cannot overwrite a pre-existing shared-path symlink target."""
    private = tmp_path / "private"
    private.mkdir()
    unrelated = tmp_path / "unrelated"
    unrelated.write_text("preserve")
    shared = tmp_path / "pg-cluster.yaml"
    shared.symlink_to(unrelated)
    script = dict(local.workflow_steps())["Pre-provision Postgres (CNPG Cluster)"]
    script = script.replace("/tmp/pg-cluster.yaml", str(shared))
    local.subprocess.run(
        [
            "bash",
            "-euc",
            'helm() { printf "synthetic-manifest"; }; kubectl() { :; };\n' + script,
        ],
        env={
            **local.os.environ,
            "RUNNER_TEMP": str(private),
            "NS": "synthetic",
            "RELEASE": "custos",
            "CHART": ".",
            "VALUES": ".",
        },
        check=True,
        capture_output=True,
    )
    assert unrelated.read_text() == "preserve"
    assert (private / "pg-cluster.yaml").read_text() == "synthetic-manifest"


def test_preflight_refuses_a_remote_engine_before_running_container_commands(
    monkeypatch: pytest.MonkeyPatch,
    isolated_python: None,
) -> None:
    """A user's remote Docker context must not turn a local-only request into a remote deployment."""
    command = Mock()
    monkeypatch.setitem(local.preflight.__globals__, "command", command)
    with pytest.raises(local.LocalFailure, match="remote engines are refused"):
        local.preflight({"DOCKER_HOST": "ssh://synthetic.invalid"})
    command.assert_not_called()


def test_docker_context_cannot_override_a_safe_host_with_a_remote_engine(
    monkeypatch: pytest.MonkeyPatch,
    isolated_python: None,
) -> None:
    """Resolve Docker's context precedence before freezing all child processes to a local socket."""
    command = Mock(return_value="ssh://synthetic.invalid")
    monkeypatch.setitem(local.preflight.__globals__, "command", command)
    with pytest.raises(local.LocalFailure, match="remote engines are refused"):
        local.preflight(
            {"DOCKER_HOST": "unix:///safe.sock", "DOCKER_CONTEXT": "remote"}
        )
    assert command.call_count == 1


@pytest.mark.parametrize(
    "architecture,normalized",
    [("amd64", "amd64"), ("x86_64", "amd64"), ("arm64", "arm64"), ("aarch64", "arm64")],
)
def test_preflight_freezes_the_validated_local_endpoint(
    monkeypatch: pytest.MonkeyPatch,
    isolated_python: None,
    architecture: str,
    normalized: str,
) -> None:
    """Later Docker/kind commands must use the endpoint inspected despite conflicting inherited flags."""
    command = Mock(
        side_effect=[
            "unix:///owned.sock",
            "",
            SHA,
            "v3.16.2+fixture",
            json.dumps(
                {"NCPU": 4, "MemTotal": 8 * 1024**3, "Architecture": architecture}
            ),
            "",
        ]
    )
    monkeypatch.setitem(local.preflight.__globals__, "command", command)
    monkeypatch.setitem(
        local.preflight.__globals__, "socket", SimpleNamespace(socket=MagicMock())
    )
    env = {"DOCKER_CONTEXT": "owned", "DOCKER_HOST": "ssh://synthetic.invalid"}
    assert local.preflight(env) == (SHA, normalized)
    assert env == {"DOCKER_HOST": "unix:///owned.sock"}


def test_command_preserves_timeout_when_the_child_already_exited(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A process-exit race cannot mask the original failure or skip reaping captured streams."""
    process = MagicMock()
    process.__enter__.return_value = process
    process.communicate.side_effect = [
        local.subprocess.TimeoutExpired("synthetic", 1),
        ("", ""),
    ]
    monkeypatch.setitem(
        local.command.__globals__,
        "subprocess",
        SimpleNamespace(
            Popen=Mock(return_value=process),
            PIPE=local.subprocess.PIPE,
            TimeoutExpired=local.subprocess.TimeoutExpired,
        ),
    )
    monkeypatch.setattr(local.os, "killpg", Mock(side_effect=ProcessLookupError))
    with pytest.raises(local.subprocess.TimeoutExpired):
        local.command(["synthetic"], {}, timeout=1)
    assert process.communicate.call_count == 2


def test_helper_environment_rejects_nonimage_outputs(
    tmp_path: Path,
) -> None:
    """A shell output file cannot set arbitrary process configuration or carry a private value."""
    output = tmp_path / "environment"
    output.write_text("CUSTOS_TEST_TOKEN=synthetic-private-value\n")
    env: dict[str, str] = {}
    with pytest.raises(local.LocalFailure, match="unsupported environment"):
        local.helper_environment(output, env)
    assert env == {}


def test_cleanup_preserves_a_registry_owned_by_someone_else(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An existing registry name never grants permission to delete its container."""
    command = Mock(side_effect=["foreign-container", "another-owner"])
    monkeypatch.setitem(local.cleanup.__globals__, "command", command)
    env = {
        "CLUSTER": f"custos-c1-{TOKEN}",
        "SMOKE_REGISTRY_NAME": f"custos-smoke-registry-{TOKEN}",
    }
    with pytest.raises(local.LocalFailure, match="registry"):
        local.cleanup(env, TOKEN, cluster_attempted=False, registry_attempted=True)
    assert not any(
        call.args[0][:2] == ["docker", "rm"] for call in command.call_args_list
    )


def test_registry_cleanup_still_runs_when_cluster_cleanup_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One failed deletion must not abandon the other owned resource or report cleanup success."""
    command = Mock(
        side_effect=[local.LocalFailure("kind failed"), "own-container", TOKEN, "", ""]
    )
    monkeypatch.setitem(local.cleanup.__globals__, "command", command)
    env = {
        "CLUSTER": f"custos-c1-{TOKEN}",
        "SMOKE_REGISTRY_NAME": f"custos-smoke-registry-{TOKEN}",
    }
    with pytest.raises(local.LocalFailure, match="kind"):
        local.cleanup(env, TOKEN, cluster_attempted=True, registry_attempted=True)
    assert ["docker", "rm", "-f", "own-container"] in [
        call.args[0] for call in command.call_args_list
    ]


def test_failed_local_step_cleans_up_and_retains_only_safe_partial_state(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Exercise the actual orchestration failure path without a container engine."""
    globals_ = local.run.__globals__
    monkeypatch.setenv("HELM_KUBEAPISERVER", "https://synthetic.invalid")
    monkeypatch.setenv("HELM_KUBETOKEN", "synthetic-private-value")
    monkeypatch.setenv("HELM_REPOSITORY_CONFIG", str(tmp_path / "unowned-config"))
    monkeypatch.setitem(sys.modules, "receivers", receivers)
    monkeypatch.setitem(globals_, "preflight", Mock(return_value=(SHA, "arm64")))
    monkeypatch.setitem(globals_, "wait_registry", Mock())
    monkeypatch.setitem(
        globals_, "workflow_steps", Mock(return_value=[("Install fixture", "false")])
    )
    monkeypatch.setattr(
        globals_["uuid"], "uuid4", Mock(return_value=SimpleNamespace(hex="a" * 32))
    )
    command = Mock(
        side_effect=[
            "",
            "",
            "owned-container",
            "",
            f"kind-custos-c1-{TOKEN}",
            local.LocalFailure("step failed"),
        ]
    )
    cleanup = Mock()
    monkeypatch.setitem(globals_, "command", command)
    monkeypatch.setitem(globals_, "cleanup", cleanup)
    with pytest.raises(local.LocalFailure, match="step failed"):
        local.run(tmp_path / "evidence")
    cleanup.assert_called_once()
    assert cleanup.call_args.kwargs == {
        "cluster_attempted": True,
        "registry_attempted": True,
    }
    result = json.loads((tmp_path / "evidence/result.json").read_text())
    assert result["baselineComplete"] is False
    assert result["cleanupVerified"] is True
    assert result["completedSteps"] == []
    assert result["failureCategory"] == "LocalFailure"
    env = command.call_args.args[1]
    assert env["KUBECONFIG"] != str(Path.home() / ".kube/config")
    assert env["HELM_KUBECONTEXT"] == f"kind-custos-c1-{TOKEN}"
    assert "HELM_KUBEAPISERVER" not in env and "HELM_KUBETOKEN" not in env
    assert "HELM_REPOSITORY_CONFIG" not in env
    assert env["SMOKE_ARCHITECTURE"] == "arm64"
    assert not Path(env["KUBECONFIG"]).parent.exists()


@pytest.mark.parametrize("invalid_at", ["complete", "partial"])
def test_invalid_receiver_evidence_has_safe_failure_and_verified_cleanup(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    invalid_at: str,
) -> None:
    """Both validation boundaries must exit safely, mark failure and still clean owned resources."""
    output = tmp_path / "evidence"
    globals_ = local.run.__globals__
    monkeypatch.setitem(sys.modules, "receivers", receivers)
    monkeypatch.setitem(globals_, "preflight", Mock(return_value=(SHA, "arm64")))
    monkeypatch.setitem(globals_, "workflow_steps", Mock(return_value=[]))
    monkeypatch.setitem(globals_, "wait_registry", Mock())
    monkeypatch.setattr(
        globals_["uuid"], "uuid4", Mock(return_value=SimpleNamespace(hex="a" * 32))
    )

    def command(args: list[str], env: dict[str, str], **kwargs: Any) -> str:
        """Supply only synthetic container lifecycle responses and a private invalid report."""
        if args[:3] == ["kubectl", "config", "current-context"]:
            (Path(env["RUNNER_TEMP"]) / "receiver-evidence.json").write_text(
                json.dumps({"credential": "synthetic-private-value"})
            )
            return f"kind-custos-c1-{TOKEN}"
        return ""

    failure = receivers.CertificationFailure("synthetic-private-value")
    validate = Mock(
        side_effect=[failure, failure] if invalid_at == "complete" else [None, failure]
    )
    monkeypatch.setattr(receivers, "validate_evidence", validate)
    monkeypatch.setitem(globals_, "command", command)
    cleanup = Mock()
    monkeypatch.setitem(globals_, "cleanup", cleanup)
    monkeypatch.setattr(local.signal, "signal", Mock())
    monkeypatch.setattr(sys, "argv", ["local.py", "--output", str(output)])
    with pytest.raises(SystemExit) as exited:
        local.main()
    assert exited.value.code == 1
    result = json.loads((output / "result.json").read_text())
    assert result["failureCategory"] == "LocalFailure"
    assert result["baselineComplete"] is False
    assert result["cleanupVerified"] is True
    assert result["receiverEvidenceAvailable"] is False
    cleanup.assert_called_once()
    captured = capsys.readouterr()
    assert "LOCAL_CERTIFICATION_FAILED" in captured.err
    assert "synthetic-private-value" not in captured.err + captured.out
    assert "Traceback" not in captured.err
