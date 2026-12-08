"""Keep deployed Dapr pins and transport authentication at the approved secure baseline."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_secure_dapr_pin_is_consistent_across_installation_paths() -> None:
    """Connected, offline and hosted installs select the same secure patch and require mTLS."""
    script = (ROOT / "scripts/install-prereqs.sh").read_text()
    match = re.search(r'^DAPR_VERSION="(\d+\.\d+\.\d+)"$', script, re.MULTILINE)
    assert match is not None
    version = match.group(1)
    assert version == "1.19.3"
    values = yaml.safe_load((ROOT / "deploy/helm/custos/values.yaml").read_text())
    assert values["dapr"]["global"]["tag"] == version
    assert values["dapr"]["global"]["mtls"]["enabled"] is True
    smoke = (ROOT / ".github/workflows/deploy-smoke.yml").read_text()
    assert f"--version {version} \\" in smoke
    receiver = (ROOT / ".github/workflows/receiver-bindings.yml").read_text()
    assert f"--version {version} \\" in receiver
    for installer in (script, smoke):
        assert "--set global.mtls.enabled=true" in installer
    images = [
        line
        for line in (ROOT / "deploy/offline/images.txt").read_text().splitlines()
        if line.startswith("ghcr.io/dapr/")
    ]
    assert len(images) == 6
    assert all(image.endswith(":" + version) for image in images)


def test_accepted_start_safety_scope_is_not_enabled_by_packaged_defaults() -> None:
    """Installing a capable runtime is not proof of retained history or writer control."""
    config = yaml.safe_load(
        (ROOT / "deploy/helm/charts/workflow-service/values.yaml").read_text()
    )["config"]
    assert config["acceptedStartScope"] == ""
    assert config["acceptedStartHistoryRetained"] is False
    assert config["acceptedStartWritersControlled"] is False
