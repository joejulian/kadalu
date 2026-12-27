"""Check artifact-scoped release inputs and the publication gate."""

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[2]


def workflow(name):
    return yaml.load((ROOT / ".github/workflows" / name).read_text(), Loader=yaml.BaseLoader)


def metadata(tmp_path, tag, owner="fixture-owner"):
    release = workflow("on-csi-release.yml")
    script = next(step["run"] for step in release["jobs"]["publish"]["steps"]
                  if step.get("id") == "metadata")
    program = "\n".join(script.splitlines()[1:-1])
    extras = tmp_path / "extras"
    extras.mkdir()
    (extras / "csi-release-builder.json").write_text(json.dumps({
        "revision": "1" * 40,
        "image": f"ghcr.io/{owner}/kadalu-builder:" + "1" * 40 + "@sha256:" + "2" * 64,
    }))
    output = tmp_path / "metadata"
    fixture = ("import subprocess\n"
               "subprocess.check_output = lambda args, **kwargs: "
               "('2020-01-01T00:00:00Z\\n' if '--format=%cI' in args else '" + "3" * 40 + "\\n')\n")
    result = subprocess.run([sys.executable, "-c", fixture + program], cwd=tmp_path,
                            env=dict(os.environ, RELEASE_TAG=tag,
                                     REPOSITORY="fixture-owner/fixture-project",
                                     GITHUB_OUTPUT=str(output)),
                            capture_output=True, text=True, check=False)
    return result.returncode, output.read_text() if output.exists() else ""


@pytest.mark.parametrize("tag,version", [("csi-2.3.4", "2.3.4"),
                                        ("csi-2.3.4-rc.1", "2.3.4-rc.1")])
def test_csi_tag_produces_an_artifact_version(tmp_path, tag, version):
    code, output = metadata(tmp_path, tag)
    assert code == 0
    assert f"version={version}\n" in output


@pytest.mark.parametrize("tag", ["operator-2.3.4", "2.3.4", "csi-v2.3.4",
                                 "csi-2.3.04", "csi-2.3.4+build"])
def test_unscoped_and_noncanonical_tags_cannot_publish(tmp_path, tag):
    code, output = metadata(tmp_path, tag)
    assert code != 0
    assert not output


def test_builder_from_another_owner_cannot_publish(tmp_path):
    code, output = metadata(tmp_path, "csi-2.3.4", owner="another-owner")
    assert code != 0
    assert not output


def test_publication_is_scoped_and_requires_full_validation():
    release = workflow("on-csi-release.yml")
    assert release["on"]["push"]["tags"] == ["csi-*"]
    assert release["jobs"]["validate"]["uses"] == "./.github/workflows/on-pr-submit.yml"
    assert release["jobs"]["publish"]["needs"] == "validate"
    pushes = [s["with"] for s in release["jobs"]["publish"]["steps"]
              if s.get("with", {}).get("push") == "true"]
    assert len(pushes) == 1
    assert pushes[0]["file"] == "csi/Dockerfile"
    assert "/kadalu-csi:" in pushes[0]["tags"]
    assert "linux/amd64,linux/arm64" == pushes[0]["platforms"]
    assert "workflow_call" in workflow("on-pr-submit.yml")["on"]
    assert workflow("on-release-tag.yml")["on"]["push"]["tags"] == ["[0-9]*.[0-9]*.[0-9]*"]
