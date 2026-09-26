from __future__ import annotations

from pathlib import Path

import pytest

from harness_core.fingerprinting import fingerprint_project


def test_fingerprint_excludes_build_output_and_local_logs(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    source = project / "pom.xml"
    source.write_text("<project/>\n", encoding="utf-8")
    first = fingerprint_project(project)

    (project / "target/classes").mkdir(parents=True)
    (project / "target/classes/Generated.class").write_bytes(b"generated")
    (project / "build.log").write_text("local log\n", encoding="utf-8")

    assert fingerprint_project(project) == first


def test_fingerprint_rejects_symlinks(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    outside = tmp_path / "outside.txt"
    outside.write_text("outside\n", encoding="utf-8")
    (project / "linked.txt").symlink_to(outside)

    with pytest.raises(ValueError, match="symlinks"):
        fingerprint_project(project)
