"""Compile and analyze an isolated snapshot of the repaired connector."""
from __future__ import annotations

import argparse
from pathlib import Path
import shlex
import shutil
import subprocess
from tempfile import TemporaryDirectory
import xml.etree.ElementTree as ET

from harness_core.fingerprinting import fingerprint_project


MODULES = ("kafka-connect-storage-core", "kafka-connect-databricks-delta-lake")


def run(project: Path, evidence: Path) -> int:
    project_hash = fingerprint_project(project)
    with TemporaryDirectory(prefix="delta-optimize-0002-static-") as temporary:
        scratch = Path(temporary) / project.name
        shutil.copytree(project, scratch, ignore=shutil.ignore_patterns("target", ".git", ".idea", ".DS_Store"))
        if fingerprint_project(scratch) != project_hash:
            raise ValueError("The scratch copy differs from the project fingerprint")

        command = [
            "mvn", "-o", "-B", "-ntp", "-pl", ",".join(MODULES), "-DskipTests",
            "package", "com.github.spotbugs:spotbugs-maven-plugin:4.9.8.3:spotbugs",
            "-Dspotbugs.effort=Max", "-Dspotbugs.threshold=High",
        ]
        with (evidence / "spotbugs.log").open("w", encoding="utf-8") as log:
            log.write(f"Project fingerprint: {project_hash}\n")
            log.write(f"Command: (cd {shlex.quote(str(scratch))} && {shlex.join(command)})\n")
            log.flush()
            completed = subprocess.run(command, cwd=scratch, stdout=log, stderr=subprocess.STDOUT, check=False)
            log.write(f"\nExit code: {completed.returncode}\n")

        if completed.returncode:
            return completed.returncode

        failed = False
        with (evidence / "spotbugs-summary.txt").open("w", encoding="utf-8") as summary:
            summary.write(f"Project fingerprint: {project_hash}\n")
            for module in MODULES:
                report = scratch / module / "target" / "spotbugsXml.xml"
                shutil.copy2(report, evidence / f"spotbugs-{module}.xml")
                xml = ET.parse(report).getroot()
                findings = len(xml.findall("BugInstance"))
                counts = xml.find("FindBugsSummary")
                errors = xml.find("Errors")
                if counts is None or errors is None:
                    raise ValueError(f"{module} report lacks summary or analysis-error metadata")
                classes = int(counts.attrib["total_classes"])
                analysis_errors = int(errors.attrib["errors"])
                missing = int(errors.attrib["missingClasses"])
                summary.write(
                    f"{module}: classes={classes}, high_findings={findings}, "
                    f"analysis_errors={analysis_errors}, missing_classes={missing}\n"
                )
                failed |= classes == 0 or findings > 0 or analysis_errors > 0 or missing > 0
            summary.write(f"Verification exit code: {int(failed)}\n")
    (evidence / "static-cleanup.txt").write_text(
        f"TemporaryDirectory removed: {not Path(temporary).exists()}\n"
        f"Project fingerprint unchanged: {fingerprint_project(project) == project_hash}\n", encoding="utf-8"
    )
    return int(failed)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("project", type=Path)
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    raise SystemExit(run(args.project.resolve(), args.evidence.resolve()))


if __name__ == "__main__":
    main()
