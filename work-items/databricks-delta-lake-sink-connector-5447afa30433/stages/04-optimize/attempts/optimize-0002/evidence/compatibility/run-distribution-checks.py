import shlex
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path


def logged_command(command, log):
    print(f"+ {shlex.join(command)}", file=log, flush=True)
    code = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False).returncode
    print(f"Exit code: {code}", file=log, flush=True)
    return code


def check_distribution(archive, dependency_tree, assembly, evidence):
    with (evidence / "zip-listing.txt").open("w") as log:
        command = [sys.executable, "-B", str(evidence / "verify_distribution.py"), str(archive)]
        integrity_status = logged_command(command, log)
    with (evidence / "dependency-zip-match.txt").open("w") as log:
        command = [
            sys.executable, "-B", str(evidence / "check-runtime-classpath.py"),
            str(dependency_tree), str(archive), str(assembly),
        ]
        dependency_status = logged_command(command, log)
    return integrity_status, dependency_status


def probe_plugin(archive, evidence):
    kafka_image = "apache/kafka:3.9.1"
    required = ("connect-api", "connect-runtime", "kafka-clients")
    local_repo = Path.home() / ".m2/repository/org/apache/kafka"
    classpath = ":".join(str(local_repo / name / "3.9.1" / f"{name}-3.9.1.jar") for name in required)
    container = None
    temp_path = None
    try:
        with tempfile.TemporaryDirectory(prefix="delta-optimize-0002-probe.", dir="/tmp") as root:
            temp_path = Path(root)
            classes = temp_path / "classes"
            classes.mkdir()
            with (evidence / "plugin-discovery.log").open("w") as log:
                image_status = logged_command(
                    ["docker", "image", "inspect", kafka_image, "--format", "{{.Id}} {{.Architecture}}"], log
                )
                compile_status = logged_command([
                    "javac", "--release", "17", "-cp", classpath, "-d", str(classes),
                    str(evidence / "ActivationProbe.java"), str(evidence / "DistributionProbe.java"),
                ], log)
                if image_status or compile_status:
                    return image_status or compile_status
                with zipfile.ZipFile(archive) as packaged:
                    packaged.extractall(temp_path / "plugins/delta-sink")
                container = "delta-optimize-0002-probe-" + temp_path.suffix[1:]
                return logged_command([
                    "docker", "run", "--rm", "--name", container, "--network", "none",
                    "--mount", f"type=bind,source={root},target=/probe,readonly",
                    "--entrypoint", "java", kafka_image, "-cp", "/probe/classes:/opt/kafka/libs/*",
                    "DistributionProbe", "/probe/plugins",
                ], log)
    finally:
        with (evidence / "probe-cleanup.txt").open("w") as log:
            print("Docker used --network none and a dedicated --rm container.", file=log)
            if container is not None:
                query = ["docker", "ps", "-aq", "--filter", f"name=^/{container}$"]
                present = subprocess.check_output(query, text=True).strip()
                if present:
                    if logged_command(["docker", "rm", "-f", container], log):
                        raise RuntimeError(f"Failed to remove the probe container {container}")
                if subprocess.check_output(query, text=True).strip():
                    raise RuntimeError(f"Probe container still running: {container}")
                print(f"Container absent: {container}", file=log)
            if temp_path is not None and temp_path.exists():
                raise RuntimeError(f"Probe files still exist: {temp_path}")
            print(f"Extracted plugin and compiled probe removed: {temp_path}", file=log)


if __name__ == "__main__":
    distribution_zip, maven_tree, assembly_descriptor = (Path(name).resolve() for name in sys.argv[1:])
    compatibility_evidence = Path(__file__).resolve().parent
    distribution_evidence = compatibility_evidence.parent / "distribution"
    integrity, dependency_match = check_distribution(
        distribution_zip, maven_tree, assembly_descriptor, distribution_evidence
    )
    probe = probe_plugin(distribution_zip, compatibility_evidence) if integrity == 0 else 1
    print(f"ZIP integrity: {integrity}; dependency comparison: {dependency_match}; Connect probe: {probe}")
    raise SystemExit(integrity or dependency_match or probe)
