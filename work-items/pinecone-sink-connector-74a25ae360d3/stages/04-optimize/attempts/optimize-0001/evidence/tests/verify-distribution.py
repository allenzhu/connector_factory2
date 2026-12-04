import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import zipfile

parser = argparse.ArgumentParser()
parser.add_argument("project", type=Path)
parser.add_argument("--label", required=True)
parser.add_argument("probes", nargs="+")
args = parser.parse_intermixed_args()
project = args.project.resolve()
evidence = Path(__file__).resolve().parents[1]
archive = project / "distribution/target/pinecone-sink-connector-1.1.1.zip"
maven = Path.home() / ".m2/repository"
provided = [
    maven / f"org/apache/kafka/{artifact}/3.9.1/{artifact}-3.9.1.jar"
    for artifact in ("connect-api", "connect-json", "kafka-clients")
]
provided.append(maven / "org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar")
provided.extend([
    maven / "com/fasterxml/jackson/module/jackson-module-afterburner/2.16.2/jackson-module-afterburner-2.16.2.jar",
    maven / "com/fasterxml/jackson/datatype/jackson-datatype-jdk8/2.16.2/jackson-datatype-jdk8-2.16.2.jar",
])
assert all(path.is_file() for path in provided), provided

def capture(command, path):
    with path.open("w") as out:
        print(f"Command: {command}", file=out, flush=True)
        run = subprocess.run(command, stdout=out, stderr=subprocess.STDOUT)
        print(f"Exit code: {run.returncode}", file=out)
    print(path.name, run.returncode, flush=True)
    return run.returncode

codes = []
with tempfile.TemporaryDirectory(prefix="pinecone-optimize-") as path, zipfile.ZipFile(archive) as distribution:
    temporary = Path(path)
    names = distribution.namelist()
    assert len(names) == len(set(names)), "duplicate ZIP names"
    assert distribution.testzip() is None, "invalid CRC"
    jars = [name for name in names if name.endswith(".jar")]
    assert all(Path(name).parent.as_posix() == "pinecone-sink-connector-1.1.1/lib" for name in jars)
    assert all(not Path(name).name.startswith(("kafka-clients-", "connect-api-", "connect-json-", "slf4j-api-"))
               for name in jars), "archive bundles worker-provided libraries"
    assert len({Path(name).name for name in jars}) == len(jars)
    for name in jars:
        distribution.extract(name, temporary)
    owned = temporary / next(name for name in jars if name.endswith("/kafka-connect-pinecone-sink-1.1.1.jar"))
    with zipfile.ZipFile(owned) as connector:
        assert not any(name.startswith("io/confluent/") for name in connector.namelist())
        assert connector.read("META-INF/services/org.apache.kafka.connect.connector.Connector").strip() == (
            b"io.automq.connect.pinecone.PineconeSinkConnector"
        )
        assert connector.read("META-INF/services/io.automq.connect.formatter.api.FormatterProvider").strip() == (
            b"io.automq.connect.formatter.json.JsonFormatterProvider"
        )
    if args.label == "after":
        listing = evidence / "distribution/zip-listing.txt"
        listing.write_text(
            f"Archive: {archive}\nSHA-256: {hashlib.file_digest(archive.open('rb'), 'sha256').hexdigest()}\n"
            f"CRC and archive layout: OK\nBundled runtime JARs: {len(jars)}\n"
            + "\n".join(sorted(names)) + "\n"
        )
    classpath = os.pathsep.join(map(str, [temporary / name for name in jars] + provided))
    for probe in args.probes:
        if probe == "static":
            log = evidence / f"static/{args.label}-jdeps.log"
            result = capture(
                ["jdeps", "--multi-release", "17", "--missing-deps", "--class-path", classpath, str(owned)], log
            )
            if result == 0 and len(log.read_text().splitlines()) > 2:
                result = 1
            codes.append(result)
        else:
            directory = "compatibility" if probe == "dynamic" else "tests"
            codes.append(capture(
                ["java", "-cp", classpath, str(evidence / "tests/OptimizeProbe.java"), probe],
                evidence / f"{directory}/{args.label}-{probe}.log",
            ))
raise SystemExit(int(any(codes)))
