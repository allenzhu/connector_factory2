import hashlib
import io
import json
import pathlib
import subprocess
import tempfile
import zipfile

attempt = pathlib.Path(__file__).resolve().parents[2]
project = attempt.parents[3] / "project/pinecone-sink-connector"
archive_path = project / "distribution/target/pinecone-sink-connector-1.1.1.zip"
java_home = pathlib.Path("/Users/jiezhu/setup/tools/java/jdk-17.0.14.jdk/Contents/Home")
repository = pathlib.Path.home() / ".m2/repository"
provided = [repository / item for item in [
    "org/apache/kafka/connect-api/3.9.1/connect-api-3.9.1.jar",
    "org/apache/kafka/connect-json/3.9.1/connect-json-3.9.1.jar",
    "org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar",
    "org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar",
    "com/fasterxml/jackson/core/jackson-databind/2.16.2/jackson-databind-2.16.2.jar",
    "com/fasterxml/jackson/core/jackson-core/2.16.2/jackson-core-2.16.2.jar",
    "com/fasterxml/jackson/core/jackson-annotations/2.16.2/jackson-annotations-2.16.2.jar",
    "com/fasterxml/jackson/datatype/jackson-datatype-jdk8/2.16.2/jackson-datatype-jdk8-2.16.2.jar",
    "com/fasterxml/jackson/module/jackson-module-afterburner/2.16.2/jackson-module-afterburner-2.16.2.jar",
]]
assert all(path.is_file() for path in provided)
source_jar_count = 0
library_names = []
listing = []
with tempfile.TemporaryDirectory(prefix="pinecone-optimize-loader-") as runtime:
    temporary = pathlib.Path(runtime)
    with zipfile.ZipFile(archive_path) as archive:
        for name in archive.namelist():
            info = archive.getinfo(name)
            listing.append(f"{info.file_size:10d} {name}")
            assert not name.startswith("/") and ".." not in pathlib.PurePosixPath(name).parts
            if name.endswith(".jar"):
                basename = pathlib.PurePosixPath(name).name
                assert not basename.startswith(("connect-api-", "connect-json-", "kafka-clients-", "slf4j-api-",
                                                "connect-utils-", "connect-formatters-", "e2e-tests-"))
                library_names.append(basename)
                data = archive.read(name)
                output = temporary / basename
                output.write_bytes(data)
                with zipfile.ZipFile(io.BytesIO(data)) as library:
                    names = library.namelist()
                    assert not any(item.startswith(("io/confluent/connect/pinecone/", "io/confluent/connect/utils/",
                                                    "io/confluent/connect/formatter/")) for item in names)
                    if basename.startswith("kafka-connect-pinecone-sink-"):
                        source_jar_count += 1
                        expected = {
                            "META-INF/services/org.apache.kafka.connect.connector.Connector":
                                "io.automq.connect.pinecone.PineconeSinkConnector",
                            "META-INF/services/io.automq.connect.formatter.api.FormatterProvider":
                                "io.automq.connect.formatter.json.JsonFormatterProvider",
                        }
                        for descriptor, value in expected.items():
                            assert library.read(descriptor).decode().strip() == value
                        assert library.read("io/automq/connect/pinecone/version.properties").decode().strip() == "version=1.1.1"
                        assert "Implementation-Version: 1.1.1" in library.read("META-INF/MANIFEST.MF").decode()
                        (attempt / "evidence/distribution/source-jar-listing.txt").write_text("\n".join(names) + "\n")
        assert source_jar_count == 1
    (attempt / "evidence/distribution/zip-listing.txt").write_text("\n".join(listing) + "\n")
    sha256 = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    metadata = {"schema_version": 1, "path": "distribution/target/pinecone-sink-connector-1.1.1.zip",
                "sha256": sha256, "library_count": len(library_names), "source_jar_count": source_jar_count,
                "libraries": sorted(library_names)}
    (attempt / "evidence/distribution/distribution-audit.json").write_text(json.dumps(metadata, indent=2) + "\n")
    plugins = temporary / "plugins.txt"
    plugins.write_text("\n".join(str(temporary / name) for name in sorted(library_names)) + "\n")
    workers = temporary / "workers.txt"
    workers.write_text("\n".join(map(str, provided)) + "\n")
    command = [str(java_home / "bin/javac"), "-d", str(temporary),
               str(attempt / "evidence/compatibility/DistributionLoadCheck.java")]
    print("command:", json.dumps(command), flush=True)
    subprocess.run(command, check=True)
    command = [str(java_home / "bin/java"), "-cp", str(temporary), "DistributionLoadCheck", str(plugins), str(workers)]
    print("command:", json.dumps(command), flush=True)
    subprocess.run(command, check=True)
    print("distribution_audit:", json.dumps(metadata), flush=True)
print("runtime_cleaned: true", flush=True)
