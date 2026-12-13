from collections import Counter, defaultdict
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path, PurePosixPath
import re
import sys
from zipfile import ZipFile

zip_path = Path(sys.argv[1])
connector_jar = "lib/kafka-connect-databricks-delta-lake-1.1.0.jar"
storage_jar = "lib/kafka-connect-storage-core-11.2.42.jar"
jdbc_jar = "lib/databricks-jdbc-3.4.5.jar"
entrypoint = "io.automq.connect.databricks.deltalake.DatabricksDeltaLakeSinkConnector"
legacy_prefixes = (
    "io/confluent/connect/databricks/deltalake/",
    "io/confluent/connect/s3/shaded/",
    "io/confluent/connect/storage/",
    "io/confluent/connect/avro/",
)
errors = []
class_locations = defaultdict(list)
artifact_locations = defaultdict(list)
archive_digest = sha256(zip_path.read_bytes()).hexdigest()
print(f"ZIP SHA-256: {archive_digest}")
with ZipFile(zip_path) as archive:
    broken_entry = archive.testzip()
    if broken_entry:
        errors.append(f"ZIP integrity failure: {broken_entry}")
    names = archive.namelist()
    for info in sorted(archive.infolist(), key=lambda entry: entry.filename):
        path = PurePosixPath(info.filename)
        if path.is_absolute() or ".." in path.parts:
            errors.append(f"Unsafe path: {info.filename}")
        if (info.external_attr >> 16) & 0o170000 == 0o120000:
            errors.append(f"Symlink entry: {info.filename}")
        print(f"{info.file_size:>10}  {info.filename}")
    duplicates = [name for name, count in Counter(names).items() if count > 1]
    if duplicates:
        errors.append(f"Duplicate ZIP paths: {duplicates}")
    required = ("LICENSE", "manifest.json", connector_jar, storage_jar, jdbc_jar)
    for name in required:
        if name not in names:
            errors.append(f"Missing required ZIP entry: {name}")
    manifest = json.loads(archive.read("manifest.json"))
    if manifest["connector_class"] != entrypoint or manifest["version"] != "1.1.0":
        errors.append(f"Unexpected distribution manifest: {manifest}")
    with ZipFile(BytesIO(archive.read(connector_jar))) as connector:
        service_name = "META-INF/services/org.apache.kafka.connect.sink.SinkConnector"
        providers = connector.read(service_name).decode().strip().splitlines()
        if providers != [entrypoint]:
            errors.append(f"Unexpected service providers: {providers}")
    jars = sorted(name for name in names if name.endswith(".jar"))
    for name in jars:
        if not name.startswith("lib/"):
            errors.append(f"Library is outside lib/: {name}")
        filename = PurePosixPath(name).name
        if re.match(r"(?:connect-(?:api|runtime|transforms|json)|kafka-clients|kafka_2\.\d+)-", filename):
            errors.append(f"Apache Kafka worker library is bundled: {name}")
        if re.search(r"(?:^|[-_])licen[sc](?:e|ing)(?:[-_.]|$)", filename, re.I):
            errors.append(f"License-specific dependency is bundled: {name}")
        content = archive.read(name)
        print(f"JAR SHA-256: {sha256(content).hexdigest()}  {name}")
        with ZipFile(BytesIO(content)) as library:
            for entry in library.namelist():
                if entry.endswith(".class"):
                    if entry.startswith(legacy_prefixes):
                        errors.append(f"Migrated class still uses original package: {name}!{entry}")
                    if entry.startswith(("org/apache/kafka/connect/", "org/apache/kafka/clients/")):
                        errors.append(f"Unrelocated Kafka worker class in package: {name}!{entry}")
                    if not entry.startswith("META-INF/") and entry != "module-info.class":
                        class_locations[entry].append(name)
                elif entry.startswith("META-INF/maven/") and entry.endswith("/pom.properties"):
                    coordinates = PurePosixPath(entry).parts[2:4]
                    properties = library.read(entry).decode("utf-8", errors="replace")
                    version = re.search(r"^version=(.+)$", properties, re.M)
                    if version and filename.startswith(f"{coordinates[1]}-"):
                        artifact_locations[coordinates].append((version.group(1), name))

for coordinates, entries in artifact_locations.items():
    if len({version for version, name in entries}) > 1:
        errors.append(f"Multiple installed versions of {':'.join(coordinates)}: {entries}")

duplicate_classes = {entry: locations for entry, locations in class_locations.items() if len(locations) > 1}
print(f"Packaged JARs: {len(jars)}")
print(f"Class overlaps across bundled JARs: {len(duplicate_classes)}")
overlap_counts = Counter()
with ZipFile(zip_path) as archive:
    duplicate_jars = {
        name: ZipFile(BytesIO(archive.read(name)))
        for name in sorted({name for locations in duplicate_classes.values() for name in locations})
    }
    try:
        for entry, locations in sorted(duplicate_classes.items()):
            print(f"Class overlap: {entry}: {', '.join(locations)}")
            digests = {sha256(duplicate_jars[name].read(entry)).hexdigest() for name in locations}
            relation = "identical" if len(digests) == 1 else "different"
            if entry.startswith("shaded/parquet/"):
                group = "parquet-shaded"
            elif entry.startswith("org/apache/hadoop/"):
                group = "hadoop"
            elif entry.startswith("javax/activation/"):
                group = "javax.activation"
            else:
                group = "other"
            overlap_counts[(group, relation)] += 1
            if entry.startswith("io/automq/"):
                errors.append(f"Ambiguous rewritten class is packaged: {entry}")
            elif group == "javax.activation" and relation == "different":
                errors.append(f"Conflicting Activation API classes: {entry}")
    finally:
        for library in duplicate_jars.values():
            library.close()
for (group, relation), count in sorted(overlap_counts.items()):
    print(f"Class overlap summary: {group}: {count} {relation}")
if errors:
    print("\n".join(errors), file=sys.stderr)
    sys.exit(1)
print("Distribution integrity, required entries, library versions, worker exclusions and service index passed.")
