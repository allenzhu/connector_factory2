from collections import defaultdict
from fnmatch import fnmatchcase
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET
import zipfile

tree_path, archive_path, assembly_path = map(Path, sys.argv[1:])
tree = tree_path.read_text()
module = tree.split(
    "[INFO] io.automq:databricks-delta-lake-sink-connector-distribution:pom:1.1.0\n", 1
)[1].split("[INFO] Building e2e-tests", 1)[0]
assembly = ET.parse(assembly_path)
exclusions = [element.text for element in assembly.findall(".//{*}dependencySet/{*}excludes/{*}exclude")]

versions = defaultdict(set)
expected = set()
resolved = []
for line in module.splitlines():
    match = re.fullmatch(r"\[INFO\] [ |]*(?:\+-|\\-) ([^\s]+)", line)
    if not match:
        continue
    fields = match[1].split(":")
    if len(fields) not in (5, 6):
        continue
    group, name, kind, *classifier, version, scope = fields
    if kind != "jar" or scope not in {"compile", "runtime"}:
        continue
    if any(fnmatchcase(f"{group}:{name}", excluded) for excluded in exclusions):
        continue
    resolved.append(match[1])
    versions[(group, name, *classifier)].add(version)
    suffix = "-" + classifier[0] if classifier else ""
    expected.add(f"lib/{name}-{version}{suffix}.jar")

with zipfile.ZipFile(archive_path) as archive:
    jars = [name for name in archive.namelist() if name.startswith("lib/") and name.endswith(".jar")]
actual = set(jars)
duplicates = {key: values for key, values in versions.items() if len(values) != 1}
passed = bool(resolved) and not duplicates and len(actual) == len(jars) and actual == expected
print(f"Resolved runtime coordinates: {len(resolved)}")
print(f"Unique packaged JARs: {len(actual)}")
print(f"Conflicting selected versions: {duplicates}")
print(f"Unpackaged runtime dependencies: {sorted(expected - actual)}")
print(f"Unexpected packaged dependencies: {sorted(actual - expected)}")
print(*sorted(resolved), sep="\n")
print(f"Exit code: {0 if passed else 1}")
raise SystemExit(0 if passed else 1)
