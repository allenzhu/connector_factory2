from pathlib import Path
import sys

repository, project = map(Path, sys.argv[1:])
sys.path.insert(0, str(repository / "skills/connector-magic/scripts"))
from magic_contract import _validate_java_source_format

source = project / "kafka-connect-pinecone-sink"
tests = project / "e2e-tests"
_validate_java_source_format(project, {source}, tests, tests / "test-contract.yaml")
print(f"PASS: Magic Java source formatting on {len(list(project.rglob('src/**/*.java')))} source files.")
