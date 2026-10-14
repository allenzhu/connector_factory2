import pathlib
import sys

repository = pathlib.Path(__file__).resolve().parents[8]
sys.path.insert(0, str(repository / "harness-core/src"))
sys.path.insert(0, str(repository / "skills/connector-magic/scripts"))
import magic_contract

attempt = pathlib.Path(__file__).resolve().parents[2]
project = attempt.parents[3] / "project/pinecone-sink-connector"
magic_contract._validate_java_source_format(
    project.resolve(),
    {(project / "kafka-connect-pinecone-sink").resolve(), (project / "distribution").resolve()},
    (project / "e2e-tests").resolve(),
    (project / "e2e-tests/test-contract.yaml").resolve(),
)
files = sorted(path for path in project.rglob("*.java") if "target" not in path.parts)
print("PASS Magic core formatting gate; modules=source,distribution,e2e-tests; java_files=" + str(len(files)))
print("PASS 4-space indentation, no tabs, line length<=120, inheritance, chain indentation, E2E asset constraints")
