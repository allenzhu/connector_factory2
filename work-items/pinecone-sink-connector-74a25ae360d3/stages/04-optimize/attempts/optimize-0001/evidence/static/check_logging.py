import json
import pathlib
import subprocess
import tempfile

attempt = pathlib.Path(__file__).resolve().parents[2]
project = attempt.parents[3] / "project/pinecone-sink-connector"
java_home = pathlib.Path("/Users/jiezhu/setup/tools/java/jdk-17.0.14.jdk/Contents/Home")
parser = pathlib.Path.home() / ".m2/repository/com/github/javaparser/javaparser-core/3.26.2/javaparser-core-3.26.2.jar"
with tempfile.TemporaryDirectory(prefix="pinecone-optimize-ast-") as runtime:
    command = [str(java_home / "bin/javac"), "-cp", str(parser), "-d", runtime,
               str(attempt / "evidence/static/LoggingAudit.java")]
    print("command:", json.dumps(command), flush=True)
    subprocess.run(command, check=True)
    command = [str(java_home / "bin/java"), "-cp", str(parser) + ":" + runtime, "LoggingAudit",
               str(project / "kafka-connect-pinecone-sink/src/main/java")]
    print("command:", json.dumps(command), flush=True)
    subprocess.run(command, check=True)
print("runtime_cleaned: true", flush=True)
