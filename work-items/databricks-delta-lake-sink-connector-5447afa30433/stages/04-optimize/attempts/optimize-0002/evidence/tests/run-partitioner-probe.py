from pathlib import Path
import os
import shlex
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile


archive, probe, log = map(Path, sys.argv[1:])
repository = Path.home() / ".m2/repository"
worker_jars = [
    repository / f"org/apache/kafka/{artifact}/3.9.1/{artifact}-3.9.1.jar"
    for artifact in ("connect-api", "connect-runtime", "connect-json", "kafka-clients")
]
worker_jars.append(repository / "org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar")
for jar in worker_jars:
    if not jar.is_file():
        raise FileNotFoundError(jar)

with TemporaryDirectory(prefix="connector-factory2-optimize-partitioner-") as directory:
    library = Path(directory)
    with ZipFile(archive) as source:
        for member in source.namelist():
            name = Path(member).name
            if name.endswith(".jar"):
                destination = library / name
                if destination.exists():
                    raise ValueError(f"Duplicate distribution library: {name}")
                with source.open(member) as jar, destination.open("wb") as output:
                    shutil.copyfileobj(jar, output)
    classpath = os.pathsep.join(map(str, worker_jars + sorted(library.glob("*.jar"))))
    command = ["java", "-classpath", classpath, str(probe)]
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    report = (f"Archive: {archive}\nJava command: {shlex.join(command)}\n"
              f"{result.stdout}Exit code: {result.returncode}\n")

log.write_text(report + f"Temporary classpath removed: {not library.exists()}\n", encoding="utf-8")
print(result.stdout, end="")
print(f"Exit code: {result.returncode}")
sys.exit(result.returncode)
