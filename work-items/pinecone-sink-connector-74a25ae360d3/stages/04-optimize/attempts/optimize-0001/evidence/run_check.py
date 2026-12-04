import json
import os
import pathlib
import subprocess
import sys
import time

attempt = pathlib.Path(__file__).resolve().parent.parent
project = attempt.parents[3] / "project/pinecone-sink-connector"
log = attempt / sys.argv[1]
command = sys.argv[2:]
environment = dict(os.environ)
environment["JAVA_HOME"] = "/Users/jiezhu/setup/tools/java/jdk-17.0.14.jdk/Contents/Home"
environment["PATH"] = environment["JAVA_HOME"] + "/bin:" + environment["PATH"]
started = time.time()
with log.open("w") as output:
    output.write("cwd: " + str(project) + "\ncommand: " + json.dumps(command) + "\n")
    output.flush()
    result = subprocess.run(command, cwd=project, env=environment, stdout=output, stderr=subprocess.STDOUT)
    output.write("\nexit_code: " + str(result.returncode) + "\n")
print(json.dumps({"command": command, "exit_code": result.returncode, "log": str(log), "elapsed_seconds": round(time.time() - started, 2)}))
sys.exit(result.returncode)
