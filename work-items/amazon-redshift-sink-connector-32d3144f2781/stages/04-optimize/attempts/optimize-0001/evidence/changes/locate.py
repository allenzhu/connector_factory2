from pathlib import Path
import os,shutil
root=Path('kafka-connect-aws-redshift/src/main/java/io/automq/connect/aws/redshift')
for f in [root/'jdbc/util/LogUtil.java',root/'jdbc/sink/DbStructure.java',root/'jdbc/sink/JdbcSinkTask.java',root/'jdbc/dialect/DatabaseDialects.java',root/'jdbc/dialect/GenericDatabaseDialect.java',root/'jdbc/dialect/PostgreSqlDatabaseDialect.java',root/'validation/RedshiftConfigValidation.java', Path('e2e-tests/pom.xml')]:
    print(f)
    for no, line in enumerate(f.read_text().splitlines(),start=1):
        if any(x in line for x in ('setStackTrace(', 'getCause(', 'getSuppressed(', 'with SQL:', 'failure);', 'AccessController', 'new String[0]', 'getAllMessagesException', '<dependencies>')):
            print(f'{no}: {line.strip()}')
    path=Path(os.environ['TMPWORK'])/f
    path.parent.mkdir(parents=True,exist_ok=True)
    shutil.copyfile(f,path)
