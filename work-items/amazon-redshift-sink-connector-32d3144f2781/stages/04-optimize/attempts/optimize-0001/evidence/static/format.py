from pathlib import Path
import os, sys, yaml
sys.path.insert(0, str(Path('skills/connector-magic/scripts').resolve()))
from magic_contract import _validate_java_source_format, _validate_project_header_comments, _validate_project_license
pr=Path(os.environ['PR'])
build=yaml.safe_load((Path(os.environ['M'])/'outputs/build-summary.yaml').read_text())
normal=build['source_normalization']
assert normal['tool']=='openrewrite' and normal['status']=='SUCCEEDED' and normal['parse_failures']==0 and normal['exit_code']==0
assert normal['recipes']==['org.openrewrite.java.RemoveUnusedImports','org.openrewrite.java.format.AutoFormat']
print('Magic OpenRewrite',normal['version'],normal['recipes'],normal['styles'])
modules={pr/'kafka-connect-aws-redshift',pr/'distribution'}
e2e=pr/'e2e-tests'
_validate_project_license(pr)
_validate_project_header_comments(pr,modules,e2e,e2e/'test-contract.yaml')
_validate_java_source_format(pr,modules,e2e,e2e/'test-contract.yaml')
files=list(pr.glob('*/src/**/*.java'))
print('Magic Java formatting, headers, project LICENSE: PASS',len(files),'sources')
print('maximum line length',max(len(line) for f in files for line in f.read_text().splitlines()))
