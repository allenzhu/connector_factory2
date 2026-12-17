from hashlib import sha256
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile
import os, xml.etree.ElementTree as et
archive, = Path('distribution/target').glob('*.zip')
dist=archive.stem
assert dist=='amazon-redshift-sink-connector-1.2.12'
print('ZIP',archive,'SHA-256',sha256(archive.read_bytes()).hexdigest())
lib=Path(os.environ['TMPWORK'])/'lib'
lib.mkdir(exist_ok=True)
listing={}
with ZipFile(archive) as release:
    assert release.testzip() is None
    names=[i.filename for i in release.infolist() if not i.is_dir()]
    jars={'kafka-connect-aws-redshift-1.2.12.jar','re2j-1.7.jar','redshift-jdbc42-2.2.2.jar'}
    assert sorted(names)==sorted([dist+'/LICENSE']+[dist+'/lib/'+x for x in jars])
    assert release.read(dist+'/LICENSE')==Path('LICENSE').read_bytes()
    classes={}
    for n in sorted(names):
        data=release.read(n)
        print(n,len(data),sha256(data).hexdigest())
        if n.endswith('.jar'):
            (lib/Path(n).name).write_bytes(data)
            with ZipFile(BytesIO(data)) as jar:
                assert jar.testzip() is None
                for x in jar.namelist():
                    if x.endswith('.class') and 'module-info.class' not in x:
                        assert not x.startswith(('org/apache/kafka/', 'org/slf4j/', 'io/confluent/')), x
                        assert x not in classes, x
                        classes[x]=n
                    if n.endswith('/kafka-connect-aws-redshift-1.2.12.jar'):
                        assert b'io/confluent/connect/aws/redshift' not in jar.read(x)
                        assert b'io.confluent.connect.aws.redshift' not in jar.read(x)
                        print('  ', x)
    print('unique classes',len(classes))
logs=Path(os.environ['A'])/'evidence'
tree=(logs/'build/maven.log').read_text()
assert 'omitted for conflict' not in tree
assert tree.count('DependencyConvergence passed')==4
reports=[et.parse(x).getroot() for x in Path('kafka-connect-aws-redshift/target/surefire-reports').glob('TEST-*.xml')]
totals={k:sum(int(r.attrib[k]) for r in reports) for k in ['tests','errors','failures','skipped']}
assert totals==dict(tests=12,errors=0,failures=0,skipped=0)
print('Surefire',totals)
print('ZIP integrity and inventory OK; 4 modules passed Enforcer; no dependency conflicts')
