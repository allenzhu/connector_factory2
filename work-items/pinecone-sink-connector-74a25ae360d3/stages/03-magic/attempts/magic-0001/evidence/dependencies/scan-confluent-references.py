"""Read JVM constant pools in memory and record references to shared Confluent classes."""
import io
import json
from pathlib import Path
import re
import struct
import zipfile

ROOT = Path(__file__).resolve().parent
SOURCE = Path('/var/folders/_r/snl3n9j972s_075n9cd7999c0000gn/T/connector-factory2-magic-magic-0001-sdocy2m6/source.zip')
z = zipfile.ZipFile(SOURCE)

def utf8_constants(data):
    n = struct.unpack_from('>H', data, 8)[0]
    p, i = 10, 1
    result = []
    while i < n:
        t = data[p]
        p += 1
        if t == 1:
            size = struct.unpack_from('>H', data, p)[0]
            p += 2
            result.append(data[p:p+size].decode(errors='replace'))
            p += size
        elif t in (3,4,9,10,11,12,17,18):
            p += 4
        elif t in (5,6):
            p += 8
            i += 1
        elif t in (7,8,16,19,20):
            p += 2
        elif t == 15:
            p += 3
        else:
            raise ValueError('Unknown constant pool tag: '+str(t))
        i += 1
    return result

records = []
for path in z.namelist():
    name = Path(path).name
    if not (name.startswith('connect-') or name.startswith('kafka-connect-pinecone')) or not name.endswith('.jar'):
        continue
    jar = zipfile.ZipFile(io.BytesIO(z.read(path)))
    for c in jar.namelist():
        if not c.endswith('.class'):
            continue
        fqcn = c[:-6].replace('/', '.')
        refs = set()
        license_refs = set()
        for value in utf8_constants(jar.read(c)):
            for ref in re.findall(r'io[/.]confluent[/.][A-Za-z0-9_$/\.]+', value):
                ref = ref.replace('/', '.')
                if ref != fqcn:
                    refs.add(ref)
                if '.licens' in ref.lower():
                    license_refs.add(ref)
        records.append({'archive_path':'lib/'+name,'class':fqcn,'references':sorted(refs),'licensing_references':sorted(license_refs)})
(ROOT/'confluent-static-references.json').write_text(json.dumps({'method':'JVM UTF8 constant-pool references; fields/methods/descriptors and reflection literals conservatively included, class self-references omitted.', 'classes':records},indent=2,ensure_ascii=False))
for r in records:
    if 'pinecone' in r['class'] or r['licensing_references']:
        print(json.dumps(r,ensure_ascii=False))
print('connect-utils licensing-reference classes:', sum(bool(r['licensing_references']) for r in records if r['archive_path']=='lib/connect-utils-0.5.0.jar'))
