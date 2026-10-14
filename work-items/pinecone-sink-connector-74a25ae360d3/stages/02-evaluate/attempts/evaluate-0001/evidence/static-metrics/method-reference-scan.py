#!/usr/bin/env python3
"""Read-only JAR constant-pool Methodref/InterfaceMethodref scanner."""
import argparse, json, pathlib, re, struct, zipfile

def refs(data):
    count = struct.unpack_from('>H', data, 8)[0]
    pool = [None] * count
    pos, i = 10, 1
    while i < count:
        tag = data[pos]; pos += 1
        if tag == 1:
            size = struct.unpack_from('>H', data, pos)[0]; pos += 2
            pool[i] = (tag, data[pos:pos+size].decode('utf-8','replace')); pos += size
        elif tag in (7, 8, 16, 19, 20):
            pool[i] = (tag, struct.unpack_from('>H', data, pos)[0]); pos += 2
        elif tag in (9, 10, 11, 12, 17, 18):
            pool[i] = (tag, *struct.unpack_from('>HH', data, pos)); pos += 4
        elif tag in (3, 4): pos += 4
        elif tag in (5, 6): pos += 8; i += 1
        elif tag == 15: pos += 3
        else: raise ValueError(tag)
        i += 1
    result = []
    for entry in pool:
        if entry and entry[0] in (10, 11):
            owner = pool[pool[entry[1]][1]][1]
            nat = pool[entry[2]]
            result.append(owner + '.' + pool[nat[1]][1] + pool[nat[2]][1])
    return result

arg = argparse.ArgumentParser()
arg.add_argument('--lib', type=pathlib.Path, required=True)
arg.add_argument('--output', type=pathlib.Path, required=True)
args = arg.parse_args()
metrics = re.compile(r'^(javax/management/|org/apache/kafka/common/metrics/|com/yammer/metrics/|com/codahale/metrics/|io/micrometer/|io/opentelemetry/|io/prometheus/|com/azure/core/util/metrics/)')
dynamic = re.compile(r'^(java/lang/Class\.(forName|newInstance|getDeclared|.*Method|.*Field|.*Constructor)|java/lang/ClassLoader\.(loadClass|findClass|getResource)|java/util/ServiceLoader\.|java/lang/reflect/|java/lang/System\.(load|loadLibrary))')
found_metrics, found_dynamic = [], []
for jar in sorted(args.lib.glob('*.jar')):
    with zipfile.ZipFile(jar) as z:
        for name in z.namelist():
            if not name.endswith('.class'): continue
            methods = refs(z.read(name))
            for pattern, result in ((metrics, found_metrics), (dynamic, found_dynamic)):
                match = sorted(set(x for x in methods if pattern.search(x)))
                if match:
                    result.append({'jar':jar.name,'class':name[:-6].replace('/','.'),'method_references':match})
args.output.mkdir(parents=True, exist_ok=True)
for name, result in (('metrics-method-references.json',found_metrics),('dynamic-method-references.json',found_dynamic)):
    (args.output/name).write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps({'metric_ref_classes':len(found_metrics),'dynamic_ref_classes':len(found_dynamic)}))
