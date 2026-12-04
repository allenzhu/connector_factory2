"""Read source ZIP, record metadata and public repository resolution without retaining binaries."""
import concurrent.futures
import datetime
import hashlib
import io
import json
from pathlib import Path
import urllib.request
import urllib.error
import zipfile
import yaml

ROOT = Path(__file__).resolve().parent
WORK = ROOT.parents[5]
SOURCE = Path('/var/folders/_r/snl3n9j972s_075n9cd7999c0000gn/T/connector-factory2-magic-magic-0001-sdocy2m6/source.zip')
ZIP = zipfile.ZipFile(SOURCE)
ANALYSIS = yaml.safe_load((WORK / 'stages/02-evaluate/attempts/evaluate-0001/outputs/analysis/dependencies.yaml').read_text())
REPOSITORIES = {'maven_central': 'https://repo.maven.apache.org/maven2', 'confluent_public': 'https://packages.confluent.io/maven'}
EXTRA = {
    'asm': 'org.ow2.asm:asm:9.3',
    'checker-qual': 'org.checkerframework:checker-qual:3.33.0',
    'conscrypt-openjdk-uber': 'org.conscrypt:conscrypt-openjdk-uber:2.5.2',
    'jna': 'net.java.dev.jna:jna:5.13.0',
    'jna-platform': 'net.java.dev.jna:jna-platform:5.13.0',
    'kotlin-stdlib': 'org.jetbrains.kotlin:kotlin-stdlib:1.8.21',
    'kotlin-stdlib-common': 'org.jetbrains.kotlin:kotlin-stdlib-common:1.9.10',
    'kotlin-stdlib-jdk7': 'org.jetbrains.kotlin:kotlin-stdlib-jdk7:1.8.21',
    'kotlin-stdlib-jdk8': 'org.jetbrains.kotlin:kotlin-stdlib-jdk8:1.8.21',
    'logging-interceptor': 'com.squareup.okhttp3:logging-interceptor:4.12.0',
    'okhttp': 'com.squareup.okhttp3:okhttp:4.12.0',
    'okio': 'com.squareup.okio:okio:3.6.0',
    'okio-jvm': 'com.squareup.okio:okio-jvm:3.6.0',
    'opencensus-api': 'io.opencensus:opencensus-api:0.28.0',
    'opencensus-contrib-http-util': 'io.opencensus:opencensus-contrib-http-util:0.28.0',
    'opencensus-proto': 'io.opencensus:opencensus-proto:0.2.0',
    'perfmark-api': 'io.perfmark:perfmark-api:0.26.0',
    'pinecone-client': 'io.pinecone:pinecone-client:1.0.0',
    'protobuf-java': 'com.google.protobuf:protobuf-java:3.25.5',
    'protobuf-java-util': 'com.google.protobuf:protobuf-java-util:3.25.5',
    're2j': 'com.google.re2j:re2j:1.7',
    'reactive-streams': 'org.reactivestreams:reactive-streams:1.0.4',
    'reactor-core': 'io.projectreactor:reactor-core:3.4.41',
    'reactor-netty-core': 'io.projectreactor.netty:reactor-netty-core:1.0.48',
    'reactor-netty-http': 'io.projectreactor.netty:reactor-netty-http:1.0.48',
    'netty-common': 'io.netty:netty-common:4.1.118.Final',
    'nimbus-jose-jwt': 'com.nimbusds:nimbus-jose-jwt:9.40',
}

def properties(text):
    return {k.strip(): v.strip() for line in text.splitlines() if not line.startswith('#') and '=' in line for k,v in [line.split('=',1)]}

def manifest(text):
    unfolded = text.replace('\r\n ', '').replace('\n ', '')
    return {k: v.strip() for line in unfolded.splitlines() if ': ' in line for k,v in [line.split(': ',1)]}

metadata = []
for path in ZIP.namelist():
    if not path.endswith('.jar'):
        continue
    data = ZIP.read(path)
    jar = zipfile.ZipFile(io.BytesIO(data))
    pom_properties = {p: properties(jar.read(p).decode(errors='replace')) for p in jar.namelist() if p.endswith('pom.properties')}
    mf = manifest(jar.read('META-INF/MANIFEST.MF').decode(errors='replace')) if 'META-INF/MANIFEST.MF' in jar.namelist() else {}
    row = {'archive_path': 'lib/' + Path(path).name, 'sha256': hashlib.sha256(data).hexdigest(), 'pom_properties': pom_properties, 'manifest': mf, 'classes': [p[:-6].replace('/', '.') for p in jar.namelist() if p.endswith('.class')], 'services': {p:jar.read(p).decode(errors='replace') for p in jar.namelist() if p.startswith('META-INF/services/') and not p.endswith('/')}}
    if Path(path).name == 'kafka-connect-pinecone-sink-1.1.1.jar':
        for p in jar.namelist():
            if p.endswith('/pom.xml'):
                (ROOT/'original-plugin-pom.xml.txt').write_text(jar.read(p).decode(errors='replace'))
    metadata.append(row)
(ROOT/'jar-metadata.json').write_text(json.dumps(metadata, indent=2, ensure_ascii=False))
meta = {x['archive_path']: x for x in metadata}

def fetch(url, method='HEAD'):
    request = urllib.request.Request(url, method=method, headers={'User-Agent':'connector-factory2-magic-dependency-audit/1'})
    try:
        with urllib.request.urlopen(request, timeout=30) as r:
            record = {'url': url, 'method':method, 'http_status':r.status, 'content_type':r.headers.get('Content-Type'), 'content_length':r.headers.get('Content-Length'), 'result':'available'}
            if method == 'GET':
                data = r.read()
                record.update({'sha256':hashlib.sha256(data).hexdigest(), 'bytes':len(data)})
                if url.endswith('.pom'):
                    record['pom_text'] = data.decode(errors='replace')
            return record
    except urllib.error.HTTPError as e:
        return {'url':url, 'method':method, 'http_status':e.code, 'result':'unavailable' if e.code == 404 else 'repository_error'}
    except Exception as e:
        return {'url':url, 'method':method, 'result':'network_error', 'error':repr(e)}

def probe(row):
    path = row['archive_path']
    if path not in meta:
        return {'archive_path':path, 'status':'worker_provided', 'evaluate_classification':row['classification'], 'coordinates':row.get('coordinates')}
    name = Path(path).name
    coords = row['coordinates'] if row['coordinates'] != 'unknown' else None
    source = 'embedded_pom_properties' if coords else 'evaluate_manifest_candidate'
    if not coords and row['coordinate_candidates']:
        coords = row['coordinate_candidates'][0]
    for basename, candidate in EXTRA.items():
        artifact, version = candidate.split(':')[1:]
        if name == artifact+'-'+version+'.jar':
            if not coords:
                source = 'original_plugin_pom' if basename == 'pinecone-client' else 'manifest_and_class_content_candidate_validated_by_public_bytes'
            coords = candidate
    if not coords:
        return {'archive_path':path, 'evaluate_classification':row['classification'], 'status':'no_candidate', 'note':'仅许可专用 JAR 无可靠坐标，不作为私有通用依赖。'}
    g,a,v = coords.split(':')
    classifier = name[len(a+'-'+v):-4].lstrip('-') if name.startswith(a+'-'+v) else ''
    result = {'archive_path':path, 'coordinate_candidate':coords, 'classifier':classifier, 'candidate_source':source, 'evaluate_classification':row['classification'], 'original_sha256':meta[path]['sha256'], 'repositories':{}}
    for repo, base in REPOSITORIES.items():
        stem = '/'.join([base,g.replace('.','/'),a,v,a+'-'+v])
        pom = fetch(stem+'.pom')
        jarurl = stem + ('-'+classifier if classifier else '') + '.jar'
        jar = fetch(jarurl)
        if pom['result']=='available' and jar['result']=='available':
            pom = fetch(stem+'.pom', 'GET')
            jar = fetch(jarurl, 'GET')
            jar['original_bytes_match'] = jar.get('sha256') == meta[path]['sha256']
        result['repositories'][repo] = {'pom':pom, 'jar':jar}
    available = [repo for repo, details in result['repositories'].items() if details['pom']['result']=='available' and details['jar']['result']=='available']
    unavailable = all(details['pom']['result']=='unavailable' and details['jar']['result']=='unavailable' for details in result['repositories'].values())
    result['status'] = 'available' if available else 'unavailable' if unavailable else 'inconclusive'
    result['resolved_repositories'] = available
    (ROOT / (name + '.public-resolution.json')).write_text(json.dumps(result, indent=2, ensure_ascii=False))
    print(path, result['status'], coords, available, flush=True)
    return result

with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
    results = list(pool.map(probe, ANALYSIS['dependencies']))
output = {'schema_version':1, 'checked_at':datetime.datetime.now(datetime.timezone.utc).isoformat(), 'repository_policy':'404 仅代表该 URL 无公开产物；网络、认证和临时错误均不判 unavailable。公共坐标对比原 ZIP JAR SHA-256。', 'dependencies':results}
(ROOT/'public-resolution.json').write_text(json.dumps(output, indent=2, ensure_ascii=False))
for x in results:
    print(x['archive_path'], x['status'], x.get('coordinate_candidate'), x.get('resolved_repositories'))
