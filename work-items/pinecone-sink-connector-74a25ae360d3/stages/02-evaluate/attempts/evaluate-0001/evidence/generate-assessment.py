from pathlib import Path
import json,yaml,shutil
p=Path('/Users/jiezhu/github/connector_factory2/work-items/pinecone-sink-connector-74a25ae360d3/stages/02-evaluate/attempts/evaluate-0001')
cls='io.confluent.connect.pinecone.PineconeSinkConnector'
source='outputs/e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/PineconeSinkE2ETest.java'
sha='74a25ae360d3e6a20833acffcaf9b4b20b5032c551faea1c8fffb1f80826b653'
scenes=[
('mapping-map','data_mapping','schemalessMapping','精确上送 id、float values、namespace；metadata scalar 保持类型、List 按原包转换为字符串；Kafka key/header 不参与向量映射。','已观测 values=[0.25,1.5,-2]，metadata text/number/bool 正确，tags="[a, b]"，gRPC api-key header 存在。'),
('mapping-string-uuid','data_mapping','stringAndGeneratedId','StringConverter 接收 JSON string；缺少 id 时生成符合 UUID 格式的 id，values 和 metadata 保留。','成功上送 values=[0.5,1.0]、text=string-fixture，生成 id 可被 UUID.fromString 解析。'),
('task-assignment','task_assignment','taskAssignment','两个 Kafka 分区、tasks.max=2 时两个 Task RUNNING 并上送两个分区记录。','REST 两个 Task RUNNING，namespace 中两个 id 均存在；worker 日志包含两 Task 的分区分配。'),
('offset-recovery','offset_recovery','committedOffsetSurvivesConnectorRestart','提交 offset=1 后重启 Connector+Task，已确认 id 不重放，新记录提交 offset=2。','before 仅一个成功调用，after 存在；最终消费组 offset=2。'),
('delivery-ordering','delivery_ordering','duplicateIdAndOrdering','同分区先后两个相同 id 的 upsert 保持调用先后顺序，第二个 values 覆盖第一个。','成功调用两次 same-id，最终 values=[0.5]。'),
('error-fail','error_retry_dlq','failPolicyAndTaskRecovery','UNAVAILABLE 与 FAIL 导致 Task FAILED，记录未写入；手动重启后重新投递未提交记录并成功。','先 UNAVAILABLE 后 OK，FAILED 状态含完整 ConnectException/gRPC 栈，重启后 RUNNING 且 offset=1。'),
('error-ignore','error_retry_dlq','ignorePolicyCommitsLostRecord','UNAVAILABLE 与 IGNORE 使 Task 保持 RUNNING、提交 offset=1，原记录未写入。','外部 vectors 不含 discarded，失败 event 保留，消费组 offset=1。'),
('batching-backpressure','batching_backpressure','delayAndBackpressure','max.poll.records=3，九条数据在每次 RPC 1200ms 延迟下每批不超过三条，全部上送且 offset=9。','九条 id 全部存在，各批大小<=3、调用耗时>=1.1s，通用指标 active/send 与最终 offset 符合排空状态。'),
('schema-evolution','schema_evolution','schemaEvolution','JsonConverter schemas.enable=true 时 Struct v1/v2 都可读取 id 和 float array；新增可选字段不污染向量映射。','schema-1 与 schema-2 均上送，extra field 被忽略；未带 metadata 时为 empty Struct。'),
('observability-operations','observability_operations','operationsAndMetricsExposure','Connector/Task RUNNING，HTTPS-only endpoint 验证拒绝 HTTP；完整 JMX 与 REST 探针用于确认自定义指标暴露面。','有效配置 error_count=0；HTTP pinecone.endpoint 被明确拒绝；JMX 采样退出码0，自定义许可/Pinecone bean 缺失，三个指标 endpoint 均404。'),
('external-system-recovery','external_system_recovery','externalSystemRecovery','外部 gRPC 服务暂停1200ms再恢复后，阻塞的同步 RPC 完成且 offset=1。','external-recover 成功上送，恢复后消费组 offset=1。'),
('connect-worker-recovery','connect_worker_recovery','workerRecovery','提交第一条后真实重启 worker 容器，恢复 Connector/Task、消费新记录，不重放已提交记录。','worker-before 成功仅一次、worker-after 存在；恢复状态 RUNNING，offset=2。'),
('kafka-recovery','kafka_recovery','kafkaRecovery','Kafka 容器暂停2000ms后恢复，Task 保持可用，继续消费新记录并保留已提交 offset。','kafka-before 成功仅一次、kafka-after 存在，offset=2；仅验证短时单 broker 暂停恢复，不声称主从切换。'),
('mapping-azure-embeddings','data_mapping','azureOpenAiEmbeddings','Azure mode 用 HTTPS 本地 embeddings API 获得固定 float embedding 后上送 Pinecone，原 value 字段进入 metadata。','真实 Azure SDK 请求到 HTTPS模拟API；values=[0.25,0.5,0.75]，metadata.text=hello-fixture。'),
]
catalog=[]; baseline=[]
for sid,dim,method,expected,actual in scenes:
 r=json.loads((p/f'evidence/scenarios/{sid}/result.json').read_text());assert r['status']=='BASELINE_PASSED'
 evidence=[f'evidence/scenarios/{sid}/result.json',f'evidence/scenarios/{sid}/startup-status.json',f'evidence/scenarios/{sid}/timeline.json','evidence/environment/connect-worker.log']
 if (p/f'evidence/scenarios/{sid}/inputs.jsonl').exists():evidence.insert(1,f'evidence/scenarios/{sid}/inputs.jsonl')
 if sid=='observability-operations':evidence+=['evidence/metrics/http-probes.json','evidence/metrics/summary.json','outputs/analysis/metrics-analysis.md','evidence/static/configdef-dynamic-valid.json']
 catalog.append({'id':sid,'dimension':dim,'status':'BASELINE_PASSED','connector_class':cls,'rationale':'已在与发行来源匹配的 original runtime 和原始 ZIP 上实际通过，依据见测试及场景证据。','test_source':source,'test_method':method,'expected':expected,'actual':actual,'evidence':evidence})
 cfg=json.loads((p/f'evidence/scenarios/{sid}/configuration.json').read_text())
 faults={'error-fail':['一次 gRPC UNAVAILABLE'], 'error-ignore':['一次 gRPC UNAVAILABLE'], 'batching-backpressure':['每次 upsert 响应延迟1200ms'],'external-system-recovery':['模拟器 pause 1200ms / unpause'],'connect-worker-recovery':['Docker restart worker container'],'kafka-recovery':['Kafka pause 2000ms / unpause']}.get(sid,[])
 operations=['创建全新 Kafka topic/Connector/namespace','等待 Connector 和各 Task RUNNING',f'执行 JUnit 方法 {method} 对应的写入、故障与断言','删除 Connector 并清理 runtime 容器/网络']
 baseline.append({'scenario_id':sid,'connector_class':cls,'fixed_configuration':cfg,'environment':{'kafka_version':'3.9.1','runtime_profile':'original','package_origin':'confluent','connect_distribution':'confluent','image':'confluentinc/cp-kafka-connect:7.9.6','external_system':'python:3.12-slim + grpcio:1.70.0 TLS protobuf upsert semantic fixture'},'initial_data':f'evidence/scenarios/{sid}/inputs.jsonl' if (p/f'evidence/scenarios/{sid}/inputs.jsonl').exists() else '无 Kafka 数据；只检查 Connector/Task、ConfigDef、JMX 与 REST 暴露面。','operations':operations,'fault_injection':faults,'expected':expected,'normalization_rules':['generated-uuid'] if sid=='mapping-string-uuid' else [],'tolerance':'UUID 只验证具体格式；其余 payload/metadata/state 精确比较，异步启动和交付在75s/120s有界等待内，延迟至少1.1s。' if sid=='mapping-string-uuid' else '记录内容/外部最终状态精确比较；异步交付75s、启动与重启120s有界等待；延迟场景每个RPC至少1.1s。','actual':actual,'evidence':evidence})
diag='evidence/diagnostic-metadata-list/scenarios/mapping-list-preservation'
a=json.loads((p/diag/'actual.json').read_text());assert a['metadata']['tags']=='[a, b]'
catalog.append({'id':'mapping-list-preservation','dimension':'data_mapping','status':'ORIGINAL_FAILED','connector_class':cls,'rationale':'候选目标为 metadata 字符串数组原样保留，原插件把它转换为字符串，失败已单独重现；此候选目标不纳入改写门禁，改写应保留已确认的原包字符串行为。','test_source':source,'test_method':'metadataListPreservationCandidate','expected':'metadata.tags 保持 JSON/protobuf list ["a","b"]。','actual':'真实 gRPC metadata.tags 为字符串 "[a, b]"；JUnit list-preservation 断言失败，原插件及Task启动正常。','evidence':[diag+'/actual.json',diag+'/failure.json',diag+'/startup-status.json','evidence/environment/maven-metadata-list-diagnostic.log','evidence/diagnostic-metadata-list/environment/connect-worker.log']})
catalog.extend([
{'id':'plugin-native-dlq','dimension':'error_retry_dlq','status':'NOT_APPLICABLE','connector_class':cls,'rationale':'主 Task 没有插件原生 DLQ/ErrorReporter 或自动 RPC retry 机制；FAIL 直接抛 ConnectException，IGNORE/LOG返回。Connect 通用转换/SMT DLQ 不属于本插件的原生行为；上述实际FAIL/IGNORE场景已经覆盖数据面失败策略。','evidence':['evidence/static/io.confluent.connect.pinecone.PineconeSinkTask.txt','evidence/scenarios/error-fail/result.json','evidence/scenarios/error-ignore/result.json']},
{'id':'pinecone-control-plane-search','dimension':'external_system_recovery','status':'NOT_APPLICABLE','connector_class':cls,'rationale':'此 Sink 只调用 VectorService.Upsert，不创建索引、不执行查询/检索或外部控制面恢复，因此服务端搜索、索引管理和云账号故障不属于连接器执行接口；TLS upsert暂停恢复已实测。','evidence':['evidence/static/io.confluent.connect.pinecone.PineconeSinkTask.txt','evidence/scenarios/external-system-recovery/result.json']}
])
assessments={
'data_mapping':'已验证 Map、JSON String、Struct 的 id/values/metadata/namespace 映射，key/header忽略、缺id生成UUID与Azure HTTPS embedding分支。原包 List metadata 转字符串；list保留候选 ORIGINAL_FAILED 不入基线。',
'task_assignment':'tasks.max=2 与两分区时两个Task RUNNING、各分区数据可交付；Connector给各Task相同配置，由worker分配Kafka分区。',
'offset_recovery':'外部确认后提交offset；Connector重启恢复已提交位置，新数据继续交付且先前id无新增成功调用。',
'delivery_ordering':'单分区同id顺序upsert，第二条覆盖第一条；不声称跨分区全局顺序或exactly-once。',
'error_retry_dlq':'FAIL造成Task FAILED，手动重启重放未提交数据；IGNORE记录失败后提交offset，数据丢弃。没有插件原生retry/DLQ，LOG路径仅静态确认。',
'batching_backpressure':'consumer max.poll.records=3限制upsert批次，1200ms同步延迟下九条记录最终排空并提交offset9；通用指标快照及RPC时间线一致。',
'schema_evolution':'Struct v1/v2与新增可选字段可读取，额外字段忽略，无metadata仍成功；未验证任意破坏性schema变更。',
'observability_operations':'有效ConfigDef可验证、HTTP endpoint被拒绝；完整JMX与三个404指标endpoint证明当前未发现自定义指标，详见 outputs/analysis/metrics-analysis.md。Kafka/Connect/JVM通用指标明确排除。',
'external_system_recovery':'模拟器短暂停止响应后在原同步RPC上恢复交付；FAIL/RPC错误策略见独立错误维度；控制面/search不属于该Sink功能。',
'connect_worker_recovery':'原始worker容器真实重启后配置、Task与consumer offset恢复，已提交记录未额外成功写入、新记录正常交付。',
'kafka_recovery':'单broker短时pause/unpause后继续交付，已提交offset保持；没有把短时暂停当作多broker故障转移或长时网络恢复。'
}
for name,data in [
('scenario-catalog.yaml',{'schema_version':1,'scenarios':catalog}),
('behavior-baseline.yaml',{'schema_version':1,'source_zip_sha256':sha,'scenarios':baseline}),
('dimension-assessment.yaml',{'schema_version':1,'dimensions':[{'id':d,'assessment':v,'scenario_ids':[s['id'] for s in catalog if s['dimension']==d]} for d,v in assessments.items()]}),
('normalization-rules.yaml',{'schema_version':1,'rules':[{'id':'generated-uuid','applies_to':'mapping-string-uuid','field':'vectors[0].id','operation':'validate_uuid_format','pattern':'canonical RFC UUID string','rationale':'原包在缺少id时使用UUID.randomUUID；仅校验该字段为UUID，保留values、metadata与其他字段的精确断言。'}]})]:
 (p/'outputs'/name).write_text(yaml.safe_dump(data,allow_unicode=True,sort_keys=False))
command=yaml.safe_load((p/'evidence/environment/execution.yaml').read_text())['command']
summary={'schema_version':1,'status':'SUCCEEDED','summary':'原始 1.1.1 插件在固定 Confluent original runtime 成功发现并启动，14个通过场景覆盖11个维度；1个原包metadata数组保留失败候选及2个不适用场景完成分类，无阻塞。','source_zip_sha256':sha,'test_command':command,'runtime':{'profile':'original','package_origin':'confluent','connect_distribution':'confluent','image':'confluentinc/cp-kafka-connect:7.9.6','kafka_version':'3.9.1','evidence':['evidence/environment/runtime.yaml','evidence/environment/connect-version.json','evidence/environment/execution.yaml']},'plugin':{'discovered':True,'connector_started':True,'task_started':True},'scenario_counts':{'BASELINE_PASSED':14,'NOT_APPLICABLE':2,'ORIGINAL_FAILED':1,'BLOCKED':0},'issues':[],'diagnostic_command':'mvn -B test -Dtest=PineconeSinkE2ETest#metadataListPreservationCandidate -Dconnector.include.original.failed=true -Dconnector.plugin.zip=<runtime>/source.zip -Dconnector.runtime.profile=original -Dconnector.evidence.dir=<attempt>/evidence/diagnostic-metadata-list','diagnostic_exit_code':1,'cleanup_evidence':['evidence/environment/cleanup.json','evidence/diagnostic-metadata-list/environment/cleanup.json']}
(p/'outputs/original-test-summary.yaml').write_text(yaml.safe_dump(summary,allow_unicode=True,sort_keys=False))
contract=p/'outputs/e2e-tests/test-contract.yaml';v=yaml.safe_load(contract.read_text());v['diagnostic_test_command']=summary['diagnostic_command'];v['original_failed_scenarios']=['mapping-list-preservation'];v['diagnostic_enable_property']='connector.include.original.failed';v['not_applicable_scenarios']=['plugin-native-dlq','pinecone-control-plane-search'];v['original_discovery']='exact io.confluent.connect.pinecone.PineconeSinkConnector';v['rewritten_discovery']='exactly one discovered Connector whose class ends with .PineconeSinkConnector';contract.write_text(yaml.safe_dump(v,allow_unicode=True,sort_keys=False))
shutil.copytree(p/'outputs/e2e-tests/target/surefire-reports',p/'evidence/diagnostic-metadata-list/surefire-reports')
(p/'evidence/diagnostic-metadata-list/execution.yaml').write_text(yaml.safe_dump({'schema_version':1,'command':summary['diagnostic_command'],'exit_code':1,'tests':1,'failures':1,'errors':0,'skipped':0,'outcome':'ORIGINAL_FAILED','actual':'metadata.tags stringifies List to "[a, b]" instead of preserving list'},allow_unicode=True,sort_keys=False))
shutil.copy(Path(__file__),p/'evidence/generate-assessment.py')
print('17 catalog scenarios, 14 baseline scenarios, 11 dimensions, ORIGINAL_FAILED reproduced.')
