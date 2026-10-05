# S3 Source Connector 3.1.9 Evaluate 报告

## 目标

对 SHA-256 为 `8d75f1e59868291fbc8cbd1818a62a0312273e5547b082031a3c6f8beaad2724` 的 Confluent S3 Source Connector 3.1.9 原始 ZIP 建立可复用行为基线与 Maven/JUnit 5/Testcontainers E2E 工程，为后续源码恢复和 Kafka Connect 3.9.1 改写验证提供事实依据。

## 执行概要

- 包来源：Confluent 官方 Hub 发行包；依据见 `evidence/static/package-origin.txt`。
- 原包运行时：`confluentinc/cp-kafka-connect:7.9.6`，独立 Kafka broker 为 `apache/kafka:3.9.1`。
- 外部系统：`minio/minio:RELEASE.2025-05-24T17-08-30Z`，使用一次性本地 bucket 与测试凭据。
- Connector：`io.confluent.connect.s3.source.S3SourceConnector`，动态发现版本为 `3.1.9`。
- 最终命令退出码：`0`；Maven 报告 `Tests run: 11, Failures: 0, Errors: 0, Skipped: 0` 与 `BUILD SUCCESS`。
- 清理结果：`failure_count=0`；Connect、MinIO、Kafka、Testcontainers network 及临时插件解压目录均已清理。
- Evaluate 终态：`SUCCEEDED`，11 个场景全部为 `BASELINE_PASSED`，无 `BLOCKED`、`ORIGINAL_FAILED` 或待处理 issue。

## 关键发现

### 插件结构与加载

发行包没有为 Connector 提供 ServiceLoader 描述文件，Connect 通过插件反射扫描发现 `S3SourceConnector`；`/connector-plugins` 还显示运行时自带的 `SchemaSourceConnector`。GENERIC 模式使用 `GenericS3SourceTask`，RESTORE_BACKUP 模式使用 `RestoreS3SourceTask`。详细字节码、配置和动态加载检查分别见：

- `evidence/static/connector-bytecode.txt`
- `evidence/static/configdef.txt`
- `evidence/static/dynamic-loading.txt`

Connector 最终 ConfigDef 包含 58 个键。GENERIC task 运行时还接收 `earliest`、`files`，worker 动态注入 `task.id`；`s3.credentials.provider.*` 作为 provider 配置前缀透传。敏感 PASSWORD 配置已经在分析输出中标记，evidence 未保存实际凭据。

### 动态行为

GENERIC 模式只扫描默认 `topics/` 根目录，因此基线中的对象 regex 使用完整 `topics/...` 路径。`ByteArrayFormat` 的对象边界是 record 边界：一个包含多行的对象生成一条 Kafka record，并保留换行，而不是逐行拆分。

两 task 分配、task offset 恢复、Connect worker 重启、Kafka 暂停恢复与 MinIO 暂停恢复均通过。malformed JSON 在 `behavior.on.error=ignore` 配置下进入 error topic，后续有效 JSON 仍正常投递；嵌入式 JSON schema version 1/2 及新增可选字段也已验证。

### 改写风险

- `cloud-storage-source-common-3.1.9.jar` 与 `kafka-connect-storage-partitioner-11.2.37.jar` 包含六个同名但字节码不同的 partitioner 类，恢复源码和依赖裁剪时必须明确类来源与 classpath 顺序。
- 原字节码存在对 `org.apache.kafka.common.utils.Utils.join(Object[], String)` 的调用；在 Apache Kafka 3.9.1 rewritten runtime 上会产生 `NoSuchMethodError`，Magic/Optimize 阶段必须消除该兼容性问题。
- 重打包必须保留 AWS、Jackson、Hadoop 等依赖的 `META-INF/services` 资源，不能只复制 class 文件。

证据与依赖分类见 `evidence/static/dependencies.txt`、`outputs/analysis/dependencies.yaml` 和 `outputs/analysis/dynamic-loading.yaml`。

## 11 个行为维度

| 维度 | 场景 | 结果 | 核心观测 |
| --- | --- | --- | --- |
| data_mapping | `s3-source-data-mapping` | BASELINE_PASSED | `alpha` 与四个文件元数据 header |
| task_assignment | `s3-source-task-assignment` | BASELINE_PASSED | 两个 RUNNING task，A/B 对象分别路由 |
| offset_recovery | `s3-source-offset-recovery` | BASELINE_PASSED | task 重启后两条有序记录，零重复 |
| delivery_ordering | `s3-source-delivery-ordering` | BASELINE_PASSED | 多行对象保持为一条 record |
| error_retry_dlq | `s3-source-error-retry-dlq` | BASELINE_PASSED | malformed JSON 进入 error topic，有效 JSON 继续 |
| batching_backpressure | `s3-source-batching-backpressure` | BASELINE_PASSED | batch max 2 下五个对象全部有序投递 |
| schema_evolution | `s3-source-schema-evolution` | BASELINE_PASSED | schema v1/v2 与新增 `label` 字段保留 |
| observability_operations | `s3-source-observability-operations` | BASELINE_PASSED | REST RUNNING 状态及可定位 worker 日志 |
| external_system_recovery | `s3-source-external-system-recovery` | BASELINE_PASSED | MinIO 暂停 3500ms 后恢复投递 |
| connect_worker_recovery | `s3-source-connect-worker-recovery` | BASELINE_PASSED | worker 容器重启后恢复且零重复 |
| kafka_recovery | `s3-source-kafka-recovery` | BASELINE_PASSED | Kafka 暂停 3500ms 后恢复投递 |

本次没有失败、不支持或被环境阻塞的维度。

## 输出与证据索引

- 静态分析：`outputs/analysis/`
- 维度结论：`outputs/dimension-assessment.yaml`
- 全场景目录：`outputs/scenario-catalog.yaml`
- 通过场景基线：`outputs/behavior-baseline.yaml`
- 有界规范化：`outputs/normalization-rules.yaml`
- 原包测试摘要：`outputs/original-test-summary.yaml`
- 可复用测试工程：`outputs/e2e-tests/`
- 原始测试日志：`evidence/environment/original-maven.log`
- 环境、发现与清理证据：`evidence/environment/`
- 每场景结果、Connect 状态与时间线：`evidence/scenarios/<scenario-id>/`

## 下一步建议

Magic 阶段应以本报告的静态风险和全部 11 个基线场景为输入，恢复可读源码并生成 Maven 多模块工程。首次在 rewritten profile 运行前，重点核对 partitioner 重复类的选取、Kafka 3.9.1 `Utils.join` API 兼容性，以及合并后的 ServiceLoader 资源；任何行为偏差应由 E2E 生成结构化 issue，再通过有界 Optimize/E2E 闭环处理。
