# Amazon Redshift Sink 1.2.12 端到端验证

**e2e-0001 · SUCCEEDED**　改写 ZIP 在 Apache Kafka 和 Kafka Connect 3.9.1 上通过全部 11 个基线场景。按序写入 16 行，events-0 提交位置为 16。

## 工程和环境

本次以 `evaluate-0001` 的行为基线、场景目录及规范化规则为准，使用 `magic-0001` 迁移的测试与 `optimize-0001` 的当前工程。未修改源码、POM、断言或容差。JDK 17 下执行 [Maven 干净构建](evidence/build/maven.log)，12 项单测全部通过。打包时测试模块仅编译，随后仅对该模块执行 [rewritten 测试命令](evidence/runtime/command.txt)，一次 JUnit 集成测试在同一隔离环境串行检查 11 个场景，用时 62.28 秒，无跳过、失败或错误。见 [Surefire 结果](evidence/runtime/fixture.RedshiftTest.txt) 和 [时间线](evidence/runtime/timeline.log)。

[Apache Kafka 3.9.1](evidence/runtime/broker.log) 和 [Connect 3.9.1](evidence/runtime/version.json) 使用同一版本的官方镜像。REST [发现](evidence/runtime/plugins.json) `io.automq.connect.aws.redshift.RedshiftSinkConnector`，版本为 1.2.12。配置校验错误数为 0，发送数据之前已确认 [Connector 和唯一 Task 0 均处于 RUNNING](evidence/runtime/task-start-state.json)。业务配置与原始基线一致，包括批大小 2、最多重试 5 次、间隔 3000 毫秒和自动加列。授权主题设置按迁移契约移除，数据库密码运行时生成并脱敏，数据为合成输入。

## 验证结果

| 场景及证据 | 结果 | 实际观测 |
|---|---|---|
| [record-mapping](evidence/scenarios/record-mapping/result.json) | 通过 | 前 5 行 id、title 与输入逐项相符，第二行经 IS NULL 查询确认。 |
| [task-start](evidence/scenarios/task-start/result.json) | 通过 | Connector 和唯一 Task 0 处于 RUNNING，events-0 提交位置为 5。 |
| [offset-resume](evidence/scenarios/offset-resume/result.json) | 通过 | 替换 worker 前后提交位置由 8 推进至 9，按 seq 查询仅有 id 1 至 9。 |
| [partition-order](evidence/scenarios/partition-order/result.json) | 通过 | 按 seq 查询结果与发送顺序一致，首批 1 至 5，全量 1 至 16。 |
| [transient-retry](evidence/scenarios/transient-retry/result.json) | 通过 | 第 7 条首次写入触发一次性异常，重试计数为 2，id 7 仅落库一次。 |
| [batch-backpressure](evidence/scenarios/batch-backpressure/result.json) | 通过 | 首批存在双行 INSERT。锁期间 10 行，在途记录数为 6，解锁后归零，最终 16 行且 offset 为 16。 |
| [add-column](evidence/scenarios/add-column/result.json) | 通过 | score 列为可空 integer，旧 5 行均为空，第 6 行为 60。 |
| [monitoring](evidence/scenarios/monitoring/result.json) | 通过 | REST 发现 Sink 1.2.12，Task 0 运行中，JMX 检出 Connect 通用 sink-task-metrics。 |
| [database-recovery](evidence/scenarios/database-recovery/result.json) | 通过 | CHECK 约束拒绝写入时 id 8 为 0 行，移除约束后只出现一次，提交位置为 8。 |
| [worker-restart](evidence/scenarios/worker-restart/result.json) | 通过 | 原 worker 被移除后另一个容器接管同一组的 Task 0，恢复 RUNNING 并完成第 9 条写入。 |
| [broker-resume](evidence/scenarios/broker-resume/result.json) | 通过 | 单 broker 暂停 5 秒再恢复，第 10 条写入成功，表内有 10 行，提交位置为 10。 |

各场景记录保留共享时间线、相关输入、状态与查询输出的索引。提交进度以实际采样点 5、8、9、10、16 为准。配置和数据由同一隔离集群顺序复用。规范化规则为空，行序、值和提交位置精确比较。完整结果见 [测试汇总](outputs/test-summary.yaml) 和 [最终查询](evidence/runtime/final.txt)。

## 产物和清理

- [实际测试 ZIP](outputs/tested-artifact.zip) 的 [SHA-256](outputs/tested-artifact.zip.sha256) 为 `d695862261ba3b9859bc79e3c12abe30d373f1ec4da34d1ada44a01296e93111`。运行期间已[逐字节核对](evidence/build/verified-mount.json)测试解压目录和 ZIP 的全部文件，测试后再次校验并复制同一文件，未重新构建。
- 项目指纹为 `017bda1b7e9c8e24b66adf11ed3a5e22c5e1a789980fb0947962acd0e10012cb`，[测试后复算](evidence/cleanup/project-after.json)与输入一致。Maven 构建目录和[临时运行目录](evidence/cleanup/runtime-cleanup.json)已清理。[Docker 容器、网络和卷清单](evidence/cleanup/docker-delta.txt)前后无增减。

## 范围

本次验证限定单分区、单 Task、PostgreSQL 16.4 与本地 TLS、启动参数和目录查询适配器。真实执行写入、表结构修改、约束、重试和锁等待。未访问 AWS Redshift，未验证 IAM、分布键、排序键、多 Task、多分区或 DLQ。worker 在 offset 8 提交后替换，未覆盖其他崩溃时点。未发现需要人工处理的问题。
