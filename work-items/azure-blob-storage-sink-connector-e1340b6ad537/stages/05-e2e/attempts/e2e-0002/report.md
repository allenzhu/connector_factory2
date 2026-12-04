# Azure Blob Storage Sink Connector E2E 报告

## 结论

- 状态：`FAILED`
- 场景：11 个行为基线场景全部执行，`0 PASSED / 11 FAILED / 0 BLOCKED / 0 NOT_RUN`
- 构建：成功，distribution ZIP 完整
- 插件：已发现，Connector 已启动，Task 未能启动
- 问题：`E2E-AZURE-JVM-MODULE-001`

## 测试范围

本次 attempt 使用项目迁移的 `e2e-tests` 模块，在 Apache Kafka 与 Apache Kafka Connect
3.9.1 的 `rewritten` profile 下执行 Evaluate 中全部 11 个 `BASELINE_PASSED` 场景。测试命令
通过 `connector.plugin.zip` 固定指向本 attempt 的 `outputs/tested-artifact.zip`。

Maven 测试结果为 `Tests run: 11, Failures: 11, Errors: 0, Skipped: 0`，退出码为 1，
总耗时 30 分 27 秒。所有失败均发生在场景行为断言之前的 Task 启动阶段。

## 失败原因

插件发现接口返回 `io.automq.connect.azure.blob.AzureBlobStorageSinkConnector`，各 Connector
REST 状态为 `RUNNING`，但 Task 状态为 `FAILED`。Task 创建 Azure 存储客户端时，
`com.microsoft.rest.v2.Validator` 反射访问 `java.util.HashMap.serialVersionUID`，抛出
`InaccessibleObjectException`。

Apache Kafka 3.9.1 容器实际运行 OpenJDK 21.0.7。实际 Connect 进程命令没有 JVM 模块开放参数，
而 Evaluate 原始夹具显式设置了以下 `KAFKA_OPTS`：

```text
--add-opens=java.base/java.util=ALL-UNNAMED
--add-opens=java.base/java.lang=ALL-UNNAMED
```

因此这是 rewritten E2E 运行时配置差异，影响全部场景，不是单一场景的数据或容差差异。

## 测试产物

- 路径：`outputs/tested-artifact.zip`
- SHA-256：`91ec463688b979f82dc6377212accb948f9a8fe440fe39e8e1b5423d5f8b3889`
- ZIP 完整性：通过
- 项目指纹：`95c64aef3f0d8e8ed35016f293bff30100a45002bc1adb486def75e6ff413293`

测试使用的 ZIP 在运行前复制到 attempt 输出目录，`runtime.json` 中的绝对路径与 SHA-256
均指向该固定文件。测试结束后没有重新构建或替换该 ZIP。

## 关键证据

- `evidence/runtime/maven-e2e.log`：完整 E2E Maven 日志与 11 个失败摘要
- `evidence/runtime/surefire-reports/`：Surefire TXT 与 XML 原始结果
- `evidence/runtime/environment/plugin-discovery.json`：插件发现成功
- `evidence/runtime/environment/apache-runtime-version.txt`：Kafka/Connect 3.9.1 与 OpenJDK 21.0.7
- `evidence/runtime/environment/connect-process-command.txt`：实际 Connect JVM 参数
- `evidence/runtime/jvm-option-comparison.txt`：Evaluate 原夹具与 rewritten 夹具 JVM 参数对比
- `evidence/runtime/environment/connect-worker.log`：完整 Task 异常堆栈
- `evidence/runtime/scenarios/`：11 个场景的 Connector 创建、状态、失败与时间线证据
- `evidence/cleanup/`：容器与 Maven 构建目录清理、指纹和残留扫描结果

## 后续动作

Optimize 应在 rewritten Apache Connect 容器启动配置中恢复上述两个 `--add-opens` 参数，
随后重新执行全部 11 个行为基线场景。本 E2E attempt 未修改源码、POM、测试断言或行为基线。
