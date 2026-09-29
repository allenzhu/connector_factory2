# Azure Blob Storage Sink Connector Optimize 报告

## 目标与模式

- 工作项：`azure-blob-storage-sink-connector-e1340b6ad537`
- Attempt：`optimize-0002`
- 模式：`repair`
- Magic：`magic-0001`
- 来源 E2E：`e2e-0002`
- 源问题：`E2E-AZURE-JVM-MODULE-001`
- 修改前指纹：`95c64aef3f0d8e8ed35016f293bff30100a45002bc1adb486def75e6ff413293`
- 修改后指纹：`ab94fe4fa094dca4b8c543cac4b0b6e8073b2454a7e9f2da13991485df942a84`

## 执行概要

E2E 失败发生在 rewritten Apache Connect 测试夹具的 JVM 启动配置，而不是连接器业务代码。
`apache/kafka:3.9.1` 使用 OpenJDK 21.0.7；Azure SDK 的旧版 Validator 反射访问
`java.util.HashMap.serialVersionUID` 时因缺少模块开放参数抛出
`InaccessibleObjectException`，导致 11 个场景的 Task 都在初始化阶段失败。原始
`connect-process-command.txt` 没有 `--add-opens`，而 Evaluate 成功夹具同时配置了
`java.util` 和 `java.lang` 两个参数。

本次只修改 `e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/AzureBlobStorageSinkE2ETest.java`，
在 Apache Connect 容器恢复：

```text
--add-opens=java.base/java.util=ALL-UNNAMED
--add-opens=java.base/java.lang=ALL-UNNAMED
```

没有修改 Connector/Task 入口、POM、依赖、distribution 内容或任何行为基线断言。

## 问题与修改映射

| Issue | 状态 | 修改 | 证据 |
| --- | --- | --- | --- |
| `E2E-AZURE-JVM-MODULE-001` | `RESOLVED` | rewritten fixture 的 `KAFKA_OPTS` 恢复两个必要的 module opens | `evidence/changes/E2E-AZURE-JVM-MODULE-001.md`, `evidence/compatibility/jvm-option-propagation.log` |

只开放 `java.util` 的历史候选仍会在 `java.lang.Integer.digits` 失败，因此本次没有删减第二个参数。

## 工程检查

七项强制检查和一个 Connector 专属检查均通过：

- `clean_build`：五模块干净构建成功。
- `dependency_convergence`：Maven Enforcer 依赖收敛通过。
- `formatting`：MagicFormatting dry-run 无 patch；保留 OpenRewrite 已知 warning。
- `unit_tests`：4 个生产单元测试全部通过。
- `static_analysis`：SpotBugs 无 BugInstance、无分析错误。
- `dynamic_loading`：ZIP-only 类加载、构造签名和 `taskClass()` 链接通过，旧入口不可加载。
- `distribution`：173 个 ZIP 条目通过完整性、安全路径、重复项、符号链接和必需类检查。
- `jvm_option_propagation`：rewritten fixture 与 Evaluate 成功配置逐项匹配。

Distribution SHA-256 为
`e3662559aae6caa48fe3e697482b9cc5c81c3dc63a48c4c7e267dd6e77914d8d`。验证后已执行
`mvn -B clean`，项目中没有 `target/`、JAR、class、ZIP 或符号链接。

## 基线保护

Evaluate 的 11 个场景全部保留。唯一 E2E 测试文件变化是运行时环境配置，标记为
`ENVIRONMENT_ONLY`；场景、断言、故障注入、等待时间和容差均未改变。没有删除场景、
削弱断言、扩大容差或要求重新验证基线。详见 `outputs/baseline-guard.yaml` 和
`evidence/changes/baseline-review.md`。

## 输出与下一步

- 精确修改：`outputs/change-set.yaml`
- 问题闭环：`outputs/issue-resolution.yaml`
- 验证摘要：`outputs/verification-summary.yaml`
- 基线保护：`outputs/baseline-guard.yaml`
- 证据索引：`evidence/changes/verification-command-index.md`

Optimize 不执行完整 E2E。下一步应由 `connector-e2e` 在 Apache Kafka Connect 3.9.1
运行时重放全部 11 个行为基线场景，并确认实际 Connect Java 命令包含两个 `--add-opens`。
