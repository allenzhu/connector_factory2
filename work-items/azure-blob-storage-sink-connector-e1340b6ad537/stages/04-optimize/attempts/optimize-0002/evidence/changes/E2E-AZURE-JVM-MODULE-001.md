# E2E-AZURE-JVM-MODULE-001 问题闭环

## 原始观测

失败 E2E `e2e-0002` 的 rewritten Apache Connect 使用 `apache/kafka:3.9.1`，运行时为
OpenJDK 21.0.7。原始 Connect Java 命令没有 `--add-opens`。Task 初始化 Azure Blob SDK
时，`com.microsoft.rest.v2.Validator` 通过反射访问
`java.util.HashMap.serialVersionUID`，抛出
`InaccessibleObjectException: module java.base does not "opens java.util" to unnamed module`。
同一异常出现在 11 个场景，插件发现和 Connector RUNNING 均已成功。

原始观测位置：

- `stages/05-e2e/attempts/e2e-0002/evidence/runtime/environment/connect-process-command.txt`
- `stages/05-e2e/attempts/e2e-0002/evidence/runtime/environment/apache-runtime-version.txt`
- `stages/05-e2e/attempts/e2e-0002/evidence/runtime/environment/connect-worker.log`
- `stages/05-e2e/attempts/e2e-0002/evidence/runtime/surefire-reports/io.automq.connectorfactory.evaluate.AzureBlobStorageSinkE2ETest.txt`
- `stages/05-e2e/attempts/e2e-0002/evidence/runtime/jvm-option-comparison.txt`

`jvm-option-comparison.txt` 证明 Evaluate 已成功的夹具设置了以下两个参数；Evaluate
候选验证还表明只开放 `java.util` 后会继续在 `java.lang.Integer.digits` 失败，因此两个
参数都必须保留。

## 修改

在 `e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/AzureBlobStorageSinkE2ETest.java:775`
的 Apache Connect `GenericContainer` 上恢复：

```text
KAFKA_OPTS=--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED
```

这是测试运行时环境修复，不改变 Connector/Task、动态类名、依赖、场景、断言、超时或容差。

## 修复后验证

- `evidence/compatibility/jvm-option-propagation.log`：源代码包含两个参数且与 Evaluate
  成功配置一致，退出码 0。
- `evidence/build/maven-clean-verify.log`：全模块干净编译成功，退出码 0。
- `evidence/static/openrewrite-format-dry-run.log`：MagicFormatting dry-run 无 patch，退出码 0。
- `evidence/compatibility/dynamic-loading-jshell.log`：distribution ZIP-only 动态入口检查通过，退出码 0。
- `evidence/distribution/distribution-validation.log`：ZIP 完整性和必需类检查通过，退出码 0。

Optimize 按阶段边界没有重新执行完整 11 场景 E2E；下一次 E2E attempt 必须在 Apache
Connect 运行时确认 Connect Java 命令实际包含两个参数并重放全部基线场景。
