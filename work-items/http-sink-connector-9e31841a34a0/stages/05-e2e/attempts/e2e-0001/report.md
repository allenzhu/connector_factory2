# HTTP Sink Connector E2E 报告

本次 attempt 为 `e2e-0001`，使用 Optimize `optimize-0001` 之后的工程和 Apache Kafka Connect 3.9.1 rewritten runtime。测试前以 `mvn -B clean package -DskipTests` 生成 distribution ZIP，并将实际测试的同一 ZIP 保存为 `outputs/tested-artifact.zip`。

## 结果

- 状态：`SUCCEEDED`
- 测试场景：8 个 Evaluate `BASELINE_PASSED` 场景
- Maven 结果：8 tests，0 failures，0 errors，0 skipped
- 插件发现：成功，Connector 和至少一个 Task 启动成功
- ZIP SHA-256：`89b255e2a235e551af30d3946c3797612e214b41831220c927e31add6c241f22`
- 工程指纹：`3c8e6e0f79963653468acc02000de45ae2c81383a2f92715da3536e87e3db62c`

三个 Evaluate `ORIGINAL_FAILED` 场景（`http-batching`、`http-delivery-ordering`、`http-external-recovery`）按门禁要求未运行。

## 运行时与清理

Kafka 和 Connect 均使用 `apache/kafka:3.9.1`。HTTP 模拟器、Kafka、Connect 容器、网络和临时插件解压目录均已停止并删除；工程 Maven `target/`、JAR、class 和临时 ZIP 已清理。清理记录见 `evidence/environment/cleanup.json` 和 `evidence/cleanup/maven-clean.log`。

## 问题

未发现可修复差异，`outputs/issues.yaml` 为空。
