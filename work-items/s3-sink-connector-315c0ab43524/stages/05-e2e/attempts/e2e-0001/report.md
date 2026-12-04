# E2E 验证报告

本次 `e2e-0001` 使用 Optimize `optimize-0001` 后的项目和 Apache Kafka Connect 3.9.1 `rewritten` profile，执行 Evaluate 行为基线中全部 10 个 `BASELINE_PASSED` 场景。原始失败的 `s3-error-retry-dlq` 未执行。

构建命令为 `mvn -B clean package -DskipE2eTests=true`，随后使用同一个 distribution ZIP 执行 `mvn -B -pl e2e-tests -am verify`。构建、插件发现、Connector 启动和 Task 启动均成功；10/10 场景通过。每个场景的输入操作、REST 状态、对象内容和时间线保存在 `evidence/runtime/scenarios/`。

实际测试 ZIP 已保存为 `outputs/tested-artifact.zip`，SHA-256 为 `845a66eda121731ad547edb8ca719187f6f4f7ef7263be1766a214ad7e25293f`。测试结束后 Testcontainers 清理了 Connect、Kafka、MinIO、网络和临时插件解压目录；项目 `target` 与构建二进制已删除，项目指纹保持 `b5cec64afade077cae42b7eed9504f303141819f30cd372c8e728425b0da0faa`。

无可修复差异，`outputs/issues.yaml` 为空。
