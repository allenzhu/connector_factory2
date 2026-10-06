# Magic 阶段报告

## 结果

Magic attempt `magic-0001` 已完成并通过提交契约校验准备。源码恢复、私有依赖收敛、包名迁移、E2E 基线迁移和干净构建均有对应证据；下一阶段应由编排器启动 initial Optimize。

## 源码与依赖

插件入口 `io.confluent.connect.http.HttpSinkConnector` 与 `HttpSinkTask` 已恢复为 `io.automq.connect.http`。Reporter、formatter API/JSON/String 和 connect-utils 的实际运行路径已源码化并并入 `kafka-connect-http` module；License 专用扩展被移除。公共依赖使用 Maven Central 坐标，最终 ZIP 不携带原始私有 JAR。

## 构建与归一化

执行了固定的 OpenRewrite 6.46.1 `runNoFork` 命令，recipe 顺序为 RemoveUnusedImports 后 AutoFormat，解析失败数为 0。随后执行 `mvn -B clean package -DskipTests`，构建成功并捕获最终 ZIP 清单及 SHA-256 `032baf96ddbfacc763fcbf00e1eca5d6c6752873715b7cd3f6f9c89abe83609b`；清单收集后清理了所有 Maven target 和二进制产物。

## E2E 迁移边界

Evaluate 中 8 个 `BASELINE_PASSED` 场景逐项迁入测试工程，测试只允许 rewritten profile，并使用 Apache Kafka Connect 3.9.1。3 个 `ORIGINAL_FAILED` 场景仍作为历史行为证据保留，未加入 Magic 基线。attempt 中已有 rewritten 运行证据用于追溯；最终工程在后续 E2E 阶段会重新构建并测试同一项目指纹。

## 风险与下一步

本阶段不判断改写工程是否已通过全部行为测试；请先运行 initial Optimize，再由 E2E 阶段执行全部基线场景。未发现需要人工决策的依赖或兼容性问题。
