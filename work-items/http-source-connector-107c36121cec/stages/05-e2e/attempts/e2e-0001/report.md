# HTTP Source Connector E2E 报告

## 结论

E2E `e2e-0001` 在改写后的项目上使用 Apache Kafka / Kafka Connect 3.9.1
`rewritten` runtime 完成了 Evaluate `evaluate-0001` 定义的全部 11 个
`BASELINE_PASSED` 场景。Maven 测试结果为 `Tests run: 11, Failures: 0, Errors: 0,
Skipped: 0`，最终状态为 `SUCCEEDED`。

## 输入与构建

- Magic：`magic-0001`
- Optimize：`optimize-0001`（成功且项目指纹匹配）
- Evaluate：`evaluate-0001`
- 项目指纹（测试前与测试后）：`e71d24bfb792e97f368ad7544b398bc35eae592ea6d55772c1b085ff49f866c6`
- 干净构建：`mvn -B clean verify -DskipTests`，退出码 0
- 测试命令：`mvn -B -pl e2e-tests -am verify`，并传入 `connector.runtime.profile=rewritten`
  与实际测试 ZIP 路径

构建日志、ZIP 清单、Connect 版本、插件发现和运行时信息保存在 `evidence/`。
实际测试的 distribution ZIP 已保存为 `outputs/tested-artifact.zip`，SHA-256 为
`98a0745002807de2d7faedd6d7def9b95481c9320960bd7efc087b831da2123c`。

## 场景结果

数据映射、Task 分配、offset 恢复、交付顺序、HTTP 错误重试、批处理背压、schema
演进、可观测性、HTTP 外部系统恢复、Connect worker 恢复和 Kafka 恢复共 11 个场景
全部通过。每个场景的请求、状态、记录和时间线证据位于
`evidence/scenarios/<scenario-id>/`。

## 清理与范围

测试结束后 Connect、HTTP fixture、Kafka、网络和临时插件解压目录均已停止并删除，
`evidence/environment/cleanup.json` 的 `failure_count` 为 0。Maven `target/`、JAR
和 class 已删除；项目指纹回算未变化。该 attempt 未运行 Optimize repair，也未运行
Publish。
