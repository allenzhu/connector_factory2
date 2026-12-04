# JDBC Connector E2E 报告

## 结论

本次 `e2e-0001` 在 Apache Kafka/Kafka Connect 3.9.1 `rewritten` runtime 中完成干净构建、
同一 distribution ZIP 的测试和插件启动 smoke。插件发现成功，source/sink Connector 与各自
一个 Task 均进入 `RUNNING`；但迁移后的 `e2e-tests` 只包含两个 ZIP/manifest contract test，
Evaluate 的其余七个 `BASELINE_PASSED` 场景没有可执行测试，因此结果为 `FAILED`。

## 执行结果

- 构建：`mvn -B clean package -DskipTests`，退出码 0。
- rewritten 测试：`mvn -B -pl e2e-tests -am verify ...`，Surefire 为 2 tests、0 failures、0 errors、0 skipped。
- 插件发现：`JdbcSinkConnector` 与 `JdbcSourceConnector` 均可发现。
- 启动门禁：source/sink Connector 与 Task 均为 `RUNNING`。
- 实际测试 ZIP：`outputs/tested-artifact.zip`。
- ZIP SHA-256：`4da9b6ead2df9ce8bc584fff3205cdf78df9f9b8fe845e8bd25de31dc9d4952a`。
- 项目指纹：`17b6bcd7acd5327218871b35ce3e691155ef467287c8262a11e5edfc873cf8cb`，清理后不变。

`source-basic-record` 和 `sink-auto-create` 有实际 runtime 记录、schema、状态和 SQLite
结果证据；`task-assignment`、`offset-recovery`、`batching-backpressure`、`schema-evolution`、
`observability-operations`、`connect-worker-recovery`、`kafka-recovery` 均明确标记 `NOT_RUN`，
没有通过减少场景或放宽断言制造成功。

## 关键证据

- `evidence/build/maven-clean-package.log`、`distribution-integrity.log`、`distribution-contents.txt`：构建与 ZIP 完整性。
- `evidence/runtime/maven-e2e.log`、`surefire/`：实际 Maven/Surefire 结果。
- `evidence/runtime/plugin-discovery.json`、`connect-version.json`、`connect-worker-final.log`、`kafka.log`：3.9.1 runtime 和启动证据。
- `evidence/scenarios/source-basic-record/`、`sink-auto-create/`：两个实际 smoke 场景的输入/输出。
- `evidence/scenarios/*/not-run.txt`：七个缺失场景的结构化未执行说明。
- `evidence/cleanup/`：容器、网络、runtime、Maven target、二进制和指纹清理审计。

## 后续动作

Optimize 应消费 `outputs/issues.yaml`，补齐七个 rewritten Testcontainers 行为场景（包括
offset、批处理、schema 演进、运维、worker/Kafka recovery），然后重新运行 E2E；本次未修改
源码、POM、测试断言或 Evaluate 行为基线。
