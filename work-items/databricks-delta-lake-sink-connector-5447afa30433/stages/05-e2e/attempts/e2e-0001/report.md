# Databricks Delta Lake Sink 改写插件 E2E

`e2e-0001` 的状态为 `FAILED`。改写插件可被 Apache Connect 3.9.1 发现，Connector 已启动。两个 Task 因默认分区器类型转换失败，1 个场景通过、1 个失败、9 个未执行。

## 运行与产物

基于 `evaluate-0002` 的 11 个冻结场景和 `optimize-0001` 的当前工程。在 Apache Kafka 和 Connect 3.9.1 上执行 `rewritten` 测试，LocalStack 和本地 HTTPS Thrift/Delta Lake 夹具已就绪。Maven 干净构建退出码为 0，运行测试退出码为 1。保留测试所用的同一 ZIP。

- ZIP SHA-256 为 `809a21691c08f1c051ac06a8a71a1c0b08f05f66f5a96e6ff954faa77d24f195`。[ZIP](outputs/tested-artifact.zip) · [构建日志](evidence/build/maven.log)
- 项目指纹为 `8b47838fd168b407be8af8bef8adffee6b89aadc4a7faf8dec467a1d759d0263`。[构建清单](evidence/build/distribution-inventory.txt)
- 5 个测试容器、专用网络、临时夹具镜像、临时解包和 Maven 构建目录均已清理。[清理证据](evidence/cleanup/verified.txt)

## 场景结果

| 场景 | 状态 | 实际结果 |
| --- | --- | --- |
| `delta-initial-write` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-task-assignment` | FAILED | 两个 Task 均为 FAILED。S3SinkTask.newPartitioner 将 DefaultPartitioner 强制转换为 SchemaPartitioner，触发 ClassCastException，未完成分区分配或 JDBC 初始化。 |
| `delta-offset-recovery` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-delivery-ordering` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-error-retry` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-batching-backpressure` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-schema-evolution` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-invalid-address` | PASSED | Connect 返回 HTTP 200，配置错误分别关联 delta.lake.host.name 和 delta.lake.http.path。 |
| `delta-external-recovery` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-worker-recovery` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |
| `delta-kafka-recovery` | NOT_RUN | 链式验证在 Task 启动时停止，本场景的操作及断言未执行。 |

## 首发故障

`E2E-PARTITIONER-CAST-001`。Connector 注册返回 HTTP 201 并进入 RUNNING。两条 Task 调用在第 175 行对默认分区器发生相同的类型转换异常。修复应核对原版字节码，恢复接口类型和装饰器条件，再在新 E2E attempt 验证原有断言。[Task 状态](evidence/scenarios/delta-timeout-Task-start.json) · [完整 Connect 堆栈](evidence/runtime/connect-first-task-failure.log) · [源码定位](evidence/scenarios/delta-task-assignment-source.txt)
