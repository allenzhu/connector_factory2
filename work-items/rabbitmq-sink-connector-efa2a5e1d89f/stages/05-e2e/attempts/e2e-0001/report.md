# RabbitMQ Sink Connector E2E 报告

## 结论

状态：`SUCCEEDED`。

重写后的 RabbitMQ Sink Connector 在 Apache Kafka 与 Kafka Connect 3.9.1 上通过 Evaluate 冻结的全部 11 个行为基线场景。插件可被发现，Connector 与至少一个 Task 成功启动；场景结果为 11 通过、0 失败、0 阻塞、0 未运行。

## 构建与产物

- 干净构建命令：`mvn -B clean verify`
- 干净构建：成功；单元测试 3/3 通过
- E2E 测试：11/11 通过，0 failure、0 error、0 skip
- 实际测试 ZIP：`outputs/tested-artifact.zip`
- SHA-256：`8ed5399bf7e1b892f388c7bb7c6b425de5b6c10296fad31e56afb80edfab7816`
- ZIP 完整性：通过

## 运行时

- profile：`rewritten`
- Kafka：3.9.1
- Kafka Connect：Apache 3.9.1
- RabbitMQ：3.13.7-management
- 插件发现、Connector 启动和 Task 启动检查均通过

## 清理与指纹

Testcontainers 创建的 Connect、Kafka、RabbitMQ 容器及网络均已移除，临时插件解压目录已删除，清理失败数为 0。Maven `target/` 已全部删除，项目内未残留 JAR、class 或临时 ZIP。

清理后项目指纹仍为 `e4fa084d33b3065b82f7c66fe6e5b6be2c8effea1d959e5f3cc88197ab3a2e70`，与 prepare 冻结值一致。

## 人工动作

无需人工动作。
