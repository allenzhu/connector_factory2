# E2E 基线保护审查

Evaluate 固定的 11 个场景全部保留：

`azure-basic-write`、`azure-batching-backpressure`、`azure-connect-worker-recovery`、
`azure-delivery-ordering`、`azure-error-retry-dlq`、`azure-external-system-recovery`、
`azure-kafka-recovery`、`azure-observability-operations`、`azure-offset-recovery`、
`azure-schema-evolution`、`azure-task-assignment`。

本次唯一的 `e2e-tests` 变化是
`e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/AzureBlobStorageSinkE2ETest.java`：
在 rewritten Apache Connect 容器中恢复 Evaluate 已验证的 `KAFKA_OPTS`。没有修改测试
场景、操作顺序、故障注入、断言、等待时间或数据容差，effect 为 `ENVIRONMENT_ONLY`。

没有删除场景、削弱断言、扩大容差，也不需要重新验证原始插件基线。
