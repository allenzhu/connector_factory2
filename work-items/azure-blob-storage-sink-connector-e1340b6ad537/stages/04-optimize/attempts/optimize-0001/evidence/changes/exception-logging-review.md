# Java 异常日志审查

复核了本次修改涉及的 Java `catch` 与日志调用。所有被修改的异常日志均把 `Throwable` 作为 logger 最后一个参数，例如 TopicPartitionWriter、AzureStorageSinkTask、AzureStorage、BlobStorageOutputStream、AzureCredentialsProvider 和 AzureTokenClient；未发现只记录 `e.getMessage()` 而丢失堆栈的新增或修改日志。`RetryUtils` 的重试警告同样以保存的异常作为最后一个参数。

日志上下文只包含 topic/partition/offset、类名、状态码、重试次数等稳定诊断字段。本次没有新增 token、密码、account key、凭据 payload 或敏感请求体日志。
