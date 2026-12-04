# E2E 基线保护审查

`e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/S3SourceE2ETest.java` 是本次唯一变化的
E2E 测试路径。变化包含 OpenRewrite 空白归一化，以及将 Kafka、MinIO、Connect 三个容器的同一组
fluent 配置从长链改为在同一实例上的顺序调用。

11 个 Evaluate 场景 ID、测试方法、输入数据、Connector 配置、断言、镜像、端口、重试、等待条件、
启动超时和容差均未删除、削弱或扩大。该变化分类为 `ENVIRONMENT_ONLY`，不要求重新验证原始基线。
