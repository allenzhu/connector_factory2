# 本地 Databricks SQL 测试端点

Maven 测试从外部 ZIP 加载插件，经 Connect 运行插件自带的 Databricks JDBC 驱动。本地测试端点在 Docker 网络中通过 HTTPS Thrift 响应会话及 SQL 请求。连接器使用的主机名仅在 Connect 容器内指向测试服务。测试使用生成的本地 CA 和合成凭据。运行需要 Docker、JDK 17 或更新版本，以及支持 `-addext` 的 OpenSSL。

LocalStack 提供 S3 接口。夹具用 PyArrow 读取连接器上传的 Parquet，用 delta-rs 执行 Delta 事务，并将已加载对象路径写入同一次事务的提交元数据。测试通过 Delta 表状态、S3 对象和 Kafka 消费组 offset 断言结果。待测 ZIP、生成证书、暂存对象及 Delta 数据在各次测试独立创建。

SQL 端点覆盖连接器发出的 `CREATE TABLE IF NOT EXISTS … USING DELTA` 和 `COPY INTO … FILEFORMAT = PARQUET PATTERN = 'partition=…'`，并允许注入提交前错误、提交后报错、响应延时。JDBC 测试协议中的结果元数据只覆盖已用请求。实际类型从 Delta 表直接读取。提交后报错由夹具返回带指定标记的 SQL 异常，能测试连接器重试策略和本地文件级幂等。Databricks 的生产调度、权限和服务可用性需要在它的环境中验证。

在项目根目录使用 `mvn -B -pl e2e-tests verify -Dconnector.plugin.zip=/absolute/path/plugin.zip -Dconnector.runtime.profile=rewritten` 验证改写包。Kafka 和 Kafka Connect 均运行于 `apache/kafka:3.9.1`。测试会按 Dockerfile 构建本地端点镜像。需要复用预构建镜像时，可用 `-Dconnector.fixture.image=本地镜像名`。通过 `-Dconnector.evidence.dir=/absolute/path/evidence` 指定证据输出。
