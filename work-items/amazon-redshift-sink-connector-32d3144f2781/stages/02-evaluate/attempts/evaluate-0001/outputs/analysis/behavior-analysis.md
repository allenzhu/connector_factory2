# Amazon Redshift Sink 行为分析

## 入口与配置

Confluent Hub 原始包及插件 Manifest 确认版本为 1.2.12，主 JAR 含 kafka-connect-jdbc 10.8.14 的重定位代码。包内存在 JDBC Source 相关复用类，Connect 只将 RedshiftSinkConnector 暴露为该插件的 Sink。入口由反射扫描发现，未提供 SinkConnector 服务声明。taskClass() 返回 RedshiftSinkTask，任务再调用 JdbcSinkTask。证据见 evidence/static/manifest.json、inventory.json、bytecode.txt 和 evidence/run7/plugins.json、worker1.log。

直接执行 ConfigDef 与 PUT /connector-plugins/{class}/config/validate 交叉核对 33 个插件配置项。四个必填连接字段是域名、库名、用户、密码，端口默认 5439。原插件还要求许可主题 bootstrap servers。本次采用镜像自带授权组件正常启动，使用隔离 Kafka 的默认评估流程。原镜像脚本的默认类路径漏掉授权与序列化类，run3 和 run4 的 task-start-state.json 记录了异常。测试工程仅在 original 分支加载镜像自带目录中的对应 JAR，原 ZIP 字节保持不变。运行时数据库密码、证书及密钥均在测试过程中生成，数据库账号仅位于本地临时容器。

## 迁移风险

- 主类配置通过 JdbcSinkConfig 间接初始化 JdbcSourceConnectorConfig。缺少 RE2/J 时 ConfigDef 抛出 NoClassDefFoundError。Apache Kafka 3.9.1 镜像的 /opt/kafka/libs 未发现该库，建议在保留该加载路径时显式引入公开依赖 com.google.re2j:re2j:1.7。evidence/static/re2j.txt 记录有无依赖的对照，configdef.txt 为补齐依赖后的实际结果。
- 连接配置透传到 JDBC 层，方言通过 ServiceLoader 选择，凭据提供器通过 CLASS 配置选择。方言描述符与 12 个 Provider 实现及类名需成套核对，驱动保持 java.sql.Driver 的服务声明。见 evidence/static/services.json 和 evidence/metrics/javap.txt。
- 版本资源、方言服务加载、自动加列、批写 SQL、单分区提交位置与重试是关键回归点。原 JDBC URL 开启 reWriteBatchedInserts，并将 reWriteBatchedInsertsSize 设为 batch.size 的最高有效二进制位对应值。实际采用 batch.size=2，postgres.log 的首批 INSERT 为 2、2、1 行。DDL 实际执行 ADD "score" INT NULL。
- 同步 SQL 故障在 worker 日志中包含合成记录的 SQL 参数。真实部署涉及敏感数据时应核查日志脱敏，测试和报告只保留本地合成数据。本次使用的输入没有客户数据。

## 动态验证边界

JUnit 5 的 RedshiftTest.redshiftContract 驱动 11 个可定位的断言场景。Kafka 3.9.1 KRaft、Connect 7.9.6-ccs、PostgreSQL 16.4 通过 Testcontainers 在独立网络运行。插件路径只读挂载，broker、数据库写入 tmpfs，结束后关闭容器与网络。原包两次完整验证见 evidence/run6、run7，最终断言以 run7 为准。目录包含服务日志、配置审查、输入 JSONL、DDL、数据库终态、任务和 offset 快照、命令、时间线及退出码。

夹具不替换连接器或驱动。fixture.Gateway 在 worker 环回接口完成 TLS 协商，筛除 PostgreSQL 不支持的 Redshift 启动扩展。对 public.events 的 JDBC getColumns 专有查询转用 information_schema.columns 派生的 local_catalog，getTables 的 SELECT 别名条件转为原字段，外部 schema 视图为空。原始驱动此前查询 svv_external_schemas 的失败见 evidence/run5/postgres.log。其余 SQL、认证、权限检查、写入、主键元数据检查、ALTER、事务、锁及错误均交给 PostgreSQL 处理。Java 测试中查询表、序列、约束和提交进度以核实结果，未预填测试输出。

单分区依次写入 16 条 Struct，第 2 条含空字段，第 6 条新增可空字段，第 7 条触发一次事务异常，第 8 条遭遇临时 CHECK 拒绝。重建 worker 后续写，单 broker 暂停 5 秒后确认可用，最后使用 10 秒表锁观察 6 条在途数据。最终表与 offset 均为 16，见 evidence/run7/final.txt、batch-backpressure-offsets.json 和 timeline.log。

本次结果仅覆盖已有普通表上的插入、可空加列、合成故障及恢复场景。未使用 AWS Redshift，不推断 IAM、专有类型、系统表一致性、分布键、排序键、云上性能、跨分区顺序、DLQ、upsert 或任意宕机时刻的交付保证。测试按 offset 已提交后重启，不能证明 exactly-once。
