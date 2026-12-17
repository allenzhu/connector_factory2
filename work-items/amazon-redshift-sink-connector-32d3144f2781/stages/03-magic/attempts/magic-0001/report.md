# Amazon Redshift Sink 1.2.12 工程恢复

Magic 尝试 `magic-0001` 以 `evaluate-0001` 为基线。已生成三模块 Maven 工程，JDK 17 干净构建、5 项单元测试及独立加载探针均通过。11 个原包测试场景已迁入工程，仍需在后续 E2E 阶段验证新 ZIP。

## 模块和源码范围

- `kafka-connect-aws-redshift` 保留原插件和内嵌 JDBC 10.8.14 的 82 个 Java 实现文件。原包的空 package-info 未生成。另在同一模块实现 4 个共用工具源文件，覆盖版本、配置键、校验流程及校验结果。主包和工具均从 `io.confluent` 迁入 `io.automq`。参见[类映射](outputs/analysis/decompilation.yaml)和[恢复命令](evidence/decompilation/commands.txt)。
- `distribution` 通过 Maven Assembly 生成 ZIP，含源码构建的 JAR、Redshift JDBC 2.2.2、RE2/J 1.7 及工程 LICENSE。Connect API、Kafka 客户端和 SLF4J 由 worker 提供。原包内嵌 JDBC 的 Oracle 方言另需可选编译依赖 ojdbc8，未打入 Redshift 包。独立探针在没有 Oracle 驱动时可注册全部 12 个方言。未验收 Oracle 写入。参见[内容清单](evidence/build/distribution-contents.txt)和[依赖说明](evidence/dependencies/usage.txt)。
- `e2e-tests` 只执行 Apache Kafka 与 Connect 3.9.1 的 rewritten 分支。保持原夹具、输入、故障和断言，原运行时资料只保留在 test-contract.yaml。运行时需传绝对路径 `-Dconnector.plugin.zip`、`-Dconnector.runtime.profile=rewritten`，建议额外传 `-Dconnector.evidence.dir`。参见[场景迁移](outputs/e2e-migration.yaml)。

## 行为和依赖

新入口为 `io.automq.connect.aws.redshift.RedshiftSinkConnector`，Task 为同包的 `RedshiftSinkTask`。旧类名未保留。保留 JDBC SPI 和驱动，迁移方言服务及版本资源，补充 SinkConnector 服务声明。驱动从中心仓库解析，SHA-256 与原包完全一致。[双仓库记录](evidence/dependencies/resolution.txt)显示 connect-utils 0.4.0 的 JAR 与 POM 均返回 404，因此内聚于同模块的工具只实现实际调用部分。原包与发行版授权组件相关的专用集成和 4 个配置不进入改写工程，保留其余 29 个配置。SQL 写入失败日志保留堆栈和 SQLState，隐藏驱动可能带出的参数。原始分发条款和第三方声明的使用边界需由发布方审查。

## 验证与限制

CFR 在校验器和通用方言有控制流还原问题，改用 Vineflower 1.11.1 及字节码交叉核验，修复泛型和资源关闭结构。预排版使用 google-java-format 1.22.0。最初直接执行 OpenRewrite 时 Maven 离线解析不到同一 reactor 的源模块，随后在一次性本地仓库执行 install，完整运行 OpenRewrite 6.46.1。四个 reactor 项目均进入解析，未发现解析错误。对齐保留下来的缩进并只调整空白，最终 Java 格式门禁通过。参见[归一化日志](evidence/build/openrewrite.log)和[构建记录](outputs/build-summary.yaml)。

最终 `mvn -B -ntp clean verify` 通过。5 项单测覆盖入口、版本、配置转发、批量大小、无效端口与 SQL 异常脱敏。另从 ZIP 解出所有运行时 JAR，附加 worker API、Kafka 客户端及 SLF4J，仅使用该类路径执行[加载探针](evidence/compatibility/loading.txt)，已验证 Connector、Task、驱动、凭据提供器和 12 个方言。最后执行 Maven clean。未保留此次构建的 ZIP。

本阶段未连接 AWS 或启动集成测试。原包基线为单分区单 Task、PostgreSQL 16.4 与本地协议适配器，覆盖普通写入、加列、批次、重试和恢复。真实集群 IAM、分布键和排序键、多 Task、DLQ 等仍未验证。

项目指纹为 `c1ffef54de0e8de40ef7d653230c9256a0fc40b3e8fea2f6cb6f542a7f0266ed`。
