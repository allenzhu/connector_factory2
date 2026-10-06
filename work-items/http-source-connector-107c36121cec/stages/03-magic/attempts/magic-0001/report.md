# HTTP Source Connector Magic 报告

## 结论

Magic `magic-0001` 已完成 HTTP Source Connector `1.0.5` 的源码恢复、私有依赖收敛、包迁移、
行为基线测试迁移和 Maven 干净构建。目标运行时为 Apache Kafka Connect `3.9.1`。本阶段只编译
E2E 测试源码，不执行 Docker 场景，因此该结论不表示改写后 E2E 已通过。

## 源码恢复

插件自有 `kafka-connect-http-source-1.0.5.jar` 已恢复为独立的 `kafka-connect-http-source`
源码模块。运行路径仍使用的 `connect-operation-core`、`connect-operation-http`、
`connect-operation-rest` 和 `connect-utils` 在 Maven Central 与 Confluent 公共仓库均返回
确定性 404，因此按实际依赖闭包恢复并并入该模块。最终共恢复并编译 104 个 Java 源码。

所有保留的 `io.confluent.*` 实现均迁移到对应的 `io.automq.*` 包。新入口为：

- `io.automq.connect.http.HttpSourceConnector`
- `io.automq.connect.http.HttpSourceTask`

## 依赖与 License 处置

Kafka Connect API、Kafka client 和 SLF4J 使用 worker 提供依赖；Jackson、Guava、Apache HTTP
Components、Commons Net、JAXB 与 reload4j 使用公开 Maven 坐标。原
`connect-licensing-extensions-0.9.52.jar` 只服务于 License manager/configuration 路径，相关
调用与配置已删除，该二进制未进入工程或 distribution。

## 兼容性

operation 执行链、HTTP client、OAuth、JSON/schema、重试、配置与校验路径均保留。CFR 产生的
泛型退化、错误强转和 builder 嵌套已在不改变调用顺序的前提下修复。生产源码和资源不再引用
旧 `io.confluent` 实现；Evaluate 未发现需要迁移的 Connector ServiceLoader、反射目标、类名配置
或 Manifest 入口，Connector 继续由 Connect classpath scan 发现。

## E2E 基线迁移

Evaluate 的 11 个 `BASELINE_PASSED` 场景已全部迁入 `e2e-tests`，覆盖数据映射、Task 分配、
offset 恢复、顺序、错误重试、批处理、schema 演进、可观测性、HTTP 服务恢复、Connect worker
恢复和 Kafka 恢复。Java 执行路径只接受 `rewritten` profile，并使用 `apache/kafka:3.9.1`；
原始 Confluent 镜像只保留在 `test-contract.yaml` 的审计元数据中。

## 构建与归一化

OpenRewrite `6.46.1` 按顺序执行 `RemoveUnusedImports` 与 `AutoFormat`，退出码为 0，解析失败数为
0。对 CFR 深层表达式补充机械换行后，仓库 Magic 校验器确认所有 Java 源满足四空格、120 列、
短继承声明和非空 package 门禁。最终全 reactor `clean package -DskipTests` 成功，104 个生产源码
和 1 个 E2E 测试源码均重新编译；distribution 包含源码模块产物及公开依赖。ZIP 清单已保存，
所有 Maven `target/` 随后删除。

## 后续阶段

下一步由 Optimize 执行初始收敛，再由 E2E 在 Kafka 与 Kafka Connect `3.9.1` 上运行全部 11 个
行为基线场景。Magic 本身不触发 Optimize、E2E 或 Publish。
