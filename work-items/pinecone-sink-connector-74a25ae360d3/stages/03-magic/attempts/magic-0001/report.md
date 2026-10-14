# Pinecone Sink Connector Magic 报告

状态：SUCCEEDED。工作项 pinecone-sink-connector-74a25ae360d3，attempt magic-0001，上游 evaluate-0001。

原始 ZIP 的 SHA-256 为 74a25ae360d3e6a20833acffcaf9b4b20b5032c551faea1c8fffb1f80826b653。版本以用户指定及 JAR POM/Manifest 的 1.1.1 为准，preview 仅是归档名。使用 CFR 0.152 恢复主插件四个实现类和三个私有依赖实际使用范围，工程包含 15 个生产 Java 文件。空 package-info 没有语义，未复制。

主插件入口迁移到 io.automq.connect.pinecone.PineconeSinkConnector/Task。通用私有工具 connect-utils:0.5.0、connect-formatters-api/json:0.2.3 在 Central 和 Confluent 公共仓库均明确 404，因此将实际用到的版本读取、空白判断、URI/enum/range 验证、enum 推荐、formatter API/JSON 和配置支撑恢复进主 source module。115 个公开第三方 JAR 已从 Central 下载验证且与源 ZIP SHA-256 完全一致。只删除明确的许可注册/校验及许可配置扩展，三个许可依赖和无剩余引用的 Reporter 不再打包。

工程是 Maven 多模块，包含 kafka-connect-pinecone-sink、distribution、e2e-tests。Kafka connect-api、kafka-clients、connect-json 使用 provided 3.9.1，slf4j-api 为 provided；生产包没有原始插件或私有工具二进制。Connector ServiceLoader、FormatterProvider ServiceLoader 及版本资源路径已同步迁移；生产源码和资源没有旧包引用。

Evaluate 的 14 个 BASELINE_PASSED 场景全部保留原夹具、输入、动作、故障和断言语义，入口调整后固定使用 Apache Kafka Connect 3.9.1。原始 Confluent runtime 仅作为 test-contract 审计元数据保留。非基线的 metadata list 诊断方法从执行工程移除，原包的 List 字符串化语义仍由 mapping-map 精确断言。

执行 OpenRewrite 6.46.1 内置 RemoveUnusedImports、AutoFormat，激活四空格/120列 style，全 reactor 源码安全解析成功、零解析失败。第一次 runNoFork 因 distribution 本地 reactor JAR 未 install 而解析失败；单独 install 生成工程后重新完整执行成功。未修改 recipe 或裁剪 reactor。对工具仍保留的换行、列宽做机械收尾后，mvn -B clean package -DskipTests 最终重新编译所有生产和测试源码并生成 pinecone-sink-connector-1.1.1.zip。ZIP及source JAR清单保存在 evidence/build，所有 target 与临时style已清理。

Magic不表示E2E通过；下一阶段需验证公开依赖组合、gRPC/Netty/Azure运行加载、worker恢复及全部14场景。主插件SOURCE_TAG原字符串confluent保留，作为原客户端请求行为的一部分，不是旧实现入口。人工动作：无。
