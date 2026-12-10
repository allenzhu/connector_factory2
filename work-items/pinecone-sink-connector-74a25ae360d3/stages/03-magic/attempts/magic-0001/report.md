# Pinecone Sink Connector 1.1.1 Magic 报告

已生成 project/pinecone-sink-connector Maven 多模块工程。版本为 1.1.1，原始 ZIP 的描述版本为 1.1.1-preview。

CFR 0.152 恢复了主 Connector、Task、配置、向量转换及需要继续调用的三个私有工具组件。实现、运行时 SPI 和版本资源迁移到 io.automq 包。移除原许可注册、配置及专用依赖。

原始行为基线中的 13 个场景已迁入 e2e-tests，保留 Pinecone 和 Azure 的本地协议夹具、断言和 Kafka 容器的专用 tmpfs。已完成改写后测试的编译，动态行为验证由 E2E 阶段执行。

OpenRewrite 6.46.1 归一化和 Maven 干净构建通过。JVM 检查验证了生成 ZIP 中的 Connector 入口、Task 类名、版本、HTTPS 配置校验和 JSON 格式化器 SPI。工程指纹为 05aaf11ce8eb72b854a433c891b3b0784faa3af4e3c460dfc0d590aaf32849a3。

构建细节见 [构建摘要](outputs/build-summary.yaml)，依赖处置见 [组件映射](outputs/analysis/component-map.yaml)，基线迁移见 [场景清单](outputs/e2e-migration.yaml)。
