# Pinecone Sink Connector 1.1.1 Optimize

`optimize-0001` 以 initial 模式收敛 `magic-0001` 生成的 Maven 工程。项目指纹为 `efad76d4dd04ed91970a0cf987896c889d29fbe6660875feb9c70e58dd85f581`。

## 行为修复

- Azure 模式收到不能解析为 JSON 的 Kafka String 时，继续使用已经取得的 embedding，生成随机 UUID 并构造空 metadata。非 Azure 模式保留原版 `DataException`，Azure 纯文本回落记录固定告警。 [原版字节码](../../../02-evaluate/attempts/evaluate-0001/evidence/static/VectorConverter.txt#L879)
- Azure Map 和 JSON 模式合并记录字段时保留原 metadata Map 的迭代顺序及自身引用表示。定向断言复现了修复前的顺序差异，修复后四个断言全部通过。 [修复前日志](evidence/tests/compatibility-before.log) [修复后日志](evidence/tests/compatibility-after.log)

## 工程验证

- Maven 干净构建通过。父 POM 将七组传递依赖对齐到已有的分发版本，四个 reactor 项目均通过 Enforcer 依赖收敛。 [初次依赖检查](evidence/build/convergence-before.log) [最终构建与依赖树](evidence/build/maven-verify.log)
- Java 格式检查和 `jdeps` 缺失依赖扫描通过。JVM 探针从生成 ZIP 加载 Connector SPI 和 Formatter SPI，核对 Task 类、版本和 HTTPS 校验。缺少 scheme 的 endpoint 由 `ConfigException` 拒绝。 [格式](evidence/static/formatting.log) [静态分析](evidence/static/jdeps-missing.log) [入口探针](evidence/compatibility/plugin-loading.log)
- 分发 ZIP 的 CRC、LICENSE、入口和 73 个 JAR 检查通过。除改写后的 Connector JAR，其余 JAR 与修复前构建逐字节一致。构建目录和专用临时运行目录已清理。 [分发清单](evidence/distribution/zip-listing.txt) [清理验证](evidence/build/cleanup-check.txt)

Evaluate 的 13 个场景、断言和容差全部保留。下游 E2E 将执行 Kafka 与 Kafka Connect 3.9.1 的完整行为验证。 [变更清单](outputs/change-set.yaml) [验证摘要](outputs/verification-summary.yaml) [基线检查](outputs/baseline-guard.yaml)
