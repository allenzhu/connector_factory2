# Pinecone Sink 1.1.1 工程优化

`optimize-0001` 以 `initial` 模式完成。源工程来自 `magic-0001`，行为基线来自 `evaluate-0001`。

## 修复与证据

- 原版在 Azure 模式下可使用已生成的向量处理纯文本。生成工程此前会抛出解析异常。现已恢复原版回退行为，同时保持普通模式对无效 JSON 的报错。
- 原版允许向量元数据为 `Map` 接口的不同实现。现已移除对 `HashMap` 的强制转换。两处回归均在本轮改写前复现，以同一探针在修复后的 ZIP 上复测通过。见 [字节码对照](evidence/changes/vector-mapping.md)。
- Maven Enforcer 报出传递版本冲突后，将生产依赖树已选中的八个依赖坐标集中到父 POM 管理。复测中四个 Maven 模块均通过收敛规则。见 [构建日志](evidence/build/enforcer-final.log)。

## 验证

干净 Maven 构建、依赖收敛、源码格式、定向单元探针、静态依赖、ServiceLoader 动态加载和 ZIP 检查均通过。探针使用 JDK 17 和从 ZIP 解包的实际模块。distribution ZIP 及 Maven `target/` 在记录清单与 SHA-256 后已清理。

13 个基线场景、测试代码和断言均保持原样。完整 E2E 留待后续阶段运行。无需人工介入。

[文件改动](outputs/change-set.yaml) · [验证结论](outputs/verification-summary.yaml) · [基线保护](outputs/baseline-guard.yaml)
