# 恢复原始 JAXB API 版本

原版 Evaluate 依赖清单确认 ZIP 包含 JAXB API 2.3.0、JAXB 实现 2.2.3-1、Jakarta Activation API 1.2.1。Magic 工程原先由 Jersey/Hadoop 间接选择 JAXB API 2.2.2，构建出来的 ZIP 同时包含旧 Activation 1.1 和 Jakarta Activation API 1.2.1。实际扫描发现 27 个同名 Activation 类字节内容不同，这会使类来源依赖 JAR 加载顺序。

Maven Central 对应 POM 核对结果表明 JAXB API 2.2.2 依赖 Activation 1.1 和旧版 StAX API，2.3.0 不再声明这两项依赖。根 POM 固定原始 ZIP 使用的 JAXB API 2.3.0，保持 JAXB 实现及 Jakarta Activation API 的既有版本，消除这条额外引入的旧 API 分支。

证据包含原始 Maven 依赖树、调整后运行时依赖树和最终 ZIP 清单。
