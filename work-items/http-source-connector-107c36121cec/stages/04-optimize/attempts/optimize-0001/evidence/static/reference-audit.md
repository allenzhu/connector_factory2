# 静态兼容性审计

执行了以下只读审计：

* 对 `src/main` 的 Java 和资源文件搜索 `io.confluent`、CFR、JD-Core 和
  FernFlower 标记，均无匹配。
* Java 源文件的行宽和缩进检查无超过 120 列的行、无制表符；项目不含符号链接。
* 编译后的 distribution JAR 仅包含 `io/automq/...` 类路径；`io/confluent` 入口不存在。
* `javap` 和 JShell 确认 `io.automq.connect.http.HttpSourceConnector`、
  `io.automq.connect.http.HttpSourceTask` 可加载，Connector 版本返回 `1.0.5`。

SpotBugs 4.9.8.3 使用 `Max` effort、`High` threshold 完成分析，`BugInstance size`
和 `Error size` 均为 0，完整日志见 `spotbugs-high.log`。

