# 动态加载验证

使用 distribution 中的 `kafka-connect-http-source-1.0.5.jar`，并以 Kafka Connect API
及其编译依赖组成 classpath，运行 JShell：

```text
Class.forName("io.automq.connect.http.HttpSourceConnector")
Class.forName("io.automq.connect.http.HttpSourceTask")
```

两次 `Class.forName` 均成功，输出类名分别为
`io.automq.connect.http.HttpSourceConnector` 和 `io.automq.connect.http.HttpSourceTask`；
从 Connector 实例反射调用 `version()` 输出 `1.0.5`。distribution `lib/` 共包含 21 个
依赖 JAR。JShell 运行期间 SLF4J 未提供 binding，仅产生 NOP logger 提示，不影响类加载。

