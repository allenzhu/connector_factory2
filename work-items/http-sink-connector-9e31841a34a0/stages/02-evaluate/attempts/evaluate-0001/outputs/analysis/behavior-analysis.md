# 行为分析

静态分析确认该包是 Confluent 的 HTTP Sink Connector，入口为
`io.confluent.connect.http.HttpSinkConnector`，Task 为 `HttpSinkTask`。Connect REST
发现、Connector/Task 状态和 HTTP 模拟器请求均保存在 `evidence/environment/` 与
`evidence/scenarios/`；没有把反编译结果当作行为证据。

原始测试使用 `confluentinc/cp-kafka-connect:7.9.6` 与 `apache/kafka:3.9.1`，并在同一
Testcontainers 网络中运行 Python 3.12 HTTP 模拟器。插件 ZIP 只从临时 runtime 解包，
模拟器记录请求方法、路径、脱敏后的 headers、body、返回码和时间戳。Confluent worker
隔离类路径未暴露 Log4j Core；测试仅在临时解包目录补入匹配的 worker runtime jars，
该目录在测试结束时删除，原始 ZIP 指纹未改变。

8 个场景在原始 ZIP 上实际通过并进入行为基线。HTTP 重试观察到首次 500 后同一 body
再次发送并得到 200；schema 场景观察到新增字段 `label` 保留。批处理/顺序候选场景
实际发现每条记录独立请求，未满足预设的聚合断言，保留为 `ORIGINAL_FAILED`；外部系统
持续 500 后恢复场景在观察窗口内没有得到 200，也保留为 `ORIGINAL_FAILED`。完整分类见
`outputs/scenario-catalog.yaml`，基线仅包含 `BASELINE_PASSED` 场景。
