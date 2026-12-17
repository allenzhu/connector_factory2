# 插件自定义监控指标分析

## 结论与范围

本次配置中未发现 RedshiftSinkConnector、RedshiftSinkTask、其 JDBC 层、授权扩展或 JDBC 驱动注册的插件自定义指标。扫描覆盖 16 个分发 JAR、SPI、Manifest、配置及镜像内授权依赖。采集了启用前、空闲、吞吐、故障、重试、恢复、背压及追平共 8 份完整 JMX ObjectName 清单和非 JVM 属性名。仅发现 Kafka 客户端、Connect 和 JDK 管理域。Kafka、Connect worker 与 JVM 通用指标不计入插件清单。

## 指标清单

|组件|指标名称|类型|单位|标签|生命周期与重置|作用及可发现问题|证据|
|---|---|---|---|---|---|---|---|
|插件及随包组件|未发现可确认的公开指标|unknown|unknown|unknown|未发现注册或注销点|未验证业务端指标|evidence/metrics/constant-scan.txt、jdeps.txt、javap.txt、jmx-idle.txt|

静态扫描中主包 POM 有 Dropwizard 依赖字样，JDBC 驱动的 ObjectName 属于 SQL 元数据处理中对象名，Manifest 和签名文件还出现 JMX 字符串。未发现对应的 MBeanServer 注册、ConnectRestExtension、Micrometer、Prometheus client 或 OpenTelemetry 导出入口。镜像内授权校验器引用 Yammer Metrics，属于运行时依赖线索。动态样本未出现可归属本插件的授权 MBean，不推断存在特定 Gauge。证据见 evidence/metrics/runtime-libs.txt、evidence/static/services.json 与 configdef.txt。

## 暴露方式

|方式|ObjectName 或路径|端口与启用条件|样例字段|实测状态|证据|
|---|---|---|---|---|---|
|JMX|kafka.connect:type=sink-task-metrics,connector=rs,task=0|worker 仅监听环回 9999，测试通过容器内 JMX 客户端枚举|sink-record-send-total、sink-record-active-count、put-batch-max-time-ms|已观测，Connect 通用|evidence/metrics/jmx-loaded.txt|
|JMX|kafka.connect:type=task-error-metrics,connector=rs,task=0|同上|total-retries|已观测，Connect 通用|evidence/metrics/jmx-retry.txt|
|REST|GET /connector-plugins 和 GET /connectors/rs/status|worker HTTP 8083|class、type、version、connector.state、tasks[].state|已观测，Connect 通用状态|evidence/run7/plugins.json、task-start-state.json|
|HTTP|GET /metrics 和 GET /prometheus|worker HTTP 8083，未额外启用导出器|error_code=404、message|八轮均为 404，无可确认的 Prometheus 文本或抓取配置|evidence/metrics/timeline.log|

## 场景变化与问题诊断

以下数值仅来自通用指标和数据库。清单中没有可验证的插件自定义 Counter、Gauge、Histogram、Timer 或 Summary。未得到 p95、p99，不用最大值推算分位数。

### 吞吐

第一个 worker 的 sink-record-read-total 与 sink-record-send-total 均由 0 增至 5，增量为 5 条。累计 Counter 不等于每秒速率。若读取量增加而发送增量长期为零，应查数据库连接及写入日志。证据见 evidence/metrics/jmx-idle.txt、jmx-loaded.txt。第二个 worker 的计数重新起算。

### 延迟

第二个 worker 在持锁期间 put-batch-max-time-ms 为 1321，解锁后已完成批次的最大值增至 8975 毫秒。该统计量在写入返回后更新。见 evidence/metrics/jmx-backlog.txt、jmx-caught-up.txt。

### 积压与背压

在途 Gauge sink-record-active-count 从 6 降为 0，第二个 worker 的发送总量从 2 增至 8，读取总量维持 8。表锁导致在途数据堆积，不能将此 Gauge 等同于消费者 lag。证据同上，外部终态见 evidence/run7/final.txt。

### 失败

临时 CHECK 约束拒绝 id=8 时读取累计 8、发送累计 7、在途 1。移除后进度提交至 8。错误与回滚栈见 evidence/run7/worker1.log，数据库拒绝证据见 postgres.log，快照见 evidence/metrics/jmx-db-failure.txt。

### 重试

一次性数据库异常后在途记录从 1 回落至 0，发送累计从 6 变为 7。序列计数为 2，表中只有一个 id=7。通用 task-error-metrics 的 total-retries 仍为 0，无法据此排除 SinkTask 写入重试。见 evidence/metrics/jmx-retry.txt、jmx-recovered.txt 和 timeline.log。

## 证据与限制

evidence/static/archives.txt 保存 jar tf 输出。对所有归档的常量和字符串进行不区分大小写扫描，对 JAR 执行 jdeps -q -verbose:class；Guava 的模块名与随包 failureaccess 不匹配，追加对解包后类目录的扫描。对主包、两个 Confluent 组件和驱动执行 javap -verbose -private 后保留命中项。静态结果在 evidence/metrics/ 下。动态命令为容器内 java -cp /fixtures fixture.MBeanSnapshot，执行参数见 RedshiftTest.connect 和 sample。未覆盖外部 JMX exporter、额外配置下的云监控或其他许可证状态，维持未验证。
