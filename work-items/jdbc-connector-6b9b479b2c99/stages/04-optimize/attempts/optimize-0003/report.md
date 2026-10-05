# JDBC Connector Optimize Repair 报告

## 目标与模式

本 attempt 为 `jdbc-connector-6b9b479b2c99` 执行 `repair`，严格消费最近失败的
`e2e-0002` 及唯一 issue `E2E-JDBC-OFFSET-001`。目标是在不改变 Evaluate 基线、offset
协议或断言的前提下，修复 source task 重启后的增量读取。

## 复现与修改

原始 `e2e-0002` 的 offset-recovery 在 task restart 后没有收到新增 `id=4`。worker 日志显示
旧 task 的后台 TableQuerierProcessor 可能在 `engine.stop()` 后先退出，而 `stop()` 直到等待
executor 后才释放 querier；新 task 随即在 SQLite 元数据校验中得到 `SQLITE_CANTOPEN`。

本轮只修改 `kafka-connect-jdbc/src/main/java/io/automq/connect/jdbc/source/JdbcSourceTask.java`：
发出 engine 停止信号后立即调用 `TableQuerierProcessor.shutdown()`，先关闭 active querier 的
ResultSet、PreparedStatement、事务和连接，再等待 executor；无 engine 时保留 shutdown 兜底。
该修改没有改变 offset 计算、分区映射、SourceRecord 内容或提交策略。

完整复现、定位和修改映射见 `evidence/changes/E2E-JDBC-OFFSET-001.md`。

## 定向回归

使用 rewritten Kafka Connect 3.9.1/Testcontainers 执行既有 `offsetRecovery` 测试，未修改
测试代码或断言。结果为 Surefire 1/1 通过：

- 重启前消费 `[1, 2, 3]`；
- task restart 后 connector/task 均为 `RUNNING`；
- 重启后只消费新增 `[4]`；
- cleanup `failure_count=0`。

证据位于 `evidence/tests/maven-offset-recovery.log` 和
`evidence/tests/offset-recovery/`。

## 工程检查

七项强制检查全部 `PASSED`：

- 干净构建：`mvn clean verify`；
- 依赖收敛：dependency tree/analyze；
- 格式：OpenRewrite AutoFormat dry-run 无补丁；
- 单元/contract：2/2 通过；
- 静态分析：SpotBugs 高阈值及迁移引用/异常日志审计通过；
- 动态加载：rewritten sink、source 与 11 个 dialect provider 均可由 ServiceLoader 加载；
- distribution：ZIP 完整性、manifest、嵌套 JAR ServiceLoader 和 SHA-256 校验通过。

distribution SHA-256 为
`a8ba817ec63e6e1adb3c4623499d997b3fa8ceae5293e71f0938e6d580408637`。验证后已删除该 ZIP、
全部 Maven `target`、JAR、class 和符号链接。

## Issue 闭环与基线保护

`E2E-JDBC-OFFSET-001` 在 `outputs/issue-resolution.yaml` 中唯一出现并标记 `RESOLVED`，
关联真实源码修改、既有 offset-recovery 回归和全部必要检查。`outputs/change-set.yaml`
精确覆盖一项真实文件变化。

`outputs/baseline-guard.yaml` 保留 Evaluate 的九个场景；没有删除场景、削弱断言、扩大容差，
也没有修改 `e2e-tests`，因此 `changed_test_paths` 和 reviews 均为空。

## 输出索引

- 摘要：`outputs/optimize-summary.yaml`
- 变化：`outputs/change-set.yaml`
- Issue 闭环：`outputs/issue-resolution.yaml`
- 验证：`outputs/verification-summary.yaml`
- 基线保护：`outputs/baseline-guard.yaml`
- 指纹：`outputs/project-fingerprint-before.txt`、`outputs/project-fingerprint-after.txt`
- 报告与证据：`evidence/changes/`、`evidence/build/`、`evidence/tests/`、`evidence/static/`、
  `evidence/compatibility/`、`evidence/distribution/`
