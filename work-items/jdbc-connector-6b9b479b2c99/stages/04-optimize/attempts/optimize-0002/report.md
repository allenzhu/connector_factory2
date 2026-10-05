# JDBC Connector Optimize Repair 报告

## 目标与模式

本 attempt 对 `jdbc-connector-6b9b479b2c99` 执行 `repair`，输入为 `e2e-0001` 的
`E2E-JDBC-COVERAGE-001` 至 `E2E-JDBC-COVERAGE-008`。目标是补齐 rewritten runtime 的
source/sink 行为覆盖，同时保持 Evaluate 的九个基线场景和精确断言。

## 修改与回归

- 修改 `e2e-tests/pom.xml`，加入 Kafka clients、Testcontainers Kafka、Jackson 和 SQLite 测试依赖。
- 新增 `e2e-tests/src/test/java/io/automq/connect/jdbc/e2e/JdbcConnectorE2ETest.java`，执行九个场景：
  `source-basic-record`、`sink-auto-create`、`task-assignment`、`offset-recovery`、
  `batching-backpressure`、`schema-evolution`、`observability-operations`、
  `connect-worker-recovery` 和 `kafka-recovery`。
- sink auto-create 的两条记录使用一致 schema（首条 `note=null`），断言目标表恰好两行；
  worker recovery 明确删除 id=3，断言重启前 `[1,2]`、重启后仅 id=4，未通过放宽断言掩盖问题。

完整 E2E 命令、Surefire 汇总和退出码见 `evidence/tests/e2e-repair-command.txt`；实际结果位于
`evidence/tests/repair1/scenarios/`，九个场景均有成功 `result.json`，无 `failure.json`，环境清理
`failure_count=0`。

## 工程检查

七项强制检查均为 `PASSED`，详见 `outputs/verification-summary.yaml`：干净构建、依赖收敛、
OpenRewrite 格式 dry-run、contract/unit 测试、SpotBugs 与引用审计、ServiceLoader 动态加载、
以及 distribution ZIP 完整性和 SHA-256 检查。最终 distribution ZIP SHA-256 为
`59ad3d8deeeea3ce45dee37920e9f78689f4ff86b35c20a18fa1049673114a1e`，已在提交前删除 ZIP 和全部
Maven `target`/JAR/class。

## 问题闭环

八个源 issue 均在 `outputs/issue-resolution.yaml` 中各出现一次并标记 `RESOLVED`，每项关联
新增回归测试、场景结果和验证检查。`outputs/change-set.yaml` 精确覆盖两个真实项目变化。

## 基线保护

`outputs/baseline-guard.yaml` 保留 Evaluate 的完整九个 `scenario_id`，删除场景、削弱断言、扩大
容差和基线重验标记均为空/false。POM 仅为测试环境依赖变化，Java 文件仅增加回归覆盖。

## 产物索引

- 摘要：`outputs/optimize-summary.yaml`
- 变化：`outputs/change-set.yaml`
- Issue 闭环：`outputs/issue-resolution.yaml`
- 验证：`outputs/verification-summary.yaml`
- 基线：`outputs/baseline-guard.yaml`
- 修改前/后指纹：`outputs/project-fingerprint-before.txt`、`outputs/project-fingerprint-after.txt`
- 构建、静态、动态和 distribution 证据：`evidence/build/`、`evidence/static/`、
  `evidence/compatibility/`、`evidence/distribution/`
