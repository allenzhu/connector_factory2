# E2E 输出契约

本文件定义 `connector-e2e` 提交脚本校验的机器契约。所有 YAML 文件必须包含
`schema_version: 1`；状态、分类、场景 ID 和路径使用英文，报告、证据摘要和 issue
摘要使用中文。

## Attempt 结构

```text
<attempt>/
├── task.yaml
├── result.yaml                         # 由 Harness Core 写入
├── report.md
├── outputs/
│   ├── test-summary.yaml
│   ├── issues.yaml
│   ├── project-fingerprint.txt         # prepare 脚本写入，不得改写
│   ├── tested-artifact.zip              # 成功或运行时失败时保存实际测试 ZIP
│   └── tested-artifact.zip.sha256
└── evidence/
    ├── project-before.yaml              # prepare 脚本写入，不得改写
    ├── build/...
    ├── runtime/...
    ├── scenarios/<scenario-id>/...
    └── cleanup/...
```

`project/`、`outputs/` 和 `evidence/` 不得保存 Maven `target/`、JAR、class 或符号链接。
唯一允许的二进制是 `outputs/tested-artifact.zip`；它必须是实际执行测试的 ZIP，而不是
测试结束后重新构建的替代品。构建在测试前失败时可以没有该 ZIP，但
`test-summary.yaml` 必须明确写 `artifact.available: false`，并有结构化 issue。

## `test-summary.yaml`

```yaml
schema_version: 1
status: SUCCEEDED
summary: 所有行为基线场景均已通过。
magic_attempt: magic-0001
optimize_attempt: optimize-0001     # 未执行 Optimize 时为 null
evaluate_attempt: evaluate-0001
project_root: project/example-connector
project_fingerprint: <64 位小写 SHA-256>
test_command: >-
  mvn -B -pl e2e-tests -am verify
  -Dconnector.plugin.zip=/absolute/path/tested.zip
  -Dconnector.runtime.profile=rewritten
runtime:
  profile: rewritten
  connect_distribution: apache
  kafka_version: 3.9.1
  kafka_connect_version: 3.9.1
  evidence: [evidence/runtime/connect-version.yaml]
build:
  status: SUCCEEDED
  command: mvn -B clean verify
  exit_code: 0
  evidence: [evidence/build/maven.log]
plugin:
  discovered: true
  connector_started: true
  task_started: true
scenario_counts:
  PASSED: 2
  FAILED: 0
  BLOCKED: 0
  NOT_RUN: 0
scenarios:
  - scenario_id: basic-record
    status: PASSED
    expected: 输出一条规范化后的记录。
    actual: 输出一条规范化后的记录。
    evidence: [evidence/scenarios/basic-record/result.json]
artifact:
  path: outputs/tested-artifact.zip
  sha256: <64 位小写 SHA-256>
  available: true
issues: []
```

`status` 只能是 `SUCCEEDED`、`FAILED`、`NEEDS_HUMAN` 或 `UNSUPPORTED`。`magic_attempt`、
`evaluate_attempt`、`project_root`、`project_fingerprint` 和 `optimize_attempt` 必须与
`task.yaml` 一致。`test_command` 必须选择 `rewritten` profile。

`task.yaml` 应显式引用 Evaluate 的 `behavior-baseline.yaml`，以及存在时的
`normalization-rules.yaml`、`scenario-catalog.yaml` 和 `dimension-assessment.yaml`；E2E
不得通过扫描工作项目录猜测这些输入。

运行时固定为 Apache Kafka Connect 3.9.1；Kafka 和 Kafka Connect 版本都必须记录为
`3.9.1`。插件发现、Connector 启动和 Task 启动三个布尔值都必须记录，成功时必须全为
`true`。

`scenarios` 必须且只能覆盖 Evaluate `behavior-baseline.yaml` 中的全部
`scenario_id`。每个场景状态为 `PASSED`、`FAILED`、`BLOCKED` 或 `NOT_RUN`，并提供
期望、实际结果和至少一个 attempt 内 evidence 引用。`scenario_counts` 必须与实际状态
一致。`BASELINE_PASSED` 可作为输入别名，但提交后按 `PASSED` 计数。

## `issues.yaml`

E2E 非成功结果至少包含一个 issue；成功结果必须包含 `issues: []`。Issue ID 在一次
attempt 内唯一，且至少包含：

```yaml
schema_version: 1
issues:
  - id: E2E-OFFSET-001
    category: offset_recovery
    severity: critical
    scenario: worker-restart-after-partial-batch
    summary: 重启后重复发送已经提交的记录。
    expected: 从 offset 120 继续且不产生重复输出。
    actual: 再次发送第 111 条至第 120 条记录。
    reproducible: true
    evidence:
      - evidence/scenarios/worker-restart/connect-worker.log
      - evidence/scenarios/worker-restart/observed-records.json
    suggested_action: 检查 Task 的 offset 提交时机。
```

`scenario` 如果存在必须属于当前基线；`evidence` 引用必须指向当前 attempt 内的真实
文件。`test-summary.issues`（如果提供）必须与 `outputs/issues.yaml` 的 ID 集合一致。

## 指纹与产物

`project-fingerprint.txt` 由准备脚本在测试前写入，算法与 Harness Core 的
`fingerprint_project()` 相同：按相对路径、大小、权限模式和内容 SHA-256 排序计算，并
排除 `target/`、IDE/缓存目录、`.DS_Store` 和临时日志。提交时会重新计算当前项目；任何
源码、POM、资源或测试变化都会使提交失败。

成功结果必须同时满足：

- `tested-artifact.zip` 可读取且 ZIP 完整性检查通过；
- `.sha256` 只有一个 64 位小写 SHA-256，并与 ZIP 内容一致；
- `test-summary.artifact.sha256`（若提供）与 ZIP 内容一致；
- 构建、插件启动和全部基线场景均有可定位 evidence。

提交脚本只登记结果，不替下一阶段创建 Optimize 或 Publish attempt。
