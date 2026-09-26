# Optimize 输出契约

本文件定义 `connector-optimize` 提交脚本校验的机器契约。所有 YAML 文件必须包含
`schema_version: 1`；状态、分类、检查 ID 和路径使用英文，报告、理由和 issue 摘要使用中文。

## Attempt 结构

```text
<attempt>/
├── task.yaml
├── result.yaml                       # 由 Harness Core 写入
├── report.md
├── outputs/
│   ├── optimize-summary.yaml
│   ├── project-fingerprint-before.txt # prepare 脚本写入，不得改写
│   ├── project-fingerprint-after.txt
│   ├── change-set.yaml
│   ├── issue-resolution.yaml
│   ├── verification-summary.yaml
│   └── baseline-guard.yaml
└── evidence/
    ├── project-before.yaml            # prepare 脚本写入，不得改写
    ├── changes/...
    ├── build/...
    ├── tests/...
    ├── static/...
    ├── compatibility/...
    └── distribution/...
```

`outputs/`、`evidence/` 和项目中不得保存 JAR、class、ZIP、符号链接或 Maven `target/`。
distribution ZIP 只在验证期间存在；记录内容清单和 SHA-256 后必须删除。

## 核心摘要

`outputs/optimize-summary.yaml`：

```yaml
schema_version: 1
status: SUCCEEDED
mode: repair
summary: 已修复 E2E-OFFSET-001，并完成全部工程检查。
magic_attempt: magic-0001
e2e_attempt: e2e-0001
project_root: project/example-connector
before_project_fingerprint: <64 位小写 SHA-256>
after_project_fingerprint: <64 位小写 SHA-256>
changed_file_count: 3
key_findings:
  - offset 提交改为在批次确认后执行。
issues: []
```

`mode` 只能是 `initial` 或 `repair`，并必须与 `task.yaml` 一致。initial 模式的
`e2e_attempt` 必须为 `null`；repair 模式必须引用 task 固定的失败 E2E attempt。
`status` 只能是 `SUCCEEDED`、`FAILED`、`NEEDS_HUMAN` 或 `UNSUPPORTED`。非成功状态的
`issues` 至少包含一个 `{id, category, summary}`，并可附 `expected`、`actual`、
`evidence` 和 `suggested_action`。

## 项目变化

准备脚本把修改前的稳定文件清单写入 `evidence/project-before.yaml`，其指纹必须与
`task.inputs.project_fingerprint_before` 和 `project-fingerprint-before.txt` 一致。
提交脚本会用同一确定性算法扫描当前项目，计算修改后指纹，并从两份文件清单推导真实差异。

`outputs/change-set.yaml` 必须逐项、精确覆盖真实变化：

```yaml
schema_version: 1
before_project_fingerprint: <sha256>
after_project_fingerprint: <sha256>
changes:
  - path: source/src/main/java/io/automq/example/ExampleTask.java
    action: modified
    rationale: 修复 offset 在批次确认前提交的问题。
    issue_ids: [E2E-OFFSET-001]
    evidence: [evidence/changes/E2E-OFFSET-001.md]
```

`action` 为 `added`、`modified` 或 `deleted`。文件内容、权限模式或大小任一变化都算
`modified`。initial 模式的 `issue_ids` 必须为空；repair 模式只能引用源 E2E issue。
允许一次无源码变化的验证型 Optimize，但 `changes` 必须真实为空。

## Issue 闭环

`outputs/issue-resolution.yaml`：

```yaml
schema_version: 1
mode: repair
source_e2e_attempt: e2e-0001
source_issue_ids: [E2E-OFFSET-001]
resolutions:
  - issue_id: E2E-OFFSET-001
    status: RESOLVED
    summary: offset 只在外部批次成功后推进。
    changed_files:
      - source/src/main/java/io/automq/example/ExampleTask.java
    regression_tests:
      - e2e-tests/src/test/java/example/OffsetRestartRegressionTest.java
    verification_checks: [unit_tests, distribution]
    evidence:
      - evidence/tests/offset-restart.log
```

initial 模式要求 `source_e2e_attempt: null`、空 `source_issue_ids` 和空 `resolutions`。
repair 模式的 issue 集合必须与 task 引用的 `outputs/issues.yaml` 完全一致，每个 issue 恰好
出现一次。resolution 状态为 `RESOLVED`、`NOT_REPRODUCIBLE`、`BLOCKED`、`UNSUPPORTED`
或 `REQUIRES_BASELINE_REVALIDATION`。`SUCCEEDED` 只允许前两种；`RESOLVED` 必须关联至少
一个真实修改或回归测试，所有路径和 evidence 必须存在。

## 工程验证

`outputs/verification-summary.yaml` 至少且只能各有一个以下强制检查 ID：

- `clean_build`
- `dependency_convergence`
- `formatting`
- `unit_tests`
- `static_analysis`
- `dynamic_loading`
- `distribution`

可以增加 Connector 专属检查，但 ID 不得重复。每个检查记录实际方法、退出码和 evidence：

```yaml
schema_version: 1
status: SUCCEEDED
mode: repair
checks:
  - id: clean_build
    status: PASSED
    method: mvn -B clean verify -DskipITs
    exit_code: 0
    summary: 全模块干净构建成功。
    evidence: [evidence/build/maven-clean-verify.log]
distribution:
  path: distribution/target/example-connector-1.0.0.zip
  sha256: <64 位小写 SHA-256>
  retained: false
  cleaned: true
  evidence:
    - evidence/distribution/zip-listing.txt
```

检查状态为 `PASSED`、`FAILED`、`BLOCKED` 或 `NOT_APPLICABLE`。Optimize 返回
`SUCCEEDED` 时全部强制检查必须为 `PASSED` 且退出码为 0；distribution 必须已经清理。
非成功状态仍要记录已执行检查和完整错误日志。

## 基线保护

`outputs/baseline-guard.yaml` 用于证明 Optimize 没有隐藏行为差异：

```yaml
schema_version: 1
mode: repair
evaluate_attempt: evaluate-0001
baseline_scenario_ids: [source-basic-record, worker-restart]
changed_test_paths:
  - e2e-tests/src/test/java/example/OffsetRestartRegressionTest.java
reviews:
  - path: e2e-tests/src/test/java/example/OffsetRestartRegressionTest.java
    kind: regression_test
    effect: REGRESSION_COVERAGE
    rationale: 新增失败场景的定向回归覆盖，未修改既有断言。
    evidence: [evidence/tests/offset-restart.log]
removed_scenario_ids: []
weakened_assertions: []
expanded_tolerances: []
baseline_revalidation_required: false
```

`baseline_scenario_ids` 必须与 Evaluate 行为基线完全一致。`changed_test_paths` 必须精确覆盖
本次所有位于 Magic 声明的 `e2e-tests` 模块中的变化，并逐项提供 review。`effect` 为
`UNCHANGED`、`STRENGTHENED`、`REGRESSION_COVERAGE`、`ENVIRONMENT_ONLY` 或
`REQUIRES_BASELINE_REVALIDATION`。

`SUCCEEDED` 要求：没有删除基线场景、没有削弱断言、没有扩大容差、没有要求重新验证基线，
并且所有 test change 的 effect 都不是 `REQUIRES_BASELINE_REVALIDATION`。若原基线可能错误，
保留证据并返回 `NEEDS_HUMAN` 或其他非成功状态，让 Evaluate 重新验证原始插件。

## Evidence 与报告

Evidence 应包含实际命令、退出码、完整错误上下文、依赖树、格式和静态检查结果、动态入口
检查、测试报告、distribution 清单，以及每个 repair issue 的复现和修复后观测。凭据、token
和敏感 payload 必须脱敏。

`report.md` 至少包含目标、模式、执行概要、问题与修改映射、全部工程检查、基线保护结论、
输出与证据索引、失败或人工介入原因及下一步建议。报告不替代 YAML 契约。
