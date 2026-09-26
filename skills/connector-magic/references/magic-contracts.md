# Magic 输出契约

本文件定义 `connector-magic` 提交脚本校验的机器契约。所有 YAML 文件必须包含
`schema_version: 1`；状态、分类、模块 kind 和路径字段使用英文，报告、理由和 issue
摘要使用中文。

## Attempt 结构

```text
<attempt>/
├── task.yaml
├── result.yaml                 # 由 Harness Core 写入
├── report.md
├── outputs/
│   ├── magic-summary.yaml
│   ├── analysis/
│   │   ├── component-map.yaml
│   │   ├── decompilation.yaml
│   │   ├── dependencies.yaml
│   │   └── compatibility.yaml
│   ├── project-manifest.yaml
│   ├── e2e-migration.yaml
│   ├── build-summary.yaml
│   └── project-fingerprint.txt
└── evidence/
    ├── source-verification.yaml
    ├── static/...
    ├── decompilation/...
    ├── dependencies/...
    ├── compatibility/...
    ├── build/...
    └── e2e/...
```

原始 ZIP、原始 JAR、`.class`、Maven `target/` 和 distribution 二进制不得写入
`outputs/` 或 `evidence/`。生成项目位于工作项的 `project/<normalized_name>/`；提交前同样
不得保留 `.jar`、`.class`、`.zip` 或 `target/`。

## 核心摘要

`outputs/magic-summary.yaml`：

```yaml
schema_version: 1
status: SUCCEEDED
summary: 源码恢复、依赖收敛和工程构建均已完成。
source_zip_sha256: <work-item.yaml 中的 SHA-256>
evaluate_attempt: evaluate-0001
project_root: project/example-connector
project_fingerprint: <64 位小写 SHA-256>
key_findings:
  - 插件自有实现已迁移到 io.automq.example。
issues: []
```

`status` 只能是 `SUCCEEDED`、`FAILED`、`NEEDS_HUMAN` 或 `UNSUPPORTED`。非成功状态的
`issues` 至少包含一个 `{id, category, summary}`，并可附 `expected`、`actual`、
`evidence` 和 `suggested_action`。

## 分析文件

### `analysis/component-map.yaml`

记录归档中的每个组件及处置方式：

```yaml
schema_version: 1
components:
  - archive_path: lib/example-connector.jar
    classification: plugin_owned
    source_module: example-connector
    rationale: ServiceLoader 和类依赖表明该 JAR 是插件自有实现。
    evidence: [evidence/static/component-map.txt]
```

`classification` 为 `plugin_owned`、`public_dependency`、`connect_provided`、`license`、
`private_rewritten` 或 `unknown`。插件自有和源码改写组件必须有 `source_module`；公开依赖
必须有 Maven `coordinates`；未知组件必须有 `blocker`。每个组件都必须有 evidence。

### `analysis/decompilation.yaml`

```yaml
schema_version: 1
tool:
  name: cfr
  version: 0.152
  command: cfr --outputdir <temporary-dir> <jar>
classes:
  - original_class: io.confluent.example.ExampleConnector
    source_path: example-source/src/main/java/io/automq/example/ExampleConnector.java
    status: compatibility_wrapper
    evidence: [evidence/decompilation/example-connector.txt]
source_recovery_complete: true
unresolved_classes: []
```

`status` 为 `recovered`、`compatibility_wrapper` 或 `unresolved`。成功状态不能有未恢复
的插件自有 class。

### `analysis/dependencies.yaml`

每个依赖记录 `archive_path`、`classification`、`action`、`rationale` 和 evidence；公开
依赖还必须记录 `coordinates`。`unresolved` 列表不能在成功状态保留未解释项。

### `analysis/compatibility.yaml`

```yaml
schema_version: 1
entrypoints:
  - original_class: io.confluent.example.ExampleConnector
    implementation_class: io.automq.example.ExampleConnectorImpl
    type: source
    verified: true
package_migration:
  original_prefix: io.confluent.example
  rewritten_prefix: io.automq.example
  mappings:
    - from: io.confluent.example
      to: io.automq.example
dynamic_references:
  - kind: service_loader
    original: META-INF/services/org.apache.kafka.connect.connector.Connector
    rewritten: META-INF/services/org.apache.kafka.connect.connector.Connector
    verified: true
breaking_changes: []
unresolved: []
```

实现包的迁移目标必须位于 `io.automq.*`。入口类可以保留原始 FQCN 作为薄兼容层，但不能
把主要业务逻辑留在兼容层。反射、ServiceLoader、Manifest 和配置中的类名都属于
`dynamic_references`。

## 工程与 E2E

### `project-manifest.yaml`

必须描述 `project_root`、Connector 名称和版本，以及至少三类模块：`source`、
`distribution`、`e2e-tests`。每个模块都有相对路径和 `pom.xml`。根目录必须有 `pom.xml`，
`e2e-tests` 必须包含 Java 测试源码。

```yaml
schema_version: 1
project_root: project/example-connector
connector_name: example-connector
version: 1.0.0
modules:
  - name: example-source
    path: example-source
    kind: source
  - name: distribution
    path: distribution
    kind: distribution
  - name: e2e-tests
    path: e2e-tests
    kind: e2e-tests
distribution:
  path: distribution
  zip_name: example-connector-1.0.0.zip
e2e_tests:
  path: e2e-tests
```

### `e2e-migration.yaml`

必须记录使用的 Evaluate attempt、源 ZIP 指纹、完整的 `BASELINE_PASSED` 场景 ID、迁移到
项目中的路径、`test-contract.yaml` 路径和 evidence。场景集合必须与 Evaluate 的
`behavior-baseline.yaml` 完全一致；不得删除场景或把 `NOT_APPLICABLE`、`ORIGINAL_FAILED`
场景伪装成基线。

### `build-summary.yaml`

记录实际执行的 Maven 命令、退出码、构建状态、distribution ZIP 路径、是否保留产物、
以及 Maven 日志 evidence。推荐在收集 ZIP 清单后将 `retained` 设为 `false` 并清理
`target/`，因为最终发布只能使用 E2E 实际测试过的 ZIP。

## 指纹

`project-fingerprint.txt` 只有一行 64 位小写 SHA-256。算法按相对路径排序，纳入文件大小、
权限模式和内容 SHA-256；排除 `target/`、`.git`、IDE/缓存目录、`.DS_Store` 及临时日志。
提交脚本会重新计算当前 `project/`，因此源码、POM、资源或 E2E 测试在构建后发生任何变化
都必须重新构建并更新指纹。
