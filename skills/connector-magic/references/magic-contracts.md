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

`task.yaml` 引用的 Evaluate 输入只需位于选定的成功 attempt 内；`component_inventory` 只需
位于当前工作项的 Init attempts 内，且其 `archive_sha256` 与工作项源 ZIP 一致。契约不要求
固定文件布局，也不逐项复核前置 `result.yaml` 中的输出 SHA-256。

`component-map.yaml` 只需逐项覆盖 Evaluate 标记为 `plugin_owned`、
`non_public_dependency` 或 `confluent_shared_dependency` 的 JAR。Evaluate 分类是分析起点，
Magic 可以依据更完整的反编译和解析证据修正分类；最终标记为 `plugin_owned` 的 JAR 必须恢复
为源码 module，私有候选若仍被使用且公共仓库不可解析则必须标记为 `private_rewritten`。
Evaluate 未分类的 JAR 只有在 Magic 确认保留代码或运行时仍引用时才必须纳入；不要求仅因
它出现在 inventory 或未分类列表中就逐项映射。`unknown` 会阻止成功提交。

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

记录上述范围内相关 JAR 的处置方式：

```yaml
schema_version: 1
components:
  - archive_path: lib/example-connector-1.0.0.jar
    classification: plugin_owned
    source_module: example-connector
    rationale: ServiceLoader 和类依赖表明该 JAR 是插件自有实现。
    evidence: [evidence/static/component-map.txt]
```

`archive_path` 必须能在 Init inventory 中唯一定位 JAR；推荐使用规范完整路径，无歧义时也可
使用相对后缀。

`classification` 为 `plugin_owned`、`public_dependency`、`private_rewritten`、
`removed_unused`、`connect_provided`、`license` 或 `unknown`。插件自有和源码改写组件必须有
`source_module`。该名称可以使用确实属于原 JAR、且能与文件名可靠对应的 `pom.properties`
artifactId，或原 JAR 文件名去掉 `.jar`；两者没有优先级。发生重名时可以在该名称前后增加
可追溯的路径限定或稳定后缀；没有重名时也可以使用不破坏原 JAR 对应关系的稳定限定。module
目录名可以不同，但 Maven `artifactId` 必须使用选定的 module 名。自行声明的候选坐标不是
命名证据。各分类所需的最小证据见下文；未知组件必须有 `blocker`。

对 Evaluate 的私有候选改报为 `removed_unused`、`connect_provided` 或 `license` 时，不增加
另一套重复状态字段，但 `rationale` 和 evidence 必须分别证明：保留代码及运行时引用已不再
使用它、目标 Connect 运行时确实提供它，或其用途仅属于已删除的 License 路径。仅凭 JAR
名称或期望的处置结果不构成证据。

每个 `plugin_owned` 或 `private_rewritten` 原 JAR 必须映射到唯一 source module，且每个
source module 也必须通过 `project-manifest.yaml` 的 `source_jar` 反向指向唯一原 JAR。
禁止把多个 JAR 合并到一个 module 或把一个 JAR 拆到多个 module。其他 Maven 辅助 module
不受这条 JAR 映射规则限制。

### `analysis/decompilation.yaml`

```yaml
schema_version: 1
tool:
  name: cfr
  version: 0.152
  command: cfr --outputdir <temporary-dir> <jar>
classes:
  - original_class: io.confluent.example.ExampleConnector
    source_module: example-connector
    source_path: example-connector/src/main/java/io/automq/example/ExampleConnector.java
    status: recovered
    evidence: [evidence/decompilation/example-connector.txt]
source_recovery_complete: true
unresolved_classes: []
```

`status` 为 `recovered`、`compatibility_wrapper` 或 `unresolved`。文件记录需要足以说明各
source module 的恢复范围和未解决内容，但不要求每个最终 Java 文件都有一条记录，也不限制
Maven 使用固定 source root。成功状态不能遗留影响构建或运行的未恢复插件自有或私有改写
class。

### `analysis/dependencies.yaml`

公开依赖的坐标、实际命中的公共仓库和 evidence 记录在 `component-map.yaml`，无需在本文件
重复。`removed_unused`、`connect_provided` 和 `license` 的理由与 evidence 也只需在
`component-map.yaml` 记录一次。`dependencies.yaml` 重点记录需要源码改写的私有依赖和未解决
项；成功状态不能保留 `unknown` 或其他未解释项。

每个 `private_rewritten` 依赖必须与 component map 中的同一路径和 `source_module` 对应，
并使用以下可审计结构：

```yaml
schema_version: 1
dependencies:
  - archive_path: lib/private-tools-1.0.0.jar
    classification: private_rewritten
    source_module: private-tools
    usage:
      evidence: [evidence/dependencies/private-tools-usage.txt]
    public_resolution:
      status: unavailable
      repositories: [maven_central, confluent_public]
      evidence: [evidence/dependencies/private-tools-resolution.txt]
unresolved: []
```

`private_rewritten` 的 usage evidence 必须证明保留代码或运行时引用仍使用该通用工具；仅仅
出现在 ZIP 中不算使用。`public_resolution` 必须同时覆盖 Maven Central 和 Confluent 公共
仓库；超时、认证失败或临时仓库错误不能作为 `unavailable` 证据。满足上述条件的通用私有
工具必须源码改写，最终产物不得继续保留其原二进制或静默删除调用。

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
      source_module: example-connector
dynamic_references:
  - kind: service_loader
    original: META-INF/services/org.apache.kafka.connect.connector.Connector
    rewritten: META-INF/services/org.apache.kafka.connect.connector.Connector
    verified: true
breaking_changes: []
unresolved: []
```

`plugin_owned` 和 `private_rewritten` 源码中的 `io.confluent.*` 包必须迁移到对应的
`io.automq.*`，并保留 `io.confluent` 后面的包路径。入口类可以保留原始 FQCN 作为薄兼容
层，但必须属于 Evaluate 已识别的 Connector/Task，且不能把主要业务逻辑留在兼容层。只需
记录和验证受本次包迁移影响的 ServiceLoader、反射、类名配置、Manifest 和资源引用；不要求
复制 Evaluate 中未受影响的全部动态引用。
最终编译使用的生产源码和打包的运行时资源不得继续引用已迁移私有实现的旧包名，明确保留
的兼容入口除外。非 `io.confluent.*` 私有源码不要求迁移；如工程重构确有需要，可以依据
项目设计调整。公共依赖的实际包名不受本迁移规则影响。

## 工程与 E2E

### `project-manifest.yaml`

必须描述 `project_root`、Connector 名称和版本、实际参与构建的 module，以及生成
distribution 和承载 E2E 测试的位置。每个 source module 记录唯一的 `source_jar`。module
目录、packaging、source root、profile、辅助 module 和依赖声明方式可以根据工程需要选择；
source module 的 Maven `artifactId` 使用 component map 中选定的 module 名。除此之外只检查
JAR 到 source module 的映射和最终构建结果。

```yaml
schema_version: 1
project_root: project/example-connector
connector_name: example-connector
version: 1.0.0
modules:
  - name: example-connector
    path: example-connector
    kind: source
    source_jar: lib/example-connector-1.0.0.jar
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

所有 source module 的 `source_jar -> name` 集合必须与 component map 中全部
`plugin_owned`、`private_rewritten` 组件的 `archive_path -> source_module` 集合完全一致。
干净构建必须实际编译这些 source module，distribution ZIP 必须包含其有效产物且不能用原始
插件自有或已源码改写的私有 JAR 替代。生产 source/distribution 模块不得通过 Maven
`systemPath` 或 `system` scope 把这些原二进制带回构建。契约不限定 reactor、profile、module
数量或直接依赖写法，也不禁止与这些原始 JAR 无关的 `system` 依赖；manifest 只需如实描述
最终工程。

### `e2e-migration.yaml`

必须记录使用的 Evaluate attempt、源 ZIP 指纹、完整的 `BASELINE_PASSED` 场景 ID、迁移到
项目中的路径、`test-contract.yaml` 路径和 evidence。场景集合必须与 Evaluate 的
`behavior-baseline.yaml` 完全一致；不得删除场景或把 `NOT_APPLICABLE`、`ORIGINAL_FAILED`
场景伪装成基线。

### `build-summary.yaml`

记录实际执行的 Maven 命令、退出码、构建状态、distribution ZIP 路径、是否保留产物、
ZIP 实际包含的 source module、内容清单 evidence，以及 Maven 日志 evidence：

```yaml
schema_version: 1
status: SUCCEEDED
command: mvn -B clean package -DskipTests
exit_code: 0
cleaned: true
distribution_zip:
  path: distribution/target/example-connector-1.0.0.zip
  retained: false
  included_source_modules: [example-connector, private-tools]
  contents_evidence: [evidence/build/distribution-contents.txt]
evidence: [evidence/build/maven.log]
```

成功构建时，`included_source_modules` 必须与 project manifest 中的全部 source module
一致；`contents_evidence` 是清理前从实际 ZIP 捕获的内容清单，用于证明这些 module 的构建
产物已进入最终分发包。这只验证最终结果，不限制 Maven reactor、profile 或依赖声明方式。
构建在 ZIP 生成前失败时可以省略整个 `distribution_zip`。推荐在收集清单后将 `retained`
设为 `false` 并清理 `target/`，因为最终发布只能使用 E2E 实际测试过的 ZIP。

## 指纹

`project-fingerprint.txt` 只有一行 64 位小写 SHA-256。算法按相对路径排序，纳入文件大小、
权限模式和内容 SHA-256；排除 `target/`、`.git`、IDE/缓存目录、`.DS_Store` 及临时日志。
提交脚本会重新计算当前 `project/`，因此源码、POM、资源或 E2E 测试在构建后发生任何变化
都必须重新构建并更新指纹。
