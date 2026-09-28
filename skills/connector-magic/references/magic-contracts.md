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
`removed_unused`、`connect_provided`、`license` 或 `unknown`。插件自有和源码改写组件必须用
`source_module` 记录源码实际落入的 module。每个 `plugin_owned` JAR 必须拥有独立 source
module；该 module 名可以使用确实属于原 JAR、且能与文件名可靠对应的 `pom.properties`
artifactId，或原 JAR 文件名去掉 `.jar`，两者没有优先级。发生重名时可以增加可追溯的路径
限定或稳定后缀。module 目录名可以不同，但 Maven `artifactId` 必须使用选定的 module 名。
自行声明的候选坐标不是命名证据。各分类所需的最小证据见下文；未知组件必须有 `blocker`。

对 Evaluate 的私有候选改报为 `removed_unused`、`connect_provided` 或 `license` 时，不增加
另一套重复状态字段，但 `rationale` 和 evidence 必须分别证明：保留代码及运行时引用已不再
使用它、目标 Connect 运行时确实提供它，或其用途仅属于已删除的 License 路径。仅凭 JAR
名称或期望的处置结果不构成证据。

`private_rewritten` 只使用少量工具类时，只恢复实际使用的类及其必要支撑代码，并可将
`source_module` 指向合适的现有 source module；不要求恢复整个依赖 JAR，也不为满足 JAR
映射而要求新建 module。改写内容较多、内聚且领域独立时，可以为它建立独立 source module；
此时 module 名和 Maven `artifactId` 按上述规则保持与原 JAR 可追溯。每个不同的
`source_module` 都必须出现在 `project-manifest.yaml`，但多个源码改写依赖可以落入同一个
已有 module。

### `analysis/decompilation.yaml`

```yaml
schema_version: 1
tool:
  name: cfr
  version: 0.152
  command: cfr --outputdir <temporary-dir> <jar>
classes:
  - archive_path: lib/example-connector-1.0.0.jar
    original_class: io.confluent.example.ExampleConnector
    source_module: example-connector
    source_path: example-connector/src/main/java/io/automq/example/ExampleConnector.java
    status: recovered
    evidence: [evidence/decompilation/example-connector.txt]
source_recovery_complete: true
unresolved_classes: []
```

`status` 为 `recovered` 或 `unresolved`。文件记录需要足以说明各 source module 的恢复范围
和未解决内容，但不要求每个最终 Java 文件都有一条记录，也不限制 Maven 使用固定 source
root。每个 `plugin_owned` 或 `private_rewritten` 组件至少有一条 class 记录；当多个原始 JAR
的源码落入同一个 module 时，各记录必须用 `archive_path` 标明来源。
`source_recovery_complete: true` 表示构建、保留行为、运行时和基线测试实际需要的源码均已
恢复，不表示私有依赖 JAR 中每个 class 都已恢复；`unresolved_classes` 也只记录这个实际需要
范围内的未解决 class。成功状态不能遗留影响构建或运行的未恢复插件自有或私有改写 class。

生成的 Java 类注释只保留长期有用的语义或设计说明，不得写入反编译工具、恢复步骤、包迁移
过程等执行信息；这些审计信息记录在本文件和 evidence 中。没有必要说明的内容时不写类注释，
并移除同包类型 import 和未使用 import。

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
    source_module: example-connector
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
工具必须源码改写，最终产物不得继续保留其原二进制或静默删除调用。示例中的
`example-connector` 表示少量工具源码并入现有 module；若内容较多、内聚且领域独立，也可以
用按原 JAR 可追溯命名的独立 module。

### `analysis/compatibility.yaml`

```yaml
schema_version: 1
entrypoints:
  - original_class: io.confluent.example.ExampleConnector
    implementation_class: io.automq.example.ExampleConnector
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
    evaluate_reference: service_loaders[0]
    original: io.confluent.example.ExampleConnector
    rewritten: io.automq.example.ExampleConnector
    verified: true
breaking_changes:
  - 原 io.confluent.example.ExampleConnector 入口不再保留。
unresolved: []
```

`plugin_owned` 和 `private_rewritten` 源码中的 `io.confluent.*` 包必须迁移到对应的
`io.automq.*`，并保留 `io.confluent` 后面的包路径。不得保留原始 FQCN 的实现或兼容 wrapper；
Evaluate 识别的 Connector/Task 必须把迁移后的类作为新入口。只需记录和验证受本次包迁移
影响的 ServiceLoader、反射、类名配置、Manifest 和资源引用；不要求复制 Evaluate 中未受
影响的全部动态引用。
`evaluate_reference` 使用 Evaluate `analysis/dynamic-loading.yaml` 中的
`<字段名>[<从零开始的序号>]` 定位原始动态引用，例如 `service_loaders[0]`、
`reflection_sites[1]` 或 `class_name_configs[0]`。Evaluate 记录中明确列出的运行时目标类名
（例如 ServiceLoader provider、反射 target、类名配置默认值或 Manifest 类名）若受本次
package 迁移影响，必须由恰好一个 `dynamic_references` 条目引用；调用反射的 `class`、
`archive_path`、`role`、`evidence` 等分析元数据本身不触发此要求。未受迁移影响的项不要求
重复记录，Magic 新发现且 Evaluate 中没有对应项的动态引用也可以不填写
`evaluate_reference`。填写时必须指向 Evaluate 实际存在的条目，且不能被多个迁移条目重复
引用。
最终编译使用的生产源码和打包的运行时资源不得继续引用已迁移插件自有或私有实现的旧包名。
非 `io.confluent.*` 私有源码不要求迁移；如工程重构确有需要，可以依据项目设计调整。公共
依赖的实际包名不受本迁移规则影响。`original_class` 只记录 Evaluate 入口和迁移来源，不表示
项目仍生成该类。`entrypoints` 必须逐项覆盖 Evaluate 识别的全部 Connector/Task，且每个
`implementation_class` 必须对应实际恢复的生产源码。

## 工程与 E2E

### `project-manifest.yaml`

必须描述 `project_root`、Connector 名称和版本、实际参与构建的 module，以及生成
distribution 和承载 E2E 测试的位置。每个 source module 用唯一的 `source_jar` 记录其 owner：
插件自有 module 的 owner 是对应 `plugin_owned` JAR；独立的私有改写 module 的 owner 是对应
`private_rewritten` JAR。并入现有 module 的私有源码不增加 manifest module，也不改变该
module 的 owner。module 目录、packaging、source root、profile、辅助 module 和依赖声明方式
可以根据工程需要选择；source module 的 Maven `artifactId` 使用 component map 中 owner
组件选定的 module 名。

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

每个 `plugin_owned` 组件必须是一个 source module 的唯一 owner；只有独立成 module 的
`private_rewritten` 组件才作为 owner 出现在 `source_jar`。component map 中每个不同的
`source_module` 都必须在 manifest 中存在，而 manifest 中每个 source module 也必须有且仅有
一个 owner。干净构建必须实际编译这些 source module，distribution ZIP 必须包含其有效产物，
且不能用原始插件自有或已源码改写的私有 JAR 替代。生产 source/distribution 模块不得通过
Maven `systemPath` 或 `system` scope 把这些原二进制带回构建。契约不限定 reactor、profile、
module 数量或直接依赖写法，也不禁止与这些原始 JAR 无关的 `system` 依赖；manifest 只需
如实描述最终工程。所有 source、distribution 和 auxiliary module 的生产源码与资源都会
参与旧包名扫描；`e2e-tests` 不属于生产模块。

### `e2e-migration.yaml`

必须记录使用的 Evaluate attempt、源 ZIP 指纹、完整的 `BASELINE_PASSED` 场景 ID、迁移到
项目中的路径、`test-contract.yaml` 路径和 evidence。场景集合必须与 Evaluate 的
`behavior-baseline.yaml` 完全一致；不得删除场景或把 `NOT_APPLICABLE`、`ORIGINAL_FAILED`
场景伪装成基线。E2E 测试源码必须按迁移后的包名、Connector/Task 入口和必要的工程布局进行
调整，不能原样使用已经引用旧包名的 Evaluate 测试代码；场景、测试夹具、输入、执行动作、
规范化器和断言语义必须保持一致。`copied_paths` 记录基线材料迁入项目后的路径，不表示文件
内容必须逐字复制。

```yaml
schema_version: 1
status: COMPLETE
evaluate_attempt: evaluate-0001
source_zip_sha256: <work-item.yaml 中的 SHA-256>
baseline_scenario_ids: [basic-record]
scenario_migrations:
  - scenario_id: basic-record
    evaluate_test_source: outputs/e2e-tests/src/test/java/example/BasicRecordTest.java
    migrated_test_source: e2e-tests/src/test/java/example/BasicRecordTest.java
    adaptations:
      - 将 Connector 入口从 io.confluent.example.ExampleConnector 调整为 io.automq.example.ExampleConnector。
    evidence: [evidence/e2e/basic-record-migration.txt]
copied_paths:
  - e2e-tests/pom.xml
  - e2e-tests/src/test/java/example/BasicRecordTest.java
test_contract: e2e-tests/test-contract.yaml
evidence: [evidence/e2e/migration.txt]
```

`scenario_migrations` 必须逐项且仅一次覆盖 `baseline_scenario_ids`。每项的
`evaluate_test_source` 必须与 Evaluate `scenario-catalog.yaml` 中该场景的 `test_source`
一致；`migrated_test_source` 必须是 `e2e-tests` module 内实际存在的 Java 测试源码。
`adaptations` 和 `evidence` 均不能为空：前者简要记录包名、入口或工程布局等实际适配，后者
提供可定位的迁移证据。契约只建立场景、来源测试和迁移后测试之间的可追溯关系，不比较源码
文本，也不限定测试类结构或具体改写方式。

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
  included_source_modules: [example-connector]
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
