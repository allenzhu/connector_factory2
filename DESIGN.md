# Kafka Connect 插件改写 Harness 设计

> 状态：草案
> 日期：2026-09-26

## 1. 背景

本项目用于根据一个可访问的 Kafka Connect 插件 ZIP 链接，将插件转换为可维护、可构建、可测试、可重新发布的 Maven 源码工程。

系统以原始插件的实际运行行为为基线，通过静态分析、动态执行、反编译、依赖还原和源码改写生成新工程。生成工程必须能够重新构建插件 ZIP，并在 Kafka Connect 中通过与原始插件一致的端到端测试。

整个过程采用证据驱动的半自动化方式。首版以“人工触发单个阶段、Skill 完成阶段任务”为主要执行方式，便于调试和审计。后续增加独立的流程编排 Skill，将相同的阶段入口串联起来实现自动执行。系统不承诺任意插件都能自动转换成功；遇到信息不足、环境缺失或当前能力无法处理的情况时，阶段可以请求人工介入或明确声明不支持。

## 2. 目标与非目标

### 2.1 目标

1. 以插件名称和原始 ZIP 链接作为最小输入创建唯一工作项。
2. 提取插件版本、内容指纹、文件清单和组件信息。
3. 按约定的行为维度分析插件，生成可执行 E2E 测试，并在原始 ZIP 上运行。
4. 只将已经在原始 ZIP 上测试通过的场景纳入可复现、可机器判定的行为基线。
5. 将插件自有 class 恢复为可读 Java 源码。
6. 将可公开获取的第三方依赖还原为 Maven 坐标。
7. 去除 License 校验逻辑和相关依赖，并移除指定的 Confluent copyright 声明。
8. 将插件自有实现和源码改写私有工具中的 `io.confluent.*` 包迁移到对应的
   `io.automq.*`。
9. 除入口类迁移到最新的 `io.automq.*` 实现外，默认保持原插件的外部可观察行为契约兼容。
10. 将插件自有 JAR 分别组织为按原 JAR 命名、去掉已确认版本号片段后的源码模块；私有依赖只恢复
    实际使用的代码，少量工具类可并入现有模块，内容较多、内聚且领域独立时可按去掉已确认版本号
    片段后的原 JAR 可追溯名新建模块。对生成的 Java 源执行一次保守的 OpenRewrite AST 格式归一化，
    生成工程还包含 distribution
    模块和 `e2e-tests` 模块。`source_jar`、POM `<version>` 和 distribution ZIP 名仍保留真实
    版本。
11. 使用 Kafka 和 Kafka Connect 3.9.1 执行生成插件的 E2E 测试。
12. E2E 失败后形成结构化问题记录，由 Optimize 修复并重新执行 E2E。
13. 仅发布当前源码最近一次 E2E 成功验证过的插件 ZIP。
14. 每个阶段都可以独立人工触发和重复执行；在此基础上支持可选的整体自动编排。

### 2.2 非目标

1. 不保证任意第三方 ZIP 都能成功恢复为源码工程。
2. 不要求新旧实现的源码结构、内部算法或字节码一致。
3. 不要求测试结果逐字节一致；允许预先声明且可解释的规范化和容差。
4. 首版不支持多用户或多租户隔离。
5. 首版假设所有输入 ZIP 均可信，允许阶段直接在宿主机执行。
6. 不建设跨 Connector 共享的外部系统 Test Environment Provider 框架。
7. 不将许可证或授权判断作为流水线硬门禁。
8. 不使用数据库作为工作项和流水线状态的必要依赖。

## 3. 核心设计原则

### 3.1 行为证据优先

反编译源码只能帮助理解实现，不能单独证明插件行为。Evaluate 必须生成可执行 E2E 测试并在原始插件上运行。只有在原始 ZIP 上通过的场景才能进入行为基线；不适用或未通过的场景必须保留分析结论、原因和证据，但不能作为已验证基线。

### 3.2 外部可观察语义等价

新插件不要求复制原实现细节，但必须在约定的测试范围内保持以下外部语义：

- Connector 类型和迁移后入口类的可加载性；
- 配置键、默认值、校验规则和敏感配置行为；
- 数据范围、映射规则及 key/value/header/schema；
- topic、partition 和外部对象之间的映射；
- Task 划分、再分配和扩缩容行为；
- offset/checkpoint 提交与故障恢复位置；
- 消息保障、幂等性、重复范围和顺序性；
- 错误分类、重试、容错和 DLQ 行为；
- 批处理、背压和性能边界；
- Schema 演进行为；
- 日志、指标和主要运维操作；
- 外部系统、Kafka Connect worker 和 Kafka 中断后的恢复结果。

时间戳、随机 ID、临时路径、批次边界等非确定内容必须通过显式规范化器或容差处理，不允许在断言中无条件忽略。

### 3.3 Core 轻量，Skill 承载领域能力

Harness Core 是所有 Skill 共用的轻量公共代码，只实现确定性的持久化、文件契约和阶段执行生命周期，不包含插件分析、反编译、源码改写或 Connector 专属测试逻辑。它不主动决定下一阶段，也不承担整体流程调度。

六个阶段 Skill 独立承担各自领域工作，通过标准文件和 Harness Core 交互。每个阶段 Skill 都可以被人工直接触发；流程编排 Skill 只是后续增加的上层调用者。

### 3.4 文件即状态

工作项、任务、结果和证据全部保存到文件系统。`task.yaml` 和 `result.yaml` 用于机器处理，`report.md` 用于人工阅读，`outputs/` 保存可供后续阶段消费的产物，`evidence/` 保存支持阶段结论的原始证据。

协议字段名、目录名、命令名和机器状态值保持英文，以保证契约稳定；Skill 说明、报告、证据摘要、错误摘要和其他面向人工的自由文本统一使用中文。归档内的原始文件名、类名、Manifest 字段和第三方元数据按原样记录，不做翻译。

### 3.5 历史 attempt 不覆盖

每次执行阶段都创建新的 `attempt_id`。已完成 attempt 的任务、结果、报告和证据不得被后续重试覆盖。

`project/` 是当前可编辑源码状态，不要求每次修改都创建不可变源码快照。

## 4. 总体架构

```text
                         人工触发
                             |
                   +---------v----------+
                   |    阶段 Skill      |
                   | Init/Evaluate/...  |
                   +---------+----------+
                             |
                   +---------v----------+
                   |    Harness Core    |
                   |--------------------|
                   | 持久化             |
                   | 标准文件格式       |
                   | attempt 生命周期   |
                   | 前置条件检查       |
                   | 校验和/加锁        |
                   +---------+----------+
                             |
                work-items/<work_item_id>/

     后续可选自动模式：

                   +--------------------+
                   | 流程编排 Skill      |
                   | 仅负责调度         |
                   +---------+----------+
                             |
                   调用相同的阶段入口
                             |
                         阶段 Skill
```

### 4.1 Harness Core 职责

Harness Core 作为公共代码库被每个阶段 Skill 和流程编排 Skill 使用，负责：

- 创建和定位工作项；
- 根据源链接临时获取 ZIP，并在每次使用前校验内容指纹；
- 以规范化插件名称和源 ZIP SHA-256 组成工作项身份；相同 ZIP 使用不同名称时允许创建独立工作项；
- 解析阶段依赖，并使用各前置阶段最新的成功结果；
- 创建唯一 `attempt_id`；
- 生成阶段 `task.yaml`；
- 提供统一的阶段执行入口和结果提交接口；
- 校验 `result.yaml` 和必要输出；
- 更新 `pipeline.yaml`；
- 对关键元数据采用临时文件加原子重命名写入；
- 防止同一工作项被两个 Core 进程同时修改；
- 计算源码和发布产物指纹；
- 将中断且未产生结果的 attempt 收敛为 `FAILED`，再允许人工或编排 Skill 创建新 attempt。

阶段 Skill 依赖的最小公共接口可以抽象为：

- `prepare_attempt(work_item_id, stage, trigger)`：校验前置条件、创建 attempt 并生成 `task.yaml`；
- `load_task(attempt_id)`：读取并校验不可变任务上下文；
- `commit_result(attempt_id, result)`：校验结果、登记 attempt 并更新 `pipeline.yaml`；
- `get_latest_successful(stage)`：获取阶段最新成功结果，供后续阶段建立输入引用。

Harness Core 不负责：

- 理解 Connector 业务行为；
- 编写或修改 Connector 源码；
- 决定具体外部系统如何启动；
- 生成 Connector 专属测试数据；
- 分析 E2E 失败的业务根因；
- 自动触发下一阶段；
- 决定 Optimize 的修复策略。

### 4.2 阶段 Skill

建议使用以下 Skill 目录：

```text
skills/
├── connector-init/
├── connector-evaluate/
├── connector-magic/
├── connector-optimize/
├── connector-e2e/
├── connector-publish/
└── connector-orchestrator/
```

每个阶段 Skill 必须：

1. 通过 Harness Core 请求创建阶段 attempt，并读取 Core 生成的 `task.yaml`。
2. 只消费 `task.yaml` 明确引用的输入。
3. 在当前 attempt 下生成 `result.yaml`、`report.md`、`outputs/` 和 `evidence/`。
4. 通过 Harness Core 提交结果，不直接修改 `pipeline.yaml` 或其他 attempt 的内容。
5. 对所有结论提供可定位的输出或证据引用。
6. 返回四种结果之一：`SUCCEEDED`、`FAILED`、`NEEDS_HUMAN`、`UNSUPPORTED`。
7. 不负责调用下一阶段；阶段完成后是否继续由人工或流程编排 Skill 决定。

阶段 Skill 的人工入口和自动入口必须使用同一套 Core API。人工入口用于调试、补充输入和重跑；自动入口由 `connector-orchestrator` 使用。

Magic 和 Optimize 可以修改 `project/`；Publish 可以写入 `releases/`，并在当前请求明确授权后把经过 E2E 验证的工程副本写入固定 GitHub 仓库。Publish 的 Git 操作必须在临时副本中完成，不得修改 `project/`。其他 Skill 原则上不得修改这两个目录中的源码或发布内容。

### 4.3 流程编排 Skill

`connector-orchestrator` 是可选的上层 Skill，首版可以在阶段 Skill 和 Core 稳定后实现。它只负责：

- 读取 `pipeline.yaml` 和各阶段 `result.yaml`；
- 选择满足前置条件的下一个阶段；
- 调用与人工执行相同的阶段入口；
- 在阶段成功后自动推进；
- 在 `NEEDS_HUMAN`、`UNSUPPORTED` 或普通 `FAILED` 时按策略暂停；
- 在 E2E 失败时编排 `Optimize -> E2E` 循环；
- 记录编排运行的策略、次数和停止原因。

它不实现任何 Connector 分析、反编译、源码修改、测试断言或故障注入逻辑，也不复制阶段 Skill 的领域规则。

## 5. 目录结构

```text
connector_factory2/
├── README.md
├── DESIGN.md
├── .gitignore
├── harness-core/
│   ├── README.md
│   └── <共享实现>
├── skills/
│   ├── connector-init/
│   ├── connector-evaluate/
│   ├── connector-magic/
│   ├── connector-optimize/
│   ├── connector-e2e/
│   ├── connector-publish/
│   └── connector-orchestrator/
└── work-items/
    └── <work_item_id>/
        ├── work-item.yaml
        ├── pipeline.yaml
        ├── project/
        │   └── <connector_name>/
        ├── stages/
        │   ├── 01-init/
        │   │   └── attempts/<attempt_id>/
        │   │       ├── task.yaml
        │   │       ├── result.yaml
        │   │       ├── report.md
        │   │       ├── outputs/
        │   │       └── evidence/
        │   ├── 02-evaluate/
        │   │   └── attempts/<attempt_id>/...
        │   ├── 03-magic/
        │   │   └── attempts/<attempt_id>/...
        │   ├── 04-optimize/
        │   │   └── attempts/<attempt_id>/...
        │   ├── 05-e2e/
        │   │   └── attempts/<attempt_id>/...
        │   └── 06-publish/
        │       └── attempts/<attempt_id>/...
        └── releases/
            └── <connector_name>/
                ├── <connector_name>_<version>.zip
                ├── <connector_name>_<version>.zip.sha256
                └── release.yaml
```

工作项不保存原始 ZIP 的完整副本。`work-item.yaml` 只保存 ZIP 链接、内容指纹、大小和解析元数据。Core 或 Skill 使用 ZIP 时将其下载到工作项之外的临时目录或非版本化缓存，校验 SHA-256 后使用，并在任务结束后按运行策略清理。

官方文档、示例配置和其他补充信息同样优先保存链接及元数据，不要求复制到工作项。源链接失效时，可以为同一工作项补充新链接，但新链接解析出的 ZIP 必须与既有 SHA-256 一致。

## 6. 文件契约

所有 YAML 文件必须包含 `schema_version`。时间统一使用带时区的 ISO 8601 格式。

### 6.1 `work-item.yaml`

`work-item.yaml` 保存不会随阶段执行频繁变化的工作项身份和输入信息。

```yaml
schema_version: 1
work_item_id: jdbc-source-a1b2c3d4
created_at: 2026-09-24T10:00:00+08:00

connector:
  name: jdbc-source
  normalized_name: jdbc-source
  version: 1.2.3

source:
  references:
    - uri: https://downloads.example.com/jdbc-source-1.2.3.zip
      kind: original
      added_at: 2026-09-24T09:50:00+08:00
  resolved_uri: https://cdn.example.com/artifacts/jdbc-source-1.2.3.zip
  sha256: "..."
  size_bytes: 12345678
  etag: '"abc123"'
  last_modified: 2026-09-20T08:00:00Z
  verified_at: 2026-09-24T10:00:00+08:00

documents:
  - uri: https://docs.example.com/jdbc-source/1.2.3/guide
    kind: official_documentation

execution_assumptions:
  trust_model: trusted_single_user
  execution_mode: host
```

工作项身份由 `connector.normalized_name` 和源 ZIP 的 SHA-256 共同决定。Init 临时下载链接内容并计算 SHA-256 后再创建或定位工作项：相同规范化名称和相同内容返回已有 `work_item_id`，相同 ZIP 使用不同名称则创建不同工作项。不同链接只要解析出的内容和规范化名称相同，就应复用同一个工作项，并将新链接追加到 `source.references`。

每次需要原始 ZIP 时，Core 按 `source.references` 获取内容并验证 SHA-256。链接不可访问时返回 `NEEDS_HUMAN`，允许人工补充新的源链接；内容与既有 SHA-256 不一致时不得继续使用该链接。完整 ZIP 不得写入工作项目录、attempt outputs 或 evidence。

### 6.2 `pipeline.yaml`

`pipeline.yaml` 是阶段执行摘要，不替代各 attempt 的 `result.yaml`。它记录各阶段最近一次执行和最近一次成功结果，但不代表存在一个必须按顺序推进的“当前阶段”。首版以人工触发为主，因此重新执行某个阶段不会自动删除、修改或标记其后续阶段的历史结果；是否重新执行后续阶段由人工保证，或由流程编排 Skill 根据最新前置结果决定。

```yaml
schema_version: 1
work_item_id: jdbc-source-a1b2c3d4
pipeline_version: 1
updated_at: 2026-09-24T11:00:00+08:00
last_trigger:
  mode: manual
  stage: e2e
  attempt_id: e2e-0002

stages:
  init:
    latest_attempt: init-0001
    latest_successful_attempt: init-0001
    attempts: [init-0001]
    status: SUCCEEDED
  evaluate:
    latest_attempt: evaluate-0002
    latest_successful_attempt: evaluate-0002
    attempts: [evaluate-0001, evaluate-0002]
    status: SUCCEEDED
  magic:
    latest_attempt: magic-0001
    latest_successful_attempt: magic-0001
    attempts: [magic-0001]
    status: SUCCEEDED
  optimize:
    latest_attempt: optimize-0002
    latest_successful_attempt: optimize-0002
    attempts: [optimize-0001, optimize-0002]
    status: SUCCEEDED
  e2e:
    latest_attempt: e2e-0002
    latest_successful_attempt: e2e-0002
    attempts: [e2e-0001, e2e-0002]
    status: SUCCEEDED
  publish:
    latest_attempt: null
    latest_successful_attempt: null
    attempts: []
    status: null
```

未执行阶段的 `latest_attempt` 和 `latest_successful_attempt` 为 `null`，其 `status` 为 `null`。`latest_attempt` 指该阶段最近一次已经提交并通过 Core 校验的结果，不论结果状态；`latest_successful_attempt` 指最近一次状态为 `SUCCEEDED` 的结果。阶段前置条件默认引用 `latest_successful_attempt`，而阶段状态展示使用 `latest_attempt` 的状态。历史 attempt 仍保留在 `attempts` 中。执行中的 attempt 以已经存在 `task.yaml` 但尚不存在 `result.yaml` 表示，不额外扩展阶段结果枚举。

### 6.3 `task.yaml`

`task.yaml` 是 Core 为一次阶段执行创建的不可变任务描述。它既可以由人工触发，也可以由流程编排 Skill 请求创建。

```yaml
schema_version: 1
work_item_id: jdbc-source-a1b2c3d4
attempt_id: evaluate-0002
stage: evaluate
created_at: 2026-09-24T11:00:00+08:00

trigger:
  mode: manual
  requested_by: user

skill:
  name: connector-evaluate
  version: 1

paths:
  work_item: .
  attempt: stages/02-evaluate/attempts/evaluate-0002

inputs:
  source:
    metadata: work-item.yaml
    expected_sha256: "..."
  init_result: stages/01-init/attempts/init-0001/result.yaml
  archive_manifest: stages/01-init/attempts/init-0001/outputs/archive-manifest.yaml

prerequisites:
  - stage: init
    attempt_id: init-0001
    result: stages/01-init/attempts/init-0001/result.yaml

runtime:
  original_evaluation:
    selection: package_origin
    confluent_image: confluentinc/cp-kafka-connect:7.9.6
    open_source_kafka_version: 3.9.1
    open_source_kafka_connect_version: 3.9.1
  rewritten_e2e:
    kafka_version: 3.9.1
    kafka_connect_version: 3.9.1
```

实际路径应使用从工作项根目录可稳定解析的相对路径，Core 在调用 Skill 前负责解析和校验。

### 6.4 `result.yaml`

```yaml
schema_version: 1
work_item_id: jdbc-source-a1b2c3d4
attempt_id: e2e-0002
stage: e2e
status: SUCCEEDED
started_at: 2026-09-24T11:00:01+08:00
finished_at: 2026-09-24T11:23:45+08:00
summary: 所有必需的基线场景均已通过。

outputs:
  - path: outputs/test-summary.yaml
    sha256: "..."
  - path: outputs/tested-artifact.zip
    sha256: "..."

evidence:
  - path: evidence/maven.log
  - path: evidence/connect-worker.log
  - path: evidence/scenarios/

issues: []
project_fingerprint: "..."
```

状态要求：

- `SUCCEEDED`：本阶段所有强制验收条件满足。
- `FAILED`：本次尝试未成功，但修复或重试后可能继续。
- `NEEDS_HUMAN`：缺少无法可靠自动推导的信息、环境、凭据或决策。必须列出所需人工动作。
- `UNSUPPORTED`：当前 Harness 能力明确无法处理，必须说明不支持的能力和证据。

`FAILED`、`NEEDS_HUMAN` 和 `UNSUPPORTED` 必须在 `issues` 中至少包含一个结构化问题。

### 6.5 `report.md`

`report.md` 面向人工阅读，至少包含：

- 本次 attempt 的目标；
- 执行概要；
- 关键发现；
- 验收结果；
- 失败或不支持原因；
- 输出和证据索引；
- 下一步建议。

### 6.6 问题记录

E2E 失败必须生成 `outputs/issues.yaml`，供 Optimize 直接消费。

```yaml
schema_version: 1
issues:
  - id: E2E-OFFSET-001
    category: offset_recovery
    severity: critical
    scenario: worker-restart-after-partial-batch
    summary: 生成的连接器在重启后重复发送已经提交的记录。
    expected: 从 offset 120 继续处理，且不产生重复输出。
    actual: 再次发送了第 111 条至第 120 条记录。
    reproducible: true
    evidence:
      - evidence/scenarios/worker-restart/connect-worker.log
      - evidence/scenarios/worker-restart/observed-records.json
    suggested_action: 检查 JdbcSourceTask 中的 offset 提交时机。
```

## 7. 状态机

阶段依赖关系如下，但默认不会自动沿依赖关系推进：

```text
Init -> Evaluate -> Magic -> Optimize -> E2E -> Publish
                              ^          |
                              |          |
                              +-- FAILED-+
```

人工执行路径：

```text
用户选择阶段 -> Harness Core 校验前置条件 -> 创建 attempt
                                      -> 阶段 Skill 执行
                                      -> Core 校验并登记 result
```

自动执行路径：

```text
流程编排 Skill -> 读取最新阶段结果 -> 调用同一阶段入口
                                      -> 根据结果决定是否继续
```

阶段执行规则：

1. 人工可以触发任意阶段，但该阶段的所有前置阶段必须存在 `SUCCEEDED` 的结果。
2. Core 为每次执行创建新的 `attempt_id`，不覆盖历史 attempt。
3. 阶段执行使用各前置阶段最新的成功 attempt；前置阶段重新成功后，后续新执行自然使用新的结果。
4. 阶段成功后，人工模式停止在当前阶段；只有流程编排 Skill 才会按策略自动触发下一阶段。
5. E2E 返回 `FAILED` 时，人工可以根据问题记录触发 Optimize；编排模式可以自动创建 Optimize attempt。
6. Optimize 修复完成并返回 `SUCCEEDED` 后，人工或编排 Skill 再触发新的 E2E attempt。
7. 任一阶段返回 `NEEDS_HUMAN` 时停止当前自动循环；人工补充信息后重新触发同一阶段。
8. 任一阶段返回 `UNSUPPORTED` 时停止自动流程，但保留全部工作项和证据。
9. 非 E2E 阶段返回 `FAILED` 时默认停止，由人工决定是否重跑或调整输入。
10. 重新执行某阶段不会自动修改或删除后续阶段的历史结果；前期允许由人工保证后续结果是否仍然适用。
11. Publish 只有在当前 `project/` 与最近一次成功 E2E 的 `project_fingerprint` 一致时才能开始。
12. Publish 先写入本地 release，再在明确授权后把工程的临时副本发布到固定仓库 `allenzhu/<normalized_name>`；它始终不修改 `project/`。
13. 只有 GitHub 的权威 GET 查询明确返回 `404` 时才能新建仓库；成功响应的 canonical `full_name` 必须与固定目标一致。重命名或转移产生的重定向、认证、授权、限流、网络和服务端错误不得作为仓库不存在的依据。新仓库默认 private，只有用户明确要求时才创建为 public。
14. 已有仓库需要变更时，Publish 创建或复用从最新 `main` 发起的发布分支和 PR，并返回 `NEEDS_HUMAN`。此时本地 release 保持有效，Publish 不批准或合并 PR。
15. PR 合并后必须重新执行 Publish。新仓库首次提交已推送到 main，或已有仓库 main 的工程指纹与当前 E2E 项目指纹一致时，Publish 才返回 `SUCCEEDED`，流水线完成。

阶段前置条件由 Core 校验，建议定义为：

| 阶段 | 必要的最新成功前置结果 |
| --- | --- |
| Init | 无 |
| Evaluate | Init |
| Magic | Evaluate |
| Optimize | Magic；修复模式还需要最近一次 E2E 问题记录 |
| E2E | Magic，以及可用的最新 Optimize 结果（如执行过）和 Evaluate 基线 |
| Publish | E2E |

Optimize 在第一次 E2E 前以 `initial` 模式运行，用于完成编译、依赖、工程结构和 Magic 格式归一化
结果检查；仅在发现残余问题时进行局部格式修复。由 E2E 失败触发时以 `repair` 模式运行。

## 8. 阶段设计

#### 通用阶段执行流程

阶段 Skill 不作为必须常驻的调度进程，而是一次完成一个阶段任务。人工单步和自动编排都使用同一套执行流程：

1. 人工或流程编排 Skill 启动目标阶段 Skill，并提交 `work_item_id`、目标阶段和可选参数。
2. 目标阶段 Skill 调用 Harness Core，Core 读取阶段定义并校验所有前置阶段是否存在最新的 `SUCCEEDED` 结果。
3. Harness Core 创建新的 `attempt_id`、attempt 目录和不可变的 `task.yaml`。
4. 阶段 Skill 读取 `task.yaml` 并执行具体任务。
5. 阶段 Skill 只在当前 attempt 和允许修改的 `project/` 范围内工作，并生成输出和证据。
6. Harness Core 校验 `result.yaml`，登记 attempt，并更新 `pipeline.yaml`。
7. 人工模式在本次阶段完成后返回；编排模式由 `connector-orchestrator` 根据结果决定是否调用下一阶段。

阶段重复执行时，Core 总是创建新的 attempt，并将前置阶段的最新成功结果写入 `task.yaml`。Core 不自动修改后续阶段已有的结果；后续阶段是否需要重跑由人工或编排 Skill 决定。

### 8.1 Init

#### 职责

- 接收插件名称、ZIP 链接和可选补充资料链接；
- 将 ZIP 下载到工作项之外的临时目录；
- 计算 ZIP SHA-256，并检查是否已有对应工作项；
- 持久化源链接、最终解析链接、内容指纹、大小和 HTTP 元数据，不持久化完整 ZIP；
- 从 ZIP 中提取版本；
- 建立 ZIP 文件清单和嵌套 JAR 清单；
- 记录每个文件的路径、大小和内容指纹；
- 提取 Manifest、Maven `pom.properties`、插件描述文件和 ServiceLoader 文件；
- 完成分析后清理临时 ZIP，或将其保留在工作项之外的非版本化运行缓存；
- 记录 Init 证据。

#### 版本提取顺序

版本按以下顺序解析，并记录所有候选值及选择理由：

1. 明确的插件描述文件；
2. `META-INF/maven/**/pom.properties`；
3. `META-INF/MANIFEST.MF` 中的实现或 Bundle 版本；
4. ZIP 文件名。

候选值冲突且无法可靠判断时返回 `NEEDS_HUMAN`。

#### 主要输出

```text
outputs/
├── archive-manifest.yaml
├── component-inventory.yaml
├── source-resolution.yaml
└── version-detection.yaml
```

#### 成功条件

- 工作项身份、源链接及内容指纹已持久化；
- 源 ZIP 指纹和清单完整；
- 插件版本已确定；
- ZIP 可以正常下载、解压和读取；
- 工作项目录和阶段证据中没有保存完整原始 ZIP。

### 8.2 Evaluate

#### 职责

Evaluate 同时进行静态分析和原始插件动态执行。

静态分析用于发现：

- 所有 Connector、Task 及附属组件类；
- source/sink 类型；
- 配置项、默认值、验证器和推荐值；
- 外部系统类型和客户端依赖；
- Task 划分和分配逻辑；
- offset/checkpoint 结构；
- 重试、错误、DLQ 和容错逻辑；
- 批处理、线程、队列和背压机制；
- Schema 处理；
- 动态类加载、反射、ServiceLoader 和类名配置；
- 日志、指标及运维入口；
- License 和 Confluent 私有依赖范围。
- 原始 ZIP 的发行来源是 Confluent 发行包还是开源发行包，以及该结论的证据。

Evaluate 必须根据分析结果生成可执行 E2E 测试，并将待测插件 ZIP 作为参数运行同一套测试。动态执行用于证明实际行为。没有成功运行原始插件不得返回 `SUCCEEDED`。

#### 测试环境

- 原始 ZIP 属于 Confluent 发行包时，原包评估使用
  `confluentinc/cp-kafka-connect:7.9.6`；
- 原始 ZIP 属于开源发行包时，原包评估使用 Kafka Connect 3.9.1；
- 包来源必须根据 Manifest、插件描述、Maven 坐标和官方来源等证据判定，不能只因
  存在 `io.confluent.*` 依赖就归类为 Confluent；无法可靠判断时返回
  `NEEDS_HUMAN`；
- Evaluate 生成的测试套件必须同时支持 `original` 和 `rewritten` 两个运行时 profile；
  `rewritten` profile 固定使用 Kafka 和 Kafka Connect 3.9.1，供后续 E2E 阶段复用；
- 外部软件优先使用 Testcontainers 启动本地 Docker 服务；
- 云服务可使用语义足够的模拟器，例如 MinIO 或 Azurite；
- 环境定义属于当前 Connector，不抽象为跨 Connector Provider；
- 无法自动得到有效环境、配置或测试数据时返回 `NEEDS_HUMAN`。

#### 必须评估的行为维度

1. 数据范围与映射语义。
2. Task 划分、分配与弹性。
3. Offset、Checkpoint 与故障恢复。
4. 消息保障、幂等性与顺序性。
5. 错误处理、异常处理和重试策略。
6. 批处理、性能与背压。
7. Schema 与数据演进。
8. 可观测性与运维操作。
9. 外部系统中断后恢复和最终一致性。
10. Kafka Connect worker 中断后恢复和最终一致性。
11. Kafka 中断后恢复和最终一致性。

每个维度都必须产生分析结论。对不适用的维度必须给出不适用理由，不能直接省略。

#### 场景分类与基线准入

Evaluate 为每个分析场景分配以下状态之一：

- `BASELINE_PASSED`：场景适用，已生成 E2E 测试，并在原始 ZIP 上运行通过。只有此类场景进入行为基线，并成为后续生成插件的强制 E2E 门禁。
- `NOT_APPLICABLE`：场景或行为维度不适用于当前 Connector。必须说明判断依据。
- `ORIGINAL_FAILED`：场景适用且已经在原始 ZIP 上执行，但原插件未通过。必须记录期望、实际结果、失败原因和证据，不得将该场景标记为已验证基线。
- `BLOCKED`：由于环境、配置、凭据或工具能力不足而未能完成测试。必须说明阻塞条件；存在 `BLOCKED` 场景时 Evaluate 不得返回 `SUCCEEDED`。

`NOT_APPLICABLE` 和 `ORIGINAL_FAILED` 不进入默认 E2E 门禁，但必须保留在场景目录和 Evaluate 报告中。不能通过删除场景来隐藏不适用或原始插件失败的结论。

#### 行为基线

行为基线只包含状态为 `BASELINE_PASSED` 的场景。每个基线场景至少描述：

- 场景 ID 和适用能力；
- 原始 ZIP 指纹；
- Connector 类；
- 固定配置和环境版本；
- 原始包来源、实际使用的 Connect 发行版、镜像或版本；
- 初始数据和操作步骤；
- 故障注入及恢复步骤；
- 预期外部结果；
- 规范化规则和允许容差；
- 实际结果摘要；
- 原始证据路径。

#### 主要输出

```text
outputs/
├── analysis/
│   ├── connectors.yaml
│   ├── configuration.yaml
│   ├── dependencies.yaml
│   ├── dynamic-loading.yaml
│   ├── behavior-analysis.md
│   └── metrics-analysis.md
├── dimension-assessment.yaml
├── scenario-catalog.yaml
├── behavior-baseline.yaml
├── normalization-rules.yaml
├── original-test-summary.yaml
└── e2e-tests/
```

`scenario-catalog.yaml` 覆盖全部分析场景及其分类。`behavior-baseline.yaml` 只引用在原始 ZIP 上通过的场景。

`outputs/e2e-tests/` 是 Evaluate 生成并已经对原始 ZIP 执行的测试源码、配置、夹具和运行脚本。测试必须支持通过参数指定待测插件 ZIP。Magic 以该测试套件为行为语义来源，按迁移后的包名、入口类和工程布局适配到最终 Maven 工程的 `e2e-tests` 模块，而不是原样复制或重新发明另一套行为断言；场景、输入、执行动作、夹具、规范化和断言语义必须保持一致。

#### 成功条件

- 原始插件已在与包来源匹配的运行时中被发现并成功启动：Confluent 发行包使用
  `confluentinc/cp-kafka-connect:7.9.6`，开源发行包使用 Kafka Connect 3.9.1；
- 所有行为维度均已有分析和场景分类；
- 所有进入行为基线的 E2E 测试均已在原始 ZIP 上成功执行；
- 所有 `NOT_APPLICABLE` 和 `ORIGINAL_FAILED` 场景均有明确说明和证据；
- 不存在未处理的 `BLOCKED` 场景；
- 行为结论均能追溯到输入、输出、日志、offset 或环境证据；
- 已形成可供生成插件直接复用的场景和断言。

### 8.3 Magic

#### 职责

- 识别插件自有 JAR 和第三方依赖 JAR；
- 将插件自有 class 反编译为 Java 源码；
- 每个插件自有 JAR 对应一个独立 Maven source module，并选择能可靠追溯到原 JAR、去掉已确认
  版本号片段后的内嵌 artifactId 或 JAR basename 命名；可增加不破坏对应关系的无版本可追溯限定；
- 将可公开获取的依赖替换为 Maven 坐标；
- 从 Maven Central 和 Confluent 公共仓库解析依赖；
- 去除 License 校验代码、License 依赖和指定版权声明；
- 对仍被使用且无法公开解析的通用私有工具依赖，只恢复实际使用的类及其必要支撑代码；
  少量工具类并入合适的现有 source module，改写内容较多、内聚且领域独立时可按去掉已确认版本号
  片段后的原 JAR 可追溯名新建 source module；
- 将插件自有实现和源码改写私有工具中的 `io.confluent.*` 包迁移到对应的
  `io.automq.*`；
- 修复反编译产生的语法、泛型、桥接方法和控制流问题；
- 整理生成的 Java 源码：类注释只保留长期有用的语义或设计说明，不记录反编译工具、恢复
  步骤等执行过程；无必要时不写类注释，并移除同包类型和未使用的 import；
- 使用 OpenRewrite 的仅格式化 Java AST recipe 对生产源码和迁移后的测试源码做一次保守归一化：
  Java 代码使用四个空格缩进、行长不超过 120、`extends`/`implements` 不超长时尽量同一行、链式调用相对
  起始表达式缩进；其他多行 continuation 使用四空格缩进，且不留下空的 `package` 声明。
  不得做改变控制流、异常处理、表达式/API 语义或运行时资源的优化；
  记录工具、配置、实际 recipe/style、命令、零解析失败和结果 evidence；生成 POM 和项目级
  Maven 配置不得持久化或隐式覆盖这次 OpenRewrite 执行，也不得裁剪归一化的 reactor 范围。
- 修复反射、ServiceLoader、Manifest 和配置中的动态类名；
- 以 Evaluate 测试为行为语义来源，按新包名、入口类和工程布局生成 `e2e-tests` 模块；
- 生成 distribution 模块；
- 除入口类迁移外，保持外部可观察行为契约兼容。

#### 包名迁移规则

1. 插件自有实现以及源码改写私有工具中的 `io.confluent.*` 实现迁移到对应的
   `io.automq.*`。
2. 公共第三方依赖的包名不得机械重命名；引用必须继续匹配真实依赖。
3. Connector/Task 直接使用迁移后的最新 `io.automq.*` 类作为入口，不保留原始
   `io.confluent.*` 兼容入口类。
4. 字符串类名、配置默认值、ServiceLoader 文件和 Manifest 必须同步指向迁移后的入口和
   实现。

#### Maven 工程结构

下列目录只是一种可用组织方式，不限制 profile、source root、辅助模块或模块间依赖的具体
写法：

```text
<connector_name>/
├── pom.xml
├── <source-module-1>/
│   ├── pom.xml
│   └── src/main/...
├── <source-module-2>/
│   ├── pom.xml
│   └── src/main/...
├── distribution/
│   ├── pom.xml
│   └── src/assembly/...
└── e2e-tests/
    ├── pom.xml
    └── src/test/...
```

根 POM 统一管理：

- module 列表；
- Java 和 Maven 插件版本；
- 依赖管理；
- Maven Central 和 Confluent 公共仓库；
- 编译、测试、格式和打包规则。

Kafka Connect API、Kafka 客户端以及 worker 已提供的依赖应根据运行时要求使用 `provided` 或等价方式，避免 distribution 中出现冲突副本。

#### `e2e-tests` 生成规则

- 以 Evaluate 的测试为行为语义来源，按迁移后的包名、入口类和工程布局适配测试源码，
  不要求也不应原样复制；
- 保持 Evaluate 场景、输入、执行动作、测试数据、夹具、规范化和断言的实际语义一致，
  不得删除场景或弱化验证；
- 使用 Testcontainers 管理 Kafka、Kafka Connect 和 Connector 专属外部依赖；
- 测试应支持指定待测插件 ZIP；
- 原始 ZIP 基线证据与生成 ZIP 的结果使用相同语义断言；
- 默认测试门禁只包含 `BASELINE_PASSED` 场景；`NOT_APPLICABLE` 和 `ORIGINAL_FAILED` 的说明作为测试资源或报告保留；
- 不依赖跨 Connector 的共享环境 Provider。

#### distribution 规则

- 最终 ZIP 包含所有源码模块的有效构建产物；
- 生成可解压到 Kafka Connect `plugin.path` 的 ZIP；
- 包含运行必需的项目 JAR 和第三方运行时依赖；
- 排除测试依赖、构建工具、Kafka Connect 已提供依赖和无用 License 组件；
- 处理重复资源、签名文件和 ServiceLoader 合并；
- 产物名包含 Connector 名称和版本。

#### 成功条件

- Maven 工程结构完整；
- 每个 `plugin_owned` 原 JAR 对应独立 source module，module 名使用去掉已确认版本号片段后的
  可靠内嵌 artifactId 或 JAR basename（可增加无版本可追溯限定），并可追溯到原 JAR；
- `private_rewritten` 只包含实际使用的类及其必要支撑代码；少量工具类已进入合适的现有
  source module，独立 module 只用于内容较多、内聚且领域独立的依赖，并按去掉已确认版本号
  片段后的原 JAR 可追溯名命名；
- 生产源码和运行时资源不保留已迁移实现的 `io.confluent.*` 类或引用，Connector/Task 及
  动态加载入口均指向最新的 `io.automq.*` 类；
- 生成的 Java 源已完成保守 AST 归一化：四个空格缩进、行长不超过 120、核心换行/链式调用
  规则满足，且没有空的 `package` 声明；
- `mvn clean package -DskipTests` 成功；
- distribution ZIP 可以生成；
- Evaluate 基线场景已经按新包名和入口适配进入 `e2e-tests`，且测试行为语义未被删除或弱化；
- 没有用原始插件自有或已源码改写的私有二进制 JAR 替代源码；
- 所有无法恢复或仍有风险的内容已记录。

### 8.4 Optimize

#### 职责

Optimize 有两种执行模式。

`initial` 模式：

- 修复编译和依赖收敛问题；
- 清理反编译残留和不可读结构；
- 验证 Magic 已完成的格式归一化，并只处理必要的残余格式问题；
- 检查动态加载资源；
- 检查 distribution 内容；
- 执行基础单元测试和静态检查。

`repair` 模式：

- 消费最近一次 E2E 的 `issues.yaml`；
- 根据证据定位行为差异；
- 修改源码、依赖、打包配置或测试环境；
- 增加必要的回归测试；
- 在报告中建立 issue 到修改内容的映射。

Optimize 不得通过无条件放宽断言、删除失败场景或扩大容差来隐藏实现问题。确需修改基线时，必须说明原基线错误的证据，并重新执行原始插件验证。

#### 成功条件

- 工程可以完成要求的构建检查；
- 本 attempt 目标中的问题已解决或有明确结论；
- 没有通过削弱有效行为断言规避失败；
- 修改和证据已记录。

### 8.5 E2E

#### 职责

1. 计算测试前的源码内容指纹。
2. 执行干净 Maven 构建。
3. 生成 distribution ZIP。
4. 启动 Kafka、Kafka Connect 3.9.1 和 Connector 专属外部依赖。
5. 验证插件发现、Connector 创建和 Task 启动。
6. 执行 Evaluate 中状态为 `BASELINE_PASSED` 的全部基线测试。
7. 根据规范化规则比较新插件结果与行为基线。
8. 收集 worker 日志、Connector 状态、offset、数据结果和必要指标。
9. 测试结束后清理本次创建的容器、网络和临时资源。
10. 成功时保存实际测试过的 ZIP；失败时生成结构化问题记录。

源码内容指纹必须排除 `target/`、临时日志、IDE 文件和其他构建生成内容，只覆盖会影响源码构建结果的文件。

#### 主要输出

```text
outputs/
├── test-summary.yaml
├── issues.yaml
├── project-fingerprint.txt
├── tested-artifact.zip
└── tested-artifact.zip.sha256
```

#### 成功条件

- Maven 清理构建成功；
- 插件 ZIP 在 Kafka Connect 3.9.1 中可发现并运行；
- 所有强制场景通过；
- 生成结果符合行为基线和明确容差；
- 实际测试 ZIP、项目指纹和完整证据已保存。

任一强制场景失败时 E2E 返回 `FAILED`，并生成供 Optimize 消费的问题记录。在人工模式下由用户决定是否触发 Optimize；在自动编排模式下由 `connector-orchestrator` 按策略触发下一轮 `Optimize -> E2E`。

### 8.6 Publish

#### 职责

- 获取最近一次 `SUCCEEDED` 的 E2E attempt；
- 重新计算当前 `project/` 内容指纹；
- 验证其与成功 E2E 记录的 `project_fingerprint` 一致；
- 复制该 E2E attempt 中的 `tested-artifact.zip`，不重新构建未测试产物；
- 按 `<connector_name>_<version>.zip` 命名；
- 生成 SHA-256 和 `release.yaml`；
- 记录源 ZIP、项目指纹、测试产物指纹和关键 attempt 引用；
- 目标路径已有同名同版本 release 时，以本次最新成功 E2E 对应的内容覆盖；
- 在当前请求明确授权 GitHub 写操作后，把 `project/<normalized_name>/` 的临时副本发布到
  固定仓库 `allenzhu/<normalized_name>`；
- 记录远端仓库、main commit、发布分支和 PR 的可审计证据。

若外部写入前当前项目指纹已变化，Publish 返回 `FAILED`，流水线必须重新执行 E2E。若 GitHub
操作完成后源码发生变化或无法复核，Publish 保留已知远端证据并返回 `NEEDS_HUMAN`，避免把
可能已经发生的远端写入误报为普通本地失败。

GitHub 发布遵守以下分支策略：

1. 通过已认证的 GitHub GET 查询判断仓库是否存在并校验 canonical `full_name`。只有明确的
   HTTP `404` 表示不存在；重命名或转移产生的重定向、`401`、`403`、限流、网络或服务端
   错误都必须停止处理，不能进入创建路径或写入其他仓库。
2. 仓库不存在时，默认创建 private 仓库；只有用户明确要求时才创建 public 仓库。将经过
   指纹校验的工程副本作为首次 commit 推送到 `main`，复核远端 main 后返回 `SUCCEEDED`。
3. 仓库已存在且 main 的工程内容指纹已经相同时，记录当前 main commit，设置
   `no_changes: true` 后返回 `SUCCEEDED`，不创建空 commit、分支或 PR。
4. 仓库已存在且内容不同时，从最新 main 创建
   `publish/<sanitized-version>-<project_fingerprint 前 12 位>` 分支，提交工程副本并创建或
   复用以 main 为 base 的开放 PR。不得 force-push、删除分支、批准或合并 PR；本次 attempt
   返回 `NEEDS_HUMAN`，并保留已经写入的本地 release。
5. 同名远端分支内容冲突、已关闭但未合并的同名 PR 或其他冲突 PR 历史都必须暂停并留下
   结构化 issue，不得覆盖或绕过已有状态。
6. PR 经人工合并后重新运行 Publish；远端 main 工程指纹与当前 E2E 项目指纹一致后才返回
   `SUCCEEDED`。

所有 clone、分支、commit 和指纹计算都在工作项之外的临时目录中完成。Publish 不得在
`project/` 内初始化 `.git`、切换分支、修改文件或留下远端元数据，临时复制前后都必须确认
源项目指纹没有变化。项目中的符号链接、`.git` pointer、Git 无法无损保留的文件权限，或被
ignore 规则排除的指纹文件都会停止 GitHub 发布。新 commit 和远端分支均通过干净 checkout
重新校验 commit 与项目指纹；PR 还必须精确匹配目标 URL、head owner/repository/branch/
commit、base `main`，且不能是跨仓库 PR。clone 和 origin 固定使用 HTTPS；每次 push 和远端
验证前还要校验 Git 展开后的全部 origin fetch/push URL，拒绝 SSH remote，以及
`insteadOf`、`pushInsteadOf` 或额外 push URL 改投其他仓库；clone 前先以无网络方式展开
canonical HTTPS URL，确认未被改写后才读取远端内容。
Git 子进程隔离用户/系统 config、模板和可重定向 transport 的环境变量，并通过当前 `gh`
身份注入仅适用于 `github.com` 的临时 HTTPS credential helper，不修改用户全局 Git 配置。

本地 release 三件套先在 release 父目录的同文件系统 staging 目录中写入并完整校验，再整体
切换到正式目录；切换或后置校验失败时恢复原目录。新 release 校验成功后，旧备份清理仅为
尽力执行，清理失败不得回滚新 release。GitHub 发布发生在此后，因此远端失败、本地 Git
预检失败或等待 PR 审批都保留 `release_written: true`，并记录已确认的远端 branch、commit、
PR URL、实际 visibility 和操作阶段；不能仅凭一次命令失败推断远端没有发生写入。

#### `release.yaml`

```yaml
schema_version: 1
connector_name: jdbc-source
version: 1.2.3
published_at: 2026-09-24T12:00:00+08:00
artifact: jdbc-source_1.2.3.zip
artifact_sha256: "..."
source_zip_sha256: "..."
project_fingerprint: "..."
evaluate_attempt: evaluate-0002
e2e_attempt: e2e-0002
publish_attempt: publish-0001
```

`release.yaml` 保持上述本地 release 契约，不要求加入 GitHub 字段。GitHub 状态至少记录在
`outputs/release-summary.yaml`、`evidence/publish-verification.yaml`、`report.md` 和
`result.yaml` 中，包括：

- `repository_url`、`branch`、`commit_sha` 和 `pull_request_url`；
- `repository_created`、`branch_created`、`pull_request_created`；
- `pending_approval` 和 `no_changes`；
- 本地 `release_written`、实际 visibility、远端 main 指纹、远端状态是否已验证，以及外部操作
  所处阶段和已经确认的部分写入状态。

证据不得包含 GitHub token、凭据或敏感请求头。已有仓库的 PR 创建或复用成功时，
`pending_approval: true`、`release_written: true`，result 为 `NEEDS_HUMAN`；PR 合并后重跑且
main 指纹一致时，`branch: main`、`pending_approval: false`、`no_changes: true`，result 为
`SUCCEEDED`。

#### 成功条件

- 发布 ZIP 与最近一次成功 E2E 实际测试的 ZIP 内容一致；
- 当前源码指纹没有变化；
- ZIP、checksum 和 release 元数据均已写入 `releases/`；
- GitHub `main` 已包含与当前 E2E 项目指纹一致的 Maven 工程；
- attempt 输出和证据能定位实际仓库与 commit，并且不存在待审批 PR。

## 9. 运行契约兼容性

默认目标是除入口类包名迁移外保持外部可观察行为兼容，而不是保持内部实现或旧类兼容。
Connector/Task 入口明确迁移到最新的 `io.automq.*` 类，调用方和运行时资源必须使用新入口，
不通过保留原始 `io.confluent.*` 类提供兼容层。至少应保持：

- 迁移后的 Connector/Task 入口可被 Kafka Connect 正确发现、加载和执行；
- source/sink 类型不变；
- 配置键、默认值、验证规则和推荐值兼容；
- 配置中的类名和扩展点可正确加载；
- plugin.path 部署方式兼容；
- topic、record、schema、offset 和错误语义兼容；
- 用户可观察的指标和日志能力不发生无记录的破坏性变化。

入口 FQCN 的 `io.confluent.* -> io.automq.*` 迁移是明确的设计变更，必须同步到配置、资源和
E2E 测试，但不要求旧 FQCN 继续可用。除此之外确实无法保持的契约必须在 Evaluate、Magic
和发布元数据中明确记录，并作为破坏性变更处理。未经记录的契约变化视为 E2E 失败。

## 10. 依赖恢复策略

依赖按以下顺序处理：

1. 从嵌套 JAR 的 `pom.properties`、Manifest 和文件内容识别 Maven 坐标。
2. 优先从 Maven Central 解析。
3. 其次从 Confluent 公共仓库解析。
4. 对每个插件自有 JAR 恢复为独立源码模块，并使用去掉已确认版本号片段后的、仍可追溯到原 JAR 的名称。
5. 对 License 专用依赖删除调用并移除依赖。
6. 对 License 逻辑移除后仍被保留代码或动态引用使用、且无法从 Maven Central 和
   Confluent 公共仓库解析的通用私有工具依赖进行源码改写。只恢复实际使用的类及必要支撑
    代码：少量工具类并入合适的现有 source module；内容较多、内聚且领域独立时可按去掉已确认版本号
    片段后的原 JAR 可追溯名新建 source module。
7. 插件自有实现和源码改写私有工具中的 `io.confluent.*` 包迁移到对应的 `io.automq.*`，
   并由最新类直接承担 Connector/Task 和动态加载入口，不保留旧包兼容类。
8. 无法可靠恢复且影响核心行为时返回 `NEEDS_HUMAN` 或 `UNSUPPORTED`。

禁止仅因构建方便而把所有原始 JAR 原样放入 distribution。所有保留的二进制依赖都必须有来源、用途和必要性说明。

## 11. 证据模型

证据用于证明阶段结论，不等同于报告摘要。证据应尽量保留原始形式，并通过索引文件关联场景。

典型证据包括：

- ZIP、JAR、class 和源码指纹；
- Manifest、ServiceLoader 和 Maven 元数据；
- 静态分析结果；
- Connector 配置，敏感值需脱敏；
- Docker 镜像和运行环境版本；
- 输入夹具和外部系统最终状态；
- Kafka records、headers、schemas 和 offsets；
- Connect REST 状态；
- worker、Connector、Task 和外部系统日志；
- 故障注入与恢复时间线；
- Maven 构建、测试和依赖树日志；
- OpenRewrite 归一化工具、recipe、配置、命令和格式检查结果；
- distribution ZIP 内容清单和 SHA-256。

每个基线场景和 E2E 场景必须能从断言追溯到对应证据。

原始 ZIP 本体不是工作项证据，只保存其链接、SHA-256、文件清单以及执行过程产生的必要观测结果。

## 12. 宿主执行模型

首版运行假设如下：

- 单用户；
- 所有 ZIP 均可信；
- Core 和 Skill 可以在宿主机直接执行；
- Maven、JDK、反编译工具和 Docker 在宿主机可用；
- Testcontainers 使用宿主机 Docker；
- 各 attempt 仍需设置合理超时，并清理自行创建的容器和网络；
- 工作项之间通过目录边界和命名隔离，不提供恶意代码安全隔离。

该模型不能直接作为多租户服务部署。未来支持不可信输入时，需要增加独立 runner、专用 Docker daemon、网络策略、资源配额和凭据隔离，但这些不属于首版范围。

## 13. 建议的本地入口

具体实现语言不在本文限定范围内。首版可以实现为本地 CLI 或等价的 Skill 调用入口。下面的命令用于说明人工单步和后续自动编排的边界：

```text
harness init --name <name> --zip <uri> [--document <uri> ...]
harness stage run --work-item <id> --stage <stage>
harness stage retry --work-item <id> --stage <stage>
harness orchestrate run --work-item <id> [--until <stage>]
harness status --work-item <id>
```

命令语义：

- `init`：创建或返回已存在工作项，并执行 Init。
- `stage run`：人工触发指定阶段；Core 校验前置条件后创建并执行一个新的 attempt。
- `stage retry`：语义上等同于再次人工触发指定阶段，用于调试或人工补充信息后的重跑，不覆盖历史 attempt。
- `orchestrate run`：调用可选的流程编排 Skill，按策略自动触发多个阶段；它不是阶段领域逻辑的替代品。
- `status`：读取文件并展示当前状态、阻塞问题和关键产物。

## 14. 验收标准

Harness 首版完成的总体验收标准：

1. 相同规范化名称和 ZIP 内容即使通过不同链接提交，重复 Init 也不产生第二个工作项；相同 ZIP 使用不同名称时可以分别创建和运行工作项。
2. Harness Core 作为公共代码被每个阶段 Skill 使用，并提供统一的持久化和 `task/result` 契约。
3. 六个阶段均可以由人工独立触发，并可在满足前置条件时重复执行。
4. 人工执行阶段不会自动触发下一阶段，也不会自动修改后续阶段结果。
5. 任一阶段的结果可从报告追溯到 outputs 和 evidence。
6. 工作项目录、attempt outputs 和 evidence 均不保存完整原始 ZIP。
7. Evaluate 覆盖全部约定行为维度，并为不适用和原始插件失败的场景给出说明。
8. Evaluate 生成可执行 E2E 测试，且所有进入行为基线的测试均在原始 ZIP 上通过。
9. Evaluate 按原始包来源选择验证环境：Confluent 发行包使用
   `confluentinc/cp-kafka-connect:7.9.6`，开源发行包使用 Kafka Connect 3.9.1；
   无法判断来源、无法运行原插件或存在未处理的阻塞场景时不会错误返回成功。
10. Magic 能生成符合约定结构的 Maven 多模块工程，module 名和 Maven `artifactId` 不带
    已确认版本号片段，并按迁移后的包名和入口适配 Evaluate 已验证的测试，同时保持测试行为语义一致；
    生成的 Java 源完成保守 OpenRewrite AST 归一化。
11. 生成工程可以通过 Maven 构建 distribution ZIP。
12. E2E 使用 Kafka 和 Kafka Connect 3.9.1 对生成插件执行全部基线测试。
13. E2E 失败会生成 Optimize 可直接消费的结构化问题。
14. Optimize 与 E2E 可以人工循环执行且不覆盖历史 attempt。
15. 流程编排 Skill 可以复用相同阶段入口，自动执行成功推进、人工暂停和 Optimize/E2E 循环。
16. Publish 不会发布源码变化后未经重新测试的 ZIP 或 Maven 工程。
17. 最终 release ZIP 能部署到 Kafka Connect 并成功运行。
18. GitHub main 中的 Maven 工程与成功 E2E 记录的项目指纹一致；已有仓库通过 PR 接收变更，且 Publish 不会自动审批或合并。

## 15. 推荐实施顺序

1. 定义并校验 YAML Schema、目录约定、阶段依赖和 attempt 生命周期。
2. 实现轻量 Harness Core、工作项去重、前置条件校验和结果登记。
3. 实现 Init Skill，并通过人工入口验证源链接解析、临时下载、指纹和清单。
4. 实现 Evaluate Skill 的组件发现、行为维度分析、E2E 测试生成和原始 ZIP 基线执行。
5. 实现 Magic Skill 的 JAR 分类、反编译、依赖恢复和 Maven 工程生成。
6. 将 Evaluate 已验证的测试集成到 Connector 内自包含的 `e2e-tests` 模块。
7. 实现 Optimize/E2E 闭环和结构化问题协议，先验证人工重复执行。
8. 实现 Publish 门禁、版本化 ZIP、checksum、release 元数据，以及固定 GitHub 仓库的首次 main 发布和已有仓库 PR 流程。
9. 使用至少一个 source Connector 和一个 sink Connector 验证完整的人工单步流程。
10. 在阶段入口稳定后实现 `connector-orchestrator`，验证自动推进、暂停和循环策略。
