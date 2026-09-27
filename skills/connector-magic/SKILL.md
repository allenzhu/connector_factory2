---
name: connector-magic
description: 从已成功评估的 Kafka Connect 插件恢复可读源码，解析依赖并生成可构建、可复用行为基线的 Maven 多模块工程；用于 Magic 阶段，不负责 E2E 修复或发布。
---

# 连接器源码恢复（Magic）

对一个已经成功完成 Evaluate 的工作项执行一次可审计的 Magic attempt。Magic 可以修改
`project/`，但不能修改历史 attempt、`pipeline.yaml` 或 `releases/`。

## 准备

1. 在仓库根目录运行：

   ```text
   uv run python skills/connector-magic/scripts/prepare_magic.py --work-item <工作项ID>
   ```

   非默认工作项目录时追加 `--work-root <目录>`。
2. 输出为 `READY` 时保存 `attempt_id`、`attempt_dir`、`runtime_dir`、`source_zip` 和
   `project_root`。输出其他状态时，脚本已经提交了终态结果；解释 issue 后停止。
3. 读取 `task.yaml`，只使用其中引用的 Evaluate 输出和 Init `component_inventory`。开始分析前读取
   [references/magic-contracts.md](references/magic-contracts.md)。
4. `source_zip` 只存在于返回的临时 runtime；不要把 ZIP、原始 JAR、class 或反编译中间
   文件复制到 attempt 的 `outputs/`、`evidence/` 或其他工作项目录。

## 恢复与生成

- 先读取 Init 的 JAR inventory，以及 Evaluate 的组件、依赖、动态加载、行为基线和测试
  工程。为 Evaluate 标记为 `plugin_owned`、`non_public_dependency` 或
  `confluent_shared_dependency` 的 JAR 建立组件映射；这些分类可以由 Magic 根据更完整的证据
  修正。Evaluate 未分类的 JAR 只有在 Magic 确认保留代码或运行时仍引用时才必须加入映射；
  不要仅凭文件名猜测归属或 Maven 坐标，也不要仅因 JAR 存在就强制逐项处置。
- 使用宿主机可用的 `jar`、`javap`、`jdeps` 和已安装的 CFR、Fernflower、Procyon 等
  反编译工具。记录工具、版本、命令、恢复范围和未恢复内容。没有可靠工具或源码无法
  编译时，不要伪造成功，返回 `NEEDS_HUMAN`、`UNSUPPORTED` 或 `FAILED` 并附结构化 issue。
- 依赖优先按嵌套 JAR 的 `pom.properties`、Manifest 和内容证据识别，再从 Maven Central
  和 Confluent 公共仓库验证候选坐标。Kafka Connect API、Kafka 客户端和 worker 已提供的
  依赖应按运行时要求使用 `provided` 或等价方式。
- 只删除有证据的 License 校验调用、License 专用依赖和指定 Confluent copyright。完成这些
  删除后，分别判断私有候选 JAR 是仍被使用、已不再使用、由 Connect 运行时提供还是仅用于
  License。若保留代码或运行时引用仍使用某个通用私有工具 JAR，且候选坐标在上述两个公共
  仓库均不可用，必须将其标记为 `private_rewritten` 并改写为源码；其他处置也必须有对应
  证据，例如无剩余静态/动态引用、目标 Connect 运行时实际提供，或只存在于已删除的 License
  路径。网络或仓库临时故障不能作为“不可公开解析”的结论。
- 每个需要恢复源码的原始 JAR（`plugin_owned` 或 `private_rewritten`）必须对应且只对应一个
  独立 source module；不同 JAR 不得合并，同一 JAR 也不得拆到多个 module。module 名可以
  选择能与原 JAR 可靠对应的内嵌 `pom.properties` artifactId，或原 JAR basename；也可增加
  不破坏对应关系的路径限定或稳定后缀。记录选择依据，并将该名称用作 Maven `artifactId`；
  module 目录可以按工程需要组织。
- 插件自有实现以及源码改写私有工具中的 `io.confluent.*` 实现迁移到对应的
  `io.automq.*`，保留 `io.confluent` 后面的包路径。非 `io.confluent.*` 私有源码不要求迁移，
  可按工程设计组织；公共依赖继续使用其真实包名。原始 Connector/Task 入口属于运行契约时
  可以保留薄兼容入口，但该入口必须已由 Evaluate 识别，主要逻辑必须位于迁移后的实现中。
- 同步修改受包迁移影响的 ServiceLoader、Manifest、反射字符串、配置默认类名和其他运行时
  引用，并在 `compatibility.yaml` 中记录验证结果。最终生产源码和运行时资源不得继续引用
  已迁移私有实现的旧包名，明确保留的兼容入口除外。
- 在 `project_root` 生成或更新 Maven 多模块工程，其中包含按原始 JAR 一一拆分和命名的源码
  module、可生成插件 ZIP 的 distribution 构建以及可执行的 E2E 测试。具体 module 目录、
  profile、source root 和依赖声明方式由工程自行选择。迁移 Evaluate 已验证的基线场景、
  测试夹具、规范化器和 `test-contract.yaml`，不要重新发明断言或删除场景。
- 生成 distribution ZIP 并执行干净构建。捕获 Maven 日志和 ZIP 内容清单后删除
  `target/`；项目中不得保留未解释的 plugin JAR、class 或 ZIP。

## 输出与提交

1. 在当前 attempt 生成 reference 规定的全部 YAML、`project-fingerprint.txt`、中文
   `report.md` 和可定位的 evidence。机器字段、状态值和路径使用英文；人工摘要、理由和
   issue 使用中文。
2. 指纹使用仓库提供的确定性算法，必须覆盖会影响构建的项目文件，并排除 `target/`、IDE
   文件、缓存和临时日志。项目改变后必须重新构建并重新计算指纹。
3. 先执行只读校验：

   ```text
   uv run python skills/connector-magic/scripts/commit_magic.py \
     --work-item <工作项ID> --attempt <attempt_id> --dry-run
   ```

4. 修复契约或输出问题后去掉 `--dry-run` 提交结果。不要手工写入 `result.yaml` 或修改
   `pipeline.yaml`。
5. 无论成功或失败，都清理临时 runtime：

   ```text
   uv run python skills/connector-magic/scripts/cleanup_runtime.py \
     --runtime-dir <runtime_dir>
   ```

6. 返回状态、源码恢复范围、依赖和兼容性风险、报告路径以及需要的人工动作。Magic 完成
   后不要触发 Optimize、E2E 或 Publish。

## 终态

- `SUCCEEDED` 仅表示源码恢复、依赖收敛、动态入口同步、Maven 构建、distribution 生成
  和 Evaluate 基线迁移全部通过契约；它不表示 E2E 已经通过。
- `FAILED` 表示可重试的工具、构建或执行故障。
- `NEEDS_HUMAN` 表示无法可靠判断私有依赖的用途、归属、候选坐标、许可证边界或其他需要
  人工决策的信息；仅仅没有公开坐标不是停止理由，满足私有工具改写条件时应继续源码化。
- `UNSUPPORTED` 表示当前工具明确无法处理该字节码、动态加载方式或构建形态。
- 非成功终态必须至少有一个结构化 issue，并保留已经生成的分析和证据；不得通过删除
  未恢复组件或放宽兼容性要求来制造成功。
