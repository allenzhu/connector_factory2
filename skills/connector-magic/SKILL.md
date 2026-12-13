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
  仓库均不可用，必须将其标记为 `private_rewritten` 并改写实际使用的类及其必要支撑代码，
  不要求恢复整个依赖 JAR；其他处置也必须有对应证据，例如无剩余静态/动态引用、目标
  Connect 运行时实际提供，或只存在于已删除的 License 路径。网络或仓库临时故障不能作为
  “不可公开解析”的结论。
- 每个 `plugin_owned` 原始 JAR 独立组织为 source module。module 名可以选择能与原 JAR 可靠
  对应的内嵌 `pom.properties` artifactId 或原 JAR basename，也可增加不破坏对应关系的路径
  限定或稳定后缀；根据 JAR 元数据与文件名共同确认版本号片段后，从名称中去掉该片段；没有完整
  artifactId 与 JAR basename 精确匹配时，也可用工作项 Connector version 确认文件名中的版本后缀。
  将处理后的名称用作 Maven `artifactId`。生成的 module 名和各 module 的 Maven
  `artifactId` 不得带已确认版本号片段；
  `source_jar`、POM `<version>` 和 distribution ZIP 名仍按真实版本记录。`private_rewritten`
  只涉及少量工具类时，可以将所需源码放入合适的现有 source module，无需为原依赖单独新建
  module；改写内容较多、内聚且领域独立时，可以新建按去掉已确认版本号片段后的原 JAR 可追溯名
  命名的 source module。
  module 目录可以按工程需要组织。
- 插件自有实现以及源码改写私有工具中的 `io.confluent.*` 实现迁移到对应的
  `io.automq.*`，保留 `io.confluent` 后面的包路径。非 `io.confluent.*` 私有源码不要求迁移，
  可按工程设计组织；公共依赖继续使用其真实包名。不要保留原 `io.confluent.*` 实现或薄兼容
  入口，Connector/Task 直接使用迁移后的类作为入口。
- 同步修改受包迁移影响的 ServiceLoader、Manifest、反射字符串、配置默认类名和其他运行时
  引用，并在 `compatibility.yaml` 中记录验证结果。最终生产源码和运行时资源不得继续引用
  已迁移插件自有或私有实现的旧包名。
- 生成的 Java 类注释只保留长期有用的语义或设计说明，不写反编译工具、源码恢复步骤、包迁移
  过程等执行信息；没有必要说明的内容时不写类注释。移除同包类型 import 和未使用 import。
- 对改写工程实际参与 Maven 构建、运行或 E2E 的文件，按各自格式的注释语法检查文件头；删除
  内容包含 `Confluent`（大小写不敏感）的完整头部注释，包括 Confluent copyright、Confluent
  CCL 和 Confluent Community License 注释。门禁覆盖已解析的 source/test source root 中的 Java、
  标准 Maven/build-helper resource/test-resource root 中的 XML、properties、YAML，以及 POM、assembly
  XML、ServiceLoader 文件和 E2E `test-contract.yaml`。文件头到该格式的首个实际代码或配置内容为止；
  XML declaration 不属于注释内容。若目标内容与 Apache-2.0 位于同一注释块，可以删除整个注释块，无需拆分保留
  Apache-2.0。不要据此修改正文注释、代码、字符串、XML 元素、配置值或 original runtime 审计
  元数据字段；文件头注释仍按本规则清理。具体门禁格式和路径范围见
  [references/magic-contracts.md](references/magic-contracts.md)。
- 源码工程生成完成后，对各 Maven module 的生产 Java 源和测试 Java 源执行一次 OpenRewrite
  源码归一化；按顺序启用 `org.openrewrite.java.RemoveUnusedImports` 和
  `org.openrewrite.java.format.AutoFormat`，先移除未使用 import，再做最终格式化。只使用固定
  工具版本自带且契约允许的源码清理/format recipe，不用同名自定义 recipe 包装其他变更。
  归一化只允许处理 import 清理、空白、换行、缩进、括号、链式调用布局和其他可证明不改变行为
  的机械细节；不得使用改变控制流、异常处理、表达式/API 语义或运行时资源的 recipe。核心结果
  是 Java 代码使用四个空格缩进、单行不超过 120 个字符；含 `extends`/`implements` 的类型声明
  合并后不超过 120 字符时必须位于同一物理行，只有合并后超长才换行；链式调用相对起始表达式
  缩进，其他多行 continuation 使用四空格缩进。Java 源码不得留下空的 `package` 声明；任何
  `src/main/java` 或 `src/test/java` 源根下都不得保留没有文件后代的 package 目录，源根目录
  本身可以为空。记录 OpenRewrite 工具版本、recipe、style、实际命令、解析失败数和格式检查
  结果；使用 `mvn` 或 Maven wrapper 直接执行单条固定版本、全限定的 OpenRewrite Maven
  `run`/`runNoFork` goal。命令显式传入实际 config、recipe、style，禁用 Checkstyle 自动探测，
  开启无效 recipe 失败并明确不跳过执行；不得夹带 shell 操作、其他 Maven goal 或限制 reactor
  module 范围。只有退出码和解析失败数均为 0 才能成功。
  将实际使用且只包含 style 文档的临时 YAML 保存到现有 evidence，以
  `configuration_evidence` 引用后再删除临时文件；style 名和四空格、120 列、继承列表、链式
  调用等核心配置必须与记录一致。参与 manifest/reactor 的 POM 及其项目内父 POM 不得保留
  `rewrite-maven-plugin` 声明或 `rewrite.*` 属性；`.mvn/maven.config` 和
  `.mvn/jvm.config` 不得隐式声明 `rewrite.*` 参数，且 `maven.config` 不得裁剪 reactor。
  普通 profile 和构建属性仍可按工程需要使用。
  无需新增独立输出文件，成功构建在现有 build-summary 中记录归一化结果。
- 在 `project_root` 生成或更新 Maven 多模块工程，其中包含上述源码 module、可生成插件 ZIP
  的 distribution 构建以及可执行的 E2E 测试。具体 module 目录、profile、source root 和
  依赖声明方式由工程自行选择。以 Evaluate 已验证的基线为语义来源，按迁移后的包名、入口和
  工程布局调整测试源码，而不是原样复制；保持场景、测试夹具、输入、执行动作、规范化器和
  断言语义一致，并迁移 `test-contract.yaml`，不得删除场景或弱化验证。测试源码、fixture、
  依赖和辅助配置只保留这些场景实际需要的内容；迁移后的 E2E 工程不得在 Java、POM、fixture
  或其他执行文件中保留 `cp-kafka-connect` 等只服务于原包测试、改写后测试不再使用的镜像或
  分支。
  `test-contract.yaml` 的 original runtime profile 仍作为 Evaluate 基线的审计元数据保留，
  但 Java 测试、fixture、POM 和 rewritten runtime 不得依赖或启动其中的原始镜像。
- 构建和计算工程指纹前，将 [assets/LICENSE](assets/LICENSE) 原样复制到
  `<project_root>/LICENSE`，与根 `pom.xml` 同级。该文件取自
  [AutoMQ Enterprise 的 LICENSE](https://github.com/AutoMQ/automq-kafka-enterprise/blob/main/LICENSE)。
  在仓库根目录运行 `cp skills/connector-magic/assets/LICENSE "${project_root}/LICENSE"`，
  其中 `project_root` 为准备脚本返回的工程目录。提交脚本会逐字节核对文件内容。
- 完成源码归一化后生成 distribution ZIP 并执行干净构建。捕获归一化、Maven 日志和 ZIP 内容清单
  后删除
  `target/`；项目中不得保留未解释的 plugin JAR、class 或 ZIP。
- 交付前检查工作项的 `project/`：它只能包含当前 `project/<normalized_name>/` Maven 工程。
  清理 Magic 运行产生的其他工程、临时目录、日志和 `.DS_Store` 等残留；若无法确认额外内容的
  归属，不要静默删除，返回非成功终态并说明需要人工处理。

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

- `SUCCEEDED` 仅表示源码恢复、依赖收敛、动态入口同步、保守源码归一化、Maven 构建、
  distribution 生成和 Evaluate 基线迁移全部通过契约；它不表示 E2E 已经通过。
- `FAILED` 表示可重试的工具、构建或执行故障。
- `NEEDS_HUMAN` 表示无法可靠判断私有依赖的用途、归属、候选坐标、许可证边界或其他需要
  人工决策的信息；仅仅没有公开坐标不是停止理由，满足私有工具改写条件时应继续源码化。
- `UNSUPPORTED` 表示当前工具明确无法处理该字节码、动态加载方式或构建形态。
- 非成功终态必须至少有一个结构化 issue，并保留已经生成的分析和证据；不得通过删除
  未恢复组件或放宽兼容性要求来制造成功。
