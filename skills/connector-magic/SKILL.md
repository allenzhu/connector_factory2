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
3. 读取 `task.yaml`，只使用其中引用的 Evaluate 输出。开始分析前读取
   [references/magic-contracts.md](references/magic-contracts.md)。
4. `source_zip` 只存在于返回的临时 runtime；不要把 ZIP、原始 JAR、class 或反编译中间
   文件复制到 attempt 的 `outputs/`、`evidence/` 或其他工作项目录。

## 恢复与生成

- 先读取 Evaluate 的组件、依赖、动态加载、行为基线和测试工程，建立组件映射；不要仅凭
  文件名猜测插件自有 JAR 或 Maven 坐标。
- 使用宿主机可用的 `jar`、`javap`、`jdeps` 和已安装的 CFR、Fernflower、Procyon 等
  反编译工具。记录工具、版本、命令和每个 class 的恢复状态。没有可靠工具或源码无法
  编译时，不要伪造成功，返回 `NEEDS_HUMAN`、`UNSUPPORTED` 或 `FAILED` 并附结构化 issue。
- 依赖优先按嵌套 JAR 的 `pom.properties`、Manifest 和内容证据识别，再从 Maven Central
  和 Confluent 公共仓库确认坐标。Kafka Connect API、Kafka 客户端和 worker 已提供的依赖
  应按运行时要求使用 `provided` 或等价方式。
- 只删除有证据的 License 校验调用、License 专用依赖和指定 Confluent copyright；对仍被
  使用的通用私有工具，只有在范围可控且行为可说明时才改写为源码。所有删除、改写和未
  解析项都要写入分析输出和证据。
- 插件自有实现迁移到 `io.automq.*`。公共依赖不得机械改包；原始 Connector/Task 入口
  属于运行契约时保留薄兼容入口，主要逻辑放在迁移后的实现中。
- 同步修改 ServiceLoader、Manifest、反射字符串、配置默认类名和其他动态引用。每个动态
  引用必须在 `compatibility.yaml` 中标记已验证；不能只改 Java import。
- 在 `project_root` 生成或更新以下结构：根 POM、一个或多个源码模块、`distribution`
  模块和 `e2e-tests` 模块。将 Evaluate 已验证的基线场景、测试夹具、规范化器和
  `test-contract.yaml` 迁移到 `e2e-tests`，不要重新发明断言或删除场景。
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
- `NEEDS_HUMAN` 表示缺少坐标、许可证判断、源码恢复决策或其他无法可靠推导的信息。
- `UNSUPPORTED` 表示当前工具明确无法处理该字节码、动态加载方式或构建形态。
- 非成功终态必须至少有一个结构化 issue，并保留已经生成的分析和证据；不得通过删除
  未恢复组件或放宽兼容性要求来制造成功。
