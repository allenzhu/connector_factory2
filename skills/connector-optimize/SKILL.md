---
name: connector-optimize
description: 收敛 Magic 生成的 Kafka Connect Maven 工程，或根据最近一次失败 E2E 的结构化问题修复行为差异。用于 Optimize 阶段；不负责建立行为基线、执行完整 E2E 或发布产物。
---

# 连接器工程优化（Optimize）

对已成功完成 Magic 的工作项执行一次可审计的 Optimize attempt。Optimize 可以修改
`project/`，但不能修改历史 attempt、`pipeline.yaml`、Evaluate 行为基线或 `releases/`。

## 准备

1. 在仓库根目录运行：

   ```text
   uv run python skills/connector-optimize/scripts/prepare_optimize.py \
     --work-item <工作项ID>
   ```

   非默认工作项目录时追加 `--work-root <目录>`。
2. 保存返回的 `attempt_id`、`attempt_dir`、`mode`、`project_root` 和修改前项目指纹。
   读取不可变的 `task.yaml`，只消费其中明确引用的 Magic、Evaluate 和可选 E2E 输入。
3. 开始修改前读取
   [references/optimize-contracts.md](references/optimize-contracts.md)。准备脚本已经把修改前
   文件清单写入 `evidence/project-before.yaml`，不得改写该文件或
   `outputs/project-fingerprint-before.txt`。

## 模式

- `initial`：最近一次 E2E 不是 `FAILED`，用于收敛编译、依赖、反编译残留、动态加载、
  distribution、单元测试和静态检查问题，并验证 Magic 已完成的源码格式归一化。只有发现
  核心格式要求仍未满足的残余问题时，才做局部修复；不把 Optimize 作为主要格式化阶段。
- `repair`：最近一次 E2E 为 `FAILED`，且其 `outputs/issues.yaml` 与当前项目指纹匹配。
  必须逐项处理 task 中固定的全部 E2E issue，并建立 issue、修改、回归测试、验证命令和
  evidence 的映射。

不要自行切换模式，也不要改用更早的 E2E attempt。若失败 E2E 测试的项目指纹与当前
`project/` 不一致，准备脚本会拒绝创建基于过期证据的 repair attempt。

## 修改与验证

- 先复现或定位目标问题，再修改源码、POM、资源、distribution 配置或 Connector 专属测试
  环境。只做本 attempt 目标需要的修改。
- 保留 Magic 生成的迁移后 Connector/Task 入口、配置、动态类名和 Evaluate 已验证场景，不得
  重新引入原 `io.confluent.*` 兼容入口。修改 ServiceLoader、Manifest、反射字符串或配置
  类名时，同步检查所有动态入口。
- 不得删除基线场景、无条件放宽断言、扩大容差或把失败测试改成跳过。若证据表明基线本身
  有误，记录 `baseline_revalidation_required: true`，返回非成功终态，并要求重新执行原始
  插件 Evaluate；Optimize 不直接改写历史基线。
- repair 模式下，每个源 issue 都必须有唯一 resolution。`RESOLVED` 必须关联真实修改或
  回归测试；`NOT_REPRODUCIBLE` 必须保留复现步骤和原始观测证据。
- 实际执行干净构建、依赖收敛、源码格式一致性检查、单元测试、静态分析、动态加载和
  distribution 检查。格式检查应验证 Magic 的 OpenRewrite 归一化结果；只有处理残余问题时
  才修改源码。命令、退出码及完整日志写入 evidence；不得用只匹配文本的伪检查代替构建或测试。
- 收集 distribution 清单和 SHA-256 后删除 Maven `target/`。提交时 `project/`、`outputs/`
  和 `evidence/` 中不得保留 JAR、class、ZIP、符号链接或构建缓存。
- 根据准备脚本记录的修改前清单生成精确的 `change-set.yaml`。不要遗漏、虚构或合并实际
  文件变化；修改完成后重新计算项目指纹。

## 提交

1. 生成 reference 规定的全部输出、中文 `report.md` 和可定位 evidence。机器字段、状态、
   分类和路径使用英文；人工摘要、理由和 issue 使用中文。
2. 先执行只读校验：

   ```text
   uv run python skills/connector-optimize/scripts/commit_optimize.py \
     --work-item <工作项ID> --attempt <attempt_id> --dry-run
   ```

3. 修复所有契约错误后去掉 `--dry-run` 提交不可变的 `result.yaml`。不要手工修改
   `result.yaml` 或 `pipeline.yaml`。
4. 返回模式、状态、已处理问题、项目指纹、报告路径和需要的人工动作。不要触发 E2E 或
   Publish。

## 终态

- `SUCCEEDED`：全部强制工程检查通过；repair 模式的全部源 issue 已解决或有充分证据证明
  不可复现；行为基线未被削弱。
- `FAILED`：可重试的构建、测试、工具或修复失败。
- `NEEDS_HUMAN`：需要人工决策、凭据、外部环境，或证据表明必须重新验证原始行为基线。
- `UNSUPPORTED`：当前工具明确无法修复目标构建形态、字节码恢复结果或行为差异。

非成功终态必须保留结构化 issue、当前修改和已有证据；不得通过删除失败场景制造成功。
