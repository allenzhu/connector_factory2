# Amazon Redshift Sink 1.2.12 工程优化

## 目标和结果

本次为 initial 模式的 `optimize-0001`，输入为 `magic-0001` 工程和 `evaluate-0001` 的行为基线。修复 SQL 异常链脱敏时丢失堆栈及未知连接失败未报告的问题。12 项单元测试、依赖收敛、格式与静态检查、隔离加载和打包验证通过，11 个基线场景保持原样。

## 问题与修改

- [最初的两项回归测试](evidence/tests/before.log)均在读取嵌套原因时失败。现在保留 JDBC 异常链、原始堆栈、SQLState、错误码和批次计数，嵌套原因和回滚等附带异常使用脱敏副本。共享原因复用副本，遇到环终止回指。重试耗尽时将脱敏异常放在日志最后一个参数。诊断信息不再打印 DDL 文本、驱动消息或完整连接 URL。
- 连接校验中，未知 SQL 状态曾传入空的配置键列表，错误未登记。现在将其归到 `aws.redshift.domain`，原有凭据和数据库错误归属不变。关闭连接失败保留脱敏堆栈，不改变已有校验结论。
- 使用标准 ServiceLoader 加载方言，移除已废弃的 AccessController。针对 [11 处 switch 贯穿提示](evidence/static/checkstyle-first.log)逐一核实分支，明确引号、记录校验、对象与数组绑定的结束条件。两处 NUMERIC 回退到 DECIMAL 的逻辑保留并添加说明。
- [调整前依赖树](evidence/build/dependencies-before.log)有 3 条测试依赖版本冲突。仅在 E2E 的 POM 中管理原本已选中的 Jackson annotations 2.18.2 及 SLF4J 1.7.36。[变更清单](outputs/change-set.yaml)列出全部 15 个文件及对应差异。

## 工程检查

|检查|结果|证据|
|---|---|---|
|干净构建|根项目和三个模块通过|[Maven 日志](evidence/build/maven.log)|
|依赖收敛|4 个 Enforcer 结果通过，依赖树无版本冲突|[详细树](evidence/build/maven.log)|
|格式|按 Magic 的 OpenRewrite 要求复查 93 份 Java 源码，最长 116 字符|[格式检查](evidence/static/format.log)|
|单元测试|12 项通过，新增 7 项，无跳过|[Surefire 文本报告](evidence/tests/)|
|静态分析|Checkstyle 无违规，附加可选的 Oracle 编译依赖后 jdeps 未报告缺失类|[Checkstyle](evidence/static/checkstyle-final.log)、[jdeps](evidence/static/jdeps.log)|
|动态加载|ZIP 仅附加 Connect API、Kafka clients 和 SLF4J，发现 12 个方言、29 个业务配置项及 Redshift 驱动|[隔离探针](evidence/compatibility/load.log)|
|发行包|ZIP 含 LICENSE、插件、RE2/J 及 Redshift JDBC，校验通过，构建目录已清理|[清单](evidence/distribution/verification.log)、[清理](evidence/build/clean.log)|

本次临时 ZIP 的 SHA-256 为 `d695862261ba3b9859bc79e3c12abe30d373f1ec4da34d1ada44a01296e93111`。独立加载测试没有加入 Oracle 驱动，未测试 Oracle 写入。构建警告中的空 JAR 对应只有测试源的 e2e-tests 模块，该 JAR 不进入发行包。

## 基线保护与下一步

来自 Evaluate 的 11 个场景均保留。测试工程仅有 [POM 版本管理调整](evidence/changes/pom.xml.diff)，执行代码、配置、断言和容差均未修改，详见[基线复核](outputs/baseline-guard.yaml)。本阶段未执行完整 E2E，也未连接 AWS。未发现待人工处理问题，下一阶段应基于当前工程独立构建并在 Apache Kafka Connect 3.9.1 上执行全部场景。

修改前项目指纹为 `c1ffef54de0e8de40ef7d653230c9256a0fc40b3e8fea2f6cb6f542a7f0266ed`。修改后为 `017bda1b7e9c8e24b66adf11ed3a5e22c5e1a789980fb0947962acd0e10012cb`。

[优化摘要](outputs/optimize-summary.yaml) · [检查记录](outputs/verification-summary.yaml) · [问题处理记录](outputs/issue-resolution.yaml)
