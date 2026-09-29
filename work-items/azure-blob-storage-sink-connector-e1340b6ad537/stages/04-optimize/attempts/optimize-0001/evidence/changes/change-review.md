# 工程变更审查

本次为 `initial` Optimize，没有失败 E2E issue 输入。对 Magic 生成工程的最终差异逐项复核后，变化归为以下四类：

1. 父 POM 集中锁定原始 distribution ZIP 中实际使用的传递依赖版本；E2E 的 Jackson 依赖改用统一版本属性。最终五模块 dependency convergence 全部通过。
2. 清理反编译残留，包括冗余强制转换、raw generic、合成局部变量、无意义反射参数数组和冗长 Parquet builder 转换；这些修改不改变 Connector/Task/Format/provider 的公开动态类名。
3. 修复两个可诊断性问题：无效代理 URI 使用 `MessageFormat` 的 `{0}` 占位并保留 `URISyntaxException` cause；重试遇到 `InterruptedException` 时恢复线程中断位并重新抛出原异常。
4. 应用 Magic 的 `MagicFormatting` 源码风格，并增加上述两个行为的定向单元测试。

最终差异包含 45 个文件：43 个修改、2 个新增测试。其中 19 个 tracked 文件仅有格式变化，24 个 tracked 文件包含非空白 token 变化。`git diff --check` 无空白错误。最终项目树中没有 Maven `target/`、JAR、class、ZIP 或符号链接。

验证索引：

- 依赖收敛：`evidence/build/dependency-convergence-final.log`
- 单元测试：`evidence/tests/unit-tests-final.log`
- SpotBugs：`evidence/static/spotbugs-final.log`
- 动态加载：`evidence/compatibility/dynamic-loading-jshell.log`
- distribution：`evidence/distribution/distribution-validation.log`
- 最终清理：`evidence/build/maven-cleanup.log`
