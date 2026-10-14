# 格式一致性验证

按 Magic 记录的相同固定版本 6.46.1、相同 style、RemoveUnusedImports → AutoFormat 顺序，对全部 reactor 实际执行 dryRunNoFork，退出 0，无解析失败。建议 patch 只有 AutoFormat 的对齐变化，没有 RemoveUnusedImports 残余。

继承原 Magic 的核心格式门禁，针对当前 17 个 Java 源文件实际执行 _validate_java_source_format，退出 0：四空格缩进、无 tab、120 字符上限、短继承声明合并、链式调用相对缩进及迁移 E2E 资源约束均通过。

未将纯 AutoFormat 对齐建议应用到工程：其对部分反编译长调用进行按列对齐，会使 patch 的若干新增物理行超过 120 字符。当前工程满足既有核心约束，本次不把 Optimize 作为主要格式化阶段。新增局部测试同样满足上述门禁，全部生产与测试源已被固定 OpenRewrite 解析。原始建议保存在 openrewrite-residual.patch，便于审阅，不作为成功所需源码变化。

实际命令与完整日志：openrewrite-dry-run-before.log、rewrite.yml、format-core.log、check_format.py。
