# 基线只读复核

14 个 BASELINE_PASSED 与 14 个迁移 @Test 一一对应，方法主体保留原有输入、动作、故障和断言语义。rewritten profile 强制固定，broker/worker 都为 Apache 3.9.1。UUID 为唯一规范化字段，metadata List 字符串语义保留；1 个 ORIGINAL_FAILED 和 2 个 NOT_APPLICABLE 未入门禁。

方法映射及实际结果见 outputs/test-summary.yaml。继承测试对 String values、Struct payload、ConfigDef 的有效配置与指标缺失、精确 FQCN 和 REST 版本主要保存观察，本次通过持久化证据的独立只读复核确认；没有修改源码或断言。scope limits 已写入 report.md。
