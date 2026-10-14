# 本次工程变化

1. 父 POM：将 15 个存在多路径版本冲突的依赖固定到本次修改前 Maven 实际选择的版本，加入构建期 dependencyConvergence；117 个生产有效依赖坐标的版本与作用域在修改前后完全一致，详见 evidence/build/runtime-dependency-comparison.json。
2. 源码模块 POM：仅增加 test scope 的 JUnit Jupiter 5.11.4；新增 PineconeBehaviorTest 的 15 个局部测试，验证向量映射、metadata List 字符串、UUID、Struct 演进、Azure 向量选择、formatter、配置、任务入口与异常策略等行为锚点。
3. PineconeSinkConnectorConfig：错误策略转大写使用 Locale.ROOT，修复非英语 Locale 下的 enum 解析问题。
4. JsonFormatterConfig：返回 ConfigDef 的新副本，避免单次调用者污染后续 formatter 配置。
5. VectorConverter：删除被立即覆盖的局部 HashMap 初始化；三处 Map 遍历使用 entrySet。metadata 标量/List 规则、异常、UUID、Azure 路径不变。
6. Validators：已确定为 null 的 URI 参数显式传 null，保持 ConfigException 行为。
7. E2E POM：Jackson databind 继承父工程 2.16.2，SLF4J simple 使用 1.7.36，消除测试环境与其 API/core 版本混用。场景源码、fixture、测试合同、断言、容差未修改。

初始模式不引用 E2E issue；所有 change-set.issue_ids 均为空。全部实际文件变化由 prepare 保存的清单与当前确定性清单推导，指纹、模式与真实文件路径均纳入精确契约。
