# 基线保护审阅

Evaluate evaluate-0001 的 14 个场景完整保留。E2E 场景源码、Python fixture 与 test-contract.yaml 的 SHA-256 和修改前记录完全一致。本次 E2E 模块唯一变化是 pom.xml 中的测试依赖版本对齐：Jackson databind 继承 2.16.2，匹配 parent BOM 的 core/annotations；SLF4J simple 1.7.36 匹配父工程 API，避免测试日志静默失效。

该变化属于 ENVIRONMENT_ONLY，不修改输入、故障注入、断言、等待时限或规范化。源码模块新增局部测试属于附加覆盖，不能替代 14 个 Kafka/Connect 3.9.1 完整运行场景。clean verify 的 -Dtest=PineconeBehaviorTest 仅运行上述局部测试，并编译原 E2E 测试类；本阶段按授权范围没有执行完整 E2E。

metadata List 原始行为仍精确为字符串 "[a, b]"；UUID 仅验证标准格式；FAIL 保留原异常 cause，LOG/IGNORE 保留返回行为。未删除场景、未削弱断言、未扩大容差，也不要求重建原始基线。
