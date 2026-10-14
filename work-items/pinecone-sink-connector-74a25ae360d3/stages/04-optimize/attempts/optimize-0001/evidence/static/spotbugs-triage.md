# SpotBugs 逐项处置

固定工具：SpotBugs Maven Plugin 4.8.6.6，effort=Max，threshold=Low。首次未过滤分析发现 13 条，工具错误为 0。

| 提示 | 数量 | 处置 | 证据与理由 |
|---|---:|---|---|
| MS_EXPOSE_REP | 1 | 已修复 | JsonFormatterConfig.config() 返回 ConfigDef 的新副本，防止调用者添加配置污染共享定义。定向测试先复现失败，最终通过。 |
| DM_CONVERT_CASE | 1 | 已修复 | BehaviorOnError 使用 Locale.ROOT；土耳其语默认 Locale 下，小写 fail/ignore 在原实现中被转换为含点大写 I，导致 enum 解析异常。定向测试先复现失败，最终通过。 |
| DLS_DEAD_LOCAL_STORE | 1 | 已修复 | 删除 JSON Map 在立即被 readValue 结果覆盖前的无效 HashMap 初始化，解析异常控制流保持不变。 |
| WMI_WRONG_MAP_ITERATOR | 3 | 已修复 | 三处 keySet/get 改为 entrySet，保留相同的源 Map 遍历顺序、值与 metadata 转换规则。 |
| NP_LOAD_OF_KNOWN_NULL_VALUE | 1 | 已修复 | URI 为 null 的分支显式传入 null，保持同样的 ConfigException 类型与消息。新增拒绝 null 的测试通过。 |
| UWF_FIELD_NOT_INITIALIZED_IN_CONSTRUCTOR | 1 | 接受既有生命周期约束 | PineconeSinkConnector.taskConfigs 由 Kafka 在 start 初始化配置后调用。单元测试按此顺序验证任务配置。增加新回退会改变公开生命周期。 |
| CT_CONSTRUCTOR_THROW | 1 | 接受既有公开扩展面 | VectorConverter 的 formatter 初始化可以抛出异常，类没有 finalizer。该通用提示需要恶意子类 finalizer 才能成立；将公开类 final 化会缩小既有扩展面，超出本次必要收敛。ServiceLoader/formatter 初始化实际执行成功。 |
| DCN_NULLPOINTER_EXCEPTION | 4 | 保留基线异常语义 | 精确位于 VectorConverter.extractVectorFromString、extractVectorFromStruct、extractVectorsFromMap、getValuesArray。前三者保留缺省 metadata 的回退，后者保留缺失 values 的异常类型/消息。Struct 缺省 metadata 已由单元测试覆盖；不能借静态提示改写已验证的原始异常策略。 |

接受项均以 class + method + bug pattern 精确匹配，过滤器仅保存于本 attempt evidence，未写入生产工程。最终未过滤报告仍恰好为上述 6 条、工具错误 0；集合与过滤器逐项一致，未解释发现为 0。应用该精确过滤器的实际 check 返回 0、未过滤范围内的新发现为 0。

索引：spotbugs-before.xml、spotbugs-unfiltered-final.xml、remaining-findings.json、spotbugs-filtered-final.xml、spotbugs-accepted.xml；静态回归前后证据位于 evidence/tests/。
