# 依赖收敛修改

初始工程把 Apache HTTP Core 组件直接固定在 `4.4.11`，与
`httpasyncclient:4.1.5` 和 `httpclient:4.5.13` 的传递版本冲突。父 POM 新增
`httpcomponents.core.version=4.4.15`，并通过 dependency management 统一
`httpcore` 与 `httpcore-nio`；生产模块的两个直接依赖改为引用该属性。

该修改只影响依赖解析和 distribution 中的版本选择，不改变 Connector/Task 入口、配置、
ServiceLoader 或 E2E 测试。修改后 Enforcer dependencyConvergence 在四个 reactor 模块
全部通过，distribution 清单确认只包含 `httpcore-4.4.15.jar` 和
`httpcore-nio-4.4.15.jar`。

