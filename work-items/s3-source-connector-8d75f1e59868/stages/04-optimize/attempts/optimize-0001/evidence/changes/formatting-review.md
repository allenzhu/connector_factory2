# 格式归一化审查

Magic 已执行一轮 `RemoveUnusedImports` 与 `AutoFormat`，但同配置 dry-run 仍生成 6,448 行纯格式
patch。隔离副本验证表明再执行两轮后可收敛为零 patch，因此本 attempt 保存两轮 patch 并按相同
配置完成机械归一化。最终组合 dry-run 显示 `Applying recipes would make no changes`，独立
`RemoveUnusedImports` 也为零 patch。

OpenRewrite 6.46.1 的 `WrappingAndBracesVisitor` 对 7 个 classic for-loop 保留内部 cursor warning，
但未生成 patch 且 Maven reactor 成功。为避免仅依赖该工具的成功退出码，另对全部 84 个 Java
文件执行核心门禁：tab 为 0、尾随空白为 0、超过 120 列的行为 0。

两处长 builder 链做了局部等价重排：AWS STS provider 删除反编译残留强转并保留相同 builder
参数；E2E Testcontainers 配置改为在同一实例上的顺序 fluent 调用，镜像、网络别名、端口、命令、
等待条件、超时、场景和断言均未改变。
