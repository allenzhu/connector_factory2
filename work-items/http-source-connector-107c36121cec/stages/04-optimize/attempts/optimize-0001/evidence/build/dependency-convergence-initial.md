# 初始依赖收敛观测

命令：

`mvn -B org.apache.maven.plugins:maven-enforcer-plugin:3.5.0:enforce -Drules=dependencyConvergence -DskipTests`

修改前退出码为 `1`。`httpasyncclient:4.1.5` 引入 `httpcore` 和
`httpcore-nio` `4.4.15`，而模块直接依赖固定为 `4.4.11`；`httpclient:4.5.13`
另外引入 `httpcore:4.4.13`。Enforcer 因此报告 dependency convergence failure。
完整原始日志见同目录的 `dependency-convergence.log`（重跑后的通过日志），首次命令的
完整诊断保留在执行记录中。

