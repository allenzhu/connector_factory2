# 依赖收敛审查

初始 Maven Enforcer `dependencyConvergence` 在生产模块中发现 Guava、Jackson annotations、
Commons Compress、Commons Codec、Commons Lang、Hadoop/Parquet 与 AWS SDK 所带 Netty 等传递
依赖存在多版本路径。父 POM 通过 `dependencyManagement` 统一为当前依赖图中已解析的兼容版本，
其中 Netty 使用 BOM 统一整个组件族，未新增 Connector 运行入口或私有实现依赖。

最终全 reactor（包括 distribution 与 e2e-tests）逐模块通过
`maven-enforcer-plugin:3.5.0 dependencyConvergence`。各轮失败路径和最终成功日志均保留在
`evidence/static/dependency-convergence*.log`。
