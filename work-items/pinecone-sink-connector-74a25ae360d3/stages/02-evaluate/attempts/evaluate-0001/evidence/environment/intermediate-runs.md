# 中间测试运行记录

首次原版单场景烟测通过，确认了插件发现、原始许可证流程及 Kafka 到 Pinecone 的 TLS gRPC 写入。后续调试将 JMX 探针改为宿主机预编译字节码，以适配原始 Confluent 容器中的精简 JRE。Azure schemaless Map 路径的初始断言误按 Struct 的 value_string 行为核验，校准为原版把 Map 的顶层数据并入 metadata 后重新运行。

intermediate-maven.log 记录 13 个场景全部通过及 Maven BUILD SUCCESS。该次运行的 zsh 包装在 Maven 日志结束后尝试给只读 status 变量赋值，报出 “read-only variable: status”，因此包装器退出 1。退出码文件没有捕获那次 Maven 子进程代码。最终证据使用 subprocess.Popen 重新执行同一测试命令，并直接保留 Maven 的进程退出码。
