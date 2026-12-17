# 构建记录

在工作项项目根目录执行 `mvn -B -ntp clean verify`，JDK 17，四个 reactor 项目成功。插件模块运行 12 项单元测试，全部通过，未跳过。测试模块在没有 ZIP 参数时只编译，实际 E2E 由单独命令执行，见 [测试命令](../runtime/command.txt)。e2e-tests 仅包含测试代码，其空 JAR 不在发行包中。

发行包内有自建插件 1.2.12、RE2/J 1.7 和 Amazon Redshift JDBC 2.2.2 以及 LICENSE。Connect API 与 Kafka Clients 3.9.1、SLF4J 1.7.36 由 worker 提供，Oracle JDBC 只用作可选编译依赖。详见[清单](distribution.txt)、[构建日志](maven.log)和[实测挂载文件校验](verified-mount.json)。
