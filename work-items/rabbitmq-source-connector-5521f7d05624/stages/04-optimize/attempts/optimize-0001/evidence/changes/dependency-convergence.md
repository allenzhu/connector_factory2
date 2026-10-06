# 依赖收敛变更

本次 initial Optimize 只修改两个 Maven POM：

- `pom.xml` 在 dependencyManagement 中以 `${jackson.version}` 管理 `com.fasterxml.jackson.core:jackson-core`。
- `kafka-connect-rabbitmq/pom.xml` 为源码直接导入的 `TypeReference` 显式声明 `jackson-core`。

修改前 `dependency:analyze` 将 `jackson-core` 报为生产模块的 undeclared dependency；修改后生产模块的依赖树仍固定在 Jackson 2.18.2，且 `dependency:analyze -DignoreNonCompile=true` 报告无依赖问题。E2E 测试模块的传递测试依赖未改动，因为完整 E2E 由后续阶段执行。

验证证据：

- `evidence/compatibility/dependency-convergence-final.log`
- `evidence/compatibility/dependency-analyze-final.log`
- `evidence/build/maven-clean-verify-final.log`
