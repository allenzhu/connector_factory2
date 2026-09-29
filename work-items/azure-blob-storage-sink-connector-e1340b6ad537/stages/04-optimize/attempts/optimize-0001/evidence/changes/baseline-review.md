# E2E 行为基线审查

Evaluate 的 11 个场景 ID 与 `task.yaml` 固定输入完全一致，未删除场景、未跳过测试、未削弱断言，也未扩大等待或数据容差。

本次 `e2e-tests` 只有两个变化：

- `e2e-tests/pom.xml`：仅把 `jackson-databind` 的硬编码版本改为父 POM 的 `${jackson.version}`，用于依赖收敛，判定为 `ENVIRONMENT_ONLY`。
- `e2e-tests/src/test/java/io/automq/connectorfactory/evaluate/AzureBlobStorageSinkE2ETest.java`：仅由 OpenRewrite 调整缩进和换行。去除全部空白后，修改前后 SHA-256 均为 `49e9489bb73010996397d8a5f4dceb0b3d0098bf00316f19bdc7b81e473ae7e3`；11 个 `@Test`、场景流程、故障注入、断言、超时和 runtime profile 分支均未改变，判定为 `UNCHANGED`。

Optimize 未执行完整 E2E；完整行为重放按阶段契约留给后续 E2E 阶段。
