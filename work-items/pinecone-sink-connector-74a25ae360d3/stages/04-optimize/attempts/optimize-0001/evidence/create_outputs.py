import dataclasses
import json
import pathlib
import sys

import yaml

attempt = pathlib.Path(__file__).resolve().parent.parent
repository = attempt.parents[5]
sys.path.insert(0, str(repository / "harness-core/src"))
from harness_core.fingerprinting import collect_project_files, fingerprint_project

project = attempt.parents[3] / "project/pinecone-sink-connector"
task = yaml.safe_load((attempt / "task.yaml").read_text())
before_payload = yaml.safe_load((attempt / "evidence/project-before.yaml").read_text())
before = {item["relative_path"]: item for item in before_payload["files"]}
after_files = [dataclasses.asdict(item) for item in collect_project_files(project)]
after = {item["relative_path"]: item for item in after_files}
before_fingerprint = task["inputs"]["project_fingerprint_before"]
after_fingerprint = fingerprint_project(project)
assert before_fingerprint == before_payload["fingerprint"]

def output(name, value):
    (attempt / "outputs" / name).write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True))

rationales = {
    "pom.xml": "将多路径依赖冲突固定到修改前有效版本，加入构建期 dependencyConvergence，生产依赖版本与作用域不变。",
    "kafka-connect-pinecone-sink/pom.xml": "增加 test scope 的 JUnit Jupiter，用于真实局部单元测试。",
    "e2e-tests/pom.xml": "Jackson databind 与父 BOM 对齐，SLF4J simple 与 API 对齐，仅收敛测试环境版本混用。",
    "kafka-connect-pinecone-sink/src/main/java/io/automq/connect/pinecone/PineconeSinkConnectorConfig.java":
        "使用 Locale.ROOT 修复土耳其语环境下小写错误策略的 enum 解析失败。",
    "kafka-connect-pinecone-sink/src/main/java/io/automq/connect/formatter/json/JsonFormatterConfig.java":
        "返回 ConfigDef 副本，避免调用者污染共享 formatter 配置定义。",
    "kafka-connect-pinecone-sink/src/main/java/io/automq/connect/pinecone/VectorConverter.java":
        "删除无效局部初始化，三处使用 entrySet，保留向量、metadata、UUID 与异常语义。",
    "kafka-connect-pinecone-sink/src/main/java/io/automq/connect/utils/validators/Validators.java":
        "显式传递 null 消除 known-null 静态提示，维持 URI 配置异常行为。",
    "kafka-connect-pinecone-sink/src/test/java/io/automq/connect/pinecone/PineconeBehaviorTest.java":
        "新增 15 个局部单元测试，保护原行为锚点并覆盖 Locale 与共享配置回归。",
}
changes = []
for path in sorted(before.keys() | after.keys()):
    if before.get(path) == after.get(path):
        continue
    action = "added" if path not in before else "deleted" if path not in after else "modified"
    changes.append({"path": path, "action": action, "rationale": rationales[path], "issue_ids": [],
                    "evidence": ["evidence/changes/changes.md"]})
assert len(changes) == 8
output("change-set.yaml", {"schema_version": 1, "before_project_fingerprint": before_fingerprint,
                           "after_project_fingerprint": after_fingerprint, "changes": changes})
(attempt / "outputs/project-fingerprint-after.txt").write_text(after_fingerprint + "\n")
output("optimize-summary.yaml", {
    "schema_version": 1, "status": "SUCCEEDED", "mode": "initial",
    "summary": "已收敛依赖与静态问题，15 个单元测试及全部七项工程检查通过，14 个行为基线保持完整。",
    "magic_attempt": "magic-0001", "e2e_attempt": None,
    "project_root": "project/pinecone-sink-connector",
    "before_project_fingerprint": before_fingerprint, "after_project_fingerprint": after_fingerprint,
    "changed_file_count": len(changes),
    "key_findings": [
        "15 个传递依赖版本冲突已按原有效版本锁定；117 个生产有效坐标的版本与作用域前后完全一致。",
        "Locale 与共享 ConfigDef 两项问题已由定向测试先复现再修复。",
        "SpotBugs 初始 13 条中 7 条修复、6 条按生命周期和基线语义逐项接受；未解释发现为零。",
        "固定 OpenRewrite 全 reactor 解析与 Magic 核心格式门禁通过；没有未使用 import 残余。",
        "生产异常日志 AST 审计通过，8 个异常日志保留 Throwable，缺失 ID 为预期 UUID 回退。",
        "116 个 distribution JAR 完整，迁移动态入口、版本资源、formatter 与 SDK 链接实际验证成功。",
    ], "issues": [],
})
output("issue-resolution.yaml", {"schema_version": 1, "mode": "initial", "source_e2e_attempt": None,
                                "source_issue_ids": [], "resolutions": []})

def check(identifier, method, summary, evidence):
    return {"id": identifier, "status": "PASSED", "method": method, "exit_code": 0,
            "summary": summary, "evidence": evidence}

audit = json.loads((attempt / "evidence/distribution/distribution-audit.json").read_text())
output("verification-summary.yaml", {"schema_version": 1, "status": "SUCCEEDED", "mode": "initial", "checks": [
    check("clean_build", "mvn -B clean verify -Dtest=PineconeBehaviorTest -Dsurefire.failIfNoSpecifiedTests=false",
          "全 reactor 干净构建成功；原 E2E 类编译，完整运行留给 E2E 阶段。", ["evidence/build/maven-clean-verify-final.log"]),
    check("dependency_convergence", "mvn -B clean verify; maven-enforcer-plugin:3.5.0 dependencyConvergence; mvn -B dependency:tree -Dverbose",
          "全部四个 reactor 节点依赖收敛通过，117 个生产坐标版本和作用域前后无变化。",
          ["evidence/build/maven-clean-verify-final.log", "evidence/build/dependency-tree-final.log", "evidence/build/runtime-dependency-comparison.json"]),
    check("formatting", "mvn -B org.openrewrite.maven:rewrite-maven-plugin:6.46.1:dryRunNoFork; python evidence/build/check_format.py",
          "全部 17 个 Java 源被固定 OpenRewrite 解析，无未使用 import 残余；Magic 核心格式门禁通过。",
          ["evidence/build/openrewrite-dry-run-before.log", "evidence/build/rewrite.yml", "evidence/build/format-core.log", "evidence/build/format-review.md"]),
    check("unit_tests", "mvn -B clean verify -Dtest=PineconeBehaviorTest -Dsurefire.failIfNoSpecifiedTests=false",
          "15 个真实局部单元测试通过，失败、错误、跳过均为 0。",
          ["evidence/build/maven-clean-verify-final.log", "evidence/tests/unit-tests-final.xml", "evidence/tests/unit-tests-final.txt", "evidence/tests/static-regressions-before.log"]),
    check("static_analysis", "mvn -B -pl kafka-connect-pinecone-sink com.github.spotbugs:spotbugs-maven-plugin:4.8.6.6:check -Dspotbugs.effort=Max -Dspotbugs.threshold=Low -Dspotbugs.excludeFilterFile=evidence/static/spotbugs-accepted.xml; JavaParser 3.26.2 AST audit",
          "7 条修复、6 条精确接受；最终未过滤报告恰好仅包含接受集合，未解释发现与工具错误为 0；异常日志审计通过。",
          ["evidence/static/spotbugs-final.log", "evidence/static/spotbugs-unfiltered-final.xml", "evidence/static/remaining-findings.json", "evidence/static/spotbugs-accepted.xml", "evidence/static/spotbugs-triage.md", "evidence/static/logging-audit.log", "evidence/static/logging-review.md"]),
    check("dynamic_loading", "python evidence/compatibility/check_distribution.py; javac/java DistributionLoadCheck with isolated worker/plugin URLClassLoader",
          "21 个迁移类、两类 ServiceLoader、版本、formatter 序列化及 Azure/Pinecone SDK 链接通过，旧入口不存在。",
          ["evidence/compatibility/dynamic-loading-passed.log", "evidence/compatibility/DistributionLoadCheck.java", "evidence/compatibility/check_distribution.py"]),
    check("distribution", "python evidence/compatibility/check_distribution.py; ZIP/JAR entries, manifest, resources and SHA-256 audit",
          "116 个 JAR 装配完整，提供方和旧私有 JAR 未混入，清单和 SHA-256 已保存，ZIP 与 target 已删除。",
          ["evidence/distribution/zip-listing.txt", "evidence/distribution/source-jar-listing.txt", "evidence/distribution/distribution-audit.json", "evidence/build/cleanup.json"]),
], "distribution": {"path": audit["path"], "sha256": audit["sha256"], "retained": False, "cleaned": True,
                    "evidence": ["evidence/distribution/zip-listing.txt", "evidence/distribution/distribution-audit.json", "evidence/build/cleanup.json"]}})
output("baseline-guard.yaml", {
    "schema_version": 1, "mode": "initial", "evaluate_attempt": "evaluate-0001",
    "baseline_scenario_ids": task["inputs"]["baseline_scenario_ids"], "changed_test_paths": ["e2e-tests/pom.xml"],
    "reviews": [{"path": "e2e-tests/pom.xml", "kind": "dependency_alignment", "effect": "ENVIRONMENT_ONLY",
                 "rationale": "仅对齐测试模块 Jackson 与 SLF4J 依赖版本，场景源码、fixture、合同、断言和容差完整保留。",
                 "evidence": ["evidence/tests/baseline-review.md", "evidence/build/dependency-tree-final.log"]}],
    "removed_scenario_ids": [], "weakened_assertions": [], "expanded_tolerances": [],
    "baseline_revalidation_required": False,
})
(attempt / "evidence/changes/project-after.yaml").write_text(yaml.safe_dump({"schema_version": 1,
    "fingerprint": after_fingerprint, "files": after_files}, sort_keys=False, allow_unicode=True))

report = f"""# Pinecone Sink Connector 1.1.1 Optimize 报告

工作项：pinecone-sink-connector-74a25ae360d3；attempt：optimize-0001；模式：initial；结果：SUCCEEDED。

## 目标与执行范围

消费 init-0001 → evaluate-0001 → magic-0001 的成功链与 task.yaml 固定输入，收敛 Maven 三模块工程的必要问题并验证迁移完整性。准备脚本自动选择 initial，无源 E2E issue。本阶段没有执行完整 Kafka/Connect 场景，也没有触发 E2E 或 Publish。

## 问题与修改映射

- 父 POM 锁定 15 个传递依赖冲突为修改前实际有效版本，并增加构建期 Enforcer。修改前后 117 个有效生产依赖坐标的版本及作用域逐项一致。
- 错误策略的 Locale 问题与 formatter 的共享 ConfigDef 污染，均先用测试复现失败再修复。前者使用 Locale.ROOT，后者返回新副本；正常基线输入的语义不变。
- VectorConverter 删除无效局部初始化、以 entrySet 保留原顺序和值转换；Validators 的 null 分支保留同样 ConfigException。
- 源码模块增加 test scope JUnit 与 15 项定向测试；E2E POM 只对齐 Jackson 2.16.2、SLF4J 1.7.36，原场景源未修改。
- 实际变化为 8 个文件，精确列表、动作和理由见 outputs/change-set.yaml 与 evidence/changes/changes.md。initial 模式不建立 E2E issue resolution。

## 工程检查

| 检查 | 结果 | 实际验证 |
|---|---|---|
| clean_build | PASSED / 0 | 全 reactor clean verify；指定局部单元测试，E2E 原类完成编译。 |
| dependency_convergence | PASSED / 0 | Enforcer 3.5.0 在四个节点通过；前后依赖树无生产版本/作用域变化。 |
| formatting | PASSED / 0 | OpenRewrite 6.46.1 全 reactor dryRunNoFork，解析无失败、无 unused import 残余；17 个 Java 文件通过既有核心门禁。 |
| unit_tests | PASSED / 0 | 15 tests，0 failures、0 errors、0 skipped；覆盖 metadata List 字符串、UUID、Struct、Azure、配置、任务、错误策略及修复回归。 |
| static_analysis | PASSED / 0 | SpotBugs Max/Low：初始 13 条，修复 7 条，逐项解释接受 6 条；最终未过滤集合仅为接受项，工具错误和未解释发现为 0。JavaParser AST 异常日志审计通过。 |
| dynamic_loading | PASSED / 0 | ZIP 真实 JAR 与 Kafka 3.9.1 provided parent 组成隔离类加载器；21 个迁移类、Connector/Task、两类 ServiceLoader、1.1.1 版本资源、formatter 序列化、Azure/gRPC SDK 链接均通过。 |
| distribution | PASSED / 0 | 116 JAR（115 公共 runtime 库 + 源码 JAR），ZIP 安全路径、服务文件、Manifest、版本资源、无旧入口、无 provided/原私有 JAR；已保存清单和 SHA-256 后清理。 |

OpenRewrite 的纯按列对齐建议可能造成 26 条物理行超过 120 字符（最长 214），因此未应用该纯风格 patch；当前源码符合 Magic 核心格式要求，未将 Optimize 作为主要格式化阶段，理由详见 evidence/build/format-review.md。

静态接受项精确为：Kafka start→taskConfigs 既定生命周期 1 条、无 finalizer 且保留公开扩展面的构造器提示 1 条、保留基线 metadata/values 异常回退 4 条。过滤器仅保存在 evidence；原始、未过滤与过滤后报告均保留，理由见 evidence/static/spotbugs-triage.md。

Java 异常日志审计覆盖 15 个生产文件：8 个异常日志保留 Throwable 为末位参数；唯一无 Throwable 的缺失 ID 日志属于预期 UUID 控制流回退。未增加或修改生产日志调用，未记录凭据或敏感 payload。

动态探针曾出现证据 helper 泛型编译错误，以及 worker fixture 遗漏 connect-json 的 provided Jackson 闭包；已仅修正探针与夹具，按 Kafka 3.9.1 原 POM 补全 Jackson 2.16.2 后通过。两次原始失败日志均保留；该诊断没有引起 project 变化。所有临时 JAR/class 由 TemporaryDirectory 自动删除。

## 基线保护

Evaluate 的 14 个 scenario ID 与 task 固定列表完全一致。E2E 场景 Java、Python fixture 和 test-contract.yaml 的内容 SHA 与修改前一致。E2E 唯一变化是 POM，effect=ENVIRONMENT_ONLY；没有删除场景、放宽断言、扩大容差或要求重新验证基线。完整 E2E 将由后续独立阶段执行；本次局部测试不能替代外部 TLS/gRPC、offset、故障恢复或 worker 行为验证。

## 产物、指纹与清理

- 修改前项目指纹：{before_fingerprint}
- 修改后项目指纹：{after_fingerprint}
- 实际验证的 ZIP SHA-256：{audit['sha256']}
- ZIP 原位置：distribution/target/pinecone-sink-connector-1.1.1.zip；retained=false、cleaned=true。
- 三个模块 target 已删除；project、outputs、evidence 中 JAR/class/ZIP、符号链接、target 与构建缓存残余为 0。清理证据：evidence/build/cleanup.json。

输出索引：optimize-summary.yaml、project-fingerprint-before/after.txt、change-set.yaml、issue-resolution.yaml、verification-summary.yaml、baseline-guard.yaml。证据按 build、tests、static、compatibility、distribution、changes 分类，实际命令、退出码、完整日志与报告均保留。

## 未闭环问题与下一步

issues=[]，无需人工动作。剩余 6 项静态提示已逐项解释，不构成本次阻塞；完整运行时行为仍需后续 E2E 阶段按原 14 项基线实跑。由 orchestrator 基于正式 result.yaml 决定推进，本 agent 不触发下游。
"""
(attempt / "report.md").write_text(report)
print(json.dumps({"after_project_fingerprint": after_fingerprint, "changed_file_count": len(changes),
                  "distribution_sha256": audit["sha256"]}, ensure_ascii=False, indent=2))
