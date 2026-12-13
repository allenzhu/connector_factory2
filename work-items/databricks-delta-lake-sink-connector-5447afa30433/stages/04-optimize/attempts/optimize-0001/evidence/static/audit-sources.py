from __future__ import annotations

import argparse
from pathlib import Path
import re
import sys

import yaml


def check_format(contract, project_root, magic_outputs):
    manifest = yaml.safe_load((magic_outputs / "project-manifest.yaml").read_text())
    summary = yaml.safe_load((magic_outputs / "build-summary.yaml").read_text())
    migration = yaml.safe_load((magic_outputs / "e2e-migration.yaml").read_text())
    module_roots = {
        project_root / module["path"] for module in manifest["modules"] if module["kind"] == "source"
    }
    e2e_root = project_root / manifest["e2e_tests"]["path"]
    e2e_contract = project_root / migration["test_contract"]
    contexts = contract._read_maven_command_contexts(summary, project_root)
    contract._validate_nonempty_java_package_directories(project_root)
    contract._validate_no_empty_java_package_declarations(project_root)
    contract._validate_java_source_format(project_root, module_roots, e2e_root, e2e_contract, contexts)
    java_files = sorted(path for path in project_root.rglob("*.java") if "target" not in path.relative_to(project_root).parts)
    longest_line = max(len(line) for path in java_files for line in path.read_text().splitlines())
    print(f"Java files: {len(java_files)}; longest line: {longest_line} columns")
    print("Magic lexical source rules: 4-space and chain indentation, 120-column limit, short inheritance layout, nonempty packages")
    check = summary.get("source_normalization", {})
    print(f"Magic OpenRewrite record: {check.get('command', '(see build-summary.yaml)')}")


def end_of_parenthesized_expression(source, start):
    depth = 1
    for offset, token in enumerate(source[start:], start=start):
        if token == "(":
            depth += 1
        elif token == ")":
            depth -= 1
            if depth == 0:
                return offset
    raise ValueError("Unbalanced logger call")


def check_static(contract, project_root, magic_outputs):
    compatibility = yaml.safe_load((magic_outputs / "analysis/compatibility.yaml").read_text())
    mapping = compatibility["package_migration"]["mappings"]
    obsolete = {
        old for entry in mapping for old in (entry["from"], entry["from"].replace(".", "/"))
    }
    recovered = [
        path for path in project_root.rglob("*")
        if path.is_file() and "target" not in path.relative_to(project_root).parts
        and any(part in {"java", "resources"} for part in path.relative_to(project_root).parts)
    ]
    java = [path for path in recovered if path.suffix == ".java"]
    markers = re.compile(r"Could not decompile|Decompiled (?:by|with)|JADX ERROR|\bBEGIN DECOMPILER\b|\bUnable to decompile\b", re.IGNORECASE)
    logger = re.compile(r"(?:\b(?:log|logger)\s*\.\s*(?:trace|debug|info|warn|error|fatal)\s*\()", re.IGNORECASE)
    message = re.compile(r"\bget(?:Localized)?Message\s*\(")
    findings = []
    forbidden_io_confluent_avro = re.compile(r"^\s*(?:package|import(?:\s+static)?)\s+io\.confluent\.connect\.avro\b", re.MULTILINE)
    for path in sorted(recovered):
        text = path.read_text()
        relative = path.relative_to(project_root)
        source = contract._translate_java_unicode_escapes(text) if path.suffix == ".java" else text
        if markers.search(source):
            findings.append(f"{relative}: unresolved decompiler marker")
        code = contract._strip_java_comments(source, preserve_literals=True) if path.suffix == ".java" else source
        compact = re.sub(r'"\s*\+\s*"', "", code)
        matches = sorted(value for value in obsolete if value in compact and value not in {"io.confluent.connect.avro", "io/confluent/connect/avro"})
        if forbidden_io_confluent_avro.search(code) or "io/confluent/connect/avro" in compact:
            matches.append("migrated Avro implementation")
        if matches:
            findings.append(f"{relative}: old implementation reference: {', '.join(matches)}")
        if path.suffix != ".java":
            continue
        masked = contract._strip_java_comments(source, preserve_literals=False)
        for call in logger.finditer(masked):
            end = end_of_parenthesized_expression(masked, call.end())
            if message.search(masked[call.end():end]):
                line = masked.count("\n", 0, call.start()) + 1
                findings.append(f"{relative}:{line}: logger receives raw exception message")
    for entry in compatibility["entrypoints"]:
        implemented = entry["implementation_class"]
        relative = Path(*implemented.split(".")).with_suffix(".java")
        if not any(path.as_posix().endswith(relative.as_posix()) for path in java):
            findings.append(f"Missing migrated Java entrypoint {implemented}")
    services = [
        path for path in recovered
        if path.name == "org.apache.kafka.connect.sink.SinkConnector" and "services" in path.parts
    ]
    connectors = {entry["implementation_class"] for entry in compatibility["entrypoints"] if entry["type"] == "sink"}
    providers = {
        line.strip() for service in services for line in service.read_text().splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    }
    if providers != connectors:
        findings.append(f"ServiceLoader expected {connectors}; found {providers}")
    for entry in compatibility["dynamic_references"]:
        if entry["kind"] != "resource":
            continue
        resources = [path for path in recovered if path.as_posix().endswith(entry["rewritten"])]
        if not resources:
            findings.append(f"Missing migrated resource {entry['rewritten']}")
    print(f"Files scanned: {len(recovered)} ({len(java)} Java sources)")
    print(f"ServiceLoader providers: {sorted(providers)}")
    print("Checked old implementation and dynamic names, migration resources, recovery markers, and raw getMessage logger calls")
    print("Retained io.confluent.connect.avro strings identify interoperable Avro schema metadata")
    if findings:
        for finding in findings:
            print(f"FAIL: {finding}")
        raise ValueError(f"{len(findings)} static findings")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("check", choices=("format", "static"))
    parser.add_argument("project", type=Path)
    parser.add_argument("magic_outputs", type=Path)
    args = parser.parse_args()
    sys.path.insert(0, str(Path("skills/connector-magic/scripts").resolve()))
    import magic_contract

    method = check_format if args.check == "format" else check_static
    method(magic_contract, args.project.resolve(), args.magic_outputs.resolve())
    print("PASS")


if __name__ == "__main__":
    main()
