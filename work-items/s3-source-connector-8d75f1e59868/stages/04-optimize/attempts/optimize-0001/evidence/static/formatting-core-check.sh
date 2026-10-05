#!/usr/bin/env bash
set -euo pipefail

project_root="/Users/jiezhu/github/connector_factory2/work-items/s3-source-connector-8d75f1e59868/project/s3-source-connector"
java_count="$(find "$project_root" -type f -name '*.java' | wc -l | tr -d ' ')"

if [[ "$java_count" == "0" ]]; then
    echo "No Java sources found" >&2
    exit 1
fi

if rg -n '\t' "$project_root" -g '*.java'; then
    echo "Tab characters found" >&2
    exit 1
fi

if rg -n '[[:blank:]]+$' "$project_root" -g '*.java'; then
    echo "Trailing whitespace found" >&2
    exit 1
fi

overlong_lines="$(find "$project_root" -type f -name '*.java' -print0 \
    | xargs -0 awk 'length($0) > 120 { print FNR ":" length($0) ":" FILENAME ":" $0 }')"
if [[ -n "$overlong_lines" ]]; then
    printf '%s\n' "$overlong_lines" >&2
    exit 1
fi

printf 'java_files=%d\ntab_characters=0\ntrailing_whitespace=0\nlines_over_120=0\n' "$java_count"
