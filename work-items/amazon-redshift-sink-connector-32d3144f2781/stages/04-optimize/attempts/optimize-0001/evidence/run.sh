#!/bin/bash
set -eu
log=$1
shift
{
    printf '$ '
    printf '%q ' "$@"
    printf '\n'
    rc=0
    "$@" || rc=$?
    printf '\nexit_code=%d\n' "$rc"
} > "$log" 2>&1
tail -12 "$log"
exit "$rc"
