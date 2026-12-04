#!/bin/sh
set -eu
export LC_ALL=C
export LANG=C

archive=$1
evidence_dir=$2
expected_root=s3-sink-connector-12.1.13

unzip -t "$archive" > "$evidence_dir/unzip-test.log"
unzip -Z1 "$archive" > "$evidence_dir/zip-entries.txt"
unzip -l "$archive" > "$evidence_dir/zip-listing.txt"
zipinfo -l "$archive" > "$evidence_dir/zipinfo-long.txt"
shasum -a 256 "$archive" > "$evidence_dir/sha256.txt"

entry_count=$(wc -l < "$evidence_dir/zip-entries.txt" | tr -d ' ')
root_count=$(awk -F/ 'NF > 1 {print $1}' "$evidence_dir/zip-entries.txt" | sort -u | wc -l | tr -d ' ')
root_names=$(awk -F/ 'NF > 1 {print $1}' "$evidence_dir/zip-entries.txt" | sort -u | paste -sd, -)
unsafe_path_count=$(awk '/^(\/|\\)/ || /(^|\/)\.\.(\/|$)/ || /\\/ {count++} END {print count + 0}' "$evidence_dir/zip-entries.txt")
duplicate_count=$(sort "$evidence_dir/zip-entries.txt" | uniq -d | wc -l | tr -d ' ')
symlink_count=$(awk '$1 ~ /^l/ {count++} END {print count + 0}' "$evidence_dir/zipinfo-long.txt")

required_missing=0
for required in \
    kafka-connect-storage-common-12.0.14.jar \
    kafka-connect-storage-format-12.0.14.jar \
    kafka-connect-storage-core-12.0.14.jar \
    kafka-connect-storage-partitioner-12.0.14.jar \
    kafka-connect-s3-12.1.13.jar
do
    expected_entry="$expected_root/lib/$required"
    count=$(awk -v expected="$expected_entry" '$0 == expected {count++} END {print count + 0}' "$evidence_dir/zip-entries.txt")
    if [ "$count" -ne 1 ]; then
        printf 'required_entry_error=%s count=%s\n' "$expected_entry" "$count"
        required_missing=$((required_missing + 1))
    fi
done

manifest_count=$(awk -v expected="$expected_root/manifest.json" '$0 == expected {count++} END {print count + 0}' "$evidence_dir/zip-entries.txt")
unzip -p "$archive" "$expected_root/manifest.json" \
    | jq -e '
        .name == "s3-sink-connector"
        and .version == "12.1.13"
        and .component_types == ["sink"]
        and .package_origin == "automq-rewritten"
        and .connector_class == "io.automq.connect.s3.S3SinkConnector"
        and (keys | sort) == ["component_types", "connector_class", "name", "package_origin", "version"]
    ' > "$evidence_dir/manifest-validation.log"

validation=PASSED
if [ "$root_count" -ne 1 ] \
    || [ "$root_names" != "$expected_root" ] \
    || [ "$unsafe_path_count" -ne 0 ] \
    || [ "$duplicate_count" -ne 0 ] \
    || [ "$symlink_count" -ne 0 ] \
    || [ "$required_missing" -ne 0 ] \
    || [ "$manifest_count" -ne 1 ]; then
    validation=FAILED
fi

printf 'archive=%s\n' "$archive"
printf 'entry_count=%s\n' "$entry_count"
printf 'root_count=%s\n' "$root_count"
printf 'roots=%s\n' "$root_names"
printf 'unsafe_path_count=%s\n' "$unsafe_path_count"
printf 'duplicate_count=%s\n' "$duplicate_count"
printf 'symlink_count=%s\n' "$symlink_count"
printf 'required_missing=%s\n' "$required_missing"
printf 'manifest_count=%s\n' "$manifest_count"
printf 'validation=%s\n' "$validation"

[ "$validation" = PASSED ]
