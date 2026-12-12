"""Execute the Delta sink's small SQL subset against local transactional tables."""

import base64
from datetime import date, datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import re
from threading import RLock
import time

import boto3
from botocore.config import Config
from deltalake import CommitProperties, DeltaTable, write_deltalake
import pyarrow as pa
import pyarrow.compute as compute
import pyarrow.parquet as parquet


IDENTIFIER = r"(?:[a-zA-Z_][a-zA-Z_0-9]*|`[a-zA-Z_0-9-]+`)"
TABLE = rf"{IDENTIFIER}(?:\.{IDENTIFIER}){{0,2}}"
CREATE = re.compile(
    rf"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+(?P<table>{TABLE})\s*"
    r"\((?P<fields>.+)\)\s+USING\s+DELTA"
    r"(?:\s+PARTITIONED\s+BY\s*\((?P<partition_by>[^()]+)\))?\s*;?",
    re.IGNORECASE | re.DOTALL,
)
COPY = re.compile(
    rf"COPY\s+INTO\s+(?P<table>{TABLE})\s+FROM\s+'s3://(?P<bucket>[a-z0-9.-]+)/"
    r"(?P<prefix>[^']*)'\s+FILEFORMAT\s*=\s*PARQUET\s+"
    r"PATTERN\s*=\s*'partition=(?:\{(?P<partitions>\d+(?:,\d+)*)\}|(?P<partition>\d+))/'\s*;?",
    re.IGNORECASE,
)
FIELD = re.compile(
    rf"\s*(?P<column>{IDENTIFIER})\s+(?P<type>[a-zA-Z]+)"
    r"(?:\(\s*(?P<precision>\d+)\s*,\s*(?P<scale>\d+)\s*\))?"
    r"(?P<required>\s+NOT\s+NULL)?\s*(?P<separator>,|$)",
    re.IGNORECASE,
)
TYPES = {
    "TINYINT": pa.int8(),
    "SHORT": pa.int16(),
    "SMALLINT": pa.int16(),
    "INT": pa.int32(),
    "INTEGER": pa.int32(),
    "BIGINT": pa.int64(),
    "FLOAT": pa.float32(),
    "DOUBLE": pa.float64(),
    "BOOLEAN": pa.bool_(),
    "STRING": pa.string(),
    "BINARY": pa.binary(),
    "DATE": pa.date32(),
    "TIMESTAMP": pa.timestamp("us", tz="UTC"),
}
SOURCE_FILES_KEY = "fixtureSourceObjects"
FAULT_MODES = {"before_commit", "after_commit", "delay", "clear"}


class InjectedFailure(RuntimeError):
    """A deterministic error triggered for a selected COPY operation."""


def table_name(identifier):
    return ".".join(part.strip("`").lower() for part in identifier.split("."))


def arrow_schema(fields):
    schema_fields = []
    remaining = fields
    while remaining:
        match = FIELD.match(remaining)
        if match is None:
            raise ValueError(f"Unsupported fixture field definition near {remaining!r}")
        name = match["column"].strip("`")
        type_name = match["type"].upper()
        precision = match["precision"]
        if type_name == "DECIMAL" and precision is not None:
            data_type = pa.decimal128(int(precision), int(match["scale"]))
        elif type_name in TYPES and precision is None:
            data_type = TYPES[type_name]
        else:
            raise ValueError(f"Unsupported fixture SQL type: {type_name}")
        schema_fields.append(pa.field(name, data_type, nullable=not match["required"]))
        remaining = remaining[match.end():]
        if match["separator"] and not remaining.strip():
            raise ValueError("Trailing comma in fixture field definitions")
    names = [field.name for field in schema_fields]
    if len(names) != len(set(names)):
        raise ValueError(f"Duplicate columns in fixture DDL: {names}")
    return pa.schema(schema_fields)


def json_value(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    raise TypeError(f"Cannot represent {type(value).__name__} in fixture evidence")


def loaded_objects(table):
    """Read path identities persisted in the same commits as the Delta rows."""
    objects = set()
    for commit in table.history():
        if SOURCE_FILES_KEY in commit:
            objects.update(json.loads(commit[SOURCE_FILES_KEY]))
    return objects


class DeltaBackend:
    """Container-local S3 reader and transactional Delta writer for connector tests."""

    def __init__(self):
        self.root = Path(os.environ.get("DELTA_ROOT", "/tmp/delta-fixture"))
        self.root.mkdir(parents=True, exist_ok=True)
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.environ.get("S3_ENDPOINT", "http://staging:4566"),
            region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
            aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
            aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
            config=Config(
                s3={"addressing_style": "path"},
                connect_timeout=3,
                read_timeout=10,
                retries={"total_max_attempts": 1},
            ),
        )
        self.lock = RLock()
        self.events = []
        self.fault = None

    def configure_fault(self, mode, count=1, delay_seconds=0):
        if mode not in FAULT_MODES:
            raise ValueError(f"Unknown fixture fault mode: {mode}")
        if mode != "clear" and (type(count) is not int or count < 1):
            raise ValueError("Fixture fault count must be a positive integer")
        if mode == "delay" and delay_seconds <= 0:
            raise ValueError("Fixture delay must be positive")
        with self.lock:
            self.fault = None if mode == "clear" else (mode, count, float(delay_seconds))
            self._record("fault_configured", mode=mode, count=count, delay_seconds=delay_seconds)
        return {"mode": mode, "count": count, "delay_seconds": delay_seconds}

    def execute(self, sql):
        sql = sql.strip()
        create = CREATE.fullmatch(sql)
        if create:
            return self._create(create)
        copy = COPY.fullmatch(sql)
        if copy:
            return self._copy(copy)
        if re.fullmatch(r"SELECT\s+1\s*;?", sql, re.IGNORECASE):
            return {"columns": ["1"], "rows": [{"1": 1}]}
        raise ValueError(f"Unsupported SQL in local Delta fixture: {sql}")

    def snapshot(self):
        with self.lock:
            tables = {}
            for path in sorted(self.root.iterdir()):
                if not (path / "_delta_log").is_dir():
                    continue
                table = DeltaTable(path)
                arrow = table.to_pyarrow_table()
                tables[path.name] = {
                    "rows": arrow.to_pylist(),
                    "schema": {field.name: str(field.type) for field in arrow.schema},
                    "partition_columns": table.metadata().partition_columns,
                    "version": table.version(),
                    "loaded_files": sorted(loaded_objects(table)),
                    "commits": [
                        {"version": commit["version"], "operation": commit["operation"]}
                        for commit in table.history()
                    ],
                    "data_files": sorted(Path(uri).name for uri in table.file_uris()),
                }
            return json.loads(json.dumps({"tables": tables, "events": self.events}, default=json_value))

    def _create(self, match):
        name = table_name(match["table"])
        schema = arrow_schema(match["fields"])
        partition_by = match["partition_by"]
        columns = [part.strip().strip("`") for part in partition_by.split(",")] if partition_by else []
        if any(column not in schema.names for column in columns):
            raise ValueError(f"Unknown fixture partition columns: {columns}")
        with self.lock:
            DeltaTable.create(self.root / name, schema, mode="ignore", partition_by=columns)
            self._record("create", table=name, columns=schema.names)
        return {"columns": [], "rows": []}

    def _copy(self, match):
        name = table_name(match["table"])
        bucket = match["bucket"]
        prefix = match["prefix"].rstrip("/")
        if prefix:
            prefix += "/"
        partitions = set((match["partitions"] or match["partition"]).split(","))
        with self.lock:
            fault_mode, delay_seconds = self._take_fault()
            self._record("copy_started", table=name, bucket=bucket, prefix=prefix, partitions=sorted(partitions))
        if fault_mode == "delay":
            time.sleep(delay_seconds)
        try:
            with self.lock:
                if fault_mode == "before_commit":
                    raise InjectedFailure(
                        "ProtocolChangedException: the protocol version of the Delta table "
                        "has been changed by a concurrent update"
                    )
                result = self._commit_copy(name, bucket, prefix, partitions)
                if fault_mode == "after_commit":
                    raise InjectedFailure("NoHttpResponseException: fixture lost COPY response after Delta commit")
                return result
        except Exception as error:
            with self.lock:
                self._record("copy_failed", table=name, phase=fault_mode, error=str(error))
            raise

    def _commit_copy(self, name, bucket, prefix, partitions):
        table_path = self.root / name
        if not (table_path / "_delta_log").is_dir():
            raise ValueError(f"Delta table {name} does not exist")
        table = DeltaTable(table_path)
        loaded = loaded_objects(table)
        schema = pa.schema(table.schema().to_arrow())
        loaded_files = []
        skipped_files = []
        ids_by_file = {}
        batches = []
        for key, partition in self._list_parquet(bucket, prefix, partitions):
            source = f"s3://{bucket}/{key}"
            if source in loaded:
                skipped_files.append(source)
                continue
            rows = self._read_parquet(bucket, key, partition, schema)
            batches.append(rows)
            loaded_files.append(source)
            if "id" in rows.column_names:
                ids_by_file[source] = rows["id"].to_pylist()

        inserted = 0
        if batches:
            data = pa.concat_tables(batches)
            inserted = data.num_rows
            write_deltalake(
                table,
                data,
                mode="append",
                commit_properties=CommitProperties(
                    custom_metadata={SOURCE_FILES_KEY: json.dumps(loaded_files, separators=(",", ":"))},
                ),
            )
        event = {
            "table": name,
            "loaded_files": loaded_files,
            "skipped_files": skipped_files,
            "ids_by_file": ids_by_file,
            "inserted_rows": inserted,
            "version": DeltaTable(table_path).version(),
        }
        self._record("copy_committed" if batches else "copy_skipped", **event)
        columns = ["num_affected_rows", "num_inserted_rows", "num_skipped_corrupt_files"]
        return {
            "columns": columns,
            "rows": [dict(zip(columns, (inserted, inserted, 0)))],
            **event,
        }

    def _list_parquet(self, bucket, prefix, partitions):
        paginator = self.s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                key = item["Key"]
                relative = key[len(prefix):]
                directory, _, remainder = relative.partition("/")
                partition = directory.removeprefix("partition=")
                if directory.startswith("partition=") and partition in partitions and remainder.endswith(".parquet"):
                    yield key, int(partition)

    def _read_parquet(self, bucket, key, partition, schema):
        response = self.s3.get_object(Bucket=bucket, Key=key)
        with response["Body"] as body:
            data = parquet.ParquetFile(pa.BufferReader(body.read())).read()
        extra_columns = sorted(set(data.column_names) - set(schema.names))
        if extra_columns:
            raise ValueError(f"Source Parquet contains new columns and COPY schema merge is disabled: {extra_columns}")
        arrays = []
        for field in schema:
            if field.name in data.column_names:
                values = compute.cast(data[field.name], field.type, safe=True)
            elif field.name == "partition":
                values = pa.repeat(pa.scalar(partition, type=field.type), data.num_rows)
            else:
                values = pa.nulls(data.num_rows, type=field.type)
            if not field.nullable and values.null_count:
                raise ValueError(f"Source Parquet has null values for required column {field.name}")
            arrays.append(values)
        return pa.Table.from_arrays(arrays, schema=schema)

    def _take_fault(self):
        if self.fault is None:
            return None, 0.0
        mode, count, delay = self.fault
        self.fault = (mode, count - 1, delay) if count > 1 else None
        return mode, delay

    def _record(self, event, **details):
        self.events.append({"event": event, "timestamp_ms": time.time_ns() // 1_000_000, **details})
