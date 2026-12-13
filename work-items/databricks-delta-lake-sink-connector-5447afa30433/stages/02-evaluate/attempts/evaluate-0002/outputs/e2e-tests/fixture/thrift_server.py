"""Databricks JDBC 3.4.5 Thrift endpoint for the Delta sink fixture.

Field numbers and enum values follow the driver's v3.4.5 generated Thrift
models. The HTTP/TLS server is designed for a disposable test network.
"""

import json
import logging
import os
import ssl
import threading
import time
import uuid
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from thrift.Thrift import TApplicationException, TMessageType, TType
from thrift.protocol.TBinaryProtocol import TBinaryProtocol
from thrift.transport.TTransport import TMemoryBuffer

SPARK_PROTOCOL_V10 = 42250
SUCCESS = [(1, TType.I32, 0)]
FINISHED = 2
EXECUTE_STATEMENT = 0
COLUMN_BASED_SET = 1
MAX_BODY = 4 * 1024 * 1024
SESSION_METHODS = {"CloseSession", "ExecuteStatement", "GetInfo"}
OPERATION_METHODS = {
    "GetOperationStatus", "GetResultSetMetadata", "FetchResults", "CloseOperation", "CancelOperation"
}

LOG = logging.getLogger(__name__)

READERS = {
    TType.BOOL: "readBool",
    TType.I16: "readI16",
    TType.I32: "readI32",
    TType.I64: "readI64",
    TType.STRING: "readBinary",
}
WRITERS = {
    TType.BOOL: "writeBool",
    TType.I32: "writeI32",
    TType.I64: "writeI64",
    TType.DOUBLE: "writeDouble",
    TType.STRING: "writeBinary",
}


def read_fields(protocol):
    fields = {}
    protocol.readStructBegin()
    while True:
        _, wire_type, field_id = protocol.readFieldBegin()
        if wire_type == TType.STOP:
            break
        if wire_type == TType.STRUCT:
            fields[field_id] = read_fields(protocol)
        elif wire_type in READERS:
            fields[field_id] = getattr(protocol, READERS[wire_type])()
        else:
            protocol.skip(wire_type)
        protocol.readFieldEnd()
    protocol.readStructEnd()
    return fields


def write_value(protocol, wire_type, value):
    if wire_type == TType.STRUCT:
        write_fields(protocol, value)
    elif wire_type == TType.LIST:
        item_type, items = value
        protocol.writeListBegin(item_type, len(items))
        for item in items:
            write_value(protocol, item_type, item)
        protocol.writeListEnd()
    else:
        writer = getattr(protocol, WRITERS[wire_type])
        writer(value.encode("utf-8") if isinstance(value, str) else value)


def write_fields(protocol, fields):
    protocol.writeStructBegin("")
    for field_id, wire_type, value in fields:
        protocol.writeFieldBegin("", wire_type, field_id)
        write_value(protocol, wire_type, value)
        protocol.writeFieldEnd()
    protocol.writeFieldStop()
    protocol.writeStructEnd()


def status_reply(status=SUCCESS):
    return [(1, TType.STRUCT, status)]


def error_status(message, sqlstate="HY000", code=3):
    return [
        (1, TType.I32, code),
        (3, TType.STRING, sqlstate),
        (5, TType.STRING, message),
    ]


@dataclass(frozen=True)
class Handle:
    guid: bytes
    secret: bytes

    @classmethod
    def create(cls):
        return cls(uuid.uuid4().bytes, uuid.uuid4().bytes)

    @classmethod
    def from_request(cls, request):
        identifier = request[1][1]
        return cls(identifier[1], identifier[2])

    def fields(self):
        return [(1, TType.STRUCT, [
            (1, TType.STRING, self.guid),
            (2, TType.STRING, self.secret),
        ])]


@dataclass
class Operation:
    session: Handle
    columns: list
    rows: list
    modified_rows: int

    def metadata(self):
        schema = []
        for position, name in enumerate(self.columns, 1):
            # Fixture SQL results are exposed as VARCHAR; the underlying Delta
            # values and physical schema are independently read through /state.
            primitive = [(1, TType.I32, 7)]
            type_entry = [(1, TType.STRUCT, primitive)]
            type_desc = [(1, TType.LIST, (TType.STRUCT, [type_entry]))]
            schema.append([
                (1, TType.STRING, name),
                (2, TType.STRUCT, type_desc),
                (3, TType.I32, position),
            ])
        return [
            *status_reply(),
            (2, TType.STRUCT, [(1, TType.LIST, (TType.STRUCT, schema))]),
            (1281, TType.I32, COLUMN_BASED_SET),
        ]

    def fetch(self, offset):
        columns = []
        rows = self.rows[offset:]
        for position, name in enumerate(self.columns):
            values = []
            nulls = bytearray((len(rows) + 7) // 8)
            for index, row in enumerate(rows):
                value = row.get(name) if isinstance(row, dict) else row[position]
                if value is None:
                    nulls[index // 8] |= 1 << (index % 8)
                values.append("" if value is None else str(value))
            data = [(1, TType.LIST, (TType.STRING, values)), (2, TType.STRING, bytes(nulls))]
            columns.append([(7, TType.STRUCT, data)])
        return [
            *status_reply(),
            (2, TType.BOOL, False),
            (3, TType.STRUCT, [
                (1, TType.I64, offset),
                (2, TType.LIST, (TType.STRUCT, [])),
                (3, TType.LIST, (TType.STRUCT, columns)),
            ]),
            (1281, TType.STRUCT, self.metadata()),
        ]


class ThriftService:
    def __init__(self, backend):
        self.backend = backend
        self.lock = threading.Lock()
        self.sessions = set()
        self.operations = {}
        self.rpc = []
        self.sql_count = 0

    def record(self, method, result, **data):
        with self.lock:
            self.rpc.append({"method": method, "result": result, "time": time.time(), **data})

    def snapshot(self):
        with self.lock:
            service = {
                "active_sessions": len(self.sessions),
                "active_operations": len(self.operations),
                "rpc": list(self.rpc),
            }
        return {**service, "backend": self.backend.snapshot()}

    def dispatch(self, method, request):
        if method == "OpenSession":
            session = Handle.create()
            with self.lock:
                self.sessions.add(session)
            self.record(method, "success", protocol=SPARK_PROTOCOL_V10)
            return [
                *status_reply(),
                (2, TType.I32, SPARK_PROTOCOL_V10),
                (3, TType.STRUCT, session.fields()),
                (1285, TType.BOOL, True),
            ]

        if method not in SESSION_METHODS and method not in OPERATION_METHODS:
            raise TApplicationException(
                TApplicationException.UNKNOWN_METHOD, f"Unsupported fixture RPC: {method}"
            )
        handle = Handle.from_request(request)
        if method in SESSION_METHODS:
            with self.lock:
                session_exists = handle in self.sessions
            if not session_exists:
                self.record(method, "invalid_session")
                return status_reply(error_status("Unknown fixture session", "08003", 4))

            if method == "CloseSession":
                with self.lock:
                    self.sessions.remove(handle)
                    self.operations = {
                        key: op for key, op in self.operations.items() if op.session != handle
                    }
                self.record(method, "success")
                return status_reply()

            if method == "GetInfo":
                self.record(method, "success", info_type=request[2])
                value = "3.4.5-fixture" if request[2] == 18 else "Databricks SQL fixture"
                return [*status_reply(), (2, TType.STRUCT, [(1, TType.STRING, value)])]

            return self.execute(handle, request[2].decode("utf-8"))

        with self.lock:
            operation = self.operations.get(handle)
        if operation is None:
            self.record(method, "invalid_operation")
            return status_reply(error_status("Unknown fixture operation", "HY010", 4))

        self.record(method, "success")
        if method == "GetOperationStatus":
            return [
                *status_reply(),
                (2, TType.I32, FINISHED),
                (9, TType.BOOL, bool(operation.columns)),
                (11, TType.I64, operation.modified_rows),
            ]
        if method == "GetResultSetMetadata":
            return operation.metadata()
        if method == "FetchResults":
            return operation.fetch(request.get(1282, 0))
        with self.lock:
            self.operations.pop(handle, None)
        return status_reply()

    def execute(self, session, sql):
        with self.lock:
            self.sql_count += 1
            sql_ordinal = self.sql_count
        self.record("ExecuteStatement", "received", sql_ordinal=sql_ordinal, sql=sql)
        try:
            result = self.backend.execute(sql)
        except (RuntimeError, ValueError) as error:
            LOG.exception("Fixture SQL execution failed, sql_ordinal=%s", sql_ordinal)
            self.record("ExecuteStatement", "error", sql_ordinal=sql_ordinal, sql=sql, error=str(error))
            return status_reply(error_status(str(error), getattr(error, "sqlstate", "HY000")))

        operation_handle = Handle.create()
        operation = Operation(
            session,
            result.get("columns", []),
            result.get("rows", []),
            result.get("modified_rows", 0),
        )
        with self.lock:
            self.operations[operation_handle] = operation
        self.record("ExecuteStatement", "success", sql_ordinal=sql_ordinal, sql=sql)
        return [
            *status_reply(),
            (2, TType.STRUCT, [
                *operation_handle.fields(),
                (2, TType.I32, EXECUTE_STATEMENT),
                (3, TType.BOOL, bool(operation.columns)),
                (4, TType.DOUBLE, float(operation.modified_rows)),
            ]),
        ]

    def exchange(self, message):
        reader = TBinaryProtocol(TMemoryBuffer(message), strictRead=True)
        method, message_type, sequence_id = reader.readMessageBegin()
        request = read_fields(reader)
        reader.readMessageEnd()
        output = TMemoryBuffer()
        writer = TBinaryProtocol(output, strictWrite=True)
        try:
            if message_type != TMessageType.CALL:
                raise TApplicationException(TApplicationException.INVALID_MESSAGE_TYPE)
            response = self.dispatch(method, request[1])
        except (KeyError, TypeError, UnicodeDecodeError):
            LOG.exception("Malformed fixture Thrift request, method=%s", method)
            error = TApplicationException(TApplicationException.PROTOCOL_ERROR, "Malformed fixture Thrift request")
            writer.writeMessageBegin(method, TMessageType.EXCEPTION, sequence_id)
            error.write(writer)
        except TApplicationException as error:
            writer.writeMessageBegin(method, TMessageType.EXCEPTION, sequence_id)
            error.write(writer)
        else:
            writer.writeMessageBegin(method, TMessageType.REPLY, sequence_id)
            write_fields(writer, [(0, TType.STRUCT, response)])
        writer.writeMessageEnd()
        return output.getvalue()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def respond(self, code, data, content_type):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def respond_json(self, code, data):
        self.respond(code, json.dumps(data, ensure_ascii=False).encode(), "application/json")

    def do_GET(self):
        if self.path == "/health":
            self.respond_json(200, {"status": "ok"})
        elif self.path == "/state":
            self.respond_json(200, self.server.service.snapshot())
        else:
            self.respond_json(404, {"error": "Unknown fixture endpoint"})

    def do_POST(self):
        try:
            content_length = int(self.headers.get("Content-Length", "0"))
            if not 0 < content_length <= MAX_BODY:
                self.close_connection = True
                self.respond_json(400, {"error": "Fixture request length is invalid"})
                return
            data = self.rfile.read(content_length)
            if self.path == "/control/fault":
                body = json.loads(data)
                self.server.service.backend.configure_fault(
                    body["mode"], body.get("count", 1), body.get("delay_seconds", 0)
                )
                self.respond_json(200, {"status": "ok"})
            elif self.path.startswith(("/sql/", "/cliservice")):
                response = self.server.service.exchange(data)
                self.respond(200, response, "application/x-thrift")
            else:
                self.respond_json(404, {"error": "Unknown fixture endpoint"})
        except (KeyError, ValueError, UnicodeDecodeError):
            LOG.exception("Invalid fixture request")
            self.respond_json(400, {"error": "Invalid fixture request"})
        except Exception:
            LOG.exception("Fixture request processing failed")
            self.respond_json(500, {"error": "Fixture request processing failed"})


def main():
    from delta_backend import DeltaBackend

    logging.basicConfig(level=logging.INFO)
    service = ThriftService(DeltaBackend())
    port = int(os.environ.get("PORT", "443"))
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.service = service
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(os.environ["CERT_FILE"], os.environ["KEY_FILE"])
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    with server:
        server.serve_forever()


if __name__ == "__main__":
    main()

