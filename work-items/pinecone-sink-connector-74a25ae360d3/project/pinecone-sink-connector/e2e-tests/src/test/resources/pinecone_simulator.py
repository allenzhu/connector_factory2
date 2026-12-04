"""Pinecone VectorService gRPC/TLS upsert semantic fixture; no cloud credentials.

Wire field numbers are from the original public Pinecone protocol descriptor.
This fixture decodes real gRPC protobuf requests, maintains namespace/id state,
and injects UNAVAILABLE and response delays. It does not model search/index admin.
"""
import concurrent.futures
import json
import struct
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import grpc

lock = threading.RLock()
state = {"events": [], "vectors": {}, "failures": 0, "delay_ms": 0, "embedding_events": []}

def varint(data, position):
    value, shift = 0, 0
    while True:
        byte = data[position]; position += 1
        value |= (byte & 127) << shift
        if byte < 128: return value, position
        shift += 7

def fields(data):
    position = 0
    while position < len(data):
        tag, position = varint(data, position)
        number, wire = tag >> 3, tag & 7
        if wire == 0: value, position = varint(data, position)
        elif wire == 1: value = data[position:position+8]; position += 8
        elif wire == 2:
            length, position = varint(data, position)
            value = data[position:position+length]; position += length
        elif wire == 5: value = data[position:position+4]; position += 4
        else: raise ValueError("Unsupported protobuf wire type: " + str(wire))
        yield number, wire, value

def proto_value(data):
    for number, wire, value in fields(data):
        if number == 1: return None
        if number == 2: return struct.unpack('<d', value)[0]
        if number == 3: return value.decode()
        if number == 4: return bool(value)
        if number == 5: return proto_struct(value)
        if number == 6: return [proto_value(v) for n,w,v in fields(value) if n == 1]

def proto_struct(data):
    result = {}
    for number, wire, value in fields(data):
        if number != 1: continue
        entry = dict((n,v) for n,w,v in fields(value))
        result[entry[1].decode()] = proto_value(entry[2])
    return result

def vector(data):
    result = {"id": "", "values": [], "metadata": {}}
    for number, wire, value in fields(data):
        if number == 1: result['id'] = value.decode()
        if number == 2:
            result['values'].extend(struct.unpack('<' + 'f' * (len(value)//4), value))
        if number == 3: result['metadata'] = proto_struct(value)
    return result

def encode_varint(value):
    result = bytearray()
    while value > 127: result.append((value & 127) | 128); value >>= 7
    result.append(value)
    return bytes(result)

def upsert(data, context):
    vectors, namespace = [], ''
    for number, wire, value in fields(data):
        if number == 1: vectors.append(vector(value))
        if number == 2: namespace = value.decode()
    with lock:
        fail = state['failures'] > 0
        if fail: state['failures'] -= 1
        delay = state['delay_ms']
        event = {"namespace": namespace, "vectors": vectors, "started_at": time.time(),
                 "api_key_present": bool(dict(context.invocation_metadata()).get('api-key')),
                 "outcome": 'UNAVAILABLE' if fail else 'OK', "delay_ms": delay}
        state['events'].append(event)
    if delay: time.sleep(delay/1000)
    event['completed_at'] = time.time()
    if fail: context.abort(grpc.StatusCode.UNAVAILABLE, 'fixture injected temporary failure')
    with lock:
        for item in vectors: state['vectors'][namespace + '/' + item['id']] = item
    return b'\x08' + encode_varint(len(vectors))

class Admin(BaseHTTPRequestHandler):
    def log_message(self, *args): pass
    def send_json(self, value):
        data = json.dumps(value).encode()
        self.send_response(200); self.send_header('Content-Type','application/json')
        self.send_header('Content-Length',str(len(data))); self.end_headers(); self.wfile.write(data)
    def do_GET(self):
        with lock: self.send_json(state)
    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers.get('Content-Length',0))) or b'{}')
        with lock:
            if self.path == '/control':
                state['failures'] = data.get('failures', 0)
                state['delay_ms'] = data.get('delay_ms', 0)
                self.send_json({'accepted': True})
            elif 'embeddings' in self.path:
                inputs = data['input']; inputs = [inputs] if isinstance(inputs,str) else inputs
                state['embedding_events'].append({'path': self.path, 'input': inputs,
                                                   'api_key_present': bool(self.headers.get('api-key'))})
                self.send_json({'object':'list','data':[{'object':'embedding','index':i,
                      'embedding':[0.25,0.5,0.75]} for i in range(len(inputs))],
                      'model':'fixture','usage':{'prompt_tokens':len(inputs),'total_tokens':len(inputs)}})
            else: self.send_json({'unknown':self.path})

server = grpc.server(concurrent.futures.ThreadPoolExecutor(max_workers=8))
server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler('VectorService', {
    'Upsert': grpc.unary_unary_rpc_method_handler(upsert, request_deserializer=lambda x:x,
                                                 response_serializer=lambda x:x)}),))
server.add_secure_port('[::]:443', grpc.ssl_server_credentials(((open('/fixture/key.pem','rb').read(),
                                                                open('/fixture/cert.pem','rb').read()),)))
server.start()
print('PINECONE_FIXTURE_READY grpcio=1.70.0 TLS VectorService/Upsert',flush=True)
tls_http = ThreadingHTTPServer(('0.0.0.0',8443),Admin)
tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls_context.load_cert_chain('/fixture/cert.pem','/fixture/key.pem')
tls_http.socket = tls_context.wrap_socket(tls_http.socket,server_side=True)
threading.Thread(target=tls_http.serve_forever,daemon=True).start()
ThreadingHTTPServer(('0.0.0.0',8080),Admin).serve_forever()
