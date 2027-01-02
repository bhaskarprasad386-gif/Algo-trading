"""Unprivileged, loopback HTTP bridge. No subprocess, live imports, or data access."""
import argparse
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import json
import re
import socket
import socketserver
import threading
from urllib.parse import urlsplit, parse_qs

PREFIX = "/api/v1/offline-backtesting"
MAX_REQUEST = 4096
MAX_RESPONSE = 512 * 1024
JOB = re.compile(r"[0-9a-f]{24}")


def route(method, url, body=None):
    parts = urlsplit(url)
    path = parts.path
    if method == "GET" and path == PREFIX+"/catalog" and not parts.query:
        return {"op":"catalog"}
    if method == "POST" and path == PREFIX+"/preflight" and not parts.query:
        if not isinstance(body,dict) or set(body)!={"session"} or not isinstance(body["session"],str):
            raise ValueError("explicit session required")
        return {"op":"preflight","session":body["session"]}
    match=re.fullmatch(PREFIX+r"/jobs/([0-9a-f]{24})(/execute|/rows)?",path)
    if not match:
        raise ValueError("unknown backtesting route")
    ident,action=match.groups()
    if method=="GET" and action is None and not parts.query:
        return {"op":"job","id":ident}
    if method=="POST" and action=="/execute" and not parts.query:
        if not isinstance(body,dict) or set(body)!={"proof_sha256"} or not isinstance(body["proof_sha256"],str) or not re.fullmatch(r"[0-9a-f]{64}",body["proof_sha256"]):
            raise ValueError("reviewed preflight digest required")
        return {"op":"execute","id":ident,"proof_sha256":body["proof_sha256"]}
    if method=="GET" and action=="/rows":
        q=parse_qs(parts.query,strict_parsing=True,max_num_fields=3)
        if set(q)!={"kind","index","offset"} or any(len(v)!=1 for v in q.values()):
            raise ValueError("invalid pagination")
        return {"op":"rows","id":ident,"kind":q["kind"][0],"index":q["index"][0],"offset":int(q["offset"][0])}
    raise ValueError("unsupported method or endpoint")


def forward(path, request):
    payload=json.dumps(request,separators=(",",":")).encode()+b"\n"
    if len(payload)>MAX_REQUEST:
        raise ValueError("request too large")
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as client:
        client.settimeout(15)
        client.connect(str(path))
        client.sendall(payload)
        with client.makefile("rb") as stream:
            raw=stream.readline(MAX_RESPONSE+1)
    if len(raw)>MAX_RESPONSE or not raw.endswith(b"\n"):
        raise ValueError("invalid dispatcher response")
    return json.loads(raw)


class BoundedServer(socketserver.ThreadingMixIn, HTTPServer):
    daemon_threads=True
    request_queue_size=8
    slots=threading.BoundedSemaphore(4)

    def process_request(self,request,address):
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request,address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self,request,address):
        try:
            super().process_request_thread(request,address)
        finally:
            self.slots.release()

    def get_request(self):
        sock,addr=super().get_request()
        sock.settimeout(20)
        return sock,addr


class Handler(BaseHTTPRequestHandler):
    server_version="IVBacktestingGateway/1"
    sys_version=""

    def log_message(self,*args):
        pass  # never log token, body, historical evidence or query string

    def reply(self,status,data):
        raw=json.dumps(data,separators=(",",":"),allow_nan=False).encode()
        self.send_response(status)
        self.send_header("Content-Type","application/json")
        self.send_header("Cache-Control","no-store")
        self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Content-Length",str(len(raw)))
        self.send_header("Connection","close")
        self.end_headers()
        self.wfile.write(raw)
        self.close_connection=True

    def handle_request(self,method):
        supplied=self.headers.get("Authorization","")
        # Explicit scoped bearer token, never cookies or permissive CORS.
        if not hmac.compare_digest(supplied.encode(),b"Bearer "+self.server.token):
            self.reply(401,{"error":"backtesting owner token required"})
            return
        try:
            body=None
            if method=="POST":
                if self.headers.get("Transfer-Encoding") or self.headers.get("Content-Type","").split(";")[0]!="application/json":
                    raise ValueError("JSON body required")
                n=int(self.headers.get("Content-Length","0"))
                if not 0<n<=MAX_REQUEST:
                    raise ValueError("invalid request size")
                body=json.loads(self.rfile.read(n))
            request=route(method,self.path,body)
            result=forward(self.server.dispatch_socket,request)
            if result.get("ok") is True:
                self.reply(200,result["data"])
            else:
                self.reply(409,{"error":result.get("error","Replay request blocked")})
        except (ValueError,TypeError,KeyError,RecursionError,OverflowError):
            self.reply(400,{"error":"Invalid backtesting request"})
        except OSError:
            self.reply(503,{"error":"Independent backtesting dispatcher unavailable"})

    def do_GET(self):
        self.handle_request("GET")

    def do_POST(self):
        self.handle_request("POST")


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--token-file",required=True,type=Path)
    p.add_argument("--socket",required=True,type=Path)
    p.add_argument("--port",type=int,default=8768)
    a=p.parse_args()
    token=a.token_file.read_bytes().strip()
    if not re.fullmatch(rb"[a-f0-9]{64}",token):
        raise ValueError("dedicated 256-bit hex owner token required")
    with BoundedServer(("127.0.0.1",a.port),Handler) as server:
        server.token=token
        server.dispatch_socket=a.socket
        server.serve_forever()


if __name__=="__main__":
    main()
