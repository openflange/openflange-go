#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""enrich-email served over the OpenFlange HTTP Pipe Protocol (http/v0.1).

One pipe, standard library only. Each record gets a `domain` member taken
from its `email`. Records are processed as they arrive: the output stream
starts before the input stream ends.

    python3 server.py            # listens on http://127.0.0.1:8765

Loopback only, no authentication: session ids are unguessable capabilities
(192 random bits). Do not expose this server to a network as it is.
"""
import hashlib
import json
import os
import queue
import secrets
import socket
import struct
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST, PORT = "127.0.0.1", 8765
NDJSON = "application/x-ndjson"
NDJSON_TYPES = (NDJSON, "application/jsonl")
IDLE_TTL = 60          # seconds a session may wait for its first attachment
RETENTION = 60         # seconds a finished session stays readable
BUFFER = 64            # records buffered between input and output (backpressure)

with open(__file__, "rb") as f:
    REVISION = hashlib.sha256(f.read()).hexdigest()[:12]   # changes when this file changes

DEFINITION = {
    "spec": "openflange.org/pipe/v0.1",
    "id": "enrich-email",
    "version": "0.1.0",
    "title": "Enrich email",
    "description": "Adds `domain` (the lower-cased part after @) to each record; null when `email` is not an address.",
    "license": "Apache-2.0",
    "scope": "record",
    "cardinality": "one-to-one",
    "deterministic": True,
    "inputs": {"records": {"kind": "records"}},
    "outputs": {"enriched": {"kind": "records"}},
    "implementation": {"type": "builtin", "name": "builtin:python-http-enrich/enrich-email"},
    "revision": REVISION,
}


def enrich(record):
    """The pipe itself: one record in, one record out."""
    if not isinstance(record, dict):
        raise ValueError("item is not an object")
    email = record.get("email")
    domain = None
    if isinstance(email, str) and email.count("@") == 1:
        local, _, host = email.partition("@")
        if local and host and not any(c.isspace() for c in email):
            domain = host.lower()
    return {**record, "domain": domain}


class Session:
    def __init__(self):
        self.id = secrets.token_urlsafe(24)
        self.state = "pending"              # pending | running | completed | failed | cancelled
        self.error = None
        self.items = queue.Queue(maxsize=BUFFER)
        self.attached = {"records": False, "enriched": False}
        self.counts = {"records": [0, 0], "enriched": [0, 0]}   # [records, bytes]
        self.deadline = time.time() + IDLE_TTL
        self.lock = threading.Lock()

    def finish(self, state, code=None, message=None):
        with self.lock:
            if self.state in ("completed", "failed", "cancelled"):
                return
            self.state = state
            if code:
                self.error = {"code": code, "message": message}
            self.deadline = time.time() + RETENTION

    def terminal(self):
        return self.state in ("completed", "failed", "cancelled")

    def status(self):
        port_state = {"pending": "connected", "running": "active"}.get(self.state, self.state)
        body = {
            "sessionId": self.id,
            "state": self.state,
            "expiresAt": iso(self.deadline),
            "ports": {
                "inputs": {"records": {"state": port_state, "records": self.counts["records"][0], "bytes": self.counts["records"][1]}},
                "outputs": {"enriched": {"state": port_state, "records": self.counts["enriched"][0], "bytes": self.counts["enriched"][1]}},
            },
        }
        if self.error:
            body["error"] = self.error
        return body


SESSIONS = {}
SESSIONS_LOCK = threading.Lock()
EOF, ABORT = object(), object()


def iso(timestamp):
    return datetime.fromtimestamp(timestamp, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def version_satisfied(wanted):
    """Exact version, or a simple range that 0.1.0 satisfies."""
    return wanted in (None, "0.1.0", "=0.1.0", "^0.1.0", "~0.1.0", "0.1", "0.1.x", "0.x", "*", ">=0.1.0")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "openflange-python-http-enrich/0.1"

    def log_message(self, fmt, *args):      # one line per request on stderr; never bodies
        sys.stderr.write("%s %s\n" % (self.command, self.path.split("/sessions/")[0] + ("/sessions/…" if "/sessions/" in self.path else "")))

    # ---- helpers ---------------------------------------------------------
    def send_json(self, status, body, extra=None):
        data = json.dumps(body, sort_keys=True).encode("utf-8") + b"\n"
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(data)

    def send_error_json(self, status, code, message):
        self.close_connection = True        # an unread request body may follow
        self.send_json(status, {"code": code, "message": message})

    def send_empty(self, status):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()

    def body_chunks(self):
        """Yields the request body piece by piece: chunked or Content-Length."""
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            while True:
                size_line = self.rfile.readline()
                if not size_line:
                    raise ConnectionError("body ended before the last chunk")
                size = int(size_line.split(b";")[0].strip() or b"0", 16)
                if size == 0:
                    while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                        pass                # trailers
                    return
                data = self.rfile.read(size)
                if len(data) != size:
                    raise ConnectionError("body ended inside a chunk")
                self.rfile.read(2)
                yield data
        else:
            remaining = int(self.headers.get("Content-Length", "0"))
            while remaining:
                data = self.rfile.read(min(remaining, 65536))
                if not data:
                    raise ConnectionError("body shorter than Content-Length")
                remaining -= len(data)
                yield data

    def body_lines(self):
        pending = b""
        for data in self.body_chunks():
            pending += data
            *lines, pending = pending.split(b"\n")
            yield from lines
        if pending:
            yield pending                   # a missing final newline is tolerated

    def session(self, session_id):
        """Returns the session, or answers 404/410 and returns None."""
        with SESSIONS_LOCK:
            session = SESSIONS.get(session_id)
        if session is None:
            self.send_error_json(404, "E_REF", "unknown session")
            return None
        idle = not any(session.attached.values()) or session.terminal()
        if idle and time.time() > session.deadline:
            session.finish("cancelled", "E_TIMEOUT", "session expired")
            with SESSIONS_LOCK:
                SESSIONS.pop(session_id, None)
            self.send_error_json(410, "E_TIMEOUT", "session expired or cleaned up")
            return None
        return session

    # ---- routing ---------------------------------------------------------
    def do_GET(self):
        parts = self.path.strip("/").split("/")
        if parts == ["pipes"]:
            self.send_json(200, {"spec": "openflange.org/http/v0.1", "pipes": [
                {"id": "enrich-email", "version": "0.1.0", "title": "Enrich email", "url": "pipes/enrich-email"}]})
        elif parts == ["pipes", "enrich-email"]:
            self.send_json(200, DEFINITION)
        elif len(parts) == 2 and parts[0] == "sessions":
            session = self.session(parts[1])
            if session:
                self.send_json(200, session.status())
        elif len(parts) == 4 and parts[0] == "sessions" and parts[2] == "outputs":
            self.stream_output(parts[1], parts[3])
        else:
            self.send_error_json(404, "E_REF", "unknown resource")

    def do_POST(self):
        parts = self.path.strip("/").split("/")
        if parts == ["pipes", "enrich-email", "sessions"]:
            self.open_session()
        elif len(parts) == 4 and parts[0] == "sessions" and parts[2] == "inputs":
            self.stream_input(parts[1], parts[3])
        else:
            self.send_error_json(404, "E_REF", "unknown resource")

    def do_DELETE(self):
        parts = self.path.strip("/").split("/")
        if len(parts) == 2 and parts[0] == "sessions":
            with SESSIONS_LOCK:
                session = SESSIONS.get(parts[1])
            if session and not session.terminal():
                session.finish("cancelled", "E_CANCELLED", "cancelled by the client")
                try:
                    session.items.put_nowait(ABORT)     # wake a waiting output
                except queue.Full:
                    pass
            self.send_empty(204)            # idempotent
        else:
            self.send_error_json(404, "E_REF", "unknown resource")

    # ---- sessions --------------------------------------------------------
    def open_session(self):
        try:
            request = json.loads(b"".join(self.body_chunks()) or b"{}")
            if not isinstance(request, dict):
                raise ValueError
        except (ValueError, ConnectionError):
            return self.send_error_json(400, "E_MANIFEST", "the session request is not a JSON object")
        inputs = request.get("inputs", ["records"])
        outputs = request.get("outputs", ["enriched"])
        for names, known in ((inputs, "records"), (outputs, "enriched")):
            if not isinstance(names, list) or len(set(names)) != len(names) or any(n != known for n in names):
                return self.send_error_json(400, "E_MANIFEST", "unknown or repeated port in the session request")
        if inputs != ["records"] or outputs != ["enriched"]:
            return self.send_error_json(422, "E_UNCONNECTED", "required ports: input `records`, output `enriched`")
        if request.get("parameters"):
            return self.send_error_json(400, "E_PARAM", "enrich-email has no parameters")
        if not version_satisfied(request.get("version")):
            return self.send_error_json(409, "E_UNSUPPORTED", "this server serves enrich-email 0.1.0")
        formats = request.get("formats") or {}
        if not any(t in NDJSON_TYPES for t in (formats.get("inputs") or {}).get("records", [NDJSON])):
            return self.send_error_json(415, "E_MEDIA", "input `records` is served as application/x-ndjson")
        if not any(t in NDJSON_TYPES for t in (formats.get("outputs") or {}).get("enriched", [NDJSON])):
            return self.send_error_json(406, "E_MEDIA", "output `enriched` is served as application/x-ndjson")

        session = Session()
        with SESSIONS_LOCK:
            for sid in [s for s, old in SESSIONS.items() if time.time() > old.deadline + RETENTION]:
                del SESSIONS[sid]           # forget long-dead sessions
            SESSIONS[session.id] = session
        base = "http://%s/sessions/%s" % (self.headers.get("Host", "%s:%d" % (HOST, PORT)), session.id)
        self.send_json(201, {
            "sessionId": session.id,
            "expiresAt": iso(session.deadline),
            "urls": {"self": base, "inputs": {"records": base + "/inputs/records"},
                     "outputs": {"enriched": base + "/outputs/enriched"}},
            "formats": {"inputs": {"records": NDJSON}, "outputs": {"enriched": NDJSON}},
        })

    def attach(self, session_id, port, expected):
        """Common checks for a port attachment. Returns the session or None."""
        session = self.session(session_id)
        if session is None:
            return None
        if port != expected:
            self.send_error_json(404, "E_REF", "unknown port")
            return None
        with session.lock:
            if session.terminal():
                self.send_error_json(409, "E_PROTOCOL", "the session is %s" % session.state)
                return None
            if session.attached[port]:
                self.send_error_json(409, "E_PROTOCOL", "port already attached")
                return None
            session.attached[port] = True
            if session.state == "pending":
                session.state = "running"
        return session

    def put(self, session, item):
        """Blocks while the buffer is full (backpressure); False if the session ended."""
        while not session.terminal():
            try:
                session.items.put(item, timeout=0.5)
                return True
            except queue.Full:
                continue
        return False

    def stream_input(self, session_id, port):
        content_type = self.headers.get("Content-Type", "").split(";")[0].strip().lower()
        if content_type not in NDJSON_TYPES:
            return self.send_error_json(415, "E_MEDIA", "Content-Type must be application/x-ndjson")
        session = self.attach(session_id, port, "records")
        if session is None:
            return
        count = session.counts["records"]
        try:
            for line in self.body_lines():
                count[0] += 1
                count[1] += len(line) + 1
                try:
                    if not line.strip():
                        raise ValueError("blank line")
                    out = enrich(json.loads(line))
                except ValueError as err:
                    session.finish("failed", "E_FORMAT", "records line %d: %s" % (count[0], err))
                    self.put_abort(session)
                    return self.send_error_json(400, "E_FORMAT", session.error["message"])
                if not self.put(session, out):
                    break                   # session cancelled or failed meanwhile
        except (ConnectionError, OSError, ValueError):
            session.finish("cancelled", "E_CANCELLED", "the input stream ended abnormally")
            self.put_abort(session)
            self.close_connection = True
            return
        if session.terminal():
            return self.send_error_json(409, "E_PROTOCOL", "the session is %s" % session.state)
        self.put(session, EOF)
        self.send_empty(204)                # only now: the whole body was received

    def put_abort(self, session):
        try:
            session.items.put_nowait(ABORT)
        except queue.Full:
            pass

    def stream_output(self, session_id, port):
        accept = self.headers.get("Accept", "*/*")
        if not any(t in accept for t in NDJSON_TYPES + ("*/*", "application/*")):
            return self.send_error_json(406, "E_MEDIA", "output `enriched` is served as application/x-ndjson")
        session = self.attach(session_id, port, "enriched")
        if session is None:
            return
        self.send_response(200)
        self.send_header("Content-Type", NDJSON)
        self.send_header("Transfer-Encoding", "chunked")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        self.wfile.flush()
        count = session.counts["enriched"]
        try:
            while True:
                try:
                    item = session.items.get(timeout=0.5)
                except queue.Empty:
                    if session.terminal():
                        item = ABORT
                    else:
                        continue
                if item is EOF:
                    self.wfile.write(b"0\r\n\r\n")       # normal end of stream
                    self.wfile.flush()
                    session.finish("completed")
                    return
                if item is ABORT:
                    return self.abort_connection()       # truncated on purpose: not a clean EOF
                data = json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
                self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))
                self.wfile.flush()                       # deliver each record promptly
                count[0] += 1
                count[1] += len(data)
        except OSError:                                  # the reader went away
            session.finish("cancelled", "E_CANCELLED", "the output reader disconnected")
            self.close_connection = True

    def abort_connection(self):
        """Resets the connection so a truncated stream is not mistaken for a complete one."""
        self.close_connection = True
        try:
            self.connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            self.connection.close()
        except OSError:
            pass


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        pass                                # aborted connections are expected; say nothing


def main():
    args = sys.argv[1:]
    if "--exit-on-stdin-eof" in args:       # for test harnesses: stop when the parent goes away
        args.remove("--exit-on-stdin-eof")
        threading.Thread(target=lambda: (sys.stdin.buffer.read(), os._exit(0)), daemon=True).start()
    port = PORT
    if len(args) == 2 and args[0] == "--port":
        port = int(args[1])
    elif args:
        sys.exit("usage: server.py [--port N] [--exit-on-stdin-eof]")
    server = Server((HOST, port), Handler)
    print("enrich-email (revision %s) on http://%s:%d — loopback only, Ctrl-C to stop" % (REVISION, HOST, port),
          file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
