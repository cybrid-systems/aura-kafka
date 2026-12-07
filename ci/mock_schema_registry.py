#!/usr/bin/env python3
"""A tiny Confluent Schema Registry REST mock for tests (#12).

    python3 ci/mock_schema_registry.py [--port 18081]

Implements the endpoints schema_registry.aura uses: register a version,
get a schema by id, subjects, versions, version, config and compatibility.
State is in memory; ids start at 1.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

SCHEMAS: dict[int, dict[str, object]] = {}
SUBJECTS: dict[str, list[int]] = {}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: object) -> None:  # quiet
        pass

    def send_json(self, code: int, value: object) -> None:
        body = json.dumps(value, separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def body(self) -> dict[str, object]:
        n = int(self.headers.get("Content-Length", "0"))
        return json.loads(self.rfile.read(n) or b"{}")

    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?")[0]
        m = re.fullmatch(r"/subjects/([^/]+)/versions", path)
        if m:
            subject = unquote(m.group(1))
            req = self.body()
            schema = req.get("schema")
            if not isinstance(schema, str):
                self.send_json(422, {"error_code": 42201, "message": "schema is required"})
                return
            sid = len(SCHEMAS) + 1
            SCHEMAS[sid] = {
                "schema": schema,
                "schemaType": req.get("schemaType", "AVRO"),
                "references": req.get("references", []),
            }
            SUBJECTS.setdefault(subject, []).append(sid)
            self.send_json(200, {"id": sid})
            return
        m = re.fullmatch(r"/compatibility/subjects/([^/]+)/versions/([^/]+)", path)
        if m:
            self.send_json(200, {"is_compatible": True})
            return
        self.send_json(404, {"error_code": 40401, "message": "not found"})

    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?")[0]
        m = re.fullmatch(r"/schemas/ids/(\d+)", path)
        if m:
            sid = int(m.group(1))
            if sid not in SCHEMAS:
                self.send_json(404, {"error_code": 40403, "message": "schema not found"})
                return
            self.send_json(200, SCHEMAS[sid])
            return
        if path == "/subjects":
            self.send_json(200, sorted(SUBJECTS))
            return
        m = re.fullmatch(r"/subjects/([^/]+)/versions", path)
        if m:
            subject = unquote(m.group(1))
            self.send_json(200, SUBJECTS.get(subject, []))
            return
        m = re.fullmatch(r"/subjects/([^/]+)/versions/(\d+)", path)
        if m:
            subject = unquote(m.group(1))
            version = int(m.group(2))
            ids = SUBJECTS.get(subject, [])
            if version < 1 or version > len(ids):
                self.send_json(404, {"error_code": 40402, "message": "version not found"})
                return
            sid = ids[version - 1]
            self.send_json(200, {
                "subject": subject,
                "version": version,
                "id": sid,
                **SCHEMAS[sid],
            })
            return
        m = re.fullmatch(r"/config/([^/]+)", path)
        if m:
            self.send_json(200, {"compatibilityLevel": "BACKWARD"})
            return
        self.send_json(404, {"error_code": 40401, "message": "not found"})


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=18081)
    args = ap.parse_args()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(f"schema registry mock on 127.0.0.1:{args.port}", file=sys.stderr, flush=True)
    server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
