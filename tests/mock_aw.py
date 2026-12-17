"""测试用的假 ActivityWatch HTTP 服务，模拟 aw-server v0.14.1 的关键行为。"""

from __future__ import annotations

import json
import threading
import urllib.parse
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


def _parse_ts(text: str) -> datetime:
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class MockAW:
    def __init__(self) -> None:
        self.buckets: dict[str, dict[str, Any]] = {}
        self.events: dict[str, list[dict[str, Any]]] = {}
        self.requests: list[tuple[str, str, Any]] = []
        self.fail_events_times = 0
        self.fail_create_times = 0
        self._next_id = 1
        self._lock = threading.Lock()
        mock = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                pass

            def _send(self, status: int, payload: Any = None) -> None:
                if payload is None:
                    body = b""
                else:
                    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                if payload is not None:
                    self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def _body(self) -> Any:
                length = int(self.headers.get("Content-Length") or 0)
                if not length:
                    return None
                raw = self.rfile.read(length)
                return json.loads(raw.decode("utf-8"))

            def do_GET(self) -> None:  # noqa: N802
                parsed = urllib.parse.urlsplit(self.path)
                path = urllib.parse.unquote(parsed.path)
                mock.requests.append(("GET", path, None))
                if path == "/api/0/buckets/":
                    self._send(200, mock.buckets)
                    return
                parts = path.strip("/").split("/")
                if len(parts) == 4 and parts[:2] == ["api", "0"] and parts[2] == "buckets":
                    bucket_id = parts[3]
                    if bucket_id not in mock.buckets:
                        self._send(404, {"message": "no bucket"})
                    else:
                        self._send(200, mock.buckets[bucket_id])
                    return
                if len(parts) == 5 and parts[:2] == ["api", "0"] and parts[2] == "buckets" and parts[4] == "events":
                    bucket_id = parts[3]
                    if bucket_id not in mock.buckets:
                        self._send(404, {"message": "no bucket"})
                        return
                    query = urllib.parse.parse_qs(parsed.query)
                    start = query.get("start", [None])[0]
                    end = query.get("end", [None])[0]
                    events = list(mock.events.get(bucket_id, []))
                    if start:
                        start_dt = _parse_ts(start)
                        events = [e for e in events if _parse_ts(e["timestamp"]) >= start_dt]
                    if end:
                        end_dt = _parse_ts(end)
                        events = [e for e in events if _parse_ts(e["timestamp"]) <= end_dt]
                    events.sort(key=lambda e: (e["timestamp"], e["id"]), reverse=True)
                    limit = query.get("limit", [None])[0]
                    if limit is not None:
                        events = events[: int(limit)]
                    self._send(200, events)
                    return
                self._send(404, {"message": "unknown path"})

            def do_POST(self) -> None:  # noqa: N802
                parsed = urllib.parse.urlsplit(self.path)
                path = urllib.parse.unquote(parsed.path)
                try:
                    body = self._body()
                except (ValueError, UnicodeDecodeError):
                    self._send(400, {"message": "bad json"})
                    return
                mock.requests.append(("POST", path, body))
                parts = path.strip("/").split("/")
                if len(parts) == 4 and parts[:2] == ["api", "0"] and parts[2] == "buckets":
                    bucket_id = parts[3]
                    with mock._lock:
                        if mock.fail_create_times > 0:
                            mock.fail_create_times -= 1
                            self._send(500, {"message": "injected create failure"})
                            return
                        if bucket_id in mock.buckets:
                            self._send(304)
                            return
                        mock.buckets[bucket_id] = {
                            "id": bucket_id,
                            "created": "2026-12-17T00:00:00.000000+00:00",
                            "name": None,
                            "type": body.get("type", "unknown"),
                            "client": body.get("client", "unknown"),
                            "hostname": body.get("hostname", "unknown"),
                            "data": {},
                        }
                        mock.events[bucket_id] = []
                    self._send(200, {})
                    return
                if len(parts) == 5 and parts[:2] == ["api", "0"] and parts[2] == "buckets" and parts[4] == "events":
                    bucket_id = parts[3]
                    with mock._lock:
                        if bucket_id not in mock.buckets:
                            self._send(404, {"message": "no bucket"})
                            return
                        if mock.fail_events_times > 0:
                            mock.fail_events_times -= 1
                            self._send(500, {"message": "injected events failure"})
                            return
                        stored = []
                        for item in body:
                            event = {
                                "id": mock._next_id,
                                "timestamp": item["timestamp"],
                                "duration": item["duration"],
                                "data": item["data"],
                            }
                            mock._next_id += 1
                            mock.events[bucket_id].append(event)
                            stored.append(event)
                        self._send(200, stored)
                    return
                self._send(404, {"message": "unknown path"})

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    @property
    def url(self) -> str:
        host, port = self._server.server_address[:2]
        return f"http://{host}:{port}"

    def start(self) -> "MockAW":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    def precreate_bucket(self, bucket_id: str, meta: dict[str, Any]) -> None:
        bucket = {
            "id": bucket_id,
            "created": "2026-12-17T00:00:00.000000+00:00",
            "name": None,
            "type": meta.get("type", "currentwindow"),
            "client": meta.get("client", "unknown"),
            "hostname": meta.get("hostname", "unknown"),
            "data": {},
        }
        self.buckets[bucket_id] = bucket
        self.events.setdefault(bucket_id, [])

    def precreate_event(
        self,
        bucket_id: str,
        timestamp: str,
        duration: float,
        data: dict[str, Any],
    ) -> int:
        event_id = self._next_id
        self._next_id += 1
        self.events.setdefault(bucket_id, []).append(
            {"id": event_id, "timestamp": timestamp, "duration": duration, "data": data}
        )
        return event_id

    def post_count(self, path: str) -> int:
        return sum(1 for method, req_path, _ in self.requests if method == "POST" and req_path == path)

    def posts_for(self, path: str) -> list[Any]:
        return [body for method, req_path, body in self.requests if method == "POST" and req_path == path]
