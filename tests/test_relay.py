from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import relay  # noqa: E402
from mock_aw import MockAW  # noqa: E402

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class RelayTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "relay.db")
        self.aw = MockAW().start()
        self.config = relay.RelayConfig(
            token="secret-token",
            db_path=self.db_path,
            aw_api_url=self.aw.url,
        )
        self.server = relay.make_server("127.0.0.1", 0, self.config)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        host, port = self.server.server_address[:2]
        self.base = f"http://{host}:{port}"

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)
        self.aw.stop()
        self.tmp.cleanup()

    def post(self, payload, token="secret-token", raw=None, path="/usage/events"):
        data = raw if raw is not None else json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        request = urllib.request.Request(self.base + path, data=data, headers=headers, method="POST")
        try:
            with OPENER.open(request, timeout=5) as response:
                return response.status, dict(response.headers), json.loads(response.read())
        except urllib.error.HTTPError as exc:
            body = exc.read()
            return exc.code, dict(exc.headers), json.loads(body)

    def get(self, path):
        request = urllib.request.Request(self.base + path, method="GET")
        try:
            with OPENER.open(request, timeout=5) as response:
                return response.status, dict(response.headers), json.loads(response.read())
        except urllib.error.HTTPError as exc:
            return exc.code, dict(exc.headers), json.loads(exc.read())

    def batch(self, batch_id="batch-1", device="ELS-AN10", events=None):
        if events is None:
            events = [
                {
                    "pkg": "com.tencent.mm",
                    "app": "微信",
                    "startMs": 1797354720000,
                    "endMs": 1797354780000,
                }
            ]
        return {"batchId": batch_id, "device": device, "events": events}

    def db_rows(self):
        con = sqlite3.connect(self.db_path)
        con.row_factory = sqlite3.Row
        try:
            return [dict(row) for row in con.execute("SELECT * FROM batches")]
        finally:
            con.close()

    def test_health_and_content_type(self):
        status, headers, body = self.get("/health")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"ok": True})
        self.assertEqual(headers.get("Content-Type"), "application/json; charset=utf-8")

    def test_auth_required(self):
        status, headers, body = self.post(self.batch(), token=None)
        self.assertEqual(status, 401)
        self.assertEqual(headers.get("Content-Type"), "application/json; charset=utf-8")
        self.assertFalse(body["ok"])
        status, _, _ = self.post(self.batch(), token="wrong")
        self.assertEqual(status, 401)
        self.assertEqual(self.aw.requests, [])
        self.assertEqual(self.db_rows(), [])

    def test_bad_requests_return_400(self):
        cases = [
            (None, b"{not json"),
            ({"device": "ELS-AN10", "events": []}, None),
            ({"batchId": "b", "device": "ELS-AN10"}, None),
            (self.batch(events=[{"pkg": "", "app": "x", "startMs": 1, "endMs": 2}]), None),
            (self.batch(events=[{"pkg": "a", "app": "x", "startMs": 5, "endMs": 5}]), None),
            (self.batch(events=[{"pkg": "a", "app": "x", "startMs": 10, "endMs": 5}]), None),
            (self.batch(events=[{"pkg": "a", "app": "x", "startMs": True, "endMs": 5}]), None),
            (self.batch(events=[{"pkg": "a", "app": "x", "startMs": "1", "endMs": 5}]), None),
            (self.batch(events=[{"pkg": "a", "startMs": 1, "endMs": 5}]), None),
        ]
        for payload, raw in cases:
            with self.subTest(payload=payload):
                status, headers, body = self.post(payload, raw=raw)
                self.assertEqual(status, 400)
                self.assertEqual(headers.get("Content-Type"), "application/json; charset=utf-8")
                self.assertFalse(body["ok"])
        self.assertEqual(self.aw.requests, [])
        self.assertEqual(self.db_rows(), [])

    def test_empty_events_returns_200_without_import(self):
        status, _, body = self.post(self.batch(events=[]))
        self.assertEqual(status, 200)
        self.assertEqual(body, {"ok": True, "duplicate": False, "imported": 0})
        self.assertEqual(self.aw.requests, [])
        self.assertEqual(self.db_rows(), [])

    def test_first_import_converts_events(self):
        events = [
            {
                "pkg": "com.tencent.mm",
                "app": "微信",
                "startMs": 1797354720000,
                "endMs": 1797354780000,
                "extra": "kept-in-payload",
            },
            {"pkg": "com.android.chrome", "app": "Chrome", "startMs": 1797354780500, "endMs": 1797354780999},
        ]
        status, headers, body = self.post(self.batch(events=events))
        self.assertEqual(status, 200)
        self.assertEqual(headers.get("Content-Type"), "application/json; charset=utf-8")
        self.assertEqual(body, {"ok": True, "duplicate": False, "imported": 2})

        bucket_id = "aw-watcher-android_ELS-AN10"
        self.assertEqual(
            self.aw.posts_for(f"/api/0/buckets/{bucket_id}"),
            [{"client": "aw-watcher-android", "type": "currentwindow", "hostname": "ELS-AN10"}],
        )
        posted = self.aw.posts_for(f"/api/0/buckets/{bucket_id}/events")
        self.assertEqual(len(posted), 1)
        expected_ts = datetime.fromtimestamp(1797354720, tz=timezone.utc).isoformat(timespec="microseconds")
        self.assertEqual(
            posted[0],
            [
                {
                    "timestamp": expected_ts,
                    "duration": 60.0,
                    "data": {"app": "com.tencent.mm", "title": "微信"},
                },
                {
                    "timestamp": relay.ms_to_iso(1797354780500),
                    "duration": 0.0,
                    "data": {"app": "com.android.chrome", "title": "Chrome"},
                },
            ],
        )
        rows = self.db_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["batch_id"], "batch-1")
        self.assertEqual(rows[0]["device"], "ELS-AN10")
        self.assertEqual(rows[0]["aw_imported"], 1)
        self.assertIsNotNone(rows[0]["aw_imported_at"])
        self.assertEqual(json.loads(rows[0]["payload"]), events)

    def test_duplicate_batch_is_idempotent(self):
        status, _, body = self.post(self.batch())
        self.assertEqual(status, 200)
        self.assertEqual(body["imported"], 1)
        requests_before = len(self.aw.requests)
        status, _, body = self.post(self.batch(events=[]))
        self.assertEqual(status, 200)
        self.assertEqual(body, {"ok": True, "duplicate": True, "imported": 0})
        # 同 batchId 不同内容也按幂等处理，不触发第二次导入
        other = self.batch(events=[{"pkg": "com.other", "app": "其他", "startMs": 1797354800000, "endMs": 1797354860000}])
        status, _, body = self.post(other)
        self.assertEqual(status, 200)
        self.assertEqual(body, {"ok": True, "duplicate": True, "imported": 0})
        self.assertEqual(len(self.aw.requests), requests_before)
        self.assertEqual(len(self.db_rows()), 1)

    def test_aw_failure_then_retry_without_duplicate(self):
        self.aw.fail_events_times = 1
        status, _, body = self.post(self.batch())
        self.assertEqual(status, 502)
        self.assertFalse(body["ok"])
        rows = self.db_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["aw_imported"], 0)
        self.assertIsNone(rows[0]["aw_imported_at"])
        self.assertEqual(len(self.aw.events["aw-watcher-android_ELS-AN10"]), 0)

        status, _, body = self.post(self.batch())
        self.assertEqual(status, 200)
        self.assertEqual(body, {"ok": True, "duplicate": False, "imported": 1})
        self.assertEqual(self.db_rows()[0]["aw_imported"], 1)
        self.assertEqual(len(self.aw.events["aw-watcher-android_ELS-AN10"]), 1)

        status, _, body = self.post(self.batch())
        self.assertEqual(body, {"ok": True, "duplicate": True, "imported": 0})
        self.assertEqual(len(self.aw.events["aw-watcher-android_ELS-AN10"]), 1)
        # 重试时二次建桶返回 304，服务端应兼容
        self.assertEqual(self.aw.post_count("/api/0/buckets/aw-watcher-android_ELS-AN10"), 2)

    def test_bucket_create_failure_then_retry(self):
        self.aw.fail_create_times = 1
        status, _, _ = self.post(self.batch())
        self.assertEqual(status, 502)
        self.assertEqual(self.db_rows()[0]["aw_imported"], 0)
        status, _, body = self.post(self.batch())
        self.assertEqual(status, 200)
        self.assertEqual(body["imported"], 1)
        self.assertEqual(len(self.aw.events["aw-watcher-android_ELS-AN10"]), 1)

    def test_payload_too_large(self):
        big = b'{"batchId":"x","device":"D","events":[]}' + b" " * (relay.MAX_BODY_BYTES + 1)
        status, headers, body = self.post(None, raw=big)
        self.assertEqual(status, 413)
        self.assertEqual(headers.get("Content-Type"), "application/json; charset=utf-8")
        self.assertFalse(body["ok"])

    def test_routes_and_methods(self):
        status, _, body = self.get("/nope")
        self.assertEqual(status, 404)
        self.assertFalse(body["ok"])
        status, _, body = self.get("/usage/events")
        self.assertEqual(status, 405)
        request = urllib.request.Request(self.base + "/usage/events", data=b"{}", method="PUT")
        try:
            OPENER.open(request, timeout=5)
            self.fail("expected HTTPError")
        except urllib.error.HTTPError as exc:
            self.assertEqual(exc.code, 405)
            self.assertEqual(json.loads(exc.read())["ok"], False)


class ConvertTest(unittest.TestCase):
    def test_ms_to_iso_and_short_duration(self):
        self.assertEqual(relay.ms_to_iso(0), "1970-01-01T00:00:00.000000+00:00")
        self.assertEqual(relay.ms_to_iso(1797354720123), "2026-12-15T17:12:00.123000+00:00")
        converted = relay.convert_events(
            [{"pkg": "p", "app": "A", "startMs": 1000, "endMs": 1999}]
        )
        self.assertEqual(converted[0]["duration"], 0.0)
        converted = relay.convert_events(
            [{"pkg": "p", "app": "A", "startMs": 1000, "endMs": 2000}]
        )
        self.assertEqual(converted[0]["duration"], 1.0)


if __name__ == "__main__":
    unittest.main()
