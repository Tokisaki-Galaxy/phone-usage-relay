from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from mock_aw import MockAW  # noqa: E402
from tools import aw_sync  # noqa: E402

SCHEMA = """
CREATE TABLE "bucketmodel" ("key" INTEGER NOT NULL PRIMARY KEY, "id" VARCHAR(255) NOT NULL,
 "created" DATETIME NOT NULL, "name" VARCHAR(255), "type" VARCHAR(255) NOT NULL,
 "client" VARCHAR(255) NOT NULL, "hostname" VARCHAR(255) NOT NULL, "datastr" VARCHAR(255));
CREATE TABLE "eventmodel" ("id" INTEGER NOT NULL PRIMARY KEY, "bucket_id" INTEGER NOT NULL,
 "timestamp" DATETIME NOT NULL, "duration" DECIMAL(10, 5) NOT NULL, "datastr" VARCHAR(255) NOT NULL);
"""


class AwSyncUnitTest(unittest.TestCase):
    def test_timestamp_conversion(self):
        self.assertEqual(
            aw_sync.db_timestamp_to_iso("2026-12-17 10:40:44.071000+00:00"),
            "2026-12-17T10:40:44.071000+00:00",
        )
        self.assertEqual(
            aw_sync.db_timestamp_to_iso("2026-12-17 10:40:44"),
            "2026-12-17T10:40:44.000000+00:00",
        )
        self.assertEqual(
            aw_sync.db_timestamp_to_iso("2026-12-17T18:40:44.5+08:00"),
            "2026-12-17T10:40:44.500000+00:00",
        )
        self.assertEqual(
            aw_sync.db_timestamp_to_iso("2026-12-17T10:40:44Z"),
            "2026-12-17T10:40:44.000000+00:00",
        )
        with self.assertRaises(ValueError):
            aw_sync.db_timestamp_to_iso("not-a-time")

    def test_state_roundtrip_and_malformed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "sub", "state.json")
            state, existed = aw_sync.load_state(path)
            self.assertFalse(existed)
            self.assertEqual(state["push"], {})
            self.assertEqual(state["pull"], {})
            state["push"]["b"] = {"last_event_id": 12}
            state["pull"]["a"] = {"last_server_id": 7, "last_ts": "2026-12-17T00:00:00.000000+00:00"}
            aw_sync.save_state(path, state)
            loaded, existed = aw_sync.load_state(path)
            self.assertTrue(existed)
            self.assertEqual(loaded, state)
            self.assertEqual([p for p in os.listdir(os.path.dirname(path)) if p.endswith(".tmp")], [])

            with open(path, "w", encoding="utf-8") as handle:
                handle.write("{broken")
            with self.assertRaises(aw_sync.SyncError):
                aw_sync.load_state(path)
            with open(path, "r", encoding="utf-8") as handle:
                self.assertEqual(handle.read(), "{broken")

    def test_bucket_classification(self):
        self.assertTrue(aw_sync.is_phone_bucket("aw-watcher-android_ELS-AN10", {}))
        self.assertTrue(aw_sync.is_phone_bucket("custom", {"client": "aw-watcher-android"}))
        self.assertFalse(aw_sync.is_phone_bucket("aw-watcher-window_PC", {"client": "aw-watcher-window"}))
        self.assertNotIn("aw-watcher-android_ELS", [])


class AwSyncEndToEndTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "aw.db")
        self.state_path = os.path.join(self.tmp.name, "state", "aw_sync_state.json")
        self.local = MockAW().start()
        self.remote = MockAW().start()
        self.phone_id = "aw-watcher-android_ELS-AN10"
        self.win_id = "aw-watcher-window_PC"
        self.local_phone_id = "aw-watcher-android_OTHER-PHONE"

        con = sqlite3.connect(self.db_path)
        con.executescript(SCHEMA)
        con.execute(
            "INSERT INTO bucketmodel (key,id,created,type,client,hostname,datastr) VALUES (?,?,?,?,?,?,?)",
            (1, self.win_id, "2026-12-17 09:00:00.000000+00:00", "currentwindow", "aw-watcher-window", "PC", "{}"),
        )
        con.execute(
            "INSERT INTO bucketmodel (key,id,created,type,client,hostname,datastr) VALUES (?,?,?,?,?,?,?)",
            (2, self.local_phone_id, "2026-12-17 09:00:00.000000+00:00", "currentwindow", "aw-watcher-android", "OTHER-PHONE", "{}"),
        )
        con.execute(
            "INSERT INTO eventmodel (id,bucket_id,timestamp,duration,datastr) VALUES (?,?,?,?,?)",
            (1, 1, "2026-12-17 10:00:00.000000+00:00", 5.5, '{"app": "code.exe", "title": "old1"}'),
        )
        con.execute(
            "INSERT INTO eventmodel (id,bucket_id,timestamp,duration,datastr) VALUES (?,?,?,?,?)",
            (2, 1, "2026-12-17 10:01:00.000000+00:00", 3.0, '{"app": "code.exe", "title": "old2"}'),
        )
        con.execute(
            "INSERT INTO eventmodel (id,bucket_id,timestamp,duration,datastr) VALUES (?,?,?,?,?)",
            (3, 2, "2026-12-17 10:02:00.000000+00:00", 1.0, '{"app": "local.phone", "title": "skip"}'),
        )
        con.commit()
        con.close()

        self.local.precreate_bucket(
            self.win_id, {"type": "currentwindow", "client": "aw-watcher-window", "hostname": "PC"}
        )
        self.local.precreate_bucket(
            self.local_phone_id,
            {"type": "currentwindow", "client": "aw-watcher-android", "hostname": "OTHER-PHONE"},
        )
        self.remote.precreate_bucket(
            self.phone_id, {"type": "currentwindow", "client": "aw-watcher-android", "hostname": "ELS-AN10"}
        )
        self.remote.precreate_bucket(
            "aw-watcher-window_OTHER",
            {"type": "currentwindow", "client": "aw-watcher-window", "hostname": "OTHER"},
        )
        self.remote.precreate_event(
            "aw-watcher-window_OTHER", "2026-12-17T08:00:00.000000+00:00", 1.0, {"app": "other"}
        )
        self.phone_event_1 = self.remote.precreate_event(
            self.phone_id,
            "2026-12-17T09:00:00.000000+00:00",
            60.0,
            {"app": "com.tencent.mm", "title": "微信"},
        )
        self.phone_event_2 = self.remote.precreate_event(
            self.phone_id,
            "2026-12-17T09:05:00.000000+00:00",
            30.0,
            {"app": "com.android.chrome", "title": "Chrome"},
        )

    def tearDown(self):
        self.local.stop()
        self.remote.stop()
        self.tmp.cleanup()

    def add_local_event(self, event_id: int, bucket_key: int, timestamp: str, duration: float, data: dict) -> None:
        con = sqlite3.connect(self.db_path)
        con.execute(
            "INSERT INTO eventmodel (id,bucket_id,timestamp,duration,datastr) VALUES (?,?,?,?,?)",
            (event_id, bucket_key, timestamp, duration, json.dumps(data)),
        )
        con.commit()
        con.close()

    def run_sync(self, dry_run: bool = False):
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = aw_sync.run_sync(
                local_api=self.local.url,
                remote_api=self.remote.url,
                local_db=self.db_path,
                state_path=self.state_path,
                timeout=5.0,
                dry_run=dry_run,
            )
        return code, out.getvalue(), err.getvalue()

    def state(self):
        state, existed = aw_sync.load_state(self.state_path)
        self.assertTrue(existed)
        return state

    def test_full_sync_lifecycle(self):
        code, out, err = self.run_sync()
        self.assertEqual(code, 0, err)
        self.assertIn("初始化游标 2", out)
        state = self.state()
        self.assertTrue(state["push_initialized"])
        self.assertEqual(state["push"][self.win_id]["last_event_id"], 2)
        self.assertNotIn(self.local_phone_id, state["push"])
        self.not_pushed_history = True
        # 首次运行不重推电脑历史事件
        self.assertEqual(self.remote.post_count(f"/api/0/buckets/{self.win_id}/events"), 0)
        self.assertNotIn(self.win_id, self.remote.buckets)
        # 不推送本地手机 bucket
        self.assertNotIn(self.local_phone_id, self.remote.buckets)
        # 首次拉取手机桶全部事件，跳过非手机桶
        self.assertEqual(self.local.post_count(f"/api/0/buckets/{self.phone_id}"), 1)
        pulled = self.local.events[self.phone_id]
        self.assertEqual(len(pulled), 2)
        self.assertEqual(
            [(e["timestamp"], e["duration"], e["data"]) for e in pulled],
            [
                ("2026-12-17T09:00:00.000000+00:00", 60.0, {"app": "com.tencent.mm", "title": "微信"}),
                ("2026-12-17T09:05:00.000000+00:00", 30.0, {"app": "com.android.chrome", "title": "Chrome"}),
            ],
        )
        self.assertNotIn("aw-watcher-window_OTHER", self.local.buckets)
        self.assertEqual(state["pull"][self.phone_id]["last_server_id"], self.phone_event_2)
        self.assertEqual(state["pull"][self.phone_id]["last_ts"], "2026-12-17T09:05:00.000000+00:00")
        local_create = self.local.posts_for(f"/api/0/buckets/{self.phone_id}")
        self.assertEqual(
            local_create,
            [{"client": "aw-watcher-android", "type": "currentwindow", "hostname": "ELS-AN10"}],
        )

        # 重复运行不产生新数据
        state_before = Path(self.state_path).read_text(encoding="utf-8")
        code, out, err = self.run_sync()
        self.assertEqual(code, 0, err)
        self.assertEqual(len(self.local.events[self.phone_id]), 2)
        self.assertEqual(self.remote.post_count(f"/api/0/buckets/{self.win_id}/events"), 0)
        self.assertEqual(Path(self.state_path).read_text(encoding="utf-8"), state_before)

        # 新增本地事件与新的服务器手机事件，只同步增量
        self.add_local_event(4, 1, "2026-12-17 11:00:00.000000+00:00", 2.25, {"app": "new.exe", "title": "new"})
        phone_event_3 = self.remote.precreate_event(
            self.phone_id,
            "2026-12-17T09:10:00.000000+00:00",
            12.0,
            {"app": "com.tencent.mm", "title": "微信"},
        )
        code, out, err = self.run_sync()
        self.assertEqual(code, 0, err)
        self.assertEqual(self.remote.post_count(f"/api/0/buckets/{self.win_id}"), 1)
        pushed = [e for req in self.remote.posts_for(f"/api/0/buckets/{self.win_id}/events") for e in req]
        self.assertEqual(
            pushed,
            [
                {
                    "timestamp": "2026-12-17T11:00:00.000000+00:00",
                    "duration": 2.25,
                    "data": {"app": "new.exe", "title": "new"},
                }
            ],
        )
        self.assertEqual(len(self.local.events[self.phone_id]), 3)
        state = self.state()
        self.assertEqual(state["push"][self.win_id]["last_event_id"], 4)
        self.assertEqual(state["pull"][self.phone_id]["last_server_id"], phone_event_3)
        self.assertEqual(state["pull"][self.phone_id]["last_ts"], "2026-12-17T09:10:00.000000+00:00")

        # 推送失败保留游标，重试后只推一次
        self.add_local_event(5, 1, "2026-12-17 12:00:00.000000+00:00", 1.0, {"app": "retry.exe", "title": "retry"})
        self.remote.fail_events_times = 1
        code, out, err = self.run_sync()
        self.assertEqual(code, 1)
        self.assertIn("错误", err)
        self.assertEqual(self.state()["push"][self.win_id]["last_event_id"], 4)
        self.assertEqual(len(self.remote.events[self.win_id]), 1)
        code, out, err = self.run_sync()
        self.assertEqual(code, 0, err)
        self.assertEqual(self.state()["push"][self.win_id]["last_event_id"], 5)
        all_pushed = self.remote.events[self.win_id]
        self.assertEqual(len(all_pushed), 2)
        self.assertEqual(all_pushed[-1]["data"], {"app": "retry.exe", "title": "retry"})

        # 拉取失败保留水位，重试后补齐
        phone_event_4 = self.remote.precreate_event(
            self.phone_id,
            "2026-12-17T09:20:00.000000+00:00",
            5.0,
            {"app": "com.android.chrome", "title": "Chrome"},
        )
        self.local.fail_events_times = 1
        code, out, err = self.run_sync()
        self.assertEqual(code, 1)
        self.assertEqual(self.state()["pull"][self.phone_id]["last_server_id"], phone_event_3)
        self.assertEqual(len(self.local.events[self.phone_id]), 3)
        code, out, err = self.run_sync()
        self.assertEqual(code, 0, err)
        self.assertEqual(self.state()["pull"][self.phone_id]["last_server_id"], phone_event_4)
        self.assertEqual(len(self.local.events[self.phone_id]), 4)

        # dry-run 不改数据与 state
        self.add_local_event(6, 1, "2026-12-17 13:00:00.000000+00:00", 4.0, {"app": "dry.exe", "title": "dry"})
        self.remote.precreate_event(
            self.phone_id,
            "2026-12-17T09:30:00.000000+00:00",
            9.0,
            {"app": "com.tencent.mm", "title": "微信"},
        )
        state_before = Path(self.state_path).read_text(encoding="utf-8")
        code, out, err = self.run_sync(dry_run=True)
        self.assertEqual(code, 0, err)
        self.assertIn("dry-run", out)
        self.assertEqual(Path(self.state_path).read_text(encoding="utf-8"), state_before)
        self.assertEqual(len(self.remote.events[self.win_id]), 2)
        self.assertEqual(len(self.local.events[self.phone_id]), 4)

        code, out, err = self.run_sync()
        self.assertEqual(code, 0, err)
        self.assertEqual(self.state()["push"][self.win_id]["last_event_id"], 6)
        self.assertEqual(len(self.local.events[self.phone_id]), 5)

    def test_type_mismatch_fails_without_advancing(self):
        self.remote.buckets[self.win_id] = {
            "id": self.win_id,
            "type": "wrong.type",
            "client": "x",
            "hostname": "PC",
        }
        self.remote.events[self.win_id] = []
        code, out, err = self.run_sync()  # 首次运行只初始化游标
        self.assertEqual(code, 0, err)
        self.add_local_event(4, 1, "2026-12-17 11:00:00.000000+00:00", 1.0, {"app": "x"})
        code, out, err = self.run_sync()
        self.assertEqual(code, 1)
        self.assertIn("类型不一致", err)
        self.assertEqual(self.state()["push"][self.win_id]["last_event_id"], 2)


if __name__ == "__main__":
    unittest.main()
