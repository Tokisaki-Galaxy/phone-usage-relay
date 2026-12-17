#!/usr/bin/env python3
"""电脑端 ActivityWatch 增量镜像工具。

推送本地电脑事件到服务器 AW，并把服务器上的手机事件拉回本地 AW。
仅使用 Python 标准库，兼容 Windows 与 Linux。
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

BATCH_SIZE = 500
PULL_OVERLAP = timedelta(hours=24)
ANDROID_PREFIX = "aw-watcher-android_"
ANDROID_CLIENT = "aw-watcher-android"
DEFAULT_LOCAL_API = "http://127.0.0.1:5600"
DEFAULT_REMOTE_API = "http://100.101.92.99:5600"

# 直连本地与内网 AW，绕过环境中的 HTTP(S)_PROXY。
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class SyncError(RuntimeError):
    """同步过程中的可预期错误。"""


def default_local_db() -> str:
    override = os.environ.get("AW_LOCAL_DB")
    if override:
        return override
    if os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or os.path.expanduser("~")
        return os.path.join(base, "activitywatch", "activitywatch", "aw-server", "peewee-sqlite.v2.db")
    base = os.environ.get("XDG_DATA_HOME") or os.path.expanduser("~/.local/share")
    return os.path.join(base, "activitywatch", "aw-server", "peewee-sqlite.v2.db")


def default_state_path() -> str:
    if os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or os.path.expanduser("~")
        return os.path.join(base, "phone-usage-relay", "aw_sync_state.json")
    base = os.environ.get("XDG_STATE_HOME") or os.path.expanduser("~/.local/state")
    return os.path.join(base, "phone-usage-relay", "aw_sync_state.json")


def normalize_iso(value: str) -> str:
    """把数据库或 AW 里的时间字符串转成带微秒的 UTC ISO 8601。"""
    if not isinstance(value, str) or not value.strip():
        raise ValueError("时间字段必须是非空字符串")
    text = value.strip()
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    if "T" not in text:
        text = text.replace(" ", "T", 1)
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")


def db_timestamp_to_iso(value: Any) -> str:
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if not isinstance(value, str):
        value = str(value)
    return normalize_iso(value)


def parse_aw_ts(value: str) -> datetime:
    return datetime.fromisoformat(normalize_iso(value))


def http_request(
    method: str,
    url: str,
    payload: Any = None,
    timeout: float = 15.0,
) -> tuple[int, bytes]:
    data = None
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with _OPENER.open(request, timeout=timeout) as response:
            return response.status, response.read(8 * 1024 * 1024)
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read(4096)
        except OSError:
            body = b""
        finally:
            exc.close()
        return exc.code, body
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise SyncError(f"{method} {url} 网络失败: {type(exc).__name__}: {exc}") from exc


def bucket_url(base: str, bucket_id: str) -> str:
    return f"{base}/api/0/buckets/{urllib.parse.quote(bucket_id, safe='')}"


def list_buckets(base: str, timeout: float) -> dict[str, Any]:
    status, body = http_request("GET", f"{base}/api/0/buckets/", timeout=timeout)
    if status != 200:
        raise SyncError(f"读取 buckets 失败 {base}: HTTP {status}")
    try:
        data = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise SyncError(f"buckets 响应不是合法 JSON: {base}") from exc
    if not isinstance(data, dict):
        raise SyncError(f"buckets 响应格式异常: {base}")
    return data


def check_bucket_type(existing: dict[str, Any], bucket_id: str, meta: dict[str, Any]) -> None:
    current = existing.get(bucket_id)
    if current and current.get("type") != meta.get("type"):
        raise SyncError(
            f"bucket {bucket_id} 类型不一致: 已有 {current.get('type')}，期望 {meta.get('type')}"
        )


def ensure_bucket(
    base: str,
    meta: dict[str, Any],
    existing: dict[str, Any],
    timeout: float,
) -> None:
    bucket_id = meta["id"]
    check_bucket_type(existing, bucket_id, meta)
    if bucket_id in existing:
        return
    url = bucket_url(base, bucket_id)
    body = {
        "client": meta.get("client") or "unknown",
        "type": meta.get("type") or "unknown",
        "hostname": meta.get("hostname") or "unknown",
    }
    status, _ = http_request("POST", url, body, timeout=timeout)
    if 200 <= status < 300 or status in (304, 409):
        existing[bucket_id] = meta
        return
    if 300 <= status < 500:
        get_status, _ = http_request("GET", url, timeout=timeout)
        if get_status == 200:
            existing[bucket_id] = meta
            return
    raise SyncError(f"创建 bucket {bucket_id} 失败 {base}: HTTP {status}")


def post_events(base: str, bucket_id: str, events: list[dict[str, Any]], timeout: float) -> None:
    url = bucket_url(base, bucket_id) + "/events"
    status, _ = http_request("POST", url, events, timeout=timeout)
    if status not in (200, 201):
        raise SyncError(f"写入 bucket {bucket_id} 事件失败 {base}: HTTP {status}")


def load_state(path: str) -> tuple[dict[str, Any], bool]:
    if not os.path.exists(path):
        return {"version": 1, "push_initialized": False, "push": {}, "pull": {}}, False
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError) as exc:
        raise SyncError(f"读取 state 失败 {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise SyncError(f"state 格式异常: {path}")
    if not isinstance(data.get("push", {}), dict) or not isinstance(data.get("pull", {}), dict):
        raise SyncError(f"state 格式异常: {path}")
    data.setdefault("version", 1)
    data.setdefault("push", {})
    data.setdefault("pull", {})
    data.setdefault("push_initialized", bool(data["push"]))
    return data, True


def save_state(path: str, state: dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".aw_sync_state.", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def open_local_db_readonly(path: str) -> sqlite3.Connection:
    if not os.path.exists(path):
        raise SyncError(f"本地数据库不存在: {path}")
    uri = "file:" + urllib.parse.quote(os.path.abspath(path).replace("\\", "/"), safe="/:") + "?mode=ro"
    try:
        con = sqlite3.connect(uri, uri=True, timeout=5)
        con.row_factory = sqlite3.Row
        con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone()
    except sqlite3.Error as exc:
        raise SyncError(f"无法只读打开本地数据库 {path}: {exc}") from exc
    return con


def bucket_key(con: sqlite3.Connection, bucket_id: str) -> int | None:
    row = con.execute("SELECT key FROM bucketmodel WHERE id = ?", (bucket_id,)).fetchone()
    return int(row["key"]) if row is not None else None


def max_event_id(con: sqlite3.Connection, key: int) -> int:
    row = con.execute("SELECT MAX(id) AS max_id FROM eventmodel WHERE bucket_id = ?", (key,)).fetchone()
    return int(row["max_id"]) if row is not None and row["max_id"] is not None else 0


def row_to_aw_event(row: sqlite3.Row) -> tuple[int, dict[str, Any]]:
    try:
        data = json.loads(row["datastr"])
    except (TypeError, ValueError) as exc:
        raise SyncError(f"本地事件 id={row['id']} 的 datastr 不是合法 JSON") from exc
    if not isinstance(data, dict):
        raise SyncError(f"本地事件 id={row['id']} 的 data 不是对象")
    try:
        event = {
            "timestamp": db_timestamp_to_iso(row["timestamp"]),
            "duration": float(row["duration"]),
            "data": data,
        }
    except (TypeError, ValueError) as exc:
        raise SyncError(f"本地事件 id={row['id']} 字段异常: {exc}") from exc
    return int(row["id"]), event


def fetch_push_rows(
    con: sqlite3.Connection,
    key: int,
    after_id: int,
    limit: int = BATCH_SIZE,
) -> list[tuple[int, dict[str, Any]]]:
    rows = con.execute(
        "SELECT id, timestamp, duration, datastr FROM eventmodel "
        "WHERE bucket_id = ? AND id > ? ORDER BY id ASC LIMIT ?",
        (key, after_id, limit),
    ).fetchall()
    return [row_to_aw_event(row) for row in rows]


def push_local(
    state: dict[str, Any],
    state_path: str,
    local_api: str,
    remote_api: str,
    local_db: str,
    timeout: float,
    dry_run: bool,
) -> tuple[list[str], list[str]]:
    lines: list[str] = []
    errors: list[str] = []
    local_buckets = list_buckets(local_api, timeout)
    remote_buckets = list_buckets(remote_api, timeout)
    con = open_local_db_readonly(local_db)
    try:
        keys = {bid: bucket_key(con, bid) for bid in local_buckets}
        if not state["push_initialized"]:
            for bid in sorted(local_buckets):
                if bid.startswith(ANDROID_PREFIX):
                    continue
                key = keys.get(bid)
                cursor = max_event_id(con, key) if key is not None else 0
                state["push"].setdefault(bid, {})["last_event_id"] = cursor
                lines.append(f"push {bid}: 初始化游标 {cursor}，跳过历史事件")
            state["push_initialized"] = True
            if not dry_run:
                save_state(state_path, state)
            return lines, errors

        for bid in sorted(local_buckets):
            if bid.startswith(ANDROID_PREFIX):
                continue
            key = keys.get(bid)
            if key is None:
                lines.append(f"push {bid}: 本地数据库无此 bucket，跳过")
                continue
            meta = dict(local_buckets[bid])
            meta["id"] = bid
            cursor = int(state["push"].get(bid, {}).get("last_event_id", 0))
            pushed = 0
            try:
                while True:
                    rows = fetch_push_rows(con, key, cursor)
                    if not rows:
                        break
                    last_id = rows[-1][0]
                    if not dry_run:
                        ensure_bucket(remote_api, meta, remote_buckets, timeout)
                        post_events(remote_api, bid, [event for _, event in rows], timeout)
                        state["push"].setdefault(bid, {})["last_event_id"] = last_id
                        save_state(state_path, state)
                    cursor = last_id
                    pushed += len(rows)
                    if len(rows) < BATCH_SIZE:
                        break
            except (SyncError, OSError) as exc:
                errors.append(f"push {bid}: {exc}")
                lines.append(f"push {bid}: 失败，保留游标 {state['push'].get(bid, {}).get('last_event_id', 0)}")
                continue
            prefix = "push(dry-run)" if dry_run else "push"
            lines.append(f"{prefix} {bid}: {pushed} 条")
    finally:
        con.close()
    return lines, errors


def is_phone_bucket(bucket_id: str, meta: dict[str, Any]) -> bool:
    return bucket_id.startswith(ANDROID_PREFIX) or meta.get("client") == ANDROID_CLIENT


def parse_server_event(raw: Any, bucket_id: str) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise SyncError(f"服务器 bucket {bucket_id} 返回了非对象事件")
    try:
        event_id = int(raw["id"])
        timestamp = normalize_iso(raw["timestamp"])
        duration = float(raw["duration"])
    except (KeyError, TypeError, ValueError) as exc:
        raise SyncError(f"服务器 bucket {bucket_id} 事件字段异常: {exc}") from exc
    data = raw.get("data")
    if not isinstance(data, dict):
        raise SyncError(f"服务器 bucket {bucket_id} 事件 id={event_id} 的 data 不是对象")
    return {"id": event_id, "timestamp": timestamp, "duration": duration, "data": data}


def fetch_remote_events(
    remote_api: str,
    bucket_id: str,
    last_ts: str | None,
    timeout: float,
) -> list[dict[str, Any]]:
    url = bucket_url(remote_api, bucket_id) + "/events"
    if last_ts:
        start = parse_aw_ts(last_ts) - PULL_OVERLAP
        start_text = start.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
        url += "?" + urllib.parse.urlencode({"start": start_text})
    status, body = http_request("GET", url, timeout=timeout)
    if status != 200:
        raise SyncError(f"拉取 bucket {bucket_id} 事件失败: HTTP {status}")
    try:
        raw_events = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise SyncError(f"bucket {bucket_id} 事件响应不是合法 JSON") from exc
    if not isinstance(raw_events, list):
        raise SyncError(f"bucket {bucket_id} 事件响应不是数组")
    return [parse_server_event(item, bucket_id) for item in raw_events]


def pull_remote(
    state: dict[str, Any],
    state_path: str,
    local_api: str,
    remote_api: str,
    timeout: float,
    dry_run: bool,
) -> tuple[list[str], list[str]]:
    lines: list[str] = []
    errors: list[str] = []
    remote_buckets = list_buckets(remote_api, timeout)
    local_buckets = list_buckets(local_api, timeout)
    phone_buckets = {
        bid: meta for bid, meta in remote_buckets.items() if is_phone_bucket(bid, meta)
    }
    for bid in sorted(phone_buckets):
        meta = dict(phone_buckets[bid])
        meta["id"] = bid
        entry = dict(state["pull"].get(bid) or {})
        last_server_id = int(entry.get("last_server_id") or 0)
        last_ts = entry.get("last_ts")
        try:
            events = fetch_remote_events(remote_api, bid, last_ts, timeout)
            if events:
                max_seen_ts = max(parse_aw_ts(event["timestamp"]) for event in events)
            else:
                max_seen_ts = parse_aw_ts(last_ts) if last_ts else None
            if last_ts and max_seen_ts is not None and parse_aw_ts(last_ts) > max_seen_ts:
                max_seen_ts = parse_aw_ts(last_ts)
            new_events = sorted(
                (event for event in events if event["id"] > last_server_id),
                key=lambda event: event["id"],
            )
            pulled = len(new_events)
            if dry_run:
                prefix = "pull(dry-run)"
                lines.append(f"{prefix} {bid}: {pulled} 条")
                continue

            if new_events:
                ensure_bucket(local_api, meta, local_buckets, timeout)
                posted_max_id = last_server_id
                for offset in range(0, len(new_events), BATCH_SIZE):
                    chunk = new_events[offset : offset + BATCH_SIZE]
                    payload = [
                        {
                            "timestamp": event["timestamp"],
                            "duration": event["duration"],
                            "data": event["data"],
                        }
                        for event in chunk
                    ]
                    post_events(local_api, bid, payload, timeout)
                    posted_max_id = max(posted_max_id, max(event["id"] for event in chunk))
                    state["pull"][bid] = {
                        "last_server_id": posted_max_id,
                        "last_ts": last_ts,
                    }
                    save_state(state_path, state)

            state["pull"][bid] = {
                "last_server_id": max(
                    last_server_id, max((event["id"] for event in new_events), default=0)
                ),
                "last_ts": (
                    max_seen_ts.astimezone(timezone.utc).isoformat(timespec="microseconds")
                    if max_seen_ts is not None
                    else None
                ),
            }
            save_state(state_path, state)
            lines.append(f"pull {bid}: {pulled} 条")
        except (SyncError, OSError) as exc:
            errors.append(f"pull {bid}: {exc}")
            lines.append(f"pull {bid}: 失败，保留原水位")
    return lines, errors


def run_sync(
    local_api: str,
    remote_api: str,
    local_db: str,
    state_path: str,
    timeout: float = 15.0,
    dry_run: bool = False,
) -> int:
    try:
        state, existed = load_state(state_path)
    except SyncError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    all_lines: list[str] = []
    all_errors: list[str] = []
    for step in ("push", "pull"):
        try:
            if step == "push":
                lines, errors = push_local(
                    state, state_path, local_api, remote_api, local_db, timeout, dry_run
                )
            else:
                lines, errors = pull_remote(
                    state, state_path, local_api, remote_api, timeout, dry_run
                )
            all_lines.extend(lines)
            all_errors.extend(errors)
        except (SyncError, OSError) as exc:
            all_errors.append(f"{step}: {exc}")

    if not existed:
        print("state: 新建" + ("（dry-run 未写盘）" if dry_run else ""))
    for line in all_lines:
        print(line)
    for error in all_errors:
        print(f"错误: {error}", file=sys.stderr)
    if dry_run:
        print("dry-run 完成，未写入任何数据或 state")
    return 1 if all_errors else 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ActivityWatch 电脑端增量镜像：推送电脑事件到服务器，拉取手机事件回本地")
    parser.add_argument("--local-api", default=DEFAULT_LOCAL_API, help=f"本地 AW API，默认 {DEFAULT_LOCAL_API}")
    parser.add_argument(
        "--remote-api-url",
        default=DEFAULT_REMOTE_API,
        help=f"服务器 AW API，默认 {DEFAULT_REMOTE_API}",
    )
    parser.add_argument(
        "--local-db",
        default=None,
        help=f"本地 AW SQLite 路径，默认 {default_local_db()}（可用 AW_LOCAL_DB 覆盖）",
    )
    parser.add_argument(
        "--state",
        default=None,
        help=f"同步状态文件，默认 {default_state_path()}",
    )
    parser.add_argument("--timeout", type=float, default=15.0, help="单次 HTTP 超时秒数，默认 15")
    parser.add_argument("--dry-run", action="store_true", help="只读取并统计，不写入 AW 或 state")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    local_db = args.local_db or default_local_db()
    state_path = args.state or default_state_path()
    return run_sync(
        local_api=args.local_api.rstrip("/"),
        remote_api=args.remote_api_url.rstrip("/"),
        local_db=local_db,
        state_path=state_path,
        timeout=args.timeout,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    raise SystemExit(main())
