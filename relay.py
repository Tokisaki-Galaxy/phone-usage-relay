#!/usr/bin/env python3
"""手机使用事件中转服务：校验上报批次并幂等导入 ActivityWatch。"""

from __future__ import annotations

import argparse
import hmac
import json
import logging
import os
import re
import sqlite3
import sys
import threading
import urllib.error
import urllib.parse
import urllib.request
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

MAX_BODY_BYTES = 1024 * 1024
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
AW_CLIENT = "aw-watcher-android"
AW_BUCKET_TYPE = "currentwindow"
DEVICE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
REQUEST_TIMEOUT = 10

logger = logging.getLogger("phone-usage-relay")

# 每个请求新建连接，导入阶段用进程内锁串行化，避免同一批次并发重复导入。
IMPORT_LOCK = threading.Lock()

# 直连 AW，绕过环境中的 HTTP(S)_PROXY，避免本机回环或内网地址被代理接管。
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    device TEXT,
    received_at TEXT,
    payload TEXT,
    aw_imported INTEGER NOT NULL DEFAULT 0,
    aw_imported_at TEXT
)
"""


class ValidationError(ValueError):
    """请求字段不合法。"""


class InvalidGzipError(ValueError):
    """请求体 gzip 数据损坏或不完整。"""


class DecompressedTooLargeError(ValueError):
    """gzip 解压后的请求体超过大小上限。"""


class UnsupportedEncodingError(ValueError):
    """不支持的 Content-Encoding。"""


class AWError(RuntimeError):
    """ActivityWatch 不可达或返回非成功状态。"""


@dataclass(frozen=True)
class RelayConfig:
    token: str
    db_path: str
    aw_api_url: str

    @classmethod
    def from_env(cls) -> "RelayConfig":
        token = os.environ.get("PHONE_USAGE_TOKEN", "")
        db_path = os.environ.get("PHONE_USAGE_DB") or "./relay.db"
        aw_api_url = (os.environ.get("AW_API_URL") or "http://127.0.0.1:5600").rstrip("/")
        return cls(token=token, db_path=db_path, aw_api_url=aw_api_url)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ms_to_iso(ms: int) -> str:
    seconds, millis = divmod(ms, 1000)
    dt = datetime.fromtimestamp(seconds, tz=timezone.utc).replace(microsecond=millis * 1000)
    return dt.isoformat(timespec="microseconds")


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def validate_events(events: Any) -> list[dict[str, Any]]:
    if not isinstance(events, list):
        raise ValidationError("events 必须是数组")
    for index, event in enumerate(events):
        if not isinstance(event, dict):
            raise ValidationError(f"events[{index}] 必须是对象")
        pkg = event.get("pkg")
        if not isinstance(pkg, str) or not pkg.strip():
            raise ValidationError(f"events[{index}].pkg 必须是非空字符串")
        app = event.get("app")
        if not isinstance(app, str):
            raise ValidationError(f"events[{index}].app 必须是字符串")
        start_ms = event.get("startMs")
        end_ms = event.get("endMs")
        if not _is_int(start_ms) or not _is_int(end_ms):
            raise ValidationError(f"events[{index}].startMs/endMs 必须是整数")
        if start_ms < 0:
            raise ValidationError(f"events[{index}].startMs 不能为负数")
        if end_ms <= start_ms:
            raise ValidationError(f"events[{index}].endMs 必须大于 startMs")
        try:
            ms_to_iso(start_ms)
            ms_to_iso(end_ms)
        except (OverflowError, OSError, ValueError) as exc:
            raise ValidationError(f"events[{index}] 时间超出可表示范围") from exc
    # 保留上报原文整批入库，转换时只读取需要的四个字段。
    return events


def validate_batch(data: Any) -> tuple[str, str, list[dict[str, Any]]]:
    if not isinstance(data, dict):
        raise ValidationError("请求体必须是 JSON 对象")
    batch_id = data.get("batchId")
    if not isinstance(batch_id, str) or not batch_id.strip() or len(batch_id) > 200:
        raise ValidationError("batchId 必须是长度不超过 200 的非空字符串")
    device = data.get("device")
    if not isinstance(device, str) or not DEVICE_RE.fullmatch(device):
        raise ValidationError("device 必须是 1-64 位字母、数字、点、下划线或连字符")
    if "events" not in data:
        raise ValidationError("缺少 events 字段")
    events = validate_events(data["events"])
    return batch_id, device, events


def decompress_gzip_limited(data: bytes, limit: int = MAX_BODY_BYTES) -> bytes:
    """分块限制解压 gzip 请求体，输出超过 limit 时立即拒绝。"""
    chunks: list[bytes] = []
    total = 0
    remaining = data
    while remaining:
        decompressor = zlib.decompressobj(wbits=31)
        try:
            chunk = decompressor.decompress(remaining, limit - total + 1)
        except zlib.error as exc:
            raise InvalidGzipError("gzip 数据非法") from exc
        total += len(chunk)
        if total > limit or decompressor.unconsumed_tail:
            raise DecompressedTooLargeError("解压后请求体超过大小限制")
        if not decompressor.eof:
            raise InvalidGzipError("gzip 数据不完整")
        chunks.append(chunk)
        remaining = decompressor.unused_data
    if not chunks:
        raise InvalidGzipError("gzip 数据为空")
    return b"".join(chunks)


def decode_request_body(raw: bytes, content_encoding: str) -> bytes:
    encoding = (content_encoding or "").strip().lower()
    if not encoding:
        return raw
    if encoding != "gzip":
        raise UnsupportedEncodingError("不支持的 Content-Encoding")
    return decompress_gzip_limited(raw, MAX_BODY_BYTES)


def convert_events(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """把手机事件转换为 AW 事件；不足 1 秒的会话保留为 0 秒。"""
    converted: list[dict[str, Any]] = []
    for event in events:
        duration_ms = event["endMs"] - event["startMs"]
        duration = 0.0 if duration_ms < 1000 else duration_ms / 1000.0
        converted.append(
            {
                "timestamp": ms_to_iso(event["startMs"]),
                "duration": duration,
                "data": {"app": event["pkg"], "title": event["app"]},
            }
        )
    return converted


def db_connect(db_path: str) -> sqlite3.Connection:
    con = sqlite3.connect(db_path, timeout=15)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout = 15000")
    return con


def init_db(db_path: str) -> None:
    parent = os.path.dirname(os.path.abspath(db_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    con = sqlite3.connect(db_path, timeout=15)
    try:
        con.execute("PRAGMA journal_mode = WAL")
        con.execute(SCHEMA)
        con.commit()
    finally:
        con.close()


def aw_request(
    method: str,
    url: str,
    payload: Any = None,
    timeout: float = REQUEST_TIMEOUT,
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
            return response.status, response.read(MAX_BODY_BYTES)
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read(1024)
        except OSError:
            body = b""
        finally:
            exc.close()
        return exc.code, body
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise AWError(f"{type(exc).__name__}: {exc}") from exc


def aw_bucket_url(config: RelayConfig, bucket_id: str) -> str:
    return f"{config.aw_api_url}/api/0/buckets/{urllib.parse.quote(bucket_id, safe='')}"


def ensure_bucket(config: RelayConfig, device: str) -> str:
    bucket_id = f"{AW_CLIENT}_{device}"
    url = aw_bucket_url(config, bucket_id)
    body = {"client": AW_CLIENT, "type": AW_BUCKET_TYPE, "hostname": device}
    status, _ = aw_request("POST", url, body)
    if 200 <= status < 300 or status in (304, 409):
        return bucket_id
    # 个别 AW 版本或代理在建桶冲突时返回其它 3xx/4xx，桶已存在即可继续。
    if 300 <= status < 500:
        get_status, _ = aw_request("GET", url)
        if get_status == 200:
            return bucket_id
    raise AWError(f"创建 bucket 失败: HTTP {status}")


def post_events(config: RelayConfig, bucket_id: str, aw_events: list[dict[str, Any]]) -> None:
    url = aw_bucket_url(config, bucket_id) + "/events"
    status, _ = aw_request("POST", url, aw_events, timeout=15)
    if status not in (200, 201):
        raise AWError(f"写入事件失败: HTTP {status}")


def import_batch(
    config: RelayConfig,
    batch_id: str,
    device: str,
    events: list[dict[str, Any]],
) -> tuple[int, dict[str, Any]]:
    with IMPORT_LOCK:
        con = db_connect(config.db_path)
        try:
            row = con.execute(
                "SELECT device, payload, aw_imported FROM batches WHERE batch_id = ?",
                (batch_id,),
            ).fetchone()
            if row is not None and int(row["aw_imported"]):
                return 200, {"ok": True, "duplicate": True, "imported": 0}
            if not events:
                return 200, {"ok": True, "duplicate": False, "imported": 0}
            if row is None:
                payload = json.dumps(events, ensure_ascii=False, separators=(",", ":"))
                con.execute(
                    "INSERT OR IGNORE INTO batches (batch_id, device, received_at, payload, aw_imported) "
                    "VALUES (?, ?, ?, ?, 0)",
                    (batch_id, device, _utc_now(), payload),
                )
                con.commit()
                row = con.execute(
                    "SELECT device, payload, aw_imported FROM batches WHERE batch_id = ?",
                    (batch_id,),
                ).fetchone()
                if row is None:
                    raise sqlite3.DatabaseError("批次写入后无法读取")
            if int(row["aw_imported"]):
                return 200, {"ok": True, "duplicate": True, "imported": 0}

            stored_device = row["device"]
            try:
                stored_events = json.loads(row["payload"])
            except (TypeError, ValueError) as exc:
                raise sqlite3.DatabaseError("批次 payload 不是合法 JSON") from exc

            aw_events = convert_events(stored_events)
            try:
                bucket_id = ensure_bucket(config, stored_device)
                post_events(config, bucket_id, aw_events)
            except AWError as exc:
                logger.error(
                    "批次 %s 导入 ActivityWatch 失败 device=%s events=%d: %s",
                    batch_id,
                    stored_device,
                    len(aw_events),
                    exc,
                )
                return 502, {"ok": False, "error": "activitywatch_unavailable"}

            con.execute(
                "UPDATE batches SET aw_imported = 1, aw_imported_at = ? WHERE batch_id = ?",
                (_utc_now(), batch_id),
            )
            con.commit()
            logger.info(
                "批次 %s 已导入 device=%s bucket=%s events=%d",
                batch_id,
                stored_device,
                bucket_id,
                len(aw_events),
            )
            return 200, {"ok": True, "duplicate": False, "imported": len(aw_events)}
        finally:
            con.close()


class RelayHandler(BaseHTTPRequestHandler):
    server_version = "PhoneUsageRelay/1.0"
    protocol_version = "HTTP/1.1"

    @property
    def config(self) -> RelayConfig:
        return self.server.config  # type: ignore[attr-defined]

    def log_message(self, fmt: str, *args: Any) -> None:
        logger.info("%s %s", self.address_string(), fmt % args)

    def send_json(self, status: int, body: dict[str, Any]) -> None:
        raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        try:
            self.wfile.write(raw)
        except (BrokenPipeError, ConnectionError):
            pass

    def send_error(self, code: int, message: str | None = None, explain: str | None = None) -> None:
        self.send_json(code, {"ok": False, "error": message or "http_error"})

    def do_GET(self) -> None:
        path = urllib.parse.urlsplit(self.path).path
        if path == "/health":
            self.send_json(200, {"ok": True})
            return
        if path == "/usage/events":
            self.send_json(405, {"ok": False, "error": "method_not_allowed"})
            return
        self.send_json(404, {"ok": False, "error": "not_found"})

    def _authorized(self) -> bool:
        header = self.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            return False
        provided = header[len("Bearer ") :]
        expected = self.config.token
        if not expected:
            return False
        return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))

    def _read_body(self) -> bytes | None:
        length_header = self.headers.get("Content-Length")
        if length_header is None:
            self.close_connection = True
            self.send_json(411, {"ok": False, "error": "length_required"})
            return None
        try:
            length = int(length_header)
        except ValueError:
            self.close_connection = True
            self.send_json(400, {"ok": False, "error": "invalid_content_length"})
            return None
        if length < 0:
            self.close_connection = True
            self.send_json(400, {"ok": False, "error": "invalid_content_length"})
            return None
        if length > MAX_BODY_BYTES:
            # 小超限请求顺手读掉剩余请求体，避免客户端还在发送时连接被复位。
            if length <= MAX_BODY_BYTES + 65536:
                try:
                    self.rfile.read(length)
                except OSError:
                    pass
            self.close_connection = True
            self.send_json(413, {"ok": False, "error": "payload_too_large"})
            return None
        raw = self.rfile.read(length) if length else b""
        if len(raw) != length:
            self.close_connection = True
            self.send_json(400, {"ok": False, "error": "incomplete_body"})
            return None
        return raw

    def do_POST(self) -> None:
        path = urllib.parse.urlsplit(self.path).path
        if path != "/usage/events":
            if path == "/health":
                self.send_json(405, {"ok": False, "error": "method_not_allowed"})
            else:
                self.send_json(404, {"ok": False, "error": "not_found"})
            self.close_connection = True
            return
        try:
            if not self._authorized():
                self.close_connection = True
                self.send_json(401, {"ok": False, "error": "unauthorized"})
                return
            raw = self._read_body()
            if raw is None:
                return
            try:
                raw = decode_request_body(raw, self.headers.get("Content-Encoding", ""))
            except UnsupportedEncodingError:
                self.send_json(415, {"ok": False, "error": "unsupported_content_encoding"})
                return
            except DecompressedTooLargeError:
                self.send_json(413, {"ok": False, "error": "decompressed_payload_too_large"})
                return
            except InvalidGzipError:
                self.send_json(400, {"ok": False, "error": "invalid_gzip"})
                return
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                self.send_json(400, {"ok": False, "error": "invalid_json"})
                return
            try:
                batch_id, device, events = validate_batch(data)
            except ValidationError as exc:
                self.send_json(400, {"ok": False, "error": "invalid_request", "detail": str(exc)})
                return
            logger.info("收到批次 batch=%s device=%s events=%d", batch_id, device, len(events))
            status, response = import_batch(self.config, batch_id, device, events)
            self.send_json(status, response)
        except Exception:  # noqa: BLE001 - 保证任何内部错误都返回 JSON 而不是断开连接
            logger.exception("处理请求时发生内部错误")
            self.close_connection = True
            self.send_json(500, {"ok": False, "error": "internal_error"})

    def _method_not_allowed(self) -> None:
        self.close_connection = True
        self.send_json(405, {"ok": False, "error": "method_not_allowed"})

    do_PUT = _method_not_allowed
    do_PATCH = _method_not_allowed
    do_DELETE = _method_not_allowed
    do_OPTIONS = _method_not_allowed


class RelayServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], config: RelayConfig):
        self.config = config
        super().__init__(address, RelayHandler)


def make_server(host: str, port: int, config: RelayConfig) -> RelayServer:
    init_db(config.db_path)
    return RelayServer((host, port), config)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="手机屏幕使用事件中转服务")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"监听地址，默认 {DEFAULT_HOST}")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"监听端口，默认 {DEFAULT_PORT}")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = RelayConfig.from_env()
    if not config.token:
        logger.error("环境变量 PHONE_USAGE_TOKEN 未设置，拒绝启动")
        return 2
    try:
        server = make_server(args.host, args.port, config)
    except OSError as exc:
        logger.error("无法监听 %s:%s: %s", args.host, args.port, exc)
        return 1
    logger.info("监听 http://%s:%d，数据库 %s，AW %s", args.host, args.port, config.db_path, config.aw_api_url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("收到中断，正在退出")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
