# phone-usage-relay

安卓手机屏幕使用会话事件的中转服务与电脑端 ActivityWatch 增量镜像工具。全部代码只使用 Python 标准库，没有第三方依赖。

## 架构

```
安卓手机
   |
   | HTTPS POST /usage/events
   v
nginx papi.tokisaki.top
   |
   | 反向代理到 127.0.0.1:8765/usage/events
   v
relay.py  --->  SQLite relay.db  保存批次、幂等状态、原始 events
   |
   | 按批次写入 ActivityWatch HTTP API
   v
服务器 aw-server  http://127.0.0.1:5600
   ^
   | 推送电脑事件 / 拉取手机事件
   |
电脑 aw_sync.py  ---  只读本地 SQLite  ---  本地 aw-server http://127.0.0.1:5600
```

- `relay.py` 接收手机上报的会话批次，先把整批事件写入 SQLite，再转换为 ActivityWatch 事件导入服务器 aw-server。导入成功后标记 `aw_imported=1`；失败时保留未导入状态，手机用同一个 `batchId` 重试即可继续导入。
- `tools/aw_sync.py` 在电脑端运行，负责两个方向的增量镜像：把本地电脑事件推送到服务器 aw-server，再把服务器上的手机桶事件拉回本地 aw-server。推送使用本地 SQLite 的自增事件 id 游标，拉取使用服务器事件 id 与时间水位去重。
- 手机桶命名规则为 `aw-watcher-android_<device>`，类型为 `currentwindow`，client 为 `aw-watcher-android`，hostname 为手机 `device`。

## 目录结构

```
phone-usage-relay/
├── relay.py
├── tools/
│   └── aw_sync.py
├── tests/
│   ├── mock_aw.py
│   ├── test_relay.py
│   └── test_aw_sync.py
├── deploy/
│   ├── phone-usage-relay.service
│   └── nginx-usage-events.conf
├── .env.example
├── .gitignore
└── README.md
```

## 接口协议

### 鉴权

`POST /usage/events` 必须携带请求头：

```
Authorization: Bearer <TOKEN>
```

TOKEN 来自服务端环境变量 `PHONE_USAGE_TOKEN`，使用 `hmac.compare_digest` 做常量时间比较。缺失、格式错误或不匹配返回 `401`。`PHONE_USAGE_TOKEN` 为空时 `relay.py` 拒绝启动。

### POST /usage/events

手机 App 对大于等于 512 字节的 JSON 请求体会做 gzip 压缩，并带请求头 `Content-Encoding: gzip`；小请求保持明文。服务端同时兼容明文与 gzip。

- 请求头 `Content-Encoding` 大小写不敏感，值两侧空白会被忽略；为空时按明文处理。
- 原始请求体大小上限为 1 MB，压缩后的请求体也受同一上限约束，超限返回 `413` 与 `{"ok": false, "error": "payload_too_large"}`。
- `Content-Encoding: gzip` 时使用 `zlib.decompressobj(wbits=31)` 按 1 MB 输出上限流式解压，解压后超过 1 MB 返回 `413` 与 `{"ok": false, "error": "decompressed_payload_too_large"}`。
- gzip 数据损坏、不完整或为空返回 `400` 与 `{"ok": false, "error": "invalid_gzip"}`。
- 其他未支持的 `Content-Encoding` 值返回 `415` 与 `{"ok": false, "error": "unsupported_content_encoding"}`。
- 鉴权发生在读取与解压请求体之前，无 Token 或 Token 错误一律返回 `401`，不会为未授权请求消耗解压 CPU。

请求体解压后为 JSON，最大 1 MB：

```json
{
  "batchId": "2f0c6f18-7d6f-4f53-9d0b-1e9c9a1b6f11",
  "device": "ELS-AN10",
  "events": [
    {
      "pkg": "com.tencent.mm",
      "app": "微信",
      "startMs": 1797354720000,
      "endMs": 1797354780000
    }
  ]
}
```

字段校验规则：

- `batchId` 必须是非空字符串，长度不超过 200。
- `device` 必须匹配 `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`。
- `events` 必须是数组。数组为空时直接返回 `200`，不写数据库，也不调用 ActivityWatch。
- 每个事件必须是对象，`pkg` 为非空字符串，`app` 为字符串，`startMs` 与 `endMs` 为整数且不能是布尔值，`startMs >= 0`，`endMs > startMs`，时间必须可转换为合法的 UTC 时间。
- 事件对象里的额外字段会被忽略转换，但随整批 `events` 原样保存在 SQLite 的 `payload` 字段中。

JSON 解析失败或字段非法返回 `400`，响应体为 `{"ok": false, "error": "...", "detail": "..."}`。完整状态码包括：`400` 非法 JSON、字段非法或非法 gzip，`401` 鉴权失败，`404` 路径不存在，`405` 方法不支持，`411` 缺少 Content-Length，`413` 压缩体或解压体超限，`415` 不支持的 Content-Encoding，`500` 内部错误，`502` ActivityWatch 导入失败。

成功响应：

```json
{"ok": true, "duplicate": false, "imported": 2}
```

同一个 `batchId` 已导入成功时返回：

```json
{"ok": true, "duplicate": true, "imported": 0}
```

同一批次已存在但上次导入 ActivityWatch 失败时，本次请求会重新尝试导入，不会重复插入 SQLite 记录。

ActivityWatch 不可达或返回非 2xx 时返回 `502`：

```json
{"ok": false, "error": "activitywatch_unavailable"}
```

批次保留 `aw_imported=0`，手机用同一 `batchId` 重试即可。

### 事件转换与 ActivityWatch 写入

环境变量 `AW_API_URL` 指定 aw-server 地址，默认 `http://127.0.0.1:5600`。

- 桶 id 为 `aw-watcher-android_<device>`。
- 先 `POST /api/0/buckets/{bucket_id}` 创建桶，请求体为 `{"client": "aw-watcher-android", "type": "currentwindow", "hostname": "<device>"}`。
- 本地 aw-server v0.14.1 实测行为：新建桶返回 `200 {}`，已存在返回 `304` 空响应体，`POST /events` 成功返回 `200 []`。实现兼容 2xx、304、409，以及其它 3xx/4xx 后通过 `GET` 确认桶已存在的情况。
- 每个手机事件转换为：

```json
{
  "timestamp": "2026-12-15T17:12:00.000000+00:00",
  "duration": 60.0,
  "data": {"app": "com.tencent.mm", "title": "微信"}
}
```

- `timestamp` 是 `startMs` 对应的 UTC ISO 8601 字符串，带微秒与 `+00:00`。
- `duration` 为 `(endMs - startMs) / 1000` 秒。持续不足 1 秒的事件保留为 `0.0` 秒。实测 aw-server v0.14.1 接受 0 秒事件。
- 整批事件通过一次 `POST /api/0/buckets/{bucket_id}/events` 写入，成功后将 `aw_imported` 置为 1 并记录 `aw_imported_at`。

### GET /health

返回 `200` 与 `{"ok": true}`。

其他路径返回 `404`，不支持的方法返回 `405`。所有响应均带 `Content-Type: application/json; charset=utf-8`。日志输出到 stderr，只记录批次 id、设备、事件数量与错误摘要，不打印 Token，也不打印事件明细。

### relay.py 环境变量与启动

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PHONE_USAGE_TOKEN` | 无，必填 | Bearer Token |
| `PHONE_USAGE_DB` | `./relay.db` | SQLite 数据库路径 |
| `AW_API_URL` | `http://127.0.0.1:5600` | ActivityWatch API 地址 |

SQLite 表结构：

```sql
CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    device TEXT,
    received_at TEXT,
    payload TEXT,
    aw_imported INTEGER NOT NULL DEFAULT 0,
    aw_imported_at TEXT
)
```

命令行参数：

```bash
python3 relay.py --host 127.0.0.1 --port 8765
```

默认监听 `127.0.0.1:8765`。HTTP 服务使用 `ThreadingHTTPServer`，每个请求新建 SQLite 连接，导入阶段用进程内锁串行化，避免同一批次并发重复导入。

## 服务器部署

### 1. 准备代码与 Python

需要 Python 3.10 及以上，推荐 Python 3.11。仓库放到 `/home/ubuntu/phone-usage-relay`，无需创建虚拟环境，系统 `python3` 直接运行：

```bash
cd /home/ubuntu
git clone https://github.com/Tokisaki-Galaxy/phone-usage-relay.git
cd /home/ubuntu/phone-usage-relay
python3 --version
```

### 2. 配置环境变量文件

生成随机 Token：

```bash
python3 -c "import secrets; print(secrets.token_urlsafe(32))"
```

创建 `/etc/phone-usage-relay.env`，注意不要提交到仓库：

```bash
sudo tee /etc/phone-usage-relay.env > /dev/null <<'EOF'
PHONE_USAGE_TOKEN=替换为上面生成的随机值
PHONE_USAGE_DB=/home/ubuntu/phone-usage-relay/relay.db
AW_API_URL=http://127.0.0.1:5600
EOF
sudo chmod 600 /etc/phone-usage-relay.env
```

`.env.example` 仅作字段清单参考。`relay.py` 读取进程环境变量，不会自动加载 `.env` 文件。

手动试运行：

```bash
cd /home/ubuntu/phone-usage-relay
set -a
. /etc/phone-usage-relay.env
set +a
python3 relay.py
```

本地自测：

```bash
curl -sS http://127.0.0.1:8765/health

curl -sS -X POST http://127.0.0.1:8765/usage/events \
  -H "Authorization: Bearer $PHONE_USAGE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"batchId":"manual-test-1","device":"ELS-AN10","events":[{"pkg":"com.tencent.mm","app":"微信","startMs":1797354720000,"endMs":1797354780000}]}'
```

### 3. systemd

仓库中的 `deploy/phone-usage-relay.service` 已指向 `/home/ubuntu/phone-usage-relay`，运行用户为 `ubuntu`：

```bash
sudo cp deploy/phone-usage-relay.service /etc/systemd/system/phone-usage-relay.service
sudo systemctl daemon-reload
sudo systemctl enable --now phone-usage-relay
sudo systemctl status phone-usage-relay
sudo journalctl -u phone-usage-relay -f
```

服务以 `Restart=always` 与 `RestartSec=3` 配置自动重启，日志写入 systemd journal，也就是进程 stderr。

### 4. nginx

把 `deploy/nginx-usage-events.conf` 的 `location = /usage/events` 块加入现有 `papi.tokisaki.top` 的 `server` 块：

```nginx
server {
    server_name papi.tokisaki.top;

    # 现有配置

    include /etc/nginx/snippets/nginx-usage-events.conf;
}
```

也可以直接把文件内容粘贴进 `server` 块。该 location 只匹配 `POST`，其他方法返回 403，`client_max_body_size` 为 1m，反向代理到 `http://127.0.0.1:8765/usage/events`，并转发 Host、X-Real-IP、X-Forwarded-For、X-Forwarded-Proto。客户端 `Authorization` 请求头默认会转发给上游。

部署文件不引用 `limit_req`，因为很多现有 nginx 配置没有定义对应 zone。需要限流时，先在 nginx `http` 块定义 zone：

```nginx
limit_req_zone $binary_remote_addr zone=phone_usage_events:10m rate=10r/m;
```

再在 location 内取消注释：

```nginx
limit_req zone=phone_usage_events burst=5 nodelay;
limit_req_status 429;
```

检查并重载：

```bash
sudo nginx -t
sudo systemctl reload nginx
```

## 电脑端同步工具 tools/aw_sync.py

只使用 Python 标准库，兼容 Windows 与 Linux。它只读取本地 SQLite，不直接写本地数据库，本地数据写入通过本地 aw-server HTTP API 完成。因此运行时本地 aw-server 需要保持运行。

### 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--local-api` | `http://127.0.0.1:5600` | 本地 ActivityWatch API |
| `--remote-api-url` | `http://100.101.92.99:5600` | 服务器 ActivityWatch API |
| `--local-db` | 见下方 | 本地 aw-server SQLite 文件 |
| `--state` | 见下方 | 同步状态 JSON 文件 |
| `--timeout` | `15` | 单次 HTTP 请求超时秒数 |
| `--dry-run` | 关闭 | 只读取并统计，不写入 AW 或 state |

`--local-db` 默认值：

- Windows：`%LOCALAPPDATA%\activitywatch\activitywatch\aw-server\peewee-sqlite.v2.db`
- Linux：`$XDG_DATA_HOME/activitywatch/aw-server/peewee-sqlite.v2.db`，未设置 `XDG_DATA_HOME` 时为 `~/.local/share/activitywatch/aw-server/peewee-sqlite.v2.db`
- 环境变量 `AW_LOCAL_DB` 可以覆盖默认值，命令行 `--local-db` 优先级最高。

`--state` 默认值：

- Windows：`%LOCALAPPDATA%\phone-usage-relay\aw_sync_state.json`
- Linux：`$XDG_STATE_HOME/phone-usage-relay/aw_sync_state.json`，未设置 `XDG_STATE_HOME` 时为 `~/.local/state/phone-usage-relay/aw_sync_state.json`

运行示例：

```bash
# 预览本次会推送与拉取多少条，不写入任何数据
python3 tools/aw_sync.py --dry-run

# 正式同步
python3 tools/aw_sync.py

# 指定服务器地址与状态文件
python3 tools/aw_sync.py --remote-api-url http://100.101.92.99:5600 --state /home/ubuntu/.local/state/aw_sync_state.json
```

Windows PowerShell 示例：

```powershell
python Z:\Code\GitHub\phone-usage-relay\tools\aw_sync.py --dry-run
python Z:\Code\GitHub\phone-usage-relay\tools\aw_sync.py
```

### 推送本地电脑事件到服务器 AW

1. 通过 `GET <local-api>/api/0/buckets/` 获取本地桶元数据。
2. 排除 id 以 `aw-watcher-android_` 开头的桶，防止把拉回来的手机事件再次推回服务器。
3. 以只读 URI `file:...?mode=ro` 打开本地 SQLite，`bucketmodel.key` 对应 `eventmodel.bucket_id`，自增游标是 `eventmodel.id`。
4. SQLite 中的 `timestamp` 以文本保存，格式类似 `2026-12-17 10:40:44.071000+00:00`，推送前转换为带微秒的 UTC ISO 8601。`duration` 转为浮点数，`datastr` 解析为 JSON 对象作为 `data`。
5. 第一次运行且 state 文件不存在时，初始化每个本地桶的游标为当前最大 `eventmodel.id`，不重推历史事件。初始游标写入 state 的 `push_initialized=true`。后续新出现的本地桶从 0 开始推送。
6. 每个桶每批最多读取 500 条，先确认服务器存在同名同类型桶，类型不一致则报错跳过该桶，不推进游标。服务器缺少该桶时通过 `POST /api/0/buckets/{id}` 创建，并兼容 304 已存在响应。
7. 每批 `POST /api/0/buckets/{id}/events` 成功后才推进该桶游标并原子写 state。失败时保留该桶旧游标，记录错误，进程退出码为 1。

### 拉取服务器手机事件到本地 AW

1. 通过 `GET <remote-api-url>/api/0/buckets/` 列出服务器桶，筛选 id 以 `aw-watcher-android_` 开头或 `client` 为 `aw-watcher-android` 的桶。
2. 首次拉取某桶且 state 中没有记录时，不带 `start` 参数拉取该桶全部事件。
3. 后续运行按时间水位回看：`GET /api/0/buckets/{id}/events?start=<last_ts 减 24 小时>`。不使用 `limit` 参数，避免新旧排序歧义。
4. 解析响应事件的 `id`，只保留 `id > last_server_id` 的新事件，按服务器事件 id 升序排序后每 500 条一批写入本地。服务器事件 id 全局递增，按 id 升序分批可以保证游标安全推进。
5. 本地缺少同名桶时先 `POST <local-api>/api/0/buckets/{id}` 创建，类型不一致则报错并保留水位。
6. 每批写入本地成功后才更新 `last_server_id` 并写 state。一个桶全部批次写完后，再把 `last_ts` 推进到本次拉取到的最大时间戳。失败时保留旧水位，退出码为 1，下次重试。

state 文件示例：

```json
{
  "version": 1,
  "push_initialized": true,
  "push": {
    "aw-watcher-window_RHINE-MOE": {"last_event_id": 814784}
  },
  "pull": {
    "aw-watcher-android_ELS-AN10": {
      "last_server_id": 1024,
      "last_ts": "2026-12-17T09:20:00.000000+00:00"
    }
  }
}
```

state 写入方式为同目录临时文件加 `os.replace`，进程中途失败不会留下半截 JSON。已有 state 文件损坏时工具直接报错退出，不会覆盖旧文件。

### 定时运行示例

Linux 使用 cron 每 5 分钟运行一次：

```cron
*/5 * * * * /usr/bin/python3 /home/ubuntu/phone-usage-relay/tools/aw_sync.py >> /home/ubuntu/.local/state/aw_sync.log 2>&1
```

Windows 可用任务计划程序每 5 分钟执行一次程序 `python.exe`，参数为 `C:\tools\phone-usage-relay\tools\aw_sync.py`。命令行创建示例：

```powershell
schtasks /Create /SC MINUTE /MO 5 /TN "ActivityWatch Phone Sync" /TR "\"C:\Path\To\python.exe\" \"C:\tools\phone-usage-relay\tools\aw_sync.py\""
```

输出为每个桶一行的简洁摘要，失败信息写入 stderr 且退出码非零，可由任务计划程序或日志查看。

## 测试

测试使用 `unittest`，内置假 ActivityWatch HTTP 服务，不会写入真实本地或服务器 ActivityWatch。

```bash
python -m unittest discover -s tests -v
```

覆盖内容：

- `relay.py`：`GET /health`，401 鉴权，400 各类非法字段，空事件，首次导入，时间与时长转换，短会话 0 秒处理，重复 `batchId` 幂等，ActivityWatch 返回 500 后重试成功且不重复写入，建桶 304 兼容，1 MB 请求体限制，路由与方法限制，gzip 正常导入，请求头大小写与空白兼容，gzip 与明文混合导入，无 Token 带 gzip 仍 401，非法 gzip 返回 400，不支持的 Content-Encoding 返回 415，压缩体超限与解压体超限返回 413，解压边界与多成员 gzip 限制。
- `tools/aw_sync.py`：时间格式转换，state 读写与损坏保护，手机桶识别，首次运行初始化推送游标且不重推历史，本地手机桶不推送，拉取服务器手机桶全部事件，重复运行不重复插入，增量推送与增量拉取，推送失败保留游标，拉取失败保留水位，dry-run 不写数据与 state，桶类型冲突不推进游标。

本次实现运行结果为 27 个测试全部通过：

```
Ran 27 tests

OK
```

## 已知限制与协议说明

- 网络超时重试可能产生重复事件。ActivityWatch HTTP API 没有幂等键，若 aw-server 已写入事件但响应超时或断线，`relay.py` 会保留 `aw_imported=0`，下次同 `batchId` 重试会再次写入同一批事件。`aw_sync.py` 在推送响应丢失或本地写入成功但进程在保存 state 前被强制结束时，也会重复写入少量事件，需要在 ActivityWatch 侧手动清理。
- 只增不传播删除或修改。两端只追加新事件，任何一端删除、合并或修改事件都不会同步到另一端。
- 拉取水位依赖服务器事件 id 单调递增。如果服务器 aw-server 数据库重建导致事件 id 重置，需要删除 state 文件中的对应 pull 记录或整个 state 文件后重新同步。
- 拉取使用 24 小时时间回看窗口并配合服务器事件 id 去重。手机端迟到超过 24 小时才上传、且事件时间早于当前水位减 24 小时的历史事件会被漏拉；可以删除 state 中对应桶的 pull 记录重新全量拉取。
- 拉取不使用 `limit` 参数。手机桶事件量很大时，单次 GET 响应会比较大，但去重与分批写入仍然正确。
- `relay.py` 面向单进程部署。SQLite 主键保证已提交批次的幂等，进程内锁只覆盖同一进程的多线程；多实例共享同一数据库时需要额外部署层互斥。
- 手机端对大于等于 512 字节的 JSON 使用 gzip 可以明显减少移动网络流量，服务端同时保留明文兼容，解压输出严格限制在 1 MB 以内。
- SQLite `payload` 保存原始 `events` 数组，包含应用包名等使用记录。数据库文件应设置合适权限，且不要提交到版本库。
- 协议上的具体化处理：`device` 限制为安全字符集；`app` 字段必须存在且为字符串；空 `events` 不落库；持续不足 1 秒的事件保留为 0 秒；创建桶时兼容 304、409，以及其他 3xx/4xx 后用 GET 确认桶已存在的响应；手机桶按 id 前缀或 client 为 `aw-watcher-android` 识别。
- `relay.py` 与 `tools/aw_sync.py` 的 HTTP 客户端绕过环境变量代理，直接访问本地与内网 ActivityWatch 地址。
