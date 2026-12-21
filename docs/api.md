# scrutator 接口 v1

管理接口经 Unix 套接字（默认 `/run/scrutator/scrutatord.sock`），请求和应答都是 JSON。下载另可经 TCP（配置 `download_listen`），那一侧只有 `GET /dl/{token}`。

- 请求头 `X-Scrutator-Actor: <调用方给的身份>`：只用于审计。scrutator 不做权限判断，由调用方（管理平台、灾备系统）判断后再调用。
- 错误：HTTP 状态码加 `{"error": {"code": "...", "message": "..."}}`。`code` 取值：`bad_request`、`not_found`、`busy`（会话被后台任务占用）、`broken`（会话的工作进程不可用，要 seek 或关闭重开）、`limit`（本机会话数已满）、`not_implemented`、`unsupported`（如文件系统类型不能浏览）、`cancelled`、`worker`、`source`（cdplog 或 nbdkit 出错）、`internal`。

## 客户机字节串

文件名、路径、文件系统设备名来自客户机，可能不是 UTF-8。约定：是合法 UTF-8 时就是普通 JSON 字符串；否则写成 `{"b64": "<base64>"}`。请求里两种写法都接受。调用方显示时要转义，绝不能把它们当作宿主机路径使用。

## 时间点

`"latest"`、`{"seq": <序号>}`、`{"time_ns": <纳秒>}`、`{"sync": <同步点编号>}`。

- `time_ns`：不晚于这个时间的最后一次写之后；落在精简段中间时由引擎取到可用的点。返回值里给出实际的序号和时间，调用方照实显示。
- `seq` 只在一条链内有意义：会话里有多块 CDP 盘时，要么每块盘单独给 `point`，要么用 `time_ns` 或 `sync`。
- `snap`（吸附方式）：本版只接受 `"exact"`。空闲间隙、应用一致点的吸附要等日志引擎的 `cdplog_resolve`（待办 E2）。

## 盘的来源

```json
{"id": "vda", "source": {"type": "cdp", "dir": "/pool/backup/vm1/vda"}}
{"id": "vdb", "source": {"type": "image", "path": "/pool/snap/vdb.qcow2", "format": "qcow2"}}
{"id": "vdc", "source": {"type": "nbd", "socket": "/run/caller/vdc.sock", "export": ""}}
```

- `cdp`：scrutator 用 `cdplog resolve` 解析时间点，再起 `nbdkit-cdplog-plugin` 导出该序号的只读视图，并以 `<holder_prefix>-<会话>-<盘序号>-g<代次>` 登记钉住点。会话关闭或换点时撤销。
- `image`：只读打开；`format` 建议给出，不给时由 libguestfs 探测。
- `nbd`：调用方自己导出的盘，scrutator 只读使用。

原盘始终只读，文件系统重放日志的写只进临时的一层：

- CDP 盘（配置 `fast_seek` 为 true，默认）：一个 nbdkit 导出会话的全部 CDP 盘，写进引擎的写吸收层（放在会话工作目录下，每块盘上限 `scratch_max_mb`，默认 2048）。盘以可写方式加入 appliance，换时间点时丢弃这一层。
- 其余的盘，以及 `fast_seek` 为 false 时的 CDP 盘：只读加入，由 libguestfs 叠一层覆盖层，没有大小上限。

## 接口

| 方法与路径 | 请求 | 应答 |
|---|---|---|
| `GET /v1/version` | — | 版本、`features`、`not_yet` |
| `POST /v1/cdp/points` | `{"dir"}` | `cdplog points --json` 原样：段（首末序号与时间、形态、段内是否任意可选）、active 段、同步点、不精确区间、钉住点 |
| `POST /v1/cdp/resolve` | `{"dir", "point", "snap"?}` | `{"seq", "time_ns", "snap"}` |
| `POST /v1/sessions` | `{"disks": [...], "point"?, "snap"?, "labels"?, "holder_prefix"?, "skip_os_inspect"?}` | 会话（见下） |
| `GET /v1/sessions` | — | 会话列表 |
| `GET /v1/sessions/{id}` | — | 会话 |
| `DELETE /v1/sessions/{id}` | — | `{}` |
| `POST /v1/sessions/{id}/seek` | `{"point", "snap"?}` | 会话 |
| `POST /v1/sessions/{id}/mount` | `{"fs"}` | `{"mode": "normal" \| "no_replay"}` |
| `POST /v1/sessions/{id}/list` | `{"fs", "dir", "offset"?, "limit"?}` | `{"total", "entries": [{"name", "ftype", "stat"}]}`，目录在前，按名字字节序；`limit` 默认 200、上限 1000 |
| `POST /v1/sessions/{id}/stat` | `{"fs", "path"}` | `{"stat", "link_target"}` |
| `POST /v1/sessions/{id}/preview` | `{"fs", "path", "offset"?, "len"?}` | `{"data": <base64>, "eof"}`，默认 64 KiB，上限 1 MiB |
| `POST /v1/sessions/{id}/checksum` | `{"fs", "path", "kind"?}` | `{"value"}`，`kind`：md5、sha1、sha256（默认）、sha512 |
| `POST /v1/sessions/{id}/content` | `{"fs", "path"}` | 文件内容作为响应体（`Content-Length` 为文件大小）。供调用方写回虚拟机 |
| `POST /v1/sessions/{id}/downloads` | `{"fs", "items": [路径...], "format"?}` | `{"token", "path": "/dl/<token>", "expires", "filename", "content_bytes"}` |
| `GET /dl/{token}` | — | 下载内容，令牌一次有效 |
| `POST /v1/sessions/{id}/bisect` | 见下 | 任务 |
| `POST /v1/sessions/{id}/history` | 见下 | 任务 |
| `POST /v1/sessions/{id}/diff` | 见下 | 任务 |
| `POST /v1/sessions/{id}/find` | 见下 | 任务 |
| `GET /v1/jobs/{id}` | — | 任务 |
| `DELETE /v1/jobs/{id}` | — | `{}`（取消） |

### 会话

```json
{
  "id": "3f9c0a1b2c3d4e5f", "created": 1765400000, "last_used": 1765400100, "actor": "admin@center",
  "labels": {"vm": "…"}, "state": "ready", "job": null, "point": {"time_ns": 1765390000000000000},
  "disks": [{"id": "vda", "type": "cdp", "seq": 123456, "time_ns": 1765389999870000000}],
  "os": [{"root": "/dev/sda2", "os_type": "linux", "distro": "ubuntu", "product": "Ubuntu 24.04 LTS",
          "major": 24, "minor": 4, "hostname": "web1",
          "mountpoints": [["/", "/dev/sda2"], ["/boot", "/dev/sda1"]], "drive_letters": []}],
  "filesystems": [{"device": "/dev/sda2", "fstype": "ext4", "label": "root", "uuid": "…", "size": 21474836480,
                   "encrypted": false, "browsable": true}],
  "mounted": {"fs": "/dev/sda2", "mode": "normal"},
  "last_seek": {"method": "restart", "secs": 4.1, "reason": "software RAID cannot be switched in place"}
}
```

- `skip_os_inspect` 为真时不做操作系统识别，`os` 为空，换点之后也不做；文件系统列表照常给出。只按文件系统浏览时用它，打开和换点都更快。默认做识别。
- 同一时刻只挂一个文件系统；`list`、`stat` 等请求会按需切换。
- `mode` 为 `no_replay` 表示带日志重放的挂载失败、改为不重放挂载，看到的可能是日志提交之前的旧元数据，界面要提示。
- `last_seek`：最近一次换点用的方式和耗时。`fast` 是 appliance 不重启；`restart` 是重启，`reason` 给出本来可以快速换点却没成的原因。软 RAID、Windows 动态卷、跨扩容点（盘的大小变了）总是重启。
- `state` 为 `broken` 时只能 `seek` 或关闭。
- 一个会话的请求按顺序执行；下载进行期间，同一会话的其他请求会等待。

### 下载

- `format`：`auto`（默认；单个文件原样，其余按 tar）、`tar`、`tar_gz`（只用于一个目录）。
- 可选的内容：一个目录（由 appliance 打包，保留数字属主、扩展属性和 ACL），或一个及以上普通文件（由守护进程拼成 tar）。目录与文件混选、多个目录本版不支持。
- 传输中途出错时连接被中断，不会给出一个看似完整的文件。

### 文件历史（二分）

```json
{
  "fs": "/dev/sda2", "path": "/srv/app/config.yaml",
  "predicate": {"kind": "contains", "text": "listen: 8080"},
  "good": {"time_ns": 1765300000000000000},
  "bad": "latest"
}
```

`predicate`：`{"kind": "exists"}`、`{"kind": "size_eq", "size": n}`、`{"kind": "sha256", "value": "<hex>"}`、`{"kind": "contains", "text": "...", "max_bytes"?: n}`。

在 `good`（条件成立）与 `bad`（条件不成立，早于或晚于 good 都可以）之间按序号二分，找到条件成立与不成立相邻的两个可选点。每一步是一次换点加一次判断。不能用在逐盘给了时间点的会话上。任务执行期间会话被占用；结束后会话停在 `last_good`。

会话里有多块 CDP 盘时用 `over` 指定怎么推进：`"time"`（默认，各盘取同一时刻，适合文件系统只在一块盘上）或 `"sync"`（只在各盘共有的同步点里找，文件系统跨多块盘时用）。

任务：

```json
{"id": "…", "session": "…", "kind": "bisect", "status": "running|done|failed|cancelled",
 "started": 0, "finished": null,
 "visited": 0, "steps": [{"point": {"seq": 1}, "seq": 1, "time_ns": 0, "value": true, "note": null, "secs": 7.2}],
 "result": {"last_good": {"point": {"seq": 0}, "seq": 0, "time_ns": 0}, "first_bad": {"point": {"seq": 2}, "seq": 2, "time_ns": 0}, "exact": true, "note": null},
 "error": null}
```

`exact` 为 false 表示两点之间是精简过的历史，变化发生在两点之间的某个时刻，无法更细。

`seq`、`time_ns` 是第一块 CDP 盘的位置；`point` 可以直接拿去 `seek`。

### 按块查历史

`{"fs", "path", "from"?, "to"?, "cluster_ms"?, "gap_ms"?}`，只支持 ext2/3/4 和 XFS。先在当前时间点查出文件内容、inode、父目录占用的磁盘块，再从日志里找出写过这些块的时刻，相隔不到 `cluster_ms`（默认 5000）的算一簇。

```json
{"candidates": [{"disk": "vda", "first_seq": 10, "last_seq": 14, "first_time": 0, "last_time": 0, "count": 5,
                 "exact": true, "content": true, "point_seq": 16, "point_time": 0, "idle": true, "point": {"seq": 16}}],
 "truncated": false, "notes": ["…"]}
```

- `point` 是建议打开的时间点：这一簇之后第一段不短于 `gap_ms`（默认 200）的空闲的开头；`idle` 为 false 表示到下一簇为止没有这样的空闲。
- `content` 为 false 表示只写到了 inode 或父目录所在的块，同一块里还有别的文件，未必与这个文件有关。
- `exact` 为 false 表示发生在精简过的历史里，时间是那一段的末尾。
- 文件被整体重写到新位置、删除后重建的，之前的写查不到（`notes` 里有说明），这时用二分。

### 对比两个时间点

`{"fs", "dir", "a", "b", "max_depth"?, "max_entries"?}`。结果：

```json
{"items": [{"path": "/etc/hosts", "change": "changed", "a": {"ftype": "file", "size": 10, "mtime": 0, "mtime_nsec": 0}, "b": {…}}],
 "counts": {"added": 0, "removed": 0, "changed": 1}, "a_missing": false, "b_missing": false, "truncated": false}
```

- 比较类型、大小、修改时间，不比内容。新增或删除的目录只报目录本身；目录自己的时间变化不报。
- `max_depth` 默认 16、上限 64；`max_entries` 是每一侧看的项数，默认 10 万、上限 50 万；`items` 最多 1 万项。到了上限 `truncated` 为 true，没看完的目录不参与比较，不会误报成新增或删除。
- 结束后会话回到原来的时间点。

### 按名字查找

`{"fs", "dir", "name", "ignore_case"?, "max_depth"?, "max_entries"?, "limit"?}`。`name` 可以用 `*` 和 `?`，匹配的是名字而不是路径。`limit` 默认 1000、上限 1 万。结果 `{"items": [{"path", "ftype", "stat"}], "truncated"}`。不进入符号链接。

## 审计

配置了 `audit_log` 时，每个事件一行 JSON：`{"time", "actor", "session", "action", "detail"}`。`action`：`session_open`、`session_open_failed`、`session_close`、`seek`、`list`（只记每个目录的第一页）、`preview`、`content`、`download_token`、`download_start`、`download_done`、`download_failed`、`bisect_start`、`bisect_end`，以及 `history`、`diff`、`find` 同样的各一对。由调用方收集入库。
