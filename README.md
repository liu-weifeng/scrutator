# scrutator

按时间点读取虚拟机磁盘里的文件：不启动虚拟机，把磁盘还原到某个时刻，用 libguestfs 读出其中的文件系统，供浏览、预览、下载、找出文件在哪个时间点变了，或交给调用方写回虚拟机。

它是一个独立组件，不依赖某个管理平台：盘的来源可以是 CDP 链、镜像文件或调用方自己导出的 NBD；权限判断、界面和写回虚拟机的通道都在调用方。现有平台经 legatus 调用它，以后的灾备系统也可以直接用。

设计：ferrostack 仓 `docs/vm-cdp-file-restore-design.md`（v0.4 起按独立组件编排）。接口：[docs/api.md](docs/api.md)。

## 组成

| crate | 产物 | 作用 |
|---|---|---|
| `scrutator-proto` | 库 | 守护进程与工作进程的协议；对外接口共用的类型（客户机字节串、文件系统、目录项） |
| `scrutator-guestfs` | 库 | libguestfs 的最小安全绑定。带可选参数的调用和结构体字段访问放在 `src/shim.c`，按真实头文件编译，Rust 一侧不依赖 libguestfs 结构体的布局 |
| `scrutator-worker` | `scrutator-worker` | 一个会话一个进程，持有一个 appliance；标准输入输出一行一个 JSON；可被打断（`guestfs_user_cancel`） |
| `scrutatord` | `scrutatord` | 守护进程：会话、盘的来源（cdplog、nbdkit）、限额与超时、下载令牌与流式下载、文件历史二分、审计 |

```
调用方 ──Unix 套接字──► scrutatord ──stdio──► scrutator-worker ──► libguestfs appliance
                          │                                         │
                          ├─ cdplog points/resolve/changes/unpin    └─ NBD ◄── nbdkit + nbdkit-cdplog-plugin（只读视图，钉住点）
                          └─ 下载：命名管道 ◄── guestfs download / tar-out
浏览器 ──TCP（可选）──► /dl/<一次性令牌>
```

## 依赖

- 构建：Rust 1.80+、C 编译器、libguestfs 开发包（Debian/Ubuntu：`libguestfs-dev`）。
- 运行：libguestfs 及其 appliance（建议预先构建的固定 appliance，配置 `appliance.path`）、nbdkit、cdp 仓的 `cdplog`（需要 `points --json` 与 `resolve`，cdp 提交见下）和 `nbdkit-cdplog-plugin.so`、systemd-run（scope 隔离，可关）；读 NTFS 需要 ntfs-3g。

## 构建与运行

```sh
cargo build --release
install -m 0755 target/release/scrutatord /usr/bin/
install -D -m 0755 target/release/scrutator-worker /usr/lib/scrutator/scrutator-worker
install -D -m 0644 examples/scrutatord.json /etc/scrutator/scrutatord.json
install -m 0644 examples/scrutatord.service /etc/systemd/system/
systemctl enable --now scrutatord
```

试用：

```sh
S=/run/scrutator/scrutatord.sock
curl -s --unix-socket $S -H 'X-Scrutator-Actor: me' http://x/v1/sessions \
  -d '{"disks":[{"id":"vda","source":{"type":"cdp","dir":"/pool/backup/vm1/vda"}}],"point":{"time_ns":1765390000000000000}}'
curl -s --unix-socket $S http://x/v1/sessions/<id>/list -d '{"fs":"/dev/sda2","dir":"/etc"}'
```

## 状态（v0.1，2026-12-16）

编译、静态检查和单元测试由流水线 PIPE-FS-SCRUTATOR-CI 做。12-11 在真 libguestfs、nbdkit、cdplog 上跑通过打开、浏览、下载和重启式换点（见 ferrostack `docs/vm-cdp-file-restore-v1-report.md`）。**快速换点、按块查历史、多盘二分、对比、查找（12-16）还没有在真环境里跑过。**

已写：

- 会话：打开、关闭、空闲 30 分钟与最长 8 小时自动关闭、每台主机限额、守护进程重启后撤销遗留钉住点并清理工作目录。
- 盘的来源：CDP 链（`cdplog resolve` 解析时间点、nbdkit 导出只读视图并钉住）、镜像文件、外部 NBD。
- 换时间点：appliance 不重启（工作进程卸载并停用卷组，nbdkit 经控制口把全部 CDP 盘一起换过去并丢弃写吸收层，再重新识别分区和卷组）；任何一步失败退回"重启 appliance"的做法，原因在会话的 `last_seek` 里。配置 `fast_seek` 可以关掉。
- 识别操作系统、文件系统；挂载时允许日志重放（写进覆盖层），失败时退回不重放挂载并标明。
- 列目录（分页、目录在前）、属性、预览、校验和。
- 下载：一次性令牌；单文件原样、一个目录由 appliance 打 tar（可 gzip）、多个文件由守护进程拼 tar（ustar + PAX）；中途出错中断连接。
- 文件内容直接流出（`/content`），供调用方写回虚拟机。
- 文件历史二分：存在、大小、SHA-256、包含文字四种条件；多块 CDP 盘时按时间或共有的同步点推进。
- 按块查历史（ext、XFS）、两个时间点的目录对比、按名字查找，都是后台任务，深度和条目数有上限。
- 审计事件写 JSONL。

尚未做（对应设计与 Cairn 待办）：

- 接口里的吸附（空闲间隙、应用一致点）和活动摘要时间轴：引擎已有（`cdplog resolve --snap`、`cdplog activity`），这里还没接。
- 加密卷（LUKS、BitLocker）、NTFS 和 Btrfs 的块映射。
- 下载监听没有 TLS，只应开在管理网络上，或由调用方转发。
- 按块查历史用 libguestfs 的 `debug sh` 在 appliance 里执行 `filefrag`、`dmsetup`、`debugfs`、`xfs_db`，固定 appliance 里要有这些工具。
- 单元测试只覆盖纯逻辑（协议编解码、可选点与二分取点、tar 头、配置默认值、会话参数检查）；没有对真 libguestfs、nbdkit、cdplog 的集成测试。

## 与 cdp 仓的接口

scrutator 不链接 libcdplog，只调用 `cdplog` 命令行和 nbdkit 插件：

- `cdplog points <dir> --json`、`cdplog resolve <dir> [--seq|--time|--sync] --json`、`cdplog unpin <dir> <holder>`；
- `cdplog changes <dir> --from --to --ranges <文件> --limit [--cluster --gap] --json`；
- 快速换点：`nbdkit <plugin> scratch=<dir> scratch-max=<n>M control=<sock> export=d<i> dir=<dir> point=seq:<n> holder=<name> ...`，控制口命令 `seek`、`prepare`；需要 cdp 仓 12-16 之后的插件，旧插件不认识 `export=`，要把 `fast_seek` 关掉；
- 关掉快速换点时：`nbdkit -r <plugin> dir=<dir> point=seq:<n> holder=<name>`。

这些输出或参数有变化时两边要一起改。
