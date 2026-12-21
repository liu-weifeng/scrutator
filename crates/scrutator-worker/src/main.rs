//! scrutator-worker：一个会话一个进程，持有一个 libguestfs appliance。
//!
//! 标准输入一行一个请求，标准输出一行一个应答（协议见 scrutator-proto）。请求按顺序执行；
//! 读标准输入的线程单独处理 `cancel`，在执行线程忙的时候打断它。标准输入关闭即退出。
//! 日志写标准错误。

mod blocks;

use std::io::{BufRead, Write};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use scrutator_guestfs::{Canceller, DirEnt, Handle, ScrStat};
use scrutator_proto::{
    ftype_of_dirent, ftype_of_mode, BlockRange, BlocksResult, ChecksumResult, Drive, Entry, FsInfo, GuestBytes,
    LaunchReq, LaunchResult, ListResult, MountResult, Op, OsInfo, Outcome, ReadResult, Request, Response, ResumeResult,
    Stat, StatResult, WorkerError,
};

/// 单次读取的上限（libguestfs 协议消息上限约 4 MiB，留余量）
const MAX_READ: u32 = 2 * 1024 * 1024;
/// 一页目录项的上限
const MAX_PAGE: u32 = 1000;

type OpResult = Result<serde_json::Value, WorkerError>;

fn werr(code: &str, message: impl Into<String>) -> WorkerError {
    WorkerError { code: code.into(), errno: 0, message: message.into() }
}

fn gerr(e: scrutator_guestfs::Error) -> WorkerError {
    let code = match e.errno {
        libc::ENOENT => "not_found",
        libc::EINVAL => "invalid",
        libc::EINTR => "cancelled",
        _ if e.message.contains("cancel") => "cancelled",
        _ => "guestfs",
    };
    WorkerError { code: code.into(), errno: e.errno, message: e.message }
}

fn json<T: serde::Serialize>(v: T) -> OpResult {
    serde_json::to_value(v).map_err(|e| werr("internal", e.to_string()))
}

fn stat_of(s: &ScrStat) -> Stat {
    Stat {
        ino: s.ino,
        ftype: ftype_of_mode(s.mode).to_string(),
        perm: (s.mode & 0o7777) as u32,
        nlink: s.nlink,
        uid: s.uid,
        gid: s.gid,
        size: s.size,
        blocks: s.blocks,
        atime: s.atime_sec,
        mtime: s.mtime_sec,
        mtime_nsec: s.mtime_nsec,
        ctime: s.ctime_sec,
    }
}

/// 不重放日志时的挂载选项（按优先顺序尝试）；不认识的类型返回空切片
fn no_replay_options(fstype: &str) -> &'static [&'static str] {
    match fstype {
        "ext3" | "ext4" => &["ro,noload"],
        "xfs" => &["ro,norecovery"],
        "btrfs" => &["ro,rescue=nologreplay", "ro,nologreplay"],
        "ntfs" => &["ro,norecover"],
        _ => &[],
    }
}

/// 遇到脏日志时需要在覆盖层里先 rw 重放日志再切回 ro 的文件系统类型
fn supports_rw_replay(fstype: &str) -> bool {
    matches!(fstype, "ext3" | "ext4" | "xfs" | "btrfs")
}

fn browsable(fstype: &str) -> bool {
    !matches!(fstype, "swap" | "unknown" | "crypto_LUKS" | "BitLocker" | "")
}

/// 目录项排序：目录在前，同类按名字的字节序
fn sort_entries(v: &mut [DirEnt]) {
    v.sort_by(|a, b| (a.ftyp != b'd', &a.name).cmp(&(b.ftyp != b'd', &b.name)));
}

/// 识别操作系统。识别失败不算错：没有可识别的操作系统时仍可按文件系统浏览
fn scan_os(g: &Handle) -> Vec<OsInfo> {
    let s = |r: scrutator_guestfs::Result<Vec<u8>>| {
        r.map(|v| String::from_utf8_lossy(&v).into_owned()).unwrap_or_default()
    };
    let mut out = Vec::new();
    for root in g.inspect_os().unwrap_or_default() {
        let (major, minor) = g.inspect_get_version(&root).unwrap_or((0, 0));
        out.push(OsInfo {
            os_type: s(g.inspect_get_type(&root)),
            distro: s(g.inspect_get_distro(&root)),
            product: s(g.inspect_get_product_name(&root)),
            hostname: s(g.inspect_get_hostname(&root)),
            major,
            minor,
            mountpoints: g
                .inspect_get_mountpoints(&root)
                .unwrap_or_default()
                .into_iter()
                .map(|(m, d)| (GuestBytes(m), GuestBytes(d)))
                .collect(),
            drive_letters: g
                .inspect_get_drive_mappings(&root)
                .unwrap_or_default()
                .into_iter()
                .map(|(l, d)| (String::from_utf8_lossy(&l).into_owned(), GuestBytes(d)))
                .collect(),
            root: GuestBytes(root),
        });
    }
    out
}

/// 加入的盘上有没有不重启就拆不干净的卷
fn unsupported_for_seek(g: &Handle) -> Option<&'static str> {
    if g.list_md_devices().map(|v| !v.is_empty()).unwrap_or(false) {
        return Some("software RAID");
    }
    if g.list_ldm_volumes().map(|v| !v.is_empty()).unwrap_or(false) {
        return Some("Windows dynamic disks");
    }
    None
}

struct State {
    g: Option<Handle>,
    canceller: Arc<Mutex<Option<Canceller>>>,
    fstypes: Vec<(Vec<u8>, String)>,
    mounted: Option<Vec<u8>>,
    mount_mode: String,
    /// 最近一次 readdir 的结果，翻页时不重读
    dir_cache: Option<(Vec<u8>, Vec<DirEnt>)>,
    /// 打开时要求不做操作系统识别：换点后也不做
    skip_os: bool,
}

impl State {
    fn g(&self) -> Result<&Handle, WorkerError> {
        self.g.as_ref().ok_or_else(|| werr("not_launched", "launch first"))
    }

    fn launch(&mut self, req: LaunchReq) -> OpResult {
        if self.g.is_some() {
            return Err(werr("invalid", "already launched"));
        }
        let g = Handle::new().map_err(gerr)?;
        if let Some(b) = &req.backend {
            g.set_backend(b).map_err(gerr)?;
        }
        if let Some(p) = &req.appliance_path {
            g.set_path(p).map_err(gerr)?;
        }
        if let Some(m) = req.memsize_mb {
            g.set_memsize(m).map_err(gerr)?;
        }
        if let Some(n) = req.smp {
            g.set_smp(n).map_err(gerr)?;
        }
        if let Some(t) = &req.tmpdir {
            g.set_tmpdir(t).map_err(gerr)?;
        }
        if req.drives.is_empty() {
            return Err(werr("invalid", "no drives"));
        }
        for d in &req.drives {
            match d {
                Drive::Nbd { socket, export, writable } => {
                    g.add_drive_nbd(socket, export, *writable).map_err(gerr)?
                }
                Drive::File { path, format } => g.add_drive_file_ro(path, format.as_deref()).map_err(gerr)?,
            }
        }
        // launch 本身可能耗时数十秒，提前注册 canceller 以便 launch 期间也能响应 cancel
        *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = Some(g.canceller());
        if let Err(e) = g.launch() {
            *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = None;
            return Err(gerr(e));
        }

        let filesystems = match self.scan_filesystems(&g) {
            Ok(v) => v,
            Err(e) => {
                // 句柄马上要关，先撤掉 canceller
                *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = None;
                return Err(e);
            }
        };
        let os = if req.skip_os_inspect { Vec::new() } else { scan_os(&g) };
        let result = LaunchResult { os, filesystems };
        self.skip_os = req.skip_os_inspect;
        self.g = Some(g);
        json(result)
    }

    fn scan_filesystems(&mut self, g: &Handle) -> Result<Vec<FsInfo>, WorkerError> {
        let mut out = Vec::new();
        let mut types = Vec::new();
        for (dev, t) in g.list_filesystems().map_err(gerr)? {
            let fstype = String::from_utf8_lossy(&t).into_owned();
            let encrypted = fstype == "crypto_LUKS" || fstype == "BitLocker";
            let label = g.vfs_label(&dev).ok().filter(|l| !l.is_empty()).map(GuestBytes);
            let uuid =
                g.vfs_uuid(&dev).ok().filter(|u| !u.is_empty()).map(|u| String::from_utf8_lossy(&u).into_owned());
            let size = g.blockdev_getsize64(&dev).ok();
            types.push((dev.clone(), fstype.clone()));
            out.push(FsInfo {
                device: GuestBytes(dev),
                browsable: browsable(&fstype) && !encrypted,
                fstype,
                label,
                uuid,
                size,
                encrypted,
            });
        }
        self.fstypes = types;
        Ok(out)
    }

    /// 换时间点之前：appliance 不再持有盘上的任何东西，也没有没写完的脏数据
    fn suspend(&mut self) -> OpResult {
        let g = self.g.as_ref().ok_or_else(|| werr("not_launched", "launch first"))?;
        if let Some(what) = unsupported_for_seek(g) {
            return Err(werr("unsupported", format!("{what} cannot be switched in place")));
        }
        self.mounted = None;
        self.dir_cache = None;
        g.umount_all().map_err(gerr)?;
        if !g.vgs().map_err(gerr)?.is_empty() {
            g.vg_activate_all(false).map_err(gerr)?;
        }
        g.sync().map_err(gerr)?;
        for dev in g.list_devices().map_err(gerr)? {
            g.blockdev_flushbufs(&dev).map_err(gerr)?;
        }
        json(serde_json::json!({}))
    }

    /// 换时间点之后：盘的内容已经换了，把读过的都丢掉，从分区表开始重新认一遍
    fn resume(&mut self) -> OpResult {
        let g = self.g.take().ok_or_else(|| werr("not_launched", "launch first"))?;
        let before = std::mem::take(&mut self.fstypes);
        let r = self.rescan(&g, &before);
        // 放回去之后才能返回错误：句柄还要用来关闭 appliance
        self.g = Some(g);
        json(r?)
    }

    fn rescan(&mut self, g: &Handle, before: &[(Vec<u8>, String)]) -> Result<ResumeResult, WorkerError> {
        let devs = g.list_devices().map_err(gerr)?;
        for dev in &devs {
            g.blockdev_flushbufs(dev).map_err(gerr)?;
        }
        g.drop_caches().map_err(gerr)?;
        for dev in &devs {
            g.blockdev_rereadpt(dev).map_err(gerr)?;
        }
        g.lvm_scan().map_err(gerr)?;
        if !g.vgs().map_err(gerr)?.is_empty() {
            g.vg_activate_all(true).map_err(gerr)?;
        }
        if let Some(what) = unsupported_for_seek(g) {
            return Err(werr("unsupported", format!("{what} cannot be switched in place")));
        }
        let filesystems = self.scan_filesystems(g)?;
        let os = if self.skip_os || self.fstypes == before { None } else { Some(scan_os(g)) };
        Ok(ResumeResult { os, filesystems })
    }

    fn blocks(&mut self, fs: &[u8], path: &[u8]) -> OpResult {
        self.ensure_mounted(fs)?;
        let fstype = self.fstypes.iter().find(|(d, _)| d == fs).map(|(_, t)| t.clone()).unwrap_or_default();
        let ext = matches!(fstype.as_str(), "ext2" | "ext3" | "ext4");
        if !ext && fstype != "xfs" {
            return Err(werr("unsupported", format!("block history is not available on {fstype}")));
        }
        let g = self.g()?;
        // 展开符号链接：下面的命令不在客户机的根里执行，路径里不能再有链接
        let path = g.realpath(path).map_err(gerr)?;
        let ino = g.lstatns(&path).map_err(gerr)?.ino;
        let sh = |parts: &[&[u8]]| -> Result<String, WorkerError> {
            g.appliance_sh(&parts.concat()).map(|v| String::from_utf8_lossy(&v).into_owned()).map_err(gerr)
        };
        let device = blocks::quote(fs);
        let layout = blocks::Layout::parse(&sh(&[blocks::LAYOUT_SCRIPT.as_bytes()])?);
        // stat 给的是十六进制
        let rdev = sh(&[b"stat -L -c '%t %T' ", &device])?;
        let mut w = rdev.split_whitespace().map(|x| u32::from_str_radix(x, 16).ok());
        let dev = match (w.next().flatten(), w.next().flatten()) {
            (Some(a), Some(b)) => format!("{a}:{b}"),
            _ => return Err(werr("guestfs", format!("unexpected device number '{}'", rdev.trim()))),
        };
        // 经描述符打开，文件名不会出现在输出里
        let extents = |p: &[u8]| -> Result<Vec<(u64, u64)>, WorkerError> {
            let mut host = b"/sysroot".to_vec();
            host.extend_from_slice(p);
            let name = blocks::quote(&host);
            sh(&[b"filefrag -e -b512 /proc/self/fd/3 3<", &name]).map(|t| blocks::parse_filefrag(&t))
        };

        let mut notes = Vec::new();
        let mut found: Vec<(&str, u64, u64)> = extents(&path)?.into_iter().map(|(a, n)| ("data", a, n)).collect();
        if found.is_empty() {
            notes.push("the file has no data blocks of its own here".to_string());
        }
        let number = ino.to_string();
        let inode = if ext {
            let size = sh(&[b"stat -f -c %S /sysroot"])?.trim().parse::<u64>().unwrap_or(4096) / 512;
            sh(&[b"debugfs -R 'imap <", number.as_bytes(), b">' ", &device, b" 2>/dev/null"])
                .map(|t| blocks::parse_imap(&t).map(|b| (b * size, size)))
        } else {
            sh(&[b"xfs_db -r -c 'convert ino ", number.as_bytes(), b" daddr' ", &device, b" 2>/dev/null"])
                .map(|t| blocks::parse_daddr(&t).map(|b| (b, 1)))
        };
        match inode {
            Ok(Some((a, n))) => found.push(("inode", a, n)),
            _ => notes.push("the position of the inode could not be determined".into()),
        }
        let parent = match path.iter().rposition(|c| *c == b'/') {
            Some(i) if i > 0 => &path[..i],
            _ => &b"/"[..],
        };
        match extents(parent) {
            Ok(v) if !v.is_empty() => found.extend(v.into_iter().map(|(a, n)| ("dir", a, n))),
            _ => notes.push("the blocks of the parent directory could not be determined".into()),
        }

        let mut ranges = Vec::new();
        for (kind, start, len) in found {
            for (disk, a, n) in layout.map(&dev, start, len).map_err(|e| werr("unsupported", e))? {
                let drive = g.device_index(format!("/dev/{disk}").as_bytes()).map_err(gerr)?;
                ranges.push(BlockRange { drive, offset: a * 512, length: n * 512, kind: kind.into() });
            }
        }
        json(BlocksResult { ranges, notes })
    }

    fn ensure_mounted(&mut self, fs: &[u8]) -> Result<(), WorkerError> {
        if self.mounted.as_deref() == Some(fs) {
            return Ok(());
        }
        let fstype = self
            .fstypes
            .iter()
            .find(|(d, _)| d == fs)
            .map(|(_, t)| t.clone())
            .ok_or_else(|| werr("not_found", format!("no such filesystem {}", String::from_utf8_lossy(fs))))?;
        if !browsable(&fstype) {
            return Err(werr("unsupported", format!("filesystem type {fstype} cannot be browsed")));
        }
        // 直接借字段（不经 self.g()），下面还要改 self 的其他字段
        let g = self.g.as_ref().ok_or_else(|| werr("not_launched", "launch first"))?;
        g.umount_all().map_err(gerr)?;
        self.mounted = None;
        self.dir_cache = None;
        // 写都进临时的一层（libguestfs 的覆盖层，或者导出那一侧的写吸收层），绝不写回原盘。
        // 先试直接 ro 挂载（干净文件系统零覆盖层写入）；若失败且为日志型文件系统（如 XFS/Btrfs
        // 脏日志禁止直接 ro 挂载），先在覆盖层里 rw 挂载完成日志重放，再卸载并切回 ro；
        // 重放仍失败时退回不重放挂载（no_replay）。
        match g.mount_options("ro", fs, b"/") {
            Ok(()) => self.mount_mode = "normal".into(),
            Err(first) => {
                let replayed = if supports_rw_replay(&fstype) {
                    match g.mount_options("rw", fs, b"/") {
                        Ok(()) => {
                            let _ = g.umount_all();
                            g.mount_options("ro", fs, b"/").is_ok()
                        }
                        Err(_) => {
                            let _ = g.umount_all();
                            false
                        }
                    }
                } else {
                    false
                };
                if replayed {
                    self.mount_mode = "normal".into();
                } else {
                    let opts_list = no_replay_options(&fstype);
                    if opts_list.is_empty() {
                        return Err(gerr(first));
                    }
                    let mut last_err = None;
                    let mut mounted_no_replay = false;
                    for opts in opts_list {
                        match g.mount_options(opts, fs, b"/") {
                            Ok(()) => {
                                mounted_no_replay = true;
                                break;
                            }
                            Err(e) => last_err = Some(e),
                        }
                    }
                    if !mounted_no_replay {
                        let detail = last_err.map(|e| e.message).unwrap_or_default();
                        return Err(werr(
                            "guestfs",
                            format!("mount failed: {}; without log replay: {}", first.message, detail),
                        ));
                    }
                    eprintln!(
                        "scrutator-worker: mounted {} without log replay: {}",
                        String::from_utf8_lossy(fs),
                        first.message
                    );
                    self.mount_mode = "no_replay".into();
                }
            }
        }
        self.mounted = Some(fs.to_vec());
        Ok(())
    }

    fn mount(&mut self, fs: &[u8]) -> OpResult {
        self.ensure_mounted(fs)?;
        json(MountResult { mode: self.mount_mode.clone() })
    }

    fn list(&mut self, fs: &[u8], dir: &[u8], offset: u64, limit: u32) -> OpResult {
        self.ensure_mounted(fs)?;
        let cached = matches!(&self.dir_cache, Some((d, _)) if d == dir);
        if !cached {
            let mut ents = self.g()?.readdir(dir).map_err(gerr)?;
            ents.retain(|e| e.name != b"." && e.name != b"..");
            sort_entries(&mut ents);
            self.dir_cache = Some((dir.to_vec(), ents));
        }
        let ents = &self.dir_cache.as_ref().unwrap().1;
        let total = ents.len() as u64;
        let start = offset.min(total) as usize;
        let end = (start + limit.min(MAX_PAGE) as usize).min(ents.len());
        let page = &ents[start..end];
        let names: Vec<&[u8]> = page.iter().map(|e| e.name.as_slice()).collect();
        let stats = if names.is_empty() {
            Vec::new()
        } else {
            self.g()?.lstatnslist(dir, &names).map_err(gerr)?
        };
        let entries = page
            .iter()
            .enumerate()
            .map(|(i, e)| Entry {
                name: GuestBytes(e.name.clone()),
                stat: stats.get(i).filter(|s| s.ino != -1).map(stat_of),
                ftype: ftype_of_dirent(e.ftyp).to_string(),
            })
            .collect();
        json(ListResult { total, entries })
    }

    fn stat(&mut self, fs: &[u8], path: &[u8]) -> OpResult {
        self.ensure_mounted(fs)?;
        let g = self.g()?;
        let s = g.lstatns(path).map_err(gerr)?;
        let link_target = if ftype_of_mode(s.mode) == "symlink" { g.readlink(path).ok().map(GuestBytes) } else { None };
        json(StatResult { stat: stat_of(&s), link_target })
    }

    fn read(&mut self, fs: &[u8], path: &[u8], offset: u64, len: u32) -> OpResult {
        self.ensure_mounted(fs)?;
        let want = len.min(MAX_READ);
        let data = self.g()?.pread(path, want, offset).map_err(gerr)?;
        let eof = (data.len() as u32) < want;
        json(ReadResult { data: B64.encode(&data), eof })
    }

    fn download(&mut self, fs: &[u8], path: &[u8], out: &str) -> OpResult {
        self.ensure_mounted(fs)?;
        self.g()?.download(path, out).map_err(gerr)?;
        json(serde_json::json!({}))
    }

    fn tar_out(&mut self, fs: &[u8], dir: &[u8], out: &str, compress: Option<&str>) -> OpResult {
        self.ensure_mounted(fs)?;
        if let Some(c) = compress {
            if !matches!(c, "gzip" | "xz" | "zstd") {
                return Err(werr("invalid", format!("unsupported compression {c}")));
            }
        }
        self.g()?.tar_out(dir, out, compress).map_err(gerr)?;
        json(serde_json::json!({}))
    }

    fn checksum(&mut self, fs: &[u8], path: &[u8], kind: &str) -> OpResult {
        self.ensure_mounted(fs)?;
        if !matches!(kind, "md5" | "sha1" | "sha256" | "sha512") {
            return Err(werr("invalid", format!("unsupported checksum {kind}")));
        }
        let value = self.g()?.checksum(kind, path).map_err(gerr)?;
        json(ChecksumResult { value })
    }

    fn close(&mut self) {
        // 先撤掉 Canceller，保证关句柄之后不会再被调用
        *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = None;
        if let Some(g) = self.g.take() {
            let _ = g.umount_all();
            let _ = g.shutdown();
        }
    }

    fn handle(&mut self, op: Op) -> OpResult {
        match op {
            Op::Launch(req) => self.launch(req),
            Op::Mount { fs } => self.mount(fs.as_bytes()),
            Op::List { fs, dir, offset, limit } => self.list(fs.as_bytes(), dir.as_bytes(), offset, limit),
            Op::Stat { fs, path } => self.stat(fs.as_bytes(), path.as_bytes()),
            Op::Read { fs, path, offset, len } => self.read(fs.as_bytes(), path.as_bytes(), offset, len),
            Op::Download { fs, path, out } => self.download(fs.as_bytes(), path.as_bytes(), &out),
            Op::TarOut { fs, dir, out, compress } => self.tar_out(fs.as_bytes(), dir.as_bytes(), &out, compress.as_deref()),
            Op::Checksum { fs, path, kind } => self.checksum(fs.as_bytes(), path.as_bytes(), &kind),
            Op::Suspend => self.suspend(),
            Op::Resume => self.resume(),
            Op::Blocks { fs, path } => self.blocks(fs.as_bytes(), path.as_bytes()),
            Op::Shutdown => {
                self.close();
                json(serde_json::json!({}))
            }
            Op::Cancel => Ok(serde_json::json!({})),
        }
    }
}

fn reply(out: &mut impl Write, id: u64, r: OpResult) {
    let outcome = match r {
        Ok(result) => Outcome::Ok { result },
        Err(error) => Outcome::Err { error },
    };
    let line = serde_json::to_string(&Response { id, outcome }).expect("response serializes");
    // 守护进程已经不在了就没必要继续
    if writeln!(out, "{line}").and_then(|_| out.flush()).is_err() {
        std::process::exit(1);
    }
}

fn main() {
    let canceller: Arc<Mutex<Option<Canceller>>> = Arc::new(Mutex::new(None));
    let (tx, rx) = mpsc::channel::<Request>();

    let reader_cancel = canceller.clone();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            let Ok(line) = line else { break };
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<Request>(&line) {
                Ok(Request { op: Op::Cancel, .. }) => {
                    if let Some(c) = reader_cancel.lock().unwrap_or_else(|e| e.into_inner()).as_ref() {
                        c.cancel();
                    }
                }
                Ok(req) => {
                    if tx.send(req).is_err() {
                        break;
                    }
                }
                Err(e) => eprintln!("scrutator-worker: bad request: {e}"),
            }
        }
        // 标准输入关闭：tx 随线程结束被丢弃，执行线程处理完手头的请求后退出
    });

    let mut st = State {
        g: None,
        canceller,
        fstypes: Vec::new(),
        mounted: None,
        mount_mode: String::new(),
        dir_cache: None,
        skip_os: false,
    };
    let stdout = std::io::stdout();
    for req in rx {
        let shutdown = matches!(req.op, Op::Shutdown);
        let r = st.handle(req.op);
        reply(&mut stdout.lock(), req.id, r);
        if shutdown {
            break;
        }
    }
    st.close();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ent(name: &str, t: u8) -> DirEnt {
        DirEnt { ino: 1, ftyp: t, name: name.as_bytes().to_vec() }
    }

    #[test]
    fn dirs_first_then_bytes() {
        let mut v = vec![ent("b", b'r'), ent("z", b'd'), ent("a", b'r'), ent("c", b'd')];
        sort_entries(&mut v);
        let names: Vec<_> = v.iter().map(|e| String::from_utf8(e.name.clone()).unwrap()).collect();
        assert_eq!(names, ["c", "z", "a", "b"]);
    }

    #[test]
    fn replay_fallbacks() {
        assert_eq!(no_replay_options("xfs"), &["ro,norecovery"]);
        assert_eq!(no_replay_options("btrfs"), &["ro,rescue=nologreplay", "ro,nologreplay"]);
        assert_eq!(no_replay_options("ntfs"), &["ro,norecover"]);
        assert!(no_replay_options("vfat").is_empty());
        assert!(supports_rw_replay("xfs"));
        assert!(supports_rw_replay("ext4"));
        assert!(!supports_rw_replay("ntfs"));
        assert!(!browsable("swap"));
        assert!(browsable("ext4"));
    }
}
