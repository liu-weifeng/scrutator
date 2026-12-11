//! scrutator-worker：一个会话一个进程，持有一个 libguestfs appliance。
//!
//! 标准输入一行一个请求，标准输出一行一个应答（协议见 scrutator-proto）。请求按顺序执行；
//! 读标准输入的线程单独处理 `cancel`，在执行线程忙的时候打断它。标准输入关闭即退出。
//! 日志写标准错误。

use std::io::{BufRead, Write};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use scrutator_guestfs::{Canceller, DirEnt, Handle, ScrStat};
use scrutator_proto::{
    ftype_of_dirent, ftype_of_mode, ChecksumResult, Drive, Entry, FsInfo, GuestBytes, LaunchReq, LaunchResult,
    ListResult, MountResult, Op, OsInfo, Outcome, ReadResult, Request, Response, Stat, StatResult, WorkerError,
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

struct State {
    g: Option<Handle>,
    canceller: Arc<Mutex<Option<Canceller>>>,
    fstypes: Vec<(Vec<u8>, String)>,
    mounted: Option<Vec<u8>>,
    mount_mode: String,
    /// 最近一次 readdir 的结果，翻页时不重读
    dir_cache: Option<(Vec<u8>, Vec<DirEnt>)>,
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
                Drive::Nbd { socket, export } => g.add_drive_nbd_ro(socket, export).map_err(gerr)?,
                Drive::File { path, format } => g.add_drive_file_ro(path, format.as_deref()).map_err(gerr)?,
            }
        }
        // launch 本身可能耗时数十秒，提前注册 canceller 以便 launch 期间也能响应 cancel
        *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = Some(g.canceller());
        if let Err(e) = g.launch() {
            *self.canceller.lock().unwrap_or_else(|e| e.into_inner()) = None;
            return Err(gerr(e));
        }

        let mut result = LaunchResult::default();
        // 识别失败不算错：没有可识别的操作系统时仍可按文件系统浏览
        let roots = g.inspect_os().unwrap_or_default();
        for root in roots {
            let s = |r: scrutator_guestfs::Result<Vec<u8>>| r.map(|v| String::from_utf8_lossy(&v).into_owned()).unwrap_or_default();
            let (major, minor) = g.inspect_get_version(&root).unwrap_or((0, 0));
            let os = OsInfo {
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
            };
            result.os.push(os);
        }
        for (dev, t) in g.list_filesystems().map_err(gerr)? {
            let fstype = String::from_utf8_lossy(&t).into_owned();
            let encrypted = fstype == "crypto_LUKS" || fstype == "BitLocker";
            let label = g.vfs_label(&dev).ok().filter(|l| !l.is_empty()).map(GuestBytes);
            let uuid = g.vfs_uuid(&dev).ok().filter(|u| !u.is_empty()).map(|u| String::from_utf8_lossy(&u).into_owned());
            let size = g.blockdev_getsize64(&dev).ok();
            self.fstypes.push((dev.clone(), fstype.clone()));
            result.filesystems.push(FsInfo {
                device: GuestBytes(dev),
                browsable: browsable(&fstype) && !encrypted,
                fstype,
                label,
                uuid,
                size,
                encrypted,
            });
        }
        self.g = Some(g);
        json(result)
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
        // 盘是以只读加入的（libguestfs 临时覆盖层，绝不写回原盘）。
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
