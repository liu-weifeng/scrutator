//! libguestfs 的最小安全绑定：只包 scrutator 用到的调用。
//!
//! - 带可选参数的调用和结构体字段访问在 `shim.c` 里，按真实头文件编译；
//! - 客户机返回的字符串一律按字节处理（`Vec<u8>`），不假定是 UTF-8；
//! - 一个 [`Handle`] 对应一个 appliance，不跨线程使用；唯一的例外是 [`Canceller`]，
//!   `guestfs_user_cancel` 按文档可以从别的线程调用。

use std::ffi::{CStr, CString};
use std::fmt;
use std::os::raw::{c_char, c_int, c_void};
use std::ptr;

#[allow(non_camel_case_types)]
#[repr(C)]
pub struct guestfs_h {
    _private: [u8; 0],
}
#[repr(C)]
struct DirentList {
    _private: [u8; 0],
}
#[repr(C)]
struct StatnsList {
    _private: [u8; 0],
}
#[repr(C)]
struct Statns {
    _private: [u8; 0],
}

/// 与 shim.c 的 `struct scr_stat` 一致
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct ScrStat {
    pub ino: i64,
    pub mode: i64,
    pub nlink: i64,
    pub uid: i64,
    pub gid: i64,
    pub size: i64,
    pub blocks: i64,
    pub atime_sec: i64,
    pub atime_nsec: i64,
    pub mtime_sec: i64,
    pub mtime_nsec: i64,
    pub ctime_sec: i64,
    pub ctime_nsec: i64,
}

type ErrorHandler = Option<unsafe extern "C" fn(*mut guestfs_h, *mut c_void, *const c_char)>;

extern "C" {
    fn guestfs_create() -> *mut guestfs_h;
    fn guestfs_close(g: *mut guestfs_h);
    fn guestfs_set_error_handler(g: *mut guestfs_h, cb: ErrorHandler, data: *mut c_void);
    fn guestfs_last_error(g: *mut guestfs_h) -> *const c_char;
    fn guestfs_last_errno(g: *mut guestfs_h) -> c_int;
    fn guestfs_set_memsize(g: *mut guestfs_h, memsize: c_int) -> c_int;
    fn guestfs_set_smp(g: *mut guestfs_h, smp: c_int) -> c_int;
    fn guestfs_set_tmpdir(g: *mut guestfs_h, tmpdir: *const c_char) -> c_int;
    fn guestfs_set_path(g: *mut guestfs_h, path: *const c_char) -> c_int;
    fn guestfs_set_backend(g: *mut guestfs_h, backend: *const c_char) -> c_int;
    fn guestfs_launch(g: *mut guestfs_h) -> c_int;
    fn guestfs_shutdown(g: *mut guestfs_h) -> c_int;
    fn guestfs_user_cancel(g: *mut guestfs_h) -> c_int;
    fn guestfs_inspect_os(g: *mut guestfs_h) -> *mut *mut c_char;
    fn guestfs_inspect_get_type(g: *mut guestfs_h, root: *const c_char) -> *mut c_char;
    fn guestfs_inspect_get_distro(g: *mut guestfs_h, root: *const c_char) -> *mut c_char;
    fn guestfs_inspect_get_product_name(g: *mut guestfs_h, root: *const c_char) -> *mut c_char;
    fn guestfs_inspect_get_hostname(g: *mut guestfs_h, root: *const c_char) -> *mut c_char;
    fn guestfs_inspect_get_major_version(g: *mut guestfs_h, root: *const c_char) -> c_int;
    fn guestfs_inspect_get_minor_version(g: *mut guestfs_h, root: *const c_char) -> c_int;
    fn guestfs_inspect_get_mountpoints(g: *mut guestfs_h, root: *const c_char) -> *mut *mut c_char;
    fn guestfs_inspect_get_drive_mappings(g: *mut guestfs_h, root: *const c_char) -> *mut *mut c_char;
    fn guestfs_list_filesystems(g: *mut guestfs_h) -> *mut *mut c_char;
    fn guestfs_vfs_label(g: *mut guestfs_h, mountable: *const c_char) -> *mut c_char;
    fn guestfs_vfs_uuid(g: *mut guestfs_h, mountable: *const c_char) -> *mut c_char;
    fn guestfs_blockdev_getsize64(g: *mut guestfs_h, device: *const c_char) -> i64;
    fn guestfs_mount_options(
        g: *mut guestfs_h,
        options: *const c_char,
        mountable: *const c_char,
        mountpoint: *const c_char,
    ) -> c_int;
    fn guestfs_umount_all(g: *mut guestfs_h) -> c_int;
    fn guestfs_sync(g: *mut guestfs_h) -> c_int;
    fn guestfs_drop_caches(g: *mut guestfs_h, what: c_int) -> c_int;
    fn guestfs_list_devices(g: *mut guestfs_h) -> *mut *mut c_char;
    fn guestfs_list_md_devices(g: *mut guestfs_h) -> *mut *mut c_char;
    fn guestfs_list_ldm_volumes(g: *mut guestfs_h) -> *mut *mut c_char;
    fn guestfs_vgs(g: *mut guestfs_h) -> *mut *mut c_char;
    fn guestfs_vg_activate_all(g: *mut guestfs_h, activate: c_int) -> c_int;
    fn guestfs_lvm_scan(g: *mut guestfs_h, activate: c_int) -> c_int;
    fn guestfs_blockdev_flushbufs(g: *mut guestfs_h, device: *const c_char) -> c_int;
    fn guestfs_blockdev_rereadpt(g: *mut guestfs_h, device: *const c_char) -> c_int;
    fn guestfs_device_index(g: *mut guestfs_h, device: *const c_char) -> c_int;
    fn guestfs_realpath(g: *mut guestfs_h, path: *const c_char) -> *mut c_char;
    fn guestfs_debug(g: *mut guestfs_h, subcmd: *const c_char, extraargs: *const *const c_char) -> *mut c_char;
    fn guestfs_readdir(g: *mut guestfs_h, dir: *const c_char) -> *mut DirentList;
    fn guestfs_free_dirent_list(l: *mut DirentList);
    fn guestfs_lstatns(g: *mut guestfs_h, path: *const c_char) -> *mut Statns;
    fn guestfs_free_statns(s: *mut Statns);
    fn guestfs_lstatnslist(g: *mut guestfs_h, path: *const c_char, names: *const *const c_char) -> *mut StatnsList;
    fn guestfs_free_statns_list(l: *mut StatnsList);
    fn guestfs_readlink(g: *mut guestfs_h, path: *const c_char) -> *mut c_char;
    fn guestfs_pread(
        g: *mut guestfs_h,
        path: *const c_char,
        count: c_int,
        offset: i64,
        size_r: *mut libc::size_t,
    ) -> *mut c_char;
    fn guestfs_download(g: *mut guestfs_h, remote: *const c_char, local: *const c_char) -> c_int;
    fn guestfs_checksum(g: *mut guestfs_h, kind: *const c_char, path: *const c_char) -> *mut c_char;

    fn scr_add_drive(
        g: *mut guestfs_h,
        filename: *const c_char,
        format: *const c_char,
        protocol: *const c_char,
        server: *const c_char,
        readonly: c_int,
    ) -> c_int;
    fn scr_tar_out(g: *mut guestfs_h, dir: *const c_char, tarfile: *const c_char, compress: *const c_char) -> c_int;
    fn scr_statns_get(s: *const Statns, out: *mut ScrStat);
    fn scr_statns_list_len(l: *const StatnsList) -> u32;
    fn scr_statns_list_get(l: *const StatnsList, i: u32, out: *mut ScrStat);
    fn scr_dirent_list_len(l: *const DirentList) -> u32;
    fn scr_dirent_ino(l: *const DirentList, i: u32) -> i64;
    fn scr_dirent_ftyp(l: *const DirentList, i: u32) -> c_char;
    fn scr_dirent_name(l: *const DirentList, i: u32) -> *const c_char;
}

/// libguestfs 调用失败。
#[derive(Clone, Debug)]
pub struct Error {
    pub errno: i32,
    pub message: String,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (errno {})", self.message, self.errno)
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

fn cstring(b: &[u8]) -> Result<CString> {
    CString::new(b.to_vec()).map_err(|_| Error { errno: libc::EINVAL, message: "string contains a NUL byte".into() })
}

/// 读出并释放一个 libguestfs 分配的字符串
unsafe fn take_string(p: *mut c_char) -> Vec<u8> {
    let v = CStr::from_ptr(p).to_bytes().to_vec();
    libc::free(p as *mut c_void);
    v
}

/// 读出并释放一个以 NULL 结尾的字符串数组
unsafe fn take_strings(p: *mut *mut c_char) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut i = 0;
    loop {
        let s = *p.add(i);
        if s.is_null() {
            break;
        }
        out.push(take_string(s));
        i += 1;
    }
    libc::free(p as *mut c_void);
    out
}

/// 键值成对的数组（libguestfs 的 hash 返回值）
fn pairs(v: Vec<Vec<u8>>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out = Vec::with_capacity(v.len() / 2);
    let mut it = v.into_iter();
    while let (Some(k), Some(val)) = (it.next(), it.next()) {
        out.push((k, val));
    }
    out
}

/// 一条目录项
#[derive(Clone, Debug)]
pub struct DirEnt {
    pub ino: i64,
    /// readdir 的类型字符：`b` `c` `d` `f` `l` `r` `s` `u` `?`
    pub ftyp: u8,
    pub name: Vec<u8>,
}

/// 一个 libguestfs 句柄。
pub struct Handle {
    g: *mut guestfs_h,
}

/// 从别的线程打断正在执行的长操作（下载、打包）。
///
/// 只能在对应的 [`Handle`] 关闭之前使用：调用方要保证先撤掉 Canceller 再关句柄。
#[derive(Clone, Copy)]
pub struct Canceller {
    g: *mut guestfs_h,
}

// guestfs_user_cancel 是线程安全的（libguestfs 文档）
unsafe impl Send for Canceller {}
unsafe impl Sync for Canceller {}

impl Canceller {
    pub fn cancel(&self) {
        unsafe {
            guestfs_user_cancel(self.g);
        }
    }
}

impl Handle {
    pub fn new() -> Result<Handle> {
        let g = unsafe { guestfs_create() };
        if g.is_null() {
            return Err(Error { errno: libc::ENOMEM, message: "guestfs_create failed".into() });
        }
        // 错误由调用方取 last_error 报告，不让 libguestfs 自己往 stderr 打
        unsafe { guestfs_set_error_handler(g, None, ptr::null_mut()) };
        Ok(Handle { g })
    }

    fn err(&self) -> Error {
        unsafe {
            let p = guestfs_last_error(self.g);
            let message = if p.is_null() {
                "unknown libguestfs error".to_string()
            } else {
                CStr::from_ptr(p).to_string_lossy().into_owned()
            };
            Error { errno: guestfs_last_errno(self.g), message }
        }
    }

    fn check(&self, r: c_int) -> Result<()> {
        if r == -1 {
            Err(self.err())
        } else {
            Ok(())
        }
    }

    fn string(&self, p: *mut c_char) -> Result<Vec<u8>> {
        if p.is_null() {
            Err(self.err())
        } else {
            Ok(unsafe { take_string(p) })
        }
    }

    fn strings(&self, p: *mut *mut c_char) -> Result<Vec<Vec<u8>>> {
        if p.is_null() {
            Err(self.err())
        } else {
            Ok(unsafe { take_strings(p) })
        }
    }

    pub fn canceller(&self) -> Canceller {
        Canceller { g: self.g }
    }

    pub fn set_memsize(&self, mb: u32) -> Result<()> {
        self.check(unsafe { guestfs_set_memsize(self.g, mb as c_int) })
    }

    pub fn set_smp(&self, n: u32) -> Result<()> {
        self.check(unsafe { guestfs_set_smp(self.g, n as c_int) })
    }

    pub fn set_tmpdir(&self, dir: &str) -> Result<()> {
        let d = cstring(dir.as_bytes())?;
        self.check(unsafe { guestfs_set_tmpdir(self.g, d.as_ptr()) })
    }

    pub fn set_path(&self, dir: &str) -> Result<()> {
        let d = cstring(dir.as_bytes())?;
        self.check(unsafe { guestfs_set_path(self.g, d.as_ptr()) })
    }

    pub fn set_backend(&self, backend: &str) -> Result<()> {
        let b = cstring(backend.as_bytes())?;
        self.check(unsafe { guestfs_set_backend(self.g, b.as_ptr()) })
    }

    /// 加入一个 NBD 导出。只读盘由 libguestfs 叠一层临时覆盖层，
    /// 挂载时文件系统重放日志的写只进覆盖层；可写盘的写直接发给导出那一侧。
    pub fn add_drive_nbd(&self, socket: &str, export: &str, writable: bool) -> Result<()> {
        let name = cstring(export.as_bytes())?;
        let server = cstring(format!("unix:{socket}").as_bytes())?;
        let fmt = cstring(b"raw")?;
        let proto = cstring(b"nbd")?;
        let ro = c_int::from(!writable);
        self.check(unsafe { scr_add_drive(self.g, name.as_ptr(), fmt.as_ptr(), proto.as_ptr(), server.as_ptr(), ro) })
    }

    /// 只读加入一个镜像文件。`format` 不给时由 libguestfs 探测（不建议用于不可信镜像）。
    pub fn add_drive_file_ro(&self, path: &str, format: Option<&str>) -> Result<()> {
        let p = cstring(path.as_bytes())?;
        let f = format.map(|f| cstring(f.as_bytes())).transpose()?;
        let fp = f.as_ref().map(|c| c.as_ptr()).unwrap_or(ptr::null());
        self.check(unsafe { scr_add_drive(self.g, p.as_ptr(), fp, ptr::null(), ptr::null(), 1) })
    }

    pub fn launch(&self) -> Result<()> {
        self.check(unsafe { guestfs_launch(self.g) })
    }

    pub fn shutdown(&self) -> Result<()> {
        self.check(unsafe { guestfs_shutdown(self.g) })
    }

    pub fn inspect_os(&self) -> Result<Vec<Vec<u8>>> {
        self.strings(unsafe { guestfs_inspect_os(self.g) })
    }

    fn root_string(
        &self,
        f: unsafe extern "C" fn(*mut guestfs_h, *const c_char) -> *mut c_char,
        root: &[u8],
    ) -> Result<Vec<u8>> {
        let r = cstring(root)?;
        self.string(unsafe { f(self.g, r.as_ptr()) })
    }

    pub fn inspect_get_type(&self, root: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_inspect_get_type, root)
    }

    pub fn inspect_get_distro(&self, root: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_inspect_get_distro, root)
    }

    pub fn inspect_get_product_name(&self, root: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_inspect_get_product_name, root)
    }

    pub fn inspect_get_hostname(&self, root: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_inspect_get_hostname, root)
    }

    pub fn inspect_get_version(&self, root: &[u8]) -> Result<(i32, i32)> {
        let r = cstring(root)?;
        let major = unsafe { guestfs_inspect_get_major_version(self.g, r.as_ptr()) };
        if major == -1 {
            return Err(self.err());
        }
        let minor = unsafe { guestfs_inspect_get_minor_version(self.g, r.as_ptr()) };
        if minor == -1 {
            return Err(self.err());
        }
        Ok((major, minor))
    }

    pub fn inspect_get_mountpoints(&self, root: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let r = cstring(root)?;
        self.strings(unsafe { guestfs_inspect_get_mountpoints(self.g, r.as_ptr()) }).map(pairs)
    }

    pub fn inspect_get_drive_mappings(&self, root: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let r = cstring(root)?;
        self.strings(unsafe { guestfs_inspect_get_drive_mappings(self.g, r.as_ptr()) }).map(pairs)
    }

    /// (文件系统, 类型) 列表
    pub fn list_filesystems(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.strings(unsafe { guestfs_list_filesystems(self.g) }).map(pairs)
    }

    pub fn vfs_label(&self, fs: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_vfs_label, fs)
    }

    pub fn vfs_uuid(&self, fs: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_vfs_uuid, fs)
    }

    pub fn blockdev_getsize64(&self, dev: &[u8]) -> Result<u64> {
        let d = cstring(dev)?;
        let r = unsafe { guestfs_blockdev_getsize64(self.g, d.as_ptr()) };
        if r < 0 {
            Err(self.err())
        } else {
            Ok(r as u64)
        }
    }

    pub fn mount_options(&self, options: &str, fs: &[u8], mountpoint: &[u8]) -> Result<()> {
        let o = cstring(options.as_bytes())?;
        let f = cstring(fs)?;
        let m = cstring(mountpoint)?;
        self.check(unsafe { guestfs_mount_options(self.g, o.as_ptr(), f.as_ptr(), m.as_ptr()) })
    }

    pub fn umount_all(&self) -> Result<()> {
        self.check(unsafe { guestfs_umount_all(self.g) })
    }

    pub fn sync(&self) -> Result<()> {
        self.check(unsafe { guestfs_sync(self.g) })
    }

    /// 丢掉 appliance 的页缓存、目录项和 inode 缓存
    pub fn drop_caches(&self) -> Result<()> {
        self.check(unsafe { guestfs_drop_caches(self.g, 3) })
    }

    /// 加入的整块盘，不含 appliance 自己的
    pub fn list_devices(&self) -> Result<Vec<Vec<u8>>> {
        self.strings(unsafe { guestfs_list_devices(self.g) })
    }

    pub fn list_md_devices(&self) -> Result<Vec<Vec<u8>>> {
        self.strings(unsafe { guestfs_list_md_devices(self.g) })
    }

    /// Windows 动态卷；appliance 不支持时报错
    pub fn list_ldm_volumes(&self) -> Result<Vec<Vec<u8>>> {
        self.strings(unsafe { guestfs_list_ldm_volumes(self.g) })
    }

    pub fn vgs(&self) -> Result<Vec<Vec<u8>>> {
        self.strings(unsafe { guestfs_vgs(self.g) })
    }

    pub fn vg_activate_all(&self, on: bool) -> Result<()> {
        self.check(unsafe { guestfs_vg_activate_all(self.g, c_int::from(on)) })
    }

    /// 重新扫描 LVM 的物理卷，不激活
    pub fn lvm_scan(&self) -> Result<()> {
        self.check(unsafe { guestfs_lvm_scan(self.g, 0) })
    }

    pub fn blockdev_flushbufs(&self, dev: &[u8]) -> Result<()> {
        let d = cstring(dev)?;
        self.check(unsafe { guestfs_blockdev_flushbufs(self.g, d.as_ptr()) })
    }

    pub fn blockdev_rereadpt(&self, dev: &[u8]) -> Result<()> {
        let d = cstring(dev)?;
        self.check(unsafe { guestfs_blockdev_rereadpt(self.g, d.as_ptr()) })
    }

    /// 整块盘是第几块（按加入的顺序）
    pub fn device_index(&self, dev: &[u8]) -> Result<usize> {
        let d = cstring(dev)?;
        let r = unsafe { guestfs_device_index(self.g, d.as_ptr()) };
        if r < 0 {
            Err(self.err())
        } else {
            Ok(r as usize)
        }
    }

    /// 展开全部符号链接后的路径，始终在客户机的根之内
    pub fn realpath(&self, path: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_realpath, path)
    }

    /// 在 appliance 里（不是客户机的根里）执行一段 shell。没有对应 API 的查询才用它，
    /// 拼进来的客户机字节必须先加引号。
    pub fn appliance_sh(&self, script: &[u8]) -> Result<Vec<u8>> {
        let sub = cstring(b"sh")?;
        let s = cstring(script)?;
        let args = [s.as_ptr(), ptr::null()];
        self.string(unsafe { guestfs_debug(self.g, sub.as_ptr(), args.as_ptr()) })
    }

    pub fn readdir(&self, dir: &[u8]) -> Result<Vec<DirEnt>> {
        let d = cstring(dir)?;
        let l = unsafe { guestfs_readdir(self.g, d.as_ptr()) };
        if l.is_null() {
            return Err(self.err());
        }
        let mut out = Vec::new();
        unsafe {
            let n = scr_dirent_list_len(l);
            out.reserve(n as usize);
            for i in 0..n {
                out.push(DirEnt {
                    ino: scr_dirent_ino(l, i),
                    ftyp: scr_dirent_ftyp(l, i) as u8,
                    name: CStr::from_ptr(scr_dirent_name(l, i)).to_bytes().to_vec(),
                });
            }
            guestfs_free_dirent_list(l);
        }
        Ok(out)
    }

    pub fn lstatns(&self, path: &[u8]) -> Result<ScrStat> {
        let p = cstring(path)?;
        let s = unsafe { guestfs_lstatns(self.g, p.as_ptr()) };
        if s.is_null() {
            return Err(self.err());
        }
        let mut out = ScrStat::default();
        unsafe {
            scr_statns_get(s, &mut out);
            guestfs_free_statns(s);
        }
        Ok(out)
    }

    /// 一次取一个目录下多个名字的属性；结果与 `names` 一一对应。
    /// 某个名字取不到时，libguestfs 在对应位置填 `ino == -1`。
    pub fn lstatnslist(&self, dir: &[u8], names: &[&[u8]]) -> Result<Vec<ScrStat>> {
        let d = cstring(dir)?;
        let owned: Vec<CString> = names.iter().map(|n| cstring(n)).collect::<Result<_>>()?;
        let mut ptrs: Vec<*const c_char> = owned.iter().map(|c| c.as_ptr()).collect();
        ptrs.push(ptr::null());
        let l = unsafe { guestfs_lstatnslist(self.g, d.as_ptr(), ptrs.as_ptr()) };
        if l.is_null() {
            return Err(self.err());
        }
        let mut out = Vec::new();
        unsafe {
            let n = scr_statns_list_len(l);
            for i in 0..n {
                let mut s = ScrStat::default();
                scr_statns_list_get(l, i, &mut s);
                out.push(s);
            }
            guestfs_free_statns_list(l);
        }
        Ok(out)
    }

    pub fn readlink(&self, path: &[u8]) -> Result<Vec<u8>> {
        self.root_string(guestfs_readlink, path)
    }

    /// 读一段，`count` 不要超过 2 MiB（libguestfs 协议的消息上限）
    pub fn pread(&self, path: &[u8], count: u32, offset: u64) -> Result<Vec<u8>> {
        let p = cstring(path)?;
        let mut size: libc::size_t = 0;
        let r = unsafe { guestfs_pread(self.g, p.as_ptr(), count as c_int, offset as i64, &mut size) };
        if r.is_null() {
            return Err(self.err());
        }
        let v = unsafe { std::slice::from_raw_parts(r as *const u8, size).to_vec() };
        unsafe { libc::free(r as *mut c_void) };
        Ok(v)
    }

    /// 把客户机里的文件写到宿主机路径 `local`（可以是命名管道）
    pub fn download(&self, remote: &[u8], local: &str) -> Result<()> {
        let r = cstring(remote)?;
        let l = cstring(local.as_bytes())?;
        self.check(unsafe { guestfs_download(self.g, r.as_ptr(), l.as_ptr()) })
    }

    /// 把目录打成 tar 写到宿主机路径 `local`；保留数字属主、扩展属性和 ACL
    pub fn tar_out(&self, dir: &[u8], local: &str, compress: Option<&str>) -> Result<()> {
        let d = cstring(dir)?;
        let l = cstring(local.as_bytes())?;
        let c = compress.map(|c| cstring(c.as_bytes())).transpose()?;
        let cp = c.as_ref().map(|c| c.as_ptr()).unwrap_or(ptr::null());
        self.check(unsafe { scr_tar_out(self.g, d.as_ptr(), l.as_ptr(), cp) })
    }

    pub fn checksum(&self, kind: &str, path: &[u8]) -> Result<String> {
        let k = cstring(kind.as_bytes())?;
        let p = cstring(path)?;
        self.string(unsafe { guestfs_checksum(self.g, k.as_ptr(), p.as_ptr()) })
            .map(|v| String::from_utf8_lossy(&v).into_owned())
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        unsafe { guestfs_close(self.g) };
    }
}

#[cfg(test)]
mod tests {
    use super::pairs;

    #[test]
    fn pairs_drop_odd_tail() {
        let v = vec![b"a".to_vec(), b"1".to_vec(), b"b".to_vec(), b"2".to_vec(), b"c".to_vec()];
        let p = pairs(v);
        assert_eq!(p.len(), 2);
        assert_eq!(p[1], (b"b".to_vec(), b"2".to_vec()));
    }
}
