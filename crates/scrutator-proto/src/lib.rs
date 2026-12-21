//! scrutatord 与工作进程之间的协议，以及对外接口里共用的类型。
//!
//! 工作进程协议：一行一个 JSON。守护进程写 [`Request`] 到工作进程的标准输入，工作进程按顺序处理，
//! 每个请求回一行 [`Response`] 到标准输出。`cancel` 不回应答：它打断正在执行的请求，
//! 被打断的请求以错误码 `cancelled` 结束。
//!
//! 客户机里的文件名和路径是任意字节，不一定是 UTF-8，统一用 [`GuestBytes`] 传递。

use std::fmt;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use serde::de::Deserializer;
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Serialize};

/// 来自客户机的字节串（文件名、路径、设备名）。
///
/// JSON 表示：是合法 UTF-8 时就是普通字符串；否则是 `{"b64": "<base64>"}`。
/// 两种写法都可以作为输入。显示时必须转义，绝不能当成宿主机路径使用。
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct GuestBytes(pub Vec<u8>);

impl GuestBytes {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// 只用于日志和审计：不是 UTF-8 的部分按替换字符显示
    pub fn lossy(&self) -> String {
        String::from_utf8_lossy(&self.0).into_owned()
    }
}

impl From<&str> for GuestBytes {
    fn from(s: &str) -> Self {
        GuestBytes(s.as_bytes().to_vec())
    }
}

impl From<Vec<u8>> for GuestBytes {
    fn from(v: Vec<u8>) -> Self {
        GuestBytes(v)
    }
}

impl fmt::Debug for GuestBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.lossy())
    }
}

impl Serialize for GuestBytes {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match std::str::from_utf8(&self.0) {
            Ok(text) => s.serialize_str(text),
            Err(_) => {
                let mut m = s.serialize_map(Some(1))?;
                m.serialize_entry("b64", &B64.encode(&self.0))?;
                m.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for GuestBytes {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Text(String),
            Encoded { b64: String },
        }
        match Repr::deserialize(d)? {
            Repr::Text(t) => Ok(GuestBytes(t.into_bytes())),
            Repr::Encoded { b64 } => B64
                .decode(b64.as_bytes())
                .map(GuestBytes)
                .map_err(serde::de::Error::custom),
        }
    }
}

/// 交给 libguestfs 的一块盘。
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Drive {
    /// NBD 导出，经 Unix 套接字
    Nbd {
        socket: String,
        #[serde(default)]
        export: String,
        /// 可写加入：写由导出那一侧的写吸收层接住，会话里才能不重启就换时间点
        #[serde(default)]
        writable: bool,
    },
    /// 本机的镜像文件
    File {
        path: String,
        #[serde(default)]
        format: Option<String>,
    },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LaunchReq {
    pub drives: Vec<Drive>,
    #[serde(default)]
    pub memsize_mb: Option<u32>,
    #[serde(default)]
    pub smp: Option<u32>,
    /// 临时目录：只读盘的写吸收层（libguestfs 的覆盖层）落在这里
    #[serde(default)]
    pub tmpdir: Option<String>,
    /// 固定 appliance 所在目录（libguestfs 的 path）
    #[serde(default)]
    pub appliance_path: Option<String>,
    #[serde(default)]
    pub backend: Option<String>,
    /// 不做操作系统识别（`inspect_os` 及其后的版本、主机名、挂载点等），结果里 `os` 为空。
    /// 只按文件系统浏览时用不上这些结果，省下的是打开和换点时的识别时间。
    #[serde(default)]
    pub skip_os_inspect: bool,
}

/// 工作进程能做的事。
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Launch(LaunchReq),
    /// 挂载一个文件系统（同一时刻只挂一个）
    Mount { fs: GuestBytes },
    List { fs: GuestBytes, dir: GuestBytes, offset: u64, limit: u32 },
    Stat { fs: GuestBytes, path: GuestBytes },
    Read { fs: GuestBytes, path: GuestBytes, offset: u64, len: u32 },
    /// 把文件内容写到宿主机上的 `out`（守护进程建的命名管道）
    Download { fs: GuestBytes, path: GuestBytes, out: String },
    /// 把目录打成 tar 写到 `out`
    TarOut { fs: GuestBytes, dir: GuestBytes, out: String, #[serde(default)] compress: Option<String> },
    Checksum { fs: GuestBytes, path: GuestBytes, kind: String },
    /// 换时间点之前：卸载全部文件系统、停用卷组、把缓存写完
    Suspend,
    /// 换时间点之后：丢掉缓存、重读分区表、重新扫描卷组和文件系统，应答是 [`ResumeResult`]
    Resume,
    /// 文件内容、inode 和父目录占用的整盘范围，应答是 [`BlocksResult`]
    Blocks { fs: GuestBytes, path: GuestBytes },
    Shutdown,
    Cancel,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Request {
    pub id: u64,
    #[serde(flatten)]
    pub op: Op,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerError {
    /// `not_found`、`invalid`、`cancelled`、`not_launched`、`unsupported`、`guestfs`
    pub code: String,
    #[serde(default)]
    pub errno: i32,
    pub message: String,
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    Ok { result: serde_json::Value },
    Err { error: WorkerError },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Response {
    pub id: u64,
    #[serde(flatten)]
    pub outcome: Outcome,
}

/// 识别出的一个操作系统。
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct OsInfo {
    pub root: GuestBytes,
    pub os_type: String,
    pub distro: String,
    pub product: String,
    pub major: i32,
    pub minor: i32,
    pub hostname: String,
    /// 挂载点 → 文件系统设备，如 `/` → `/dev/sda2`
    pub mountpoints: Vec<(GuestBytes, GuestBytes)>,
    /// Windows 盘符 → 文件系统设备，如 `C` → `/dev/sda2`
    pub drive_letters: Vec<(String, GuestBytes)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct FsInfo {
    /// 文件系统的标识（appliance 里的设备名），后续请求用它指定文件系统
    pub device: GuestBytes,
    pub fstype: String,
    pub label: Option<GuestBytes>,
    pub uuid: Option<String>,
    pub size: Option<u64>,
    /// 加密卷（LUKS、BitLocker），本版不能打开
    pub encrypted: bool,
    /// 能挂载浏览（swap、加密卷、未知类型为 false）
    pub browsable: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct LaunchResult {
    pub os: Vec<OsInfo>,
    pub filesystems: Vec<FsInfo>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResumeResult {
    /// 文件系统的组成没有变时不重新识别操作系统，为 None
    pub os: Option<Vec<OsInfo>>,
    pub filesystems: Vec<FsInfo>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct BlockRange {
    /// 第几块盘（按 launch 时的顺序）
    pub drive: usize,
    pub offset: u64,
    pub length: u64,
    /// `data`、`inode`、`dir`
    pub kind: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct BlocksResult {
    pub ranges: Vec<BlockRange>,
    /// 取不到的部分（如 inode 的位置），原样给用户看
    pub notes: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MountResult {
    /// `normal`：只读挂载，允许日志重放（重放的写进覆盖层）；
    /// `no_replay`：日志重放失败后不重放挂载，看到的可能是日志提交前的旧元数据
    pub mode: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Stat {
    pub ino: i64,
    /// `file` `dir` `symlink` `block` `char` `fifo` `socket` `unknown`
    pub ftype: String,
    /// 权限位（含 setuid/setgid/sticky），不含类型
    pub perm: u32,
    pub nlink: i64,
    pub uid: i64,
    pub gid: i64,
    pub size: i64,
    pub blocks: i64,
    pub atime: i64,
    pub mtime: i64,
    pub mtime_nsec: i64,
    pub ctime: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub name: GuestBytes,
    pub stat: Option<Stat>,
    /// 目录项里的类型，取属性失败时仍可用
    pub ftype: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ListResult {
    pub total: u64,
    pub entries: Vec<Entry>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StatResult {
    pub stat: Stat,
    pub link_target: Option<GuestBytes>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReadResult {
    /// base64
    pub data: String,
    pub eof: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChecksumResult {
    pub value: String,
}

/// stat 的 st_mode 转成类型名
pub fn ftype_of_mode(mode: i64) -> &'static str {
    match mode & 0o170000 {
        0o100000 => "file",
        0o040000 => "dir",
        0o120000 => "symlink",
        0o060000 => "block",
        0o020000 => "char",
        0o010000 => "fifo",
        0o140000 => "socket",
        _ => "unknown",
    }
}

/// readdir 的类型字符转成类型名
pub fn ftype_of_dirent(c: u8) -> &'static str {
    match c {
        b'r' => "file",
        b'd' => "dir",
        b'l' => "symlink",
        b'b' => "block",
        b'c' => "char",
        b'f' => "fifo",
        b's' => "socket",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guest_bytes_round_trip() {
        let utf8 = GuestBytes::from("目录/a.txt");
        assert_eq!(serde_json::to_string(&utf8).unwrap(), "\"目录/a.txt\"");
        let raw = GuestBytes(vec![b'a', 0xff, b'b']);
        let s = serde_json::to_string(&raw).unwrap();
        assert_eq!(s, "{\"b64\":\"Yf9i\"}");
        let back: GuestBytes = serde_json::from_str(&s).unwrap();
        assert_eq!(back, raw);
        let back: GuestBytes = serde_json::from_str("\"x\"").unwrap();
        assert_eq!(back.0, b"x");
    }

    #[test]
    fn launch_skip_os_inspect_defaults_off() {
        // 旧调用方不带这一项：照常识别
        let r: Request = serde_json::from_str(r#"{"id":1,"op":"launch","drives":[]}"#).unwrap();
        let Op::Launch(l) = r.op else { panic!("not launch") };
        assert!(!l.skip_os_inspect);
        let r: Request = serde_json::from_str(r#"{"id":1,"op":"launch","drives":[],"skip_os_inspect":true}"#).unwrap();
        let Op::Launch(l) = r.op else { panic!("not launch") };
        assert!(l.skip_os_inspect);
    }

    #[test]
    fn request_wire_format() {
        let r = Request { id: 7, op: Op::Mount { fs: "/dev/sda1".into() } };
        let s = serde_json::to_string(&r).unwrap();
        assert_eq!(s, "{\"id\":7,\"op\":\"mount\",\"fs\":\"/dev/sda1\"}");
        let back: Request = serde_json::from_str(&s).unwrap();
        assert!(matches!(back.op, Op::Mount { .. }));
        let c: Request = serde_json::from_str("{\"id\":0,\"op\":\"cancel\"}").unwrap();
        assert!(matches!(c.op, Op::Cancel));
        let s = serde_json::to_string(&Request { id: 2, op: Op::Suspend }).unwrap();
        assert_eq!(s, "{\"id\":2,\"op\":\"suspend\"}");
        let l: Request = serde_json::from_str(
            "{\"id\":1,\"op\":\"launch\",\"drives\":[{\"kind\":\"nbd\",\"socket\":\"/run/x\"}]}",
        )
        .unwrap();
        match l.op {
            Op::Launch(req) => {
                assert!(matches!(&req.drives[0], Drive::Nbd { export, writable: false, .. } if export.is_empty()))
            }
            _ => panic!(),
        }
    }

    #[test]
    fn response_wire_format() {
        let r = Response { id: 3, outcome: Outcome::Ok { result: serde_json::json!({"mode":"normal"}) } };
        assert_eq!(
            serde_json::to_string(&r).unwrap(),
            "{\"id\":3,\"status\":\"ok\",\"result\":{\"mode\":\"normal\"}}"
        );
    }

    #[test]
    fn mode_types() {
        assert_eq!(ftype_of_mode(0o100644), "file");
        assert_eq!(ftype_of_mode(0o040755), "dir");
        assert_eq!(ftype_of_mode(0o120777), "symlink");
        assert_eq!(ftype_of_dirent(b'd'), "dir");
    }
}
