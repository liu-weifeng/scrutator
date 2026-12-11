//! 下载：一次性令牌，数据经命名管道从工作进程流出，直接写进 HTTP 响应。
//!
//! 三种形式：单个普通文件原样；单个目录由 appliance 打成 tar（可压缩，保留属主、扩展属性和 ACL）；
//! 多个普通文件由守护进程拼成 tar。目录与文件混选、多个目录本版不支持。

use std::collections::HashMap;
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use scrutator_proto::{GuestBytes, Op, Stat, StatResult};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;

use crate::app::App;
use crate::error::{ApiError, ApiResult};
use crate::session::{now_s, random_hex, Runtime, Session};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    /// 单个文件原样；选了目录或多个文件时按 tar
    #[default]
    Auto,
    Tar,
    TarGz,
}

#[derive(Clone, Debug, Deserialize)]
pub struct DownloadReq {
    pub fs: GuestBytes,
    pub items: Vec<GuestBytes>,
    #[serde(default)]
    pub format: Format,
}

/// 创建令牌时已经核对过的下载内容
#[derive(Clone, Debug)]
pub enum Plan {
    File { path: GuestBytes, size: u64 },
    Dir { path: GuestBytes, compress: Option<String> },
    Files { items: Vec<(GuestBytes, Stat)> },
}

#[derive(Clone, Debug)]
pub struct Token {
    pub session: String,
    pub fs: GuestBytes,
    pub plan: Plan,
    pub filename: String,
    pub expires: u64,
    pub actor: String,
}

#[derive(Default)]
pub struct Tokens {
    map: std::sync::Mutex<HashMap<String, Token>>,
}

impl Tokens {
    pub fn insert(&self, t: Token) -> String {
        let id = random_hex(24);
        self.map.lock().unwrap_or_else(|e| e.into_inner()).insert(id.clone(), t);
        id
    }

    /// 取出即作废
    pub fn take(&self, id: &str) -> Option<Token> {
        let t = self.map.lock().unwrap_or_else(|e| e.into_inner()).remove(id)?;
        if t.expires < now_s() {
            None
        } else {
            Some(t)
        }
    }

    pub fn expire(&self) {
        let now = now_s();
        self.map.lock().unwrap_or_else(|e| e.into_inner()).retain(|_, t| t.expires >= now);
    }

    pub fn drop_session(&self, session: &str) {
        self.map.lock().unwrap_or_else(|e| e.into_inner()).retain(|_, t| t.session != session);
    }
}

fn basename(p: &[u8]) -> &[u8] {
    let trimmed = p.strip_suffix(b"/").unwrap_or(p);
    match trimmed.iter().rposition(|&b| b == b'/') {
        Some(i) => &trimmed[i + 1..],
        None => trimmed,
    }
}

/// 校验客户机路径：必须以 `/` 开头、不含 NUL 且不含 `..` 路径穿越成分
fn validate_guest_path(p: &[u8]) -> ApiResult<()> {
    if p.is_empty() || p[0] != b'/' {
        return Err(ApiError::bad_request("guest path must be absolute (start with '/')"));
    }
    if p.contains(&0) {
        return Err(ApiError::bad_request("guest path must not contain NUL bytes"));
    }
    if p.split(|&b| b == b'/').any(|seg| seg == b"..") {
        return Err(ApiError::bad_request("guest path must not contain '..' components"));
    }
    Ok(())
}

/// 核对选中的内容，定下下载形式和文件名
pub async fn plan(app: &App, sess: &Session, req: &DownloadReq) -> ApiResult<(Plan, String)> {
    if req.items.is_empty() {
        return Err(ApiError::bad_request("no items"));
    }
    if req.items.len() > 10_000 {
        return Err(ApiError::bad_request("at most 10000 items"));
    }
    for p in &req.items {
        validate_guest_path(p.as_bytes())?;
    }
    let mut stats = Vec::new();
    {
        let mut rt = sess.rt.lock().await;
        for p in &req.items {
            let v = sess.call_locked(&app.cfg, &mut rt, Op::Stat { fs: req.fs.clone(), path: p.clone() }).await?;
            let s: StatResult = serde_json::from_value(v).map_err(|e| ApiError::internal(e.to_string()))?;
            stats.push((p.clone(), s.stat));
        }
    }
    let name = |p: &GuestBytes| {
        let b = basename(p.as_bytes());
        if b.is_empty() {
            "root".to_string()
        } else {
            String::from_utf8_lossy(b).into_owned()
        }
    };
    let dirs = stats.iter().filter(|(_, s)| s.ftype == "dir").count();
    let files = stats.iter().filter(|(_, s)| s.ftype == "file").count();
    if dirs + files != stats.len() {
        return Err(ApiError::bad_request("only regular files and directories can be downloaded"));
    }
    if dirs > 0 && stats.len() > 1 {
        return Err(ApiError::bad_request("select one directory, or one or more files"));
    }
    if dirs == 1 {
        let (p, _) = &stats[0];
        let compress = (req.format == Format::TarGz).then(|| "gzip".to_string());
        let ext = if compress.is_some() { "tar.gz" } else { "tar" };
        return Ok((Plan::Dir { path: p.clone(), compress }, format!("{}.{ext}", name(p))));
    }
    if stats.len() == 1 && req.format == Format::Auto {
        let (p, s) = &stats[0];
        return Ok((Plan::File { path: p.clone(), size: s.size.max(0) as u64 }, name(p)));
    }
    if req.format == Format::TarGz {
        return Err(ApiError::bad_request("tar_gz is only offered for a directory"));
    }
    let filename = if stats.len() == 1 { format!("{}.tar", name(&stats[0].0)) } else { "files.tar".to_string() };
    Ok((Plan::Files { items: stats }, filename))
}

/// `Content-Disposition`，文件名按 RFC 5987 编码
fn disposition(filename: &str) -> HeaderValue {
    let mut enc = String::new();
    for b in filename.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            enc.push(b as char);
        } else {
            enc.push_str(&format!("%{b:02X}"));
        }
    }
    let ascii: String = filename.chars().map(|c| if c.is_ascii_graphic() && c != '"' && c != '\\' { c } else { '_' }).collect();
    HeaderValue::from_str(&format!("attachment; filename=\"{ascii}\"; filename*=UTF-8''{enc}"))
        .unwrap_or_else(|_| HeaderValue::from_static("attachment"))
}

type Tx = mpsc::Sender<Result<Bytes, io::Error>>;

fn make_fifo(dir: &Path) -> io::Result<PathBuf> {
    let p = dir.join(format!("fifo-{}", random_hex(8)));
    let c = std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).map_err(|_| io::Error::other("bad fifo path"))?;
    if unsafe { libc::mkfifo(c.as_ptr(), 0o600) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(p)
}

/// 让工作进程把数据写进命名管道，同时把管道里的数据转发给 `tx`。返回转发的字节数。
///
/// 管道两端都由守护进程先打开（读端，再加一个"保活"写端），这样工作进程打开管道不会阻塞；
/// 工作进程的请求结束后才关掉保活写端，读端随之读到结束——请求在打开管道之前就失败时也不会卡住。
async fn pipe_op(
    sess: &Session,
    rt: &mut Runtime,
    make_op: impl FnOnce(String) -> Op,
    tx: &Tx,
) -> Result<u64, ApiError> {
    let fifo = make_fifo(&sess.dir).map_err(|e| ApiError::internal(format!("mkfifo: {e}")))?;
    let reader = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&fifo)
        .map_err(|e| ApiError::internal(format!("open fifo: {e}")))?;
    let keeper = std::fs::OpenOptions::new().write(true).open(&fifo).map_err(|e| ApiError::internal(format!("open fifo: {e}")))?;
    // 读端改回阻塞模式（读在 tokio 的阻塞线程池里做）
    unsafe {
        let fd = std::os::unix::io::AsRawFd::as_raw_fd(&reader);
        let fl = libc::fcntl(fd, libc::F_GETFL);
        libc::fcntl(fd, libc::F_SETFL, fl & !libc::O_NONBLOCK);
    }
    let op = make_op(fifo.to_string_lossy().into_owned());
    let reader = tokio::fs::File::from_std(reader);

    let worker = rt.worker.as_mut().ok_or_else(|| ApiError::busy("session has no worker"))?;
    let call = async {
        let r = worker.call(op, None).await;
        drop(keeper);
        r
    };
    let copy = async {
        // 把 reader 移入 copy 并在返回前显式 drop：客户端断开时立即关闭 FIFO 读端并发送 cancel，
        // 避免写端阻塞导致 tokio::join! 死锁。
        let mut reader = reader;
        let mut total = 0u64;
        let mut buf = vec![0u8; 256 * 1024];
        loop {
            let n = match reader.read(&mut buf).await {
                Ok(n) => n,
                Err(e) => {
                    drop(reader);
                    sess.cancel_inflight().await;
                    return Err(e);
                }
            };
            if n == 0 {
                drop(reader);
                return Ok::<u64, io::Error>(total);
            }
            total += n as u64;
            if tx.send(Ok(Bytes::copy_from_slice(&buf[..n]))).await.is_err() {
                drop(reader);
                sess.cancel_inflight().await;
                return Err(io::Error::new(io::ErrorKind::BrokenPipe, "client went away"));
            }
        }
    };
    let (called, copied) = tokio::join!(call, copy);
    let _ = std::fs::remove_file(&fifo);
    sess.touch();
    if let Err(crate::worker::CallError::Dead(ref msg)) = called {
        sess.mark_broken(msg.clone());
    }
    called.map_err(ApiError::from)?;
    copied.map_err(|e| ApiError::internal(format!("stream: {e}")))
}

// ---- tar（ustar，名字或数值放不下时加 PAX 扩展头） ----

fn octal(field: &mut [u8], v: u64) {
    let w = field.len() - 1;
    let s = format!("{v:0w$o}");
    field[..w].copy_from_slice(&s.as_bytes()[s.len() - w..]);
    field[w] = 0;
}

fn fits_octal(v: u64, digits: u32) -> bool {
    v < 8u64.pow(digits)
}

fn pax_record(key: &str, value: &[u8]) -> Vec<u8> {
    // "<len> key=value\n"，len 含自身的位数
    let base = key.len() + value.len() + 3;
    let mut len = base + base.to_string().len();
    if len.to_string().len() != base.to_string().len() {
        len = base + len.to_string().len();
    }
    let mut r = format!("{len} {key}=").into_bytes();
    r.extend_from_slice(value);
    r.push(b'\n');
    r
}

fn raw_header(name: &[u8], size: u64, mode: u32, uid: u64, gid: u64, mtime: u64, typeflag: u8) -> [u8; 512] {
    let mut h = [0u8; 512];
    let n = name.len().min(100);
    h[..n].copy_from_slice(&name[..n]);
    octal(&mut h[100..108], mode as u64);
    octal(&mut h[108..116], if fits_octal(uid, 7) { uid } else { 0 });
    octal(&mut h[116..124], if fits_octal(gid, 7) { gid } else { 0 });
    octal(&mut h[124..136], if fits_octal(size, 11) { size } else { 0 });
    octal(&mut h[136..148], if fits_octal(mtime, 11) { mtime } else { 0 });
    h[156] = typeflag;
    h[257..263].copy_from_slice(b"ustar\0");
    h[263..265].copy_from_slice(b"00");
    h[148..156].copy_from_slice(b"        ");
    let sum: u64 = h.iter().map(|&b| b as u64).sum();
    let s = format!("{sum:06o}\0 ");
    h[148..156].copy_from_slice(s.as_bytes());
    h
}

/// 规范化归档成员路径：去掉前导 `/`、空段、`.` 与 `..`（兜底防 tar-slip）
fn sanitize_tar_name(path: &[u8]) -> Vec<u8> {
    let mut parts: Vec<&[u8]> = Vec::new();
    for seg in path.split(|&b| b == b'/') {
        if seg.is_empty() || seg == b"." || seg == b".." {
            continue;
        }
        parts.push(seg);
    }
    parts.join(&b'/')
}

/// 一个普通文件的头（可能带一个 PAX 扩展头）
pub fn tar_header(path: &[u8], st: &Stat) -> Vec<u8> {
    let clean = sanitize_tar_name(path);
    let name: &[u8] = &clean;
    let size = st.size.max(0) as u64;
    let uid = st.uid.max(0) as u64;
    let gid = st.gid.max(0) as u64;
    let mtime = st.mtime.max(0) as u64;
    let mut pax = Vec::new();
    if name.len() > 100 {
        pax.extend(pax_record("path", name));
    }
    if !fits_octal(size, 11) {
        pax.extend(pax_record("size", size.to_string().as_bytes()));
    }
    if !fits_octal(uid, 7) {
        pax.extend(pax_record("uid", uid.to_string().as_bytes()));
    }
    if !fits_octal(gid, 7) {
        pax.extend(pax_record("gid", gid.to_string().as_bytes()));
    }
    let mut out = Vec::new();
    if !pax.is_empty() {
        out.extend_from_slice(&raw_header(b"././@PaxHeader", pax.len() as u64, 0o644, 0, 0, mtime, b'x'));
        let padded = pax.len().div_ceil(512) * 512;
        pax.resize(padded, 0);
        out.extend(pax);
    }
    out.extend_from_slice(&raw_header(name, size, st.perm & 0o7777, uid, gid, mtime, b'0'));
    out
}

fn pad_len(size: u64) -> usize {
    ((512 - (size % 512)) % 512) as usize
}

/// 把令牌对应的内容写进响应
pub async fn respond(app: Arc<App>, sess: Arc<Session>, tok: Token) -> ApiResult<Response> {
    let (tx, rx) = mpsc::channel::<Result<Bytes, io::Error>>(8);
    let mut rt = sess.rt.clone().lock_owned().await;
    sess.check_free()?;
    let len = match &tok.plan {
        Plan::File { size, .. } => Some(*size),
        _ => None,
    };
    let ctype = match &tok.plan {
        Plan::File { .. } => "application/octet-stream",
        Plan::Dir { compress: Some(_), .. } => "application/gzip",
        _ => "application/x-tar",
    };
    let filename = tok.filename.clone();
    let audit_app = app.clone();
    tokio::spawn(async move {
        let fs = tok.fs.clone();
        let r: Result<u64, ApiError> = async {
            match &tok.plan {
                Plan::File { path, size } => {
                    let n = pipe_op(&sess, &mut rt, |out| Op::Download { fs: fs.clone(), path: path.clone(), out }, &tx).await?;
                    if n != *size {
                        return Err(ApiError::internal(format!("file changed size: expected {size}, got {n}")));
                    }
                    Ok(n)
                }
                Plan::Dir { path, compress } => {
                    pipe_op(
                        &sess,
                        &mut rt,
                        |out| Op::TarOut { fs: fs.clone(), dir: path.clone(), out, compress: compress.clone() },
                        &tx,
                    )
                    .await
                }
                Plan::Files { items } => {
                    let mut total = 0u64;
                    for (path, st) in items {
                        let hdr = tar_header(path.as_bytes(), st);
                        tx.send(Ok(Bytes::from(hdr))).await.map_err(|_| ApiError::internal("client went away"))?;
                        let n = pipe_op(&sess, &mut rt, |out| Op::Download { fs: fs.clone(), path: path.clone(), out }, &tx).await?;
                        if n != st.size.max(0) as u64 {
                            return Err(ApiError::internal(format!("{} changed size during download", path.lossy())));
                        }
                        let pad = pad_len(n);
                        if pad > 0 {
                            tx.send(Ok(Bytes::from(vec![0u8; pad]))).await.map_err(|_| ApiError::internal("client went away"))?;
                        }
                        total += n;
                    }
                    tx.send(Ok(Bytes::from(vec![0u8; 1024]))).await.map_err(|_| ApiError::internal("client went away"))?;
                    Ok(total)
                }
            }
        }
        .await;
        match r {
            Ok(n) => audit_app.audit.log(
                &tok.actor,
                Some(&tok.session),
                "download_done",
                serde_json::json!({ "fs": fs, "filename": tok.filename, "bytes": n }),
            ),
            Err(e) => {
                audit_app.audit.log(
                    &tok.actor,
                    Some(&tok.session),
                    "download_failed",
                    serde_json::json!({ "fs": fs, "filename": tok.filename, "error": e.message }),
                );
                // 让客户端看到传输中断，而不是一个看似完整的文件
                let _ = tx.send(Err(io::Error::other(e.message))).await;
            }
        }
    });

    let mut resp = Response::new(Body::from_stream(ReceiverStream(rx)));
    *resp.status_mut() = StatusCode::OK;
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(ctype));
    h.insert(header::CONTENT_DISPOSITION, disposition(&filename));
    if let Some(n) = len {
        h.insert(header::CONTENT_LENGTH, HeaderValue::from(n));
    }
    Ok(resp)
}

/// mpsc 接收端当作响应体的数据流
struct ReceiverStream(mpsc::Receiver<Result<Bytes, io::Error>>);

impl futures_core::Stream for ReceiverStream {
    type Item = Result<Bytes, io::Error>;
    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        self.0.poll_recv(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(size: i64) -> Stat {
        Stat { ftype: "file".into(), perm: 0o644, size, uid: 1000, gid: 1000, mtime: 1_700_000_000, ..Default::default() }
    }

    fn checksum_ok(h: &[u8]) -> bool {
        let stored = std::str::from_utf8(&h[148..154]).unwrap();
        let stored = u64::from_str_radix(stored, 8).unwrap();
        let mut c = h[..512].to_vec();
        c[148..156].copy_from_slice(b"        ");
        stored == c.iter().map(|&b| b as u64).sum::<u64>()
    }

    #[test]
    fn short_name_plain_header() {
        let h = tar_header(b"/etc/hosts", &st(12));
        assert_eq!(h.len(), 512);
        assert_eq!(&h[..9], b"etc/hosts");
        assert_eq!(&h[124..135], b"00000000014");
        assert_eq!(h[156], b'0');
        assert!(checksum_ok(&h));
    }

    #[test]
    fn long_name_gets_pax() {
        let long = format!("/{}", "d/".repeat(80) + "file");
        let h = tar_header(long.as_bytes(), &st(1));
        assert_eq!(h.len() % 512, 0);
        assert_eq!(h[156], b'x');
        assert!(checksum_ok(&h[..512]));
        let body = std::str::from_utf8(&h[512..1024]).unwrap();
        let rec = body.trim_end_matches('\0');
        let (len, _) = rec.split_once(' ').unwrap();
        assert_eq!(len.parse::<usize>().unwrap(), rec.len());
        assert!(rec.contains(&long[1..]));
        assert_eq!(h[h.len() - 512 + 156], b'0');
    }

    #[test]
    fn pax_record_length_counts_itself() {
        for n in [1usize, 5, 90, 95, 96, 990, 995] {
            let v = vec![b'a'; n];
            let r = pax_record("path", &v);
            let s = String::from_utf8(r.clone()).unwrap();
            let (len, _) = s.split_once(' ').unwrap();
            assert_eq!(len.parse::<usize>().unwrap(), r.len(), "value length {n}");
        }
    }

    #[test]
    fn names_and_padding() {
        assert_eq!(basename(b"/a/b/c.txt"), b"c.txt");
        assert_eq!(basename(b"/a/dir/"), b"dir");
        assert_eq!(basename(b"/"), b"");
        assert_eq!(pad_len(0), 0);
        assert_eq!(pad_len(1), 511);
        assert_eq!(pad_len(512), 0);
        let d = disposition("报告 1.txt");
        assert!(d.to_str().unwrap().contains("filename*=UTF-8''%E6%8A%A5%E5%91%8A%201.txt"));
    }

    #[test]
    fn guest_path_rejects_traversal() {
        assert!(validate_guest_path(b"/etc/hosts").is_ok());
        assert!(validate_guest_path(b"etc/hosts").is_err());
        assert!(validate_guest_path(b"/a/../b").is_err());
        assert!(validate_guest_path(b"/a/b\0c").is_err());
        assert_eq!(sanitize_tar_name(b"//etc/./../hosts"), b"etc/hosts");
    }
}
