//! 配置文件（JSON，默认 /etc/scrutator/scrutatord.json）。所有字段都有默认值。

use std::path::{Path, PathBuf};

use serde::de::Deserializer;
use serde::Deserialize;

/// 支持数字（如 432）或八进制字符串（如 "0660" / "660"），避免运维误把八进制写成十进制 660
fn deserialize_mode<'de, D: Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum ModeRepr {
        Num(u32),
        Octal(String),
    }
    match ModeRepr::deserialize(d)? {
        ModeRepr::Num(n) => Ok(n),
        ModeRepr::Octal(s) => {
            let trimmed = s.trim().trim_start_matches("0o").trim_start_matches("0O");
            u32::from_str_radix(trimmed, 8).map_err(|_| serde::de::Error::custom(format!("invalid octal mode '{s}'")))
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Appliance {
    pub memsize_mb: u32,
    pub smp: u32,
    /// libguestfs 后端，Debian/Ubuntu 上用 direct
    pub backend: Option<String>,
    /// 固定 appliance 的目录；不给时用 libguestfs 自己的默认值
    pub path: Option<String>,
}

impl Default for Appliance {
    fn default() -> Self {
        Appliance { memsize_mb: 1024, smp: 2, backend: Some("direct".into()), path: None }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Scope {
    /// 用 systemd-run --scope 把工作进程（连同 appliance）放进单独的 scope
    pub enabled: bool,
    pub memory_max_mb: u32,
    pub cpu_quota_percent: u32,
    /// scope 放进哪个 slice
    pub slice: Option<String>,
}

impl Default for Scope {
    fn default() -> Self {
        Scope { enabled: true, memory_max_mb: 1536, cpu_quota_percent: 200, slice: None }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    /// 管理接口的 Unix 套接字（调用方：legatus 或其他系统）
    pub socket: PathBuf,
    /// 套接字文件的权限（支持数字 432 或八进制字符串 "0660"）
    #[serde(deserialize_with = "deserialize_mode")]
    pub socket_mode: u32,
    /// 运行状态（会话记录），放 tmpfs
    pub state_dir: PathBuf,
    /// 会话的工作目录：命名管道、nbdkit 套接字、libguestfs 覆盖层
    pub work_dir: PathBuf,
    /// 下载监听地址（如 "0.0.0.0:8790"）；不给时只能经 Unix 套接字下载
    pub download_listen: Option<String>,
    pub download_token_ttl_s: u64,
    /// 审计日志（一行一个 JSON）；不给时只写进程日志
    pub audit_log: Option<PathBuf>,
    pub worker_bin: PathBuf,
    pub nbdkit_bin: PathBuf,
    pub cdplog_bin: PathBuf,
    pub cdplog_plugin: PathBuf,
    pub max_sessions: usize,
    pub idle_timeout_s: u64,
    pub max_lifetime_s: u64,
    /// 启动 appliance 的等待上限
    pub launch_timeout_s: u64,
    /// 其他单个请求的等待上限（下载、打包除外，它们随数据流结束）
    pub op_timeout_s: u64,
    /// `cdplog` 子命令（points / resolve / unpin）的超时上限
    pub cdplog_timeout_s: u64,
    /// `cdplog changes` 的超时上限：它要扫记录日志，比别的慢
    pub cdplog_scan_timeout_s: u64,
    /// 换时间点时不重启 appliance。关掉后每次换点都重启，盘只读加入
    pub fast_seek: bool,
    /// 每块 CDP 盘的写吸收层上限（只在 fast_seek 打开时有效）
    pub scratch_max_mb: u64,
    /// 调用方没给持有者名前缀时用它
    pub holder_prefix: String,
    pub appliance: Appliance,
    pub scope: Scope,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            socket: "/run/scrutator/scrutatord.sock".into(),
            socket_mode: 0o660,
            state_dir: "/run/scrutator".into(),
            work_dir: "/var/tmp/scrutator".into(),
            download_listen: None,
            download_token_ttl_s: 600,
            audit_log: None,
            worker_bin: "/usr/lib/scrutator/scrutator-worker".into(),
            nbdkit_bin: "nbdkit".into(),
            cdplog_bin: "cdplog".into(),
            cdplog_plugin: "/usr/lib/xvirt/nbdkit-cdplog-plugin.so".into(),
            max_sessions: 4,
            idle_timeout_s: 1800,
            max_lifetime_s: 8 * 3600,
            launch_timeout_s: 300,
            op_timeout_s: 120,
            cdplog_timeout_s: 30,
            cdplog_scan_timeout_s: 600,
            fast_seek: true,
            scratch_max_mb: 2048,
            holder_prefix: "scrutator".into(),
            appliance: Appliance::default(),
            scope: Scope::default(),
        }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        match std::fs::read(path) {
            Ok(text) => serde_json::from_slice(&text).map_err(|e| format!("{}: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Config::default()),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    pub fn sessions_dir(&self) -> PathBuf {
        self.state_dir.join("sessions")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_config_keeps_defaults() {
        let c: Config = serde_json::from_str(r#"{"max_sessions": 8, "appliance": {"memsize_mb": 2048}}"#).unwrap();
        assert_eq!(c.max_sessions, 8);
        assert_eq!(c.appliance.memsize_mb, 2048);
        assert_eq!(c.appliance.smp, 2);
        assert_eq!(c.idle_timeout_s, 1800);
        assert_eq!(c.cdplog_timeout_s, 30);
    }

    #[test]
    fn socket_mode_accepts_octal_string_and_number() {
        let a: Config = serde_json::from_str(r#"{"socket_mode": "0660"}"#).unwrap();
        assert_eq!(a.socket_mode, 0o660);
        let b: Config = serde_json::from_str(r#"{"socket_mode": 432}"#).unwrap();
        assert_eq!(b.socket_mode, 0o660);
        assert!(serde_json::from_str::<Config>(r#"{"socket_mode": "0899"}"#).is_err());
    }
}
