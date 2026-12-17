//! 文件占用的磁盘范围（设计 §5.3 方法一）：把 appliance 里几个工具的输出换算成整块盘上的字节范围。
//!
//! 这里只有文本解析和换算，命令由 main.rs 在 appliance 里执行。

use std::collections::HashMap;

/// 映射最多展开几层（分区 → LVM → 加密或嵌套的 device-mapper）
const MAX_DEPTH: u32 = 8;
/// 一个条带卷范围最多拆成多少段
const MAX_PIECES: usize = 200_000;

/// 列出 appliance 的块设备和 device-mapper 表。一行一项：
/// `B <名字> <主:次> <分区起始扇区> [<所在的盘>]`、`N <主:次> <dm 名字>`、`D <dm 名字>: <表的一行>`。
pub const LAYOUT_SCRIPT: &str = "for d in /sys/class/block/*; do p=; \
     [ -e \"$d/partition\" ] && p=$(basename \"$(dirname \"$(readlink -f \"$d\")\")\"); \
     echo \"B ${d##*/} $(cat \"$d/dev\") $(cat \"$d/start\" 2>/dev/null || echo 0) $p\"; done; \
     dmsetup info -c --noheadings --separator ' ' -o major,minor,name 2>/dev/null \
     | while read -r a b n; do echo \"N $a:$b $n\"; done; \
     dmsetup table 2>/dev/null | sed 's/^/D /'";

#[derive(Debug, PartialEq, Eq)]
enum Target {
    Linear { dev: String, start: u64 },
    Striped { chunk: u64, devs: Vec<(String, u64)> },
    /// 认不出的映射类型（快照、精简卷、加密等）
    Other(String),
}

#[derive(Debug)]
struct DmRow {
    start: u64,
    len: u64,
    target: Target,
}

#[derive(Debug)]
enum Dev {
    Disk(String),
    Part { disk: String, start: u64 },
    Dm(Vec<DmRow>),
}

/// 块设备的层次，键是"主:次"。单位都是 512 字节的扇区。
#[derive(Debug, Default)]
pub struct Layout {
    devs: HashMap<String, Dev>,
}

impl Layout {
    pub fn parse(text: &str) -> Layout {
        let mut blocks: Vec<(String, String, u64, Option<String>)> = Vec::new();
        let mut names: HashMap<String, String> = HashMap::new();
        let mut tables: HashMap<String, Vec<DmRow>> = HashMap::new();
        for line in text.lines() {
            let Some((tag, rest)) = line.split_once(' ') else { continue };
            match tag {
                "B" => {
                    let w: Vec<&str> = rest.split_whitespace().collect();
                    if let [name, dev, start, more @ ..] = w.as_slice() {
                        blocks.push((
                            name.to_string(),
                            dev.to_string(),
                            start.parse().unwrap_or(0),
                            more.first().map(|s| s.to_string()),
                        ));
                    }
                }
                "N" => {
                    if let Some((dev, name)) = rest.split_once(' ') {
                        names.insert(dev.to_string(), name.to_string());
                    }
                }
                "D" => {
                    if let Some((name, row)) = rest.rsplit_once(": ") {
                        if let Some(r) = parse_row(row) {
                            tables.entry(name.to_string()).or_default().push(r);
                        }
                    }
                }
                _ => {}
            }
        }
        let mut devs = HashMap::new();
        for (name, dev, start, parent) in blocks {
            let d = match (parent, names.get(&dev)) {
                (Some(disk), _) => Dev::Part { disk, start },
                (None, Some(n)) => Dev::Dm(tables.remove(n).unwrap_or_default()),
                (None, None) => Dev::Disk(name),
            };
            devs.insert(dev, d);
        }
        Layout { devs }
    }

    /// 设备 `dev`（主:次）上的一段扇区落在哪些盘的哪些扇区：`(盘名, 起始, 长度)`。
    pub fn map(&self, dev: &str, start: u64, len: u64) -> Result<Vec<(String, u64, u64)>, String> {
        let mut out = Vec::new();
        self.walk(dev, start, len, 0, &mut out)?;
        Ok(out)
    }

    fn walk(&self, dev: &str, start: u64, len: u64, depth: u32, out: &mut Vec<(String, u64, u64)>) -> Result<(), String> {
        if len == 0 {
            return Ok(());
        }
        if depth > MAX_DEPTH {
            return Err("block devices are stacked too deep".into());
        }
        match self.devs.get(dev) {
            None => Err(format!("unknown block device {dev}")),
            Some(Dev::Disk(name)) => {
                if out.len() >= MAX_PIECES {
                    return Err("the file maps to too many disk ranges".into());
                }
                out.push((name.clone(), start, len));
                Ok(())
            }
            Some(Dev::Part { disk, start: at }) => {
                out.push((disk.clone(), at + start, len));
                Ok(())
            }
            Some(Dev::Dm(rows)) => {
                let end = start + len;
                let mut covered = 0;
                for r in rows {
                    let (a, b) = (start.max(r.start), end.min(r.start + r.len));
                    if a >= b {
                        continue;
                    }
                    covered += b - a;
                    self.target(&r.target, a - r.start, b - a, depth, out)?;
                }
                if covered < len {
                    return Err(format!("device-mapper table of {dev} does not cover the range"));
                }
                Ok(())
            }
        }
    }

    fn target(
        &self,
        t: &Target,
        off: u64,
        len: u64,
        depth: u32,
        out: &mut Vec<(String, u64, u64)>,
    ) -> Result<(), String> {
        match t {
            Target::Linear { dev, start } => self.walk(dev, start + off, len, depth + 1, out),
            Target::Striped { chunk, devs } => {
                let n = devs.len() as u64;
                let (mut p, end) = (off, off + len);
                while p < end {
                    let c = p / chunk;
                    let stop = ((c + 1) * chunk).min(end);
                    let (dev, start) = &devs[(c % n) as usize];
                    self.walk(dev, start + (c / n) * chunk + p % chunk, stop - p, depth + 1, out)?;
                    p = stop;
                }
                Ok(())
            }
            Target::Other(kind) => Err(format!("device-mapper target '{kind}' is not supported")),
        }
    }
}

fn parse_row(row: &str) -> Option<DmRow> {
    let w: Vec<&str> = row.split_whitespace().collect();
    let (start, len) = (w.first()?.parse().ok()?, w.get(1)?.parse().ok()?);
    let kind = *w.get(2)?;
    let args = &w[3..];
    let target = match kind {
        "linear" => Target::Linear { dev: args.first()?.to_string(), start: args.get(1)?.parse().ok()? },
        "striped" => {
            let n: usize = args.first()?.parse().ok()?;
            let chunk: u64 = args.get(1)?.parse().ok()?;
            let rest = args.get(2..)?;
            if n == 0 || chunk == 0 || rest.len() < 2 * n {
                return None;
            }
            let devs = rest[..2 * n]
                .chunks_exact(2)
                .map(|p| Some((p[0].to_string(), p[1].parse().ok()?)))
                .collect::<Option<Vec<_>>>()?;
            Target::Striped { chunk, devs }
        }
        other => Target::Other(other.to_string()),
    };
    Some(DmRow { start, len, target })
}

/// `filefrag -e -b512` 的各段：`(起始扇区, 长度)`，相对于文件系统所在的设备。位置未定的段跳过。
pub fn parse_filefrag(text: &str) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    for line in text.lines() {
        // "   0:        0..     375:     278528..    278903:    376:             last,eof"
        let f: Vec<&str> = line.split(':').map(str::trim).collect();
        if f.len() < 4 || f[0].parse::<u64>().is_err() {
            continue;
        }
        let range = |s: &str| -> Option<(u64, u64)> {
            let (a, b) = s.split_once("..")?;
            Some((a.trim().parse().ok()?, b.trim().parse().ok()?))
        };
        let (Some(_), Some((a, b))) = (range(f[1]), range(f[2])) else { continue };
        let flags = f[f.len() - 1];
        if b < a || flags.contains("unknown") || flags.contains("delalloc") {
            continue;
        }
        out.push((a, b - a + 1));
    }
    out
}

/// `debugfs -R "imap <N>"` 输出里 inode 所在的文件系统块号。
pub fn parse_imap(text: &str) -> Option<u64> {
    let at = text.find("located at block ")? + "located at block ".len();
    text[at..].split(|c: char| !c.is_ascii_digit()).next()?.parse().ok()
}

/// `xfs_db -c "convert ino N daddr"` 的结果（`0x40 (64)`），单位是扇区。
pub fn parse_daddr(text: &str) -> Option<u64> {
    let (_, rest) = text.rsplit_once('(')?;
    rest.split_once(')')?.0.trim().parse().ok()
}

/// 放进单引号里给 shell 用。
pub fn quote(b: &[u8]) -> Vec<u8> {
    let mut out = vec![b'\''];
    for &c in b {
        if c == b'\'' {
            out.extend_from_slice(b"'\\''");
        } else {
            out.push(c);
        }
    }
    out.push(b'\'');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEXT: &str = "B dm-0 253:0 0 \nB dm-1 253:1 0 \nB dm-2 253:2 0 \nB sda 8:0 0 \nB sda1 8:1 2048 sda\n\
        B sdb 8:16 0 \nB sdb1 8:17 4096 sdb\nN 253:0 vg0-lin\nN 253:1 vg0-str\nN 253:2 vg0-thin\n\
        D vg0-lin: 0 1000 linear 8:1 384\nD vg0-lin: 1000 500 linear 8:16 64\n\
        D vg0-str: 0 4096 striped 2 128 8:1 10240 8:17 384\nD vg0-thin: 0 100 thin 253:0 1\n";

    fn v(x: &[(&str, u64, u64)]) -> Vec<(String, u64, u64)> {
        x.iter().map(|(n, a, b)| (n.to_string(), *a, *b)).collect()
    }

    #[test]
    fn partitions_and_linear_volumes() {
        let l = Layout::parse(TEXT);
        assert_eq!(l.map("8:0", 5, 7).unwrap(), v(&[("sda", 5, 7)]));
        assert_eq!(l.map("8:1", 5, 7).unwrap(), v(&[("sda", 2053, 7)]));
        // 跨两行表
        assert_eq!(l.map("253:0", 990, 20).unwrap(), v(&[("sda", 2048 + 384 + 990, 10), ("sdb", 64, 10)]));
        assert!(l.map("253:0", 1490, 20).is_err());
        assert!(l.map("9:9", 0, 1).is_err());
    }

    #[test]
    fn striped_volumes() {
        let l = Layout::parse(TEXT);
        // 条带 128 扇区：100..300 跨三个条带
        assert_eq!(
            l.map("253:1", 100, 200).unwrap(),
            v(&[("sda", 2048 + 10240 + 100, 28), ("sdb", 4096 + 384, 128), ("sda", 2048 + 10240 + 128, 44)])
        );
        assert!(l.map("253:2", 0, 1).unwrap_err().contains("thin"));
    }

    #[test]
    fn tool_output() {
        let t = "Filesystem type is: ef53\nFile size of /proc/self/fd/3 is 192500 (376 blocks of 512 bytes)\n \
                 ext:     logical_offset:        physical_offset: length:   expected: flags:\n   \
                 0:        0..     127:     278528..    278655:    128:            \n   \
                 1:      128..     375:     300000..    300247:    248:     278656: last,eof\n   \
                 2:      376..     383:          0..         7:      8:             last,unknown_loc,delalloc,eof\n\
                 /proc/self/fd/3: 2 extents found\n";
        assert_eq!(parse_filefrag(t), vec![(278528, 128), (300000, 248)]);
        assert_eq!(parse_imap("Inode 12 is part of block group 0\n\tlocated at block 1234, offset 0x0b00\n"), Some(1234));
        assert_eq!(parse_imap("imap: Bad inode"), None);
        assert_eq!(parse_daddr("0x40 (64)\n"), Some(64));
        assert_eq!(parse_daddr("nothing"), None);
        assert_eq!(quote(b"a'b c"), b"'a'\\''b c'".to_vec());
    }
}
