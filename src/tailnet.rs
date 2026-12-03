//! The work tailnet: snapshots of the work tailscaled's netmap, what counts as a work target, the work-hosts file
//! that `workmode tailnet is-work` reads, and the work browser's PAC.
use crate::config::TailnetConfig;
use anyhow::Context;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

macro_rules! gate_addr {
    () => {
        "127.0.0.1:1055"
    };
}

/// The SOCKS5 gate, shared by the gate, `tailnet nc` and the PAC.
pub const GATE_ADDR: &str = gate_addr!();

/// Static on purpose (Firefox does not reload a PAC): plain names, `*.ts.net` and Tailscale address literals go to
/// the gate, which decides; everything else is direct. No DNS helpers, so a name is never resolved locally.
pub const PAC: &str = concat!(
    "// workmode: work tailnet names through the gate, everything else direct\n",
    "function FindProxyForURL(url, host) {\n",
    "  var h = host.toLowerCase();\n",
    "  if (h.charAt(0) == \"[\") h = h.substring(1, h.length - 1);\n",
    "  if (h.charAt(h.length - 1) == \".\") h = h.substring(0, h.length - 1);\n",
    "  var gate = \"SOCKS5 ",
    gate_addr!(),
    "\";\n",
    "  if (h == \"localhost\") return \"DIRECT\";\n",
    "  if (h.indexOf(\"fd7a:115c:a1e0:\") == 0) return gate;\n",
    "  if (h.indexOf(\":\") >= 0) return \"DIRECT\";\n",
    "  var ip = /^(\\d+)\\.(\\d+)\\.(\\d+)\\.(\\d+)$/.exec(h);\n",
    "  if (ip) return (ip[1] == 100 && ip[2] >= 64 && ip[2] <= 127) ? gate : \"DIRECT\";\n",
    "  if (h.indexOf(\".\") < 0) return gate;\n",
    "  if (/\\.ts\\.net$/.test(h)) return gate;\n",
    "  return \"DIRECT\";\n",
    "}\n",
);

/// 100.64.0.0/10 or fd7a:115c:a1e0::/48: the only addresses the gate dials.
pub fn is_tailscale(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.octets()[0] == 100 && v4.octets()[1] & 0xc0 == 64,
        IpAddr::V6(v6) => v6.segments()[..3] == [0xfd7a, 0x115c, 0xa1e0],
    }
}

/// Lowercase, no trailing dot, no IPv6 brackets; IPs in canonical form.
fn normalize(host: &str) -> String {
    let h = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_lowercase();
    h.parse::<IpAddr>().map_or(h, |ip| ip.to_string())
}

fn suffix_of(status: &Value) -> Option<String> {
    status
        .get("MagicDNSSuffix")
        .and_then(Value::as_str)
        .map(normalize)
        .filter(|s| !s.is_empty())
}

fn ips_of(node: &Value) -> Vec<IpAddr> {
    node.get("TailscaleIPs")
        .and_then(Value::as_array)
        .map(|a| a.iter().filter_map(|i| i.as_str()?.parse().ok()).collect())
        .unwrap_or_default()
}

/// The full name and, when it sits right under the MagicDNS suffix, the short name (from `DNSName`, never `HostName`).
fn names(dns: &str, suffix: Option<&str>) -> Vec<String> {
    let full = normalize(dns);
    if full.is_empty() {
        return vec![];
    }
    let short = suffix
        .and_then(|s| full.strip_suffix(&format!(".{s}")))
        .filter(|n| !n.contains('.'))
        .map(String::from);
    std::iter::once(full).chain(short).collect()
}

fn peers(status: &Value) -> impl Iterator<Item = &Value> {
    status
        .get("Peer")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|m| m.values())
}

/// What the work tailnet looks like right now.
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub backend: String,
    pub suffix: Option<String>,
    /// name (short or full) or IP → addresses to dial
    targets: HashMap<String, Vec<IpAddr>>,
    short: BTreeSet<String>,
    /// personal names (short, full) and IPs, for the SSH rule
    personal: HashSet<String>,
}

impl Snapshot {
    /// From the work tailscaled's `status --json` (peers and the Services in `ExtraRecords`) and, optionally, the
    /// system (personal) tailscaled's.
    pub fn from_json(work_status: &str, personal_status: Option<&str>) -> anyhow::Result<Snapshot> {
        let w: Value = serde_json::from_str(work_status).context("work tailnet status")?;
        let mut snap = Snapshot {
            backend: w
                .get("BackendState")
                .and_then(Value::as_str)
                .unwrap_or("NoState")
                .to_string(),
            suffix: suffix_of(&w),
            targets: HashMap::new(),
            short: BTreeSet::new(),
            personal: HashSet::new(),
        };
        for p in peers(&w) {
            snap.add(
                p.get("DNSName").and_then(Value::as_str).unwrap_or(""),
                &ips_of(p),
            );
        }
        for r in w
            .get("ExtraRecords")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(ip) = r
                .get("Value")
                .and_then(Value::as_str)
                .and_then(|v| v.parse().ok())
            {
                snap.add(r.get("Name").and_then(Value::as_str).unwrap_or(""), &[ip]);
            }
        }
        if let Some(p) = personal_status {
            let p: Value = serde_json::from_str(p).context("personal tailnet status")?;
            let suffix = suffix_of(&p);
            for n in p.get("Self").into_iter().chain(peers(&p)) {
                snap.personal.extend(names(
                    n.get("DNSName").and_then(Value::as_str).unwrap_or(""),
                    suffix.as_deref(),
                ));
                snap.personal
                    .extend(ips_of(n).iter().map(IpAddr::to_string));
            }
        }
        Ok(snap)
    }

    fn add(&mut self, dns: &str, ips: &[IpAddr]) {
        if ips.is_empty() {
            return;
        }
        let mut names = names(dns, self.suffix.as_deref());
        // only *.ts.net names: a work control plane could publish any name (github.com, a homelab name), and SSH
        // would then route it into the work tailnet; the IPs stay reachable as IPs
        if !names.first().is_some_and(|full| full.ends_with(".ts.net")) {
            names.clear();
        }
        if let Some(short) = names.get(1) {
            self.short.insert(short.clone());
        }
        for n in names {
            self.targets.entry(n).or_default().extend(ips);
        }
        for ip in ips {
            self.targets.entry(ip.to_string()).or_default().push(*ip);
        }
    }

    /// The Tailscale IP to dial for a work peer or Service (IPv4 first); `None` for anything else.
    pub fn work_target(&self, host: &str) -> Option<IpAddr> {
        let ips = self.targets.get(&normalize(host))?;
        ips.iter()
            .copied()
            .filter(is_tailscale)
            .min_by_key(IpAddr::is_ipv6)
    }

    /// SSH goes through the work tailnet only for a work target the personal tailnet does not also know.
    pub fn is_work_for_ssh(&self, host: &str) -> bool {
        self.work_target(host).is_some() && !self.personal.contains(&normalize(host))
    }

    /// Work short names (peers and Services) with a usable address.
    pub fn short_names(&self) -> Vec<String> {
        self.short
            .iter()
            .filter(|n| self.work_target(n).is_some())
            .cloned()
            .collect()
    }
}

impl Snapshot {
    /// The unit is active but its status is not readable yet.
    pub fn starting() -> Snapshot {
        Snapshot {
            backend: "Starting".into(),
            suffix: None,
            targets: HashMap::new(),
            short: BTreeSet::new(),
            personal: HashSet::new(),
        }
    }
}

pub type OpFut<'a, T> = Pin<Box<dyn Future<Output = anyhow::Result<T>> + Send + 'a>>;

/// The work tailscaled and the system one, injectable for tests.
pub trait TailnetOps: Send + Sync {
    fn start(&self) -> OpFut<'_, ()>;
    fn stop(&self) -> OpFut<'_, ()>;
    /// `tailscale --socket <sock> set --shields-up`: no inbound connections into this machine
    fn shields_up(&self) -> OpFut<'_, ()>;
    /// whether the unit runs
    fn active(&self) -> OpFut<'_, bool>;
    /// the work tailscaled's `status --json`
    fn work_status(&self) -> OpFut<'_, String>;
    /// the system (personal) tailscaled's `status --json`
    fn personal_status(&self) -> OpFut<'_, String>;
    fn poll_every(&self) -> Duration {
        Duration::from_secs(2)
    }
    /// how long `start` waits for Running before opening the work browser anyway
    fn browser_wait(&self) -> Duration {
        Duration::from_secs(20)
    }
    /// shields-up attempts after a start (the LocalAPI may need a moment), and the pause between them
    fn shield_retry(&self) -> (usize, Duration) {
        (20, Duration::from_millis(500))
    }
}

/// `None` while the unit is not active; otherwise what its status says (`Starting` until it answers). The personal
/// side comes from the last Running answer of the system tailscaled: a restart or a stopped tailscaled must not make
/// a name both tailnets know look like work for SSH.
pub async fn take_snapshot(
    ops: &dyn TailnetOps,
    personal: &mut Option<String>,
) -> Option<Snapshot> {
    if !ops.active().await.unwrap_or(false) {
        return None;
    }
    let Ok(work) = ops.work_status().await else {
        return Some(Snapshot::starting());
    };
    if let Ok(p) = ops.personal_status().await
        && serde_json::from_str::<Value>(&p).is_ok_and(|v| v["BackendState"] == "Running")
    {
        *personal = Some(p);
    }
    Some(Snapshot::from_json(&work, personal.as_deref()).unwrap_or_else(|_| Snapshot::starting()))
}

/// Refreshes the snapshot every `poll_every` (local calls only), so the gate stops forwarding within one round
/// after the work tailscaled stops; while Running it also keeps the work-hosts and work-names files current.
pub async fn snapshot_task(
    ops: Arc<dyn TailnetOps>,
    tx: watch::Sender<Option<Snapshot>>,
    hosts_file: PathBuf,
) {
    let names_file = names_file_path(&hosts_file);
    let (mut personal, mut last) = (None, None);
    loop {
        let snap = take_snapshot(&*ops, &mut personal).await;
        if snap != last {
            // the files first: whoever wakes on the new snapshot (the work browser) reads them
            if let Some(s) = snap.as_ref().filter(|s| s.backend == "Running") {
                for (path, r) in [
                    (&hosts_file, write_hosts_file(&hosts_file, s)),
                    (&names_file, write_names_file(&names_file, s)),
                ] {
                    if let Err(e) = r {
                        eprintln!("tailnet: writing {}: {e}", path.display());
                    }
                }
            }
            tx.send_replace(snap.clone());
            last = snap;
        }
        tokio::time::sleep(ops.poll_every()).await;
    }
}

/// The real thing: `systemctl --user` for the unit, `tailscale` for both daemons.
pub struct SystemTailnet {
    unit: String,
    socket: String,
}

impl SystemTailnet {
    pub fn new(cfg: &TailnetConfig) -> SystemTailnet {
        SystemTailnet {
            unit: cfg.unit.clone(),
            socket: cfg.socket_path().to_string_lossy().into_owned(),
        }
    }
}

async fn run(cmd: &str, args: &[&str]) -> anyhow::Result<std::process::Output> {
    tokio::process::Command::new(cmd)
        .args(args)
        .output()
        .await
        .with_context(|| format!("running {cmd}"))
}

pub(crate) async fn run_ok(cmd: &str, args: &[&str]) -> anyhow::Result<()> {
    let out = run(cmd, args).await?;
    anyhow::ensure!(
        out.status.success(),
        "{cmd} {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(())
}

/// `status --json` prints JSON also in states it reports with a non-zero exit.
async fn status_json(args: &[&str]) -> anyhow::Result<String> {
    let out = run("tailscale", args).await?;
    let text = String::from_utf8_lossy(&out.stdout).into_owned();
    anyhow::ensure!(
        text.trim_start().starts_with('{'),
        "tailscale {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(text)
}

impl TailnetOps for SystemTailnet {
    fn start(&self) -> OpFut<'_, ()> {
        Box::pin(async move { run_ok("systemctl", &["--user", "start", &self.unit]).await })
    }
    fn stop(&self) -> OpFut<'_, ()> {
        Box::pin(async move { run_ok("systemctl", &["--user", "stop", &self.unit]).await })
    }
    fn shields_up(&self) -> OpFut<'_, ()> {
        Box::pin(async move {
            run_ok(
                "tailscale",
                &["--socket", &self.socket, "set", "--shields-up"],
            )
            .await
        })
    }
    fn active(&self) -> OpFut<'_, bool> {
        Box::pin(async {
            Ok(
                run("systemctl", &["--user", "is-active", "--quiet", &self.unit])
                    .await?
                    .status
                    .success(),
            )
        })
    }
    fn work_status(&self) -> OpFut<'_, String> {
        Box::pin(async move { status_json(&["--socket", &self.socket, "status", "--json"]).await })
    }
    fn personal_status(&self) -> OpFut<'_, String> {
        Box::pin(async move { status_json(&["status", "--json"]).await })
    }
}

/// `$XDG_STATE_HOME/workmode/work-hosts` (default `~/.local/state/…`): persistent, read without IPC.
pub fn hosts_file_path() -> PathBuf {
    let state = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(".local/state")
        });
    state.join("workmode/work-hosts")
}

/// Writes `data` to a temp file next to `path` and renames it over: readers see the old or the new file, never half.
pub fn write_atomic(path: &Path, data: &[u8]) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let name = path
        .file_name()
        .map_or("file".into(), |n| n.to_string_lossy().into_owned());
    let tmp = path.with_file_name(format!(".{name}.tmp.{}", std::process::id()));
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)
}

/// One name or IP per line: the SSH-allowed set (work targets the personal tailnet does not also know).
pub fn write_hosts_file(path: &Path, snap: &Snapshot) -> io::Result<()> {
    let mut lines: Vec<&str> = snap
        .targets
        .keys()
        .filter(|k| snap.is_work_for_ssh(k))
        .map(String::as_str)
        .collect();
    lines.sort_unstable();
    write_atomic(path, format!("{}\n", lines.join("\n")).as_bytes())
}

/// For `is-work`: only the file, never the daemon, so a busy or stopped daemon cannot turn a work name personal.
/// A missing file means "not work"; the gate then refuses anyway.
pub fn hosts_file_is_work(path: &Path, host: &str) -> bool {
    let h = normalize(host);
    !h.is_empty() && std::fs::read_to_string(path).is_ok_and(|s| s.lines().any(|l| l == h))
}

/// Next to the work-hosts file: every work short name, also those the personal tailnet knows too (the work browser
/// takes work names; only SSH lets the personal tailnet win).
pub fn names_file_path(hosts_file: &Path) -> PathBuf {
    hosts_file.with_file_name("work-names")
}

pub fn write_names_file(path: &Path, snap: &Snapshot) -> io::Result<()> {
    write_atomic(
        path,
        format!("{}\n", snap.short_names().join("\n")).as_bytes(),
    )
}

/// For the work browser's fixup whitelist; empty when there is no file yet.
pub fn read_names_file(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.is_empty())
        .map(String::from)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::IpAddr;

    const WORK: &str = include_str!("../tests/fixtures/ts_work_status.json");
    const PERSONAL: &str = include_str!("../tests/fixtures/ts_personal_status.json");

    fn snap() -> Snapshot {
        Snapshot::from_json(WORK, Some(PERSONAL)).unwrap()
    }
    fn ip(s: &str) -> Option<IpAddr> {
        Some(s.parse().unwrap())
    }

    #[test]
    fn work_target_short_full_dot_case() {
        let s = snap();
        assert_eq!(s.backend, "Running");
        assert_eq!(s.suffix.as_deref(), Some("tail1234.ts.net"));
        for h in [
            "build",
            "BUILD",
            "build.",
            "build.tail1234.ts.net",
            "Build.Tail1234.TS.net.",
        ] {
            assert_eq!(s.work_target(h), ip("100.101.1.2"), "{h}");
        }
        // IPv4 preferred even when listed second
        assert_eq!(s.work_target("db1"), ip("100.101.1.3"));
        // a shared-in node only by its full name
        assert_eq!(s.work_target("shared.other.ts.net"), ip("100.90.0.9"));
        assert_eq!(s.work_target("shared"), None);
    }

    #[test]
    fn short_name_from_dnsname_not_hostname() {
        let s = snap();
        assert_eq!(s.work_target("build-server"), None);
        assert!(s.short_names().contains(&"build".to_string()));
        assert!(!s.short_names().contains(&"build-server".to_string()));
    }

    #[test]
    fn work_target_service_short_and_full() {
        let s = snap();
        assert_eq!(s.work_target("git"), ip("100.100.10.1"));
        assert_eq!(s.work_target("git.tail1234.ts.net"), ip("100.100.10.1"));
        assert_eq!(s.work_target("vault"), ip("100.100.10.2"));
        assert!(s.short_names().contains(&"git".to_string()));
    }

    #[test]
    fn work_target_ip_v4_v6() {
        let s = snap();
        assert_eq!(s.work_target("100.101.1.2"), ip("100.101.1.2"));
        assert_eq!(
            s.work_target("fd7a:115c:a1e0::102"),
            ip("fd7a:115c:a1e0::102")
        );
        assert_eq!(
            s.work_target("[fd7a:115c:a1e0::102]"),
            ip("fd7a:115c:a1e0::102")
        );
        // a Tailscale address that is no work peer is not a target
        assert_eq!(s.work_target("100.101.9.9"), None);
    }

    #[test]
    fn unknown_is_none() {
        let s = snap();
        for h in [
            "",
            "mailflow",
            "example.org",
            "printer",
            "192.168.1.5",
            "artemis-1",
        ] {
            assert_eq!(s.work_target(h), None, "{h}");
        }
    }

    #[test]
    fn ssh_rule_personal_wins() {
        let s = snap();
        assert!(s.is_work_for_ssh("build"));
        assert!(s.is_work_for_ssh("git"));
        // "nas" is also a personal peer: SSH goes personal
        assert!(!s.is_work_for_ssh("nas"));
        assert!(s.is_work_for_ssh("nas.tail1234.ts.net"));
        // db1's IP is also a personal peer's IP
        assert!(!s.is_work_for_ssh("100.101.1.3"));
        assert!(s.is_work_for_ssh("db1"));
        // the gate rule ignores personal peers
        assert_eq!(s.work_target("nas"), ip("100.101.1.4"));
    }

    #[test]
    fn ssh_rule_without_personal_status() {
        let s = Snapshot::from_json(WORK, None).unwrap();
        assert!(s.is_work_for_ssh("nas"));
        assert!(!s.is_work_for_ssh("unknown"));
    }

    #[test]
    fn hosts_file_roundtrip_and_missing_file_is_not_work() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state/workmode/work-hosts");
        assert!(!hosts_file_is_work(&path, "build"));
        write_hosts_file(&path, &snap()).unwrap();
        for h in [
            "build",
            "Build.",
            "build.tail1234.ts.net",
            "git",
            "100.101.1.2",
            "db1",
        ] {
            assert!(hosts_file_is_work(&path, h), "{h}");
        }
        for h in [
            "nas",
            "100.101.1.3",
            "mailflow",
            "printer",
            "",
            "build-server",
        ] {
            assert!(!hosts_file_is_work(&path, h), "{h}");
        }
    }

    #[test]
    fn hosts_file_written_atomically() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("work-hosts");
        std::fs::write(&path, "old\n").unwrap();
        let before = std::fs::metadata(&path).unwrap().ino();
        write_hosts_file(&path, &snap()).unwrap();
        // a new file renamed over the old one, never a partly rewritten one
        assert_ne!(std::fs::metadata(&path).unwrap().ino(), before);
        assert!(!hosts_file_is_work(&path, "old"));
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            1,
            "temp file left behind"
        );
    }

    fn pac(url: &str, host: &str) -> String {
        let mut ctx = boa_engine::Context::default();
        ctx.eval(boa_engine::Source::from_bytes(PAC))
            .expect("PAC parses");
        let call = format!(
            "FindProxyForURL({}, {})",
            serde_json::json!(url),
            serde_json::json!(host)
        );
        let v = ctx
            .eval(boa_engine::Source::from_bytes(&call))
            .expect("FindProxyForURL runs without DNS helpers");
        v.to_string(&mut ctx).unwrap().to_std_string_escaped()
    }

    #[test]
    fn pac_evaluated() {
        let gate = format!("SOCKS5 {GATE_ADDR}");
        for (url, host) in [
            ("http://host/", "host"),
            ("http://host./", "host."),
            ("https://x.tail1234.ts.net/", "x.tail1234.ts.net"),
            ("https://x.other.ts.net/", "x.other.ts.net"),
            ("http://100.101.1.2/", "100.101.1.2"),
            ("http://[fd7a:115c:a1e0::1]/", "[fd7a:115c:a1e0::1]"),
            ("http://[fd7a:115c:a1e0::1]/", "fd7a:115c:a1e0::1"),
        ] {
            assert_eq!(pac(url, host), gate, "{host}");
        }
        for (url, host) in [
            (
                "https://mailflow.local.example.com/",
                "mailflow.local.example.com",
            ),
            ("https://example.org/", "example.org"),
            ("http://192.168.1.2/", "192.168.1.2"),
            ("http://100.128.0.1/", "100.128.0.1"),
            ("http://localhost:8080/", "localhost"),
            ("http://[::1]/", "::1"),
        ] {
            assert_eq!(pac(url, host), "DIRECT", "{host}");
        }
    }

    #[test]
    fn pac_uses_no_dns() {
        for f in [
            "dnsResolve",
            "isInNet",
            "isResolvable",
            "myIpAddress",
            "dnsDomainLevels",
        ] {
            assert!(!PAC.contains(f), "{f}");
        }
    }

    #[test]
    fn names_outside_ts_net_are_no_targets() {
        // a work control plane could publish any name; only *.ts.net names (and short names under the suffix) count
        let w = r#"{"BackendState":"Running","MagicDNSSuffix":"tail1234.ts.net","Peer":{"k":{"DNSName":"github.com.","TailscaleIPs":["100.101.7.7"]}},
            "ExtraRecords":[{"Name":"attic.local.example.com.","Value":"100.100.10.9"},{"Name":"git.tail1234.ts.net.","Value":"100.100.10.1"}]}"#;
        let s = Snapshot::from_json(w, None).unwrap();
        for h in ["github.com", "attic.local.example.com", "attic"] {
            assert_eq!(s.work_target(h), None, "{h}");
        }
        assert_eq!(s.work_target("git"), ip("100.100.10.1"));
        // their tailnet IPs stay reachable by IP
        assert_eq!(s.work_target("100.101.7.7"), ip("100.101.7.7"));
    }

    #[test]
    fn names_file_has_every_work_short_name() {
        let dir = tempfile::tempdir().unwrap();
        let (hosts, names) = (dir.path().join("work-hosts"), dir.path().join("work-names"));
        write_hosts_file(&hosts, &snap()).unwrap();
        write_names_file(&names, &snap()).unwrap();
        // "nas" is personal for SSH, but the work browser takes work names (work context)
        assert!(!hosts_file_is_work(&hosts, "nas"));
        assert_eq!(
            read_names_file(&names),
            vec!["build", "db1", "git", "nas", "vault"]
        );
        assert!(read_names_file(&dir.path().join("missing")).is_empty());
        assert_eq!(names_file_path(&hosts), dir.path().join("work-names"));
    }
}
