use anyhow::{Context, bail};
use chrono::Weekday;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct Config {
    pub region: String,
    pub daily_hours: f64,
    pub weekly_hours: f64,
    pub workdays: Vec<Weekday>,
    pub start_pages: Vec<String>,
    pub poll_interval: u64,
    pub profile_dir: PathBuf,
    pub browser: String,
    pub credentials_file: PathBuf,
    pub attendance_writes: bool,
    /// Cliq status text per presence code, sent with the code by `presence <code>`
    pub presence_messages: BTreeMap<String, String>,
    /// unread work mail from mailflow; `None` = mail off
    pub mail: Option<MailConfig>,
    /// the work tailnet; `None` = off (no gate)
    pub tailnet: Option<TailnetConfig>,
    /// systemd user units started on every check-in, stopped at a check-out once the daily target is reached
    pub work_units: Vec<String>,
}

#[derive(Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TailnetConfig {
    /// the systemd user unit of the work tailscaled
    pub unit: String,
    /// its LocalAPI socket; relative paths are under `$XDG_RUNTIME_DIR`
    pub socket: PathBuf,
}

impl TailnetConfig {
    pub fn socket_path(&self) -> PathBuf {
        if self.socket.is_absolute() {
            self.socket.clone()
        } else {
            crate::ipc::runtime_dir().join(&self.socket)
        }
    }
}

#[derive(Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MailConfig {
    pub url: String,
    pub token_file: PathBuf,
    /// default for "Mail count in the bar"
    pub count: bool,
    /// default for "Mail notifications"
    pub notify: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    #[serde(default = "d_region")]
    region: String,
    #[serde(default = "d_daily")]
    daily_hours: f64,
    #[serde(default = "d_weekly")]
    weekly_hours: f64,
    #[serde(default = "d_workdays")]
    workdays: Vec<String>,
    #[serde(default = "d_start_pages")]
    start_pages: Vec<String>,
    #[serde(default = "d_poll")]
    poll_interval: u64,
    profile_dir: PathBuf,
    #[serde(default = "d_browser")]
    browser: String,
    credentials_file: PathBuf,
    #[serde(default)]
    attendance_writes: bool,
    #[serde(default)]
    presence_messages: BTreeMap<String, String>,
    #[serde(default)]
    mail: Option<MailConfig>,
    #[serde(default)]
    tailnet: Option<TailnetConfig>,
    #[serde(default)]
    work_units: Vec<String>,
}

fn d_region() -> String {
    "eu".into()
}
fn d_daily() -> f64 {
    8.0
}
fn d_weekly() -> f64 {
    40.0
}
fn d_workdays() -> Vec<String> {
    ["mon", "tue", "wed", "thu", "fri"]
        .map(String::from)
        .to_vec()
}
fn d_start_pages() -> Vec<String> {
    vec!["https://cliq.zoho.eu".into()]
}
fn d_poll() -> u64 {
    60
}
fn d_browser() -> String {
    "librewolf".into()
}

fn weekday(s: &str) -> anyhow::Result<Weekday> {
    use Weekday::*;
    Ok(match s {
        "mon" => Mon,
        "tue" => Tue,
        "wed" => Wed,
        "thu" => Thu,
        "fri" => Fri,
        "sat" => Sat,
        "sun" => Sun,
        _ => bail!("unknown workday {s:?} (use mon, tue, wed, thu, fri, sat, sun)"),
    })
}

/// The texts of the user's (German) Cliq statuses.
pub fn default_presence_messages() -> BTreeMap<String, String> {
    [
        ("available", "Verfügbar"),
        ("busy", "Beschäftigt"),
        ("away", "Abwesend"),
        ("dnd", "Nicht stören"),
        ("invisible", "Unsichtbar"),
    ]
    .map(|(code, msg)| (code.to_string(), msg.to_string()))
    .into()
}

/// The defaults with the configured texts on top; only the five presence codes are allowed.
fn presence_messages(custom: BTreeMap<String, String>) -> anyhow::Result<BTreeMap<String, String>> {
    let mut all = default_presence_messages();
    for (code, msg) in custom {
        if !all.contains_key(&code) {
            bail!(
                "unknown presence code {code:?} in presence_messages (use available, busy, away, dnd, invisible)"
            );
        }
        all.insert(code, msg);
    }
    Ok(all)
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Config> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let r: RawConfig =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        Ok(Config {
            workdays: r
                .workdays
                .iter()
                .map(|d| weekday(d))
                .collect::<anyhow::Result<_>>()?,
            region: r.region,
            daily_hours: r.daily_hours,
            weekly_hours: r.weekly_hours,
            start_pages: r.start_pages,
            poll_interval: r.poll_interval.max(30),
            profile_dir: r.profile_dir,
            browser: r.browser,
            credentials_file: r.credentials_file,
            attendance_writes: r.attendance_writes,
            presence_messages: presence_messages(r.presence_messages)?,
            mail: r.mail,
            tailnet: r.tailnet,
            work_units: r.work_units,
        })
    }
}

#[derive(Deserialize, Clone)]
pub struct Credentials {
    pub client_id: String,
    pub client_secret: String,
    pub refresh_token: String,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl Credentials {
    pub fn load(path: &Path) -> anyhow::Result<Credentials> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        // no `with_context` echoing the toml error: it quotes the offending line, which may hold a secret
        toml::from_str(&text).map_err(|_| {
            anyhow::anyhow!(
                "{}: expected client_id, client_secret, refresh_token",
                path.display()
            )
        })
    }
}

#[cfg(test)]
pub(crate) fn test_config() -> Config {
    use Weekday::*;
    Config {
        region: "eu".into(),
        daily_hours: 8.0,
        weekly_hours: 40.0,
        workdays: vec![Mon, Tue, Wed, Thu, Fri],
        start_pages: vec!["https://cliq.zoho.eu".into()],
        poll_interval: 60,
        profile_dir: PathBuf::from("/p"),
        browser: "librewolf".into(),
        credentials_file: PathBuf::from("/c"),
        attendance_writes: false,
        presence_messages: default_presence_messages(),
        mail: None,
        tailnet: None,
        work_units: vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Weekday::*;
    use std::io::Write;

    fn write_tmp(s: &str) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().unwrap();
        f.write_all(s.as_bytes()).unwrap();
        f
    }

    #[test]
    fn config_defaults() {
        let f = write_tmp("profile_dir=\"/p\"\ncredentials_file=\"/c\"");
        let c = Config::load(f.path()).unwrap();
        assert_eq!(c.region, "eu");
        assert_eq!(c.daily_hours, 8.0);
        assert_eq!(c.weekly_hours, 40.0);
        assert_eq!(c.workdays, vec![Mon, Tue, Wed, Thu, Fri]);
        assert_eq!(c.poll_interval, 60);
        assert_eq!(c.start_pages, vec!["https://cliq.zoho.eu"]);
        assert_eq!(c.browser, "librewolf");
        assert!(!c.attendance_writes);
        assert_eq!(c.presence_messages.len(), 5);
        assert_eq!(c.presence_messages["busy"], "Beschäftigt");
        assert_eq!(c.presence_messages["dnd"], "Nicht stören");
        assert_eq!(c.profile_dir, PathBuf::from("/p"));
        assert_eq!(c.credentials_file, PathBuf::from("/c"));
    }

    #[test]
    fn config_rejects_unknown_workday() {
        let f =
            write_tmp("profile_dir=\"/p\"\ncredentials_file=\"/c\"\nworkdays=[\"mon\",\"funday\"]");
        assert!(Config::load(f.path()).is_err());
    }

    #[test]
    fn config_clamps_poll_interval() {
        let f = write_tmp("profile_dir=\"/p\"\ncredentials_file=\"/c\"\npoll_interval=5");
        assert_eq!(Config::load(f.path()).unwrap().poll_interval, 30);
    }

    #[test]
    fn credentials_debug_hides_secrets() {
        let f = write_tmp("client_id=\"id1\"\nclient_secret=\"s3cret\"\nrefresh_token=\"r3fresh\"");
        let creds = Credentials::load(f.path()).unwrap();
        assert_eq!(creds.client_secret, "s3cret");
        let dbg = format!("{creds:?}");
        assert!(!dbg.contains("s3cret") && !dbg.contains("r3fresh"), "{dbg}");
    }

    #[test]
    fn config_presence_messages_override_defaults() {
        let f = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\n[presence_messages]\nbusy=\"Im Meeting\"",
        );
        let c = Config::load(f.path()).unwrap();
        assert_eq!(c.presence_messages["busy"], "Im Meeting");
        assert_eq!(c.presence_messages["available"], "Verfügbar");
    }

    #[test]
    fn config_rejects_unknown_presence_code() {
        let f = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\n[presence_messages]\nlunch=\"Mittag\"",
        );
        assert!(Config::load(f.path()).is_err());
    }

    #[test]
    fn config_mail_absent_is_none() {
        let f = write_tmp("profile_dir=\"/p\"\ncredentials_file=\"/c\"");
        assert_eq!(Config::load(f.path()).unwrap().mail, None);
        let f = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\n[mail]\nurl=\"https://mail.example.com\"\ntoken_file=\"/t\"\ncount=true\nnotify=false",
        );
        let m = Config::load(f.path()).unwrap().mail.unwrap();
        assert_eq!(
            m,
            MailConfig {
                url: "https://mail.example.com".into(),
                token_file: "/t".into(),
                count: true,
                notify: false
            }
        );
    }

    #[test]
    fn config_mail_rejects_unknown_key() {
        let f = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\n[mail]\nurl=\"u\"\ntoken_file=\"/t\"\ncount=true\nnotify=true\ntoken=\"x\"",
        );
        assert!(Config::load(f.path()).is_err());
        // and every key is required inside the table
        let f = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\n[mail]\nurl=\"u\"\ntoken_file=\"/t\"",
        );
        assert!(Config::load(f.path()).is_err());
    }

    #[test]
    fn config_work_units_default_empty() {
        let f = write_tmp("profile_dir=\"/p\"\ncredentials_file=\"/c\"");
        assert!(Config::load(f.path()).unwrap().work_units.is_empty());
        let f = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\nwork_units = [\"bitwarden-work.service\"]",
        );
        assert_eq!(
            Config::load(f.path()).unwrap().work_units,
            ["bitwarden-work.service"]
        );
    }

    #[test]
    fn config_tailnet_relative_socket() {
        let f = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\n[tailnet]\nunit=\"tailscale-work.service\"\nsocket=\"tailscale-work/tailscaled.sock\"",
        );
        let t = Config::load(f.path()).unwrap().tailnet.unwrap();
        assert_eq!(t.unit, "tailscale-work.service");
        assert_eq!(
            t.socket_path(),
            crate::ipc::runtime_dir().join("tailscale-work/tailscaled.sock")
        );
        let abs = TailnetConfig {
            unit: "u".into(),
            socket: "/run/x.sock".into(),
        };
        assert_eq!(abs.socket_path(), PathBuf::from("/run/x.sock"));
        assert_eq!(
            Config::load(write_tmp("profile_dir=\"/p\"\ncredentials_file=\"/c\"").path())
                .unwrap()
                .tailnet,
            None
        );
        let bad = write_tmp(
            "profile_dir=\"/p\"\ncredentials_file=\"/c\"\n[tailnet]\nunit=\"u\"\nsocket=\"s\"\nport=1",
        );
        assert!(Config::load(bad.path()).is_err());
    }
}
