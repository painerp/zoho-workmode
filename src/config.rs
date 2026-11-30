use anyhow::{Context, bail};
use chrono::Weekday;
use serde::Deserialize;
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
}
