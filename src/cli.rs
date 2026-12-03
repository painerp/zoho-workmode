use crate::browser;
use crate::config::{Config, Credentials};
use crate::daemon::{self, BoxFut, BrowserOps, Deps, TailnetDeps, Tick, UnitOps};
use crate::gate;
use crate::ipc::{self, Request};
use crate::mail::MailClient;
use crate::notify;
use crate::state::{self, Notice, error_info};
use crate::tailnet;
use crate::zoho::{self, Bases, Endpoint, PRESENCE_CODES, ZohoClient};
use anyhow::{Context, bail};
use chrono::{Local, NaiveDate, TimeZone};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::Value;
use std::io::{self, BufRead};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(
    name = "workmode",
    version,
    about = "Zoho Cliq check-in, presence and work hours, polled by one daemon"
)]
pub struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the daemon, the only process that talks to Zoho
    Daemon {
        #[arg(long)]
        config: PathBuf,
    },
    /// Show the current state
    Status {
        /// Print the state as JSON
        #[arg(long)]
        json: bool,
    },
    /// Check in and open the work browser
    Start,
    /// Check out and close the work browser
    Stop,
    /// Set the Cliq presence
    Presence {
        #[arg(value_parser = PRESENCE_CODES)]
        code: String,
    },
    /// Open, focus or close the work browser
    Browser {
        action: BrowserAction,
        /// `open-url` only
        url: Option<String>,
    },
    /// The work tailnet: on/off by hand, and the SSH helpers
    Tailnet {
        #[command(subcommand)]
        cmd: TailnetCmd,
    },
    /// Turn the mail count and mail notifications on or off (until the daemon restarts)
    MailSettings {
        #[arg(long)]
        count: OnOff,
        #[arg(long)]
        notify: OnOff,
    },
    /// Poll Zoho now
    Refresh,
    /// Print the state as one JSON line now and on every change
    Watch,
    /// Exchange a Self Client grant code for a refresh token (asks for the client secret on stdin)
    Auth {
        #[arg(long, default_value = "eu")]
        region: String,
        #[arg(long)]
        client_id: String,
        grant_code: String,
    },
    /// Send one test notification the way the daemon does (no Zoho call)
    #[command(hide = true)]
    NotifyTest {
        /// opened in the work browser (through the daemon) when the notification is clicked
        url: Option<String>,
    },
    /// Print the raw Zoho JSON of one read call, bypassing the daemon
    Raw {
        what: RawWhat,
        /// `report` only: first and last day (YYYY-MM-DD)
        dates: Vec<NaiveDate>,
        #[arg(long)]
        config: PathBuf,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum BrowserAction {
    Open,
    Focus,
    Close,
    /// open a web page in the work browser
    OpenUrl,
}

#[derive(Clone, Copy, ValueEnum)]
enum RawWhat {
    Me,
    Status,
    Statuses,
    /// today's entries
    Attendance,
    /// your attendance report for a date range
    Report,
    /// mailflow's unread counts and unread INBOX list
    Mail,
}

#[derive(Subcommand)]
enum TailnetCmd {
    /// Turn the work tailnet on (until the next check-in or check-out)
    On,
    /// Turn the work tailnet off (until the next check-in or check-out)
    Off,
    /// Exit 0 if HOST is a work host for SSH; reads the work-hosts file only and never prints anything
    IsWork { host: String },
    /// Connect stdin/stdout to HOST:PORT through the work tailnet gate (an ssh ProxyCommand)
    Nc { host: String, port: u16 },
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
enum OnOff {
    On,
    Off,
}

/// Exit code 0 on success; otherwise the message on stderr and 1.
pub async fn main() -> std::process::ExitCode {
    // before clap, which would print for odd arguments: ssh's `Match exec` runs this for every connection and shows
    // its stderr, so whatever it gets, it answers by exit code only
    let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    if args.get(1).is_some_and(|a| a == "tailnet") && args.get(2).is_some_and(|a| a == "is-work") {
        let host = (args.len() == 4).then(|| args[3].to_str()).flatten();
        let work =
            host.is_some_and(|h| tailnet::hosts_file_is_work(&tailnet::hosts_file_path(), h));
        return if work {
            std::process::ExitCode::SUCCESS
        } else {
            std::process::ExitCode::FAILURE
        };
    }
    match run(Cli::parse()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    let action = match cli.cmd {
        Cmd::Daemon { config } => return run_daemon(&config).await,
        Cmd::Status { json } => return status(json).await,
        Cmd::Watch => {
            // returns only once stdout is gone, i.e. the consumer quit
            watch_loop(&ipc::socket_path(), &mut tokio::io::stdout()).await;
            return Ok(());
        }
        Cmd::Auth {
            region,
            client_id,
            grant_code,
        } => return auth(&region, &client_id, &grant_code).await,
        Cmd::NotifyTest { url } => {
            let n = Notice {
                title: "Work mode: test".into(),
                body: "Notifications work".into(),
                open_url: url,
            };
            let shown = notify::show(zbus::Connection::session().await?, &n).await?;
            println!("sent, notification id {}", shown.id);
            if let Some(url) = &n.open_url {
                println!("waiting for a click or for the notification to close");
                if shown.clicked().await {
                    println!("clicked");
                    open_from_click(url).await;
                } else {
                    println!("closed");
                }
            }
            return Ok(());
        }
        Cmd::Raw {
            what,
            dates,
            config,
        } => return raw(what, &dates, &config).await,
        Cmd::Start => Request::Start,
        Cmd::Stop => Request::Stop,
        Cmd::Presence { code } => Request::Presence { code },
        Cmd::Browser { action, url } => {
            let action = match (action, &url) {
                (BrowserAction::Open, None) => "open",
                (BrowserAction::Focus, None) => "focus",
                (BrowserAction::Close, None) => "close",
                (BrowserAction::OpenUrl, Some(_)) => "open_url",
                (BrowserAction::OpenUrl, None) => {
                    bail!("open-url needs a url: workmode browser open-url https://…")
                }
                _ => bail!("only open-url takes a url"),
            };
            Request::Browser {
                action: action.into(),
                url,
            }
        }
        Cmd::Refresh => Request::Refresh,
        Cmd::Tailnet { cmd } => match cmd {
            TailnetCmd::On => Request::Tailnet {
                action: "on".into(),
            },
            TailnetCmd::Off => Request::Tailnet {
                action: "off".into(),
            },
            // ssh's `Match exec` runs this for every connection and shows its stderr: exit code only, no output
            TailnetCmd::IsWork { host } => std::process::exit(
                if tailnet::hosts_file_is_work(&tailnet::hosts_file_path(), &host) {
                    0
                } else {
                    1
                },
            ),
            TailnetCmd::Nc { host, port } => return nc(&host, port).await,
        },
        Cmd::MailSettings { count, notify } => Request::MailSettings {
            count: count == OnOff::On,
            notify: notify == OnOff::On,
        },
    };
    request(&action).await.map(drop)
}

/// The state from an `ok` reply; the daemon's message as the error otherwise.
async fn request(req: &Request) -> anyhow::Result<Value> {
    let path = ipc::socket_path();
    let reply = ipc::call(&path, req)
        .await
        .context("is the workmode daemon running?")?;
    if reply["ok"] != true {
        bail!(
            "{}",
            reply["error"]
                .as_str()
                .unwrap_or("the daemon sent no error message")
        );
    }
    Ok(reply["state"].clone())
}

async fn status(json: bool) -> anyhow::Result<()> {
    let state = request(&Request::Status).await?;
    println!(
        "{}",
        if json {
            state.to_string()
        } else {
            status_line(&state)
        }
    );
    Ok(())
}

fn hm(secs: &Value) -> String {
    let s = secs.as_u64().unwrap_or(0);
    format!("{}:{:02}", s / 3600, s % 3600 / 60)
}

fn clock(t: &Value) -> Option<String> {
    Some(
        Local
            .timestamp_opt(t.as_i64()?, 0)
            .single()?
            .format("%H:%M")
            .to_string(),
    )
}

/// e.g. `Remote In since 08:12 · Available · today 5:42/8:00 · week 23:12/40:00`
pub fn status_line(s: &Value) -> String {
    let text = s["checkin_text"].as_str().unwrap_or("");
    let checkin = match (s["last_sync"].is_null(), s["checked_in"] == true) {
        (true, _) => "not synced yet".to_string(),
        (false, true) => {
            clock(&s["checkin_since"]).map_or(text.to_string(), |t| format!("{text} since {t}"))
        }
        (false, false) => clock(&s["last_checkout"])
            .map_or("Out".to_string(), |t| format!("Out (last check-out {t})")),
    };
    let h = &s["hours"];
    let today = match h["workday"] == true {
        true => format!(
            "today {}/{}",
            hm(&h["today_secs"]),
            hm(&h["daily_target_secs"])
        ),
        false => format!("today {}", hm(&h["today_secs"])),
    };
    let mut parts = vec![
        checkin,
        s["presence"]["message"]
            .as_str()
            .unwrap_or("presence unknown")
            .to_string(),
        today,
        format!(
            "week {}/{}",
            hm(&h["week_secs"]),
            hm(&h["weekly_target_secs"])
        ),
    ];
    if let Some(m) = s["error"]["message"].as_str() {
        parts.push(format!("error: {m}"));
    }
    parts.join(" · ")
}

async fn emit(out: &mut (impl AsyncWrite + Unpin), line: &str) -> io::Result<()> {
    out.write_all(format!("{line}\n").as_bytes()).await?;
    out.flush().await
}

/// Prints the daemon's state lines forever; `{"daemon_running":false}` for every failed (re)connect, retrying
/// every 2 s. Returns only when `out` can no longer be written.
pub async fn watch_loop(path: &Path, out: &mut (impl AsyncWrite + Unpin)) -> io::Error {
    loop {
        if let Ok(stream) = UnixStream::connect(path).await {
            let (r, mut w) = stream.into_split();
            if w.write_all(b"{\"cmd\":\"watch\"}\n").await.is_ok() {
                let mut lines = BufReader::new(r).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Err(e) = emit(out, &line).await {
                        return e;
                    }
                }
            }
        }
        if let Err(e) = emit(out, r#"{"daemon_running":false}"#).await {
            return e;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Without echo when stdin is a terminal.
fn read_secret(prompt: &str) -> io::Result<String> {
    eprint!("{prompt}");
    // SAFETY: termios is plain data; tcgetattr fills it or fails (stdin not a tty)
    let mut old: libc::termios = unsafe { std::mem::zeroed() };
    let tty = unsafe { libc::tcgetattr(0, &mut old) } == 0;
    if tty {
        let mut quiet = old;
        quiet.c_lflag &= !libc::ECHO;
        // SAFETY: restoring/setting attributes of fd 0 with a termios read from it
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &quiet) };
    }
    let mut line = String::new();
    let read = io::stdin().lock().read_line(&mut line);
    if tty {
        unsafe { libc::tcsetattr(0, libc::TCSANOW, &old) };
        eprintln!();
    }
    read?;
    Ok(line.trim().to_string())
}

async fn auth(region: &str, client_id: &str, grant_code: &str) -> anyhow::Result<()> {
    let secret = read_secret("client secret: ")?;
    let token =
        zoho::exchange_grant(&Bases::for_region(region), client_id, &secret, grant_code).await?;
    println!("refresh_token = {}", toml::Value::String(token));
    Ok(())
}

async fn raw(what: RawWhat, dates: &[NaiveDate], config: &Path) -> anyhow::Result<()> {
    match (what, dates) {
        (RawWhat::Report, [_, _])
        | (
            RawWhat::Me | RawWhat::Status | RawWhat::Statuses | RawWhat::Attendance | RawWhat::Mail,
            [],
        ) => {}
        (RawWhat::Report, _) => {
            bail!("`report` takes the first and the last day: raw report 2026-11-23 2026-11-28")
        }
        _ => bail!("only `report` takes dates"),
    }
    let cfg = Config::load(config)?;
    if let RawWhat::Mail = what {
        let Some(m) = &cfg.mail else {
            bail!("no [mail] table in {}", config.display())
        };
        // GET only, like the daemon
        let client = MailClient::new(&m.url, read_mail_token(&m.token_file));
        let msg = |e: zoho::ZohoError| anyhow::anyhow!(state::mail_error_info(&e).message);
        let v = serde_json::json!({
            "unread-counts": client.raw_counts().await.map_err(msg)?,
            "messages": client.raw_list().await.map_err(msg)?,
        });
        println!("{}", serde_json::to_string_pretty(&v)?);
        return Ok(());
    }
    let creds = Credentials::load(&cfg.credentials_file)?;
    // read calls only, and the write guard off regardless of the config
    let mut client = ZohoClient::new(Bases::for_region(&cfg.region), creds, false)
        .with_token_cache(ipc::token_cache_path());
    let zoho_error = |e: zoho::ZohoError| anyhow::anyhow!(error_info(&e).message);
    let v = match what {
        RawWhat::Me => client.raw_get(Endpoint::Me).await,
        RawWhat::Status => client.raw_get(Endpoint::StatusCurrent).await,
        RawWhat::Statuses => client.raw_get(Endpoint::Statuses).await,
        RawWhat::Attendance => client.raw_get(Endpoint::Attendance).await,
        RawWhat::Mail => unreachable!("handled above"),
        RawWhat::Report => {
            let email = client
                .me()
                .await
                .map_err(zoho_error)?
                .email
                .context("`me` returned no email_id")?;
            client.raw_report(dates[0], dates[1], &email).await
        }
    }
    .map_err(zoho_error)?;
    println!("{}", serde_json::to_string_pretty(&v)?);
    Ok(())
}

/// `systemctl --user start|stop` (start is a no-op for a running unit).
struct SystemUnits;

impl UnitOps for SystemUnits {
    fn start<'a>(&'a self, unit: &'a str) -> BoxFut<'a> {
        Box::pin(async move { tailnet::run_ok("systemctl", &["--user", "start", unit]).await })
    }
    fn stop<'a>(&'a self, unit: &'a str) -> BoxFut<'a> {
        Box::pin(async move { tailnet::run_ok("systemctl", &["--user", "stop", unit]).await })
    }
}

struct WorkBrowser(Config);

impl BrowserOps for WorkBrowser {
    fn running(&self) -> bool {
        browser::running_pid(&self.0.profile_dir).is_some()
    }
    fn open(&self) -> BoxFut<'_> {
        Box::pin(browser::open(&self.0))
    }
    fn focus(&self) -> BoxFut<'_> {
        Box::pin(browser::focus())
    }
    fn close(&self) -> BoxFut<'_> {
        Box::pin(browser::close(&self.0.profile_dir))
    }
    fn open_url<'a>(&'a self, url: &'a str) -> BoxFut<'a> {
        Box::pin(browser::open_url(&self.0, url))
    }
}

/// The daemon owns the work browser, so a click goes through its socket.
async fn open_from_click(url: &str) {
    let req = Request::Browser {
        action: "open_url".into(),
        url: Some(url.into()),
    };
    match ipc::call(&ipc::socket_path(), &req).await {
        Ok(v) if v["ok"] == true => {}
        Ok(v) => eprintln!("notification click: {}", v["error"]),
        Err(e) => eprintln!("notification click: {e:#}"),
    }
}

/// Shows `n` without holding up the daemon loop; a notice with a URL waits for its click.
fn notify(n: Notice) {
    tokio::spawn(async move {
        let shown = match zbus::Connection::session().await {
            Ok(conn) => notify::show(conn, &n).await,
            Err(e) => Err(e),
        };
        match (shown, &n.open_url) {
            (Err(e), _) => eprintln!("notification: {e}"),
            (Ok(shown), Some(url)) => {
                if shown.clicked().await {
                    open_from_click(url).await;
                }
            }
            (Ok(_), None) => {}
        }
    });
}

/// Feeds `tick` every `secs`; the first one after a full period (startup syncs by itself).
fn every(tx: &mpsc::Sender<Tick>, secs: u64, tick: Tick) {
    let tx = tx.clone();
    tokio::spawn(async move {
        let period = Duration::from_secs(secs);
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if tx.send(tick).await.is_err() {
                return;
            }
        }
    });
}

/// The mailflow token (trimmed). Unreadable → empty: mail then shows an auth error instead of the daemon not starting.
fn read_mail_token(path: &Path) -> String {
    std::fs::read_to_string(path)
        .map(|t| t.trim().to_string())
        .unwrap_or_else(|e| {
            eprintln!("mail: reading {}: {e}", path.display());
            String::new()
        })
}

/// stdin/stdout ↔ HOST:PORT through the gate; refused → error, exit 1.
async fn nc(host: &str, port: u16) -> anyhow::Result<()> {
    let stream = gate::socks_connect(tailnet::GATE_ADDR, host, port)
        .await
        .with_context(|| format!("work tailnet: {host}:{port}"))?;
    let (mut r, mut w) = stream.into_split();
    tokio::spawn(async move {
        _ = tokio::io::copy(&mut tokio::io::stdin(), &mut w).await;
        _ = w.shutdown().await;
    });
    tokio::io::copy(&mut r, &mut tokio::io::stdout()).await?;
    tokio::io::stdout().flush().await?;
    // the stdin reader may still block; the connection is over
    std::process::exit(0)
}

/// Binds the gate first: if its address is taken, the daemon does not run (that listener would get the work traffic).
async fn tailnet_deps(
    t: &crate::config::TailnetConfig,
    gate_addr: &str,
) -> anyhow::Result<TailnetDeps> {
    let listener = gate::bind(gate_addr).await?;
    let (snapshots, gate_view) = tokio::sync::watch::channel(None);
    let dialer = gate::LocalApiDialer {
        socket: t.socket_path(),
    };
    tokio::spawn(async move {
        if let Err(e) = gate::serve_on(listener, gate_view, dialer).await {
            eprintln!("work tailnet gate: {e:#}");
        }
    });
    Ok(TailnetDeps {
        ops: Arc::new(tailnet::SystemTailnet::new(t)),
        snapshots,
        hosts_file: tailnet::hosts_file_path(),
    })
}

async fn run_daemon(config: &Path) -> anyhow::Result<()> {
    let cfg = Config::load(config)?;
    let creds = Credentials::load(&cfg.credentials_file)?;
    let zoho = ZohoClient::new(Bases::for_region(&cfg.region), creds, cfg.attendance_writes)
        .with_token_cache(ipc::token_cache_path());
    let (tx, ticks) = mpsc::channel(8);
    every(&tx, cfg.poll_interval, Tick::Poll);
    every(&tx, 60, Tick::Hours);
    every(&tx, 900, Tick::Attendance);
    every(&tx, 60, Tick::Mail);
    let mail = cfg
        .mail
        .as_ref()
        .map(|m| MailClient::new(&m.url, read_mail_token(&m.token_file)));
    let tailnet = match &cfg.tailnet {
        Some(t) => Some(tailnet_deps(t, tailnet::GATE_ADDR).await?),
        None => None,
    };
    let deps = Deps {
        zoho,
        notifier: Box::new(notify),
        browser: Box::new(WorkBrowser(cfg.clone())),
        ticks,
        clock: Box::new(Local::now),
        mail,
        tailnet,
        units: Arc::new(SystemUnits),
    };
    daemon::run(cfg, deps, ipc::socket_path()).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{Hours, Presence, State};
    use chrono::TimeZone;

    #[tokio::test]
    async fn watch_prints_daemon_down() {
        let dir = tempfile::tempdir().unwrap();
        let mut out = Vec::new();
        let r = tokio::time::timeout(
            Duration::from_millis(100),
            watch_loop(&dir.path().join("none.sock"), &mut out),
        )
        .await;
        assert!(r.is_err(), "watch_loop returned");
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "{\"daemon_running\":false}\n"
        );
    }

    #[test]
    fn status_line_format() {
        let since = Local
            .with_ymd_and_hms(2026, 11, 30, 8, 12, 0)
            .unwrap()
            .timestamp();
        let state = State {
            daemon_running: true,
            checked_in: true,
            checkin_since: Some(since),
            checkin_text: "Remote In".into(),
            checkin_allowed: true,
            attendance_writes: true,
            last_checkout: None,
            presence: Some(Presence {
                code: "available".into(),
                message: "Available".into(),
            }),
            hours: Hours {
                today_secs: 20520,
                week_secs: 83520,
                daily_target_secs: 28800,
                weekly_target_secs: 144000,
                workday: true,
            },
            browser_running: true,
            last_sync: Some(since),
            rate_limited_until: None,
            error: None,
            mail: None,
            tailnet: None,
        };
        let v = serde_json::to_value(&state).unwrap();
        assert_eq!(
            status_line(&v),
            "Remote In since 08:12 · Available · today 5:42/8:00 · week 23:12/40:00"
        );
    }

    #[tokio::test]
    async fn a_taken_gate_address_stops_the_daemon() {
        // something else on the gate's address would get all work traffic: refuse to run instead
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = taken.local_addr().unwrap().to_string();
        let t = crate::config::TailnetConfig {
            unit: "u".into(),
            socket: "/nonexistent.sock".into(),
        };
        let err = tailnet_deps(&t, &addr).await.err().expect("refused");
        assert!(format!("{err:#}").contains(&addr), "{err:#}");
        drop(taken);
        assert!(tailnet_deps(&t, &addr).await.is_ok());
    }
}
