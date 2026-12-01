use chrono::{DateTime, Local, TimeZone};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockGuard, MockServer, ResponseTemplate};
use workmode::config::{Config, Credentials};
use workmode::daemon::{self, BoxFut, BrowserOps, Deps, Tick};
use workmode::ipc::{self, Request};
use workmode::state::Notice;
use workmode::zoho::{Bases, ZohoClient};

const ME_IN: &str = include_str!("fixtures/me_in.json");
const ME_OUT: &str = include_str!("fixtures/me_out.json");
const STATUS_CURRENT: &str = include_str!("fixtures/status_current.json");
const ATTENDANCE: &str = include_str!("fixtures/attendance_day.json");
const ATTENDANCE_OPEN: &str = include_str!("fixtures/attendance_open.json");
const TOKEN: &str = include_str!("fixtures/token.json");
const USER_REPORT: &str = include_str!("fixtures/user_report.json");
const STATUSES: &str = include_str!("fixtures/statuses.json");

fn body(s: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(s, "application/json")
}

#[derive(Default)]
struct FakeBrowser {
    running: AtomicBool,
    opens: AtomicUsize,
    focuses: AtomicUsize,
    closes: AtomicUsize,
    urls: Mutex<Vec<String>>,
}

struct Browser(Arc<FakeBrowser>);

impl BrowserOps for Browser {
    fn running(&self) -> bool {
        self.0.running.load(SeqCst)
    }
    fn open(&self) -> BoxFut<'_> {
        Box::pin(async {
            self.0.opens.fetch_add(1, SeqCst);
            self.0.running.store(true, SeqCst);
            Ok(())
        })
    }
    fn focus(&self) -> BoxFut<'_> {
        Box::pin(async {
            self.0.focuses.fetch_add(1, SeqCst);
            Ok(())
        })
    }
    fn close(&self) -> BoxFut<'_> {
        Box::pin(async {
            self.0.closes.fetch_add(1, SeqCst);
            self.0.running.store(false, SeqCst);
            Ok(())
        })
    }
    fn open_url<'a>(&'a self, url: &'a str) -> BoxFut<'a> {
        Box::pin(async move {
            self.0.urls.lock().unwrap().push(url.to_string());
            Ok(())
        })
    }
}

struct Harness {
    server: MockServer,
    socket: PathBuf,
    _dir: tempfile::TempDir,
    ticks: mpsc::Sender<Tick>,
    notices: Arc<Mutex<Vec<Notice>>>,
    browser: Arc<FakeBrowser>,
    clock: Arc<Mutex<DateTime<Local>>>,
    cfg: Config,
}

fn config(writes: bool) -> Config {
    Config {
        region: "eu".into(),
        daily_hours: 8.0,
        weekly_hours: 40.0,
        workdays: vec![
            chrono::Weekday::Mon,
            chrono::Weekday::Tue,
            chrono::Weekday::Wed,
            chrono::Weekday::Thu,
            chrono::Weekday::Fri,
        ],
        start_pages: vec!["https://cliq.zoho.eu".into()],
        poll_interval: 60,
        profile_dir: "/nonexistent/profile".into(),
        browser: "librewolf".into(),
        credentials_file: "/nonexistent/credentials".into(),
        attendance_writes: writes,
        presence_messages: workmode::config::default_presence_messages(),
        mail: None,
    }
}

fn monday(h: u32, m: u32) -> DateTime<Local> {
    Local.with_ymd_and_hms(2026, 11, 30, h, m, 0).unwrap()
}

/// Token, presence and attendance answer by default; `me` is up to each test.
async fn zoho_server() -> MockServer {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/v2/token"))
        .respond_with(body(TOKEN))
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statuses/current"))
        .respond_with(body(STATUS_CURRENT))
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path("/people/api/attendance/getAttendanceEntries"))
        .respond_with(body(ATTENDANCE))
        .mount(&s)
        .await;
    Mock::given(method("GET"))
        .and(path("/people/api/attendance/getUserReport"))
        .respond_with(body(USER_REPORT))
        .mount(&s)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/v2/me/checkin"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&s)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/v2/me/checkout"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&s)
        .await;
    s
}

async fn mount_me(s: &MockServer, json: &str) -> MockGuard {
    Mock::given(method("GET"))
        .and(path("/api/v2/me"))
        .respond_with(body(json))
        .mount_as_scoped(s)
        .await
}

fn deps(server: &MockServer, cfg: &Config, h: Option<&Harness>) -> (Deps, mpsc::Sender<Tick>) {
    let u = server.uri();
    let creds = Credentials {
        client_id: "cid".into(),
        client_secret: "cs".into(),
        refresh_token: "rt".into(),
    };
    let zoho = ZohoClient::new(
        Bases {
            accounts: u.clone(),
            cliq: u.clone(),
            people: u,
        },
        creds,
        cfg.attendance_writes,
    );
    let (tx, rx) = mpsc::channel(16);
    let notices = h.map_or_else(Default::default, |h| h.notices.clone());
    let browser = h.map_or_else(Default::default, |h| h.browser.clone());
    let clock = h.map_or_else(|| Arc::new(Mutex::new(monday(10, 0))), |h| h.clock.clone());
    let deps = Deps {
        zoho,
        notifier: Box::new(move |n| notices.lock().unwrap().push(n)),
        browser: Box::new(Browser(browser)),
        ticks: rx,
        clock: Box::new(move || *clock.lock().unwrap()),
    };
    (deps, tx)
}

async fn wait_for_socket(p: &Path) {
    for _ in 0..200 {
        if ipc::call(p, &Request::Status).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("daemon did not come up");
}

async fn start(server: MockServer, cfg: Config, now: DateTime<Local>) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness {
        server,
        socket: dir.path().join("workmode.sock"),
        _dir: dir,
        ticks: mpsc::channel(1).0,
        notices: Default::default(),
        browser: Default::default(),
        clock: Arc::new(Mutex::new(now)),
        cfg,
    };
    let (d, tx) = deps(&h.server, &h.cfg, Some(&h));
    h.ticks = tx;
    tokio::spawn(daemon::run(h.cfg.clone(), d, h.socket.clone()));
    wait_for_socket(&h.socket).await;
    h
}

impl Harness {
    async fn call(&self, req: Request) -> Value {
        ipc::call(&self.socket, &req).await.unwrap()
    }
    async fn status(&self) -> Value {
        let r = self.call(Request::Status).await;
        assert_eq!(r["ok"], true, "{r}");
        r["state"].clone()
    }
    async fn hits(&self, method_: &str, p: &str) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == method_ && r.url.path() == p)
            .count()
    }
    fn notice_titles(&self) -> Vec<String> {
        self.notices
            .lock()
            .unwrap()
            .iter()
            .map(|n| n.title.clone())
            .collect()
    }
    async fn tick(&self, t: Tick) {
        self.ticks.send(t).await.unwrap();
    }
}

#[tokio::test]
async fn status_reflects_zoho() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    let st = h.status().await;
    assert_eq!(st["daemon_running"], true);
    assert_eq!(st["checked_in"], true);
    assert_eq!(st["checkin_text"], "Eingeloggt");
    assert_eq!(st["presence"]["code"], "busy");
    assert_eq!(st["hours"]["daily_target_secs"], 28800);
    // a daemon (re)started while checked in announces nothing
    assert!(h.notice_titles().is_empty());
}

#[tokio::test]
async fn start_checks_in_and_opens_browser() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_OUT).await;
    let h = start(s, config(true), monday(10, 0)).await;
    let r = h.call(Request::Start).await;
    assert_eq!(r["ok"], true, "{r}");
    h.status().await;
    assert_eq!(h.hits("PUT", "/api/v2/me/checkin").await, 1);
    assert_eq!(h.browser.opens.load(SeqCst), 1);
    assert!(h.notice_titles().is_empty(), "{:?}", h.notice_titles());
}

#[tokio::test]
async fn start_when_not_allowed_still_opens_browser() {
    let s = zoho_server().await;
    let _me = mount_me(
        &s,
        r#"{"checkin_status":false,"checkin_status_text":"Zum Einchecken vorgesehen","checkin_allowed":false}"#,
    )
    .await;
    let h = start(s, config(true), monday(10, 0)).await;
    let r = h.call(Request::Start).await;
    assert_eq!(r["ok"], false, "{r}");
    h.status().await;
    assert_eq!(h.hits("PUT", "/api/v2/me/checkin").await, 0);
    assert_eq!(h.notice_titles(), vec!["Work mode: check-in not allowed"]);
    assert_eq!(h.browser.opens.load(SeqCst), 1);
}

#[tokio::test]
async fn start_skips_when_already_checked_in() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    assert_eq!(h.hits("PUT", "/api/v2/me/checkin").await, 0);
    assert_eq!(h.browser.opens.load(SeqCst), 1);
}

#[tokio::test]
async fn writes_disabled_start_opens_browser_only() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_OUT).await;
    let h = start(s, config(false), monday(10, 0)).await;
    let r = h.call(Request::Start).await;
    assert_eq!(r["ok"], false);
    assert!(
        r["error"]
            .as_str()
            .unwrap()
            .contains("attendance writes are disabled"),
        "{r}"
    );
    h.status().await;
    assert_eq!(h.hits("PUT", "/api/v2/me/checkin").await, 0);
    assert_eq!(h.browser.opens.load(SeqCst), 1);
    assert!(h.notice_titles().is_empty(), "{:?}", h.notice_titles());
}

#[tokio::test]
async fn new_day_refetches_attendance() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(23, 59)).await;
    let count = |reqs: &[wiremock::Request], p: &str| {
        reqs.iter().filter(|r| r.url.path().ends_with(p)).count()
    };
    let reqs = h.server.received_requests().await.unwrap();
    assert_eq!(count(&reqs, "getAttendanceEntries"), 1);
    // Monday has no earlier days this week
    assert_eq!(count(&reqs, "getUserReport"), 0);
    *h.clock.lock().unwrap() = Local.with_ymd_and_hms(2026, 12, 1, 0, 1, 0).unwrap();
    h.tick(Tick::Hours).await;
    h.status().await;
    let reqs = h.server.received_requests().await.unwrap();
    assert_eq!(count(&reqs, "getAttendanceEntries"), 2);
    let report: Vec<_> = reqs
        .iter()
        .filter(|r| r.url.path().ends_with("getUserReport"))
        .collect();
    assert_eq!(report.len(), 1);
    let q: std::collections::HashMap<_, _> = report[0].url.query_pairs().into_owned().collect();
    assert_eq!(
        (q["sdate"].as_str(), q["edate"].as_str()),
        ("2026-11-30", "2026-11-30")
    );
    assert_eq!(q["emailId"], "jane.doe@example.com");
}

#[tokio::test]
async fn week_total_adds_the_report() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_OUT).await;
    let wednesday = Local.with_ymd_and_hms(2026, 12, 2, 10, 0, 0).unwrap();
    let h = start(s, config(true), wednesday).await;
    let st = h.status().await;
    // today 03:30 from the entries, earlier days 15:00 from the report
    assert_eq!(st["hours"]["today_secs"], 12600);
    assert_eq!(st["hours"]["week_secs"], 12600 + 15 * 3600);
    let reqs = h.server.received_requests().await.unwrap();
    let report = reqs
        .iter()
        .find(|r| r.url.path().ends_with("getUserReport"))
        .unwrap();
    let q: std::collections::HashMap<_, _> = report.url.query_pairs().into_owned().collect();
    assert_eq!(
        (q["sdate"].as_str(), q["edate"].as_str()),
        ("2026-11-30", "2026-12-01")
    );
    // the same day's Hours tick reuses it
    h.tick(Tick::Hours).await;
    h.status().await;
    let reqs = h.server.received_requests().await.unwrap();
    assert_eq!(
        reqs.iter()
            .filter(|r| r.url.path().ends_with("getUserReport"))
            .count(),
        1
    );
}

#[tokio::test]
async fn stop_checks_out_and_closes_browser() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    let r = h.call(Request::Stop).await;
    assert_eq!(r["ok"], true, "{r}");
    h.status().await;
    assert_eq!(h.hits("PUT", "/api/v2/me/checkout").await, 1);
    assert_eq!(h.browser.closes.load(SeqCst), 1);
    assert!(h.notice_titles().is_empty(), "{:?}", h.notice_titles());
}

#[tokio::test]
async fn watch_streams_changes() {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    let stream = tokio::net::UnixStream::connect(&h.socket).await.unwrap();
    let (r, mut w) = stream.into_split();
    w.write_all(b"{\"cmd\":\"watch\"}\n").await.unwrap();
    let mut lines = BufReader::new(r).lines();
    let first: Value = serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(first["checked_in"], true);
    drop(me);
    let _me = mount_me(&h.server, ME_OUT).await;
    *h.clock.lock().unwrap() = monday(10, 1);
    h.tick(Tick::Poll).await;
    let out = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let v: Value =
                serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
            if v["checked_in"] == false {
                return v;
            }
        }
    })
    .await
    .expect("no checked_in=false line");
    assert_eq!(out["daemon_running"], true);
    assert_eq!(h.notice_titles(), vec!["Checked out elsewhere"]);
}

#[tokio::test]
async fn rate_limited_endpoint_not_polled() {
    let s = zoho_server().await;
    Mock::given(method("GET"))
        .and(path("/api/v2/me"))
        .respond_with(ResponseTemplate::new(429))
        .mount(&s)
        .await;
    let h = start(s, config(true), monday(10, 0)).await;
    for _ in 0..3 {
        h.tick(Tick::Poll).await;
    }
    let st = h.status().await;
    assert_eq!(h.hits("GET", "/api/v2/me").await, 1);
    assert!(st["rate_limited_until"].as_i64().is_some(), "{st}");
    assert_eq!(st["error"]["kind"], "rate_limited");
    assert_eq!(st["presence"]["code"], "busy");
    assert_eq!(h.notice_titles(), vec!["Work mode: rate limited"]);
}

#[tokio::test]
async fn poll_error_keeps_values_and_recovery_clears_it() {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    drop(me);
    let failing = Mock::given(method("GET"))
        .and(path("/api/v2/me"))
        .and(query_param("source", "remote_tools"))
        .respond_with(ResponseTemplate::new(500))
        .mount_as_scoped(&h.server)
        .await;
    h.tick(Tick::Poll).await;
    let st = h.status().await;
    assert_eq!(st["checked_in"], true);
    assert_eq!(st["error"]["kind"], "api");
    drop(failing);
    let _me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    let st = h.status().await;
    assert_eq!(st["error"], Value::Null);
    assert_eq!(h.notice_titles(), vec!["Work mode: Zoho error"]);
}

#[tokio::test]
async fn second_daemon_refuses() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    let (d, _tx) = deps(&h.server, &h.cfg, None);
    let err = daemon::run(h.cfg.clone(), d, h.socket.clone())
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("another workmode daemon is running"),
        "{err}"
    );
    assert_eq!(h.status().await["checked_in"], true);
}

#[tokio::test]
async fn stale_socket_replaced() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("workmode.sock");
    std::fs::write(&socket, "left over").unwrap();
    let cfg = config(true);
    let (d, _tx) = deps(&s, &cfg, None);
    tokio::spawn(daemon::run(cfg, d, socket.clone()));
    wait_for_socket(&socket).await;
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(&socket).unwrap().permissions().mode() & 0o777,
        0o600
    );
}

fn attendance_hits(reqs: &[wiremock::Request]) -> usize {
    reqs.iter()
        .filter(|r| r.url.path().ends_with("getAttendanceEntries"))
        .count()
}

#[tokio::test]
async fn refresh_does_not_hammer_a_failing_login() {
    let s = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/v2/token"))
        .respond_with(body(r#"{"error":"invalid_client"}"#))
        .mount(&s)
        .await;
    let h = start(s, config(true), monday(10, 0)).await;
    assert_eq!(h.hits("POST", "/oauth/v2/token").await, 1);
    h.call(Request::Refresh).await;
    h.call(Request::Refresh).await;
    h.call(Request::Refresh).await;
    // one refresh may end the auth pause; more within a minute may not
    assert_eq!(h.hits("POST", "/oauth/v2/token").await, 2);
}

#[tokio::test]
async fn attendance_error_clears_on_next_hours_tick() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    // one failing answer (not a scoped mock: wiremock deactivates the wrong mock when a scoped one has a priority)
    Mock::given(method("GET"))
        .and(path("/people/api/attendance/getAttendanceEntries"))
        .respond_with(ResponseTemplate::new(503))
        .with_priority(1)
        .up_to_n_times(1)
        .mount(&h.server)
        .await;
    h.tick(Tick::Attendance).await;
    assert_eq!(h.status().await["error"]["kind"], "api");
    h.tick(Tick::Hours).await;
    assert_eq!(h.status().await["error"], Value::Null);
}

#[tokio::test]
async fn elsewhere_checkout_refetches_attendance() {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    let before = attendance_hits(&h.server.received_requests().await.unwrap());
    drop(me);
    let _me = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    h.status().await;
    assert_eq!(
        attendance_hits(&h.server.received_requests().await.unwrap()),
        before + 1
    );
}

#[tokio::test]
async fn own_checkin_refetches_attendance_on_next_poll() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_OUT).await;
    let h = start(s, config(true), monday(10, 0)).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    // the reply comes before the follow-up refresh; a status call waits for it
    h.status().await;
    let after_start = attendance_hits(&h.server.received_requests().await.unwrap());
    h.tick(Tick::Poll).await;
    h.status().await;
    // Zoho People may take a moment to see the check-in
    assert_eq!(
        attendance_hits(&h.server.received_requests().await.unwrap()),
        after_start + 1
    );
    h.tick(Tick::Poll).await;
    h.status().await;
    assert_eq!(
        attendance_hits(&h.server.received_requests().await.unwrap()),
        after_start + 1
    );
}

#[tokio::test]
async fn repeated_start_sends_one_checkin() {
    let s = zoho_server().await;
    // Zoho keeps saying "out", e.g. because /me lags behind the check-in
    let _me = mount_me(&s, ME_OUT).await;
    let h = start(s, config(true), monday(10, 0)).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    let r = h.call(Request::Start).await;
    assert_eq!(r["ok"], false, "{r}");
    assert!(
        r["error"].as_str().unwrap().contains("not confirmed"),
        "{r}"
    );
    assert_eq!(h.hits("PUT", "/api/v2/me/checkin").await, 1);
    assert_eq!(h.browser.opens.load(SeqCst), 2);
    // after the guard window a new attempt is allowed
    *h.clock.lock().unwrap() = monday(10, 11);
    assert_eq!(h.call(Request::Start).await["ok"], true);
    assert_eq!(h.hits("PUT", "/api/v2/me/checkin").await, 2);
}

#[tokio::test]
async fn presence_uses_the_configured_message() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    Mock::given(method("GET"))
        .and(path("/api/v2/statuses"))
        .respond_with(body(STATUSES))
        .mount(&s)
        .await;
    Mock::given(method("PUT"))
        .and(path("/api/v2/statuses/100000000000001/set"))
        .respond_with(ResponseTemplate::new(204))
        .mount(&s)
        .await;
    let h = start(s, config(true), monday(10, 0)).await;
    let r = h
        .call(Request::Presence {
            code: "busy".into(),
        })
        .await;
    assert_eq!(r["ok"], true, "{r}");
    // "busy" is the saved "Bei der Arbeit": set it, create nothing
    assert_eq!(
        h.hits("PUT", "/api/v2/statuses/100000000000001/set").await,
        1
    );
    assert_eq!(h.hits("POST", "/api/v2/statuses").await, 0);
}

async fn mount_entries(s: &MockServer, entries: Value) {
    let v = serde_json::json!({"entries": entries, "firstIn": "-", "lastOut": "-", "totalHrs": "00:00", "status": ""});
    Mock::given(method("GET"))
        .and(path("/people/api/attendance/getAttendanceEntries"))
        .respond_with(ResponseTemplate::new(200).set_body_json(v))
        .with_priority(1)
        .mount(s)
        .await;
}

#[tokio::test]
async fn open_entry_runs_instead_of_the_cliq_session() {
    let s = zoho_server().await;
    // Cliq says checked in since 07:48; People has 07:48-07:49 closed and 08:16 open ("totalHrs":"00:01")
    let _me = mount_me(&s, ME_IN).await;
    Mock::given(method("GET"))
        .and(path("/people/api/attendance/getAttendanceEntries"))
        .respond_with(body(ATTENDANCE_OPEN))
        .with_priority(1)
        .mount(&s)
        .await;
    let h = start(
        s,
        config(true),
        Local.with_ymd_and_hms(2026, 12, 1, 8, 46, 0).unwrap(),
    )
    .await;
    let st = h.status().await;
    // the closed minute plus the open entry's 30 min
    assert_eq!(st["hours"]["today_secs"], 60 + 1800);
    assert_eq!(
        st["last_checkout"],
        Local
            .with_ymd_and_hms(2026, 12, 1, 7, 49, 0)
            .unwrap()
            .timestamp()
    );
}

#[tokio::test]
async fn cliq_session_runs_without_entries() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    mount_entries(&s, serde_json::json!([])).await;
    // 10 min after Cliq's checkin_time (1796107680000 ms), in any time zone
    let h = start(
        s,
        config(true),
        Local.timestamp_opt(1796107680 + 600, 0).unwrap(),
    )
    .await;
    assert_eq!(h.status().await["hours"]["today_secs"], 600);
}

#[tokio::test]
async fn presence_change_is_judged_by_the_configured_text() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    assert_eq!(h.status().await["presence"]["code"], "busy");
    // Zoho keeps the code "busy" for the saved "Verfügbar", which Cliq shows as available
    Mock::given(method("GET"))
        .and(path("/api/v2/statuses/current"))
        .respond_with(body(r#"{"data":{"code":"busy","id":"100000000000032","message":"Verfügbar"},"type":"status_message"}"#))
        .with_priority(1)
        .mount(&h.server)
        .await;
    h.tick(Tick::Poll).await;
    let st = h.status().await;
    assert_eq!(st["presence"]["code"], "available");
    assert_eq!(st["presence"]["message"], "Verfügbar");
    assert_eq!(h.notice_titles(), vec!["Status changed elsewhere"]);
}

#[tokio::test]
async fn browser_open_url_calls_ops() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    let open = |url: Option<&str>| Request::Browser {
        action: "open_url".into(),
        url: url.map(String::from),
    };
    assert_eq!(
        h.call(open(Some("https://mail.example.com/"))).await["ok"],
        true
    );
    assert_eq!(
        *h.browser.urls.lock().unwrap(),
        vec!["https://mail.example.com/"]
    );
    // only web urls; anything else could be read as a browser flag
    for bad in [Some("--profile=/tmp/x"), Some("file:///etc/passwd"), None] {
        let r = h.call(open(bad)).await;
        assert_eq!(r["ok"], false, "{bad:?}: {r}");
    }
    assert_eq!(h.browser.urls.lock().unwrap().len(), 1);
}
