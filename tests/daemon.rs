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
use workmode::daemon::{self, BoxFut, BrowserOps, Deps, Tick, UnitOps};
use workmode::ipc::{self, Request};
use workmode::mail::MailClient;
use workmode::state::Notice;
use workmode::tailnet::{OpFut, TailnetOps};
use workmode::zoho::{Bases, ZohoClient};

const ME_IN: &str = include_str!("fixtures/me_in.json");
const ME_OUT: &str = include_str!("fixtures/me_out.json");
const STATUS_CURRENT: &str = include_str!("fixtures/status_current.json");
const ATTENDANCE: &str = include_str!("fixtures/attendance_day.json");
const ATTENDANCE_OPEN: &str = include_str!("fixtures/attendance_open.json");
const TOKEN: &str = include_str!("fixtures/token.json");
const USER_REPORT: &str = include_str!("fixtures/user_report.json");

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

/// Records `start <unit>` / `stop <unit>`; with `fail`, every call fails like a missing unit.
#[derive(Default)]
struct FakeUnits {
    calls: Mutex<Vec<String>>,
    fail: AtomicBool,
}

impl FakeUnits {
    fn call<'a>(&'a self, what: &str, unit: &'a str) -> BoxFut<'a> {
        self.calls.lock().unwrap().push(format!("{what} {unit}"));
        let fail = self.fail.load(SeqCst);
        Box::pin(async move {
            anyhow::ensure!(!fail, "Unit {unit} not found.");
            Ok(())
        })
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

struct Units(Arc<FakeUnits>);

impl UnitOps for Units {
    fn start<'a>(&'a self, unit: &'a str) -> BoxFut<'a> {
        self.0.call("start", unit)
    }
    fn stop<'a>(&'a self, unit: &'a str) -> BoxFut<'a> {
        self.0.call("stop", unit)
    }
}

struct Harness {
    units: Arc<FakeUnits>,
    server: MockServer,
    socket: PathBuf,
    _dir: tempfile::TempDir,
    ticks: mpsc::Sender<Tick>,
    notices: Arc<Mutex<Vec<Notice>>>,
    browser: Arc<FakeBrowser>,
    clock: Arc<Mutex<DateTime<Local>>>,
    cfg: Config,
    tailnet: Option<Arc<FakeTailnet>>,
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
        tailnet: None,
        work_units: vec![],
    }
}

fn monday(h: u32, m: u32) -> DateTime<Local> {
    Local.with_ymd_and_hms(2026, 11, 30, h, m, 0).unwrap()
}

#[tokio::test]
async fn a_scoped_mock_may_outlive_its_server() {
    // tests declare `me` guards before the harness, so a guard drops after the server; meanwhile another test
    // must not get that server and reset it (the guard then panics on its stale mock id)
    let s = zoho_server().await;
    let guard = mount_me(&s, ME_IN).await;
    drop(s);
    let _next = zoho_server().await;
    drop(guard);
}

/// Every test gets its own server, never one from wiremock's pool: a pooled server goes back to the pool when the
/// harness drops, another test resets it, and a scoped guard dropped after the harness panics on its stale mock.
async fn own_server() -> MockServer {
    MockServer::builder().start().await
}

/// Token, presence and attendance answer by default; `me` is up to each test.
async fn zoho_server() -> MockServer {
    let s = own_server().await;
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
    let units = h.map_or_else(Default::default, |h| h.units.clone());
    let clock = h.map_or_else(|| Arc::new(Mutex::new(monday(10, 0))), |h| h.clock.clone());
    let deps = Deps {
        zoho,
        notifier: Box::new(move |n| notices.lock().unwrap().push(n)),
        browser: Box::new(Browser(browser)),
        ticks: rx,
        clock: Box::new(move || *clock.lock().unwrap()),
        mail: cfg
            .mail
            .as_ref()
            .map(|m| MailClient::new(&m.url, "mfat_test".into())),
        tailnet: None,
        units: Arc::new(Units(units)),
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
    start_with(server, cfg, now, None).await
}

async fn start_with(
    server: MockServer,
    cfg: Config,
    now: DateTime<Local>,
    tailnet: Option<Arc<FakeTailnet>>,
) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let mut h = Harness {
        units: Default::default(),
        server,
        socket: dir.path().join("workmode.sock"),
        _dir: dir,
        ticks: mpsc::channel(1).0,
        notices: Default::default(),
        browser: Default::default(),
        clock: Arc::new(Mutex::new(now)),
        cfg,
        tailnet,
    };
    let (mut d, tx) = deps(&h.server, &h.cfg, Some(&h));
    if let Some(t) = &h.tailnet {
        d.tailnet = Some(daemon::TailnetDeps {
            ops: t.clone(),
            snapshots: tokio::sync::watch::channel(None).0,
            hosts_file: h._dir.path().join("work-hosts"),
        });
    }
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
    let reports = |reqs: &[wiremock::Request]| -> Vec<(String, String)> {
        reqs.iter()
            .filter(|r| r.url.path().ends_with("getUserReport"))
            .map(|r| {
                let q: std::collections::HashMap<_, _> = r.url.query_pairs().into_owned().collect();
                assert_eq!(q["emailId"], "jane.doe@example.com");
                (q["sdate"].clone(), q["edate"].clone())
            })
            .collect()
    };
    let count = |reqs: &[wiremock::Request], p: &str| {
        reqs.iter().filter(|r| r.url.path().ends_with(p)).count()
    };
    let reqs = h.server.received_requests().await.unwrap();
    assert_eq!(count(&reqs, "getAttendanceEntries"), 1);
    // also on Monday: the last 14 days give the last check-out
    assert_eq!(
        reports(&reqs),
        vec![("2026-11-16".into(), "2026-11-29".into())]
    );
    *h.clock.lock().unwrap() = Local.with_ymd_and_hms(2026, 12, 1, 0, 1, 0).unwrap();
    h.tick(Tick::Hours).await;
    h.status().await;
    let reqs = h.server.received_requests().await.unwrap();
    assert_eq!(count(&reqs, "getAttendanceEntries"), 2);
    assert_eq!(
        reports(&reqs)[1],
        ("2026-11-17".into(), "2026-11-30".into())
    );
}

#[tokio::test]
async fn week_total_adds_the_report() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_OUT).await;
    // Wednesday 25 Nov: of the report (23–28 Nov) only Monday and Tuesday are this week and before today
    let wednesday = Local.with_ymd_and_hms(2026, 11, 25, 10, 0, 0).unwrap();
    let h = start(s, config(true), wednesday).await;
    let st = h.status().await;
    assert_eq!(st["hours"]["today_secs"], 12600);
    assert_eq!(st["hours"]["week_secs"], 12600 + 3600 + 21 * 60);
    // the same day's Hours tick reuses the report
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

/// `stop` after `worked` seconds of Cliq's session (checked in at 1796107680, a Tuesday 07:48 CET, no People
/// entries), so today's hours are exactly `worked`; asserts the check-out went out.
async fn stop_after(
    worked: i64,
    cfg: Config,
    tailnet: Option<Arc<FakeTailnet>>,
) -> (Harness, MockGuard) {
    let s = zoho_server().await;
    // entries first: dropping a scoped mock mounted before a prioritized one deactivates the wrong one (wiremock)
    mount_entries(&s, serde_json::json!([])).await;
    let me = mount_me(&s, ME_IN).await;
    let now = Local.timestamp_opt(1796107680 + worked, 0).unwrap();
    let h = start_with(s, cfg, now, tailnet).await;
    assert_eq!(h.status().await["hours"]["today_secs"], worked);
    let r = h.call(Request::Stop).await;
    assert_eq!(r["ok"], true, "{r}");
    h.status().await;
    assert_eq!(h.hits("PUT", "/api/v2/me/checkout").await, 1);
    (h, me)
}

#[tokio::test]
async fn stop_at_or_above_the_daily_target_closes_the_browser() {
    for worked in [8 * 3600, 8 * 3600 + 60] {
        let (h, _me) = stop_after(worked, config(true), None).await;
        assert_eq!(h.browser.closes.load(SeqCst), 1, "after {worked} s");
        assert!(h.notice_titles().is_empty(), "{:?}", h.notice_titles());
    }
}

#[tokio::test]
async fn stop_below_the_daily_target_keeps_the_browser() {
    // a lunch break: checked out, the work browser stays
    let (h, _me) = stop_after(8 * 3600 - 60, config(true), None).await;
    assert_eq!(h.browser.closes.load(SeqCst), 0);
}

#[tokio::test]
async fn stop_on_a_non_workday_closes_the_browser() {
    let cfg = Config {
        workdays: vec![],
        ..config(true)
    };
    let (h, _me) = stop_after(60, cfg, None).await;
    assert_eq!(h.status().await["hours"]["daily_target_secs"], 0);
    assert_eq!(h.browser.closes.load(SeqCst), 1);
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
    let s = own_server().await;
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
async fn presence_posts_the_code_with_the_configured_message() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    Mock::given(method("POST"))
        .and(path("/api/v2/statuses"))
        .and(wiremock::matchers::body_json(
            serde_json::json!({"code":"busy","message":"Beschäftigt"}),
        ))
        .respond_with(body(include_str!("fixtures/status_posted.json")))
        .mount(&s)
        .await;
    let h = start(s, config(true), monday(10, 0)).await;
    let r = h
        .call(Request::Presence {
            code: "busy".into(),
        })
        .await;
    assert_eq!(r["ok"], true, "{r}");
    // one POST sets the light and the text; no lookup, no PUT …/set (that switches only the text)
    assert_eq!(h.hits("POST", "/api/v2/statuses").await, 1);
    assert_eq!(h.hits("GET", "/api/v2/statuses").await, 0);
    let puts = h.server.received_requests().await.unwrap();
    assert!(
        !puts
            .iter()
            .any(|r| r.method.as_str() == "PUT" && r.url.path().starts_with("/api/v2/statuses/")),
        "a PUT to statuses"
    );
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
async fn presence_code_is_zohos_light_whatever_the_text() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    assert_eq!(h.status().await["presence"]["code"], "busy");
    // the user's green light with the text "Bei der Arbeit" (live: code available)
    let _green = Mock::given(method("GET"))
        .and(path("/api/v2/statuses/current"))
        .respond_with(body(r#"{"data":{"code":"available","id":"100000000000001","message":"Bei der Arbeit"},"type":"status_message"}"#))
        .with_priority(1)
        .mount_as_scoped(&h.server)
        .await;
    h.tick(Tick::Poll).await;
    let st = h.status().await;
    assert_eq!(st["presence"]["code"], "available");
    assert_eq!(st["presence"]["message"], "Bei der Arbeit");
    let notices = h.notices.lock().unwrap().clone();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(
        (notices[0].title.as_str(), notices[0].body.as_str()),
        ("Status changed elsewhere", "Bei der Arbeit")
    );
}

#[tokio::test]
async fn presence_red_light_with_the_available_text_stays_busy() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    // live: the red light with the text "Verfügbar" comes as busy
    Mock::given(method("GET"))
        .and(path("/api/v2/statuses/current"))
        .respond_with(body(r#"{"data":{"code":"busy","id":"100000000000032","message":"Verfügbar"},"type":"status_message"}"#))
        .with_priority(1)
        .mount(&s)
        .await;
    let h = start(s, config(true), monday(10, 0)).await;
    let st = h.status().await;
    assert_eq!(st["presence"]["code"], "busy");
    assert_eq!(st["presence"]["message"], "Verfügbar");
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

// --- mail ---

/// mailflow's answers, changeable between polls
#[derive(Clone, Default)]
struct Mailflow {
    status: Arc<Mutex<u16>>,
    /// the list alone fails while this is not 200
    list_status: Arc<Mutex<u16>>,
    total: Arc<Mutex<u32>>,
    list: Arc<Mutex<Vec<Value>>>,
}

impl Mailflow {
    fn set(&self, total: u32, list: Vec<Value>) {
        *self.total.lock().unwrap() = total;
        *self.list.lock().unwrap() = list;
    }
}

/// A mail that came in now (newer than every `mails()` one).
fn mail(id: &str, from_name: &str, subject: &str) -> Value {
    mail_at(id, from_name, subject, "2026-11-30T10:00:00.000Z")
}

fn mail_at(id: &str, from_name: &str, subject: &str, date: &str) -> Value {
    serde_json::json!({"id": id, "subject": subject, "from_name": from_name, "from_email": format!("{id}@example.com"),
        "date": date, "folder": "INBOX"})
}

/// `n` older mails, newest first, one minute apart from 09:00 back.
fn mails(n: usize, prefix: &str) -> Vec<Value> {
    (0..n)
        .map(|i| {
            mail_at(
                &format!("{prefix}{i}"),
                &format!("{prefix}{i}"),
                "s",
                &minutes_before_nine(i),
            )
        })
        .collect()
}

fn minutes_before_nine(i: usize) -> String {
    let base = chrono::Utc.with_ymd_and_hms(2026, 11, 30, 9, 0, 0).unwrap();
    (base - chrono::Duration::minutes(i as i64))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

async fn mount_mailflow(s: &MockServer) -> Mailflow {
    let m = Mailflow {
        status: Arc::new(Mutex::new(200)),
        list_status: Arc::new(Mutex::new(200)),
        ..Default::default()
    };
    let (st, total) = (m.status.clone(), m.total.clone());
    Mock::given(method("GET"))
        .and(path("/api/mail/unread-counts"))
        .respond_with(move |_: &wiremock::Request| {
            ResponseTemplate::new(*st.lock().unwrap()).set_body_json(
                serde_json::json!({"total": *total.lock().unwrap(), "complete": true}),
            )
        })
        .mount(s)
        .await;
    let (st, list_st, list) = (m.status.clone(), m.list_status.clone(), m.list.clone());
    Mock::given(method("GET"))
        .and(path("/api/mail/messages"))
        .respond_with(move |_: &wiremock::Request| {
            let l = list.lock().unwrap().clone();
            let status = (*st.lock().unwrap()).max(*list_st.lock().unwrap());
            ResponseTemplate::new(status)
                .set_body_json(serde_json::json!({"messages": l, "total": l.len()}))
        })
        .mount(s)
        .await;
    m
}

fn mail_config(s: &MockServer, count: bool, notify: bool) -> Config {
    Config {
        mail: Some(workmode::config::MailConfig {
            url: s.uri(),
            token_file: "/nonexistent/token".into(),
            count,
            notify,
        }),
        ..config(true)
    }
}

/// A mail daemon whose mailflow first shows `start`.
async fn start_mail(count: bool, notify: bool, start_list: Vec<Value>) -> (Harness, Mailflow) {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_IN).await;
    std::mem::forget(me);
    let mf = mount_mailflow(&s).await;
    mf.set(start_list.len() as u32, start_list);
    let cfg = mail_config(&s, count, notify);
    (start(s, cfg, monday(10, 0)).await, mf)
}

impl Harness {
    /// One mail poll, finished: the status call waits for the tick (ticks go first)
    async fn mail_tick(&self) {
        self.tick(Tick::Mail).await;
        self.status().await;
    }
    async fn mail_hits(&self, p: &str) -> usize {
        self.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path().starts_with(p))
            .count()
    }
    fn mail_notices(&self) -> Vec<(String, String, Option<String>)> {
        let n = self.notices.lock().unwrap();
        n.iter()
            .filter(|n| !n.title.starts_with("Work mode"))
            .map(|n| (n.title.clone(), n.body.clone(), n.open_url.clone()))
            .collect()
    }
}

#[tokio::test]
async fn mail_baseline_is_silent() {
    let (h, _mf) = start_mail(true, true, mails(5, "old")).await;
    let st = h.status().await;
    assert_eq!(st["mail"]["unread"], 5);
    assert_eq!(st["mail"]["enabled"], true);
    assert_eq!(st["mail"]["url"], h.server.uri());
    assert!(st["mail"]["last_check"].is_i64());
    assert!(
        h.notices.lock().unwrap().is_empty(),
        "{:?}",
        h.notice_titles()
    );
}

#[tokio::test]
async fn mail_one_new_notifies_sender_and_subject() {
    let (h, mf) = start_mail(true, true, mails(5, "old")).await;
    let mut l = mails(5, "old");
    l.insert(0, mail("new1", "Jane Doe", "Re: Release planning"));
    mf.set(6, l);
    h.mail_tick().await;
    let st = h.status().await;
    assert_eq!(st["mail"]["unread"], 6);
    assert_eq!(
        h.mail_notices(),
        vec![(
            "Jane Doe".into(),
            "Re: Release planning".into(),
            Some(h.server.uri())
        )]
    );
}

#[tokio::test]
async fn mail_many_new_is_one_summary() {
    let (h, mf) = start_mail(true, true, mails(5, "old")).await;
    let mut l: Vec<_> = ["A", "B", "C", "D", "E"]
        .iter()
        .map(|s| mail(&format!("n{s}"), s, "x"))
        .collect();
    l.extend(mails(5, "old"));
    mf.set(10, l);
    h.mail_tick().await;
    h.status().await;
    assert_eq!(
        h.mail_notices(),
        vec![(
            "5 new mails".into(),
            "A, B, C, …".into(),
            Some(h.server.uri())
        )]
    );
}

#[tokio::test]
async fn mail_fifty_new_is_one_notice() {
    let (h, mf) = start_mail(true, true, vec![]).await;
    // the list shows the newest 20 only
    mf.set(50, mails(20, "new"));
    h.mail_tick().await;
    h.status().await;
    let n = h.mail_notices();
    assert_eq!(n.len(), 1, "{n:?}");
    assert_eq!(n[0].0, "50 new mails");
}

#[tokio::test]
async fn mail_count_drop_is_silent() {
    let (h, mf) = start_mail(true, true, mails(6, "old")).await;
    mf.set(2, mails(2, "old"));
    h.mail_tick().await;
    assert_eq!(h.status().await["mail"]["unread"], 2);
    assert!(h.mail_notices().is_empty());
}

#[tokio::test]
async fn mail_seen_id_never_notifies_twice() {
    let (h, mf) = start_mail(true, true, mails(2, "old")).await;
    let x = mail("x", "Jane Doe", "Hello");
    let mut with_x = mails(2, "old");
    with_x.push(x);
    mf.set(3, with_x.clone());
    h.mail_tick().await;
    // read on the phone, then marked unread again
    mf.set(2, mails(2, "old"));
    h.mail_tick().await;
    mf.set(3, with_x);
    h.mail_tick().await;
    h.status().await;
    assert_eq!(h.mail_notices().len(), 1, "{:?}", h.mail_notices());
}

#[tokio::test]
async fn mail_both_off_makes_no_requests() {
    let (h, _mf) = start_mail(true, true, mails(1, "old")).await;
    let r = h
        .call(Request::MailSettings {
            count: false,
            notify: false,
        })
        .await;
    assert_eq!(r["ok"], true, "{r}");
    let before = h.mail_hits("/api/mail").await;
    for _ in 0..3 {
        h.mail_tick().await;
    }
    let st = h.status().await;
    assert_eq!(st["mail"]["enabled"], false);
    assert_eq!(h.mail_hits("/api/mail").await, before);
}

#[tokio::test]
async fn mail_reenable_is_baseline() {
    let (h, mf) = start_mail(false, false, mails(1, "old")).await;
    assert_eq!(h.mail_hits("/api/mail").await, 0);
    // mail arrives while mail is off
    mf.set(4, mails(4, "new"));
    h.call(Request::MailSettings {
        count: true,
        notify: true,
    })
    .await;
    h.mail_tick().await;
    let st = h.status().await;
    assert_eq!(st["mail"]["unread"], 4);
    assert!(h.mail_notices().is_empty(), "{:?}", h.mail_notices());
}

#[tokio::test]
async fn mail_notify_on_is_baseline() {
    let (h, mf) = start_mail(true, true, mails(5, "old")).await;
    h.call(Request::MailSettings {
        count: true,
        notify: false,
    })
    .await;
    // three mails arrive while notifications are off
    let mut l = mails(3, "off");
    l.extend(mails(5, "old"));
    mf.set(8, l.clone());
    h.mail_tick().await;
    h.call(Request::MailSettings {
        count: true,
        notify: true,
    })
    .await;
    h.mail_tick().await;
    // then one really new mail: only that one is announced
    l.insert(0, mail("fresh", "Jane Doe", "Hello"));
    mf.set(9, l);
    h.mail_tick().await;
    h.status().await;
    assert_eq!(
        h.mail_notices(),
        vec![("Jane Doe".into(), "Hello".into(), Some(h.server.uri()))]
    );
}

#[tokio::test]
async fn mail_auth_error_once_and_recovers() {
    let (h, mf) = start_mail(true, true, mails(3, "old")).await;
    *mf.status.lock().unwrap() = 401;
    h.mail_tick().await;
    h.mail_tick().await;
    let st = h.status().await;
    assert_eq!(st["mail"]["error"]["kind"], "auth");
    assert_eq!(st["mail"]["unread"], 3);
    // the Zoho side is not affected
    assert_eq!(st["error"], Value::Null);
    assert_eq!(h.notice_titles(), vec!["Work mode: mailflow login failed"]);
    *mf.status.lock().unwrap() = 200;
    h.mail_tick().await;
    assert_eq!(h.status().await["mail"]["error"], Value::Null);
}

#[tokio::test]
async fn mail_settings_apply_immediately() {
    let (h, _mf) = start_mail(true, true, mails(1, "old")).await;
    let r = h
        .call(Request::MailSettings {
            count: false,
            notify: true,
        })
        .await;
    assert_eq!(r["state"]["mail"]["count"], false);
    assert_eq!(r["state"]["mail"]["enabled"], true);
    let before = h.mail_hits("/api/mail/unread-counts").await;
    h.mail_tick().await;
    h.status().await;
    assert_eq!(h.mail_hits("/api/mail/unread-counts").await, before + 1);
}

#[tokio::test]
async fn mail_absent_config_means_null_state() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    h.mail_tick().await;
    assert_eq!(h.status().await["mail"], Value::Null);
    assert_eq!(h.mail_hits("/api/mail").await, 0);
    // the plugin sends its settings everywhere; without [mail] that is a no-op
    assert_eq!(
        h.call(Request::MailSettings {
            count: true,
            notify: true
        })
        .await["ok"],
        true
    );
}

// --- last check-out across days ---

async fn mount_today(s: &MockServer, last_out: &str) {
    let v = serde_json::json!({"entries": [], "firstIn": "-", "lastOut": last_out, "totalHrs": "00:00", "status": ""});
    Mock::given(method("GET"))
        .and(path("/people/api/attendance/getAttendanceEntries"))
        .respond_with(ResponseTemplate::new(200).set_body_json(v))
        .with_priority(1)
        .mount(s)
        .await;
}

async fn mount_report(s: &MockServer, last_outs: &[(&str, &str)]) {
    let days: serde_json::Map<String, Value> = last_outs
        .iter()
        .map(|(day, out)| (day.to_string(), serde_json::json!({"TotalHours": "00:00", "FirstIn": "-", "LastOut": out, "Status": ""})))
        .collect();
    Mock::given(method("GET"))
        .and(path("/people/api/attendance/getUserReport"))
        .respond_with(ResponseTemplate::new(200).set_body_json(Value::Object(days)))
        .with_priority(1)
        .mount(s)
        .await;
}

/// Thursday 3 Dec 2026, 10:00
async fn start_thursday(today_last_out: &str, report: &[(&str, &str)]) -> Harness {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_OUT).await;
    std::mem::forget(me);
    mount_today(&s, today_last_out).await;
    mount_report(&s, report).await;
    start(
        s,
        config(true),
        Local.with_ymd_and_hms(2026, 12, 3, 10, 0, 0).unwrap(),
    )
    .await
}

fn local_ts(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> i64 {
    Local
        .with_ymd_and_hms(y, mo, d, h, mi, 0)
        .unwrap()
        .timestamp()
}

#[tokio::test]
async fn last_checkout_from_an_earlier_day() {
    let h = start_thursday(
        "-",
        &[
            ("2026-11-27", "27-11-2026 16:00"),
            ("2026-11-30", "30-11-2026 17:30"),
            ("2026-12-01", "-"),
            ("2026-12-02", "-"),
        ],
    )
    .await;
    assert_eq!(
        h.status().await["last_checkout"],
        local_ts(2026, 11, 30, 17, 30)
    );
}

#[tokio::test]
async fn last_checkout_today_wins_over_the_report() {
    let h = start_thursday("2026-12-03 08:30:00", &[("2026-11-30", "30-11-2026 17:30")]).await;
    assert_eq!(
        h.status().await["last_checkout"],
        local_ts(2026, 12, 3, 8, 30)
    );
}

#[tokio::test]
async fn no_known_checkout_is_null() {
    let h = start_thursday(
        "-",
        &[
            ("2026-11-30", "-"),
            ("2026-12-01", "-"),
            ("2026-12-02", "-"),
        ],
    )
    .await;
    assert_eq!(h.status().await["last_checkout"], Value::Null);
}

#[tokio::test]
async fn last_checkout_report_once_per_day() {
    let h = start_thursday("-", &[("2026-11-30", "30-11-2026 17:30")]).await;
    let reports = || async {
        h.server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path().ends_with("getUserReport"))
            .count()
    };
    assert_eq!(reports().await, 1);
    h.tick(Tick::Hours).await;
    h.tick(Tick::Hours).await;
    h.tick(Tick::Attendance).await;
    h.status().await;
    assert_eq!(reports().await, 1);
    let r = &h.server.received_requests().await.unwrap();
    let report = r
        .iter()
        .find(|r| r.url.path().ends_with("getUserReport"))
        .unwrap();
    let q: std::collections::HashMap<_, _> = report.url.query_pairs().into_owned().collect();
    assert_eq!(
        (q["sdate"].as_str(), q["edate"].as_str()),
        ("2026-11-19", "2026-12-02")
    );
}

#[tokio::test]
async fn mail_read_and_new_in_one_poll_is_announced() {
    let (h, mf) = start_mail(true, true, mails(5, "old")).await;
    // one read on the phone, one new: the total stays 5
    let mut l = mails(5, "old");
    l.remove(0);
    l.insert(0, mail("n1", "Jane Doe", "Hello"));
    mf.set(5, l);
    h.mail_tick().await;
    assert_eq!(
        h.mail_notices(),
        vec![("Jane Doe".into(), "Hello".into(), Some(h.server.uri()))]
    );
}

#[tokio::test]
async fn mail_list_failure_loses_nothing() {
    let (h, mf) = start_mail(true, true, mails(5, "old")).await;
    let mut l = mails(5, "old");
    l.insert(0, mail("n1", "Jane Doe", "Hello"));
    mf.set(6, l);
    *mf.list_status.lock().unwrap() = 500;
    h.mail_tick().await;
    assert_eq!(h.status().await["mail"]["error"]["kind"], "api");
    *mf.list_status.lock().unwrap() = 200;
    h.mail_tick().await;
    h.mail_tick().await;
    assert_eq!(
        h.mail_notices(),
        vec![("Jane Doe".into(), "Hello".into(), Some(h.server.uri()))]
    );
    assert_eq!(h.status().await["mail"]["error"], Value::Null);
}

#[tokio::test]
async fn mail_backlog_beyond_the_list_is_not_announced() {
    // 30 unread; the list shows the newest 20
    let old = mails(30, "old");
    let (h, mf) = start_mail(true, true, old[..20].to_vec()).await;
    mf.set(30, old[..20].to_vec());
    h.mail_tick().await;
    // the three newest get read and one new mail comes in: old20 and old21 slide into the window
    let mut l = vec![mail("n1", "Jane Doe", "Hello")];
    l.extend_from_slice(&old[3..22]);
    mf.set(28, l);
    h.mail_tick().await;
    assert_eq!(
        h.mail_notices(),
        vec![("Jane Doe".into(), "Hello".into(), Some(h.server.uri()))]
    );
}

/// The edge of the backlog floor (the oldest item of a full list, here old19 at 08:41): a delivery delayed so much
/// that its Date is older than the floor is never announced. It sorts below the 20-item window when it arrives and
/// counts as backlog when it slides in later; only the unread count shows it. A delay that stays newer than the floor
/// is announced as usual.
#[tokio::test]
async fn mail_delayed_delivery_and_the_floor() {
    let old = mails(30, "old");
    let (h, mf) = start_mail(true, true, old[..20].to_vec()).await;
    mf.set(30, old[..20].to_vec());
    h.mail_tick().await;
    // dated 08:50 (between old9 and old10), delivered now: inside the window, announced
    let late = mail_at("late", "Jane Doe", "Delayed", &minutes_before_nine(10));
    let mut window = old[..10].to_vec();
    window.push(late.clone());
    window.extend_from_slice(&old[10..19]);
    mf.set(31, window.clone());
    h.mail_tick().await;
    assert_eq!(
        h.mail_notices(),
        vec![("Jane Doe".into(), "Delayed".into(), Some(h.server.uri()))]
    );
    // dated 08:00, older than the floor: not in the window now (count 32), backlog when it slides in later
    let very_late = mail_at(
        "very-late",
        "Max Mustermann",
        "Very delayed",
        &minutes_before_nine(60),
    );
    mf.set(32, window.clone());
    h.mail_tick().await;
    let mut slid = window[15..].to_vec();
    slid.extend_from_slice(&old[19..30]);
    slid.push(very_late);
    mf.set(17, slid);
    h.mail_tick().await;
    assert_eq!(h.status().await["mail"]["unread"], 17);
    assert_eq!(h.mail_notices().len(), 1, "{:?}", h.mail_notices());
}

// --- work tailnet ---

const TS_WORK: &str = include_str!("fixtures/ts_work_status.json");
const TS_PERSONAL: &str = include_str!("fixtures/ts_personal_status.json");

/// Records start/stop/shields-up; reports `backend` while started.
struct FakeTailnet {
    calls: Mutex<Vec<&'static str>>,
    active: AtomicBool,
    backend: Mutex<String>,
    wait: Duration,
    /// shields-up fails this many more times
    shield_failures: AtomicUsize,
    /// the next start fails (after `start_delay`)
    start_fails: AtomicBool,
    start_delay: Duration,
}

fn fake_tailnet(backend: &str, wait: Duration) -> Arc<FakeTailnet> {
    Arc::new(fake_tailnet_with(backend, wait, Duration::ZERO))
}

fn fake_tailnet_with(backend: &str, wait: Duration, start_delay: Duration) -> FakeTailnet {
    FakeTailnet {
        calls: Mutex::default(),
        active: AtomicBool::new(false),
        backend: Mutex::new(backend.into()),
        wait,
        shield_failures: AtomicUsize::new(0),
        start_fails: AtomicBool::new(false),
        start_delay,
    }
}

impl TailnetOps for FakeTailnet {
    fn start(&self) -> OpFut<'_, ()> {
        Box::pin(async {
            self.calls.lock().unwrap().push("start");
            tokio::time::sleep(self.start_delay).await;
            if self.start_fails.swap(false, SeqCst) {
                anyhow::bail!("systemctl: unit failed");
            }
            self.active.store(true, SeqCst);
            Ok(())
        })
    }
    fn stop(&self) -> OpFut<'_, ()> {
        Box::pin(async {
            self.calls.lock().unwrap().push("stop");
            self.active.store(false, SeqCst);
            Ok(())
        })
    }
    fn shields_up(&self) -> OpFut<'_, ()> {
        Box::pin(async {
            self.calls.lock().unwrap().push("shields_up");
            if self.shield_failures.load(SeqCst) > 0 {
                self.shield_failures.fetch_sub(1, SeqCst);
                anyhow::bail!("tailscale: no LocalAPI yet");
            }
            Ok(())
        })
    }
    fn active(&self) -> OpFut<'_, bool> {
        Box::pin(async { Ok(self.active.load(SeqCst)) })
    }
    fn work_status(&self) -> OpFut<'_, String> {
        Box::pin(async {
            Ok(TS_WORK.replace(
                "\"Running\"",
                &format!("{:?}", self.backend.lock().unwrap()),
            ))
        })
    }
    fn personal_status(&self) -> OpFut<'_, String> {
        Box::pin(async { Ok(TS_PERSONAL.to_string()) })
    }
    fn poll_every(&self) -> Duration {
        Duration::from_millis(50)
    }
    fn browser_wait(&self) -> Duration {
        self.wait
    }
    fn shield_retry(&self) -> (usize, Duration) {
        (3, Duration::from_millis(10))
    }
}

impl FakeTailnet {
    fn calls(&self) -> Vec<&'static str> {
        self.calls.lock().unwrap().clone()
    }
}

/// Waits up to 2 s for `cond`.
async fn eventually(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("not within 2 s: {what}");
}

async fn start_tailnet(
    me: &str,
    backend: &str,
    wait: Duration,
) -> (Harness, Arc<FakeTailnet>, MockGuard) {
    let s = zoho_server().await;
    let guard = mount_me(&s, me).await;
    let t = fake_tailnet(backend, wait);
    let h = start_with(s, config(true), monday(10, 0), Some(t.clone())).await;
    (h, t, guard)
}

#[tokio::test]
async fn tailnet_checkin_starts_with_shields_up_and_checkout_stops() {
    let (h, t, me) = start_tailnet(ME_OUT, "Running", Duration::from_secs(20)).await;
    // out at daemon start: a work tailnet left running is stopped
    eventually("stop at start", || t.calls() == ["stop"]).await;
    drop(me);
    let me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    eventually("start + shields-up", || {
        t.calls() == ["stop", "start", "shields_up"]
    })
    .await;
    let st = h.status().await;
    assert_eq!(st["tailnet"]["active"], true);
    assert_eq!(st["tailnet"]["manual"], false);
    drop(me);
    let _me = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    eventually("stop", || {
        t.calls() == ["stop", "start", "shields_up", "stop"]
    })
    .await;
    // the same state again is no transition
    h.tick(Tick::Poll).await;
    h.status().await;
    assert_eq!(t.calls().len(), 4);
    assert_eq!(h.status().await["tailnet"]["active"], false);
}

#[tokio::test]
async fn tailnet_first_me_failure_then_checked_in_starts() {
    let s = zoho_server().await;
    let failing = Mock::given(method("GET"))
        .and(path("/api/v2/me"))
        .respond_with(ResponseTemplate::new(500))
        .mount_as_scoped(&s)
        .await;
    let t = fake_tailnet("Running", Duration::from_secs(20));
    let h = start_with(s, config(true), monday(10, 0), Some(t.clone())).await;
    h.status().await;
    assert!(t.calls().is_empty(), "{:?}", t.calls());
    drop(failing);
    let _me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    eventually("start + shields-up", || {
        t.calls() == ["start", "shields_up"]
    })
    .await;
}

#[tokio::test]
async fn tailnet_checkin_seen_inside_start_command_starts() {
    let (h, t, me) = start_tailnet(ME_OUT, "Running", Duration::from_millis(100)).await;
    eventually("stop at start", || t.calls() == ["stop"]).await;
    // checked in on the phone a moment ago; the start command's own fresh `me` sees it
    drop(me);
    let _me = mount_me(&h.server, ME_IN).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    eventually("start + shields-up", || {
        t.calls() == ["stop", "start", "shields_up"]
    })
    .await;
}

#[tokio::test]
async fn tailnet_manual_off_then_checkin_starts_and_clears_manual() {
    let (h, t, me) = start_tailnet(ME_OUT, "Running", Duration::from_secs(20)).await;
    eventually("stop at start", || t.calls() == ["stop"]).await;
    let on = h
        .call(Request::Tailnet {
            action: "on".into(),
        })
        .await;
    assert_eq!(on["ok"], true, "{on}");
    assert_eq!(
        (
            on["state"]["tailnet"]["active"].clone(),
            on["state"]["tailnet"]["manual"].clone()
        ),
        (Value::Bool(true), Value::Bool(true))
    );
    let off = h
        .call(Request::Tailnet {
            action: "off".into(),
        })
        .await;
    assert_eq!(
        (
            off["state"]["tailnet"]["active"].clone(),
            off["state"]["tailnet"]["manual"].clone()
        ),
        (Value::Bool(false), Value::Bool(true))
    );
    eventually("manual on/off", || {
        t.calls() == ["stop", "start", "shields_up", "stop"]
    })
    .await;
    drop(me);
    let _me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    eventually("check-in starts", || t.calls().len() == 6).await;
    let st = h.status().await;
    assert_eq!(
        (
            st["tailnet"]["active"].clone(),
            st["tailnet"]["manual"].clone()
        ),
        (Value::Bool(true), Value::Bool(false))
    );
}

#[tokio::test]
async fn tailnet_request_publishes_before_replying() {
    let (h, t, _me) = start_tailnet(ME_OUT, "Running", Duration::from_secs(20)).await;
    eventually("stop at start", || t.calls() == ["stop"]).await;
    let stream = tokio::net::UnixStream::connect(&h.socket).await.unwrap();
    let (r, mut w) = stream.into_split();
    w.write_all(b"{\"cmd\":\"watch\"}\n").await.unwrap();
    let mut lines = BufReader::new(r).lines();
    lines.next_line().await.unwrap().unwrap();
    let reply = h
        .call(Request::Tailnet {
            action: "on".into(),
        })
        .await;
    assert_eq!(reply["state"]["tailnet"]["active"], true);
    // the watch line with the new switch position is there by the time the reply is: no on → off → on bounce
    let line = tokio::time::timeout(Duration::from_millis(100), lines.next_line())
        .await
        .expect("published before the reply")
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap()["tailnet"]["active"],
        true
    );
}

#[tokio::test]
async fn tailnet_state_reports_needs_machine_auth() {
    let (h, _t, _me) = start_tailnet(ME_IN, "NeedsMachineAuth", Duration::from_secs(20)).await;
    let mut st = h.status().await;
    for _ in 0..100 {
        if st["tailnet"]["backend"] == "NeedsMachineAuth" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        st = h.status().await;
    }
    assert_eq!(st["tailnet"]["backend"], "NeedsMachineAuth");
    assert_eq!(st["tailnet"]["active"], true);
    assert_eq!(st["tailnet"]["error"], Value::Null);
}

#[tokio::test]
async fn start_does_not_block_loop_while_waiting() {
    let (h, _t, _me) = start_tailnet(ME_OUT, "NeedsLogin", Duration::from_millis(800)).await;
    let t0 = std::time::Instant::now();
    assert_eq!(h.call(Request::Start).await["ok"], true);
    h.status().await;
    assert!(
        t0.elapsed() < Duration::from_millis(500),
        "{:?}",
        t0.elapsed()
    );
    assert_eq!(
        h.browser.opens.load(SeqCst),
        0,
        "the browser waits for the tailnet"
    );
    eventually("opened after the wait", || {
        h.browser.opens.load(SeqCst) == 1
    })
    .await;
}

#[tokio::test]
async fn start_opens_browser_once_running() {
    // checked in: the work tailnet is started, but not logged in yet
    let (h, t, _me) = start_tailnet(ME_IN, "NeedsLogin", Duration::from_secs(20)).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(h.browser.opens.load(SeqCst), 0);
    *t.backend.lock().unwrap() = "Running".into();
    eventually("opened once Running", || h.browser.opens.load(SeqCst) == 1).await;
}

#[tokio::test]
async fn start_opens_browser_after_20s_without_running() {
    // the fake's browser_wait stands in for 20 s
    let (h, _t, _me) = start_tailnet(ME_OUT, "NeedsLogin", Duration::from_millis(300)).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    eventually("opened after the wait", || {
        h.browser.opens.load(SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.browser.opens.load(SeqCst), 1);
}

#[tokio::test]
async fn tailnet_absent_means_null_state_and_no_gate() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, config(true), monday(10, 0)).await;
    assert_eq!(h.status().await["tailnet"], Value::Null);
    let r = h
        .call(Request::Tailnet {
            action: "on".into(),
        })
        .await;
    assert_eq!(r["ok"], false);
    // without [tailnet] the browser opens right away, as before
    assert_eq!(h.call(Request::Start).await["ok"], true);
    assert_eq!(h.browser.opens.load(SeqCst), 1);
}

// --- final review fixes ---

#[tokio::test]
async fn stop_during_the_browser_wait_cancels_the_open() {
    let (h, _t, _me) = start_tailnet(ME_OUT, "NeedsLogin", Duration::from_millis(300)).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    assert_eq!(h.call(Request::Stop).await["ok"], true);
    tokio::time::sleep(Duration::from_millis(700)).await;
    h.status().await;
    assert_eq!(
        h.browser.opens.load(SeqCst),
        0,
        "the work browser reopened after stop"
    );
}

#[tokio::test]
async fn a_stale_tailnet_result_does_not_flip_the_switch() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_OUT).await;
    let t = Arc::new(fake_tailnet_with(
        "Running",
        Duration::from_secs(20),
        Duration::from_millis(150),
    ));
    t.start_fails.store(true, SeqCst);
    let h = start_with(s, config(true), monday(10, 0), Some(t.clone())).await;
    eventually("stop at start", || t.calls() == ["stop"]).await;
    // on (its start fails, slowly), off, on again while that first start is still running
    for action in ["on", "off", "on"] {
        assert_eq!(
            h.call(Request::Tailnet {
                action: action.into()
            })
            .await["ok"],
            true
        );
    }
    eventually("all three done", || {
        t.calls() == ["stop", "start", "stop", "start", "shields_up"]
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let st = h.status().await;
    assert_eq!(st["tailnet"]["active"], true, "{st}");
    assert_eq!(st["tailnet"]["error"], Value::Null, "{st}");
    assert!(t.active.load(SeqCst));
}

#[tokio::test]
async fn no_work_tailnet_without_the_shield() {
    let (h, t, me) = start_tailnet(ME_OUT, "Running", Duration::from_secs(20)).await;
    eventually("stop at start", || t.calls() == ["stop"]).await;
    // a shields-up that answers on its second try is fine
    t.shield_failures.store(1, SeqCst);
    drop(me);
    let me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    eventually("shielded start", || {
        t.calls() == ["stop", "start", "shields_up", "shields_up"]
    })
    .await;
    assert_eq!(h.status().await["tailnet"]["error"], Value::Null);
    drop(me);
    let me = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    eventually("stop", || t.calls().len() == 5).await;
    // one that never succeeds: the unit is stopped again, the switch goes off, the error says why
    t.shield_failures.store(usize::MAX, SeqCst);
    drop(me);
    let _me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    eventually("stopped again", || {
        t.calls().get(5..) == Some(&["start", "shields_up", "shields_up", "shields_up", "stop"][..])
    })
    .await;
    assert!(!t.active.load(SeqCst));
    let mut st = h.status().await;
    for _ in 0..100 {
        if st["tailnet"]["error"] != Value::Null {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        st = h.status().await;
    }
    assert_eq!(st["tailnet"]["error"]["kind"], "tailnet", "{st}");
    assert_eq!(st["tailnet"]["active"], false);
}

#[tokio::test]
async fn stop_below_the_target_still_stops_the_tailnet() {
    let t = fake_tailnet("Running", Duration::from_secs(20));
    let (h, me) = stop_after(3600, config(true), Some(t.clone())).await;
    assert_eq!(h.browser.closes.load(SeqCst), 0);
    drop(me);
    let _me = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    eventually("stop after the check-out", || {
        t.calls() == ["start", "shields_up", "stop"]
    })
    .await;
}

const UNITS: [&str; 2] = ["work-a.service", "work-b.service"];

fn units_config() -> Config {
    Config {
        work_units: UNITS.map(String::from).to_vec(),
        ..config(true)
    }
}

/// After a check-out the daemon sent, Zoho's `me` says out (on the next poll here).
async fn zoho_reports_out(h: &Harness, me: MockGuard) {
    drop(me);
    let _out = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    assert_eq!(h.status().await["checked_in"], false);
}

fn unit_calls(what: &str) -> Vec<String> {
    UNITS.iter().map(|u| format!("{what} {u}")).collect()
}

#[tokio::test]
async fn units_start_on_checkin_transition() {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_OUT).await;
    let h = start(s, units_config(), monday(10, 0)).await;
    h.status().await;
    // out at daemon start: nothing to start, and no stop either (that is the check-out rule's)
    assert!(h.units.calls().is_empty(), "{:?}", h.units.calls());
    drop(me);
    let _me = mount_me(&h.server, ME_IN).await;
    assert_eq!(h.call(Request::Start).await["ok"], true);
    eventually("units started", || h.units.calls() == unit_calls("start")).await;
}

#[tokio::test]
async fn units_start_on_phone_checkin() {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_OUT).await;
    let h = start(s, units_config(), monday(10, 0)).await;
    h.status().await;
    drop(me);
    let _me = mount_me(&h.server, ME_IN).await;
    // no `start` request: the poll sees the check-in from the phone
    h.tick(Tick::Poll).await;
    eventually("units started", || h.units.calls() == unit_calls("start")).await;
}

#[tokio::test]
async fn units_start_on_first_known_checkin_after_daemon_start() {
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_IN).await;
    let h = start(s, units_config(), monday(10, 0)).await;
    eventually("units started", || h.units.calls() == unit_calls("start")).await;
    // still checked in: no second start
    h.tick(Tick::Poll).await;
    h.tick(Tick::Poll).await;
    h.status().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.units.calls(), unit_calls("start"));
}

#[tokio::test]
async fn units_stop_at_checkout_at_or_above_target() {
    for worked in [8 * 3600, 8 * 3600 + 60] {
        let (h, me) = stop_after(worked, units_config(), None).await;
        zoho_reports_out(&h, me).await;
        let all = [unit_calls("start"), unit_calls("stop")].concat();
        eventually("units stopped", || h.units.calls() == all).await;
    }
}

#[tokio::test]
async fn units_keep_running_below_target() {
    let t = fake_tailnet("Running", Duration::from_secs(20));
    let (h, me) = stop_after(3600, units_config(), Some(t.clone())).await;
    drop(me);
    let _me = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    eventually("tailnet stopped", || {
        t.calls() == ["start", "shields_up", "stop"]
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        h.units.calls(),
        unit_calls("start"),
        "a lunch break stopped the units"
    );
}

#[tokio::test]
async fn units_stop_on_non_workday() {
    let cfg = Config {
        workdays: vec![],
        ..units_config()
    };
    let (h, me) = stop_after(60, cfg, None).await;
    zoho_reports_out(&h, me).await;
    let all = [unit_calls("start"), unit_calls("stop")].concat();
    eventually("units stopped", || h.units.calls() == all).await;
}

#[tokio::test]
async fn units_start_failure_notifies_once_and_checkin_proceeds() {
    let s = zoho_server().await;
    let me = mount_me(&s, ME_OUT).await;
    let h = start(s, units_config(), monday(10, 0)).await;
    h.units.fail.store(true, SeqCst);
    let r = h.call(Request::Start).await;
    assert_eq!(r["ok"], true, "{r}");
    assert_eq!(h.hits("PUT", "/api/v2/me/checkin").await, 1);
    assert_eq!(h.browser.opens.load(SeqCst), 1);
    drop(me);
    let me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    eventually("start tried", || h.units.calls() == unit_calls("start")).await;
    let units_notices = || {
        h.notice_titles()
            .into_iter()
            .filter(|t| t == "Work mode: work units failed")
            .count()
    };
    eventually("one notice", || units_notices() == 1).await;
    let st = h.status().await;
    assert_eq!(st["checked_in"], true);
    assert_eq!(st["error"]["kind"], "units", "{st}");
    // the next check-in fails the same way: no second notice
    drop(me);
    let me = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    // a status reply comes after the queued tick: the out-poll is done before `me` changes again
    assert_eq!(h.status().await["checked_in"], false);
    drop(me);
    let _me = mount_me(&h.server, ME_IN).await;
    h.tick(Tick::Poll).await;
    let twice = [unit_calls("start"), unit_calls("start")].concat();
    eventually("second start tried", || h.units.calls() == twice).await;
    h.status().await;
    assert_eq!(units_notices(), 1);
}

#[tokio::test]
async fn units_empty_means_no_systemctl_calls() {
    let (h, _me) = stop_after(8 * 3600, config(true), None).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(h.units.calls().is_empty(), "{:?}", h.units.calls());
}

#[tokio::test]
async fn units_stay_when_the_checkout_fails() {
    // still checked in after a failed check-out: no transition would start them again
    let s = zoho_server().await;
    mount_entries(&s, serde_json::json!([])).await;
    let _me = mount_me(&s, ME_IN).await;
    let cfg = Config {
        attendance_writes: false,
        ..units_config()
    };
    let now = Local.timestamp_opt(1796107680 + 9 * 3600, 0).unwrap();
    let h = start(s, cfg, now).await;
    eventually("units started", || h.units.calls() == unit_calls("start")).await;
    let r = h.call(Request::Stop).await;
    assert_eq!(r["ok"], false, "{r}");
    h.status().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.units.calls(), unit_calls("start"));
}

/// Checked in (Cliq session only) for `worked` seconds, then Zoho reports out without a `stop` (the phone).
async fn phone_checkout_after(worked: i64, cfg: Config) -> Harness {
    let s = zoho_server().await;
    mount_entries(&s, serde_json::json!([])).await;
    let me = mount_me(&s, ME_IN).await;
    let now = Local.timestamp_opt(1796107680 + worked, 0).unwrap();
    let h = start(s, cfg, now).await;
    eventually("units started", || h.units.calls() == unit_calls("start")).await;
    drop(me);
    let me = mount_me(&h.server, ME_OUT).await;
    h.tick(Tick::Poll).await;
    assert_eq!(h.status().await["checked_in"], false);
    drop(me);
    h
}

#[tokio::test]
async fn units_stop_on_phone_checkout_at_or_above_target() {
    for worked in [8 * 3600, 8 * 3600 + 60] {
        let h = phone_checkout_after(worked, units_config()).await;
        let all = [unit_calls("start"), unit_calls("stop")].concat();
        eventually("units stopped", || h.units.calls() == all).await;
    }
}

#[tokio::test]
async fn units_keep_running_after_phone_checkout_below_target() {
    let h = phone_checkout_after(3600, units_config()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(h.units.calls(), unit_calls("start"));
}

#[tokio::test]
async fn units_first_known_out_is_no_checkout() {
    // a daemon start while out on a non-workday (target 0, already reached): no check-out was seen, nothing stops
    let s = zoho_server().await;
    let _me = mount_me(&s, ME_OUT).await;
    let cfg = Config {
        workdays: vec![],
        ..units_config()
    };
    let h = start(s, cfg, monday(10, 0)).await;
    assert_eq!(h.status().await["hours"]["daily_target_secs"], 0);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(h.units.calls().is_empty(), "{:?}", h.units.calls());
}
