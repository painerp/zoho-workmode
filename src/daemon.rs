use crate::config::Config;
use crate::hours::{hours, week_start};
use crate::ipc::Request;
use crate::mail::{LIST_LIMIT, MailClient};
use crate::state::{
    ErrorInfo, ErrorLatch, Expected, MailState, Notice, State, TailnetState, error_info,
    error_notice, mail_error_info, mail_error_notice, mail_notices, notices,
};
use crate::tailnet::{self, Snapshot, TailnetOps};
use crate::zoho::{AttendanceDay, Endpoint, MeInfo, PRESENCE_CODES, ZohoClient, ZohoError};
use anyhow::{Context, anyhow, bail};
use chrono::{DateTime, Days, Local, NaiveDate, TimeZone};
use serde_json::json;
use std::collections::VecDeque;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc, oneshot, watch};

#[derive(Clone, Copy, Debug)]
pub enum Tick {
    Poll,
    Hours,
    Attendance,
    Mail,
}

pub type BoxFut<'a> = Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send + 'a>>;

pub trait BrowserOps {
    fn running(&self) -> bool;
    fn open(&self) -> BoxFut<'_>;
    fn focus(&self) -> BoxFut<'_>;
    fn close(&self) -> BoxFut<'_>;
    fn open_url<'a>(&'a self, url: &'a str) -> BoxFut<'a>;
}

/// The `work_units` (production: `systemctl --user start|stop`).
pub trait UnitOps: Send + Sync {
    fn start<'a>(&'a self, unit: &'a str) -> BoxFut<'a>;
    fn stop<'a>(&'a self, unit: &'a str) -> BoxFut<'a>;
}

/// Everything the loop talks to, injectable so tests run without LibreWolf, D-Bus or real time.
pub struct Deps {
    pub zoho: ZohoClient,
    pub notifier: Box<dyn Fn(Notice) + Send>,
    pub browser: Box<dyn BrowserOps + Send>,
    pub ticks: mpsc::Receiver<Tick>,
    pub clock: Box<dyn Fn() -> DateTime<Local> + Send>,
    /// `None` without a `[mail]` table
    pub mail: Option<MailClient>,
    /// `None` without a `[tailnet]` table
    pub tailnet: Option<TailnetDeps>,
    /// used only with a non-empty `work_units`
    pub units: Arc<dyn UnitOps>,
}

/// The work tailnet's side of the daemon; the gate itself runs outside (it reads the same snapshots).
pub struct TailnetDeps {
    pub ops: Arc<dyn TailnetOps>,
    pub snapshots: watch::Sender<Option<Snapshot>>,
    pub hosts_file: PathBuf,
}

/// Messages from the daemon's own background tasks.
enum Internal {
    /// a start (with shields-up) or stop finished; `seq` = which wish
    TailnetDone {
        seq: u64,
        on: bool,
        error: Option<ErrorInfo>,
    },
    /// `start` waited for the work tailnet (Running or the timeout); `generation` = which wait
    OpenBrowser { generation: u64 },
    /// the work units were started or stopped; `error` names the ones that failed
    UnitsDone { error: Option<ErrorInfo> },
}

struct TailnetCtl {
    ops: Arc<dyn TailnetOps>,
    snapshots: watch::Sender<Option<Snapshot>>,
    wants: mpsc::UnboundedSender<(u64, bool)>,
    /// the latest wish's number: only its result may touch the state
    seq: u64,
}

/// Starts (`true`) or stops every work unit, one wish after the other, so the loop never waits on systemctl.
async fn units_control(
    ops: Arc<dyn UnitOps>,
    units: Vec<String>,
    mut wants: mpsc::UnboundedReceiver<bool>,
    events: mpsc::UnboundedSender<Internal>,
) {
    while let Some(start) = wants.recv().await {
        let mut failed = vec![];
        for unit in &units {
            let r = if start {
                ops.start(unit).await
            } else {
                ops.stop(unit).await
            };
            if let Err(e) = r {
                failed.push(format!("{unit}: {e:#}"));
            }
        }
        let error = (!failed.is_empty()).then(|| ErrorInfo {
            kind: "units".into(),
            message: format!(
                "{} failed: {}",
                if start { "starting" } else { "stopping" },
                failed.join("; ")
            ),
        });
        _ = events.send(Internal::UnitsDone { error });
    }
}

/// Starts and stops one at a time, in order, so the loop never waits on systemctl.
async fn tailnet_control(
    ops: Arc<dyn TailnetOps>,
    mut wants: mpsc::UnboundedReceiver<(u64, bool)>,
    events: mpsc::UnboundedSender<Internal>,
) {
    while let Some((seq, on)) = wants.recv().await {
        let r = if on {
            start_shielded(&*ops).await
        } else {
            ops.stop().await
        };
        let error = r.err().map(|e| ErrorInfo {
            kind: "tailnet".into(),
            message: format!("{e:#}"),
        });
        if let Some(e) = &error {
            eprintln!("tailnet: {}", e.message);
        }
        _ = events.send(Internal::TailnetDone { seq, on, error });
    }
}

/// Start, then shields-up (no inbound connections) once the LocalAPI answers; without the shield, stop again.
async fn start_shielded(ops: &dyn TailnetOps) -> anyhow::Result<()> {
    ops.start().await?;
    let (tries, pause) = ops.shield_retry();
    let mut last = None;
    for _ in 0..tries {
        match ops.shields_up().await {
            Ok(()) => return Ok(()),
            Err(e) => last = Some(e),
        }
        tokio::time::sleep(pause).await;
    }
    _ = ops.stop().await;
    Err(last
        .expect("tried")
        .context("shields-up failed, so the work tailnet was stopped again"))
}

async fn snapshot_changed(
    rx: &mut Option<watch::Receiver<Option<Snapshot>>>,
) -> Result<(), watch::error::RecvError> {
    match rx {
        Some(rx) => rx.changed().await,
        None => std::future::pending().await,
    }
}

type Command = (Request, oneshot::Sender<String>);

/// Bound of the remembered mail ids (the list shows at most 20 at a time).
const MAIL_SEEN_MAX: usize = 1000;

/// A second check-in (or check-out) that Zoho hasn't confirmed yet waits this long: it could add a time
/// interval in Zoho People, and every changed interval emails the user's manager.
const WRITE_GUARD_SECS: i64 = 600;

const ENDPOINTS: [Endpoint; 8] = [
    Endpoint::Me,
    Endpoint::Checkin,
    Endpoint::Checkout,
    Endpoint::StatusCurrent,
    Endpoint::Statuses,
    Endpoint::Attendance,
    Endpoint::Report,
    Endpoint::Token,
];

pub async fn run(cfg: Config, deps: Deps, socket: PathBuf) -> anyhow::Result<()> {
    let listener = bind(&socket).await?;
    let (cmd_tx, mut cmd_rx) = mpsc::channel::<Command>(16);
    let (lines, _) = broadcast::channel::<String>(16);
    tokio::spawn(accept(listener, cmd_tx, lines.clone()));
    let Deps {
        zoho,
        notifier,
        browser,
        mut ticks,
        clock,
        mail,
        tailnet,
        units,
    } = deps;
    let mut d = Daemon::new(cfg, zoho, notifier, browser, clock, lines);
    d.mail = mail;
    let (internal_tx, mut internal_rx) = mpsc::unbounded_channel();
    let mut snapshots = None;
    if let Some(t) = tailnet {
        tokio::spawn(tailnet::snapshot_task(
            t.ops.clone(),
            t.snapshots.clone(),
            t.hosts_file,
        ));
        let (wants, wants_rx) = mpsc::unbounded_channel();
        tokio::spawn(tailnet_control(
            t.ops.clone(),
            wants_rx,
            internal_tx.clone(),
        ));
        snapshots = Some(t.snapshots.subscribe());
        d.tailnet = Some(TailnetCtl {
            ops: t.ops,
            snapshots: t.snapshots,
            wants,
            seq: 0,
        });
        d.state.tailnet = Some(TailnetState {
            active: false,
            backend: None,
            manual: false,
            error: None,
        });
    }
    if !d.cfg.work_units.is_empty() {
        let (wants, wants_rx) = mpsc::unbounded_channel();
        let list = d.cfg.work_units.clone();
        tokio::spawn(units_control(units, list, wants_rx, internal_tx.clone()));
        d.units = Some(wants);
    }
    d.internal = Some(internal_tx);
    d.poll().await;
    d.attendance().await;
    d.poll_mail().await;
    d.publish(true);
    loop {
        tokio::select! {
            biased;
            Some(t) = ticks.recv() => d.tick(t).await,
            Some((req, reply)) = cmd_rx.recv() => d.command(req, reply).await,
            Some(ev) = internal_rx.recv() => d.internal(ev).await,
            Ok(()) = snapshot_changed(&mut snapshots) => d.snapshot_changed(),
            else => bail!("daemon channels closed"),
        }
    }
}

async fn bind(socket: &Path) -> anyhow::Result<UnixListener> {
    // someone listening = a live daemon; never steal its socket
    if UnixStream::connect(socket).await.is_ok() {
        bail!("another workmode daemon is running ({})", socket.display());
    }
    match std::fs::remove_file(socket) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            return Err(e).context(format!("removing stale {}", socket.display()));
        }
        _ => {}
    }
    let listener =
        UnixListener::bind(socket).with_context(|| format!("binding {}", socket.display()))?;
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

async fn accept(
    listener: UnixListener,
    cmds: mpsc::Sender<Command>,
    lines: broadcast::Sender<String>,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let (cmds, lines) = (cmds.clone(), lines.clone());
                // a client hanging up mid-reply is its own business
                tokio::spawn(async move { _ = serve(stream, cmds, lines).await });
            }
            Err(e) => {
                eprintln!("accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

async fn serve(
    stream: UnixStream,
    cmds: mpsc::Sender<Command>,
    lines: broadcast::Sender<String>,
) -> anyhow::Result<()> {
    let (r, mut w) = stream.into_split();
    let mut input = BufReader::new(r).lines();
    while let Some(line) = input.next_line().await? {
        let req = match serde_json::from_str::<Request>(&line) {
            Ok(req) => req,
            Err(e) => {
                w.write_all(
                    format!(
                        "{}\n",
                        json!({"ok": false, "error": format!("bad request: {e}")})
                    )
                    .as_bytes(),
                )
                .await?;
                continue;
            }
        };
        // subscribe before asking for the current state, so no change falls between the two
        let watch = matches!(req, Request::Watch).then(|| lines.subscribe());
        let (tx, rx) = oneshot::channel();
        cmds.send((req, tx)).await?;
        w.write_all(format!("{}\n", rx.await?).as_bytes()).await?;
        if let Some(mut sub) = watch {
            loop {
                match sub.recv().await {
                    Ok(line) => w.write_all(format!("{line}\n").as_bytes()).await?,
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => return Ok(()),
                }
            }
        }
    }
    Ok(())
}

fn hm(t: i64) -> String {
    Local
        .timestamp_opt(t, 0)
        .single()
        .map_or_else(String::new, |t| t.format("%H:%M").to_string())
}

struct Daemon {
    cfg: Config,
    zoho: ZohoClient,
    notifier: Box<dyn Fn(Notice) + Send>,
    browser: Box<dyn BrowserOps + Send>,
    clock: Box<dyn Fn() -> DateTime<Local> + Send>,
    lines: broadcast::Sender<String>,
    state: State,
    published: Option<String>,
    /// last published state, once `me` has succeeded: what "changed elsewhere" compares against
    baseline: Option<State>,
    me_seen: bool,
    expected: Expected,
    latch: ErrorLatch,
    /// unresolved poll errors by source, latest last
    errors: Vec<(&'static str, ErrorInfo)>,
    today: Option<(NaiveDate, AttendanceDay)>,
    /// from the report of the last 14 days, fetched once per date: (date, completed seconds of this week's earlier
    /// days, latest check-out before today)
    report: Option<(NaiveDate, u64, Option<i64>)>,
    /// refetch attendance on the next poll (Zoho People may see our own check-in/out late)
    attendance_due: bool,
    /// direction and time of the last check-in/out that may have reached Zoho, until `me` confirms it
    last_write: Option<(bool, i64)>,
    last_auth_reset: Option<i64>,
    /// from `me`, for People's user report
    email: Option<String>,
    mail: Option<MailClient>,
    /// the next list only records what is there (after start, or when notifications get turned on)
    mail_baseline: bool,
    mail_last_total: Option<u32>,
    /// every listed id, oldest first: a mail never notifies twice, also after read → unread
    mail_seen: VecDeque<String>,
    /// oldest date of the previous list when it was full (`LIST_LIMIT` items), else `None`
    mail_floor: Option<i64>,
    /// mail errors have their own latch: a Zoho outage must not hide an expired mailflow token, nor the reverse
    mail_latch: ErrorLatch,
    tailnet: Option<TailnetCtl>,
    /// wishes for the work units' worker; `None` without `work_units`
    units: Option<mpsc::UnboundedSender<bool>>,
    /// the checked-in state the tailnet and the work units last followed; `None` before the first `me`
    seen_checked_in: Option<bool>,
    internal: Option<mpsc::UnboundedSender<Internal>>,
    /// bumped by every browser wait and every stop/close: a wait that is no longer the latest opens nothing
    browser_wait: u64,
}

impl Daemon {
    fn new(
        cfg: Config,
        zoho: ZohoClient,
        notifier: Box<dyn Fn(Notice) + Send>,
        browser: Box<dyn BrowserOps + Send>,
        clock: Box<dyn Fn() -> DateTime<Local> + Send>,
        lines: broadcast::Sender<String>,
    ) -> Daemon {
        let state = State {
            daemon_running: true,
            checked_in: false,
            checkin_since: None,
            checkin_text: String::new(),
            checkin_allowed: true,
            attendance_writes: cfg.attendance_writes,
            last_checkout: None,
            presence: None,
            hours: hours(0, 0, None, clock(), &cfg),
            browser_running: browser.running(),
            last_sync: None,
            rate_limited_until: None,
            error: None,
            tailnet: None,
            mail: cfg.mail.as_ref().map(|m| MailState {
                enabled: m.count || m.notify,
                count: m.count,
                notify: m.notify,
                url: m.url.clone(),
                unread: None,
                last_check: None,
                error: None,
            }),
        };
        Daemon {
            cfg,
            zoho,
            notifier,
            browser,
            clock,
            lines,
            state,
            published: None,
            baseline: None,
            me_seen: false,
            expected: Expected::default(),
            latch: ErrorLatch::default(),
            errors: vec![],
            today: None,
            report: None,
            attendance_due: false,
            last_write: None,
            last_auth_reset: None,
            email: None,
            mail: None,
            mail_baseline: true,
            mail_last_total: None,
            mail_seen: VecDeque::new(),
            mail_floor: None,
            mail_latch: ErrorLatch::default(),
            tailnet: None,
            internal: None,
            browser_wait: 0,
            units: None,
            seen_checked_in: None,
        }
    }

    fn mail_fail(&mut self, e: &ZohoError) {
        let info = mail_error_info(e);
        eprintln!("mail: {}: {}", info.kind, info.message);
        if self.mail_latch.on_error("mail", &info).is_some() {
            (self.notifier)(mail_error_notice(&info));
        }
        if let Some(m) = &mut self.state.mail {
            m.error = Some(info);
        }
    }

    /// The unread total; the list only when notifications are on and the total rose (or for a baseline).
    async fn poll_mail(&mut self) {
        let Some(m) = &self.state.mail else { return };
        if !m.enabled {
            return;
        }
        let (notify, url) = (m.notify, m.url.clone());
        let total = match &self.mail {
            Some(c) => c.unread_total().await,
            None => return,
        };
        let total = match total {
            Ok(t) => t,
            Err(e) => return self.mail_fail(&e),
        };
        let rise = self
            .mail_last_total
            .replace(total)
            .map_or(0, |prev| total.saturating_sub(prev));
        let now = self.ts();
        if let Some(m) = &mut self.state.mail {
            m.unread = Some(total);
            m.last_check = Some(now);
        }
        // the list on every poll: the total can stay the same while one mail is read and another arrives
        if notify {
            let list = match &self.mail {
                Some(c) => c.unread_list().await,
                None => return,
            };
            let items = match list {
                Ok(items) => items,
                Err(e) => return self.mail_fail(&e),
            };
            // Unread mail older than the oldest item of a full previous list was there all along (backlog sliding
            // into the window as newer mail gets read), not new. Cost: a delivery delayed so much that its Date is
            // older than that floor is never announced.
            let floor = self.mail_floor;
            self.mail_floor = if items.len() >= LIST_LIMIT {
                items.iter().filter_map(|i| i.date).min()
            } else {
                None
            };
            let mut new = vec![];
            for i in items {
                if self.mail_seen.contains(&i.id) {
                    continue;
                }
                self.mail_seen.push_back(i.id.clone());
                if self.mail_seen.len() > MAIL_SEEN_MAX {
                    self.mail_seen.pop_front();
                }
                if floor.is_none_or(|f| i.date.is_none_or(|d| d >= f)) {
                    new.push(i);
                }
            }
            if !self.mail_baseline {
                for n in mail_notices(&new, rise, &url) {
                    (self.notifier)(n);
                }
            }
            self.mail_baseline = false;
        }
        self.mail_latch.on_success("mail");
        if let Some(m) = &mut self.state.mail {
            m.error = None;
        }
    }

    fn ts(&self) -> i64 {
        (self.clock)().timestamp()
    }

    fn window(&self) -> i64 {
        2 * self.cfg.poll_interval as i64
    }

    fn ok(&mut self, source: &'static str) {
        self.errors.retain(|(s, _)| *s != source);
        self.latch.on_success(source);
        self.state.last_sync = Some(self.ts());
    }

    fn fail(&mut self, source: &'static str, e: &ZohoError) {
        let info = error_info(e);
        eprintln!("{source}: {}: {}", info.kind, info.message);
        if let Some(n) = self.latch.on_error(source, &info) {
            (self.notifier)(n);
        }
        self.errors.retain(|(s, _)| *s != source);
        self.errors.push((source, info));
    }

    /// Errors of the user's own commands notify every time; the reply carries the message too.
    fn command_error(&mut self, e: &ZohoError) -> String {
        let info = error_info(e);
        eprintln!("command: {}: {}", info.kind, info.message);
        (self.notifier)(error_notice(&info));
        info.message
    }

    fn apply_me(&mut self, me: MeInfo) {
        self.state.checked_in = me.checked_in;
        self.state.checkin_since = me.checkin_since;
        self.state.checkin_text = me.checkin_text;
        self.state.checkin_allowed = me.checkin_allowed;
        if me.email.is_some() {
            self.email = me.email;
        }
        self.me_seen = true;
        // every check-in/check-out, wherever it is seen first (a poll, `start`, the first `me` after a start)
        let checked_in = self.state.checked_in;
        let before = self.seen_checked_in.replace(checked_in);
        if before != Some(checked_in) {
            self.set_tailnet(checked_in, false);
            let hours = &self.state.hours;
            if checked_in {
                self.set_units(true);
            } else if before == Some(true) && hours.today_secs >= hours.daily_target_secs {
                // a check-out from anywhere, judged by the hours from before it (at most one poll old; `stop`
                // recomputes first): below the daily target (a lunch break) the units keep running
                self.set_units(false);
            }
        }
        if self
            .last_write
            .is_some_and(|(checked_in, _)| checked_in == self.state.checked_in)
        {
            self.last_write = None;
        }
    }

    async fn poll_me(&mut self) {
        if self.zoho.locked_until(Endpoint::Me, self.ts()).is_some() {
            return;
        }
        match self.zoho.me().await {
            Ok(me) => {
                self.apply_me(me);
                self.ok("me");
            }
            Err(e) => self.fail("me", &e),
        }
    }

    async fn poll_presence(&mut self) {
        if self
            .zoho
            .locked_until(Endpoint::StatusCurrent, self.ts())
            .is_some()
        {
            return;
        }
        match self.zoho.presence().await {
            Ok(p) => {
                self.state.presence = Some(p);
                self.ok("presence");
            }
            Err(e) => self.fail("presence", &e),
        }
    }

    async fn poll(&mut self) {
        self.poll_me().await;
        self.poll_presence().await;
    }

    /// Today, plus this week's earlier days from one report, once per day.
    async fn attendance(&mut self) {
        if self
            .zoho
            .locked_until(Endpoint::Attendance, self.ts())
            .is_some()
        {
            return;
        }
        let today = (self.clock)().date_naive();
        match self.zoho.attendance_today().await {
            Ok(day) => {
                self.today = Some((today, day));
                self.ok("attendance");
            }
            Err(e) => return self.fail("attendance", &e),
        }
        if self.report.is_some_and(|(d, ..)| d == today) {
            return;
        }
        // the report needs your email, known once `me` has answered; the Hours tick retries until then
        let Some(email) = self.email.clone() else {
            return;
        };
        if self
            .zoho
            .locked_until(Endpoint::Report, self.ts())
            .is_some()
        {
            return;
        }
        // one call for both: the week's earlier days and the last check-out of the last 14 days
        let (from, yesterday) = (today - Days::new(14), today - Days::new(1));
        match self.zoho.report(from, yesterday, &email).await {
            Ok(days) => {
                let monday = week_start(today);
                let week = days
                    .iter()
                    .filter(|r| r.date >= monday && r.date < today)
                    .map(|r| r.total_secs)
                    .sum();
                let last_out = days.iter().filter_map(|r| r.last_out).max();
                self.report = Some((today, week, last_out));
                self.ok("report");
            }
            Err(e) => self.fail("report", &e),
        }
    }

    fn recompute(&mut self) {
        let now = (self.clock)();
        let date = now.date_naive();
        let today = self
            .today
            .as_ref()
            .filter(|(d, _)| *d == date)
            .map(|(_, a)| a);
        let (past, earlier_checkout) = self
            .report
            .filter(|(d, ..)| *d == date)
            .map_or((0, None), |(_, week, last)| (week, last));
        // the running session: People's open entry, else Cliq's check-in
        let since = today
            .and_then(|a| a.open_since)
            .or(self.state.checkin_since.filter(|_| self.state.checked_in));
        self.state.hours = hours(
            today.map_or(0, |a| a.closed_secs),
            past,
            since,
            now,
            &self.cfg,
        );
        self.state.last_checkout = today.and_then(|a| a.last_checkout).max(earlier_checkout);
        self.state.browser_running = self.browser.running();
        self.state.rate_limited_until = ENDPOINTS
            .iter()
            .filter_map(|&ep| self.zoho.locked_until(ep, now.timestamp()))
            .max();
        self.state.error = self.errors.last().map(|(_, e)| e.clone());
    }

    /// Recompute, notify changes made elsewhere, broadcast to watchers on change (or always).
    fn publish(&mut self, always: bool) {
        self.recompute();
        for n in notices(
            self.baseline.as_ref(),
            &self.state,
            &self.expected,
            self.ts(),
            hm,
        ) {
            (self.notifier)(n);
        }
        if self.me_seen {
            self.baseline = Some(self.state.clone());
        }
        let line = serde_json::to_string(&self.state).expect("state serializes");
        if always || self.published.as_ref() != Some(&line) {
            // Err only means nobody is watching
            _ = self.lines.send(line.clone());
            self.published = Some(line);
        }
    }

    fn reply(&self, r: Result<(), String>) -> String {
        match r {
            Ok(()) => json!({"ok": true, "state": self.state}).to_string(),
            Err(e) => json!({"ok": false, "error": e}).to_string(),
        }
    }

    async fn tick(&mut self, t: Tick) {
        match t {
            Tick::Poll => {
                let was = self.me_seen.then_some(self.state.checked_in);
                self.poll().await;
                // a check-in/out (here or elsewhere) changes today's completed hours
                if self.attendance_due || was.is_some_and(|w| w != self.state.checked_in) {
                    self.attendance_due = false;
                    self.attendance().await;
                }
                self.publish(false);
            }
            Tick::Hours => {
                // covers midnight and waking from suspend, where the monotonic intervals don't advance
                let date = (self.clock)().date_naive();
                // and retries a failed attendance fetch within a minute instead of 15
                if self.today.as_ref().is_none_or(|(d, _)| *d != date)
                    || self.report.is_none_or(|(d, ..)| d != date)
                    || self.errors.iter().any(|(s, _)| *s == "attendance")
                {
                    self.attendance().await;
                }
                self.publish(true);
            }
            Tick::Attendance => {
                self.attendance().await;
                self.publish(false);
            }
            Tick::Mail => {
                self.poll_mail().await;
                self.publish(false);
            }
        }
    }

    async fn command(&mut self, req: Request, reply: oneshot::Sender<String>) {
        match req {
            Request::Status => {
                self.recompute();
                _ = reply.send(self.reply(Ok(())));
            }
            Request::Watch => {
                self.recompute();
                _ = reply.send(serde_json::to_string(&self.state).expect("state serializes"));
            }
            Request::Start => self.start_stop(true, reply).await,
            Request::Stop => self.start_stop(false, reply).await,
            Request::Presence { code } => self.set_presence(code, reply).await,
            Request::Browser { action, url } => {
                let r = match (action.as_str(), url.as_deref()) {
                    ("open", None) => self.browser.open().await,
                    ("focus", None) => self.browser.focus().await,
                    ("close", None) => {
                        self.browser_wait += 1;
                        self.browser.close().await
                    }
                    // the url ends up in the browser's argv: no flags, no local files
                    ("open_url", Some(u))
                        if u.starts_with("https://") || u.starts_with("http://") =>
                    {
                        self.browser.open_url(u).await
                    }
                    ("open_url", _) => Err(anyhow!("open_url needs an http(s) url")),
                    _ => Err(anyhow!(
                        "unknown browser action {action:?} (use open, focus, close, or open_url with a url)"
                    )),
                };
                self.publish(false);
                _ = reply.send(self.reply(r.map_err(|e| format!("{e:#}"))));
            }
            Request::Tailnet { action } => {
                let r = match (action.as_str(), self.tailnet.is_some()) {
                    (_, false) => {
                        Err("the work tailnet is not configured (no [tailnet])".to_string())
                    }
                    ("on" | "off", true) => {
                        self.set_tailnet(action == "on", true);
                        Ok(())
                    }
                    _ => Err(format!("unknown tailnet action {action:?} (use on, off)")),
                };
                // published before the reply: the plugin's switch follows the state and must not bounce
                self.publish(false);
                _ = reply.send(self.reply(r));
            }
            Request::MailSettings { count, notify } => {
                // without [mail] a no-op: the plugin sends its settings on every host
                let mut just_enabled = false;
                if let Some(m) = &mut self.state.mail {
                    if notify && !m.notify {
                        self.mail_baseline = true;
                    }
                    just_enabled = !m.enabled && (count || notify);
                    (m.count, m.notify, m.enabled) = (count, notify, count || notify);
                }
                self.publish(false);
                _ = reply.send(self.reply(Ok(())));
                if just_enabled {
                    self.poll_mail().await;
                    self.publish(false);
                }
            }
            Request::Refresh => {
                if self.state.last_sync.is_none_or(|t| self.ts() - t >= 10) {
                    // each reset may cost a token request, and Zoho limits those: one per minute
                    if self.last_auth_reset.is_none_or(|t| self.ts() - t >= 60) {
                        self.last_auth_reset = Some(self.ts());
                        self.zoho.reset_auth();
                    }
                    self.poll().await;
                    self.attendance().await;
                    self.publish(false);
                }
                _ = reply.send(self.reply(Ok(())));
            }
        }
    }

    /// Ok(true) when a check-in/out was sent. Never writes on a stale or unknown state: a blind write could
    /// create a duplicate time interval in Zoho People.
    async fn attendance_change(&mut self, start: bool) -> Result<bool, String> {
        let me = match self.zoho.me().await {
            Ok(me) => {
                self.apply_me(me.clone());
                self.ok("me");
                me
            }
            Err(e) => return Err(self.command_error(&e)),
        };
        if me.checked_in == start {
            return Ok(false);
        }
        if start && !me.checkin_allowed {
            let info = ErrorInfo {
                kind: "checkin_not_allowed".into(),
                message: "Zoho does not allow a check-in right now".into(),
            };
            (self.notifier)(error_notice(&info));
            return Err(info.message);
        }
        if !self.cfg.attendance_writes {
            return Err("attendance writes are disabled".into());
        }
        if let Some((checked_in, at)) = self.last_write
            && checked_in == start
            && self.ts() - at < WRITE_GUARD_SECS
        {
            let what = if start { "check-in" } else { "check-out" };
            return Err(format!(
                "a {what} was sent at {} and Zoho has not confirmed it yet; not sending another",
                hm(at)
            ));
        }
        let r = if start {
            self.zoho.checkin().await
        } else {
            self.zoho.checkout().await
        };
        // a timed-out request may still have reached Zoho
        if matches!(r, Ok(()) | Err(ZohoError::Network(_))) {
            self.last_write = Some((start, self.ts()));
        }
        r.map(|()| true).map_err(|e| self.command_error(&e))
    }

    fn set_units(&self, start: bool) {
        if let Some(wants) = &self.units {
            _ = wants.send(start);
        }
    }

    fn set_tailnet(&mut self, on: bool, manual: bool) {
        let Some(t) = &mut self.tailnet else { return };
        t.seq += 1;
        _ = t.wants.send((t.seq, on));
        if let Some(ts) = &mut self.state.tailnet {
            (ts.active, ts.manual, ts.error) = (on, manual, None);
        }
    }

    fn snapshot_changed(&mut self) {
        let backend = self
            .tailnet
            .as_ref()
            .and_then(|t| t.snapshots.borrow().as_ref().map(|s| s.backend.clone()));
        if let Some(ts) = &mut self.state.tailnet {
            ts.backend = backend;
        }
        self.publish(false);
    }

    async fn internal(&mut self, ev: Internal) {
        match ev {
            Internal::TailnetDone { seq, on, error } => {
                // a result for an older wish says nothing about the current one
                if self.tailnet.as_ref().is_some_and(|t| t.seq == seq)
                    && let Some(ts) = &mut self.state.tailnet
                {
                    // a failed start leaves the switch off
                    if error.is_some() && on {
                        ts.active = false;
                    }
                    ts.error = error;
                }
            }
            Internal::OpenBrowser { generation } => {
                if generation == self.browser_wait
                    && let Err(e) = self.browser.open().await
                {
                    eprintln!("work browser: {e:#}");
                }
            }
            Internal::UnitsDone { error } => {
                self.errors.retain(|(s, _)| *s != "units");
                match error {
                    Some(info) => {
                        eprintln!("units: {}", info.message);
                        if let Some(n) = self.latch.on_error("units", &info) {
                            (self.notifier)(n);
                        }
                        self.errors.push(("units", info));
                    }
                    None => self.latch.on_success("units"),
                }
            }
        }
        self.publish(false);
    }

    /// With the work tailnet, `start` opens the work browser from a background task once the tailnet is Running (or
    /// after `browser_wait`), so its first pages already go through the gate; the loop never waits.
    fn open_browser_when_running(&mut self) -> bool {
        let (Some(t), Some(events)) = (&self.tailnet, &self.internal) else {
            return false;
        };
        let (mut rx, wait, events) = (
            t.snapshots.subscribe(),
            t.ops.browser_wait(),
            events.clone(),
        );
        self.browser_wait += 1;
        let generation = self.browser_wait;
        tokio::spawn(async move {
            let running = async {
                loop {
                    if rx
                        .borrow_and_update()
                        .as_ref()
                        .is_some_and(|s| s.backend == "Running")
                    {
                        return;
                    }
                    if rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                }
            };
            _ = tokio::time::timeout(wait, running).await;
            _ = events.send(Internal::OpenBrowser { generation });
        });
        true
    }

    async fn start_stop(&mut self, start: bool, reply: oneshot::Sender<String>) {
        // judged before the check-out ends the running session: below the daily target (a lunch break) it stays open
        self.recompute();
        let close = self.state.hours.today_secs >= self.state.hours.daily_target_secs;
        let written = self.attendance_change(start).await;
        let now = self.ts();
        self.expected.checked_in = Some((start, now + self.window()));
        if written == Ok(true) {
            // Cliq may switch the presence on check-in/out (user preference)
            self.expected.presence_quiet_until = now + self.window();
            self.attendance_due = true;
        }
        let browser = if start && self.open_browser_when_running() {
            Ok(())
        } else if start {
            self.browser.open().await
        } else {
            // a browser wait from an earlier `start` must not reopen it
            self.browser_wait += 1;
            if close {
                self.browser.close().await
            } else {
                Ok(())
            }
        };
        self.state.browser_running = self.browser.running();
        let result = written
            .map(drop)
            .and(browser.map_err(|e| format!("work browser: {e:#}")));
        _ = reply.send(self.reply(result));
        self.poll_me().await;
        self.attendance().await;
        self.publish(false);
    }

    async fn set_presence(&mut self, code: String, reply: oneshot::Sender<String>) {
        if !PRESENCE_CODES.contains(&code.as_str()) {
            _ = reply.send(self.reply(Err(format!(
                "unknown presence code {code:?} (use {})",
                PRESENCE_CODES.join(", ")
            ))));
            return;
        }
        let message = self.cfg.presence_messages[&code].clone();
        let r = self.zoho.set_presence(&code, &message).await;
        let r = r.map_err(|e| self.command_error(&e));
        if r.is_ok() {
            self.expected.presence = Some((code, self.ts() + self.window()));
        }
        _ = reply.send(self.reply(r));
        self.poll_presence().await;
        self.publish(false);
    }
}
