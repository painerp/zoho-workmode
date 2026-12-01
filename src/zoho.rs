use crate::config::Credentials;
use crate::hours::parse_hm;
use chrono::{Local, NaiveDate, NaiveDateTime};
use reqwest::{Method, StatusCode};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::time::Duration;

pub const PRESENCE_CODES: [&str; 5] = ["available", "busy", "away", "dnd", "invisible"];
/// Zoho limits token refreshes, so a failed one blocks further attempts for this long.
const AUTH_PAUSE_SECS: i64 = 600;

pub struct Bases {
    pub accounts: String,
    pub cliq: String,
    pub people: String,
}

impl Bases {
    pub fn for_region(region: &str) -> Bases {
        Bases {
            accounts: format!("https://accounts.zoho.{region}"),
            cliq: format!("https://cliq.zoho.{region}"),
            people: format!("https://people.zoho.{region}"),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Endpoint {
    Me,
    Checkin,
    Checkout,
    StatusCurrent,
    Statuses,
    StatusSet,
    Attendance,
    /// People's attendance report (past days of the week)
    Report,
    /// the OAuth token endpoint
    Token,
}

impl Endpoint {
    fn lock_secs(self) -> i64 {
        match self {
            Endpoint::Checkin | Endpoint::Checkout | Endpoint::Attendance | Endpoint::Token => 600,
            _ => 300,
        }
    }
}

#[derive(thiserror::Error, Debug, Clone, PartialEq)]
pub enum ZohoError {
    #[error("{0}")]
    Auth(String),
    #[error("rate limited until {until}")]
    RateLimited { until: i64 },
    #[error("Zoho blocks token refreshes until {until}")]
    TokenRateLimited { until: i64 },
    #[error("{0}")]
    Network(String),
    #[error("{0}")]
    Api(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct MeInfo {
    pub checked_in: bool,
    pub checkin_since: Option<i64>,
    pub checkin_text: String,
    pub checkin_allowed: bool,
    /// needed for People's user report
    pub email: Option<String>,
}

#[derive(Serialize, Clone, PartialEq, Debug)]
pub struct Presence {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReportDay {
    pub date: NaiveDate,
    pub total_secs: u64,
    pub last_out: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AttendanceDay {
    /// sum of today's closed check-in/check-out pairs
    pub closed_secs: u64,
    /// check-in of the latest entry without a check-out
    pub open_since: Option<i64>,
    pub last_checkout: Option<i64>,
}

pub fn presence_label(code: &str) -> &'static str {
    match code {
        "available" => "Available",
        "busy" => "Busy",
        "away" => "Away",
        "dnd" => "Do not disturb",
        "invisible" => "Invisible",
        _ => "Unknown",
    }
}

pub struct ZohoClient {
    http: reqwest::Client,
    bases: Bases,
    creds: Credentials,
    attendance_writes: bool,
    token: Option<(String, i64)>,
    auth_pause: Option<(i64, String)>,
    last_forced_refresh: Option<i64>,
    locks: HashMap<Endpoint, i64>,
    token_cache: Option<PathBuf>,
}

pub(crate) fn unix_now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(crate) fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .connect_timeout(Duration::from_secs(5))
        .pool_idle_timeout(Duration::from_secs(90))
        .build()
        .expect("building the HTTP client")
}

pub(crate) fn network(e: reqwest::Error) -> ZohoError {
    let mut msg = e.to_string();
    let mut src = std::error::Error::source(&e);
    while let Some(s) = src {
        msg = format!("{msg}: {s}");
        src = s.source();
    }
    ZohoError::Network(msg)
}

/// Responses may wrap their payload in `data`; fall back to the top level.
fn data(v: &Value) -> &Value {
    v.get("data").filter(|d| !d.is_null()).unwrap_or(v)
}

fn as_i64(v: Option<&Value>) -> Option<i64> {
    match v? {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn as_bool(v: Option<&Value>) -> Option<bool> {
    match v? {
        Value::Bool(b) => Some(*b),
        Value::Number(n) => n.as_i64().and_then(|n| match n {
            1 => Some(true),
            0 => Some(false),
            _ => None,
        }),
        Value::String(s) => match s.to_lowercase().as_str() {
            "1" | "true" | "in" => Some(true),
            "0" | "false" | "out" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn id_of(v: &Value) -> Option<String> {
    match v.get("id")? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

pub(crate) fn truncate(s: &str) -> String {
    s.chars().take(300).collect()
}

/// Only the boolean `checkin_status` tells the state: `checkin_status_text` is localized ("Zum Einchecken
/// vorgesehen" while out), so anything else is an error, never a guess.
pub(crate) fn parse_me(v: &Value) -> Result<MeInfo, ZohoError> {
    let d = data(v);
    let Some(checked_in) = d.get("checkin_status").and_then(Value::as_bool) else {
        return Err(ZohoError::Api(
            "me: checkin_status is missing or not a boolean".into(),
        ));
    };
    let text = d
        .get("checkin_status_text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    Ok(MeInfo {
        checked_in,
        checkin_since: as_i64(d.get("checkin_time"))
            .filter(|&ms| checked_in && ms > 0)
            .map(|ms| ms / 1000),
        checkin_text: match (text.is_empty(), checked_in) {
            (false, _) => text.to_string(),
            (true, true) => "In".into(),
            (true, false) => "Out".into(),
        },
        checkin_allowed: as_bool(d.get("checkin_allowed")).unwrap_or(true),
        email: d
            .get("email_id")
            .and_then(Value::as_str)
            .filter(|e| !e.is_empty())
            .map(String::from),
    })
}

/// People's error code that means "threshold limit exceeded"; any other error text mentioning a limit (e.g. a cap
/// on remote days) is a plain error.
const PEOPLE_RATE_LIMITED: i64 = 7209;

/// People reports errors in the body, often with HTTP 200:
/// `{"response":{"status":1,"errors":{"code":7200,"message":"API invocation failed"}}}` → `(Some(7200), "7200: …")`.
fn people_error(v: &Value) -> Option<(Option<i64>, String)> {
    let r = v
        .get("response")
        .filter(|r| as_i64(r.get("status")) == Some(1))?;
    let e = r
        .get("errors")
        .map(|e| e.as_array().and_then(|a| a.first()).unwrap_or(e));
    let code = e.and_then(|e| as_i64(e.get("code")));
    let msg = e
        .and_then(|e| e.get("message"))
        .or(r.get("message"))
        .and_then(Value::as_str)
        .unwrap_or("error without message");
    Some((
        code,
        code.map_or(msg.to_string(), |c| format!("{c}: {msg}")),
    ))
}

/// Other error bodies that come with a 2xx status.
fn body_error(v: &Value) -> Option<String> {
    ["errors", "error"]
        .iter()
        .find_map(|k| v.get(*k).filter(|e| !e.is_null()))
        .map(|e| truncate(&e.to_string()))
}

/// People's local times ("2026-11-30 17:04:00", "30-11-2026 17:04", entries' "30-11-2026 - 17:04"); "-" means none.
// shortcut: read as the system's local time, which is Europe/Berlin here and matches People's Europe/Brussels;
// use People's `responseTimezone` (needs chrono-tz) if the machine ever runs in another zone
fn parse_local(s: &str) -> Option<i64> {
    let s = s.trim();
    let dt = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M",
        "%d-%m-%Y %H:%M:%S",
        "%d-%m-%Y %H:%M",
        "%d-%m-%Y - %H:%M",
    ]
    .iter()
    .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())?;
    Some(dt.and_local_timezone(Local).earliest()?.timestamp())
}

/// A People time field; `None` for "-", "" or a missing field (an open entry has no check-out yet).
fn time_field(entry: &Value, key: &str) -> Result<Option<i64>, ZohoError> {
    let s = entry.get(key).and_then(Value::as_str).unwrap_or("").trim();
    if s.is_empty() || s == "-" {
        return Ok(None);
    }
    parse_local(s)
        .map(Some)
        .ok_or_else(|| ZohoError::Api(format!("People: unexpected {key} {s:?}")))
}

async fn token_request(
    http: &reqwest::Client,
    bases: &Bases,
    form: &[(&str, &str)],
) -> Result<Value, ZohoError> {
    let resp = http
        .post(format!("{}/oauth/v2/token", bases.accounts))
        .form(form)
        .send()
        .await
        .map_err(network)?;
    let status = resp.status();
    let text = resp.text().await.map_err(network)?;
    // HTTP 400 "Access Denied You have made too many requests continuously. Please try again after some time."
    let lower = text.to_lowercase();
    if lower.contains("too many requests") || lower.contains("access denied") {
        return Err(ZohoError::TokenRateLimited {
            until: unix_now() + Endpoint::Token.lock_secs(),
        });
    }
    let v: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    if !status.is_success() || v.get("error").is_some() || !v.is_object() {
        // only Zoho's error code and description: the body of a failed token call carries no secrets, the request does
        let code = v
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("no error code");
        let desc = v
            .get("error_description")
            .and_then(Value::as_str)
            .unwrap_or("");
        return Err(ZohoError::Auth(
            format!(
                "token request failed (HTTP {}): {code} {desc}",
                status.as_u16()
            )
            .trim()
            .to_string(),
        ));
    }
    Ok(v)
}

pub async fn exchange_grant(
    bases: &Bases,
    client_id: &str,
    client_secret: &str,
    code: &str,
) -> Result<String, ZohoError> {
    let form = [
        ("grant_type", "authorization_code"),
        ("client_id", client_id),
        ("client_secret", client_secret),
        ("code", code),
    ];
    let v = token_request(&http_client(), bases, &form).await?;
    v.get("refresh_token")
        .and_then(Value::as_str)
        .map(String::from)
        .ok_or_else(|| {
            ZohoError::Auth(
                "token response has no refresh_token (grant code used or expired?)".into(),
            )
        })
}

impl ZohoClient {
    pub fn new(bases: Bases, creds: Credentials, attendance_writes: bool) -> Self {
        ZohoClient {
            http: http_client(),
            bases,
            creds,
            attendance_writes,
            token: None,
            auth_pause: None,
            last_forced_refresh: None,
            locks: HashMap::new(),
            token_cache: None,
        }
    }

    pub fn reset_auth(&mut self) {
        self.auth_pause = None;
    }

    pub fn locked_until(&self, ep: Endpoint, now: i64) -> Option<i64> {
        self.locks.get(&ep).copied().filter(|&until| until > now)
    }

    /// Shares the access token with other workmode processes (daemon restarts, `raw`) through `path`, because Zoho
    /// allows only a few token refreshes per 10 minutes.
    pub fn with_token_cache(mut self, path: PathBuf) -> Self {
        self.token_cache = Some(path);
        self
    }

    /// Ties a cached token to the credentials that fetched it, without storing them.
    fn cache_key(&self) -> String {
        let mut h = DefaultHasher::new();
        (&self.creds.client_id, &self.creds.refresh_token).hash(&mut h);
        format!("{:016x}", h.finish())
    }

    fn read_cache(&self) -> Option<(String, i64)> {
        let v: Value =
            serde_json::from_str(&std::fs::read_to_string(self.token_cache.as_ref()?).ok()?)
                .ok()?;
        (v.get("key")?.as_str()? == self.cache_key()).then_some(())?;
        Some((
            v.get("access_token")?.as_str()?.to_string(),
            as_i64(v.get("expires"))?,
        ))
    }

    fn write_cache(&self, token: &str, expires: i64) -> std::io::Result<()> {
        let Some(path) = &self.token_cache else {
            return Ok(());
        };
        if let Some(dir) = path.parent() {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)?;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
        let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(
            json!({"access_token": token, "expires": expires, "key": self.cache_key()})
                .to_string()
                .as_bytes(),
        )?;
        std::fs::rename(&tmp, path)
    }

    async fn token(&mut self, force: bool) -> Result<String, ZohoError> {
        let now = unix_now();
        let fresh =
            |t: &Option<(String, i64)>| t.as_ref().is_some_and(|(_, expires)| expires - 300 > now);
        if !force {
            if !fresh(&self.token) {
                self.token = self.read_cache();
            }
            if fresh(&self.token) {
                return Ok(self.token.as_ref().expect("fresh token").0.clone());
            }
        }
        if let Some(until) = self.locked_until(Endpoint::Token, now) {
            return Err(ZohoError::TokenRateLimited { until });
        }
        if let Some((until, msg)) = &self.auth_pause
            && *until > now
        {
            return Err(ZohoError::Auth(msg.clone()));
        }
        let c = &self.creds;
        let form = [
            ("grant_type", "refresh_token"),
            ("refresh_token", c.refresh_token.as_str()),
            ("client_id", c.client_id.as_str()),
            ("client_secret", c.client_secret.as_str()),
        ];
        match token_request(&self.http, &self.bases, &form).await {
            Ok(v) => {
                let Some(t) = v.get("access_token").and_then(Value::as_str) else {
                    return Err(ZohoError::Auth("token response has no access_token".into()));
                };
                let expires = now + as_i64(v.get("expires_in")).unwrap_or(3600);
                self.token = Some((t.to_string(), expires));
                if let Err(e) = self.write_cache(t, expires) {
                    eprintln!("token cache: {e}");
                }
                Ok(t.to_string())
            }
            Err(ZohoError::TokenRateLimited { until }) => {
                self.locks.insert(Endpoint::Token, until);
                Err(ZohoError::TokenRateLimited { until })
            }
            Err(ZohoError::Auth(msg)) => {
                self.token = None;
                self.auth_pause = Some((now + AUTH_PAUSE_SECS, msg.clone()));
                Err(ZohoError::Auth(msg))
            }
            Err(e) => Err(e),
        }
    }

    async fn call(
        &mut self,
        ep: Endpoint,
        method: Method,
        url: String,
        query: &[(&str, String)],
        body: Option<Value>,
    ) -> Result<Value, ZohoError> {
        if let Some(until) = self.locked_until(ep, unix_now()) {
            return Err(ZohoError::RateLimited { until });
        }
        let mut token = self.token(false).await?;
        let mut retried = false;
        loop {
            let mut req = self
                .http
                .request(method.clone(), &url)
                .query(query)
                .header("Authorization", format!("Zoho-oauthtoken {token}"));
            if let Some(b) = &body {
                req = req.json(b);
            }
            let resp = req.send().await.map_err(network)?;
            let status = resp.status();
            let text = resp.text().await.map_err(network)?;
            // a 401 that a fresh token doesn't cure is about that endpoint (e.g. a missing scope): don't spend
            // another of Zoho's limited token refreshes on it for a while
            if status == StatusCode::UNAUTHORIZED
                && !retried
                && self
                    .last_forced_refresh
                    .is_none_or(|t| unix_now() - t >= AUTH_PAUSE_SECS)
            {
                retried = true;
                self.last_forced_refresh = Some(unix_now());
                token = self.token(true).await?;
                continue;
            }
            return self.check(ep, status, &text);
        }
    }

    fn check(&mut self, ep: Endpoint, status: StatusCode, text: &str) -> Result<Value, ZohoError> {
        let parsed: Option<Value> = if text.trim().is_empty() {
            Some(Value::Null)
        } else {
            serde_json::from_str(text).ok()
        };
        let people = parsed.as_ref().and_then(people_error);
        let code = people.as_ref().and_then(|(c, _)| *c);
        let err = match (people, &parsed, status.is_success()) {
            (Some((_, msg)), _, _) => Some(msg),
            (None, Some(v), true) => body_error(v),
            (None, None, true) => Some(format!("unexpected non-JSON response: {}", truncate(text))),
            (None, Some(v), false) => Some(format!(
                "HTTP {}: {}",
                status.as_u16(),
                truncate(&v.to_string())
            )),
            (None, None, false) => Some(format!("HTTP {}: {}", status.as_u16(), truncate(text))),
        };
        let Some(msg) = err else {
            return Ok(parsed.unwrap_or(Value::Null));
        };
        if status == StatusCode::TOO_MANY_REQUESTS || code == Some(PEOPLE_RATE_LIMITED) {
            let until = unix_now() + ep.lock_secs();
            self.locks.insert(ep, until);
            return Err(ZohoError::RateLimited { until });
        }
        if status == StatusCode::UNAUTHORIZED {
            return Err(ZohoError::Auth(msg));
        }
        Err(ZohoError::Api(msg))
    }

    /// The raw JSON of one read call; refuses every endpoint that writes.
    pub async fn raw_get(&mut self, ep: Endpoint) -> Result<Value, ZohoError> {
        let cliq = &self.bases.cliq;
        let url = match ep {
            Endpoint::Me => {
                return self
                    .call(
                        ep,
                        Method::GET,
                        format!("{cliq}/api/v2/me"),
                        &[("source", "remote_tools".into())],
                        None,
                    )
                    .await;
            }
            Endpoint::StatusCurrent => format!("{cliq}/api/v2/statuses/current"),
            Endpoint::Statuses => format!("{cliq}/api/v2/statuses"),
            // today, your own: any `date` makes People fail with 7200, and no `emailId` means your own data
            Endpoint::Attendance => format!(
                "{}/people/api/attendance/getAttendanceEntries",
                self.bases.people
            ),
            _ => return Err(ZohoError::Api(format!("{ep:?} is not a read endpoint"))),
        };
        self.call(ep, Method::GET, url, &[], None).await
    }

    /// People's attendance report for `from..=to` (`{"YYYY-MM-DD": {"TotalHours": "HH:MM", …}, …}`).
    pub async fn raw_report(
        &mut self,
        from: NaiveDate,
        to: NaiveDate,
        email: &str,
    ) -> Result<Value, ZohoError> {
        let url = format!("{}/people/api/attendance/getUserReport", self.bases.people);
        let query = [
            ("sdate", from.format("%Y-%m-%d").to_string()),
            ("edate", to.format("%Y-%m-%d").to_string()),
            ("dateFormat", "yyyy-MM-dd".to_string()),
            ("emailId", email.to_string()),
        ];
        self.call(Endpoint::Report, Method::GET, url, &query, None)
            .await
    }

    /// The days of `from..=to`, sorted: completed seconds ("00:00" and "-" count as nothing) and the last check-out.
    pub async fn report(
        &mut self,
        from: NaiveDate,
        to: NaiveDate,
        email: &str,
    ) -> Result<Vec<ReportDay>, ZohoError> {
        let v = self.raw_report(from, to, email).await?;
        let Some(days) = data(&v).as_object() else {
            return Err(ZohoError::Api(
                "getUserReport: expected an object keyed by date".into(),
            ));
        };
        let mut out = vec![];
        for (day, d) in days {
            let Ok(date) = NaiveDate::parse_from_str(day, "%Y-%m-%d") else {
                continue;
            };
            let total_secs = d
                .get("TotalHours")
                .and_then(Value::as_str)
                .and_then(parse_hm)
                .unwrap_or(0);
            out.push(ReportDay {
                date,
                total_secs,
                last_out: time_field(d, "LastOut")?,
            });
        }
        out.sort_by_key(|r| r.date);
        Ok(out)
    }

    pub async fn me(&mut self) -> Result<MeInfo, ZohoError> {
        parse_me(&self.raw_get(Endpoint::Me).await?)
    }

    async fn attendance_write(&mut self, ep: Endpoint, action: &str) -> Result<(), ZohoError> {
        if !self.attendance_writes {
            return Err(ZohoError::Api("attendance writes are disabled".into()));
        }
        let url = format!("{}/api/v2/me/{action}", self.bases.cliq);
        self.call(ep, Method::PUT, url, &[], None).await.map(drop)
    }

    pub async fn checkin(&mut self) -> Result<(), ZohoError> {
        self.attendance_write(Endpoint::Checkin, "checkin").await
    }

    pub async fn checkout(&mut self) -> Result<(), ZohoError> {
        self.attendance_write(Endpoint::Checkout, "checkout").await
    }

    pub async fn presence(&mut self) -> Result<Presence, ZohoError> {
        let v = self.raw_get(Endpoint::StatusCurrent).await?;
        let d = data(&v);
        let Some(code) = d.get("code").and_then(Value::as_str) else {
            return Err(ZohoError::Api(
                "statuses/current: response has no code".into(),
            ));
        };
        let message = d
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or(presence_label(code));
        Ok(Presence {
            code: code.to_string(),
            message: message.to_string(),
        })
    }

    /// Sets the saved status whose text is `message` (saved statuses carry no code), creating it once if missing.
    pub async fn set_presence(&mut self, code: &str, message: &str) -> Result<(), ZohoError> {
        if !PRESENCE_CODES.contains(&code) {
            return Err(ZohoError::Api(format!(
                "unknown presence code {code:?} (use {})",
                PRESENCE_CODES.join(", ")
            )));
        }
        let list = self.raw_get(Endpoint::Statuses).await?;
        let saved = data(&list)
            .as_array()
            .and_then(|a| {
                a.iter()
                    .find(|s| s.get("message").and_then(Value::as_str) == Some(message))
            })
            .and_then(id_of);
        let id = match saved {
            Some(id) => id,
            None => {
                let url = format!("{}/api/v2/statuses", self.bases.cliq);
                let created = self
                    .call(
                        Endpoint::Statuses,
                        Method::POST,
                        url,
                        &[],
                        Some(json!({"code": code, "message": message})),
                    )
                    .await?;
                id_of(data(&created))
                    .ok_or_else(|| ZohoError::Api("created status has no id".into()))?
            }
        };
        let url = format!("{}/api/v2/statuses/{id}/set", self.bases.cliq);
        self.call(Endpoint::StatusSet, Method::PUT, url, &[], None)
            .await
            .map(drop)
    }

    /// Today's entries: closed pairs, the open one, and the last check-out. `totalHrs` is not used: whether it
    /// includes an open session is unknown, and the running time is added locally.
    pub async fn attendance_today(&mut self) -> Result<AttendanceDay, ZohoError> {
        let v = self.raw_get(Endpoint::Attendance).await?;
        let d = data(&v);
        let Some(entries) = d.get("entries").and_then(Value::as_array) else {
            return Err(ZohoError::Api(
                "getAttendanceEntries: response has no entries".into(),
            ));
        };
        let (mut closed_secs, mut open_since) = (0, None);
        for e in entries {
            match (time_field(e, "checkIn")?, time_field(e, "checkOut")?) {
                (Some(start), Some(end)) => closed_secs += (end - start).max(0) as u64,
                (Some(start), None) => open_since = open_since.max(Some(start)),
                (None, _) => {}
            }
        }
        Ok(AttendanceDay {
            closed_secs,
            open_since,
            last_checkout: d
                .get("lastOut")
                .and_then(Value::as_str)
                .and_then(parse_local),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;
    use wiremock::matchers::{body_json, body_string_contains, method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const ME_IN: &str = include_str!("../tests/fixtures/me_in.json");
    const ME_OUT: &str = include_str!("../tests/fixtures/me_out.json");
    const STATUSES: &str = include_str!("../tests/fixtures/statuses.json");
    const STATUS_CREATED: &str = include_str!("../tests/fixtures/status_created.json");
    const ATTENDANCE: &str = include_str!("../tests/fixtures/attendance_day.json");
    const USER_REPORT: &str = include_str!("../tests/fixtures/user_report.json");
    const TOKEN: &str = include_str!("../tests/fixtures/token.json");

    fn body(s: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_raw(s, "application/json")
    }
    fn unix_now() -> i64 {
        chrono::Utc::now().timestamp()
    }
    fn creds() -> Credentials {
        Credentials {
            client_id: "cid".into(),
            client_secret: "csecret".into(),
            refresh_token: "rtoken".into(),
        }
    }
    fn client(server: &MockServer, writes: bool) -> ZohoClient {
        let u = server.uri();
        ZohoClient::new(
            Bases {
                accounts: u.clone(),
                cliq: u.clone(),
                people: u,
            },
            creds(),
            writes,
        )
    }
    async fn server_with_token() -> MockServer {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/v2/token"))
            .respond_with(body(TOKEN))
            .mount(&s)
            .await;
        s
    }
    async fn hits(s: &MockServer, p: &str) -> usize {
        s.received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == p)
            .count()
    }

    #[tokio::test]
    async fn me_parses_checked_in() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .and(query_param("source", "remote_tools"))
            .respond_with(body(ME_IN))
            .mount(&s)
            .await;
        let me = client(&s, true).me().await.unwrap();
        assert!(me.checked_in);
        assert_eq!(me.checkin_since, Some(1796107680));
        assert_eq!(me.checkin_text, "Eingeloggt");
        assert!(me.checkin_allowed);
        assert_eq!(me.email.as_deref(), Some("jane.doe@example.com"));
        let reqs = s.received_requests().await.unwrap();
        let me_req = reqs.iter().find(|r| r.url.path() == "/api/v2/me").unwrap();
        assert_eq!(
            me_req.headers.get("authorization").unwrap(),
            "Zoho-oauthtoken 1000.test-access-token"
        );
    }

    #[tokio::test]
    async fn me_parses_out() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .respond_with(body(ME_OUT))
            .mount(&s)
            .await;
        let me = client(&s, true).me().await.unwrap();
        // the localized out-text must not read as "in"
        assert!(!me.checked_in);
        assert_eq!(me.checkin_text, "Zum Einchecken vorgesehen");
        assert_eq!(me.checkin_since, None);
    }

    #[test]
    fn checked_in_only_from_boolean() {
        assert!(
            parse_me(&json!({"checkin_status": true}))
                .unwrap()
                .checked_in
        );
        assert!(
            !parse_me(&json!({"checkin_status": false, "checkin_status_text": "Remote In"}))
                .unwrap()
                .checked_in
        );
        for v in [
            json!({"checkin_status": "1"}),
            json!({"checkin_status": "true"}),
            json!({"checkin_status": 1}),
            json!({"checkin_status_text": "Remote In"}),
            json!({"checkin_status_text": "Out"}),
            json!({}),
        ] {
            assert!(matches!(parse_me(&v), Err(ZohoError::Api(_))), "{v}");
        }
    }

    #[tokio::test]
    async fn token_refreshed_once_on_401() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .respond_with(ResponseTemplate::new(401))
            .up_to_n_times(1)
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .respond_with(body(ME_IN))
            .mount(&s)
            .await;
        assert!(client(&s, true).me().await.is_ok());
        assert_eq!(hits(&s, "/oauth/v2/token").await, 2);
    }

    #[tokio::test]
    async fn refresh_failure_is_auth_error() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/v2/token"))
            .respond_with(body(r#"{"error":"invalid_code"}"#))
            .mount(&s)
            .await;
        assert!(matches!(
            client(&s, true).me().await,
            Err(ZohoError::Auth(_))
        ));
    }

    #[tokio::test]
    async fn rate_limit_locks_endpoint() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&s)
            .await;
        let mut c = client(&s, true);
        let before = unix_now();
        let Err(ZohoError::RateLimited { until }) = c.me().await else {
            panic!("expected RateLimited")
        };
        assert!(
            (before + 300..=unix_now() + 300).contains(&until),
            "{until}"
        );
        assert_eq!(c.locked_until(Endpoint::Me, unix_now()), Some(until));
        assert!(matches!(c.me().await, Err(ZohoError::RateLimited { .. })));
        assert_eq!(hits(&s, "/api/v2/me").await, 1);
    }

    #[tokio::test]
    async fn checkin_lock_is_ten_minutes() {
        let s = server_with_token().await;
        Mock::given(method("PUT"))
            .and(path("/api/v2/me/checkin"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&s)
            .await;
        let before = unix_now();
        let Err(ZohoError::RateLimited { until }) = client(&s, true).checkin().await else {
            panic!("expected RateLimited")
        };
        assert!(
            (before + 600..=unix_now() + 600).contains(&until),
            "{until}"
        );
    }

    #[tokio::test]
    async fn set_presence_uses_saved_status() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/statuses"))
            .respond_with(body(STATUSES))
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .and(path("/api/v2/statuses/100000000000001/set"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v2/statuses"))
            .respond_with(body(STATUS_CREATED))
            .expect(0)
            .mount(&s)
            .await;
        client(&s, true)
            .set_presence("busy", "Bei der Arbeit")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn set_presence_creates_missing_status() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/statuses"))
            .respond_with(body(STATUSES))
            .mount(&s)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/v2/statuses"))
            .and(body_json(json!({"code":"dnd","message":"Nicht stören"})))
            .respond_with(body(STATUS_CREATED))
            .expect(1)
            .mount(&s)
            .await;
        Mock::given(method("PUT"))
            .and(path("/api/v2/statuses/100000000000002/set"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&s)
            .await;
        client(&s, true)
            .set_presence("dnd", "Nicht stören")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn set_presence_rejects_unknown_code() {
        let s = server_with_token().await;
        assert!(matches!(
            client(&s, true).set_presence("lunch", "Mittag").await,
            Err(ZohoError::Api(_))
        ));
        assert!(s.received_requests().await.unwrap().is_empty());
    }

    async fn today_from(entries: Value) -> Result<AttendanceDay, ZohoError> {
        let s = server_with_token().await;
        let v = json!({"entries": entries, "firstIn": "-", "lastOut": "-", "totalHrs": "99:99", "status": ""});
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getAttendanceEntries"))
            .respond_with(ResponseTemplate::new(200).set_body_json(v))
            .mount(&s)
            .await;
        client(&s, true).attendance_today().await
    }

    fn local_ts(d: u32, h: u32, m: u32) -> i64 {
        Local
            .with_ymd_and_hms(2026, 12, d, h, m, 0)
            .unwrap()
            .timestamp()
    }

    #[tokio::test]
    async fn attendance_today_parses_entries() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getAttendanceEntries"))
            .respond_with(body(ATTENDANCE))
            .mount(&s)
            .await;
        let day = client(&s, true).attendance_today().await.unwrap();
        assert_eq!(day.closed_secs, 12600);
        assert_eq!(day.open_since, None);
        assert_eq!(
            day.last_checkout,
            Some(
                Local
                    .with_ymd_and_hms(2026, 11, 30, 17, 4, 0)
                    .unwrap()
                    .timestamp()
            )
        );
        let reqs = s.received_requests().await.unwrap();
        let req = reqs
            .iter()
            .find(|r| r.url.path().ends_with("getAttendanceEntries"))
            .unwrap();
        // any `date` makes People fail with 7200; no `emailId` means your own data
        assert_eq!(req.url.query(), None);
    }

    #[tokio::test]
    async fn one_closed_pair_counts_its_length() {
        let day = today_from(
            json!([{"checkIn": "01-12-2026 - 07:48", "checkOut": "01-12-2026 - 07:49"}]),
        )
        .await
        .unwrap();
        // totalHrs ("99:99" here) is not used
        assert_eq!((day.closed_secs, day.open_since), (60, None));
    }

    #[tokio::test]
    async fn open_entry_is_the_running_session() {
        let day = today_from(json!([
            {"checkIn": "01-12-2026 - 07:48", "checkOut": "01-12-2026 - 07:49"},
            {"checkIn": "01-12-2026 - 08:00", "checkOut": ""},
            {"checkIn": "01-12-2026 - 10:00", "checkOut": "-"},
            {"checkIn": "01-12-2026 - 09:00"}
        ]))
        .await
        .unwrap();
        // "-", "" and a missing checkOut are open; only the latest open entry runs
        assert_eq!(
            (day.closed_secs, day.open_since),
            (60, Some(local_ts(1, 10, 0)))
        );
    }

    #[tokio::test]
    async fn attendance_today_without_punches() {
        let day = today_from(json!([])).await.unwrap();
        assert_eq!(
            day,
            AttendanceDay {
                closed_secs: 0,
                open_since: None,
                last_checkout: None
            }
        );
    }

    #[tokio::test]
    async fn malformed_entry_time_is_an_error() {
        let r =
            today_from(json!([{"checkIn": "01/12/2026 7:48am", "checkOut": "01-12-2026 - 07:49"}]))
                .await;
        assert!(matches!(r, Err(ZohoError::Api(_))), "{r:?}");
        let r = today_from(json!([{"checkIn": "01-12-2026 - 07:48", "checkOut": "later"}])).await;
        assert!(matches!(r, Err(ZohoError::Api(_))), "{r:?}");
    }

    #[tokio::test]
    async fn attendance_today_without_entries_is_an_error() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getAttendanceEntries"))
            .respond_with(body(r#"{"totalHrs":"00:00"}"#))
            .mount(&s)
            .await;
        assert!(matches!(
            client(&s, true).attendance_today().await,
            Err(ZohoError::Api(_))
        ));
    }

    #[test]
    fn parse_local_formats() {
        let at = Local
            .with_ymd_and_hms(2026, 11, 30, 17, 4, 0)
            .unwrap()
            .timestamp();
        assert_eq!(parse_local("2026-11-30 17:04:00"), Some(at));
        assert_eq!(parse_local("30-11-2026 17:04"), Some(at));
        assert_eq!(parse_local("30-11-2026 - 17:04"), Some(at));
        assert_eq!(parse_local("-"), None);
        assert_eq!(parse_local(""), None);
    }

    #[tokio::test]
    async fn report_days_have_totals_and_last_out() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getUserReport"))
            .and(query_param("sdate", "2026-11-23"))
            .and(query_param("edate", "2026-11-28"))
            .and(query_param("dateFormat", "yyyy-MM-dd"))
            .and(query_param("emailId", "jane.doe@example.com"))
            .respond_with(body(USER_REPORT))
            .mount(&s)
            .await;
        let d = |day| NaiveDate::from_ymd_opt(2026, 11, day).unwrap();
        let days = client(&s, true)
            .report(d(23), d(28), "jane.doe@example.com")
            .await
            .unwrap();
        // sorted by date; 07:30 + 01:21 + 06:09, "00:00" and "-" count as nothing
        assert_eq!(
            days.iter().map(|r| r.date).collect::<Vec<_>>(),
            (23..=28).map(d).collect::<Vec<_>>()
        );
        assert_eq!(days.iter().map(|r| r.total_secs).sum::<u64>(), 15 * 3600);
        let at = |day, h, m| {
            Local
                .with_ymd_and_hms(2026, 11, day, h, m, 0)
                .unwrap()
                .timestamp()
        };
        assert_eq!(days[0].last_out, None);
        assert_eq!(days[1].last_out, Some(at(24, 14, 58)));
        assert_eq!(days[3].last_out, Some(at(26, 15, 9)));
    }

    #[tokio::test]
    async fn report_with_bad_last_out_is_an_error() {
        let s = server_with_token().await;
        let bad = r#"{"2026-11-24":{"TotalHours":"01:21","LastOut":"yesterday-ish"}}"#;
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getUserReport"))
            .respond_with(body(bad))
            .mount(&s)
            .await;
        let d = NaiveDate::from_ymd_opt(2026, 11, 24).unwrap();
        assert!(matches!(
            client(&s, true).report(d, d, "jane.doe@example.com").await,
            Err(ZohoError::Api(_))
        ));
    }

    #[tokio::test]
    async fn report_rate_limit_locks_five_minutes() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getUserReport"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&s)
            .await;
        let d = NaiveDate::from_ymd_opt(2026, 11, 30).unwrap();
        let before = unix_now();
        let Err(ZohoError::RateLimited { until }) =
            client(&s, true).report(d, d, "jane.doe@example.com").await
        else {
            panic!("expected RateLimited")
        };
        assert!(
            (before + 300..=unix_now() + 300).contains(&until),
            "{until}"
        );
    }

    #[tokio::test]
    async fn attendance_body_error_is_rate_limit() {
        let s = server_with_token().await;
        let err = r#"{"response":{"message":"Error occurred","status":1,"errors":{"code":7209,"message":"threshold limit exceeded"}}}"#;
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getAttendanceEntries"))
            .respond_with(body(err))
            .mount(&s)
            .await;
        let before = unix_now();
        let r = client(&s, true).attendance_today().await;
        let Err(ZohoError::RateLimited { until }) = r else {
            panic!("expected RateLimited, got {r:?}")
        };
        assert!(
            (before + 600..=unix_now() + 600).contains(&until),
            "{until}"
        );
    }

    async fn people_error(
        s: &MockServer,
        status: u16,
        code: i64,
        message: &str,
    ) -> Result<AttendanceDay, ZohoError> {
        let err = json!({"response": {"errors": {"code": code, "message": message}, "message": "Error occurred", "status": 1,
            "uri": "/api/attendance/getAttendanceEntries"}});
        Mock::given(method("GET"))
            .and(path("/people/api/attendance/getAttendanceEntries"))
            .respond_with(ResponseTemplate::new(status).set_body_json(err))
            .mount(s)
            .await;
        client(s, true).attendance_today().await
    }

    #[tokio::test]
    async fn people_error_is_api_with_code() {
        let s = server_with_token().await;
        let r = people_error(&s, 500, 7200, "API invocation failed").await;
        assert_eq!(r, Err(ZohoError::Api("7200: API invocation failed".into())));
    }

    #[tokio::test]
    async fn limit_text_is_not_a_rate_limit() {
        // e.g. a cap on remote days must keep its own message and not lock the endpoint
        let s = server_with_token().await;
        let r = people_error(&s, 200, 7300, "Remote-in limit reached").await;
        assert_eq!(
            r,
            Err(ZohoError::Api("7300: Remote-in limit reached".into()))
        );
    }

    #[tokio::test]
    async fn limit_text_from_cliq_is_not_a_rate_limit() {
        let s = server_with_token().await;
        Mock::given(method("PUT"))
            .and(path("/api/v2/me/checkin"))
            .respond_with(ResponseTemplate::new(400).set_body_json(
                json!({"code": "remote_limit", "message": "remote day limit reached"}),
            ))
            .mount(&s)
            .await;
        let mut c = client(&s, true);
        assert!(matches!(c.checkin().await, Err(ZohoError::Api(_))));
        assert_eq!(c.locked_until(Endpoint::Checkin, unix_now()), None);
    }

    #[tokio::test]
    async fn writes_disabled_sends_nothing() {
        let s = server_with_token().await;
        let mut c = client(&s, false);
        assert!(
            matches!(c.checkin().await, Err(ZohoError::Api(m)) if m == "attendance writes are disabled")
        );
        assert!(matches!(c.checkout().await, Err(ZohoError::Api(_))));
        assert!(s.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn auth_failure_pauses_refresh() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/v2/token"))
            .respond_with(body(r#"{"error":"invalid_client"}"#))
            .mount(&s)
            .await;
        let mut c = client(&s, true);
        assert!(matches!(c.me().await, Err(ZohoError::Auth(_))));
        assert!(matches!(c.me().await, Err(ZohoError::Auth(_))));
        assert_eq!(hits(&s, "/oauth/v2/token").await, 1);
        c.reset_auth();
        assert!(matches!(c.me().await, Err(ZohoError::Auth(_))));
        assert_eq!(hits(&s, "/oauth/v2/token").await, 2);
    }

    #[tokio::test]
    async fn exchange_grant_returns_refresh_token() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/v2/token"))
            .and(body_string_contains("grant_type=authorization_code"))
            .and(body_string_contains("code=1000.grant"))
            .respond_with(body(
                r#"{"access_token":"a","refresh_token":"1000.refresh","expires_in":3600}"#,
            ))
            .mount(&s)
            .await;
        let u = s.uri();
        let bases = Bases {
            accounts: u.clone(),
            cliq: u.clone(),
            people: u,
        };
        assert_eq!(
            exchange_grant(&bases, "cid", "csecret", "1000.grant")
                .await
                .unwrap(),
            "1000.refresh"
        );
    }

    #[tokio::test]
    async fn persistent_401_does_not_burn_refreshes() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/statuses/current"))
            .respond_with(ResponseTemplate::new(401))
            .mount(&s)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .respond_with(body(ME_IN))
            .mount(&s)
            .await;
        let mut c = client(&s, true);
        for _ in 0..3 {
            assert!(matches!(c.presence().await, Err(ZohoError::Auth(_))));
        }
        // the first token plus one forced refresh, not one per call
        assert_eq!(hits(&s, "/oauth/v2/token").await, 2);
        // a 401 on one endpoint does not take the others down
        assert!(c.me().await.is_ok());
        assert_eq!(hits(&s, "/oauth/v2/token").await, 2);
    }

    #[tokio::test]
    async fn token_cache_reused_across_clients() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .respond_with(body(ME_IN))
            .mount(&s)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("workmode/token.json");
        client(&s, true)
            .with_token_cache(cache.clone())
            .me()
            .await
            .unwrap();
        // a daemon restart or a `raw` call: a new client reuses the token
        client(&s, true)
            .with_token_cache(cache.clone())
            .me()
            .await
            .unwrap();
        assert_eq!(hits(&s, "/oauth/v2/token").await, 1);
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&cache), 0o600);
        assert_eq!(mode(cache.parent().unwrap()), 0o700);
        assert!(
            !std::fs::read_to_string(&cache).unwrap().contains("rtoken"),
            "refresh token in the cache"
        );
    }

    #[tokio::test]
    async fn token_cache_ignored_for_other_credentials() {
        let s = server_with_token().await;
        Mock::given(method("GET"))
            .and(path("/api/v2/me"))
            .respond_with(body(ME_IN))
            .mount(&s)
            .await;
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("token.json");
        client(&s, true)
            .with_token_cache(cache.clone())
            .me()
            .await
            .unwrap();
        let u = s.uri();
        let other = Credentials {
            refresh_token: "another".into(),
            ..creds()
        };
        let mut c = ZohoClient::new(
            Bases {
                accounts: u.clone(),
                cliq: u.clone(),
                people: u,
            },
            other,
            true,
        )
        .with_token_cache(cache);
        c.me().await.unwrap();
        assert_eq!(hits(&s, "/oauth/v2/token").await, 2);
    }

    #[tokio::test]
    async fn too_many_token_requests_is_a_rate_limit() {
        let s = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth/v2/token"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                "Access Denied You have made too many requests continuously. Please try again after some time.",
            ))
            .mount(&s)
            .await;
        let mut c = client(&s, true);
        let before = unix_now();
        let r = c.me().await;
        let Err(ZohoError::TokenRateLimited { until }) = r else {
            panic!("expected TokenRateLimited, got {r:?}")
        };
        assert!(
            (before + 600..=unix_now() + 600).contains(&until),
            "{until}"
        );
        assert_eq!(c.locked_until(Endpoint::Token, unix_now()), Some(until));
        assert!(matches!(
            c.me().await,
            Err(ZohoError::TokenRateLimited { .. })
        ));
        assert_eq!(hits(&s, "/oauth/v2/token").await, 1);
    }
}
