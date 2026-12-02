pub use crate::hours::Hours;
use crate::mail::MailItem;
pub use crate::zoho::Presence;
use crate::zoho::{ZohoError, presence_label};
use chrono::{Local, TimeZone};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Serialize, Clone, PartialEq, Debug)]
pub struct State {
    pub daemon_running: bool,
    pub checked_in: bool,
    pub checkin_since: Option<i64>,
    pub checkin_text: String,
    pub checkin_allowed: bool,
    pub attendance_writes: bool,
    pub last_checkout: Option<i64>,
    pub presence: Option<Presence>,
    pub hours: Hours,
    pub browser_running: bool,
    pub last_sync: Option<i64>,
    pub rate_limited_until: Option<i64>,
    pub error: Option<ErrorInfo>,
    /// `None` without a `[mail]` table
    pub mail: Option<MailState>,
    /// `None` without a `[tailnet]` table
    pub tailnet: Option<TailnetState>,
}

#[derive(Serialize, Clone, PartialEq, Debug)]
pub struct TailnetState {
    /// the switch: whether work mode (or the user) wants the work tailnet; set at once, not after it came up
    pub active: bool,
    /// the work tailscaled's BackendState ("Running", "NeedsLogin", "NeedsMachineAuth", "Starting", "Stopped");
    /// null while its unit is not running
    pub backend: Option<String>,
    /// set by `tailnet on|off`, cleared by the next check-in/check-out
    pub manual: bool,
    pub error: Option<ErrorInfo>,
}

#[derive(Serialize, Clone, PartialEq, Debug)]
pub struct MailState {
    /// `count || notify`; mailflow is polled only while enabled
    pub enabled: bool,
    pub count: bool,
    pub notify: bool,
    pub url: String,
    pub unread: Option<u32>,
    pub last_check: Option<i64>,
    pub error: Option<ErrorInfo>,
}

#[derive(Serialize, Clone, PartialEq, Debug)]
pub struct ErrorInfo {
    pub kind: String,
    pub message: String,
}

/// Changes the daemon caused itself: value + deadline (epoch s). Own start/stop may also change the presence
/// (Cliq's check-in preference), hence `presence_quiet_until`.
#[derive(Default, Clone, Debug)]
pub struct Expected {
    pub checked_in: Option<(bool, i64)>,
    pub presence: Option<(String, i64)>,
    pub presence_quiet_until: i64,
}

#[derive(Clone, PartialEq, Debug)]
pub struct Notice {
    pub title: String,
    pub body: String,
    /// opened in the work browser when the notification is clicked
    pub open_url: Option<String>,
}

fn notice(title: &str, body: impl Into<String>) -> Notice {
    Notice {
        title: title.into(),
        body: body.into(),
        open_url: None,
    }
}

pub fn notices(
    prev: Option<&State>,
    next: &State,
    expected: &Expected,
    now: i64,
    fmt_time: impl Fn(i64) -> String,
) -> Vec<Notice> {
    let Some(prev) = prev else { return vec![] };
    let mut out = vec![];
    let own_checkin = expected
        .checked_in
        .is_some_and(|(v, deadline)| v == next.checked_in && now <= deadline);
    if prev.checked_in != next.checked_in && !own_checkin {
        out.push(match (next.checked_in, next.checkin_since) {
            (true, Some(t)) => notice(
                "Checked in elsewhere",
                format!("{} since {}", next.checkin_text, fmt_time(t)),
            ),
            (true, None) => notice("Checked in elsewhere", next.checkin_text.clone()),
            (false, _) => notice("Checked out elsewhere", "Work mode is off"),
        });
    }
    if let (Some(a), Some(b)) = (&prev.presence, &next.presence)
        && a.code != b.code
    {
        let own = expected
            .presence
            .as_ref()
            .is_some_and(|(code, deadline)| *code == b.code && now <= *deadline);
        if !own && now >= expected.presence_quiet_until {
            let text = if b.message.is_empty() {
                presence_label(&b.code)
            } else {
                b.message.as_str()
            };
            out.push(notice("Status changed elsewhere", text));
        }
    }
    out
}

fn hm(t: i64) -> String {
    Local
        .timestamp_opt(t, 0)
        .single()
        .map_or("later".into(), |t| t.format("%H:%M").to_string())
}

/// Zoho's `code` is unreliable for saved statuses (the green "Verfügbar" comes as "busy"): the configured text
/// decides, Zoho's code counts only for a text that isn't configured.
pub fn with_configured_code(p: Presence, messages: &BTreeMap<String, String>) -> Presence {
    match messages.iter().find(|(_, m)| m.trim() == p.message.trim()) {
        Some((code, _)) => Presence {
            code: code.clone(),
            ..p
        },
        None => p,
    }
}

/// One new mail: sender and subject; several: one summary. `rise` (how much the unread total grew) counts what the
/// list, capped at 20, cannot show. Clicking opens mailflow.
pub fn mail_notices(new: &[MailItem], rise: u32, url: &str) -> Vec<Notice> {
    let n = new.len().max(rise as usize);
    let open_url = Some(url.to_string());
    match new {
        [] => vec![],
        [one] if n == 1 => vec![Notice {
            title: if one.sender.is_empty() {
                "New mail".into()
            } else {
                one.sender.clone()
            },
            body: if one.subject.is_empty() {
                "(no subject)".into()
            } else {
                one.subject.clone()
            },
            open_url,
        }],
        _ => {
            let mut senders: Vec<&str> = vec![];
            for m in new {
                if !senders.contains(&m.sender.as_str()) {
                    senders.push(&m.sender);
                }
            }
            let mut body = senders[..senders.len().min(3)].join(", ");
            if senders.len() > 3 {
                body.push_str(", …");
            }
            vec![Notice {
                title: format!("{n} new mails"),
                body,
                open_url,
            }]
        }
    }
}

pub fn mail_error_info(e: &ZohoError) -> ErrorInfo {
    match e {
        ZohoError::RateLimited { until } => ErrorInfo {
            kind: "rate_limited".into(),
            message: format!("mailflow blocks requests until {}", hm(*until)),
        },
        _ => error_info(e),
    }
}

pub fn mail_error_notice(e: &ErrorInfo) -> Notice {
    let title = match e.kind.as_str() {
        "auth" => "Work mode: mailflow login failed",
        "rate_limited" => "Work mode: mailflow rate limited",
        "network" => "Work mode: mailflow unreachable",
        _ => "Work mode: mailflow error",
    };
    notice(title, e.message.clone())
}

pub fn error_info(e: &ZohoError) -> ErrorInfo {
    let (kind, message) = match e {
        ZohoError::Auth(m) => ("auth", m.clone()),
        ZohoError::RateLimited { until } => (
            "rate_limited",
            format!("Zoho blocks requests until {}", hm(*until)),
        ),
        ZohoError::TokenRateLimited { until } => (
            "rate_limited",
            format!("Zoho blocks token refreshes until {}", hm(*until)),
        ),
        ZohoError::Network(m) => ("network", m.clone()),
        ZohoError::Api(m) => ("api", m.clone()),
    };
    ErrorInfo {
        kind: kind.into(),
        message,
    }
}

pub fn error_notice(e: &ErrorInfo) -> Notice {
    let title = match e.kind.as_str() {
        "auth" => "Work mode: Zoho login failed",
        "rate_limited" => "Work mode: rate limited",
        "checkin_not_allowed" => "Work mode: check-in not allowed",
        "network" => "Work mode: Zoho unreachable",
        _ => "Work mode: Zoho error",
    };
    notice(title, e.message.clone())
}

/// One notice per error kind while any source still has it unresolved; an error is resolved only by a success
/// of the same source. `network` counts from the 2nd failure in a row (Wi-Fi comes up late after resume).
#[derive(Default)]
pub struct ErrorLatch {
    notified: HashSet<(String, String)>,
    network_failures: HashMap<String, u32>,
}

impl ErrorLatch {
    pub fn on_error(&mut self, source: &str, e: &ErrorInfo) -> Option<Notice> {
        if e.kind == "network" {
            let n = self.network_failures.entry(source.to_string()).or_default();
            *n += 1;
            if *n < 2 {
                return None;
            }
        } else {
            self.network_failures.remove(source);
        }
        let kind_known = self.notified.iter().any(|(_, k)| *k == e.kind);
        let new = self.notified.insert((source.to_string(), e.kind.clone()));
        (new && !kind_known).then(|| error_notice(e))
    }

    pub fn on_success(&mut self, source: &str) {
        self.notified.retain(|(s, _)| s != source);
        self.network_failures.remove(source);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Local, TimeZone};
    use serde_json::json;

    const NOW: i64 = 1764507240;

    fn hm(t: i64) -> String {
        Local
            .timestamp_opt(t, 0)
            .unwrap()
            .format("%H:%M")
            .to_string()
    }
    fn at_0812() -> i64 {
        Local
            .with_ymd_and_hms(2026, 11, 30, 8, 12, 0)
            .unwrap()
            .timestamp()
    }
    fn sample() -> State {
        State {
            daemon_running: true,
            checked_in: true,
            checkin_since: Some(1764486720),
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
            last_sync: Some(1764507240),
            rate_limited_until: None,
            error: None,
            mail: None,
            tailnet: None,
        }
    }
    fn out() -> State {
        State {
            checked_in: false,
            checkin_since: None,
            checkin_text: "Out".into(),
            ..sample()
        }
    }
    fn in_since_0812() -> State {
        State {
            checkin_since: Some(at_0812()),
            ..sample()
        }
    }
    fn none() -> Expected {
        Expected::default()
    }
    fn titles(v: &[Notice]) -> Vec<(&str, &str)> {
        v.iter()
            .map(|n| (n.title.as_str(), n.body.as_str()))
            .collect()
    }
    fn err(kind: &str) -> ErrorInfo {
        ErrorInfo {
            kind: kind.into(),
            message: "boom".into(),
        }
    }

    #[test]
    fn first_poll_never_notifies() {
        assert!(notices(None, &sample(), &none(), NOW, hm).is_empty());
    }

    #[test]
    fn checkin_elsewhere_notifies() {
        let n = notices(Some(&out()), &in_since_0812(), &none(), NOW, hm);
        assert_eq!(
            titles(&n),
            vec![("Checked in elsewhere", "Remote In since 08:12")]
        );
    }

    #[test]
    fn own_checkin_is_silent() {
        let exp = Expected {
            checked_in: Some((true, NOW + 120)),
            ..none()
        };
        assert!(notices(Some(&out()), &in_since_0812(), &exp, NOW, hm).is_empty());
    }

    #[test]
    fn expired_expectation_notifies() {
        let exp = Expected {
            checked_in: Some((true, NOW - 1)),
            ..none()
        };
        assert_eq!(
            notices(Some(&out()), &in_since_0812(), &exp, NOW, hm).len(),
            1
        );
    }

    #[test]
    fn checkout_elsewhere_notifies() {
        let n = notices(Some(&sample()), &out(), &none(), NOW, hm);
        assert_eq!(
            titles(&n),
            vec![("Checked out elsewhere", "Work mode is off")]
        );
    }

    #[test]
    fn presence_elsewhere_notifies() {
        let next = |message: &str| State {
            presence: Some(Presence {
                code: "dnd".into(),
                message: message.into(),
            }),
            ..sample()
        };
        // Zoho's own text, as the user sees it in Cliq
        let n = notices(Some(&sample()), &next("Nicht stören"), &none(), NOW, hm);
        assert_eq!(
            titles(&n),
            vec![("Status changed elsewhere", "Nicht stören")]
        );
        let n = notices(Some(&sample()), &next(""), &none(), NOW, hm);
        assert_eq!(
            titles(&n),
            vec![("Status changed elsewhere", "Do not disturb")]
        );
    }

    #[test]
    fn hours_tick_is_silent() {
        let mut next = sample();
        next.hours.today_secs += 60;
        assert!(notices(Some(&sample()), &next, &none(), NOW, hm).is_empty());
    }

    #[test]
    fn error_notifies_once_until_same_source_succeeds() {
        let mut l = ErrorLatch::default();
        let rl = err("rate_limited");
        assert!(l.on_error("me", &rl).is_some());
        l.on_success("presence");
        assert!(l.on_error("me", &rl).is_none());
        l.on_success("me");
        assert!(l.on_error("me", &rl).is_some());
    }

    #[test]
    fn network_needs_two_failures() {
        let mut l = ErrorLatch::default();
        let net = err("network");
        assert!(l.on_error("me", &net).is_none());
        let n = l.on_error("me", &net).unwrap();
        assert_eq!(
            (n.title.as_str(), n.body.as_str()),
            ("Work mode: Zoho unreachable", "boom")
        );
        assert!(l.on_error("me", &net).is_none());
        // a second source failing the same way does not notify again
        assert!(l.on_error("presence", &net).is_none());
        assert!(l.on_error("presence", &net).is_none());
    }

    #[test]
    fn presence_change_after_own_start_is_silent() {
        let next = State {
            presence: Some(Presence {
                code: "busy".into(),
                message: "Busy".into(),
            }),
            ..sample()
        };
        let exp = Expected {
            presence_quiet_until: NOW + 120,
            ..none()
        };
        assert!(notices(Some(&sample()), &next, &exp, NOW, hm).is_empty());
    }

    #[test]
    fn state_serializes_contract_shape() {
        let want = json!({"daemon_running":true,"checked_in":true,"checkin_since":1764486720,"checkin_text":"Remote In",
           "checkin_allowed":true,"attendance_writes":true,"last_checkout":null,"presence":{"code":"available","message":"Available"},
           "hours":{"today_secs":20520,"week_secs":83520,"daily_target_secs":28800,"weekly_target_secs":144000,"workday":true},
           "browser_running":true,"last_sync":1764507240,"rate_limited_until":null,"error":null,"mail":null,"tailnet":null});
        assert_eq!(serde_json::to_value(sample()).unwrap(), want);
    }

    #[test]
    fn token_rate_limit_message() {
        let until = Local
            .with_ymd_and_hms(2026, 12, 1, 9, 40, 0)
            .unwrap()
            .timestamp();
        let e = error_info(&ZohoError::TokenRateLimited { until });
        assert_eq!(
            (e.kind.as_str(), e.message.as_str()),
            ("rate_limited", "Zoho blocks token refreshes until 09:40")
        );
    }

    fn zoho(code: &str, message: &str) -> Presence {
        Presence {
            code: code.into(),
            message: message.into(),
        }
    }

    #[test]
    fn presence_code_comes_from_the_configured_text() {
        // what statuses/current really returns for the green "Verfügbar"
        let p = with_configured_code(
            zoho("busy", "Verfügbar"),
            &crate::config::default_presence_messages(),
        );
        assert_eq!(p, zoho("available", "Verfügbar"));
        let p = with_configured_code(
            zoho("busy", "  Verfügbar "),
            &crate::config::default_presence_messages(),
        );
        assert_eq!(p.code, "available");
    }

    #[test]
    fn unknown_presence_text_keeps_zohos_code() {
        let p = with_configured_code(
            zoho("away", "Mittagspause"),
            &crate::config::default_presence_messages(),
        );
        assert_eq!(p, zoho("away", "Mittagspause"));
        // exact match only
        assert_eq!(
            with_configured_code(
                zoho("busy", "verfügbar"),
                &crate::config::default_presence_messages()
            )
            .code,
            "busy"
        );
    }

    #[test]
    fn presence_code_from_a_partly_custom_map() {
        let mut messages = crate::config::default_presence_messages();
        messages.insert("busy".into(), "Beschäftigt".into());
        assert_eq!(
            with_configured_code(zoho("dnd", "Beschäftigt"), &messages).code,
            "busy"
        );
        assert_eq!(
            with_configured_code(zoho("away", "Verfügbar"), &messages).code,
            "available"
        );
        // the replaced default text no longer maps
        assert_eq!(
            with_configured_code(zoho("away", "Bei der Arbeit"), &messages).code,
            "away"
        );
    }

    fn item(id: &str, sender: &str, subject: &str) -> crate::mail::MailItem {
        crate::mail::MailItem {
            id: id.into(),
            sender: sender.into(),
            subject: subject.into(),
            date: None,
        }
    }
    const URL: &str = "https://mail.example.com";

    #[test]
    fn mail_notices_single_and_summary() {
        assert!(mail_notices(&[], 0, URL).is_empty());
        let one = mail_notices(&[item("1", "Jane Doe", "Re: Release planning")], 1, URL);
        assert_eq!(
            one,
            vec![Notice {
                title: "Jane Doe".into(),
                body: "Re: Release planning".into(),
                open_url: Some(URL.into())
            }]
        );
        assert_eq!(
            mail_notices(&[item("1", "Jane Doe", "")], 1, URL)[0].body,
            "(no subject)"
        );
        let five: Vec<_> = ["A", "B", "C", "D", "E"]
            .iter()
            .enumerate()
            .map(|(i, s)| item(&i.to_string(), s, "x"))
            .collect();
        let n = mail_notices(&five, 5, URL);
        assert_eq!(
            (n.len(), n[0].title.as_str(), n[0].body.as_str()),
            (1, "5 new mails", "A, B, C, …")
        );
        // senders are counted once; three or fewer need no ellipsis
        let three = [
            item("1", "A", "x"),
            item("2", "A", "y"),
            item("3", "B", "z"),
        ];
        assert_eq!(mail_notices(&three, 3, URL)[0].body, "A, B");
        // the list is capped at 20: the rise of the total says how many really came
        assert_eq!(mail_notices(&five, 50, URL)[0].title, "50 new mails");
    }

    #[test]
    fn mail_error_wording() {
        let e = |kind: &str| ErrorInfo {
            kind: kind.into(),
            message: "m".into(),
        };
        assert_eq!(
            mail_error_notice(&e("auth")).title,
            "Work mode: mailflow login failed"
        );
        assert_eq!(
            mail_error_notice(&e("network")).title,
            "Work mode: mailflow unreachable"
        );
        assert_eq!(
            mail_error_notice(&e("rate_limited")).title,
            "Work mode: mailflow rate limited"
        );
        assert_eq!(
            mail_error_notice(&e("api")).title,
            "Work mode: mailflow error"
        );
        let until = Local
            .with_ymd_and_hms(2026, 12, 1, 9, 40, 0)
            .unwrap()
            .timestamp();
        assert_eq!(
            mail_error_info(&ZohoError::RateLimited { until }).message,
            "mailflow blocks requests until 09:40"
        );
    }
}
