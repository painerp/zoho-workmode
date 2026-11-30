use crate::config::Config;
use chrono::{DateTime, Datelike, Local, NaiveDate, NaiveTime};
use serde::Serialize;

#[derive(Serialize, Clone, PartialEq, Debug)]
pub struct Hours {
    pub today_secs: u64,
    pub week_secs: u64,
    pub daily_target_secs: u64,
    pub weekly_target_secs: u64,
    pub workday: bool,
}

pub fn week_start(d: NaiveDate) -> NaiveDate {
    d - chrono::Days::new(d.weekday().num_days_from_monday() as u64)
}

/// Seconds of the running session that fall on `now`'s local date.
pub fn running_today_secs(checkin_since: Option<i64>, now: DateTime<Local>) -> u64 {
    let Some(since) = checkin_since else { return 0 };
    let midnight = now
        .date_naive()
        .and_time(NaiveTime::MIN)
        .and_local_timezone(Local)
        .earliest();
    let from = midnight.map_or(since, |m| since.max(m.timestamp()));
    (now.timestamp() - from).max(0) as u64
}

pub fn hours(
    completed_today: u64,
    completed_past_week: u64,
    checkin_since: Option<i64>,
    now: DateTime<Local>,
    cfg: &Config,
) -> Hours {
    let today_secs = completed_today + running_today_secs(checkin_since, now);
    let workday = cfg.workdays.contains(&now.weekday());
    Hours {
        today_secs,
        week_secs: completed_past_week + today_secs,
        daily_target_secs: if workday {
            (cfg.daily_hours * 3600.0).round() as u64
        } else {
            0
        },
        weekly_target_secs: (cfg.weekly_hours * 3600.0).round() as u64,
        workday,
    }
}

/// `"H:MM"`, `"HH:MM"` or `"HH:MM:SS"` → seconds.
pub fn parse_hm(s: &str) -> Option<u64> {
    let parts: Vec<u64> = s
        .trim()
        .split(':')
        .map(|p| p.parse().ok())
        .collect::<Option<_>>()?;
    match parts[..] {
        [h, m] if m < 60 => Some(h * 3600 + m * 60),
        [h, m, sec] if m < 60 && sec < 60 => Some(h * 3600 + m * 60 + sec),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Weekday::*};
    use std::path::PathBuf;

    fn ymd(y: i32, m: u32, d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, d).unwrap()
    }
    fn local(y: i32, m: u32, d: u32, h: u32, mi: u32) -> DateTime<Local> {
        Local.with_ymd_and_hms(y, m, d, h, mi, 0).unwrap()
    }
    fn ts(y: i32, m: u32, d: u32, h: u32, mi: u32) -> i64 {
        local(y, m, d, h, mi).timestamp()
    }
    fn cfg() -> Config {
        Config {
            region: "eu".into(),
            daily_hours: 8.0,
            weekly_hours: 40.0,
            workdays: vec![Mon, Tue, Wed, Thu, Fri],
            start_pages: vec![],
            poll_interval: 60,
            profile_dir: PathBuf::from("/p"),
            browser: "librewolf".into(),
            credentials_file: PathBuf::from("/c"),
            attendance_writes: false,
        }
    }

    #[test]
    fn week_starts_monday() {
        assert_eq!(week_start(ymd(2026, 12, 3)), ymd(2026, 11, 30));
        assert_eq!(week_start(ymd(2026, 11, 30)), ymd(2026, 11, 30));
    }

    #[test]
    fn running_session_counts_from_checkin() {
        assert_eq!(
            running_today_secs(Some(ts(2026, 11, 30, 8, 12)), local(2026, 11, 30, 13, 54)),
            5 * 3600 + 42 * 60
        );
    }

    #[test]
    fn running_session_across_midnight_counts_from_midnight() {
        assert_eq!(
            running_today_secs(Some(ts(2026, 11, 29, 23, 0)), local(2026, 11, 30, 1, 30)),
            90 * 60
        );
    }

    #[test]
    fn not_checked_in_runs_zero() {
        assert_eq!(running_today_secs(None, local(2026, 11, 30, 9, 0)), 0);
    }

    #[test]
    fn hours_targets_and_week_sum() {
        let h = hours(
            3600,
            0,
            Some(ts(2026, 11, 30, 9, 0)),
            local(2026, 11, 30, 10, 0),
            &cfg(),
        );
        assert_eq!(
            h,
            Hours {
                today_secs: 7200,
                week_secs: 7200,
                daily_target_secs: 28800,
                weekly_target_secs: 144000,
                workday: true
            }
        );
    }

    #[test]
    fn weekend_has_no_daily_target() {
        let h = hours(0, 0, None, local(2026, 12, 5, 10, 0), &cfg());
        assert_eq!(h.daily_target_secs, 0);
        assert!(!h.workday);
    }

    #[test]
    fn parse_hm_formats() {
        assert_eq!(parse_hm("5:42"), Some(20520));
        assert_eq!(parse_hm("05:42:30"), Some(20550));
        assert_eq!(parse_hm("x"), None);
    }
}
