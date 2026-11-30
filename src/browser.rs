use crate::config::Config;
use anyhow::{Context, bail, ensure};
use std::io;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::process::Command;

pub const APP_ID: &str = "workmode-browser";

const USER_JS: &str = r#"user_pref("browser.startup.page", 3);
user_pref("browser.sessionstore.resume_from_crash", true);
user_pref("places.history.enabled", true);
user_pref("network.cookie.lifetimePolicy", 0);
user_pref("privacy.sanitize.sanitizeOnShutdown", false);
user_pref("privacy.clearOnShutdown.cookies", false);
user_pref("privacy.clearOnShutdown.history", false);
user_pref("privacy.clearOnShutdown.sessions", false);
user_pref("privacy.clearOnShutdown.offlineApps", false);
user_pref("privacy.clearOnShutdown_v2.cookiesAndStorage", false);
user_pref("privacy.clearOnShutdown_v2.historyFormDataAndDownloads", false);
user_pref("privacy.clearOnShutdown_v2.browsingHistoryAndDownloads", false);
user_pref("browser.sessionstore.privacy_level", 0);
"#;

/// The profile lock appears only once the browser has started up.
static LAUNCHED: Mutex<Option<Instant>> = Mutex::new(None);

/// The pid in the profile's `lock` symlink (target like `127.0.0.1:+12345`), if that process is alive.
/// The symlink outlives even a clean exit, so the `/proc` check is what decides.
// shortcut: a reused pid after the browser died reads as running (open would only try to focus); check
// /proc/<pid>/cmdline for the profile path if that ever happens
pub fn running_pid(profile: &Path) -> Option<u32> {
    let target = std::fs::read_link(profile.join("lock")).ok()?;
    let pid: u32 = target.to_str()?.rsplit_once('+')?.1.parse().ok()?;
    Path::new(&format!("/proc/{pid}")).exists().then_some(pid)
}

/// Creates the profile and (re)writes `user.js`; `true` when the browser never ran in it (no `prefs.js` yet).
pub fn prepare_profile(profile: &Path) -> io::Result<bool> {
    std::fs::create_dir_all(profile)?;
    std::fs::write(profile.join("user.js"), USER_JS)?;
    Ok(!profile.join("prefs.js").exists())
}

/// Its own transient unit, so the browser survives a daemon restart.
pub fn launch_argv(cfg: &Config, first_run: bool) -> Vec<String> {
    let mut argv: Vec<String> = ["systemd-run", "--user", "--collect", "--quiet", "--"]
        .map(String::from)
        .to_vec();
    argv.push(cfg.browser.clone());
    argv.extend([
        "--profile".into(),
        cfg.profile_dir.to_string_lossy().into_owned(),
        "--name".into(),
        APP_ID.into(),
        "--new-instance".into(),
    ]);
    if first_run {
        argv.extend(cfg.start_pages.iter().cloned());
    }
    argv
}

pub async fn open(cfg: &Config) -> anyhow::Result<()> {
    if running_pid(&cfg.profile_dir).is_some() {
        return focus().await;
    }
    if LAUNCHED
        .lock()
        .unwrap()
        .is_some_and(|t| t.elapsed() < Duration::from_secs(10))
    {
        // still starting: its window may not exist yet
        let _ = focus().await;
        return Ok(());
    }
    let first_run = prepare_profile(&cfg.profile_dir)
        .with_context(|| format!("preparing {}", cfg.profile_dir.display()))?;
    let argv = launch_argv(cfg, first_run);
    let status = Command::new(&argv[0])
        .args(&argv[1..])
        .status()
        .await
        .context("running systemd-run")?;
    ensure!(status.success(), "systemd-run failed ({status})");
    *LAUNCHED.lock().unwrap() = Some(Instant::now());
    Ok(())
}

async fn dispatch(lua: &str) -> anyhow::Result<()> {
    let out = Command::new("hyprctl")
        .args(["dispatch", lua])
        .output()
        .await
        .context("running hyprctl")?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    // hyprctl exits 0 with a warning when no window matches
    ensure!(
        out.status.success() && !text.contains("not found") && !text.contains("error"),
        "hyprctl: {}",
        text.trim()
    );
    Ok(())
}

pub async fn focus() -> anyhow::Result<()> {
    dispatch(&format!(
        r#"hl.dsp.focus({{ window = "class:^{APP_ID}$" }})"#
    ))
    .await
}

/// Closes the windows, falling back to SIGTERM after 8 s; waits up to 10 s in all for the profile lock to go.
/// A window close is a normal quit that writes the session; LibreWolf treats SIGTERM like a crash and restores
/// only from its 15 s recovery file.
pub async fn close(profile: &Path) -> anyhow::Result<()> {
    let Some(pid) = running_pid(profile) else {
        return Ok(());
    };
    let close_window = format!(r#"hl.dsp.window.close({{ window = "class:^{APP_ID}$" }})"#);
    for tick in 0..100 {
        if running_pid(profile).is_none() {
            return Ok(());
        }
        match tick {
            // one window per dispatch
            0 | 20 | 40 | 60 => _ = dispatch(&close_window).await,
            // SAFETY: plain kill(2) on a pid read from the profile lock
            80 if unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) } != 0 => {
                bail!("SIGTERM to {pid}: {}", io::Error::last_os_error())
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("work browser (pid {pid}) did not exit within 10 s")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_config;
    use std::os::unix::fs::symlink;

    #[test]
    fn running_pid_live() {
        let d = tempfile::tempdir().unwrap();
        let me = std::process::id();
        symlink(format!("127.0.0.1:+{me}"), d.path().join("lock")).unwrap();
        assert_eq!(running_pid(d.path()), Some(me));
    }

    #[test]
    fn running_pid_dead() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(running_pid(d.path()), None);
        symlink("127.0.0.1:+999999999", d.path().join("lock")).unwrap();
        assert_eq!(running_pid(d.path()), None);
    }

    #[test]
    fn prepare_profile_first_run_then_not() {
        let d = tempfile::tempdir().unwrap();
        let profile = d.path().join("workmode");
        assert!(prepare_profile(&profile).unwrap());
        assert!(
            std::fs::read_to_string(profile.join("user.js"))
                .unwrap()
                .contains(r#"browser.startup.page", 3"#)
        );
        std::fs::write(profile.join("prefs.js"), "").unwrap();
        assert!(!prepare_profile(&profile).unwrap());
    }

    fn assert_launch_prefix(argv: &[String]) {
        assert_eq!(
            argv[..5],
            ["systemd-run", "--user", "--collect", "--quiet", "--"]
        );
        assert!(
            argv.windows(2).any(|w| w == ["--name", "workmode-browser"]),
            "{argv:?}"
        );
        assert!(
            argv.windows(2).any(|w| w == ["--profile", "/p"]),
            "{argv:?}"
        );
        assert_eq!(argv[5], "librewolf");
    }

    #[test]
    fn launch_argv_first_run_has_start_pages() {
        let argv = launch_argv(&test_config(), true);
        assert_launch_prefix(&argv);
        assert_eq!(argv.last().unwrap(), "https://cliq.zoho.eu");
    }

    #[test]
    fn launch_argv_later_has_none() {
        let argv = launch_argv(&test_config(), false);
        assert_launch_prefix(&argv);
        assert!(!argv.iter().any(|a| a.starts_with("https://")), "{argv:?}");
    }
}
