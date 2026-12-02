use crate::config::Config;
use crate::tailnet;
use anyhow::{Context, bail, ensure};
use std::io;
use std::os::unix::ffi::OsStrExt;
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

/// The pid in the profile's `lock` symlink (target like `127.0.0.1:+12345`), if that process is alive and its
/// command line names the profile. The symlink outlives even a clean exit, and the pid may since belong to
/// another process, which `close` must never SIGTERM.
pub fn running_pid(profile: &Path) -> Option<u32> {
    let target = std::fs::read_link(profile.join("lock")).ok()?;
    let pid: u32 = target.to_str()?.rsplit_once('+')?.1.parse().ok()?;
    let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let profile = profile.as_os_str().as_bytes();
    cmdline
        .split(|&b| b == 0)
        .any(|arg| arg == profile)
        .then_some(pid)
}

/// Creates the profile and (re)writes `user.js`; `true` when the browser never ran in it (no `prefs.js` yet).
/// With the work tailnet (`work_names` = its short names) the profile gets the gate's PAC, HTTPS-Only off (tailnet
/// traffic is WireGuard-encrypted, its certificates only cover full names) and a fixup whitelist so a typed work
/// name navigates; without it the proxy is reset.
pub fn prepare_profile(profile: &Path, work_names: Option<&[String]>) -> io::Result<bool> {
    std::fs::create_dir_all(profile)?;
    let pref =
        |key: &str, value: String| format!("user_pref({}, {value});\n", serde_json::json!(key));
    let mut prefs = USER_JS.to_string();
    match work_names {
        Some(names) => {
            // written before every launch: Firefox does not reload a PAC that changes
            let pac = profile.join("work.pac");
            tailnet::write_atomic(&pac, tailnet::PAC.as_bytes())?;
            prefs += &pref("network.proxy.type", "2".into());
            prefs += &pref(
                "network.proxy.autoconfig_url",
                serde_json::json!(format!("file://{}", pac.display())).to_string(),
            );
            prefs += &pref("dom.security.https_only_mode", "false".into());
            // Firefox prefetches DNS through the system resolver until the first proxied request: no work names there
            prefs += &pref("network.dns.disablePrefetch", "true".into());
            prefs += &pref("network.dns.disablePrefetchFromHTTPS", "true".into());
            prefs += &pref("network.prefetch-next", "false".into());
            let safe = |n: &&String| {
                !n.is_empty()
                    && n.chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            };
            for n in names.iter().filter(safe) {
                prefs += &pref(&format!("browser.fixup.domainwhitelist.{n}"), "true".into());
            }
        }
        None => {
            prefs += &pref("network.proxy.type", "0".into());
            // back to LibreWolf's default once the work tailnet is gone
            prefs += &pref("dom.security.https_only_mode", "true".into());
        }
    }
    tailnet::write_atomic(&profile.join("user.js"), prefs.as_bytes())?;
    Ok(!profile.join("prefs.js").exists())
}

/// The work short names for the whitelist when the work tailnet is configured (from the work-names file).
fn work_names(cfg: &Config) -> Option<Vec<String>> {
    cfg.tailnet
        .as_ref()
        .map(|_| tailnet::read_names_file(&tailnet::names_file_path(&tailnet::hosts_file_path())))
}

/// Its own transient unit, so the browser survives a daemon restart.
pub fn launch_argv(cfg: &Config, first_run: bool) -> Vec<String> {
    let mut argv: Vec<String> = [
        // no ${VAR}/$$ expansion: systemd would rewrite a `$` in a URL
        "systemd-run",
        "--user",
        "--collect",
        "--quiet",
        "--expand-environment=no",
        "--",
    ]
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
    let first_run = prepare_profile(&cfg.profile_dir, work_names(cfg).as_deref())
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

/// Hands `url` to the running work browser (same profile, so Firefox's remoting opens it as a new tab there), or
/// starts the browser with it on top of the restored session.
pub fn open_url_argv(cfg: &Config, running: bool, first_run: bool, url: &str) -> Vec<String> {
    let mut argv = launch_argv(cfg, first_run && !running);
    if running {
        argv.retain(|a| a != "--new-instance");
    }
    argv.push(url.to_string());
    argv
}

pub async fn open_url(cfg: &Config, url: &str) -> anyhow::Result<()> {
    let launching = LAUNCHED
        .lock()
        .unwrap()
        .is_some_and(|t| t.elapsed() < Duration::from_secs(10));
    let running = launching || running_pid(&cfg.profile_dir).is_some();
    let first_run = !running
        && prepare_profile(&cfg.profile_dir, work_names(cfg).as_deref())
            .with_context(|| format!("preparing {}", cfg.profile_dir.display()))?;
    let argv = open_url_argv(cfg, running, first_run, url);
    // through systemd-run in both cases: should the hand-over find no instance, the new browser is not the daemon's child
    let status = Command::new(&argv[0])
        .args(&argv[1..])
        .status()
        .await
        .context("running systemd-run")?;
    ensure!(status.success(), "systemd-run failed ({status})");
    if running {
        _ = focus().await;
    } else {
        *LAUNCHED.lock().unwrap() = Some(Instant::now());
    }
    Ok(())
}

pub async fn focus() -> anyhow::Result<()> {
    dispatch(&format!(
        r#"hl.dsp.focus({{ window = "class:^{APP_ID}$" }})"#
    ))
    .await
}

async fn hyprctl_json(args: &[&str]) -> anyhow::Result<String> {
    let out = Command::new("hyprctl")
        .args(args)
        .output()
        .await
        .context("running hyprctl")?;
    ensure!(
        out.status.success(),
        "hyprctl {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Addresses of the windows of the work browser process `pid`, from `hyprctl clients -j`.
fn work_windows(clients_json: &str, pid: u32) -> Vec<String> {
    let clients: Vec<serde_json::Value> = serde_json::from_str(clients_json).unwrap_or_default();
    clients
        .iter()
        .filter(|c| c["class"] == APP_ID && c["pid"].as_u64() == Some(pid.into()))
        .filter_map(|c| c["address"].as_str().map(String::from))
        .collect()
}

/// Close only a window focus has verifiably landed on (`hyprctl activewindow -j`): should Hyprland ever ignore
/// the window selector, a close would hit whatever the user has focused.
fn may_close(active_json: &str, address: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(active_json)
        .is_ok_and(|w| w["class"] == APP_ID && w["address"] == address)
}

async fn close_windows(pid: u32) -> anyhow::Result<()> {
    for addr in work_windows(&hyprctl_json(&["clients", "-j"]).await?, pid) {
        dispatch(&format!(r#"hl.dsp.focus({{ window = "address:{addr}" }})"#)).await?;
        let active = hyprctl_json(&["activewindow", "-j"]).await?;
        ensure!(
            may_close(&active, &addr),
            "focus did not land on work browser window {addr}"
        );
        dispatch(&format!(
            r#"hl.dsp.window.close({{ window = "address:{addr}" }})"#
        ))
        .await?;
    }
    Ok(())
}

/// Closes the windows (at 0, 2, 4, 6 s), then SIGTERM at 8 s or as soon as a close cannot be confirmed; waits up
/// to 10 s in all for the browser to exit. A window close is a normal quit that writes the session; LibreWolf
/// treats SIGTERM like a crash and restores only from its 15 s recovery file. Closing focuses each window, so focus
/// then goes back to where the user was.
pub async fn close(profile: &Path) -> anyhow::Result<()> {
    let Some(pid) = running_pid(profile) else {
        return Ok(());
    };
    let before = (
        hyprctl_json(&["activewindow", "-j"]).await,
        hyprctl_json(&["activeworkspace", "-j"]).await,
    );
    let closed = close_pid(profile, pid).await;
    if let (Ok(window), Ok(workspace)) = before
        && let Ok(clients) = hyprctl_json(&["clients", "-j"]).await
        && let Some(back) = focus_back(&window, &workspace, &clients)
    {
        _ = dispatch(&back).await;
    }
    closed
}

async fn close_pid(profile: &Path, pid: u32) -> anyhow::Result<()> {
    let mut sigterm_at = 80;
    for tick in 0..100 {
        if running_pid(profile).is_none() {
            return Ok(());
        }
        if tick < sigterm_at
            && tick % 20 == 0
            && let Err(e) = close_windows(pid).await
        {
            eprintln!("work browser: {e:#}; falling back to SIGTERM");
            sigterm_at = tick;
        }
        // SAFETY: plain kill(2) on a pid read from the profile lock
        if tick == sigterm_at && unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) } != 0 {
            bail!("SIGTERM to {pid}: {}", io::Error::last_os_error());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("work browser (pid {pid}) did not exit within 10 s")
}

/// Where focus goes after closing, from `hyprctl activewindow -j` / `activeworkspace -j` taken before and
/// `clients -j` after: the window the user was on if it still exists, else their workspace; nothing if they were
/// in the work browser themselves.
fn focus_back(active_json: &str, workspace_json: &str, clients_json: &str) -> Option<String> {
    let active: serde_json::Value = serde_json::from_str(active_json).ok()?;
    if active["class"] == APP_ID {
        return None;
    }
    if let Some(addr) = active["address"].as_str() {
        let clients: Vec<serde_json::Value> =
            serde_json::from_str(clients_json).unwrap_or_default();
        if clients.iter().any(|c| c["address"] == addr) {
            return Some(format!(r#"hl.dsp.focus({{ window = "address:{addr}" }})"#));
        }
    }
    let workspace: serde_json::Value = serde_json::from_str(workspace_json).ok()?;
    Some(format!(
        "hl.dsp.focus({{ workspace = {} }})",
        workspace["id"].as_i64()?
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::test_config;
    use std::os::unix::fs::symlink;

    #[test]
    fn work_windows_filters_class_and_pid() {
        let clients = r#"[{"address":"0xa","class":"workmode-browser","pid":42},
            {"address":"0xb","class":"librewolf","pid":42},
            {"address":"0xc","class":"workmode-browser","pid":7},
            {"address":"0xd","class":"workmode-browser","pid":42}]"#;
        assert_eq!(work_windows(clients, 42), vec!["0xa", "0xd"]);
        assert!(work_windows("not json", 42).is_empty());
    }

    #[test]
    fn focus_goes_back_to_the_prior_window() {
        let active = r#"{"address":"0xa","class":"kitty"}"#;
        let clients = r#"[{"address":"0xa","class":"kitty","pid":1}]"#;
        assert_eq!(
            focus_back(active, r#"{"id":3,"name":"3"}"#, clients).as_deref(),
            Some(r#"hl.dsp.focus({ window = "address:0xa" })"#)
        );
    }

    #[test]
    fn focus_goes_back_to_the_workspace_when_the_window_is_gone() {
        let active = r#"{"address":"0xa","class":"kitty"}"#;
        let ws = r#"{"id":3,"name":"3"}"#;
        assert_eq!(
            focus_back(active, ws, "[]").as_deref(),
            Some("hl.dsp.focus({ workspace = 3 })")
        );
        // no window was focused on that workspace
        assert_eq!(
            focus_back("{}", ws, "[]").as_deref(),
            Some("hl.dsp.focus({ workspace = 3 })")
        );
    }

    #[test]
    fn no_focus_back_when_the_user_was_in_the_work_browser() {
        let active = r#"{"address":"0xb","class":"workmode-browser"}"#;
        assert_eq!(focus_back(active, r#"{"id":9,"name":"9"}"#, "[]"), None);
        assert_eq!(focus_back("not json", "not json", "[]"), None);
    }

    #[test]
    fn may_close_only_the_confirmed_work_window() {
        assert!(may_close(
            r#"{"address":"0xa","class":"workmode-browser"}"#,
            "0xa"
        ));
        assert!(!may_close(
            r#"{"address":"0xa","class":"librewolf"}"#,
            "0xa"
        ));
        assert!(!may_close(
            r#"{"address":"0xb","class":"workmode-browser"}"#,
            "0xa"
        ));
        assert!(!may_close("{}", "0xa"));
        assert!(!may_close("Invalid", "0xa"));
    }

    #[test]
    fn running_pid_live() {
        let d = tempfile::tempdir().unwrap();
        // a live process whose command line names the profile, like the browser's `--profile <dir>`
        let mut child = std::process::Command::new("sh")
            .args(["-c", "sleep 30; true"])
            .arg(d.path())
            .spawn()
            .unwrap();
        symlink(format!("127.0.0.1:+{}", child.id()), d.path().join("lock")).unwrap();
        // the child may not have exec'd `sh` yet; the real browser writes its lock long after its exec
        let mut found = None;
        for _ in 0..200 {
            found = running_pid(d.path());
            if found.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(found, Some(child.id()));
    }

    #[test]
    fn running_pid_ignores_reused_pid() {
        // the lock outlives the browser; a live but unrelated process with that pid is not the browser
        let d = tempfile::tempdir().unwrap();
        symlink(
            format!("127.0.0.1:+{}", std::process::id()),
            d.path().join("lock"),
        )
        .unwrap();
        assert_eq!(running_pid(d.path()), None);
    }

    #[test]
    fn running_pid_dead() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(running_pid(d.path()), None);
        symlink("127.0.0.1:+999999999", d.path().join("lock")).unwrap();
        assert_eq!(running_pid(d.path()), None);
    }

    #[test]
    fn userjs_with_tailnet_has_pac_https_off_and_whitelist() {
        let d = tempfile::tempdir().unwrap();
        prepare_profile(
            d.path(),
            Some(&[
                "build".to_string(),
                "git".to_string(),
                "bad\"name".to_string(),
            ]),
        )
        .unwrap();
        let js = std::fs::read_to_string(d.path().join("user.js")).unwrap();
        let pac = d.path().join("work.pac");
        assert_eq!(std::fs::read_to_string(&pac).unwrap(), crate::tailnet::PAC);
        for line in [
            r#"user_pref("network.proxy.type", 2);"#.to_string(),
            format!(
                r#"user_pref("network.proxy.autoconfig_url", "file://{}");"#,
                pac.display()
            ),
            r#"user_pref("dom.security.https_only_mode", false);"#.to_string(),
            r#"user_pref("browser.fixup.domainwhitelist.build", true);"#.to_string(),
            r#"user_pref("browser.fixup.domainwhitelist.git", true);"#.to_string(),
            // no prefetch through the system resolver before the first proxied request
            r#"user_pref("network.dns.disablePrefetch", true);"#.to_string(),
            r#"user_pref("network.dns.disablePrefetchFromHTTPS", true);"#.to_string(),
            r#"user_pref("network.prefetch-next", false);"#.to_string(),
        ] {
            assert!(js.contains(&line), "missing {line} in\n{js}");
        }
        // a name that could break out of the pref is left out
        assert!(!js.contains("bad"), "{js}");
        assert!(js.contains(r#"user_pref("browser.startup.page", 3);"#));
    }

    #[test]
    fn userjs_without_tailnet_resets_proxy() {
        let d = tempfile::tempdir().unwrap();
        prepare_profile(d.path(), Some(&["build".to_string()])).unwrap();
        prepare_profile(d.path(), None).unwrap();
        let js = std::fs::read_to_string(d.path().join("user.js")).unwrap();
        assert!(
            js.contains(r#"user_pref("network.proxy.type", 0);"#),
            "{js}"
        );
        // HTTPS-Only back on (LibreWolf's default) once the work tailnet is gone
        assert!(
            js.contains(r#"user_pref("dom.security.https_only_mode", true);"#),
            "{js}"
        );
        assert!(
            !js.contains("autoconfig_url") && !js.contains("domainwhitelist"),
            "{js}"
        );
    }

    #[test]
    fn prepare_profile_first_run_then_not() {
        let d = tempfile::tempdir().unwrap();
        let profile = d.path().join("workmode");
        assert!(prepare_profile(&profile, None).unwrap());
        assert!(
            std::fs::read_to_string(profile.join("user.js"))
                .unwrap()
                .contains(r#"browser.startup.page", 3"#)
        );
        std::fs::write(profile.join("prefs.js"), "").unwrap();
        assert!(!prepare_profile(&profile, None).unwrap());
    }

    fn assert_launch_prefix(argv: &[String]) {
        // no ${VAR}/$$ expansion by systemd: a URL with `$` must reach the browser unchanged
        assert_eq!(
            argv[..6],
            [
                "systemd-run",
                "--user",
                "--collect",
                "--quiet",
                "--expand-environment=no",
                "--"
            ]
        );
        assert!(
            argv.windows(2).any(|w| w == ["--name", "workmode-browser"]),
            "{argv:?}"
        );
        assert!(
            argv.windows(2).any(|w| w == ["--profile", "/p"]),
            "{argv:?}"
        );
        assert_eq!(argv[6], "librewolf");
    }

    #[test]
    fn open_url_argv_when_not_running_appends_url() {
        let argv = open_url_argv(&test_config(), false, true, "https://mail.example.com/");
        // a fresh start: the restored session (or the start pages) plus the url
        let mut want = launch_argv(&test_config(), true);
        want.push("https://mail.example.com/".into());
        assert_eq!(argv, want);
    }

    #[test]
    fn open_url_argv_when_running_has_no_new_instance() {
        let argv = open_url_argv(&test_config(), true, false, "https://mail.example.com/");
        assert_launch_prefix(&argv);
        assert!(!argv.iter().any(|a| a == "--new-instance"), "{argv:?}");
        assert!(
            !argv.iter().any(|a| a == "https://cliq.zoho.eu"),
            "{argv:?}"
        );
        assert_eq!(argv.last().unwrap(), "https://mail.example.com/");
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
