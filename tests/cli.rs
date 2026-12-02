//! The real binary: `tailnet is-work` answers from the work-hosts file only and prints nothing, ever (OpenSSH's
//! `Match exec` runs it for every ssh/git/scp and shows its stderr).
use std::process::Command;

fn is_work(state_home: &std::path::Path, host: &str) -> (i32, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_workmode"))
        .args(["tailnet", "is-work", host])
        .env("XDG_STATE_HOME", state_home)
        // no daemon anywhere
        .env("XDG_RUNTIME_DIR", state_home.join("no-runtime"))
        .output()
        .unwrap();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into(),
        String::from_utf8_lossy(&out.stderr).into(),
    )
}

#[test]
fn is_work_uses_file_only() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("workmode")).unwrap();
    std::fs::write(
        dir.path().join("workmode/work-hosts"),
        "100.101.1.2\nbuild\nbuild.tail1234.ts.net\ngit\n",
    )
    .unwrap();
    assert_eq!(
        is_work(dir.path(), "build"),
        (0, String::new(), String::new())
    );
    assert_eq!(
        is_work(dir.path(), "Build.tail1234.ts.net."),
        (0, String::new(), String::new())
    );
    assert_eq!(
        is_work(dir.path(), "mailflow"),
        (1, String::new(), String::new())
    );
}

#[test]
fn is_work_is_silent_without_a_file() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(
        is_work(dir.path(), "build"),
        (1, String::new(), String::new())
    );
    // unreadable
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(dir.path().join("workmode")).unwrap();
    let f = dir.path().join("workmode/work-hosts");
    std::fs::write(&f, "build\n").unwrap();
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o000)).unwrap();
    let (code, out, err) = is_work(dir.path(), "build");
    assert_eq!((out.as_str(), err.as_str()), ("", ""));
    // root reads it anyway; everyone else gets "not work"
    assert!(code == 1 || unsafe { libc::geteuid() } == 0);
    assert_eq!(is_work(dir.path(), ""), (1, String::new(), String::new()));
}
