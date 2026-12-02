use anyhow::{Context, ensure};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
#[serde(tag = "cmd", rename_all = "lowercase")]
pub enum Request {
    Status,
    Start,
    Stop,
    Presence {
        code: String,
    },
    Browser {
        action: String,
        /// `open_url` only
        #[serde(default, skip_serializing_if = "Option::is_none")]
        url: Option<String>,
    },
    Refresh,
    Watch,
    /// the plugin's "Mail count in the bar" / "Mail notifications"
    #[serde(rename = "mail_settings")]
    MailSettings {
        count: bool,
        notify: bool,
    },
    /// the work tailnet by hand: "on" | "off"
    Tailnet {
        action: String,
    },
}

pub fn runtime_dir() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        // SAFETY: getuid(2) cannot fail
        .unwrap_or_else(|| PathBuf::from(format!("/run/user/{}", unsafe { libc::getuid() })))
}

/// `$XDG_RUNTIME_DIR/workmode.sock`
pub fn socket_path() -> PathBuf {
    runtime_dir().join("workmode.sock")
}

/// `$XDG_RUNTIME_DIR/workmode/token.json`, the access token shared by the daemon and `raw`
pub fn token_cache_path() -> PathBuf {
    runtime_dir().join("workmode/token.json")
}

/// One request, one reply line.
pub async fn call(path: &Path, req: &Request) -> anyhow::Result<serde_json::Value> {
    let stream = UnixStream::connect(path)
        .await
        .with_context(|| format!("connecting to {}", path.display()))?;
    let (r, mut w) = stream.into_split();
    w.write_all(format!("{}\n", serde_json::to_string(req)?).as_bytes())
        .await?;
    let mut line = String::new();
    BufReader::new(r).read_line(&mut line).await?;
    ensure!(!line.is_empty(), "the daemon closed the connection");
    Ok(serde_json::from_str(&line)?)
}
