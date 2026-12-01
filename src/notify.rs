//! Desktop notifications over D-Bus (`org.freedesktop.Notifications`), with the click on a notification.
use crate::state::Notice;
use futures_lite::StreamExt;
use std::collections::HashMap;
use zbus::message::Type;
use zbus::{Connection, MatchRule, MessageStream};

const DEST: &str = "org.freedesktop.Notifications";
const PATH: &str = "/org/freedesktop/Notifications";

/// A notification on screen; keeps the connection it was sent from, since servers like noctalia address their
/// ActionInvoked/NotificationClosed to that connection only.
pub struct Shown {
    pub id: u32,
    _conn: Connection,
    stream: MessageStream,
}

/// Sends `n` (app name "Work mode"); with `open_url` it carries the default action, so clicking it counts.
pub async fn show(conn: Connection, n: &Notice) -> zbus::Result<Shown> {
    // one stream, opened before the call: a click can neither come too early nor fall between two reads (noctalia
    // sends ActivationToken and ActionInvoked back to back; notify-rust's per-read streams lose the second)
    let stream = MessageStream::from(&conn);
    let actions: Vec<&str> = if n.open_url.is_some() {
        vec!["default", "Open"]
    } else {
        vec![]
    };
    if n.open_url.is_some() {
        // servers that broadcast these signals instead of addressing them to us
        let proxy = zbus::fdo::DBusProxy::new(&conn).await?;
        for member in ["ActionInvoked", "NotificationClosed"] {
            proxy
                .add_match_rule(
                    MatchRule::builder()
                        .msg_type(Type::Signal)
                        .interface(DEST)
                        .member(member)
                        .build()?,
                )
                .await?;
        }
    }
    let hints: HashMap<&str, zbus::Variant> = HashMap::new();
    let reply = conn
        .call_method(
            Some(DEST),
            PATH,
            Some(DEST),
            "Notify",
            &(
                "Work mode",
                0u32,
                "",
                &n.title,
                &n.body,
                actions,
                hints,
                -1i32,
            ),
        )
        .await?;
    let id: u32 = reply.body().deserialize()?;
    Ok(Shown {
        id,
        _conn: conn,
        stream,
    })
}

impl Shown {
    /// `true` once the notification is clicked (its default action); `false` when it is closed or another action
    /// is chosen.
    // shortcut: waits as long as the notification exists (a server restart never closes it); one cheap task each
    pub async fn clicked(mut self) -> bool {
        while let Some(msg) = self.stream.next().await {
            let Ok(msg) = msg else { continue };
            let h = msg.header();
            if h.message_type() != Type::Signal || h.interface().map(|i| i.as_str()) != Some(DEST) {
                continue;
            }
            match h.member().map(|m| m.as_str()) {
                Some("ActionInvoked") => {
                    if let Ok((id, key)) = msg.body().deserialize::<(u32, String)>()
                        && id == self.id
                    {
                        return key == "default";
                    }
                }
                Some("NotificationClosed") => {
                    if let Ok((id, _)) = msg.body().deserialize::<(u32, u32)>()
                        && id == self.id
                    {
                        return false;
                    }
                }
                _ => {}
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    /// A private session bus; `None` without `dbus-daemon` (it is in the flake's check inputs).
    struct Bus {
        daemon: Child,
        addr: String,
        _dir: tempfile::TempDir,
    }

    impl Drop for Bus {
        fn drop(&mut self) {
            _ = self.daemon.kill();
        }
    }

    fn private_bus() -> Option<Bus> {
        // its own config: the build sandbox has no /etc/dbus-1/session.conf
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("bus.conf");
        std::fs::write(
            &config,
            format!(
                r#"<busconfig><type>session</type><listen>unix:dir={}</listen><auth>EXTERNAL</auth>
<policy context="default"><allow send_destination="*" eavesdrop="true"/><allow eavesdrop="true"/><allow own="*"/></policy></busconfig>"#,
                dir.path().display()
            ),
        )
        .unwrap();
        let Ok(mut daemon) = Command::new("dbus-daemon")
            .arg(format!("--config-file={}", config.display()))
            .args(["--nofork", "--print-address=1"])
            .stdout(Stdio::piped())
            .spawn()
        else {
            eprintln!("skipped: no dbus-daemon");
            return None;
        };
        let mut addr = String::new();
        BufReader::new(daemon.stdout.take().unwrap())
            .read_line(&mut addr)
            .unwrap();
        Some(Bus {
            daemon,
            addr: addr.trim().to_string(),
            _dir: dir,
        })
    }

    enum Signal {
        ActivationToken(u32, &'static str),
        ActionInvoked(u32, &'static str),
        Closed(u32, u32),
    }

    /// Replies to Notify with id 7 and right away sends `signals` to the caller only, as noctalia does on a click
    /// (ActivationToken, then ActionInvoked). Returns the Notify arguments it got.
    async fn fake_server(
        bus: &Bus,
        signals: Vec<Signal>,
    ) -> tokio::sync::oneshot::Receiver<(String, String, String, Vec<String>)> {
        let conn = zbus::connection::Builder::address(bus.addr.as_str())
            .name(DEST)
            .build()
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut stream = zbus::MessageStream::from(&conn);
            while let Some(Ok(msg)) = stream.next().await {
                let h = msg.header();
                if h.member().map(|m| m.as_str()) != Some("Notify") {
                    continue;
                }
                type Args = (
                    String,
                    u32,
                    String,
                    String,
                    String,
                    Vec<String>,
                    HashMap<String, zbus::OwnedVariant>,
                    i32,
                );
                let (app, _, _, summary, body, actions, _, _): Args =
                    msg.body().deserialize().unwrap();
                conn.reply(&h, &7u32).await.unwrap();
                let to = h.sender().unwrap().to_owned();
                for s in &signals {
                    let to = Some(to.clone());
                    match s {
                        Signal::ActivationToken(id, t) => {
                            conn.emit_signal(to, PATH, DEST, "ActivationToken", &(*id, *t))
                                .await
                        }
                        Signal::ActionInvoked(id, k) => {
                            conn.emit_signal(to, PATH, DEST, "ActionInvoked", &(*id, *k))
                                .await
                        }
                        Signal::Closed(id, r) => {
                            conn.emit_signal(to, PATH, DEST, "NotificationClosed", &(*id, *r))
                                .await
                        }
                    }
                    .unwrap();
                }
                _ = tx.send((app, summary, body, actions));
                break;
            }
            std::future::pending::<()>().await;
        });
        rx
    }

    async fn client(bus: &Bus) -> zbus::Connection {
        zbus::connection::Builder::address(bus.addr.as_str())
            .build()
            .await
            .unwrap()
    }

    fn notice(url: Option<&str>) -> Notice {
        Notice {
            title: "Jane Doe".into(),
            body: "Hello".into(),
            open_url: url.map(String::from),
        }
    }

    async fn clicked(shown: Shown) -> bool {
        tokio::time::timeout(Duration::from_secs(5), shown.clicked())
            .await
            .expect("waited 5 s for a click or close")
    }

    #[tokio::test]
    async fn click_after_activation_token_is_caught() {
        let Some(bus) = private_bus() else { return };
        let got = fake_server(
            &bus,
            vec![
                Signal::ActivationToken(7, "tok"),
                Signal::ActionInvoked(7, "default"),
            ],
        )
        .await;
        let shown = show(
            client(&bus).await,
            &notice(Some("https://mail.example.com")),
        )
        .await
        .unwrap();
        assert_eq!(shown.id, 7);
        assert!(clicked(shown).await);
        let (app, summary, body, actions) = got.await.unwrap();
        assert_eq!(
            (app.as_str(), summary.as_str(), body.as_str()),
            ("Work mode", "Jane Doe", "Hello")
        );
        assert_eq!(actions, vec!["default", "Open"]);
    }

    #[tokio::test]
    async fn closed_is_not_a_click() {
        let Some(bus) = private_bus() else { return };
        _ = fake_server(&bus, vec![Signal::Closed(7, 2)]).await;
        let shown = show(
            client(&bus).await,
            &notice(Some("https://mail.example.com")),
        )
        .await
        .unwrap();
        assert!(!clicked(shown).await);
    }

    #[tokio::test]
    async fn another_notifications_click_is_ignored() {
        let Some(bus) = private_bus() else { return };
        _ = fake_server(
            &bus,
            vec![Signal::ActionInvoked(8, "default"), Signal::Closed(7, 2)],
        )
        .await;
        let shown = show(
            client(&bus).await,
            &notice(Some("https://mail.example.com")),
        )
        .await
        .unwrap();
        assert!(!clicked(shown).await);
    }

    #[tokio::test]
    async fn plain_notice_has_no_actions() {
        let Some(bus) = private_bus() else { return };
        let got = fake_server(&bus, vec![]).await;
        assert_eq!(show(client(&bus).await, &notice(None)).await.unwrap().id, 7);
        assert!(got.await.unwrap().3.is_empty());
    }
}
