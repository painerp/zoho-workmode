use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use workmode::gate::{self, DialFut, Dialer, LocalApiDialer, Stream};
use workmode::tailnet::{self, OpFut, Snapshot, TailnetOps};

const WORK: &str = include_str!("fixtures/ts_work_status.json");
const PERSONAL: &str = include_str!("fixtures/ts_personal_status.json");

fn snap(backend: &str) -> Option<Snapshot> {
    Some(
        Snapshot::from_json(
            &WORK.replace("\"Running\"", &format!("{backend:?}")),
            Some(PERSONAL),
        )
        .unwrap(),
    )
}

/// Dials a local echo server whatever the target, records the targets; `slow` targets take 2 s.
#[derive(Clone, Default)]
struct FakeDialer {
    echo: Arc<Mutex<Option<SocketAddr>>>,
    dialed: Arc<Mutex<Vec<(IpAddr, u16)>>>,
    slow: Option<IpAddr>,
}

impl Dialer for FakeDialer {
    fn dial(&self, ip: IpAddr, port: u16) -> DialFut<'_> {
        Box::pin(async move {
            self.dialed.lock().unwrap().push((ip, port));
            if self.slow == Some(ip) {
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            let addr = self.echo.lock().unwrap().expect("echo server");
            Ok(Box::new(TcpStream::connect(addr).await?) as Box<dyn Stream>)
        })
    }
}

async fn echo_server() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (mut s, _) = l.accept().await.unwrap();
            tokio::spawn(async move {
                let (mut r, mut w) = s.split();
                _ = tokio::io::copy(&mut r, &mut w).await;
            });
        }
    });
    addr
}

async fn start_gate(
    snapshot: Option<Snapshot>,
    dialer: FakeDialer,
) -> (SocketAddr, watch::Sender<Option<Snapshot>>, FakeDialer) {
    *dialer.echo.lock().unwrap() = Some(echo_server().await);
    let (tx, rx) = watch::channel(snapshot);
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let d = dialer.clone();
    tokio::spawn(gate::serve_on(l, rx, d));
    (addr, tx, dialer)
}

enum Target<'a> {
    Name(&'a str),
    Ip(IpAddr),
}

/// SOCKS5 no-auth, then `cmd` to `target:port`; returns the reply code and the stream.
async fn socks(gate: SocketAddr, cmd: u8, target: Target<'_>, port: u16) -> (u8, TcpStream) {
    let mut s = TcpStream::connect(gate).await.unwrap();
    s.write_all(&[5, 1, 0]).await.unwrap();
    let mut hello = [0u8; 2];
    s.read_exact(&mut hello).await.unwrap();
    assert_eq!(hello, [5, 0]);
    let mut req = vec![5, cmd, 0];
    match target {
        Target::Name(n) => {
            req.push(3);
            req.push(n.len() as u8);
            req.extend(n.as_bytes());
        }
        Target::Ip(IpAddr::V4(v4)) => {
            req.push(1);
            req.extend(v4.octets());
        }
        Target::Ip(IpAddr::V6(v6)) => {
            req.push(4);
            req.extend(v6.octets());
        }
    }
    req.extend(port.to_be_bytes());
    s.write_all(&req).await.unwrap();
    let mut reply = [0u8; 10];
    s.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply[0], 5);
    (reply[1], s)
}

fn ip(s: &str) -> IpAddr {
    s.parse().unwrap()
}

#[tokio::test]
async fn gate_forwards_work_target_to_tailscale_ip() {
    let (gate, _tx, d) = start_gate(snap("Running"), FakeDialer::default()).await;
    let (code, mut s) = socks(gate, 1, Target::Name("build"), 22).await;
    assert_eq!(code, 0);
    s.write_all(b"ping").await.unwrap();
    let mut buf = [0u8; 4];
    s.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"ping");
    let (code, _s) = socks(gate, 1, Target::Ip(ip("fd7a:115c:a1e0::103")), 443).await;
    assert_eq!(code, 0);
    assert_eq!(
        *d.dialed.lock().unwrap(),
        vec![(ip("100.101.1.2"), 22), (ip("fd7a:115c:a1e0::103"), 443)]
    );
}

#[tokio::test]
async fn gate_refuses_unknown() {
    let (gate, _tx, d) = start_gate(snap("Running"), FakeDialer::default()).await;
    for t in ["mailflow", "example.org", "build-server", "100.101.9.9"] {
        assert_eq!(socks(gate, 1, Target::Name(t), 443).await.0, 2, "{t}");
    }
    assert!(d.dialed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn gate_refuses_when_not_running() {
    for backend in ["NeedsLogin", "NeedsMachineAuth", "Stopped", "Starting"] {
        let (gate, _tx, d) = start_gate(snap(backend), FakeDialer::default()).await;
        assert_eq!(
            socks(gate, 1, Target::Name("build"), 22).await.0,
            2,
            "{backend}"
        );
        assert!(d.dialed.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn gate_refuses_without_snapshot() {
    let (gate, _tx, d) = start_gate(None, FakeDialer::default()).await;
    assert_eq!(socks(gate, 1, Target::Name("build"), 22).await.0, 2);
    assert!(d.dialed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn gate_refuses_non_tailscale_ip() {
    let (gate, _tx, d) = start_gate(snap("Running"), FakeDialer::default()).await;
    // an ExtraRecord pointing outside the Tailscale ranges is never dialled
    assert_eq!(socks(gate, 1, Target::Name("printer"), 80).await.0, 2);
    assert_eq!(socks(gate, 1, Target::Ip(ip("192.168.1.5")), 80).await.0, 2);
    assert!(d.dialed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn gate_rejects_bind_and_udp() {
    let (gate, _tx, d) = start_gate(snap("Running"), FakeDialer::default()).await;
    assert_eq!(socks(gate, 2, Target::Name("build"), 22).await.0, 7);
    assert_eq!(socks(gate, 3, Target::Name("build"), 22).await.0, 7);
    assert!(d.dialed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn gate_concurrent_slow_dial_doesnt_block() {
    let dialer = FakeDialer {
        slow: Some(ip("100.101.1.2")),
        ..Default::default()
    };
    let (gate, _tx, _d) = start_gate(snap("Running"), dialer).await;
    let slow = tokio::spawn(socks(gate, 1, Target::Name("build"), 22));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let t = Instant::now();
    assert_eq!(socks(gate, 1, Target::Name("git"), 22).await.0, 0);
    assert!(
        t.elapsed() < Duration::from_millis(500),
        "{:?}",
        t.elapsed()
    );
    assert_eq!(slow.await.unwrap().0, 0);
}

/// Status answers changeable from the test; active while `active`.
#[derive(Default)]
struct FakeOps {
    active: AtomicBool,
    work: Mutex<String>,
    /// the system tailscaled's answer; `None` = the command fails
    personal: Mutex<Option<String>>,
}

impl TailnetOps for FakeOps {
    fn start(&self) -> OpFut<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> OpFut<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn shields_up(&self) -> OpFut<'_, ()> {
        Box::pin(async { Ok(()) })
    }
    fn active(&self) -> OpFut<'_, bool> {
        Box::pin(async { Ok(self.active.load(SeqCst)) })
    }
    fn work_status(&self) -> OpFut<'_, String> {
        Box::pin(async { Ok(self.work.lock().unwrap().clone()) })
    }
    fn personal_status(&self) -> OpFut<'_, String> {
        Box::pin(async {
            self.personal
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| anyhow::anyhow!("tailscaled not running"))
        })
    }
}

#[tokio::test]
async fn snapshot_refresh_stops_forwarding_within_3s() {
    let ops = Arc::new(FakeOps {
        active: AtomicBool::new(true),
        work: Mutex::new(WORK.to_string()),
        personal: Mutex::new(Some(PERSONAL.to_string())),
    });
    let dir = tempfile::tempdir().unwrap();
    let hosts = dir.path().join("work-hosts");
    let (tx, rx) = watch::channel(None);
    tokio::spawn(tailnet::snapshot_task(ops.clone(), tx, hosts.clone()));
    let d = FakeDialer::default();
    *d.echo.lock().unwrap() = Some(echo_server().await);
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate = l.local_addr().unwrap();
    tokio::spawn(gate::serve_on(l, rx, d.clone()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(socks(gate, 1, Target::Name("build"), 22).await.0, 0);
    assert!(tailnet::hosts_file_is_work(&hosts, "build"));
    // the work tailscaled stops: within one refresh (2 s) the gate refuses
    *ops.work.lock().unwrap() = WORK.replace("\"Running\"", "\"Stopped\"");
    let t = Instant::now();
    while socks(gate, 1, Target::Name("build"), 22).await.0 == 0 {
        assert!(
            t.elapsed() < Duration::from_secs(3),
            "still forwarding after 3 s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // the hosts file keeps the last known names
    assert!(tailnet::hosts_file_is_work(&hosts, "build"));
    // and the unit going inactive means no snapshot at all
    ops.active.store(false, SeqCst);
    *ops.work.lock().unwrap() = WORK.to_string();
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(socks(gate, 1, Target::Name("build"), 22).await.0, 2);
    d.dialed.lock().unwrap().clear();
}

#[tokio::test]
async fn localapi_dialer_request_shape() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("tailscaled.sock");
    let l = tokio::net::UnixListener::bind(&sock).unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (s, _) = l.accept().await.unwrap();
        let mut s = BufReader::new(s);
        let mut head = vec![];
        loop {
            let mut line = String::new();
            s.read_line(&mut line).await.unwrap();
            if line == "\r\n" {
                break;
            }
            head.push(line.trim_end().to_string());
        }
        s.get_mut().write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: ts-dial\r\n\r\nHELLO").await.unwrap();
        _ = tx.send(head);
        let (mut r, mut w) = tokio::io::split(s);
        _ = tokio::io::copy(&mut r, &mut w).await;
    });
    let dialer = LocalApiDialer {
        socket: sock.clone(),
    };
    let mut s = dialer.dial(ip("100.101.1.2"), 22).await.unwrap();
    let mut hello = [0u8; 5];
    s.read_exact(&mut hello).await.unwrap();
    assert_eq!(
        &hello, b"HELLO",
        "bytes right after the 101 head belong to the stream"
    );
    s.write_all(b"x").await.unwrap();
    let mut x = [0u8; 1];
    s.read_exact(&mut x).await.unwrap();
    assert_eq!(&x, b"x");
    let head = rx.await.unwrap();
    assert_eq!(head[0], "POST /localapi/v0/dial HTTP/1.1");
    for h in [
        "Host: local-tailscaled.sock",
        "Upgrade: ts-dial",
        "Connection: upgrade",
        "Dial-Host: 100.101.1.2",
        "Dial-Port: 22",
        "Dial-Network: tcp",
    ] {
        assert!(
            head.iter().any(|l| l.eq_ignore_ascii_case(h)),
            "missing {h:?} in {head:?}"
        );
    }
}

#[tokio::test]
async fn localapi_dialer_error_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("tailscaled.sock");
    let l = tokio::net::UnixListener::bind(&sock).unwrap();
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        _ = s.read(&mut buf).await;
        _ = s
            .write_all(
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 12\r\n\r\nnot running\n",
            )
            .await;
    });
    let err = LocalApiDialer { socket: sock }
        .dial(ip("100.101.1.2"), 22)
        .await
        .err()
        .expect("an error");
    assert!(err.to_string().contains("500"), "{err}");
    // no socket at all
    assert!(
        LocalApiDialer {
            socket: dir.path().join("none.sock")
        }
        .dial(ip("100.101.1.2"), 22)
        .await
        .is_err()
    );
}

/// tailscaled answers 200 with `Dial-Self: true` for an address that is no tailnet route (seen live while not
/// logged in): `tailscale nc` would then dial it directly from this machine. The gate must refuse instead.
#[tokio::test]
async fn localapi_dial_self_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let sock = dir.path().join("tailscaled.sock");
    let l = tokio::net::UnixListener::bind(&sock).unwrap();
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut buf = [0u8; 1024];
        _ = s.read(&mut buf).await;
        _ = s.write_all(b"HTTP/1.1 200 OK\r\nDial-Addr: 100.101.1.2:22\r\nDial-Self: true\r\nContent-Length: 0\r\n\r\n").await;
    });
    let err = LocalApiDialer { socket: sock }
        .dial(ip("100.101.1.2"), 22)
        .await
        .err()
        .expect("refused, not dialled directly");
    assert!(err.to_string().contains("200"), "{err}");
}

/// `workmode tailnet nc` speaks to the gate with gate::socks_connect.
#[tokio::test]
async fn nc_client_through_the_gate() {
    let (gate, _tx, d) = start_gate(snap("Running"), FakeDialer::default()).await;
    let mut s = gate::socks_connect(&gate.to_string(), "git", 22)
        .await
        .unwrap();
    s.write_all(b"SSH-2.0-test\r\n").await.unwrap();
    let mut buf = [0u8; 14];
    s.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"SSH-2.0-test\r\n");
    assert_eq!(*d.dialed.lock().unwrap(), vec![(ip("100.100.10.1"), 22)]);
    let err = gate::socks_connect(&gate.to_string(), "mailflow", 22)
        .await
        .expect_err("refused");
    assert!(err.to_string().contains("not a work host"), "{err}");
}

/// The personal-wins SSH rule must not fail open while the system tailscaled restarts or is stopped.
#[tokio::test]
async fn personal_set_survives_a_personal_outage() {
    let ops = Arc::new(FakeOps {
        active: AtomicBool::new(true),
        work: Mutex::new(WORK.to_string()),
        personal: Mutex::new(Some(PERSONAL.to_string())),
    });
    let dir = tempfile::tempdir().unwrap();
    let hosts = dir.path().join("work-hosts");
    let (tx, mut rx) = watch::channel(None);
    tokio::spawn(tailnet::snapshot_task(ops.clone(), tx, hosts.clone()));
    rx.changed().await.unwrap();
    assert!(!tailnet::hosts_file_is_work(&hosts, "nas"));
    let without_db1 = WORK
        .replace("\"nodekey:aa02\"", "\"gone\"")
        .replace("db1.tail1234", "db2.tail1234");
    let stopped = PERSONAL
        .replace("\"Running\"", "\"Stopped\"")
        .replace("nas.tail9999", "x.tail9999");
    for personal in [None, Some(stopped), Some("not json".to_string())] {
        *ops.personal.lock().unwrap() = personal;
        // a work-side change forces a new snapshot and a rewrite
        let next = if ops.work.lock().unwrap().contains("db1.tail1234") {
            without_db1.clone()
        } else {
            WORK.to_string()
        };
        *ops.work.lock().unwrap() = next;
        tokio::time::timeout(Duration::from_secs(3), rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            rx.borrow().as_ref().unwrap().backend,
            "Running",
            "the work snapshot stays usable"
        );
        assert!(
            !tailnet::hosts_file_is_work(&hosts, "nas"),
            "nas became work while the personal side was down"
        );
    }
}
