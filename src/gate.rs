//! The SOCKS5 gate for the work tailnet: forwards a connection only while the work tailnet is Running and only to a
//! work peer or Service, dialling its Tailscale IP through the work tailscaled's LocalAPI. Everything else is
//! refused; there is no fallback to the host (personal) network.
use crate::tailnet::{GATE_ADDR, Snapshot, is_tailscale};
use anyhow::Context;
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UnixStream};
use tokio::sync::watch;

pub trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

pub type DialFut<'a> = Pin<Box<dyn Future<Output = io::Result<Box<dyn Stream>>> + Send + 'a>>;

pub trait Dialer: Send + Sync + 'static {
    fn dial(&self, ip: IpAddr, port: u16) -> DialFut<'_>;
}

// SOCKS5 reply codes
const OK: u8 = 0;
const NOT_ALLOWED: u8 = 2;
const REFUSED: u8 = 5;
const COMMAND_NOT_SUPPORTED: u8 = 7;
const ADDRESS_NOT_SUPPORTED: u8 = 8;

/// The gate on its fixed address.
pub async fn serve(
    snap: watch::Receiver<Option<Snapshot>>,
    dialer: impl Dialer,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(GATE_ADDR)
        .await
        .with_context(|| format!("binding the work tailnet gate on {GATE_ADDR}"))?;
    serve_on(listener, snap, dialer).await
}

pub async fn serve_on(
    listener: TcpListener,
    snap: watch::Receiver<Option<Snapshot>>,
    dialer: impl Dialer,
) -> anyhow::Result<()> {
    let dialer = Arc::new(dialer);
    loop {
        match listener.accept().await {
            Ok((conn, _)) => {
                let (snap, dialer) = (snap.clone(), dialer.clone());
                // one task per connection: a slow dial holds up nobody else
                tokio::spawn(async move { _ = handle(conn, snap, &*dialer).await });
            }
            Err(e) => {
                eprintln!("gate: accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    }
}

async fn reply(c: &mut TcpStream, code: u8) -> io::Result<()> {
    c.write_all(&[5, code, 0, 1, 0, 0, 0, 0, 0, 0]).await
}

async fn handle(
    mut c: TcpStream,
    snap: watch::Receiver<Option<Snapshot>>,
    dialer: &dyn Dialer,
) -> io::Result<()> {
    let mut head = [0u8; 2];
    c.read_exact(&mut head).await?;
    if head[0] != 5 {
        return Ok(());
    }
    let mut methods = vec![0u8; head[1] as usize];
    c.read_exact(&mut methods).await?;
    if !methods.contains(&0) {
        return c.write_all(&[5, 0xff]).await;
    }
    c.write_all(&[5, 0]).await?;
    let mut req = [0u8; 4];
    c.read_exact(&mut req).await?;
    let host = match req[3] {
        1 => {
            let mut a = [0u8; 4];
            c.read_exact(&mut a).await?;
            Ipv4Addr::from(a).to_string()
        }
        4 => {
            let mut a = [0u8; 16];
            c.read_exact(&mut a).await?;
            Ipv6Addr::from(a).to_string()
        }
        3 => {
            let mut len = [0u8; 1];
            c.read_exact(&mut len).await?;
            let mut name = vec![0u8; len[0] as usize];
            c.read_exact(&mut name).await?;
            String::from_utf8_lossy(&name).into_owned()
        }
        _ => return reply(&mut c, ADDRESS_NOT_SUPPORTED).await,
    };
    let mut port = [0u8; 2];
    c.read_exact(&mut port).await?;
    if req[1] != 1 {
        // CONNECT only: no BIND, no UDP
        return reply(&mut c, COMMAND_NOT_SUPPORTED).await;
    }
    let target = {
        let s = snap.borrow();
        s.as_ref()
            .filter(|s| s.backend == "Running")
            .and_then(|s| s.work_target(&host))
            .filter(is_tailscale)
    };
    let Some(ip) = target else {
        return reply(&mut c, NOT_ALLOWED).await;
    };
    let mut upstream = match dialer.dial(ip, u16::from_be_bytes(port)).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("gate: {host} ({ip}): {e}");
            return reply(&mut c, REFUSED).await;
        }
    };
    reply(&mut c, OK).await?;
    tokio::io::copy_bidirectional(&mut c, &mut upstream)
        .await
        .map(drop)
}

/// The client side, for `workmode tailnet nc`: SOCKS5 CONNECT to `host:port` through the gate at `gate`.
pub async fn socks_connect(gate: &str, host: &str, port: u16) -> io::Result<TcpStream> {
    let mut s = TcpStream::connect(gate).await?;
    s.write_all(&[5, 1, 0]).await?;
    let mut hello = [0u8; 2];
    s.read_exact(&mut hello).await?;
    if hello != [5, 0] {
        return Err(io::Error::other(
            "the gate wants an authentication method we do not have",
        ));
    }
    let name = host.as_bytes();
    let Ok(len) = u8::try_from(name.len()) else {
        return Err(io::Error::other("host name too long"));
    };
    let mut req = vec![5, 1, 0, 3, len];
    req.extend(name);
    req.extend(port.to_be_bytes());
    s.write_all(&req).await?;
    let mut rep = [0u8; 4];
    s.read_exact(&mut rep).await?;
    let addr_len = match rep[3] {
        1 => 4,
        4 => 16,
        3 => {
            let mut l = [0u8; 1];
            s.read_exact(&mut l).await?;
            l[0] as usize
        }
        _ => 0,
    };
    let mut bound = vec![0u8; addr_len + 2];
    s.read_exact(&mut bound).await?;
    match rep[1] {
        OK => Ok(s),
        NOT_ALLOWED => Err(io::Error::other(format!(
            "{host} is not a work host the work tailnet can reach now"
        ))),
        code => Err(io::Error::other(format!(
            "the gate could not connect to {host}:{port} (SOCKS reply {code})"
        ))),
    }
}

/// Dials through the work tailscaled's LocalAPI, as `tailscale nc` does: `POST /localapi/v0/dial` upgraded to a
/// raw stream.
pub struct LocalApiDialer {
    pub socket: PathBuf,
}

impl Dialer for LocalApiDialer {
    fn dial(&self, ip: IpAddr, port: u16) -> DialFut<'_> {
        Box::pin(async move {
            let mut s = BufReader::new(UnixStream::connect(&self.socket).await?);
            let req = format!(
                "POST /localapi/v0/dial HTTP/1.1\r\nHost: local-tailscaled.sock\r\nConnection: upgrade\r\nUpgrade: ts-dial\r\n\
                 Dial-Host: {ip}\r\nDial-Port: {port}\r\nDial-Network: tcp\r\nContent-Length: 0\r\n\r\n"
            );
            s.get_mut().write_all(req.as_bytes()).await?;
            let mut status = String::new();
            s.read_line(&mut status).await?;
            let upgraded = status.split_whitespace().nth(1) == Some("101");
            loop {
                let mut line = String::new();
                if s.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
            }
            if !upgraded {
                let mut body = String::new();
                _ = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    s.read_to_string(&mut body),
                )
                .await;
                return Err(io::Error::other(format!(
                    "work tailscaled: {} {}",
                    status.trim(),
                    body.trim()
                )));
            }
            // the reader keeps whatever arrived right after the head
            Ok(Box::new(s) as Box<dyn Stream>)
        })
    }
}
