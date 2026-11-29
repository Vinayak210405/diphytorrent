//! Accepting incoming peer connections on IPv4 and IPv6.
//!
//! We open two sockets on the same port: one IPv4, and one IPv6 marked
//! "IPv6 only". Relying on a single dual-stack socket behaves differently
//! per OS (Windows defaults to IPv6-only, Linux to dual-stack), so two
//! explicit sockets work the same everywhere.

use socket2::{Domain, Protocol, Socket, Type};
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use tokio::net::TcpListener;

fn listener(addr: SocketAddr) -> io::Result<TcpListener> {
    let domain = if addr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    if addr.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(128)?;
    TcpListener::from_std(socket.into())
}

/// Listen on `port` (or the next free port within `tries`), on IPv4 and,
/// if available, IPv6. Port 0 lets the OS choose. Returns the listeners and
/// the port actually used, which is what we announce to trackers.
pub fn bind(port: u16, tries: u16) -> io::Result<(Vec<TcpListener>, u16)> {
    let mut last_err = None;
    for k in 0..tries.max(1) {
        let p = if port == 0 { 0 } else { port.saturating_add(k) };
        let v4 = match listener(SocketAddr::from((Ipv4Addr::UNSPECIFIED, p))) {
            Ok(l) => l,
            Err(e) => {
                last_err = Some(e);
                if port == 0 {
                    break;
                }
                continue;
            }
        };
        let actual = v4.local_addr()?.port();
        let mut out = vec![v4];
        // No IPv6 on this machine (or the port is taken there): IPv4 only.
        if let Ok(v6) = listener(SocketAddr::from((Ipv6Addr::UNSPECIFIED, actual))) {
            out.push(v6);
        }
        return Ok((out, actual));
    }
    Err(last_err.unwrap_or_else(|| io::Error::new(io::ErrorKind::AddrInUse, "no free port")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn binds_and_falls_back_to_next_port() {
        let (first, port) = bind(0, 1).unwrap();
        assert!(!first.is_empty());
        // The same port is now busy: we must get a different one.
        let (second, port2) = bind(port, 5).unwrap();
        assert_ne!(port, port2);
        drop((first, second));
    }

    #[tokio::test]
    async fn accepts_ipv4_connections() {
        let (ls, port) = bind(0, 1).unwrap();
        let v4 = ls.into_iter().next().unwrap();
        let client = tokio::spawn(async move {
            tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap()
        });
        let (_s, addr) = v4.accept().await.unwrap();
        assert!(addr.is_ipv4());
        client.await.unwrap();
    }
}
