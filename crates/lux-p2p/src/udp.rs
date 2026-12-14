//! Tuned UDP socket helpers (4 MiB OS buffers, multicast join, and non-blocking burst drain).

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;

use crate::P2pResult;

/// Recommended UDP socket buffer size (`4 MiB`) to prevent kernel drops during 128-shred bursts.
pub const DEFAULT_UDP_BUF_BYTES: usize = 4 * 1024 * 1024;

/// Binds a non-blocking `tokio::net::UdpSocket` with best-effort enlarged `SO_RCVBUF` / `SO_SNDBUF`.
pub fn bind_tuned_udp(bind_addr: SocketAddr, buf_bytes: usize) -> P2pResult<UdpSocket> {
    let domain = if bind_addr.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    let sock = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))?;
    let _ = sock.set_recv_buffer_size(buf_bytes);
    let _ = sock.set_send_buffer_size(buf_bytes);
    sock.set_nonblocking(true)?;
    sock.bind(&bind_addr.into())?;
    let std_sock: std::net::UdpSocket = sock.into();
    Ok(UdpSocket::from_std(std_sock)?)
}

/// Binds a `SO_REUSEADDR` UDP socket joined to IPv4 multicast `group:port` (e.g. DoubleZero Edge shreds).
pub fn bind_multicast_udp(
    group: Ipv4Addr,
    port: u16,
    interface: Ipv4Addr,
    buf_bytes: usize,
) -> P2pResult<UdpSocket> {
    let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    let _ = sock.set_reuse_address(true);
    #[cfg(all(unix, not(target_os = "solaris"), not(target_os = "illumos")))]
    {
        let _ = sock.set_reuse_port(true);
    }
    let _ = sock.set_recv_buffer_size(buf_bytes);
    sock.set_nonblocking(true)?;
    let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
    sock.bind(&bind_addr.into())?;
    sock.join_multicast_v4(&group, &interface)?;
    let std_sock: std::net::UdpSocket = sock.into();
    Ok(UdpSocket::from_std(std_sock)?)
}

/// Waits for socket readiness then drains up to `bufs.len()` ready UDP datagrams in one burst,
/// cutting async wakeup overhead during high-rate gossip and repair shred bursts.
pub async fn recv_burst(
    socket: &UdpSocket,
    bufs: &mut [Vec<u8>],
) -> std::io::Result<Vec<(usize, SocketAddr)>> {
    let mut out = Vec::with_capacity(bufs.len().min(32));
    loop {
        socket.readable().await?;
        for buf in bufs.iter_mut() {
            match socket.try_recv_from(buf) {
                Ok((n, addr)) => out.push((n, addr)),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    if !out.is_empty() {
                        return Ok(out);
                    }
                    return Err(e);
                }
            }
        }
        if !out.is_empty() {
            return Ok(out);
        }
    }
}
