//! Passive UDP multicast Merkle shred listener (DoubleZero Edge / TVU multicast ready).

use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use lux_wire::shred::ParsedShred;
use tokio::net::UdpSocket;

use crate::{
    P2pError, P2pResult,
    shred_block::{ReassembledBlock, SlotAssembler},
    udp::{DEFAULT_UDP_BUF_BYTES, bind_multicast_udp, bind_tuned_udp, recv_burst},
};

const MAX_TRACKED_SLOTS: usize = 32;

/// Passively listens for raw Solana Merkle shreds over UDP (unicast TVU or DoubleZero multicast),
/// runs Reed-Solomon FEC recovery, and yields reassembled Alpenglow/legacy blocks with 0 RPC calls.
pub struct MulticastShredListener {
    socket: UdpSocket,
    assemblers: BTreeMap<u64, SlotAssembler>,
    bufs: Vec<Vec<u8>>,
}

impl MulticastShredListener {
    /// Joins IPv4 multicast `group:port` on `interface` (`0.0.0.0` for default route).
    pub fn join(group: Ipv4Addr, port: u16, interface: Ipv4Addr) -> P2pResult<Self> {
        let socket = bind_multicast_udp(group, port, interface, DEFAULT_UDP_BUF_BYTES)?;
        Ok(Self::from_socket(socket))
    }

    /// Binds a tuned unicast UDP listener (useful for local TVU forwarding or unit tests).
    pub fn bind_unicast(addr: SocketAddr) -> P2pResult<Self> {
        let socket = bind_tuned_udp(addr, DEFAULT_UDP_BUF_BYTES)?;
        Ok(Self::from_socket(socket))
    }

    fn from_socket(socket: UdpSocket) -> Self {
        let bufs = (0..32).map(|_| vec![0u8; 2048]).collect();
        Self {
            socket,
            assemblers: BTreeMap::new(),
            bufs,
        }
    }

    pub fn local_addr(&self) -> P2pResult<SocketAddr> {
        Ok(self.socket.local_addr()?)
    }

    /// Reads shreds until a full slot completes and decodes into a `ReassembledBlock`, or times out.
    pub async fn next_block(&mut self, timeout: Duration) -> P2pResult<ReassembledBlock> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let remain = deadline.saturating_duration_since(Instant::now());
            let Ok(Ok(burst)) =
                tokio::time::timeout(remain, recv_burst(&self.socket, &mut self.bufs)).await
            else {
                continue;
            };
            for (idx, (len, _from)) in burst.into_iter().enumerate() {
                let Ok(parsed) = ParsedShred::parse(&self.bufs[idx][..len]) else {
                    continue;
                };
                let slot = match &parsed {
                    ParsedShred::Data(d) => d.slot,
                    ParsedShred::Code(c) => c.slot,
                };
                let asm = self
                    .assemblers
                    .entry(slot)
                    .or_insert_with(|| SlotAssembler::new(slot));
                asm.ingest(parsed);
                if asm.is_complete() {
                    let block = asm.assemble()?;
                    self.assemblers.remove(&slot);
                    return Ok(block);
                }
            }
            while self.assemblers.len() > MAX_TRACKED_SLOTS {
                if let Some(&oldest) = self.assemblers.keys().next() {
                    self.assemblers.remove(&oldest);
                }
            }
        }
        Err(P2pError::Timeout("multicast shred block".into()))
    }
}
