//! Lightweight UDP Gossip CRDS spy (Ping/Pong + partitioned CrdsFilter PullRequests).

use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use lux_wire::{
    codec::WireReader,
    gossip::{ContactInfo, CrdsData, CrdsFilter, CrdsValue, Pong, Protocol, SocketKind, Version},
    types::Keypair,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, UdpSocket},
    sync::watch,
    task::JoinHandle,
};
use tracing::{debug, trace};

use crate::{
    P2pError, P2pResult,
    table::ClusterTable,
    udp::{DEFAULT_UDP_BUF_BYTES, bind_tuned_udp, recv_burst},
};

/// Configuration for the UDP Gossip spy.
#[derive(Clone, Debug)]
pub struct GossipConfig {
    pub entrypoints: Vec<SocketAddr>,
    pub bind_addr: SocketAddr,
    pub shred_version: u16,
    pub pull_interval: Duration,
    pub mask_bits: u32,
    pub prune_after: Duration,
    pub verify_signatures: bool,
}

impl Default for GossipConfig {
    fn default() -> Self {
        Self {
            entrypoints: Vec::new(),
            bind_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            shred_version: 0,
            pull_interval: Duration::from_millis(250),
            mask_bits: 6,
            prune_after: Duration::from_secs(120),
            verify_signatures: true,
        }
    }
}

/// Running background UDP Gossip spy feeding a shared `ClusterTable`.
pub struct GossipSpy {
    table: ClusterTable,
    shutdown_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
    local_addr: SocketAddr,
}

impl GossipSpy {
    pub async fn spawn(mut config: GossipConfig) -> P2pResult<Self> {
        let socket = Arc::new(bind_tuned_udp(config.bind_addr, DEFAULT_UDP_BUF_BYTES)?);
        let local_addr = socket.local_addr()?;
        let mut advertised_ip = detect_advertised_ip(&config.entrypoints, local_addr.ip());

        // Auto-discover cluster shred_version and external IP from entrypoint TCP ip_echo server.
        if config.shred_version == 0 {
            for &ep in &config.entrypoints {
                if let Ok((echo_ip, Some(sv))) = query_ip_echo(ep, Duration::from_secs(2)).await {
                    config.shred_version = sv;
                    if local_addr.ip().is_unspecified() && !echo_ip.is_unspecified() {
                        advertised_ip = echo_ip;
                    }
                    debug!(%ep, %echo_ip, shred_version = sv, "discovered cluster shred_version via ip_echo");
                    break;
                }
            }
        }
        let advertised_addr = SocketAddr::new(advertised_ip, local_addr.port());

        let keypair = Arc::new(Keypair::generate());
        let table = ClusterTable::new();
        if config.shred_version != 0 {
            table.set_shred_version(config.shred_version);
        }

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task_table = table.clone();
        let task = tokio::spawn(run_gossip_loop(
            socket,
            keypair,
            advertised_addr,
            config,
            task_table,
            shutdown_rx,
        ));

        Ok(Self {
            table,
            shutdown_tx,
            task,
            local_addr,
        })
    }

    pub fn table(&self) -> &ClusterTable {
        &self.table
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Waits until at least `min_peers` have been discovered in `ClusterTable`, or times out.
    pub async fn wait_for_peers(&self, min_peers: usize, timeout: Duration) -> P2pResult<usize> {
        let deadline = Instant::now() + timeout;
        loop {
            let count = self.table.len();
            if count >= min_peers {
                return Ok(count);
            }
            if Instant::now() >= deadline {
                return Err(P2pError::Timeout(format!(
                    "gossip discovery ({count}/{min_peers} peers)"
                )));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        self.task.abort();
    }
}

/// Queries an Agave gossip entrypoint's TCP `ip_echo` server for `(external_ip, shred_version)`.
pub async fn query_ip_echo(
    entrypoint: SocketAddr,
    timeout: Duration,
) -> P2pResult<(IpAddr, Option<u16>)> {
    let fut = async {
        let mut stream = TcpStream::connect(entrypoint).await?;
        let mut req = [0u8; 4 + 16 + 1];
        req[20] = b'\n';
        stream.write_all(&req).await?;
        stream.flush().await?;

        let mut buf = [0u8; 64];
        let n = stream.read(&mut buf).await?;
        if n < 8 || &buf[0..4] != b"\0\0\0\0" {
            return Err(P2pError::Wire(lux_wire::WireError::UnexpectedEof));
        }
        let mut r = WireReader::new(&buf[4..n]);
        let ip = r.read_ip_addr()?;
        let shred_version = if r.remaining() >= 1 && r.read_u8()? == 1 {
            Some(r.read_u16()?)
        } else {
            None
        };
        Ok((ip, shred_version))
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| P2pError::Timeout(format!("ip_echo {entrypoint}")))?
}

fn detect_advertised_ip(entrypoints: &[SocketAddr], bound_ip: IpAddr) -> IpAddr {
    if !bound_ip.is_unspecified() {
        return bound_ip;
    }
    if let Some(&ep) = entrypoints.first()
        && let Ok(probe) = std::net::UdpSocket::bind("0.0.0.0:0")
        && probe.connect(ep).is_ok()
        && let Ok(addr) = probe.local_addr()
        && !addr.ip().is_unspecified()
    {
        return addr.ip();
    }
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn build_self_crds(keypair: &Keypair, gossip_addr: SocketAddr, shred_version: u16) -> CrdsValue {
    let mut ci = ContactInfo::new(
        keypair.pubkey(),
        now_ms(),
        shred_version,
        Version::new(4, 5, 0),
    );
    ci.set_socket(SocketKind::Gossip, gossip_addr);
    CrdsValue::new_signed(CrdsData::ContactInfo(ci), keypair)
}

async fn run_gossip_loop(
    socket: Arc<UdpSocket>,
    keypair: Arc<Keypair>,
    advertised_addr: SocketAddr,
    config: GossipConfig,
    table: ClusterTable,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut bufs: Vec<Vec<u8>> = (0..32).map(|_| vec![0u8; 2048]).collect();
    let mut pull_tick = tokio::time::interval(config.pull_interval);
    let mut seed: u64 = 0;
    let bucket_count = 1u64 << config.mask_bits.min(16);
    let mut prune_tick = tokio::time::interval(Duration::from_secs(30));
    let mut authed_peers: HashSet<SocketAddr> = HashSet::new();

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = pull_tick.tick() => {
                let shred_ver = table.shred_version().unwrap_or(config.shred_version);
                let caller = build_self_crds(&keypair, advertised_addr, shred_ver);
                let mut targets = config.entrypoints.clone();
                for peer in table.sample_diverse_gossip_peers(8, advertised_addr) {
                    if !targets.contains(&peer) {
                        targets.push(peer);
                    }
                }
                // After Ping/Pong auth succeeds, burst 8 buckets/tick during cold bootstrap so
                // even 1-node localnets cover all 64 CrdsFilter buckets in < 1s.
                for target in targets {
                    let buckets = if table.len() < 4 && authed_peers.contains(&target) {
                        8
                    } else {
                        1
                    };
                    for _ in 0..buckets {
                        let filter =
                            CrdsFilter::empty_with_mask(config.mask_bits, seed % bucket_count);
                        seed = seed.wrapping_add(1);
                        let pkt = Protocol::PullRequest(filter, caller.clone()).to_bytes();
                        if let Err(err) = socket.send_to(&pkt, target).await {
                            trace!(%target, %err, "gossip pull send failed");
                        }
                    }
                }
            }
            _ = prune_tick.tick() => {
                let pruned = table.prune_stale(config.prune_after);
                if pruned > 0 {
                    debug!(pruned, "pruned stale gossip peers");
                }
            }
            recv = recv_burst(&socket, &mut bufs) => {
                let Ok(burst) = recv else { continue };
                for (idx, (n, from)) in burst.into_iter().enumerate() {
                    if handle_gossip_packet(&socket, &keypair, &table, config.verify_signatures, &bufs[idx][..n], from).await {
                        authed_peers.insert(from);
                    }
                }
            }
        }
    }
}

/// Returns `true` if a valid Ping challenge was answered (peer is now Ping/Pong-authenticated).
async fn handle_gossip_packet(
    socket: &UdpSocket,
    keypair: &Keypair,
    table: &ClusterTable,
    verify_sigs: bool,
    bytes: &[u8],
    from: SocketAddr,
) -> bool {
    let Ok(proto) = Protocol::from_bytes(bytes) else {
        trace!(%from, len = bytes.len(), "ignored undecodable gossip packet");
        return false;
    };
    match proto {
        Protocol::PingMessage(ping) => {
            if !verify_sigs || ping.verify() {
                let pong = Pong::from_ping(&ping, keypair);
                let pkt = Protocol::PongMessage(pong).to_bytes();
                let _ = socket.send_to(&pkt, from).await;
                trace!(%from, "replied gossip pong");
                return true;
            }
        }
        Protocol::PullResponse(_, values) | Protocol::PushMessage(_, values) => {
            let valid = if verify_sigs {
                CrdsValue::verify_batch(&values)
            } else {
                vec![true; values.len()]
            };
            for (val, is_ok) in values.into_iter().zip(valid) {
                if !is_ok {
                    continue;
                }
                match val.data {
                    CrdsData::ContactInfo(ci) => table.upsert_contact(ci),
                    CrdsData::SnapshotHashes(sh) => table.upsert_snapshots(sh),
                    CrdsData::Other(skipped) => {
                        if let Some(slot) = skipped.latest_slot {
                            table.record_slot(slot);
                        }
                    }
                }
            }
        }
        Protocol::PullRequest(_, _) | Protocol::PruneMessage(_) | Protocol::PongMessage(_) => {}
    }
    false
}
