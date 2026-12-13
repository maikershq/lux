//! Zero-provider Gossip RPC/WS capability bootstrap and periodic refresh helpers.

use std::{
    collections::HashSet,
    net::SocketAddr,
    time::{Duration, Instant},
};

use solana_light_p2p::table::ClusterTable;
use solana_light_read::{
    discovery::{ProbeConfig, probe_reachable_ws, probe_rpc_candidates},
    engine::ReadEngine,
};
use tracing::{debug, info};

use crate::config::LightClientConfig;

pub(crate) async fn bootstrap_p2p_pool(
    read: &ReadEngine,
    table: &ClusterTable,
    probed: &mut HashSet<String>,
    config: &LightClientConfig,
) {
    let target_peers = config.read.quorum.max(3);
    let min_peers = config.read.quorum.max(1);
    let start = Instant::now();
    let deadline = start + config.p2p_bootstrap_timeout;

    while Instant::now() < deadline {
        probe_and_seed_pool(read, table, probed).await;
        let count = read.endpoint_count();
        if count >= target_peers
            || (count >= min_peers && start.elapsed() >= Duration::from_secs(5))
        {
            info!(verified_rpcs = count, peers = table.len(), "p2p-pool ready");
            return;
        }
        tokio::time::sleep(Duration::from_millis(600)).await;
    }
    info!(
        verified_rpcs = read.endpoint_count(),
        peers = table.len(),
        "p2p-pool bootstrap finished"
    );
}

pub(crate) async fn probe_and_seed_pool(
    read: &ReadEngine,
    table: &ClusterTable,
    probed: &mut HashSet<String>,
) {
    let new_candidates: Vec<String> = table
        .public_rpc_urls()
        .into_iter()
        .filter(|u| probed.insert(u.clone()))
        .collect();
    if !new_candidates.is_empty() {
        let verified = probe_rpc_candidates(&new_candidates, &ProbeConfig::default()).await;
        if !verified.is_empty() {
            let seeded: Vec<(String, f64)> = verified
                .iter()
                .map(|p| (p.url.clone(), p.latency_ms))
                .collect();
            read.add_verified_rpc_endpoints(&seeded);
            debug!(added = seeded.len(), "seeded verified gossip RPC peers");
        }
    }
    if !read.has_ws() {
        let mut ws_candidates = Vec::new();
        for ep in read.endpoints() {
            if let Some(host_port) = ep.url.strip_prefix("http://")
                && let Ok(sock) = host_port.parse::<SocketAddr>()
            {
                ws_candidates.push(format!(
                    "ws://{}:{}",
                    sock.ip(),
                    sock.port().saturating_add(1)
                ));
            }
        }
        ws_candidates.extend(table.public_ws_urls());
        if let Some(ws_url) = probe_reachable_ws(&ws_candidates, Duration::from_millis(1200)).await
        {
            read.attach_ws(ws_url);
        }
    }
}
