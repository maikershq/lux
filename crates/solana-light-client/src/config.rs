//! Cluster presets and configuration for `SolanaLightClient`.

use std::{net::SocketAddr, str::FromStr, time::Duration};

use solana_light_read::engine::ReadConfig;
use solana_light_tpu::writer::TpuConfig;

use crate::{ClientError, ClientResult};

/// Built-in Solana network presets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClusterPreset {
    Localnet,
    Devnet,
    Testnet,
    Mainnet,
}

impl FromStr for ClusterPreset {
    type Err = ClientError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "local" | "localnet" | "localhost" => Ok(Self::Localnet),
            "dev" | "devnet" => Ok(Self::Devnet),
            "test" | "testnet" => Ok(Self::Testnet),
            "main" | "mainnet" | "mainnet-beta" => Ok(Self::Mainnet),
            other => Err(ClientError::Config(format!(
                "unknown cluster preset: {other}"
            ))),
        }
    }
}

/// Unified client configuration covering P2P Gossip, ReadEngine, and Direct Leader TPU writes.
#[derive(Clone, Debug)]
pub struct LightClientConfig {
    pub rpc_urls: Vec<String>,
    pub ws_url: Option<String>,
    pub gossip_entrypoints: Vec<String>,
    pub enable_gossip: bool,
    pub discover_gossip_rpcs: bool,
    /// Zero-provider mode: clears preset RPC/WS URLs and actively probes open Gossip validator peers.
    pub p2p_pool: bool,
    /// Maximum wait during `connect()` to bootstrap verified Gossip RPC peers in `p2p_pool` mode.
    pub p2p_bootstrap_timeout: Duration,
    pub shred_version: u16,
    pub gossip_pull_interval: Duration,
    pub read: ReadConfig,
    pub tpu: TpuConfig,
}

impl LightClientConfig {
    /// Configures zero-provider Gossip Swarm mode (0 hardcoded/paid RPC or WS URLs).
    pub fn enable_p2p_pool(&mut self) {
        self.p2p_pool = true;
        self.enable_gossip = true;
        self.discover_gossip_rpcs = true;
        self.rpc_urls.clear();
        self.ws_url = None;
        self.gossip_pull_interval = Duration::from_millis(120);
    }
    pub fn from_preset(preset: ClusterPreset) -> Self {
        match preset {
            ClusterPreset::Localnet => Self::localnet(),
            ClusterPreset::Devnet => Self::devnet(),
            ClusterPreset::Testnet => Self::testnet(),
            ClusterPreset::Mainnet => Self::mainnet(),
        }
    }

    pub fn localnet() -> Self {
        Self {
            rpc_urls: vec!["http://127.0.0.1:8899".into()],
            ws_url: Some("ws://127.0.0.1:8900".into()),
            gossip_entrypoints: vec!["127.0.0.1:8001".into()],
            enable_gossip: true,
            discover_gossip_rpcs: false,
            p2p_pool: false,
            p2p_bootstrap_timeout: Duration::from_secs(12),
            shred_version: 0,
            gossip_pull_interval: Duration::from_millis(150),
            read: ReadConfig::default(),
            tpu: TpuConfig::default(),
        }
    }

    pub fn devnet() -> Self {
        Self {
            rpc_urls: vec!["https://api.devnet.solana.com".into()],
            ws_url: Some("wss://api.devnet.solana.com".into()),
            gossip_entrypoints: vec![
                "entrypoint.devnet.solana.com:8001".into(),
                "entrypoint2.devnet.solana.com:8001".into(),
            ],
            enable_gossip: true,
            discover_gossip_rpcs: false,
            p2p_pool: false,
            p2p_bootstrap_timeout: Duration::from_secs(12),
            shred_version: 0,
            gossip_pull_interval: Duration::from_millis(250),
            read: ReadConfig::default(),
            tpu: TpuConfig::default(),
        }
    }

    pub fn testnet() -> Self {
        Self {
            rpc_urls: vec!["https://api.testnet.solana.com".into()],
            ws_url: Some("wss://api.testnet.solana.com".into()),
            gossip_entrypoints: vec![
                "entrypoint.testnet.solana.com:8001".into(),
                "entrypoint2.testnet.solana.com:8001".into(),
            ],
            enable_gossip: true,
            discover_gossip_rpcs: false,
            p2p_pool: false,
            p2p_bootstrap_timeout: Duration::from_secs(12),
            shred_version: 0,
            gossip_pull_interval: Duration::from_millis(250),
            read: ReadConfig::default(),
            tpu: TpuConfig::default(),
        }
    }

    pub fn mainnet() -> Self {
        Self {
            rpc_urls: vec!["https://api.mainnet-beta.solana.com".into()],
            ws_url: Some("wss://api.mainnet-beta.solana.com".into()),
            gossip_entrypoints: vec![
                "entrypoint.mainnet-beta.solana.com:8001".into(),
                "entrypoint2.mainnet-beta.solana.com:8001".into(),
                "entrypoint3.mainnet-beta.solana.com:8001".into(),
            ],
            enable_gossip: true,
            discover_gossip_rpcs: false,
            p2p_pool: false,
            p2p_bootstrap_timeout: Duration::from_secs(12),
            shred_version: 0,
            gossip_pull_interval: Duration::from_millis(250),
            read: ReadConfig::default(),
            tpu: TpuConfig::default(),
        }
    }

    /// Resolves DNS hostnames and socket strings into `SocketAddr`s for UDP Gossip.
    pub async fn resolve_gossip_entrypoints(&self) -> ClientResult<Vec<SocketAddr>> {
        let mut out = Vec::new();
        for entry in &self.gossip_entrypoints {
            if let Ok(sock) = entry.parse::<SocketAddr>() {
                out.push(sock);
                continue;
            }
            if let Ok(resolved) = tokio::net::lookup_host(entry).await {
                for sock in resolved {
                    if sock.is_ipv4() && !out.contains(&sock) {
                        out.push(sock);
                        break;
                    }
                }
            }
        }
        Ok(out)
    }
}
