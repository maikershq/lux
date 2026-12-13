//! `solana-light` CLI and local HTTP/JSON-RPC proxy daemon.

mod commands;

use std::{net::SocketAddr, path::PathBuf, process::ExitCode};

use clap::{Parser, Subcommand};
use solana_light_cli::server;
use solana_light_client::{ClusterPreset, LightClientConfig, Pubkey, SolanaLightClient};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "solana-light",
    version,
    about = "Super-light Solana client optimized for fast data reads with direct leader TPU QUIC writes"
)]
struct Cli {
    /// Target cluster preset (localnet, devnet, testnet, mainnet).
    #[arg(long, default_value = "localnet", env = "SOLANA_LIGHT_CLUSTER")]
    cluster: String,

    /// Override or add RPC endpoints (repeatable for EWMA hedged routing).
    #[arg(long = "rpc", env = "SOLANA_LIGHT_RPC")]
    rpc_urls: Vec<String>,

    /// Override WebSocket PubSub URL for live slot and account cache invalidation.
    #[arg(long = "ws", env = "SOLANA_LIGHT_WS")]
    ws_url: Option<String>,

    /// Override Gossip UDP entrypoints (repeatable `host:port`).
    #[arg(long = "gossip", env = "SOLANA_LIGHT_GOSSIP")]
    gossip_entrypoints: Vec<String>,

    /// Disable UDP Gossip spy (NAT/firewall mode using RPC cluster nodes).
    #[arg(long)]
    no_gossip: bool,

    /// Automatically probe and add Gossip-discovered public RPC peers to the hedged read pool.
    #[arg(long)]
    discover_rpcs: bool,

    /// Zero-provider P2P Swarm mode: clears preset RPC/WS URLs and uses only verified Gossip validator peers.
    #[arg(long, env = "SOLANA_LIGHT_P2P_POOL")]
    p2p_pool: bool,

    /// Number of agreeing independent RPC endpoints required for account reads (`>=2` defeats single-peer spoofing).
    #[arg(long, default_value_t = 1, env = "SOLANA_LIGHT_QUORUM")]
    quorum: usize,

    /// Optional Solana JSON keypair path for mTLS TPU QUIC identity (use staked keypair for SWQoS).
    #[arg(long)]
    identity: Option<PathBuf>,

    /// Number of consecutive leaders (current + upcoming) for TPU QUIC write fanout.
    #[arg(long, default_value_t = 4)]
    fanout: usize,

    /// Allow RPC `sendTransaction` fallback if all direct QUIC leader sends fail.
    #[arg(long)]
    rpc_fallback: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Inspect live cluster peers discovered over UDP Gossip CRDS.
    Gossip {
        #[arg(long, default_value_t = 3)]
        wait_secs: u64,
        #[arg(long, default_value_t = 25)]
        limit: usize,
    },
    /// Show current slot, upcoming leaders, and their resolved TPU QUIC sockets.
    Leaders {
        #[arg(long, default_value_t = 4)]
        fanout: usize,
    },
    /// Fetch one account via coalesced, base64+zstd, slot-cached read path.
    Account {
        pubkey: Pubkey,
        #[arg(long)]
        offset: Option<usize>,
        #[arg(long)]
        length: Option<usize>,
    },
    /// Fetch multiple accounts via batched base64+zstd read path.
    Accounts {
        pubkeys: Vec<Pubkey>,
        #[arg(long)]
        offset: Option<usize>,
        #[arg(long)]
        length: Option<usize>,
    },
    /// Fetch account SOL balance with zero data bytes transferred (`dataSlice {0, 0}`).
    Balance { pubkey: Pubkey },
    /// Fetch recent blockhash (from shred PoH cache or short-TTL RPC cache).
    Blockhash,
    /// Fetch raw Merkle shreds over UDP ServeRepair, FEC-recover, and decode Entries + Alpenglow metadata.
    Shreds {
        slot: u64,
        #[arg(long, default_value_t = 6)]
        timeout_secs: u64,
        /// Cryptographically verify the Alpenglow BLS12-381 BlockFinalizationCert via getVatActiveSetRankMap.
        #[arg(long)]
        verify_cert: bool,
    },
    /// Send a base64-encoded signed transaction directly to the current leader over mTLS QUIC.
    Send {
        #[arg(long)]
        tx_base64: String,
        #[arg(long)]
        confirm: bool,
        #[arg(long, default_value_t = 15)]
        timeout_secs: u64,
    },
    /// Build, sign, and send a native SOL transfer directly to the current leader over mTLS QUIC.
    Transfer {
        #[arg(long)]
        keypair: PathBuf,
        #[arg(long)]
        to: Pubkey,
        #[arg(long)]
        lamports: u64,
        /// Transaction wire format (`v1` SIMD-0385 or `legacy`; defaults to `v1` on mainnet/devnet/testnet, `legacy` on localnet).
        #[arg(long)]
        tx_version: Option<String>,
        /// Total priority fee in lamports for Transaction V1 inline `TransactionConfigMask`.
        #[arg(long)]
        priority_fee_lamports: Option<u64>,
        /// Compute unit limit for Transaction V1 inline `TransactionConfigMask` (default 1000).
        #[arg(long)]
        compute_unit_limit: Option<u32>,
        #[arg(long, default_value_t = 15)]
        timeout_secs: u64,
    },
    /// Benchmark cold coalesced vs warm cached read latency and RPC call reduction.
    Bench {
        #[arg(long = "account", required = true)]
        accounts: Vec<Pubkey>,
        #[arg(long, default_value_t = 100)]
        iterations: usize,
    },
    /// Run local HTTP + drop-in Solana JSON-RPC proxy daemon.
    Serve {
        #[arg(long, default_value = "127.0.0.1:8890")]
        bind: SocketAddr,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    if let Err(err) = run(cli).await {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run(cli: Cli) -> Result<(), String> {
    let preset: ClusterPreset = cli
        .cluster
        .parse()
        .map_err(|e: solana_light_client::ClientError| e.to_string())?;
    let mut cfg = LightClientConfig::from_preset(preset);

    if cli.p2p_pool {
        cfg.enable_p2p_pool();
    }
    if !cli.rpc_urls.is_empty() {
        cfg.rpc_urls = cli.rpc_urls;
    }
    if let Some(ws) = cli.ws_url {
        cfg.ws_url = if ws.is_empty() { None } else { Some(ws) };
    }
    if !cli.gossip_entrypoints.is_empty() {
        cfg.gossip_entrypoints = cli.gossip_entrypoints;
    }
    if cli.no_gossip {
        cfg.enable_gossip = false;
    }
    if cli.discover_rpcs {
        cfg.discover_gossip_rpcs = true;
    }
    cfg.read.quorum = cli.quorum.max(1);
    cfg.tpu.fanout_leaders = cli.fanout;
    cfg.tpu.rpc_fallback = cli.rpc_fallback;
    if let Some(id_path) = cli.identity {
        cfg.tpu.identity = Some(commands::load_keypair(&id_path)?);
    }

    let client = SolanaLightClient::connect(cfg)
        .await
        .map_err(|e| e.to_string())?;

    let res = match cli.command {
        Command::Gossip { wait_secs, limit } => {
            commands::cmd_gossip(&client, wait_secs, limit).await
        }
        Command::Leaders { fanout } => commands::cmd_leaders(&client, fanout).await,
        Command::Account {
            pubkey,
            offset,
            length,
        } => commands::cmd_account(&client, pubkey, offset, length).await,
        Command::Accounts {
            pubkeys,
            offset,
            length,
        } => commands::cmd_accounts(&client, &pubkeys, offset, length).await,
        Command::Balance { pubkey } => commands::cmd_balance(&client, pubkey).await,
        Command::Blockhash => commands::cmd_blockhash(&client).await,
        Command::Shreds {
            slot,
            timeout_secs,
            verify_cert,
        } => commands::cmd_shreds(&client, slot, timeout_secs, verify_cert).await,
        Command::Send {
            tx_base64,
            confirm,
            timeout_secs,
        } => commands::cmd_send(&client, &tx_base64, confirm, timeout_secs).await,
        Command::Transfer {
            keypair,
            to,
            lamports,
            tx_version,
            priority_fee_lamports,
            compute_unit_limit,
            timeout_secs,
        } => {
            let use_v1 = match tx_version.as_deref() {
                Some("v1" | "1") => true,
                Some("legacy" | "0") => false,
                Some(other) => {
                    return Err(format!(
                        "unsupported --tx-version: {other} (use v1 or legacy)"
                    ));
                }
                None => preset != ClusterPreset::Localnet,
            };
            commands::cmd_transfer(
                &client,
                &keypair,
                to,
                lamports,
                use_v1,
                solana_light_client::TxV1Config {
                    priority_fee_lamports,
                    compute_unit_limit,
                    ..solana_light_client::TxV1Config::default()
                },
                timeout_secs,
            )
            .await
        }
        Command::Bench {
            accounts,
            iterations,
        } => commands::cmd_bench(&client, &accounts, iterations).await,
        Command::Serve { bind } => server::serve(client.clone(), bind)
            .await
            .map_err(|e| e.to_string()),
    };

    client.shutdown();
    res
}
