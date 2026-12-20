use lux_wire::types::Pubkey;
use std::{net::SocketAddr, time::Duration};

use clap::Parser;

#[derive(Parser)]
#[command(
    version,
    about = "Read-only DAS for Core, Token Metadata and Bubblegum"
)]
struct Options {
    #[arg(long, default_value = "127.0.0.1:8891")]
    bind: SocketAddr,
    /// Standard Solana RPC supporting filtered getProgramAccounts.
    #[arg(long, env = "LUX_DAS_RPC", hide_env_values = true)]
    rpc: String,
    /// Optional DAS endpoint. With local indexing, this is available only under /compat.
    #[arg(long, env = "LUX_DAS_WITNESS_RPC", hide_env_values = true)]
    witness_rpc: Option<String>,
    /// Comma-separated Bubblegum trees to index from standard RPC (maximum 16).
    #[arg(
        long,
        env = "LUX_DAS_TREES",
        value_delimiter = ',',
        group = "mode",
        requires = "index_db"
    )]
    trees: Vec<Pubkey>,
    /// Writable SQLite file for local compressed discovery and proofs.
    #[arg(long, env = "LUX_DAS_INDEX_DB", requires = "mode")]
    index_db: Option<String>,
    /// Discover every current Bubblegum tree using finalized program account scans.
    #[arg(
        long,
        env = "LUX_DAS_FULL_CHAIN",
        group = "mode",
        requires = "index_db",
        conflicts_with = "trees"
    )]
    full_chain: bool,
    /// Limit SQLite main file growth in MiB. Leave space for journals and temporary files.
    #[arg(long, env = "LUX_DAS_MAX_MIB", requires = "full_chain")]
    max_mib: Option<u64>,
    /// Stage finalized RPC transactions from JSON Lines, then exit. Use - for stdin.
    #[arg(long, requires = "full_chain")]
    import_jsonl: Option<String>,
    /// Seconds between tree checks or full program scans.
    #[arg(long, env = "LUX_DAS_SYNC_SECS", default_value_t = 60)]
    sync_secs: u64,
    /// Maximum number of transactions in one chain backfill request (1 to 8).
    #[arg(long, env = "LUX_DAS_HISTORY_BATCH", requires = "full_chain")]
    history_batch: Option<usize>,
    /// Delay in milliseconds before each historical transaction request.
    #[arg(long, env = "LUX_DAS_HISTORY_DELAY_MS", default_value_t = 1200)]
    history_delay_ms: u64,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = Options::parse();
    let router = if let Some(path) = opts.index_db {
        let max = opts
            .max_mib
            .map(|n| n.checked_mul(1 << 20).ok_or("size limit overflow"))
            .transpose()?;
        if let Some(input) = opts.import_jsonl {
            let reader: Box<dyn std::io::BufRead> = if input == "-" {
                Box::new(std::io::stdin().lock())
            } else {
                Box::new(std::io::BufReader::new(std::fs::File::open(input)?))
            };
            println!(
                "{}",
                lux_das::import_chain(&opts.rpc, &path, max, reader).await?
            );
            return Ok(());
        }
        let local = if opts.full_chain {
            lux_das::router_chain_batched(
                &opts.rpc,
                &path,
                Duration::from_secs(opts.sync_secs),
                Duration::from_millis(opts.history_delay_ms),
                max,
                opts.history_batch.unwrap_or(1),
            )?
        } else {
            lux_das::router_local(
                &opts.rpc,
                &path,
                opts.trees,
                Duration::from_secs(opts.sync_secs),
                Duration::from_millis(opts.history_delay_ms),
            )?
        };
        if let Some(url) = opts.witness_rpc.as_deref() {
            local.nest(
                "/compat",
                lux_das::router_with_witness(&opts.rpc, Some(url))?,
            )
        } else {
            local
        }
    } else {
        lux_das::router_with_witness(&opts.rpc, opts.witness_rpc.as_deref())?
    };
    let socket = tokio::net::TcpListener::bind(opts.bind).await?;
    axum::serve(socket, router).await?;
    Ok(())
}
