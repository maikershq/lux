use std::net::SocketAddr;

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
    /// Optional DAS endpoint for untrusted discovery and compressed witnesses.
    #[arg(long, env = "LUX_DAS_WITNESS_RPC", hide_env_values = true)]
    witness_rpc: Option<String>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let opts = Options::parse();
    let router = lux_das::router_with_witness(&opts.rpc, opts.witness_rpc.as_deref())?;
    let socket = tokio::net::TcpListener::bind(opts.bind).await?;
    axum::serve(socket, router).await?;
    Ok(())
}
