//! Direct current-leader TPU QUIC writer for Solana.

pub mod quic;
pub mod schedule;
pub mod writer;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum TpuError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("tls error: {0}")]
    Tls(String),
    #[error("quic error: {0}")]
    Quic(String),
    #[error("read error: {0}")]
    Read(#[from] solana_light_read::ReadError),
    #[error("wire error: {0}")]
    Wire(#[from] solana_light_wire::WireError),
    #[error("transaction too large: {0} > 1232 bytes")]
    TxTooLarge(usize),
    #[error("no leader TPU sockets resolved")]
    NoLeaders,
    #[error("confirmation timeout for signature {0}")]
    ConfirmationTimeout(String),
}

pub type TpuResult<T> = Result<T, TpuError>;
