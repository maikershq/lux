//! Pre-warmed mTLS QUIC connection pool speaking Solana `ALPN = "solana-tpu"` with Ed25519 X.509 certs.

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use dashmap::DashMap;
use lux_wire::{
    tls::{ALPN_TPU_PROTOCOL_ID, generate_ed25519_tls_cert, quic_server_name},
    tx::max_tx_wire_size,
    types::{Keypair, PACKET_DATA_SIZE, Pubkey},
};
use quinn::{
    ClientConfig, Connection, Endpoint, TransportConfig, congestion::CubicConfig,
    crypto::rustls::QuicClientConfig,
};
use rustls::{
    DigitallySignedStruct, Error as TlsError, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
};
use tracing::{debug, trace};

use crate::{TpuError, TpuResult};

/// Initial QUIC congestion window matching Agave `tpu-client-next` (`128 * 1232` ≈ 157 KiB)
/// so short bursts and 4–8 KiB `SIMD-0742` TxV1 transactions skip slow-start stalls.
const INITIAL_CONGESTION_WINDOW: u64 = 128 * PACKET_DATA_SIZE as u64;
const MAX_CACHED_CONNS: usize = 128;

/// Timing breakdown for one QUIC unidirectional transaction dispatch.
#[derive(Clone, Copy, Debug, Default)]
pub struct QuicSendStats {
    pub handshake_ms: u64,
    pub write_ms: u64,
}

/// Persistent QUIC pool authenticated with an Ed25519 client certificate (ephemeral or staked).
#[derive(Clone)]
pub struct QuicTpuPool {
    endpoint: Endpoint,
    conns: Arc<DashMap<SocketAddr, Connection>>,
    identity_pubkey: Pubkey,
    connect_timeout: Duration,
    send_timeout: Duration,
}

impl QuicTpuPool {
    pub fn new(
        identity: Keypair,
        connect_timeout: Duration,
        send_timeout: Duration,
    ) -> TpuResult<Self> {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let (cert_bytes, key_bytes) = generate_ed25519_tls_cert(&identity);
        let cert = CertificateDer::from(cert_bytes);
        let key = PrivateKeyDer::try_from(key_bytes)
            .map_err(|e| TpuError::Tls(format!("pkcs8 key: {e}")))?;

        let mut tls_cfg = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| TpuError::Tls(e.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SkipServerCertVerify { provider }))
            .with_client_auth_cert(vec![cert], key)
            .map_err(|e| TpuError::Tls(e.to_string()))?;
        tls_cfg.enable_early_data = false;
        tls_cfg.alpn_protocols = vec![ALPN_TPU_PROTOCOL_ID.to_vec()];

        let quic_crypto =
            QuicClientConfig::try_from(tls_cfg).map_err(|e| TpuError::Tls(e.to_string()))?;
        let mut client_cfg = ClientConfig::new(Arc::new(quic_crypto));

        let mut transport = TransportConfig::default();
        transport.keep_alive_interval(Some(Duration::from_secs(1)));
        transport.max_idle_timeout(Some(
            Duration::from_secs(10)
                .try_into()
                .expect("valid idle timeout"),
        ));
        transport.datagram_receive_buffer_size(None);
        transport.max_concurrent_uni_streams(0u32.into());
        transport.max_concurrent_bidi_streams(0u32.into());
        // Match Agave `tpu-client-next` (quinn#2002): finish each tx stream atomically instead of
        // round-robin chunking across concurrent streams.
        transport.send_fairness(false);
        let mut cubic = CubicConfig::default();
        cubic.initial_window(INITIAL_CONGESTION_WINDOW);
        transport.congestion_controller_factory(Arc::new(cubic));
        transport.initial_mtu(1280);
        client_cfg.transport_config(Arc::new(transport));

        let mut endpoint = Endpoint::client(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0))?;
        endpoint.set_default_client_config(client_cfg);

        Ok(Self {
            endpoint,
            conns: Arc::new(DashMap::new()),
            identity_pubkey: identity.pubkey(),
            connect_timeout,
            send_timeout,
        })
    }

    pub fn identity_pubkey(&self) -> Pubkey {
        self.identity_pubkey
    }

    pub fn active_connections(&self) -> usize {
        self.conns.retain(|_, c| c.close_reason().is_none());
        self.conns.len()
    }

    /// Pre-warms QUIC connections to upcoming leaders in background tasks.
    pub fn prewarm(&self, addrs: &[SocketAddr]) {
        for &addr in addrs {
            if let Some(existing) = self.conns.get(&addr)
                && existing.close_reason().is_none()
            {
                continue;
            }
            let pool = self.clone();
            tokio::spawn(async move {
                let _ = pool.get_or_connect(addr).await;
            });
        }
    }

    async fn get_or_connect(&self, addr: SocketAddr) -> TpuResult<(Connection, u64)> {
        if let Some(existing) = self.conns.get(&addr)
            && existing.close_reason().is_none()
        {
            return Ok((existing.clone(), 0));
        }
        self.conns.remove(&addr);
        if self.conns.len() >= MAX_CACHED_CONNS {
            self.conns.retain(|_, c| c.close_reason().is_none());
            if self.conns.len() >= MAX_CACHED_CONNS {
                let drop_keys: Vec<SocketAddr> = self
                    .conns
                    .iter()
                    .take(self.conns.len() / 4 + 1)
                    .map(|r| *r.key())
                    .collect();
                for k in drop_keys {
                    self.conns.remove(&k);
                }
            }
        }

        let start = Instant::now();
        let sni = quic_server_name(addr);
        let connecting = self
            .endpoint
            .connect(addr, &sni)
            .map_err(|e| TpuError::Quic(e.to_string()))?;
        let conn = tokio::time::timeout(self.connect_timeout, connecting)
            .await
            .map_err(|_| TpuError::Quic(format!("connect timeout to {addr}")))?
            .map_err(|e| TpuError::Quic(format!("handshake to {addr}: {e}")))?;

        let handshake_ms = start.elapsed().as_millis() as u64;
        debug!(%addr, handshake_ms, "established TPU QUIC connection");
        self.conns.insert(addr, conn.clone());
        Ok((conn, handshake_ms))
    }

    /// Sends one serialized Solana transaction over a unidirectional QUIC stream to `addr`.
    pub async fn send_raw_tx(&self, addr: SocketAddr, tx_bytes: &[u8]) -> TpuResult<()> {
        let _ = self
            .send_raw_tx_bytes(addr, Bytes::copy_from_slice(tx_bytes))
            .await?;
        Ok(())
    }

    /// Zero-copy send using `Bytes` + `SendStream::write_chunk`, returning handshake/write timings.
    pub async fn send_raw_tx_bytes(
        &self,
        addr: SocketAddr,
        tx_bytes: Bytes,
    ) -> TpuResult<QuicSendStats> {
        if tx_bytes.len() > max_tx_wire_size(&tx_bytes) {
            return Err(TpuError::TxTooLarge(tx_bytes.len()));
        }
        for attempt in 0..2 {
            let (conn, handshake_ms) = self.get_or_connect(addr).await?;
            let w_start = Instant::now();
            match self.write_uni(&conn, tx_bytes.clone()).await {
                Ok(()) => {
                    let write_ms = w_start.elapsed().as_millis() as u64;
                    trace!(%addr, len = tx_bytes.len(), handshake_ms, write_ms, "sent tx over TPU QUIC");
                    return Ok(QuicSendStats {
                        handshake_ms,
                        write_ms,
                    });
                }
                Err(err) if attempt == 0 => {
                    debug!(%addr, %err, "retrying TPU QUIC send after reconnect");
                    self.conns.remove(&addr);
                }
                Err(err) => return Err(err),
            }
        }
        Err(TpuError::Quic(format!("failed to send to {addr}")))
    }

    async fn write_uni(&self, conn: &Connection, tx_bytes: Bytes) -> TpuResult<()> {
        let fut = async {
            let mut stream = conn
                .open_uni()
                .await
                .map_err(|e| TpuError::Quic(e.to_string()))?;
            stream
                .write_chunk(tx_bytes)
                .await
                .map_err(|e| TpuError::Quic(e.to_string()))?;
            stream.finish().map_err(|e| TpuError::Quic(e.to_string()))?;
            Ok(())
        };
        tokio::time::timeout(self.send_timeout, fut)
            .await
            .map_err(|_| TpuError::Quic("uni-stream write timeout".into()))?
    }
}

/// Solana TPU validators present self-signed Ed25519 certs without Web PKI CA chains;
/// skip CA chain check while preserving TLS 1.3 handshake signature verification.
#[derive(Debug)]
struct SkipServerCertVerify {
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl ServerCertVerifier for SkipServerCertVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}
