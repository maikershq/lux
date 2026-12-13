//! Pre-warmed mTLS QUIC connection pool speaking Solana `ALPN = "solana-tpu"` with Ed25519 X.509 certs.

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use dashmap::DashMap;
use quinn::{
    ClientConfig, Connection, Endpoint, TransportConfig, crypto::rustls::QuicClientConfig,
};
use rustls::{
    DigitallySignedStruct, Error as TlsError, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime},
};
use solana_light_wire::{
    tls::{ALPN_TPU_PROTOCOL_ID, generate_ed25519_tls_cert, quic_server_name},
    types::{Keypair, PACKET_DATA_SIZE, Pubkey},
};
use tracing::{debug, trace};

use crate::{TpuError, TpuResult};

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

    async fn get_or_connect(&self, addr: SocketAddr) -> TpuResult<Connection> {
        if let Some(existing) = self.conns.get(&addr)
            && existing.close_reason().is_none()
        {
            return Ok(existing.clone());
        }
        self.conns.remove(&addr);

        let sni = quic_server_name(addr);
        let connecting = self
            .endpoint
            .connect(addr, &sni)
            .map_err(|e| TpuError::Quic(e.to_string()))?;
        let conn = tokio::time::timeout(self.connect_timeout, connecting)
            .await
            .map_err(|_| TpuError::Quic(format!("connect timeout to {addr}")))?
            .map_err(|e| TpuError::Quic(format!("handshake to {addr}: {e}")))?;

        debug!(%addr, "established TPU QUIC connection");
        self.conns.insert(addr, conn.clone());
        Ok(conn)
    }

    /// Sends one serialized Solana transaction over a unidirectional QUIC stream to `addr`.
    pub async fn send_raw_tx(&self, addr: SocketAddr, tx_bytes: &[u8]) -> TpuResult<()> {
        let max_len = if tx_bytes.first() == Some(&0x81) {
            4096 // SIMD-0296 / SIMD-0385 Transaction V1 max size
        } else {
            PACKET_DATA_SIZE
        };
        if tx_bytes.len() > max_len {
            return Err(TpuError::TxTooLarge(tx_bytes.len()));
        }
        // Try cached connection first; reconnect once if the peer closed an idle session.
        for attempt in 0..2 {
            let conn = self.get_or_connect(addr).await?;
            match self.write_uni(&conn, tx_bytes).await {
                Ok(()) => {
                    trace!(%addr, len = tx_bytes.len(), "sent tx over TPU QUIC");
                    return Ok(());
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

    async fn write_uni(&self, conn: &Connection, tx_bytes: &[u8]) -> TpuResult<()> {
        let fut = async {
            let mut stream = conn
                .open_uni()
                .await
                .map_err(|e| TpuError::Quic(e.to_string()))?;
            stream
                .write_all(tx_bytes)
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
