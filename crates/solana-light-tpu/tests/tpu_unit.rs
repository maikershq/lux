use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use quinn::Endpoint;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use solana_light_tpu::{quic::QuicTpuPool, schedule::LeaderScheduleTracker};
use solana_light_wire::{
    tls::{ALPN_TPU_PROTOCOL_ID, extract_ed25519_pubkey_from_cert, generate_ed25519_tls_cert},
    types::Keypair,
};

#[test]
fn leader_schedule_maps_consecutive_unique_leaders() {
    let l1 = Keypair::generate().pubkey();
    let l2 = Keypair::generate().pubkey();
    let l3 = Keypair::generate().pubkey();
    let mut map = HashMap::new();
    map.insert(l1, vec![0, 1, 2, 3, 12, 13, 14, 15]);
    map.insert(l2, vec![4, 5, 6, 7]);
    map.insert(l3, vec![8, 9, 10, 11]);

    let tracker = LeaderScheduleTracker::new();
    tracker.load_schedule(0, 100, 16, &map);

    let upcoming = tracker.upcoming_leaders(101, 3);
    assert_eq!(upcoming, vec![l1, l2, l3]);
    let wrapped = tracker.upcoming_leaders(108, 2);
    assert_eq!(wrapped, vec![l3, l1]);
}

#[allow(deprecated)]
#[tokio::test]
async fn quic_tpu_pool_sends_tx_over_ed25519_mtls_with_solana_tpu_alpn() {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let server_kp = Keypair::generate();
    let (server_cert_bytes, server_key_bytes) = generate_ed25519_tls_cert(&server_kp);
    let server_cert = CertificateDer::from(server_cert_bytes);
    let server_key = PrivateKeyDer::try_from(server_key_bytes).unwrap();

    // Custom server verifier accepting any Solana Ed25519 self-signed client cert (like Agave TPU).
    let mut server_tls = rustls::ServerConfig::builder()
        .with_client_cert_verifier(Arc::new(AcceptAnyClientCert))
        .with_single_cert(vec![server_cert], server_key)
        .unwrap();
    server_tls.alpn_protocols = vec![ALPN_TPU_PROTOCOL_ID.to_vec()];

    let quic_server_cfg = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server_tls).unwrap(),
    ));
    let server_ep = Endpoint::server(
        quic_server_cfg,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    )
    .unwrap();
    let server_addr = server_ep.local_addr().unwrap();

    let client_kp = Keypair::generate();
    let expected_client_pk = client_kp.pubkey();
    let expected_payload = b"signed-solana-transaction-bytes-for-quic-test".to_vec();

    let server_task = tokio::spawn(async move {
        let incoming = server_ep.accept().await.expect("incoming quic");
        let conn = incoming.await.expect("quic handshake");
        let peer_certs = conn
            .peer_identity()
            .and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok())
            .expect("client presented Ed25519 mTLS cert");
        let peer_pk = extract_ed25519_pubkey_from_cert(peer_certs[0].as_ref()).unwrap();
        let mut recv = conn.accept_uni().await.expect("uni stream");
        let data = recv.read_to_end(2048).await.expect("read tx bytes");
        (peer_pk, data)
    });

    let pool = QuicTpuPool::new(client_kp, Duration::from_secs(3), Duration::from_secs(3)).unwrap();
    pool.send_raw_tx(server_addr, &expected_payload)
        .await
        .unwrap();

    let (seen_pk, seen_data) = server_task.await.unwrap();
    assert_eq!(seen_pk, expected_client_pk);
    assert_eq!(seen_data, expected_payload);
}

#[derive(Debug)]
struct AcceptAnyClientCert;

#[allow(deprecated)]
impl rustls::server::danger::ClientCertVerifier for AcceptAnyClientCert {
    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        Ok(rustls::server::danger::ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &rustls::crypto::ring::default_provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
