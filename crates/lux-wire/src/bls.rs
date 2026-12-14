//! Alpenglow Votor BLS12-381 (min-pk) `BlockFinalizationCert` verifier, epoch-cached aggregate-PK
//! subtraction keyset, and `solana-signer-store` Base2 bitmap codec.

use blst::{
    BLST_ERROR, blst_scalar, blst_scalar_from_lendian,
    min_pk::{AggregatePublicKey, PublicKey, Signature as BlsSignature},
};
use rand::RngCore;
use serde::Serialize;

use crate::{
    WireError, WireResult,
    block_component::{BlockFinalizationCert, VotesAggregate},
    types::Hash,
};

/// IETF BLS12-381 G2 POP ciphersuite DST matching `solana-bls-signatures/src/hash.rs`.
pub const ALPENGLOW_BLS_DST: &[u8] = b"BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_POP_";

/// One validator entry from Agave v4.5 `getVatActiveSetRankMap`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlsValidatorEntry {
    pub rank: usize,
    pub stake: u64,
    pub bls_pubkey_compressed: [u8; 48],
}

/// Alpenglow finalization path proven by a `BlockFinalizationCert`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum FinalizationKind {
    /// Single `FinalizeFast` certificate over `Notar` payload (`>= 80%` epoch stake).
    Fast,
    /// Dual `Notarize` (`>= 60%`) + `Finalize` (`>= 60%`) certificates.
    Slow,
}

/// Cryptographic verification summary returned by `FinalityCertVerifier::verify_cert`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CertVerificationReport {
    pub slot: u64,
    pub block_id: Hash,
    pub kind: FinalizationKind,
    pub final_signers: usize,
    pub final_stake: u64,
    pub final_stake_pct: f64,
    pub notar_signers: Option<usize>,
    pub notar_stake: Option<u64>,
    pub notar_stake_pct: Option<f64>,
    pub total_stake: u64,
}

/// Extensible consensus-finality certificate verifier seam (BLS12-381 today, Quantumglow PQ later).
pub trait FinalityCertVerifier: Send + Sync {
    fn verify_cert(
        &self,
        cert: &BlockFinalizationCert,
        shred_version: u16,
    ) -> WireResult<CertVerificationReport>;
}

struct ValidatedValidator {
    pk: PublicKey,
    stake: u64,
}

/// Epoch-cached, pre-decompressed and subgroup-validated BLS12-381 validator keyset.
///
/// Precomputes `epoch_agg_pk` once per epoch so majority Alpenglow certificates (`>= 60-80%` stake)
/// aggregate only non-signers and subtract (`epoch_agg_pk - non_signers`), cutting G1 ops ~4-10x
/// with zero per-block decompression or subgroup validation.
pub struct EpochBlsKeyset {
    epoch: u64,
    total_stake: u64,
    by_rank: Vec<Option<ValidatedValidator>>,
    present_ranks: Vec<usize>,
    epoch_agg_pk: AggregatePublicKey,
}

impl EpochBlsKeyset {
    pub fn new(epoch: u64, total_stake: u64, validators: &[BlsValidatorEntry]) -> WireResult<Self> {
        if total_stake == 0 || validators.is_empty() {
            return Err(WireError::InvalidShred(
                "empty validator rank map or zero total stake".into(),
            ));
        }
        let max_rank = validators.iter().map(|v| v.rank).max().unwrap_or(0);
        let mut by_rank: Vec<Option<ValidatedValidator>> = (0..=max_rank).map(|_| None).collect();
        let mut present_ranks = Vec::with_capacity(validators.len());
        let mut epoch_agg: Option<AggregatePublicKey> = None;

        for v in validators {
            let pk = PublicKey::from_bytes(&v.bls_pubkey_compressed)
                .map_err(|_| WireError::InvalidSignature)?;
            pk.validate().map_err(|_| WireError::InvalidSignature)?;
            match epoch_agg.as_mut() {
                Some(agg) => agg
                    .add_public_key(&pk, false)
                    .map_err(|_| WireError::InvalidSignature)?,
                None => epoch_agg = Some(AggregatePublicKey::from_public_key(&pk)),
            }
            if by_rank[v.rank].is_none() {
                present_ranks.push(v.rank);
            }
            by_rank[v.rank] = Some(ValidatedValidator { pk, stake: v.stake });
        }
        present_ranks.sort_unstable();
        let epoch_agg_pk =
            epoch_agg.ok_or_else(|| WireError::InvalidShred("empty validator rank map".into()))?;

        Ok(Self {
            epoch,
            total_stake,
            by_rank,
            present_ranks,
            epoch_agg_pk,
        })
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn total_stake(&self) -> u64 {
        self.total_stake
    }

    /// Aggregates signer pubkeys and sums stake, using `epoch_agg_pk - non_signers` when majority signs.
    fn aggregate_for_bitmap(
        &self,
        bitmap: &[u8],
        min_stake_pct: u64,
    ) -> WireResult<(PublicKey, usize, u64)> {
        let ranks = decode_base2_bitmap(bitmap, self.by_rank.len())?;
        if ranks.is_empty() {
            return Err(WireError::InvalidShred(
                "certificate signer bitmap is empty".into(),
            ));
        }
        let mut signed_mask = vec![false; self.by_rank.len()];
        let mut stake_sum: u128 = 0;
        for &rank in &ranks {
            let entry = self
                .by_rank
                .get(rank)
                .and_then(|o| o.as_ref())
                .ok_or_else(|| WireError::InvalidShred(format!("missing validator rank {rank}")))?;
            signed_mask[rank] = true;
            stake_sum = stake_sum.saturating_add(u128::from(entry.stake));
        }

        let required = u128::from(self.total_stake).saturating_mul(u128::from(min_stake_pct));
        if stake_sum.saturating_mul(100) < required {
            return Err(WireError::InvalidShred(format!(
                "insufficient certificate stake: {:.2}% < {min_stake_pct}%",
                pct(stake_sum.min(u128::from(u64::MAX)) as u64, self.total_stake)
            )));
        }

        let agg_pk = if ranks.len() == self.present_ranks.len() {
            self.epoch_agg_pk.to_public_key()
        } else if ranks.len() * 2 > self.present_ranks.len() {
            let mut non_agg: Option<AggregatePublicKey> = None;
            for &rank in &self.present_ranks {
                if !signed_mask[rank]
                    && let Some(entry) = self.by_rank[rank].as_ref()
                {
                    match non_agg.as_mut() {
                        Some(a) => a
                            .add_public_key(&entry.pk, false)
                            .map_err(|_| WireError::InvalidSignature)?,
                        None => non_agg = Some(AggregatePublicKey::from_public_key(&entry.pk)),
                    }
                }
            }
            let mut combined = self.epoch_agg_pk;
            if let Some(non) = non_agg {
                combined.sub_aggregate(&non);
            }
            combined.to_public_key()
        } else {
            let mut direct: Option<AggregatePublicKey> = None;
            for &rank in &ranks {
                if let Some(entry) = self.by_rank[rank].as_ref() {
                    match direct.as_mut() {
                        Some(a) => a
                            .add_public_key(&entry.pk, false)
                            .map_err(|_| WireError::InvalidSignature)?,
                        None => direct = Some(AggregatePublicKey::from_public_key(&entry.pk)),
                    }
                }
            }
            direct.ok_or(WireError::InvalidSignature)?.to_public_key()
        };

        Ok((
            agg_pk,
            ranks.len(),
            stake_sum.min(u128::from(u64::MAX)) as u64,
        ))
    }
}

impl FinalityCertVerifier for EpochBlsKeyset {
    fn verify_cert(
        &self,
        cert: &BlockFinalizationCert,
        shred_version: u16,
    ) -> WireResult<CertVerificationReport> {
        let notar_payload = vote_payload_notar(cert.slot, cert.block_id, shred_version);
        if let Some(ref notar_agg) = cert.notar_aggregate {
            let finalize_payload = vote_payload_finalize(cert.slot, shred_version);
            let (notar_pk, notar_signers, notar_stake) =
                self.aggregate_for_bitmap(&notar_agg.bitmap, 60)?;
            let (final_pk, final_signers, final_stake) =
                self.aggregate_for_bitmap(&cert.final_aggregate.bitmap, 60)?;

            let notar_sig = decode_bls_sig(notar_agg)?;
            let final_sig = decode_bls_sig(&cert.final_aggregate)?;
            // Shared final exponentiation over both Slow certificates with 64-bit random scalars.
            let rands = [random_blst_scalar(), random_blst_scalar()];
            let res = BlsSignature::verify_multiple_aggregate_signatures(
                &[&notar_payload, &finalize_payload],
                ALPENGLOW_BLS_DST,
                &[&notar_pk, &final_pk],
                false,
                &[&notar_sig, &final_sig],
                true,
                &rands,
                64,
            );
            if res != BLST_ERROR::BLST_SUCCESS {
                return Err(WireError::InvalidSignature);
            }
            Ok(CertVerificationReport {
                slot: cert.slot,
                block_id: cert.block_id,
                kind: FinalizationKind::Slow,
                final_signers,
                final_stake,
                final_stake_pct: pct(final_stake, self.total_stake),
                notar_signers: Some(notar_signers),
                notar_stake: Some(notar_stake),
                notar_stake_pct: Some(pct(notar_stake, self.total_stake)),
                total_stake: self.total_stake,
            })
        } else {
            let (final_pk, final_signers, final_stake) =
                self.aggregate_for_bitmap(&cert.final_aggregate.bitmap, 80)?;
            let sig = decode_bls_sig(&cert.final_aggregate)?;
            let res = sig.fast_aggregate_verify_pre_aggregated(
                true,
                &notar_payload,
                ALPENGLOW_BLS_DST,
                &final_pk,
            );
            if res != BLST_ERROR::BLST_SUCCESS {
                return Err(WireError::InvalidSignature);
            }
            Ok(CertVerificationReport {
                slot: cert.slot,
                block_id: cert.block_id,
                kind: FinalizationKind::Fast,
                final_signers,
                final_stake,
                final_stake_pct: pct(final_stake, self.total_stake),
                notar_signers: None,
                notar_stake: None,
                notar_stake_pct: None,
                total_stake: self.total_stake,
            })
        }
    }
}

fn decode_bls_sig(agg: &VotesAggregate) -> WireResult<BlsSignature> {
    BlsSignature::from_bytes(&agg.signature_compressed).map_err(|_| WireError::InvalidSignature)
}

fn random_blst_scalar() -> blst_scalar {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes[..8]);
    if bytes[..8].iter().all(|&b| b == 0) {
        bytes[0] = 1;
    }
    let mut out = blst_scalar::default();
    // SAFETY: `bytes` is a valid 32-byte little-endian buffer and `out` is properly aligned.
    unsafe {
        blst_scalar_from_lendian(&mut out, bytes.as_ptr());
    }
    out
}

/// Encodes `VotePayloadToSign::Notar` (`[0x01] || slot LE || block_id || shred_version LE`).
pub fn vote_payload_notar(slot: u64, block_id: Hash, shred_version: u16) -> [u8; 43] {
    let mut out = [0u8; 43];
    out[0] = 1;
    out[1..9].copy_from_slice(&slot.to_le_bytes());
    out[9..41].copy_from_slice(block_id.as_bytes());
    out[41..43].copy_from_slice(&shred_version.to_le_bytes());
    out
}

/// Encodes `VotePayloadToSign::Finalize` (`[0x02] || slot LE || shred_version LE`).
pub fn vote_payload_finalize(slot: u64, shred_version: u16) -> [u8; 11] {
    let mut out = [0u8; 11];
    out[0] = 2;
    out[1..9].copy_from_slice(&slot.to_le_bytes());
    out[9..11].copy_from_slice(&shred_version.to_le_bytes());
    out
}

/// Decodes a `solana-signer-store` Base2 bitmap (`0x00 || total_bits: u16 LE || Lsb0 bytes`)
/// into sorted signer rank indices.
pub fn decode_base2_bitmap(bytes: &[u8], max_validators: usize) -> WireResult<Vec<usize>> {
    if bytes.len() < 3 {
        return Err(WireError::InvalidShred("signer bitmap too short".into()));
    }
    if bytes[0] != 0 {
        return Err(WireError::InvalidShred(format!(
            "unsupported signer bitmap version {} (expected Base2 = 0)",
            bytes[0]
        )));
    }
    let total_bits = usize::from(u16::from_le_bytes([bytes[1], bytes[2]]));
    if total_bits > max_validators {
        return Err(WireError::InvalidShred(format!(
            "signer bitmap bits {total_bits} exceed active set size {max_validators}"
        )));
    }
    let data = &bytes[3..];
    let expected_bytes = total_bits.div_ceil(8);
    if data.len() != expected_bytes {
        return Err(WireError::InvalidShred(format!(
            "signer bitmap length {} != expected {expected_bytes}",
            data.len()
        )));
    }
    let rem = total_bits % 8;
    if rem != 0
        && let Some(&last) = data.last()
        && (last >> rem) != 0
    {
        return Err(WireError::InvalidShred(
            "signer bitmap has non-zero trailing padding bits".into(),
        ));
    }

    let mut ranks = Vec::new();
    for bit in 0..total_bits {
        if (data[bit / 8] >> (bit % 8)) & 1 == 1 {
            ranks.push(bit);
        }
    }
    Ok(ranks)
}

/// Encodes signer rank indices into `solana-signer-store` Base2 format (`Lsb0`, used in tests).
pub fn encode_base2_bitmap(ranks: &[usize], total_bits: usize) -> Vec<u8> {
    let mut data = vec![0u8; total_bits.div_ceil(8)];
    for &rank in ranks {
        if rank < total_bits {
            data[rank / 8] |= 1u8 << (rank % 8);
        }
    }
    let mut out = Vec::with_capacity(3 + data.len());
    out.push(0u8);
    out.extend_from_slice(&(total_bits as u16).to_le_bytes());
    out.extend_from_slice(&data);
    out
}

/// Cryptographically verifies an Alpenglow `BlockFinalizationCert` against an epoch validator
/// BLS rank map (`getVatActiveSetRankMap`) using BLS12-381 `min_pk` pairing checks.
pub fn verify_block_finalization_cert(
    cert: &BlockFinalizationCert,
    shred_version: u16,
    total_stake: u64,
    validators: &[BlsValidatorEntry],
) -> WireResult<CertVerificationReport> {
    EpochBlsKeyset::new(0, total_stake, validators)?.verify_cert(cert, shred_version)
}

fn pct(part: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        ((part as f64 / total as f64) * 10_000.0).round() / 100.0
    }
}
