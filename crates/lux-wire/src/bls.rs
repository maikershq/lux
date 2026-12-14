//! Alpenglow Votor BLS12-381 (min-pk) `BlockFinalizationCert` verifier and `solana-signer-store` Base2 bitmap codec.

use blst::{
    BLST_ERROR,
    min_pk::{PublicKey, Signature as BlsSignature},
};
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

/// Cryptographic verification summary returned by `verify_block_finalization_cert`.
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
/// BLS rank map (`getVatActiveSetRankMap`) using BLS12-381 `min_pk` pairing checks and
/// Alpenglow's stake thresholds (`>= 80%` Fast, `>= 60%` + `>= 60%` Slow).
pub fn verify_block_finalization_cert(
    cert: &BlockFinalizationCert,
    shred_version: u16,
    total_stake: u64,
    validators: &[BlsValidatorEntry],
) -> WireResult<CertVerificationReport> {
    if total_stake == 0 || validators.is_empty() {
        return Err(WireError::InvalidShred(
            "empty validator rank map or zero total stake".into(),
        ));
    }
    let max_rank = validators.iter().map(|v| v.rank).max().unwrap_or(0);
    let mut by_rank: Vec<Option<&BlsValidatorEntry>> = vec![None; max_rank + 1];
    for v in validators {
        by_rank[v.rank] = Some(v);
    }

    let notar_payload = vote_payload_notar(cert.slot, cert.block_id, shred_version);
    if let Some(ref notar_agg) = cert.notar_aggregate {
        let finalize_payload = vote_payload_finalize(cert.slot, shred_version);
        let (notar_signers, notar_stake) =
            verify_votes_aggregate(notar_agg, &notar_payload, 60, total_stake, &by_rank)?;
        let (final_signers, final_stake) = verify_votes_aggregate(
            &cert.final_aggregate,
            &finalize_payload,
            60,
            total_stake,
            &by_rank,
        )?;
        Ok(CertVerificationReport {
            slot: cert.slot,
            block_id: cert.block_id,
            kind: FinalizationKind::Slow,
            final_signers,
            final_stake,
            final_stake_pct: pct(final_stake, total_stake),
            notar_signers: Some(notar_signers),
            notar_stake: Some(notar_stake),
            notar_stake_pct: Some(pct(notar_stake, total_stake)),
            total_stake,
        })
    } else {
        let (final_signers, final_stake) = verify_votes_aggregate(
            &cert.final_aggregate,
            &notar_payload,
            80,
            total_stake,
            &by_rank,
        )?;
        Ok(CertVerificationReport {
            slot: cert.slot,
            block_id: cert.block_id,
            kind: FinalizationKind::Fast,
            final_signers,
            final_stake,
            final_stake_pct: pct(final_stake, total_stake),
            notar_signers: None,
            notar_stake: None,
            notar_stake_pct: None,
            total_stake,
        })
    }
}

fn verify_votes_aggregate(
    agg: &VotesAggregate,
    payload: &[u8],
    min_stake_pct: u64,
    total_stake: u64,
    by_rank: &[Option<&BlsValidatorEntry>],
) -> WireResult<(usize, u64)> {
    let ranks = decode_base2_bitmap(&agg.bitmap, by_rank.len())?;
    if ranks.is_empty() {
        return Err(WireError::InvalidShred(
            "certificate signer bitmap is empty".into(),
        ));
    }

    let mut pks = Vec::with_capacity(ranks.len());
    let mut stake_sum: u128 = 0;
    for rank in ranks {
        let entry = by_rank
            .get(rank)
            .and_then(|o| *o)
            .ok_or_else(|| WireError::InvalidShred(format!("missing validator rank {rank}")))?;
        let pk = PublicKey::from_bytes(&entry.bls_pubkey_compressed)
            .map_err(|_| WireError::InvalidSignature)?;
        pk.validate().map_err(|_| WireError::InvalidSignature)?;
        pks.push(pk);
        stake_sum = stake_sum.saturating_add(u128::from(entry.stake));
    }

    let required = u128::from(total_stake).saturating_mul(u128::from(min_stake_pct));
    if stake_sum.saturating_mul(100) < required {
        return Err(WireError::InvalidShred(format!(
            "insufficient certificate stake: {:.2}% < {min_stake_pct}%",
            pct(stake_sum.min(u128::from(u64::MAX)) as u64, total_stake)
        )));
    }

    let sig = BlsSignature::from_bytes(&agg.signature_compressed)
        .map_err(|_| WireError::InvalidSignature)?;
    let pk_refs: Vec<&PublicKey> = pks.iter().collect();
    let res = sig.fast_aggregate_verify(true, payload, ALPENGLOW_BLS_DST, &pk_refs);
    if res != BLST_ERROR::BLST_SUCCESS {
        return Err(WireError::InvalidSignature);
    }

    Ok((pks.len(), stake_sum.min(u128::from(u64::MAX)) as u64))
}

fn pct(part: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        ((part as f64 / total as f64) * 10_000.0).round() / 100.0
    }
}
