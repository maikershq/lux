//! Local zero-RPC `jsonParsed` decoders for SPL Token / Token-2022 Mint and Token Account layouts.

use base64::Engine as _;
use lux_client::{AccountData, Pubkey};
use serde_json::{Value, json};

pub const SYSTEM_PROGRAM_ID: &str = "11111111111111111111111111111111";
pub const SPL_TOKEN_PROGRAM_ID: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
pub const SPL_TOKEN_2022_PROGRAM_ID: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedMint {
    pub program: &'static str,
    pub mint_authority: Option<Pubkey>,
    pub supply: u64,
    pub decimals: u8,
    pub is_initialized: bool,
    pub freeze_authority: Option<Pubkey>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedTokenAccount {
    pub program: &'static str,
    pub mint: Pubkey,
    pub owner: Pubkey,
    pub amount: u64,
    pub delegate: Option<Pubkey>,
    pub state: &'static str,
    pub is_native: Option<u64>,
    pub delegated_amount: u64,
    pub close_authority: Option<Pubkey>,
}

pub enum LocalParsed {
    /// Decoded locally (SPL Mint/Account or empty System account) into Solana's `jsonParsed` value.
    Decoded(Value),
    /// Token account decoded locally, waiting on its mint's `decimals` for `tokenAmount`.
    NeedsMintDecimals(DecodedTokenAccount),
    /// Non-SPL program with binary data; caller should forward `jsonParsed` upstream.
    FallbackUpstream,
}

fn spl_program_name(owner: &Pubkey) -> Option<&'static str> {
    let s = owner.to_string();
    if s == SPL_TOKEN_PROGRAM_ID {
        Some("spl-token")
    } else if s == SPL_TOKEN_2022_PROGRAM_ID {
        Some("spl-token-2022")
    } else {
        None
    }
}

fn read_u32_le(data: &[u8], off: usize) -> Option<u32> {
    Some(u32::from_le_bytes(data.get(off..off + 4)?.try_into().ok()?))
}

fn read_u64_le(data: &[u8], off: usize) -> Option<u64> {
    Some(u64::from_le_bytes(data.get(off..off + 8)?.try_into().ok()?))
}

fn read_pubkey(data: &[u8], off: usize) -> Option<Pubkey> {
    let bytes: [u8; 32] = data.get(off..off + 32)?.try_into().ok()?;
    Some(Pubkey::new(bytes))
}

fn read_coption_pubkey(data: &[u8], off: usize) -> Option<Option<Pubkey>> {
    match read_u32_le(data, off)? {
        0 => Some(None),
        1 => Some(Some(read_pubkey(data, off + 4)?)),
        _ => None,
    }
}

fn read_coption_u64(data: &[u8], off: usize) -> Option<Option<u64>> {
    match read_u32_le(data, off)? {
        0 => Some(None),
        1 => Some(Some(read_u64_le(data, off + 4)?)),
        _ => None,
    }
}

/// Decodes a canonical 82-byte SPL Token or Token-2022 Mint account.
pub fn decode_spl_mint(acc: &AccountData) -> Option<DecodedMint> {
    let program = spl_program_name(&acc.owner)?;
    let d = &acc.data;
    let valid_len = d.len() == 82 || (program == "spl-token-2022" && d.len() > 165 && d[165] == 1);
    if !valid_len {
        return None;
    }
    Some(DecodedMint {
        program,
        mint_authority: read_coption_pubkey(d, 0)?,
        supply: read_u64_le(d, 36)?,
        decimals: *d.get(44)?,
        is_initialized: *d.get(45)? != 0,
        freeze_authority: read_coption_pubkey(d, 46)?,
    })
}

/// Decodes a canonical 165-byte SPL Token or Token-2022 Token Account.
pub fn decode_spl_token_account(acc: &AccountData) -> Option<DecodedTokenAccount> {
    let program = spl_program_name(&acc.owner)?;
    let d = &acc.data;
    let valid_len = d.len() == 165 || (program == "spl-token-2022" && d.len() > 165 && d[165] == 2);
    if !valid_len {
        return None;
    }
    let state = match *d.get(108)? {
        0 => "uninitialized",
        1 => "initialized",
        2 => "frozen",
        _ => return None,
    };
    Some(DecodedTokenAccount {
        program,
        mint: read_pubkey(d, 0)?,
        owner: read_pubkey(d, 32)?,
        amount: read_u64_le(d, 64)?,
        delegate: read_coption_pubkey(d, 72)?,
        state,
        is_native: read_coption_u64(d, 109)?,
        delegated_amount: read_u64_le(d, 121)?,
        close_authority: read_coption_pubkey(d, 129)?,
    })
}

/// Formats `amount / 10^decimals` cleanly without scientific notation.
pub fn ui_amount_string(amount: u64, decimals: u8) -> String {
    if decimals == 0 {
        return amount.to_string();
    }
    let dec = usize::from(decimals);
    let raw = amount.to_string();
    let padded = if raw.len() <= dec {
        format!("{}{}", "0".repeat(dec + 1 - raw.len()), raw)
    } else {
        raw
    };
    let split = padded.len() - dec;
    let whole = &padded[..split];
    let frac = padded[split..].trim_end_matches('0');
    if frac.is_empty() {
        whole.to_string()
    } else {
        format!("{whole}.{frac}")
    }
}

pub fn token_amount_json(amount: u64, decimals: u8) -> Value {
    let ui_str = ui_amount_string(amount, decimals);
    let ui_num = ui_str.parse::<f64>().unwrap_or(0.0);
    json!({
        "amount": amount.to_string(),
        "decimals": decimals,
        "uiAmount": ui_num,
        "uiAmountString": ui_str,
    })
}

fn wrap_account(acc: &AccountData, data: Value) -> Value {
    json!({
        "lamports": acc.lamports,
        "owner": acc.owner.to_string(),
        "executable": acc.executable,
        "rentEpoch": acc.rent_epoch,
        "space": acc.space,
        "data": data,
    })
}

pub fn token_account_to_parsed_json(
    acc: &AccountData,
    tok: &DecodedTokenAccount,
    decimals: u8,
) -> Value {
    let mut info = serde_json::Map::new();
    info.insert("isNative".into(), json!(tok.is_native.is_some()));
    info.insert("mint".into(), json!(tok.mint.to_string()));
    info.insert("owner".into(), json!(tok.owner.to_string()));
    info.insert("state".into(), json!(tok.state));
    info.insert(
        "tokenAmount".into(),
        token_amount_json(tok.amount, decimals),
    );
    if let Some(d) = tok.delegate {
        info.insert("delegate".into(), json!(d.to_string()));
        info.insert(
            "delegatedAmount".into(),
            token_amount_json(tok.delegated_amount, decimals),
        );
    }
    if let Some(c) = tok.close_authority {
        info.insert("closeAuthority".into(), json!(c.to_string()));
    }
    if let Some(rent) = tok.is_native {
        info.insert("rentExemptReserve".into(), token_amount_json(rent, 9));
    }
    wrap_account(
        acc,
        json!({
            "parsed": { "info": Value::Object(info), "type": "account" },
            "program": tok.program,
            "space": acc.space,
        }),
    )
}

/// Attempts zero-RPC local `jsonParsed` decoding; signals upstream fallback only for complex non-SPL accounts.
pub fn try_parse_local(acc: &AccountData) -> LocalParsed {
    if let Some(m) = decode_spl_mint(acc) {
        return LocalParsed::Decoded(wrap_account(
            acc,
            json!({
                "parsed": {
                    "info": {
                        "decimals": m.decimals,
                        "freezeAuthority": m.freeze_authority.map(|p| p.to_string()),
                        "isInitialized": m.is_initialized,
                        "mintAuthority": m.mint_authority.map(|p| p.to_string()),
                        "supply": m.supply.to_string(),
                    },
                    "type": "mint",
                },
                "program": m.program,
                "space": acc.space,
            }),
        ));
    }
    if let Some(tok) = decode_spl_token_account(acc) {
        return LocalParsed::NeedsMintDecimals(tok);
    }
    if let Some(nonce) = crate::json_parsed_ext::decode_system_nonce(acc) {
        return LocalParsed::Decoded(wrap_account(acc, nonce));
    }
    if let Some(alt) = crate::json_parsed_ext::decode_address_lookup_table(acc) {
        return LocalParsed::Decoded(wrap_account(acc, alt));
    }
    if acc.data.is_empty() || acc.owner.to_string() == SYSTEM_PROGRAM_ID {
        let b64 = base64::engine::general_purpose::STANDARD.encode(&acc.data);
        return LocalParsed::Decoded(wrap_account(acc, json!([b64, "base64"])));
    }
    LocalParsed::FallbackUpstream
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_spl_mint_and_formats_ui_amount() {
        let spl: Pubkey = SPL_TOKEN_PROGRAM_ID.parse().unwrap();
        let auth = Pubkey::new([7u8; 32]);
        let mut data = vec![0u8; 82];
        data[0..4].copy_from_slice(&1u32.to_le_bytes());
        data[4..36].copy_from_slice(auth.as_bytes());
        data[36..44].copy_from_slice(&1_500_000_000u64.to_le_bytes());
        data[44] = 6;
        data[45] = 1;
        let acc = AccountData {
            lamports: 1_461_600,
            owner: spl,
            executable: false,
            rent_epoch: 0,
            space: 82,
            data,
        };
        let LocalParsed::Decoded(v) = try_parse_local(&acc) else {
            panic!("expected decoded mint");
        };
        assert_eq!(v["data"]["program"], "spl-token");
        assert_eq!(v["data"]["parsed"]["type"], "mint");
        assert_eq!(v["data"]["parsed"]["info"]["supply"], "1500000000");
        assert_eq!(v["data"]["parsed"]["info"]["decimals"], 6);
        assert_eq!(v["data"]["parsed"]["info"]["freezeAuthority"], Value::Null);
        assert_eq!(ui_amount_string(1_500_000_000, 6), "1500");
        assert_eq!(ui_amount_string(123_450, 6), "0.12345");
    }

    #[test]
    fn decodes_spl_token_account_and_flags_non_spl_for_fallback() {
        let spl: Pubkey = SPL_TOKEN_PROGRAM_ID.parse().unwrap();
        let mint = Pubkey::new([2u8; 32]);
        let owner = Pubkey::new([3u8; 32]);
        let mut data = vec![0u8; 165];
        data[0..32].copy_from_slice(mint.as_bytes());
        data[32..64].copy_from_slice(owner.as_bytes());
        data[64..72].copy_from_slice(&2_500_000u64.to_le_bytes());
        data[108] = 1;
        let acc = AccountData {
            lamports: 2_039_280,
            owner: spl,
            executable: false,
            rent_epoch: 0,
            space: 165,
            data,
        };
        let LocalParsed::NeedsMintDecimals(tok) = try_parse_local(&acc) else {
            panic!("expected token account");
        };
        let v = token_account_to_parsed_json(&acc, &tok, 6);
        assert_eq!(v["data"]["parsed"]["type"], "account");
        assert_eq!(v["data"]["parsed"]["info"]["owner"], owner.to_string());
        assert_eq!(
            v["data"]["parsed"]["info"]["tokenAmount"]["uiAmountString"],
            "2.5"
        );

        let other = AccountData {
            lamports: 100,
            owner: Pubkey::new([9u8; 32]),
            executable: false,
            rent_epoch: 0,
            space: 16,
            data: vec![1u8; 16],
        };
        assert!(matches!(
            try_parse_local(&other),
            LocalParsed::FallbackUpstream
        ));
    }
}
