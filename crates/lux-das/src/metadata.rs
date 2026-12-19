//! Token Metadata's Borsh prefix through collection. Ignore later extensions and padding.
use lux_wire::types::Pubkey;
use serde_json::{Value, json};

use crate::Error;

const METADATA_V1: u8 = 4;
const MAX_CREATORS: usize = 5;

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        let (bytes, rest) = self.0.split_at_checked(n).ok_or(Error::Malformed)?;
        self.0 = rest;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }

    fn flag(&mut self) -> Result<bool, Error> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Malformed),
        }
    }

    // Older layouts can end before a new Option tag, never inside its payload.
    fn has_extension(&mut self) -> Result<bool, Error> {
        Ok(!self.0.is_empty() && self.flag()?)
    }

    fn key(&mut self) -> Result<Pubkey, Error> {
        Pubkey::from_slice(self.take(32)?).map_err(|_| Error::Malformed)
    }

    fn length(&mut self, max: usize) -> Result<usize, Error> {
        let bytes = self.take(4)?.try_into().map_err(|_| Error::Malformed)?;
        let len = u32::from_le_bytes(bytes) as usize;
        if len > max {
            return Err(Error::Malformed);
        }
        Ok(len)
    }

    fn string(&mut self, max: usize) -> Result<&'a str, Error> {
        let len = self.length(max)?;
        let text = std::str::from_utf8(self.take(len)?).map_err(|_| Error::Malformed)?;
        Ok(text.trim_end_matches('\0'))
    }

    fn creators(&mut self) -> Result<Vec<Value>, Error> {
        if !self.flag()? {
            return Ok(Vec::new());
        }
        let count = self.length(MAX_CREATORS)?;
        let mut creators = Vec::with_capacity(count);
        for _ in 0..count {
            let address = self.key()?;
            let verified = self.flag()?;
            let share = self.byte()?;
            if share > 100 {
                return Err(Error::Malformed);
            }
            creators.push(json!({"address":address,"verified":verified,"share":share}));
        }
        Ok(creators)
    }
}

/// Caller checks the PDA, account program, mint supply and holder separately.
pub(super) fn decode(mint: Pubkey, bytes: &[u8]) -> Result<Option<Value>, Error> {
    let mut c = Cursor(bytes);
    if c.byte()? != METADATA_V1 {
        return Err(Error::Malformed);
    }
    let authority = c.key()?;
    if c.key()? != mint {
        return Err(Error::Malformed);
    }
    let name = c.string(32)?;
    let symbol = c.string(10)?;
    let uri = c.string(200)?;
    let fee = u16::from_le_bytes(c.take(2)?.try_into().map_err(|_| Error::Malformed)?);
    if fee > 10_000 {
        return Err(Error::Malformed);
    }
    let creators = c.creators()?;
    let sold = c.flag()?;
    let mutable = c.flag()?;
    if c.has_extension()? {
        c.byte()?; // edition nonce
    }
    let mut metadata = json!({"name":name,"symbol":symbol});
    let mut interface = "V1_NFT";
    if c.has_extension()? {
        let (kind, standard) = match c.byte()? {
            0 => ("V1_NFT", "NonFungible"),
            3 => ("V1_NFT", "NonFungibleEdition"),
            4 => ("ProgrammableNFT", "ProgrammableNonFungible"),
            5 => ("ProgrammableNFT", "ProgrammableNonFungibleEdition"),
            _ => return Ok(None),
        };
        interface = kind;
        metadata["token_standard"] = json!(standard);
    }
    let mut grouping = Vec::new();
    if c.has_extension()? {
        let verified = c.flag()?;
        let key = c.key()?;
        if verified {
            grouping.push(json!({"group_key":"collection","group_value":key}));
        }
    }
    Ok(Some(json!({
        "id":mint, "interface":interface, "mutable":mutable,
        "content":{"json_uri":uri,"metadata":metadata},
        "authorities":[{"address":authority,"scopes":["full"]}],
        "royalty":{"royalty_model":"creators","basis_points":fee,
                   "percent":f64::from(fee) / 10_000.0,"primary_sale_happened":sold},
        "creators":creators,"grouping":grouping,"compression":{"compressed":false}
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINT: Pubkey = Pubkey([7; 32]);
    const AUTHORITY: Pubkey = Pubkey([8; 32]);
    const COLLECTION: Pubkey = Pubkey([9; 32]);

    fn legacy(fields: [&str; 3]) -> Vec<u8> {
        let mut bytes = vec![4];
        bytes.extend(AUTHORITY.0);
        bytes.extend(MINT.0);
        for field in fields {
            bytes.extend((field.len() as u32).to_le_bytes());
            bytes.extend(field.as_bytes());
        }
        bytes.extend(420_u16.to_le_bytes());
        bytes.extend([0, 0, 1]); // no creators, primary sale, mutable
        bytes
    }

    fn programmable() -> Vec<u8> {
        let mut bytes = legacy(["Mad Lads #1\0\0", "MAD\0", "ipfs://asset\0"]);
        bytes.truncate(bytes.len() - 3);
        bytes.push(1);
        bytes.extend(2_u32.to_le_bytes());
        bytes.extend([3; 32]);
        bytes.extend([0, 25]);
        bytes.extend(AUTHORITY.0);
        bytes.extend([1, 75]);
        bytes.extend([1, 1, 1, 251, 1, 4, 1, 1]);
        bytes.extend(COLLECTION.0);
        bytes
    }

    #[test]
    fn projects_padded_programmable_metadata_and_only_verified_groups() {
        let mut bytes = programmable();
        bytes.extend([0; 96]); // unused extensions and allocation padding
        let asset = decode(MINT, &bytes).unwrap().unwrap();
        assert_eq!(asset["id"], json!(MINT));
        assert_eq!(asset["interface"], "ProgrammableNFT");
        assert_eq!(asset["content"]["json_uri"], "ipfs://asset");
        assert_eq!(asset["content"]["metadata"]["name"], "Mad Lads #1");
        assert_eq!(asset["content"]["metadata"]["symbol"], "MAD");
        assert_eq!(
            asset["content"]["metadata"]["token_standard"],
            "ProgrammableNonFungible"
        );
        assert_eq!(asset["authorities"][0]["address"], json!(AUTHORITY));
        assert_eq!(asset["creators"][0]["verified"], false);
        assert_eq!(
            asset["creators"][1],
            json!({"address":AUTHORITY,"verified":true,"share":75})
        );
        assert_eq!(asset["royalty"]["basis_points"], 420);
        assert_eq!(asset["royalty"]["percent"], 0.042);
        assert_eq!(asset["royalty"]["primary_sale_happened"], true);
        assert_eq!(asset["mutable"], true);
        assert_eq!(asset["compression"]["compressed"], false);
        assert_eq!(
            asset["grouping"],
            json!([{"group_key":"collection","group_value":COLLECTION}])
        );

        let mut bytes = programmable();
        let verified = bytes.len() - 33;
        bytes[verified] = 0;
        assert_eq!(
            decode(MINT, &bytes).unwrap().unwrap()["grouping"],
            json!([])
        );
        bytes[verified] = 2;
        assert!(matches!(decode(MINT, &bytes), Err(Error::Malformed)));
    }

    #[test]
    fn accepts_missing_historical_extensions_and_filters_non_nfts() {
        let mut bytes = legacy(["Antique", "", ""]);
        for suffix in [&[][..], &[0], &[1, 254], &[0, 0], &[0, 0, 0]] {
            let mut record = bytes.clone();
            record.extend(suffix);
            let asset = decode(MINT, &record).unwrap().unwrap();
            assert_eq!(asset["interface"], "V1_NFT");
            assert_eq!(asset["creators"], json!([]));
            assert_eq!(asset["grouping"], json!([]));
        }
        bytes.extend([0, 1]);
        for standard in [0, 1, 2, 3, 4, 5, 6, 255] {
            bytes.push(standard);
            let asset = decode(MINT, &bytes).unwrap();
            assert_eq!(asset.is_some(), matches!(standard, 0 | 3..=5));
            bytes.pop();
        }
    }

    #[test]
    fn rejects_spoofed_mint_wrong_discriminator_and_partial_fields() {
        let mut bytes = programmable();
        assert!(matches!(decode(AUTHORITY, &bytes), Err(Error::Malformed)));
        for end in 0..bytes.len() {
            // Complete older layouts end before each appended Option tag.
            if !matches!(bytes.len() - end, 38 | 36 | 34) {
                assert!(
                    matches!(decode(MINT, &bytes[..end]), Err(Error::Malformed)),
                    "end={end}"
                );
            }
        }
        bytes[0] = 1;
        assert!(matches!(decode(MINT, &bytes), Err(Error::Malformed)));
    }

    #[test]
    fn enforces_borsh_limits_before_reading_or_allocating() {
        for (index, max) in [32, 10, 200].into_iter().enumerate() {
            let text = "a".repeat(max + 1);
            let mut fields = [""; 3];
            fields[index] = &text;
            assert!(matches!(
                decode(MINT, &legacy(fields)),
                Err(Error::Malformed)
            ));
        }
        let mut bytes = legacy(["A", "", ""]);
        bytes[69] = 255;
        assert!(matches!(decode(MINT, &bytes), Err(Error::Malformed)));
        bytes[65..69].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(decode(MINT, &bytes), Err(Error::Malformed)));

        let mut bytes = legacy(["", "", ""]);
        bytes.truncate(bytes.len() - 3);
        bytes.push(1);
        bytes.extend(6_u32.to_le_bytes());
        for i in 0..6 {
            bytes.extend([i; 32]);
            bytes.extend([1, if i == 0 { 100 } else { 0 }]);
        }
        bytes.extend([0, 0]);
        assert!(matches!(decode(MINT, &bytes), Err(Error::Malformed)));
    }
}
