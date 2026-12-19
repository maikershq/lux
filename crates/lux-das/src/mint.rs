//! Optional hints from Bubblegum instructions. Only a leaf commitment can establish a group.
use lux_wire::types::Pubkey;
use serde_json::{Value, json};

use crate::{collection::matches_v1, key, proof::hash};

// Anchor discriminators for mint_v1, mint_to_collection_v1 and mint_v2.
const MINT: [u8; 8] = [145, 98, 192, 118, 184, 147, 118, 104];
const TO_COLLECTION: [u8; 8] = [153, 18, 178, 47, 197, 158, 86, 15];
const MINT_V2: [u8; 8] = [120, 121, 23, 146, 173, 110, 199, 205];

struct Args<'a>(&'a [u8]);

impl<'a> Args<'a> {
    fn byte(&mut self) -> Option<u8> {
        self.0.split_off_first().copied()
    }

    fn flag(&mut self) -> Option<bool> {
        match self.byte()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    fn length(&mut self) -> Option<usize> {
        Some(u32::from_le_bytes(self.0.split_off(..4)?.try_into().ok()?) as usize)
    }

    fn text(&mut self, max: usize) -> Option<&'a str> {
        let n = self.length()?;
        if n > max {
            return None;
        }
        std::str::from_utf8(self.0.split_off(..n)?).ok()
    }

    fn address(&mut self) -> Option<Pubkey> {
        Pubkey::from_slice(self.0.split_off(..32)?).ok()
    }

    fn creators(&mut self, keep: bool) -> Option<Vec<Value>> {
        let n = self.length()?;
        if n > 16 {
            return None;
        }
        let mut creators = Vec::new();
        for _ in 0..n {
            let address = self.address()?;
            let verified = self.flag()?;
            let share = self.byte()?;
            if share > 100 {
                return None;
            }
            if keep {
                creators.push(json!({"address":address,"verified":verified,"share":share}));
            }
        }
        Some(creators)
    }
}

// Outer None means malformed or unsupported. A valid mint can omit the collection.
fn mint(a: &mut Value, mut args: Args, v2: bool) -> Option<Option<Pubkey>> {
    let name = args.text(256)?;
    let symbol = args.text(64)?;
    let uri = args.text(2048)?;
    let fee = u16::from_le_bytes([args.byte()?, args.byte()?]);
    let sold = args.flag()?;
    let mutable = args.flag()?;
    let edition = if !v2 && args.flag()? {
        Some(args.byte()?)
    } else {
        None
    };
    if fee > 10_000 || (args.flag()? && args.byte()? != 0) {
        return None; // Unsupported token standard.
    }
    let (collection, creators) = if v2 {
        let creators = args.creators(false)?;
        let collection = if args.flag()? {
            Some(args.address()?)
        } else {
            None
        };
        if args.flag()? {
            let n = args.length()?;
            args.0.split_off(..n)?;
        }
        if args.flag()? && args.byte()? > 2 {
            return None; // Unknown asset data schema.
        }
        (collection, creators)
    } else {
        let collection = if args.flag()? {
            args.flag()?; // mint_to_collection_v1 can verify this during execution.
            Some(args.address()?)
        } else {
            None
        };
        if args.flag()? || args.byte()? != 0 {
            return None; // matches_v1 supports no uses and the original token program.
        }
        (collection, args.creators(collection.is_some())?)
    };
    if !args.0.is_empty() {
        return None;
    }
    a["content"] = json!({"metadata":{"name":name,"symbol":symbol},"json_uri":uri});
    if !v2 && collection.is_some() {
        a["royalty"] = json!({"basis_points":fee,"primary_sale_happened":sold});
        a["mutable"] = json!(mutable);
        a["supply"] = json!({"edition_nonce":edition});
        a["creators"] = Value::Array(creators);
    }
    Some(collection)
}

pub(super) fn enrich(a: &mut Value, instruction: &[u8], accounts: &[Pubkey]) {
    let Some((tag, bytes)) = instruction.split_first_chunk::<8>() else {
        return;
    };
    let v2 = match a["interface"].as_str() {
        Some("MplBubblegumV2") => true,
        Some("V1_NFT" | "V1_PRINT" | "V2_NFT") => false,
        _ => return,
    };
    let candidate = match *tag {
        MINT | TO_COLLECTION if !v2 => mint(a, Args(bytes), false),
        MINT_V2 if v2 => mint(a, Args(bytes), true),
        MINT | TO_COLLECTION | MINT_V2 => None,
        _ => Some(None),
    };
    let Some(candidate) = candidate else { return };
    let compression = &a["compression"];
    let checked = if v2 {
        let Ok(expected) = key(&compression["collection_hash"]) else {
            return;
        };
        // A transfer can still supply the collection account. The zero key means no group.
        candidate
            .into_iter()
            .chain(accounts.iter().copied())
            .find(|k| k.0 != [0; 32] && hash(&[&k.0]) == expected)
    } else {
        candidate.filter(|&k| key(&compression["data_hash"]).is_ok_and(|d| matches_v1(a, k, d)))
    };
    if let Some(k) = checked {
        a["grouping"] = json!([{"group_key":"collection","group_value":k,"verified":true}]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::STANDARD};

    fn asset() -> Value {
        json!({"interface":"V1_NFT","grouping":[], "content":{"metadata":{}},
            "compression":{"data_hash":"FnBn27Agva72pRwHQrviCFWNGk6fmqDdUZmKWmJT3tGs"}})
    }

    #[test]
    fn collection_mint_uses_the_verified_post_mint_encoding() {
        // Finalized mainnet mint_to_collection_v1 instruction and emitted data hash.
        let ix = STANDARD
            .decode(concat!(
                "mRKyL8WeVg8JAAAAUGluZWFwcGxlBgAAAFBJTkVBUEMAAABodHRwczovL2lwZnMu",
                "aW8vaXBmcy9RbVg5dkh2THFLZERyeUgxUVRycjNtajI0WFk5TlVhd0VtNzM2dHJV",
                "UG0xeUFopAEAAQABAAEAFXD0yXfTn5bFRqgnaWd9ZllMeIo2wN+uJvCGdTdH+4o",
                "AAAEAAABhWza0iOwgbEChX0Mw8KnWuxGm2qRQj6d0Syda3op/qQBk"
            ))
            .unwrap();
        let mut a = asset();
        for n in 0..ix.len() {
            enrich(&mut a, &ix[..n], &[]);
            assert_eq!(a, asset());
        }
        enrich(&mut a, &ix, &[]);
        assert_eq!(a["content"]["metadata"]["name"], "Pineapple");
        assert_eq!(
            a["grouping"][0]["group_value"],
            "2ShTiknVjVvpx9SmkYumTbKHgTh6m1NKFimij3sVwN8H"
        );
        let mut changed = asset();
        changed["compression"]["data_hash"] = json!(Pubkey([4; 32]));
        enrich(&mut changed, &ix, &[]);
        assert_eq!(changed["grouping"], json!([]));
    }

    #[test]
    fn v2_collection_must_match_and_cannot_be_the_empty_key() {
        let mut a = asset();
        a["interface"] = json!("MplBubblegumV2");
        let ix = STANDARD
            .decode(concat!(
                "eHkXkq1ux80MAAAAVGVzdCBjTkZUIFYyBAAAAFRTVDIeAAAAaHR0cHM6Ly9leGFt",
                "cGxlLmNvbS9jbmZ0Mi5qc29uAAAAAQEAAAAAAAAAAA=="
            ))
            .unwrap();
        let empty = Pubkey([0; 32]);
        let collection = Pubkey([9; 32]);
        a["compression"]["collection_hash"] = json!(hash(&[&empty.0]));
        enrich(&mut a, &ix, &[empty, collection]);
        assert_eq!(a["content"]["metadata"]["symbol"], "TST2");
        assert_eq!(a["content"]["json_uri"], "https://example.com/cnft2.json");
        assert_eq!(a["grouping"], json!([]));
        a["compression"]["collection_hash"] = json!(hash(&[&collection.0]));
        enrich(&mut a, &[0; 8], &[empty]);
        assert_eq!(a["grouping"], json!([]));
        enrich(&mut a, &[0; 8], &[empty, collection]);
        assert_eq!(a["grouping"][0]["group_value"], json!(collection));
    }
}
