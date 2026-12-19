//! Decode the stable Borsh prefix only. Plugin data and off-chain JSON are outside this projection.
use base64::{Engine, engine::general_purpose::STANDARD};
use lux_wire::types::Pubkey;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::Error;

pub const PROGRAM: &str = "CoREENxT6tW1HoK8ypY1SxRMZTcVPm7R94rH4PZNhX7d";
pub const PREFIX: usize = 2048;

#[derive(Deserialize)]
pub struct Account {
    pub owner: String,
    pub executable: bool,
    #[serde(default)]
    pub space: Option<usize>,
    data: (String, String),
}

impl Account {
    pub fn bytes(&self, cap: usize) -> Result<Vec<u8>, Error> {
        if self.executable || self.data.1 != "base64" || self.data.0.len() > cap.div_ceil(3) * 4 {
            return Err(Error::Malformed);
        }
        let bytes = STANDARD
            .decode(&self.data.0)
            .map_err(|_| Error::Malformed)?;
        if bytes.len() > cap {
            return Err(Error::Malformed);
        }
        Ok(bytes)
    }
}

#[derive(Debug)]
pub enum Record {
    Asset {
        owner: Pubkey,
        collection: Option<Pubkey>,
        value: Value,
    },
    Collection {
        size: u32,
        value: Value,
    },
}

impl Record {
    pub fn json(self) -> Value {
        match self {
            Self::Asset { value, .. } | Self::Collection { value, .. } => value,
        }
    }
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        let (data, rest) = self.0.split_at_checked(n).ok_or(Error::Malformed)?;
        self.0 = rest;
        Ok(data)
    }

    fn key(&mut self) -> Result<Pubkey, Error> {
        Pubkey::from_slice(self.take(32)?).map_err(|_| Error::Malformed)
    }

    fn number(&mut self) -> Result<u32, Error> {
        let bytes = self.take(4)?.try_into().map_err(|_| Error::Malformed)?;
        Ok(u32::from_le_bytes(bytes))
    }

    fn string(&mut self) -> Result<&'a str, Error> {
        let len = self.number()? as usize;
        std::str::from_utf8(self.take(len)?).map_err(|_| Error::Malformed)
    }
}

pub fn decode(id: Pubkey, account: Option<Account>) -> Result<Option<Record>, Error> {
    let Some(a) = account else { return Ok(None) };
    if a.owner != PROGRAM || a.executable {
        return Ok(None);
    }
    let bytes = a.bytes(PREFIX)?;
    let mut c = Cursor(&bytes);
    let kind = c.take(1)?[0];
    if !matches!(kind, 1 | 5) {
        return Ok(None);
    }
    let first = c.key()?;
    let collection = if kind == 1 {
        match c.take(1)?[0] {
            0 => None,
            1 => {
                c.key()?;
                None
            }
            2 => Some(c.key()?),
            _ => return Err(Error::Malformed),
        }
    } else {
        None
    };
    let name = c.string()?;
    let uri = c.string()?;
    let content = json!({"json_uri":uri,"metadata":{"name":name}});
    if kind == 5 {
        let minted = c.number()?;
        let size = c.number()?;
        let value = json!({"id":id,"interface":"MplCoreCollection","content":content,
            "authorities":[{"address":first,"scopes":["full"]}],
            "mpl_core_info":{"num_minted":minted,"current_size":size}});
        return Ok(Some(Record::Collection { size, value }));
    }
    match c.take(1)?[0] {
        0 => (),
        1 => {
            c.take(8)?;
        }
        _ => return Err(Error::Malformed),
    }
    let groups: Vec<_> = collection
        .into_iter()
        .map(|key| json!({"group_key":"collection","group_value":key}))
        .collect();
    let value = json!({"id":id,"interface":"MplCoreAsset","content":content,
        "ownership":{"owner":first,"ownership_model":"single"},
        "grouping":groups,"compression":{"compressed":false}});
    Ok(Some(Record::Asset {
        owner: first,
        collection,
        value,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Finalized mainnet slot 483533694, getMultipleAccounts. Base account bytes before plugins.
    const ASSET: &str = "ASgXGacLc5Yb3wZjHJUyrw1Pc1GX1dR2QmRKCucaTy4YAgtPvO1TRHz4AiApZrTN5xxMZTXYiNsbL+1mcZYgDD7ODQAAAE1haWtlcnMgIzE5ODRKAAAAaHR0cHM6Ly9jZG4ubWFpa2Vycy5jb20vai96dzIxTENXeW4zUm5MMWliVFVjVXdOWjVxUW5FWFJWTnFWUHphVkhDWWFpLmpzb24A";
    const COLLECTION: &str = "BQUpzplQuNjGBpm23D3UT0GEosbEeJBFcKpjduR5L1fMBwAAAE1haWtlcnNOAAAAaHR0cHM6Ly9nYXRld2F5LnBpbml0LmlvL2lwZnMvUW1YTnN2SGtKWnRQa25SYjdlakpwRDVNNzZHQnA4RHRCNG9FdXV6MjlvV1FDaC8wwAcAAMAHAAA=";

    fn read(b64: &str) -> Result<Option<Record>, Error> {
        decode(
            Pubkey::default(),
            Some(Account {
                executable: false,
                space: None,
                owner: PROGRAM.to_owned(),
                data: (b64.to_owned(), "base64".to_owned()),
            }),
        )
    }

    #[test]
    fn reads_finalized_mainnet_prefixes_and_rejects_all_truncations() {
        let a = read(ASSET).unwrap().unwrap().json();
        assert_eq!(a["content"]["metadata"]["name"], "Maikers #1984");
        assert_eq!(
            a["grouping"][0]["group_value"],
            "mA1K3VFobNqs8xw16CCyU5S1mqEfDdJByjMLvczxVch"
        );
        let c = read(COLLECTION).unwrap().unwrap().json();
        assert_eq!(c["mpl_core_info"]["current_size"], 1984);
        for b64 in [ASSET, COLLECTION] {
            let bytes = STANDARD.decode(b64).unwrap();
            for end in 0..bytes.len() {
                assert!(read(&STANDARD.encode(&bytes[..end])).is_err());
            }
        }
    }

    #[test]
    fn accepts_immutable_asset_with_sequence_and_rejects_bad_options() {
        let mut data = STANDARD.decode(ASSET).unwrap();
        data.splice(33..66, [0]);
        data.pop();
        data.push(1);
        data.extend(42_u64.to_le_bytes());
        let a = read(&STANDARD.encode(&data)).unwrap().unwrap().json();
        assert_eq!(a["grouping"], json!([]));
        assert_eq!(a["content"]["metadata"]["name"], "Maikers #1984");
        data.pop();
        assert!(read(&STANDARD.encode(&data)).is_err());
        data[33] = 3;
        assert!(read(&STANDARD.encode(&data)).is_err());
    }
}
