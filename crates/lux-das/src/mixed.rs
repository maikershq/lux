//! Candidate discovery is optional. Only the state RPC can establish current balances and roots.
use std::collections::{BTreeMap, BTreeSet};

use lux_wire::types::Pubkey;
use serde_json::{Value, json};

use crate::{
    Error, Filter, Service, core, key, legacy,
    proof::{self, Path},
    source::Source,
};

pub const LIMIT: usize = 16;
const WITNESS_BYTES: usize = 256 * 1024;
type Rows = BTreeMap<Pubkey, Value>;

impl Service {
    fn witness(&self) -> Result<&Source, Error> {
        self.witness.as_ref().ok_or(Error::Witness)
    }

    async fn hints(&self, ids: &[Pubkey]) -> Result<Rows, Error> {
        let rows: Vec<Value> = self
            .witness()?
            .call("getAssetBatch", json!({"ids":ids}), WITNESS_BYTES)
            .await?;
        if rows.len() != ids.len() {
            return Err(Error::Malformed);
        }
        let mut out = Rows::new();
        for (&id, a) in ids.iter().zip(rows) {
            if a.is_null() {
                continue;
            }
            if key(&a["id"]).ok() != Some(id) {
                return Err(Error::Malformed);
            }
            out.insert(id, a);
        }
        Ok(out)
    }

    async fn paths(&self, ids: &[Pubkey], hints: &Rows) -> Result<(Vec<Path>, u64), Error> {
        let proofs: Value = self
            .witness()?
            .call("getAssetProofBatch", json!({"ids":ids}), 96 * 1024)
            .await?;
        let mut paths = Vec::new();
        for id in ids {
            let a = hints.get(id).ok_or(Error::Unsupported)?;
            paths.push(Path::parse(*id, a, &proofs[id.to_string()])?);
        }
        let slot = proof::anchor(&self.source, &paths).await?;
        Ok((paths, slot))
    }

    pub async fn proofs(&self, ids: &[Pubkey], batch: bool) -> Result<Value, Error> {
        let unique = ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let paths = if let Some(local) = &self.local {
            let paths = unique
                .iter()
                .map(|&id| local.path(id)?.ok_or(Error::Unsupported))
                .collect::<Result<Vec<_>, _>>()?;
            proof::anchor(&self.source, &paths).await?;
            paths
        } else {
            let hints = self.hints(&unique).await?;
            self.paths(&unique, &hints).await?.0
        };
        if !batch {
            return Ok(paths.into_iter().next().ok_or(Error::Params)?.proof);
        }
        let mut result = json!({});
        for (id, path) in unique.iter().zip(paths) {
            result[id.to_string()] = path.proof;
        }
        Ok(result)
    }

    pub async fn resolve(
        &self,
        ids: &[Pubkey],
        mut provided: Option<Rows>,
    ) -> Result<Vec<Value>, Error> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        let unique = ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let (accounts, floor) = self.source.accounts(&unique, 0, 0, core::PREFIX).await?;
        let mut out = Rows::new();
        let mut missing = Vec::new();
        let mut mints = BTreeMap::new();
        for (id, account) in unique.into_iter().zip(accounts) {
            let Some(a) = account else {
                if self.witness.is_some() || self.local.is_some() {
                    missing.push(id)
                }
                continue;
            };
            // Lamports sent to the asset PDA do not destroy its compressed leaf.
            if (self.witness.is_some() || self.local.is_some())
                && a.owner == "11111111111111111111111111111111"
                && a.space == Some(0)
            {
                missing.push(id);
            } else if let Some(program) = legacy::mint_program(&a)? {
                mints.insert(id, program);
            } else if let Some(record) = core::decode(id, Some(a))? {
                out.insert(id, record.json());
            }
        }
        if let Some(local) = &self.local {
            let mut ids = Vec::new();
            let mut paths = Vec::new();
            for id in missing.drain(..) {
                if let Some(p) = local.path(id)? {
                    if paths.len() >= LIMIT {
                        return Err(Error::TooLarge);
                    }
                    ids.push(id);
                    paths.push(p);
                }
            }
            if !paths.is_empty() {
                let slot = proof::anchor(&self.source, &paths).await?;
                for (id, p) in ids.into_iter().zip(paths) {
                    out.insert(id, p.verified(slot));
                }
            }
        }
        let mut wanted = missing;
        wanted.extend(mints.keys().copied());
        let mut compressed = Rows::new();
        for chunk in wanted.chunks(LIMIT) {
            let native = chunk
                .iter()
                .filter_map(|id| mints.get(id).map(|p| (*id, *p)))
                .collect::<BTreeMap<_, _>>();
            let mut hints = if let Some(h) = provided.take() {
                // Mixed list pages always fit one chunk.
                h
            } else if self.witness.is_some() {
                match self.hints(chunk).await {
                    Ok(h) => h,
                    // Known mints can resolve directly even during a DAS outage.
                    Err(_) if native.len() == chunk.len() => Rows::new(),
                    Err(e) => return Err(e),
                }
            } else {
                Rows::new()
            };
            if !native.is_empty() {
                legacy::read(&self.source, &native, &hints, floor, &mut out).await?;
            }
            for id in chunk {
                if !mints.contains_key(id)
                    && let Some(a) = hints.remove(id)
                    && a["compression"]["compressed"] == true
                    && a["burnt"] != true
                {
                    if compressed.len() == LIMIT {
                        return Err(Error::TooLarge);
                    }
                    compressed.insert(*id, a);
                }
            }
        }
        let missing = compressed.keys().copied().collect::<Vec<_>>();
        if !missing.is_empty() {
            let (paths, slot) = self.paths(&missing, &compressed).await?;
            for (id, path) in missing.into_iter().zip(paths) {
                out.insert(id, path.verified(slot));
            }
        }
        Ok(ids
            .iter()
            .map(|id| out.get(id).cloned().unwrap_or_default())
            .collect())
    }

    pub async fn mixed_page(
        &self,
        method: &str,
        params: &Value,
        filter: Filter,
        page: u32,
        limit: u32,
    ) -> Result<Value, Error> {
        let mut query = params.clone();
        query.as_object_mut().ok_or(Error::Params)?.remove("scope");
        query["page"] = json!(page);
        query["limit"] = json!(limit);
        let mut response: Value = self.witness()?.call(method, query, WITNESS_BYTES).await?;
        let rows = response["items"].as_array_mut().ok_or(Error::Malformed)?;
        if rows.len() > limit as usize {
            return Err(Error::TooLarge);
        }
        let mut hints = Rows::new();
        let mut ids = Vec::new();
        for row in rows.drain(..) {
            let id = key(&row["id"]).map_err(|_| Error::Malformed)?;
            if hints.insert(id, row).is_some() {
                return Err(Error::Malformed);
            }
            ids.push(id);
        }
        let mut items = Vec::new();
        for a in self.resolve(&ids, Some(hints)).await? {
            if a.is_null() {
                continue;
            }
            if filter
                .owner
                .is_some_and(|o| key(&a["ownership"]["owner"]).ok() != Some(o))
                || params
                    .get("compressed")
                    .is_some_and(|v| *v != a["compression"]["compressed"])
            {
                return Err(Error::Changed);
            }
            if let Some(group) = filter.collection {
                let g = &a["grouping"][0];
                if g["verified"] == false || key(&g["group_value"]).ok() != Some(group) {
                    continue;
                }
            }
            items.push(a);
        }
        Ok(
            json!({"scope":"all","page":page,"limit":limit,"total":items.len(),
            "candidates":ids.len(),"discovery":"witness","items":items}),
        )
    }
}
