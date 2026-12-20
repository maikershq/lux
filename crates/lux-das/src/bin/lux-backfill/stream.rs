//! A finalized, program-indexed HTTP source. Stream complete NDJSON blocks
//! only. A page may end before toBlock, even on a successful HTTP response.
use super::{Reader, project};
use reqwest::{StatusCode, Url};
use serde_json::json;
use std::{
    io::{Error, Result},
    time::{Duration, Instant},
};

pub fn endpoint(s: &str) -> Result<Url> {
    Url::parse(s)
        .ok()
        .filter(|u| {
            u.scheme() == "https"
                && u.username().is_empty()
                && u.password().is_none()
                && u.query().is_none()
                && u.fragment().is_none()
                && u.path().ends_with("/finalized-stream")
        })
        .ok_or_else(|| Error::other("expected HTTPS finalized-stream endpoint"))
}

pub struct Page {
    pub end: u64,
    pub hash: String,
    pub scanned: u64,
    pub blocks: u64,
    pub bytes: u64,
    pub jsonl: Vec<u8>,
}

pub fn parse(body: &[u8], start: u64, end: u64, previous: Option<&str>) -> Result<Page> {
    if !body.ends_with(b"\n") || body.len() > 8 << 20 {
        return Err(Error::other(
            "empty, oversized or truncated instruction stream",
        ));
    }
    let mut page = Page {
        end: start,
        hash: String::new(),
        scanned: 0,
        blocks: 0,
        bytes: body.len() as u64,
        jsonl: vec![],
    };
    for line in body.split_inclusive(|&b| b == b'\n') {
        let (header, count) = project::block(line, &mut page.jsonl)?;
        let slot = header.number;
        let prior = if page.blocks == 0 {
            previous
        } else {
            Some(page.hash.as_str())
        };
        if header.parent_number >= page.end
            || prior.is_some_and(|hash| {
                header.parent_number + 1 != page.end || header.parent_hash != hash
            })
        {
            return Err(Error::other("missing or unlinked program stream block"));
        }
        page.hash.clear();
        page.hash.push_str(header.hash);
        if !(page.end..end).contains(&slot) {
            return Err(Error::other("unexpected program stream slot"));
        }
        page.end = slot + 1;
        page.blocks += 1;
        page.scanned += count;
    }
    Ok(page)
}

fn query(start: u64, end: u64) -> serde_json::Value {
    json!({"type":"solana","includeAllBlocks":true,"fromBlock":start,"toBlock":end-1,
        "fields":{"block":{"number":true,"hash":true,"parentNumber":true,"parentHash":true},
          "transaction":{"transactionIndex":true,"signatures":true,"err":true},
          "instruction":{"transactionIndex":true,"instructionAddress":true,"programId":true,
             "accounts":true,"data":true,"isCommitted":true}},
        "instructions":[{"programId":[project::PROGRAM],"transaction":true,"innerInstructions":true}]})
}

// Process a long response in bounded groups without discarding the tail
// between checkpoints. Each call may have received only part of a line.
struct Buffer {
    data: Vec<u8>,
    previous: Option<String>,
    start: u64,
    end: u64,
}

impl Buffer {
    fn drain(&mut self, finish: bool, mut save: impl FnMut(Page) -> Result<bool>) -> Result<bool> {
        if self.data.len() > 8 << 20 {
            return Err(Error::other("stream block exceeds budget"));
        }
        let n = if finish {
            self.data.len()
        } else if self.data.len() >= 1 << 20 {
            self.data
                .iter()
                .rposition(|&b| b == b'\n')
                .map_or(0, |i| i + 1)
        } else {
            0
        };
        if n == 0 {
            return Ok(true);
        }
        let page = parse(
            &self.data[..n],
            self.start,
            self.end,
            self.previous.as_deref(),
        )?;
        let hash = page.hash.clone();
        let end = page.end;
        let more = save(page)?;
        self.start = end;
        self.previous = Some(hash);
        self.data.drain(..n);
        Ok(more)
    }
}

pub async fn read(
    reader: &Reader,
    url: &Url,
    start: u64,
    until: u64,
    previous: Option<String>,
    mut save: impl FnMut(Page) -> Result<bool>,
) -> Result<()> {
    let end = until.min(start + 1024);
    reader.check()?;
    let request = reader.client().post(url.clone()).json(&query(start, end));
    let mut response = request
        .send()
        .await
        .map_err(|_| Error::other("program stream unavailable"))?;
    if response.status() != StatusCode::OK {
        return Err(Error::other(format!(
            "program stream HTTP {}",
            response.status()
        )));
    }
    let mut buffer = Buffer {
        data: vec![],
        previous,
        start,
        end,
    };
    let begin = Instant::now();
    let mut consumed = 0u64;
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| Error::other("program stream read failed"))?
    {
        reader.check()?;
        consumed += chunk.len() as u64;
        let target = Duration::from_secs_f64(consumed as f64 / reader.rate().max(1) as f64);
        if target > begin.elapsed() + Duration::from_millis(32) {
            tokio::time::sleep(target.saturating_sub(begin.elapsed())).await;
        }
        reader.check()?;
        buffer.data.extend_from_slice(&chunk);
        if !buffer.drain(false, &mut save)? {
            return Ok(());
        }
    }
    reader.check()?;
    buffer.drain(true, save)?;
    if buffer.start == start {
        return Err(Error::other("no finalized program stream progress"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn split_records_resume_only_at_a_saved_boundary() {
        let header = |n| {
            format!(
                "{}\n",
                json!({"header":{"number":n,"hash":"11111111111111111111111111111111","parentNumber":n-2,"parentHash":"11111111111111111111111111111111"}})
            )
        };
        let mut b = Buffer {
            data: vec![],
            start: 1,
            previous: None,
            end: 8,
        };
        b.data.resize(1 << 20, b' ');
        b.data.extend(header(2).bytes());
        b.data.extend(&header(4).as_bytes()[..7]);
        assert!(b.drain(false, |_| Err(Error::other("storage"))).is_err());
        assert_eq!(b.start, 1);
        let mut seen = vec![];
        let mut save = |p: Page| {
            seen.push(p.end);
            Ok(true)
        };
        b.drain(false, &mut save).unwrap();
        assert_eq!(b.start, 3);
        assert!(b.drain(true, &mut save).is_err());
        b.data.extend(&header(4).as_bytes()[7..]);
        b.drain(true, save).unwrap();
        assert_eq!(seen, [3, 5]);
    }
}
