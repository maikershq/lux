//! Bounded historical transaction reads. Callers own pacing and serial fallback.
use lux_wire::types::Signature;
use serde_json::{Value, json};

use crate::{
    Error,
    source::{MAX_PAGE, Source, throttled},
};

const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;

fn valid_signature(s: &str) -> bool {
    s.len() <= 88 && s.parse::<Signature>().is_ok()
}

fn params(signature: &str) -> Value {
    json!([signature,{"commitment":"finalized","encoding":"json","maxSupportedTransactionVersion":0}])
}

fn checked(tx: Value, requested: &str) -> Result<Value, Error> {
    let signatures = tx["transaction"]["signatures"]
        .as_array()
        .ok_or(Error::Malformed)?;
    if signatures.len() > 256
        || signatures.first().and_then(Value::as_str) != Some(requested)
        || signatures
            .iter()
            .skip(1)
            .any(|s| !s.as_str().is_some_and(valid_signature))
    {
        return Err(Error::Malformed);
    }
    Ok(tx)
}

impl Source {
    pub(crate) async fn transactions(&self, signatures: &[&str]) -> Result<Vec<Value>, Error> {
        if !(1..=8).contains(&signatures.len()) {
            return Err(Error::Params);
        }
        if signatures.iter().any(|s| !valid_signature(s)) {
            return Err(Error::Malformed);
        }
        if let [sig] = signatures {
            let tx = self.call("getTransaction", params(sig), MAX_PAGE).await?;
            return Ok(vec![checked(tx, sig)?]);
        }
        let requests = signatures.iter().enumerate().map(|(i, sig)| {
            json!({"jsonrpc":"2.0","id":i+1,"method":"getTransaction","params":params(sig)})
        }).collect();
        let reply = self.post(&Value::Array(requests), MAX_BATCH_BYTES).await?;
        decode_batch(reply, signatures)
    }
}

fn decode_batch(reply: Value, signatures: &[&str]) -> Result<Vec<Value>, Error> {
    // A provider can send one error for the whole batch. Never fan out a rate limit.
    if throttled(&reply) {
        return Err(Error::Busy);
    }
    let rows = reply
        .as_array()
        .map_or(std::slice::from_ref(&reply), Vec::as_slice);
    if let [row] = rows
        && row["jsonrpc"] == "2.0"
        && row.get("result").is_none()
        && matches!(row["error"]["code"].as_i64(), Some(-32600 | -32601))
    {
        return Err(Error::Method);
    }
    let Value::Array(rows) = reply else {
        return Err(Error::Malformed);
    };
    if rows.len() != signatures.len() {
        return Err(Error::Malformed);
    }
    let mut ordered = vec![Value::Null; rows.len()];
    for mut row in rows {
        let id = row["id"].as_u64().ok_or(Error::Malformed)?;
        if row["jsonrpc"] != "2.0" || !(1..=signatures.len() as u64).contains(&id) {
            return Err(Error::Malformed);
        }
        let i = id as usize - 1;
        if !ordered[i].is_null() {
            return Err(Error::Malformed);
        }
        if let Some(error) = row.get("error") {
            if row.get("result").is_some() {
                return Err(Error::Malformed);
            }
            return Err(match error["code"].as_i64() {
                Some(-32600 | -32601) => Error::Method,
                Some(-32016) => Error::Behind,
                Some(_) => Error::Upstream,
                None => Error::Malformed,
            });
        }
        let tx = row.get_mut("result").ok_or(Error::Malformed)?.take();
        ordered[i] = checked(tx, signatures[i])?;
    }
    Ok(ordered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, http::StatusCode, routing::post};
    use tokio::net::TcpListener;

    fn signature(n: u8) -> String {
        bs58::encode([n; 64]).into_string()
    }

    fn result(id: u8) -> Value {
        json!({"jsonrpc":"2.0","id":id,"result":{"transaction":{"signatures":[signature(id)]}}})
    }

    fn parse(reply: Value) -> Result<Vec<Value>, Error> {
        decode_batch(reply, &[&signature(1), &signature(2)])
    }

    #[test]
    fn orders_by_id_and_rejects_mismatches() {
        let a = result(1);
        let b = result(2);
        let txs = parse(json!([b, a])).unwrap();
        assert_eq!(txs, [a["result"].clone(), b["result"].clone()]);
        for bad in [
            json!([a]),
            json!([a, b, b]),
            json!([a, a]),
            json!([a, result(3)]),
            json!([a,{"jsonrpc":"2.0","id":2,"result":null}]),
            json!([a,{"jsonrpc":"2.0","result":b["result"]}]),
            json!([a,{"jsonrpc":"2.0","id":2,"result":a["result"]}]),
            json!([a,{"jsonrpc":"1.0","id":2,"result":b["result"]}]),
            json!([a,{"jsonrpc":"2.0","id":"2","result":b["result"]}]),
            json!([a,{"jsonrpc":"2.0","id":2,"result":b["result"],"error":{"code":-32000}}]),
        ] {
            assert!(matches!(parse(bad), Err(Error::Malformed)));
        }
    }

    #[test]
    fn respects_throttling_before_fallback() {
        let unsupported = json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600}});
        assert!(matches!(parse(unsupported.clone()), Err(Error::Method)));
        for code in [429, -32429] {
            let busy = json!({"jsonrpc":"2.0","id":2,"error":{"code":code}});
            for reply in [busy.clone(), json!([busy]), json!([unsupported, busy])] {
                assert!(matches!(parse(reply), Err(Error::Busy)));
            }
        }
        let other = json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000}});
        assert!(matches!(
            parse(json!([other, result(2)])),
            Err(Error::Upstream)
        ));
    }

    async fn source(status: StatusCode, body: String) -> Source {
        let handler = move || async move { (status, body) };
        let app = Router::new().route("/", post(handler));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Source::new(&format!("http://{addr}")).unwrap()
    }

    #[tokio::test]
    async fn bounds_requests_and_responses() {
        let sigs = [&*signature(1), &*signature(2)];
        let rpc = source(StatusCode::OK, "x".repeat(2 * 1024 * 1024 + 1)).await;
        assert!(matches!(rpc.transactions(&[]).await, Err(Error::Params)));
        assert!(matches!(
            rpc.transactions(&[sigs[0]; 9]).await,
            Err(Error::Params)
        ));
        assert!(matches!(
            rpc.transactions(&["bad"]).await,
            Err(Error::Malformed)
        ));
        assert!(matches!(
            rpc.transactions(&sigs).await,
            Err(Error::TooLarge)
        ));
        let rpc = source(StatusCode::OK, "x".repeat(512 * 1024 + 1)).await;
        assert!(matches!(
            rpc.transactions(&sigs[..1]).await,
            Err(Error::TooLarge)
        ));
        let rpc = source(StatusCode::TOO_MANY_REQUESTS, String::new()).await;
        assert!(matches!(rpc.transactions(&sigs).await, Err(Error::Busy)));
        let busy = json!({"jsonrpc":"2.0","id":null,"error":{"code":429}});
        let rpc = source(StatusCode::BAD_REQUEST, busy.to_string()).await;
        assert!(matches!(rpc.transactions(&sigs).await, Err(Error::Busy)));
        let rpc = source(StatusCode::BAD_REQUEST, String::new()).await;
        assert!(matches!(rpc.transactions(&sigs).await, Err(Error::Method)));
        assert!(matches!(
            rpc.transactions(&sigs[..1]).await,
            Err(Error::Upstream)
        ));
    }

    #[tokio::test]
    async fn single_checks_signature() {
        let rpc = source(StatusCode::OK, result(1).to_string()).await;
        assert!(matches!(
            rpc.transactions(&[&signature(2)]).await,
            Err(Error::Malformed)
        ));
        assert_eq!(
            rpc.transactions(&[&signature(1)]).await.unwrap()[0],
            result(1)["result"]
        );
    }
}
