"""Run a small sequential mainnet check against a local Lux DAS release.

Usage: python3 bench.py [url] [rounds]. Requires a configured DAS witness.
Reports wall-clock milliseconds and downstream bytes, including JSON envelopes.
"""
import json
import statistics
import sys
import time
import urllib.error
import urllib.request

URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8891"
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 3
MIXED = [
    "D85MZkvir9yQZFDHt8U2ZmS7D3LXKdiSjvw2MBdscJJa",
    "1fPsDxQqu1TQyfuBxg4RWe11od2xpHqJGAvnEReFX7E",
    "BP3Rs1rno3e1HYBW5NDLJpLLE75evJ5cyU3pnxE8vng1",
    "DL4pWLrfh2wXiovZLtbjeXDYMoo6zoa7wFCVJX8qUpxw",
    "zw21LCWyn3RnL1ibTUcUwNZ5qQnEXRVNqVPzaVHCYai",
]
SHARED = [
    "1CxHtaoQxTHvodYknnUkeCXreCQ9Qt6E3QURJ1j5DSA",
    "1DpMUY5v14rp8WvzUzR8jx5BAHSiRwd9kQ5ZfKKNshp",
]
samples = {}


def call(label, method, params, expected=None):
    data = json.dumps(dict(jsonrpc="2.0", id=1, method=method, params=params))
    req = urllib.request.Request(URL, data.encode(), {"Content-Type": "application/json"})
    start = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=24) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        raw = error.read()
    elapsed = (time.perf_counter() - start) * 1000
    body = json.loads(raw)
    if body.get("error", {}).get("code") != expected:
        raise RuntimeError(label, body.get("error"))
    samples.setdefault(label, []).append((elapsed, len(raw)))
    return body.get("result")


print("UTC start", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), flush=True)
for i in range(ROUNDS):
    if i:
        time.sleep(61)  # Separate rounds on shared endpoints.
    assets = call("mixed", "getAssetBatch", {"ids": MIXED})
    assert [a["id"] for a in assets] == MIXED
    assert [a["interface"] for a in assets] == [
        "V1_NFT", "V1_NFT", "MplBubblegumV2", "ProgrammableNFT", "MplCoreAsset"
    ]
    assert all(a["grouping"][0]["verified"] for a in assets[:3])
    legacy = call("legacy", "getAsset", {"id": MIXED[3]})
    assert legacy["content"]["metadata"]["name"] == "Mad Lads #1"
    proof = call("v2", "getAssetProof", {"id": MIXED[2]})
    pair = call("shared", "getAssetProofBatch", {"ids": SHARED})
    assert set(pair) == set(SHARED)
    assert pair[SHARED[0]]["tree_id"] == pair[SHARED[1]]["tree_id"]
    witness = {"asset": assets[2], "proof": proof}
    verified = call("supplied", "verifyAssetProof", witness)
    assert verified["verified"] and verified["owner"] == assets[2]["ownership"]["owner"]
    print("verified slot", verified["slot"], flush=True)
witness["asset"]["ownership"]["owner"] = MIXED[3]
call("forged", "verifyAssetProof", witness, -32006)
for label, observations in samples.items():
    ms, sizes = zip(*observations)
    print(label, "n", len(ms), "median_ms", round(statistics.median(ms), 1),
          "max_ms", round(max(ms), 1), "median_bytes", statistics.median(sizes))
print("UTC end", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()))
