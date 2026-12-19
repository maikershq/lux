"""Check the sample leaves in either local mode with no DAS endpoint. Usage: python3 bench_local.py [URL] [rounds]."""
import json
import statistics
import sys
import time
import urllib.error
import urllib.request

URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8891"
ROUNDS = int(sys.argv[2]) if len(sys.argv) > 2 else 3
V1 = "BmYVNNeAAtGuzyRu87LTWCBo4Dt7BqdmECgb7pAbTm2x"
V2 = "4ktd3nUKp81sGdmTA6faw9TA21ZQawwwqMGmXEPkC6wD"
MOVED = "GzJknjjbF4KCRMDiDHiTfu2h9AmL7JD9W5iEsyDaLcQX"
OWNER = "C57waY9vP2WMBhvoVyYVXyx7726tgaJiZk3JftCXGVTi"
COLLECTION = "2ShTiknVjVvpx9SmkYumTbKHgTh6m1NKFimij3sVwN8H"
samples = {}
retry_counts = {}


def call(method, **params):
    payload = json.dumps(dict(jsonrpc="2.0", id=9, method=method, params=params))
    req = urllib.request.Request(URL, payload.encode(), {"Content-Type": "application/json"})
    time.sleep(5)  # Space requests on shared endpoints, outside the timer.
    start = time.monotonic()
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=24) as response:
                body = json.load(response)
        except urllib.error.HTTPError as error:
            body = json.load(error)
        if body.get("error", {}).get("code") != -32429 or attempt == 2:
            break
        retry_counts[method] = retry_counts.get(method, 0) + 1
        time.sleep(15)  # Include retry time in elapsed latency.
    elapsed = round(1000 * (time.monotonic() - start), 1)
    if "error" in body:
        raise RuntimeError(method, body["error"])
    samples.setdefault(method, []).append(elapsed)
    return body["result"]


print("UTC start", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()), flush=True)
health = json.load(urllib.request.urlopen(URL.rstrip("/") + "/health", timeout=5))
assert not health["witness"] and health["local"]["ready"] >= 4, health
print("initial coverage", health["local"], flush=True)
for i in range(ROUNDS):
    ids = [V1, V2, MOVED, V1]
    assets = call("getAssetBatch", ids=ids)
    assert [item["id"] for item in assets] == ids
    assert assets[2]["ownership"]["owner"] == "uXuLp356bszsd15wsWFisVEK9Nxa3HEbfySfmbUJhLH"
    paths = call("getAssetProofBatch", ids=[V1, V2])
    assert set(paths) == {V1, V2}
    assert call("verifyAssetProof", asset=assets[0], proof=paths[V1])["verified"]
    page = call("getAssetsByGroup", groupKey="collection", groupValue=COLLECTION,
                scope="compressed", limit=4)
    assert page["total"] >= 4 and len(page["items"]) == 4 and page["discovery"] == "local"
    if health["local"].get("mode") == "full-chain":
        assert page["coverage"]["mode"] == "full-chain" and page["coverage"]["trees"] >= 4
    hits = call("searchAssets", ownerAddress=OWNER, compressed=True,
                grouping=["collection", COLLECTION])
    assert any(item["id"] == V1 for item in hits["items"])
    print("verified slot", hits["indexSlot"], flush=True)
    if i + 1 < ROUNDS:
        time.sleep(10)
print("429 retries", retry_counts)
print("timings ms", samples)
print("median ms", {k: statistics.median(v) for k, v in samples.items()})
print("UTC end", time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime()))
