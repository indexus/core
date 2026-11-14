"""Compare two NDJSON files of terrain tiles (AngTerrain000001 or TerraLidHD2025v1),
record by record: keys, the heights of each payload (RMSE, worst), the metrics.

Usage: python3 compare_tiles.py <a.ndjson> <b.ndjson>
"""

import base64, gzip, json, sys
import numpy as np


def heights(p):
    q = np.frombuffer(gzip.decompress(base64.b64decode(p["data"])), "<u2").reshape(p["size"], p["size"])
    return np.cumsum(q, axis=1, dtype=np.uint16) * p["scale"] + p["offset"]


def load(path):
    return {(r["Location"], r["ID"]): r for r in map(json.loads, open(path))}


a, b = load(sys.argv[1]), load(sys.argv[2])
common = a.keys() & b.keys()
sq, n, worst, same, metric = 0.0, 0, 0.0, 0, 0.0
for k in common:
    ha, hb = heights(a[k]["Payload"]), heights(b[k]["Payload"])
    d = ha - hb
    sq += float((d * d).sum())
    n += d.size
    worst = max(worst, float(np.abs(d).max()))
    same += a[k]["Payload"]["data"] == b[k]["Payload"]["data"]
    for x, y in zip(a[k]["Metrics"], b[k]["Metrics"]):
        if x != y:
            metric = max(metric, abs(x - y) / max(abs(x), abs(y)))
print(json.dumps({"a": len(a), "b": len(b), "common": len(common), "onlyA": len(a.keys() - b.keys()), "onlyB": len(b.keys() - a.keys()),
                  "identicalPayloads": same, "rmseCm": round(100 * (sq / max(n, 1)) ** 0.5, 3), "worstCm": round(100 * worst, 2),
                  "metricsWorstRelative": metric}))
