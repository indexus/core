#!/usr/bin/env python3
"""Independent reference encoder for docs/protocol/wire-block.md (IXB2).

It exists only to produce golden files that the Go encoder and the JS decoder
are both tested against. It is deliberately written from the document, not
from either implementation. Regenerate with:

    python3 reference.py            # writes basic.bin and basic.json here
"""
import json
import math
import os
import struct

ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_"


def pad4(b):
    return b + b"\0" * (-len(b) % 4)


def key_words(suffix):
    k = math.ceil(6 * len(suffix) / 32)
    bits = 0
    for ch in suffix:
        bits = (bits << 6) | ALPHABET.index(ch)
    bits <<= 32 * k - 6 * len(suffix)
    return [(bits >> (32 * (k - 1 - w))) & 0xFFFFFFFF for w in range(k)], k


def f32(x):
    return struct.unpack("<f", struct.pack("<f", x))[0]


def rows_sections(parent, rows):
    """rows: {location: (count, [metrics])}; returns encoded sections + expectation."""
    groups = {}
    for loc, (count, metrics) in rows.items():
        loc = loc.split(":", 1)[0][:32]
        p = "" if parent == "@" else parent
        if not loc.startswith(p):
            p = ""
        suffix = loc[len(p):]
        g = groups.setdefault((p, len(suffix)), {})
        if suffix in g:  # fold collisions
            c, m = g[suffix]
            width = max(len(m), len(metrics))
            m = [(m[i] if i < len(m) else 0) + (metrics[i] if i < len(metrics) else 0) for i in range(width)]
            g[suffix] = (c + count, m)
        else:
            g[suffix] = (count, list(metrics))
    out, expect = [], []
    for (p, s) in sorted(groups, key=lambda t: (t[0] != ("" if parent == "@" else parent), t[1])):
        g = groups[(p, s)]
        encoded = sorted((key_words(sfx)[0], sfx, v) for sfx, v in g.items())
        n, k = len(encoded), math.ceil(6 * s / 32)
        m = max(len(v[1]) for _, _, v in encoded)
        body = struct.pack("<IBBBBI", n, len(p), s, k, m, 0) + pad4(p.encode())
        body += b"".join(struct.pack("<%dI" % k, *w) for w, _, _ in encoded)
        body += struct.pack("<%dI" % n, *[v[0] for _, _, v in encoded])
        for j in range(m):
            body += struct.pack("<%df" % n, *[(v[1][j] if j < len(v[1]) else 0.0) for _, _, v in encoded])
        out.append(struct.pack("<IHH", 8 + len(body), 1, 0) + body)
        expect.append({
            "parent": p, "suffixChars": s, "keyWords": k, "metricCount": m, "revision": 0,
            "suffixes": [sfx for _, sfx, _ in encoded],
            "keys": [x for w, _, _ in encoded for x in w],
            "count": [v[0] for _, _, v in encoded],
            "metrics": [[f32(v[1][j] if j < len(v[1]) else 0.0) for _, _, v in encoded] for j in range(m)],
        })
    return out, expect


def redirects_section(redirects):
    body = struct.pack("<I", len(redirects))
    for r in redirects:
        loc, name, ip = (r[x].encode() for x in ("location", "name", "ip"))
        body += pad4(struct.pack("<HHHH", len(loc), len(name), len(ip), r["port"]) + loc + name + ip)
    return struct.pack("<IHH", 8 + len(body), 2, 0) + body


def encode(requests, redirects):
    sections, expect = [], []
    for parent, rows in requests:
        s, e = rows_sections(parent, rows)
        sections += s
        expect += e
    flags = 0
    if redirects:
        sections.append(redirects_section(redirects))
        flags |= 1
    head = b"IXB2" + struct.pack("<HHII", 16, flags, len(sections), 0)
    return head + b"".join(sections), {"sections": expect, "redirects": redirects}


BASIC = (
    [
        ("@", {"7": (3, [10.0, 2.5]), "a": (1, [4.0]), "7a": (2, [1.0, 0.25, 7.0]), "_-": (5, [])}),
        ("7", {"7B": (4, [1.5]), "7B:ref1": (1, [0.5]), "7C": (2, [123456.789]), "7Bxyz": (1, [3.0])}),
    ],
    [{"location": "a", "name": "peerA", "ip": "10.0.0.2", "port": 21000}],
)

if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    raw, expect = encode(*BASIC)
    with open(os.path.join(here, "basic.bin"), "wb") as f:
        f.write(raw)
    with open(os.path.join(here, "basic.json"), "w") as f:
        json.dump(expect, f, indent=1)
        f.write("\n")
    print(len(raw), "bytes")
