"""prep for the vegetation collection AngVegetation001, from the raw LiDAR HD
records (classes 3, 4, 5) and the orthophoto. Same records as
experiences/scripts/research/vegetation/build_vegetation.py, written as a
prep batch instead of NDJSON (docs/ingest/pipeline.md, section 6).

Two stages:
  points   parallel over the 32 m source files: inflate, keep classes 3-5,
           project to the scene frame in float64, look up the orthophoto, and
           write chunks of points ready for the GPU (chunk format IXPT below):
           the integer cell of each return (the voxel, packed 3 x 10 bits),
           its offset from the voxel centre (3 x float64 as two f32 each: a GPU has no
           float64, and two f32 carry 48 bits) and its 6-byte payload.
  records  key, sort, sums and payload per voxel, zones above them, parts:
           --backend numpy here, or --backend metal (tools/prep/metal).

Usage: python3 vegetation.py <experiences dir> <out dir> <space-tables.json>
       [--half 64] [--workers 8] [--chunk-points 8000000] [--backend numpy|metal|none]
       [--metal path/to/prep-metal] [--keep-chunks]

IXPT chunk, little-endian: "IXPT" | u32 version 1 | u64 n | u32 payload width w |
u32 bits per axis b | u64 0, then [n]u32 cell (x << 2b | y << b | z),
[3][n]f32 offset from the cell centre (high part), [3][n]f32 the rest
(offset - high, so high + low is the float64 offset to 2^-48), [n][w]u8 payload.
"""

import argparse, json, math, os, struct, sys, time, zlib
from multiprocessing import Pool
from pathlib import Path
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ixp  # noqa: E402

COLLECTION = "AngVegetation001"
DEPTH = 5
VOXEL = 2048 / 4**DEPTH
BITS = 10  # cells per axis at depth 5: 1024
EARTH = 6378137.0
METRICS = ["n", "sum_x", "sum_y", "sum_z", "sum_xx", "sum_xy", "sum_xz", "sum_yy", "sum_yz", "sum_zz", "sum_r", "sum_g", "sum_b"]
PAYLOAD = "json"  # payload bytes as the node stores them today: a JSON string of base64 ("binary": the 6 bytes per return)
FRONT = "1"  # version of the projection and colour code: part of the cache key
G = {}  # per process: frame, orthophoto mosaic


def init(root):
    root = Path(root)
    data, scene = root / "data/world/anglet-1km", root / "public/world/anglet-1km"
    recipe = json.loads((data / "recipe.json").read_text())
    header = json.loads((data / "manifest.json").read_text())
    lon0, lat0 = recipe["origin"]
    ortho = json.loads((scene / "points-imagery/manifest.json").read_text())
    G.update(z0=recipe["verticalOrigin"], cos0=math.cos(math.radians(lat0)), ox=EARTH * math.radians(lon0),
             oy=EARTH * math.log(math.tan(math.pi / 4 + math.radians(lat0) / 2)),
             dtype=np.dtype([tuple(d) for d in header["dtype"]]), raw=scene / "points-raw" / header["sourceSha256"][:16],
             scene=scene, tiles={f["key"]: f["url"] for f in ortho["tiles"]["files"]}, TS=ortho["tiles"]["tileSize"], cache={})
    G["RES"] = 2 * math.pi * EARTH / (G["TS"] * 2**18)


# --- the same float64 arithmetic as build_vegetation.py, step for step ---
def l93_to_local(x, y):
    n, c, xs, ys, e = 0.7256077650, 11754255.426, 700000.0, 12655612.050, 0.0818191910428158
    dx, dy = x - xs, ys - y
    lon = math.radians(3) + np.arctan2(dx, dy) / n
    iso = -np.log(np.hypot(dx, dy) / c) / n
    lat = 2 * np.arctan(np.exp(iso)) - math.pi / 2
    for _ in range(6):
        s = np.sin(lat)
        lat = 2 * np.arctan(((1 + e * s) / (1 - e * s)) ** (e / 2) * np.exp(iso)) - math.pi / 2
    return (EARTH * lon - G["ox"]) * G["cos0"], (EARTH * np.log(np.tan(math.pi / 4 + lat / 2)) - G["oy"]) * G["cos0"]


def ortho_rgb(x, y):
    """The orthophoto colour of each point, read as build_vegetation.py reads it,
    from one mosaic of the z18 tiles decoded once (build_mosaic)."""
    TS, RES, cos0 = G["TS"], G["RES"], G["cos0"]
    px = (x / cos0 + G["ox"] + math.pi * EARTH) / RES
    py = (math.pi * EARTH - (y / cos0 + G["oy"])) / RES
    tx, ty = (px // TS).astype(np.int64), (py // TS).astype(np.int64)
    u = np.clip((px - tx * TS).astype(int), 0, TS - 1) + (tx - G["tx0"]) * TS
    v = np.clip((py - ty * TS).astype(int), 0, TS - 1) + (ty - G["ty0"]) * TS
    return G["mosaic"][v, u]


def mosaic_bounds(box):
    """z18 tiles over a scene rectangle (x0, y0, x1, y1): every point of the files lies in it."""
    TS, RES, cos0 = G["TS"], G["RES"], G["cos0"]
    px = (np.array([box[0], box[2]]) / cos0 + G["ox"] + math.pi * EARTH) / RES
    py = (math.pi * EARTH - (np.array([box[1], box[3]]) / cos0 + G["oy"])) / RES
    return int(px.min() // TS), int(px.max() // TS), int(py.min() // TS), int(py.max() // TS)


def attach_mosaic(name, shape, tx0, ty0):
    """The mosaic is one block of shared memory (no file): every worker maps it."""
    from multiprocessing import shared_memory
    if G.get("mosaic_name") != name:
        try:  # the creator unlinks it, a worker only maps it
            shm = shared_memory.SharedMemory(name=name, track=False)
        except TypeError:  # Python < 3.13: workers share the creator's resource tracker
            shm = shared_memory.SharedMemory(name=name)
        G.update(mosaic_shm=shm, mosaic_name=name, mosaic=np.ndarray(shape, np.uint8, buffer=shm.buf), tx0=tx0, ty0=ty0)


def decode_tile(job):
    from PIL import Image
    name, shape, tx, ty, tx0, ty0 = job
    url = G["tiles"].get(f"18/{tx}/{ty}")
    if url:
        attach_mosaic(name, shape, tx0, ty0)
        TS = G["TS"]
        G["mosaic"][(ty - ty0) * TS:(ty - ty0 + 1) * TS, (tx - tx0) * TS:(tx - tx0 + 1) * TS] = np.asarray(Image.open(G["scene"] / "points-imagery" / url).convert("RGB"))
    return 1


def build_mosaic(pool, box):
    from multiprocessing import shared_memory
    tx0, tx1, ty0, ty1 = mosaic_bounds(box)
    TS = G["TS"]
    shape = ((ty1 - ty0 + 1) * TS, (tx1 - tx0 + 1) * TS, 3)
    shm = shared_memory.SharedMemory(create=True, size=int(np.prod(shape)))
    np.ndarray(shape, np.uint8, buffer=shm.buf)[:] = 90  # where no tile exists: the grey of build_vegetation.py
    sum(pool.imap_unordered(decode_tile, [(shm.name, shape, tx, ty, tx0, ty0) for tx in range(tx0, tx1 + 1) for ty in range(ty0, ty1 + 1)]))
    return shm, (shm.name, shape, tx0, ty0)


def projected(f, half):
    """Scene-frame float64 coordinates and orthophoto colour of the vegetation returns of one source file."""
    b = f["bounds"]
    t0 = time.perf_counter()
    pts = np.frombuffer(zlib.decompress((G["raw"] / f["url"]).read_bytes(), 31), G["dtype"])
    t1 = time.perf_counter()
    pts = pts[(pts["classification"] >= 3) & (pts["classification"] <= 5)]
    x, y = l93_to_local(pts["X"] * 0.01, pts["Y"] * 0.01)
    x = np.clip(x, b[0], b[2] - 1e-6)
    y = np.clip(y, b[1], b[3] - 1e-6)
    z = pts["Z"] * 0.01 - G["z0"]
    if half is not None:
        keep = (np.abs(x) <= half) & (np.abs(y) <= half)
        x, y, z = x[keep], y[keep], z[keep]
    t2 = time.perf_counter()
    rgb = ortho_rgb(x, y)
    t3 = time.perf_counter()
    return np.stack([x, y, z], 1), rgb, (t1 - t0, t2 - t1, t3 - t2)


def voxel_points(xyz, rgb):
    """Packed cell, offset from the cell centre (two f32) and payload of each return."""
    cells = np.floor((xyz + 1024) / VOXEL).astype(np.int64)
    q = np.clip(np.floor((xyz - (cells * VOXEL - 1024)) / VOXEL * 256), 0, 255).astype(np.uint8)
    d = xyz - (cells * VOXEL - 1024 + VOXEL / 2)
    hi = d.astype(np.float32)
    d = np.concatenate([hi, (d - hi).astype(np.float32)], 1)
    packed = ((cells[:, 0] << (2 * BITS)) | (cells[:, 1] << BITS) | cells[:, 2]).astype(np.uint32)
    return packed, d, np.concatenate([q, rgb], 1)


def chunk_job(job):
    """Source files -> one IXPT chunk. With a cache file, the projected returns
    are read from it, or written to it the first time."""
    path, files, half, cache, mosaic = job
    if mosaic:
        attach_mosaic(*mosaic)
    tm = np.zeros(6)  # inflate, project, ortho, cache, cells, write
    if cache and os.path.exists(cache):
        t0 = time.perf_counter()
        raw = np.fromfile(cache, np.uint8)
        n = int(raw[:8].view(np.uint64)[0])
        xyz = raw[8:8 + 24 * n].view(np.float64).reshape(n, 3)
        rgb = raw[8 + 24 * n:8 + 27 * n].reshape(n, 3)
        tm[3] += time.perf_counter() - t0
    else:
        parts = [projected(f, half) for f in files]
        xyz = np.concatenate([p[0] for p in parts])
        rgb = np.concatenate([p[1] for p in parts])
        for p in parts:
            tm[:3] += p[2]
        if cache:
            t0 = time.perf_counter()
            with open(cache + ".tmp", "wb") as fh:
                fh.write(np.uint64(len(xyz)).tobytes())
                fh.write(np.ascontiguousarray(xyz).tobytes())
                fh.write(np.ascontiguousarray(rgb).tobytes())
            os.replace(cache + ".tmp", cache)
            tm[3] += time.perf_counter() - t0
    t0 = time.perf_counter()
    c, d, p = voxel_points(xyz, rgb)
    t1 = time.perf_counter()
    with open(path, "wb") as fh:
        fh.write(b"IXPT" + struct.pack("<IQIIQ", 1, len(c), p.shape[1], BITS, 0))
        fh.write(c.tobytes())
        fh.write(np.ascontiguousarray(d.T).tobytes())
        fh.write(p.tobytes())
    tm[4] += t1 - t0
    tm[5] += time.perf_counter() - t1
    return path, len(c), list(tm)


def read_chunk(path):
    raw = open(path, "rb").read()
    assert raw[:4] == b"IXPT"
    _, n, w, bits, _ = struct.unpack("<IQIIQ", raw[4:32])
    at = 32
    cell = np.frombuffer(raw, np.uint32, n, at); at += 4 * n
    d = np.frombuffer(raw, np.float32, 6 * n, at).reshape(6, n); at += 24 * n
    pay = np.frombuffer(raw, np.uint8, w * n, at).reshape(n, w)
    return cell, d, pay, bits


def location_keys(cell, bits, mask, offset, depth):
    """Location bits, left aligned in a uint64, of packed cells: sdk-js Space._encode on integer cells."""
    axes = [(cell >> np.uint32(2 * bits - a * bits)) & np.uint32((1 << bits) - 1) for a in range(3)]
    used = [bits] * 3
    key = np.zeros(len(cell), np.uint64)
    for l in range(depth):
        idx = np.zeros(len(cell), np.uint32)
        for n in range(6):
            a = mask[l * 6 + n]
            used[a] -= 1
            idx = (idx << np.uint32(1)) | ((axes[a] >> np.uint32(used[a])) & np.uint32(1))
        key |= ((idx + np.uint32(offset[l])) & np.uint32(63)).astype(np.uint64) << np.uint64(58 - 6 * l)
    return key


def absolute(n, cx, cy, cz, s):
    """Sums about the voxel centre (s: [k][9]: dx dy dz dxx dxy dxz dyy dyz dzz) -> absolute moments."""
    sx, sy, sz, sxx, sxy, sxz, syy, syz, szz = s.T
    return np.stack([n * cx + sx, n * cy + sy, n * cz + sz,
                     n * cx * cx + 2 * cx * sx + sxx, n * cx * cy + cx * sy + cy * sx + sxy, n * cx * cz + cx * sz + cz * sx + sxz,
                     n * cy * cy + 2 * cy * sy + syy, n * cy * cz + cy * sz + cz * sy + syz, n * cz * cz + 2 * cz * sz + szz], 1)


def records_numpy(chunks, tables, out, inputs, log):
    mask, offset = tables["mask"], tables["offset"]
    keys, mets, pays, offs, t = [], [], [], [], {"read": 0, "key": 0, "sort": 0, "reduce": 0, "gather": 0}
    for path in chunks:
        t0 = time.perf_counter()
        cell, d, pay, bits = read_chunk(path)
        t1 = time.perf_counter()
        key = location_keys(cell, bits, mask, offset, DEPTH)
        t2 = time.perf_counter()
        order = np.argsort(key, kind="stable")
        ks = key[order]
        t3 = time.perf_counter()
        starts = np.flatnonzero(np.r_[True, ks[1:] != ks[:-1]])
        n = np.diff(np.r_[starts, len(ks)]).astype(np.float64)
        dx, dy, dz = (d[i][order].astype(np.float64) + d[i + 3][order] for i in range(3))
        cols = np.stack([dx, dy, dz, dx * dx, dx * dy, dx * dz, dy * dy, dy * dz, dz * dz], 1)
        s = np.add.reduceat(cols, starts, axis=0)
        rgb = np.add.reduceat(pay[order][:, 3:6].astype(np.int64), starts, axis=0) / 255
        c = cell[order[starts]].astype(np.int64)
        centre = [((c >> (2 * bits - a * bits)) & ((1 << bits) - 1)) * VOXEL - 1024 + VOXEL / 2 for a in range(3)]
        m = np.concatenate([n[:, None], absolute(n, *centre, s), rgb], 1)
        t4 = time.perf_counter()
        pays.append(pay[order])
        offs.append(starts)
        keys.append(ks[starts]), mets.append(m)
        t5 = time.perf_counter()
        for k, v in zip(t, (t1 - t0, t2 - t1, t3 - t2, t4 - t3, t5 - t4)):
            t[k] += v
    t0 = time.perf_counter()
    # Voxels nest in source files, so chunk records never share a key: one sort of the records orders them all.
    rec_n = [len(k) for k in keys]
    key = np.concatenate(keys)
    order = np.argsort(key, kind="stable")
    met = np.concatenate(mets)[order]
    # payload of record r: its points, contiguous in its chunk's sorted payload (gathered point by point)
    w = pays[0].shape[1] if pays else 6
    base = np.cumsum([0] + [len(p) for p in pays])[:-1]
    start = np.concatenate([o + b for o, b in zip(offs, base)])
    size = np.concatenate([np.diff(np.r_[o, len(p)]) for o, p in zip(offs, pays)])
    allpay = np.concatenate(pays)
    start, size = start[order], size[order]
    pt_off = np.r_[0, np.cumsum(size)].astype(np.int64)
    idx = np.repeat(start - pt_off[:-1], size)
    idx += np.arange(int(pt_off[-1]), dtype=np.int64)
    payload = allpay[idx].reshape(-1)
    del idx, allpay
    pay_off = (pt_off * w).astype(np.uint64)
    if PAYLOAD == "json":
        payload, pay_off = ixp.json_strings(payload, pay_off)
    t1 = time.perf_counter()
    man = ixp.write_batch(out, COLLECTION, key[order], DEPTH, b"v", met, pay_off, payload, inputs=inputs, metric_names=METRICS,
                          payload_encoding=PAYLOAD)
    t2 = time.perf_counter()
    t.update(merge=t1 - t0, write=t2 - t1)
    log(stage="records", backend="numpy", records=int(man["records"]), seconds={k: round(v, 3) for k, v in t.items()})
    return man


def batch_id(inputs):
    import hashlib
    return hashlib.sha256(json.dumps(inputs, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def file_sha(path):
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("root", type=Path)
    ap.add_argument("out", type=Path)
    ap.add_argument("tables", type=Path)
    ap.add_argument("--half", type=float, default=None)
    ap.add_argument("--workers", type=int, default=os.cpu_count())
    ap.add_argument("--chunk-points", type=int, default=8_000_000)
    ap.add_argument("--backend", default="numpy", choices=["numpy", "metal", "none"])
    ap.add_argument("--metal", default=None, help="prep-metal binary")
    ap.add_argument("--keep-chunks", action="store_true")
    ap.add_argument("--cache", type=Path, default=None, help="keep the projected returns here; a rerun starts from them")
    ap.add_argument("--payload", default="json", choices=["json", "binary"], help="payload bytes: a JSON string of base64 as today, or raw")
    args = ap.parse_args()
    tables = json.loads(args.tables.read_text())[COLLECTION]
    global PAYLOAD
    PAYLOAD = args.payload
    logf = open(args.out.with_suffix(".log.jsonl") if args.out.suffix else Path(str(args.out) + ".log.jsonl"), "a")

    def log(**kw):
        line = json.dumps(kw)
        print(line, flush=True)
        logf.write(line + "\n"), logf.flush()

    init(args.root)
    header = json.loads((args.root / "data/world/anglet-1km/manifest.json").read_text())
    files = sorted(header["files"], key=lambda f: f["url"])
    files = [f for f in files if sum(f["classificationCounts"].get(k, 0) for k in "345") > 0]
    if args.half is not None:
        h = args.half
        files = [f for f in files if not (f["bounds"][2] <= -h or f["bounds"][0] >= h or f["bounds"][3] <= -h or f["bounds"][1] >= h)]
    chunks_dir = args.out / "chunks"
    chunks_dir.mkdir(parents=True, exist_ok=True)
    jobs, cur, cnt = [], [], 0
    # Jobs of about 1/4 of a chunk keep the 8 workers busy to the end; a job is one chunk file.
    per_job = max(1, args.chunk_points // 4)
    for f in files:
        cur.append(f)
        cnt += sum(f["classificationCounts"].get(k, 0) for k in "345")
        if cnt >= per_job:
            jobs.append(cur)
            cur, cnt = [], 0
    if cur:
        jobs.append(cur)
    # Inputs of the batch: the raw source hash (the manifest names it), the orthophoto manifest, the code, the options.
    ortho_sha = file_sha(args.root / "public/world/anglet-1km/points-imagery/manifest.json")
    inputs = {"tool": "prep vegetation 1", "sources": {
        "points-raw": header["sourceSha256"], "points-imagery/manifest.json": ortho_sha,
        "vegetation.py": file_sha(__file__), "ixp.py": file_sha(ixp.__file__)},
        "options": {"half": str(args.half), "depth": str(DEPTH), "collection": COLLECTION, "payload": args.payload}}
    cache = None
    if args.cache:
        # Projected returns depend on the sources, the frame and the cut into jobs, not on the voxel.
        key = batch_id({"tool": "prep vegetation points 1", "sources": {"points-raw": header["sourceSha256"], "ortho": ortho_sha,
                        "recipe": file_sha(args.root / "data/world/anglet-1km/recipe.json"), "front": FRONT},
                        "options": {"half": str(args.half), "jobPoints": str(per_job)}})
        cache = args.cache / key[:16]
        cache.mkdir(parents=True, exist_ok=True)
    caches = [str(cache / f"j-{i:05d}.bin") if cache else None for i in range(len(jobs))]
    cached = cache is not None and all(os.path.exists(c) for c in caches)

    t0 = time.perf_counter()
    tm, npts = np.zeros(6), 0
    shm, mosaic = None, None
    with Pool(args.workers, initializer=init, initargs=(str(args.root),)) as pool:
        if not cached:
            box = [min(f["bounds"][0] for f in files), min(f["bounds"][1] for f in files),
                   max(f["bounds"][2] for f in files), max(f["bounds"][3] for f in files)]
            shm, mosaic = build_mosaic(pool, box)
        tmo = time.perf_counter() - t0
        jobs = [(str(chunks_dir / f"c-{i:05d}.ixpt"), j, args.half, caches[i], mosaic) for i, j in enumerate(jobs)]
        done = []
        for path, n, t in pool.imap_unordered(chunk_job, jobs):
            done.append(path)
            npts += n
            tm += t
    if shm:
        shm.close()
        try:
            shm.unlink()
        except FileNotFoundError:
            pass
    done.sort()
    t1 = time.perf_counter()
    log(stage="points", files=len(files), chunks=len(done), points=npts, seconds=round(t1 - t0, 3), from_cache=cached,
        mosaic_seconds=round(tmo, 3), points_per_s=round(npts / (t1 - t0)),
        cpu_seconds=dict(zip(["inflate", "project", "ortho", "cache", "cells", "write"], np.round(tm, 2).tolist())), workers=args.workers)
    if args.backend == "numpy":
        records_numpy(done, tables, str(args.out / "batch"), inputs, log)
    elif args.backend == "metal":
        import subprocess
        spec = {"collection": COLLECTION, "depth": DEPTH, "voxel": VOXEL, "origin": -1024, "bits": BITS,
                "mask": tables["mask"][: 6 * DEPTH], "offset": tables["offset"][:DEPTH], "id": "v",
                "splitDepth": 2, "partBytes": 64 << 20, "zoneDepths": [0, DEPTH - 1], "metricNames": METRICS,
                "inputs": inputs, "batchID": batch_id(inputs), "batchPoints": args.chunk_points, "payloadEncoding": args.payload,
                "chunks": done, "out": str(args.out / "batch")}
        (args.out / "spec.json").write_text(json.dumps(spec))
        r = subprocess.run([args.metal, str(args.out / "spec.json")], capture_output=True, text=True)
        sys.stdout.write(r.stdout), sys.stderr.write(r.stderr)
        for line in r.stdout.splitlines():
            if line.startswith("{"):
                logf.write(line + "\n")
        if r.returncode:
            sys.exit(r.returncode)
    t2 = time.perf_counter()
    import resource
    rss = lambda who: round(resource.getrusage(who).ru_maxrss / (1 if sys.platform == "darwin" else 1 / 1024) / 1e6)
    log(stage="total", backend=args.backend, seconds=round(t2 - t0, 3), points_seconds=round(t1 - t0, 3), records_seconds=round(t2 - t1, 3),
        peak_rss_mb={"driver": rss(resource.RUSAGE_SELF), "largest_child": rss(resource.RUSAGE_CHILDREN)})
    if not args.keep_chunks:
        for p in done:
            os.remove(p)


if __name__ == "__main__":
    main()
