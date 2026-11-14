"""Prepared returns: the LiDAR HD source of the scene, decoded once.

One file per 32 m source tile, every class kept, coordinates in the scene
frame (float64, as build_vegetation.py computes them, clipped to the tile:
the source tile assignment is authoritative), the orthophoto colour
resolved. Every later build (vegetation, crowns, gps canopy, ground,
roofs) starts from these files and skips the inflate, the projection and the
colour, which are 80 % of the work.

Usage: python3 returns.py <experiences dir> <prep dir>    (writes <prep dir>/lidar/<key>/)

The directory name is the first 16 hex of the SHA-256 of the inputs (the raw
source hash, the recipe, the orthophoto manifest, the format version), so a
changed input is a new directory and an unchanged one is skipped. Tiles are
written atomically; manifest.json is written last and marks the set complete.

IXRT tile, little-endian:
  header 64 B  "IXRT" | u32 version 1 | u32 n | u32 0 | f64 x0, y0, x1, y1 (tile, scene metres) | f64 z0 | 8 x 0
  [5]u32       start of each group, then n: ground (class 2), vegetation (3-5), building (6), other;
               returns keep the file order inside a group (payload order depends on it)
  [n]f64 x | [n]f64 y | [n]i32 Z (source cm: z = Z * 0.01 - z0) | [n][3]u8 rgb | [n]u16 intensity
  [n]u8 return bits | [n]u8 classification
27 bytes per return.
"""

import hashlib, json, math, os, struct, subprocess, sys, threading, time, zlib
from multiprocessing import Pool
from pathlib import Path
import numpy as np

GROUPS = {"ground": 0, "vegetation": 1, "building": 2, "other": 3}
VERSION = "1"  # of the arithmetic and the layout: part of the key, bump when either changes
EARTH = 6378137.0
HEADER = 64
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
             scene=scene, tiles={f["key"]: f["url"] for f in ortho["tiles"]["files"]}, TS=ortho["tiles"]["tileSize"])
    G["RES"] = 2 * math.pi * EARTH / (G["TS"] * 2**18)


def file_sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def batch_id(inputs):
    return hashlib.sha256(json.dumps(inputs, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


# --- memory: a budget from the machine, and the peak of the whole process tree ---
def physical_memory():
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (ValueError, OSError, AttributeError):
        return int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True).stdout)


def budget():
    """Bytes the whole pipeline may hold: 2 GiB, or an eighth of the machine if that is less."""
    return min(2 << 30, physical_memory() // 8)


class Peak:
    """Samples the resident memory of this process and all its descendants (ps, every 0.2 s)."""

    def __init__(self):
        self.peak, self.stop = 0, threading.Event()
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        me = os.getpid()
        while not self.stop.is_set():
            try:
                out = subprocess.run(["ps", "-A", "-o", "pid=,ppid=,rss="], capture_output=True, text=True).stdout
                kids, rss = {}, {}
                for line in out.splitlines():
                    p, pp, r = map(int, line.split())
                    kids.setdefault(pp, []).append(p)
                    rss[p] = r
                todo, total = [me], 0
                while todo:
                    p = todo.pop()
                    total += rss.get(p, 0)
                    todo += kids.get(p, [])
                self.peak = max(self.peak, total * 1024)
            except Exception:
                pass
            self.stop.wait(0.2)

    def mb(self):
        return round(self.peak / 1e6)


# --- the float64 arithmetic of build_vegetation.py, step for step ---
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
    sum(pool.imap_unordered(decode_tile, [(shm.name, shape, tx, ty, tx0, ty0) for tx in range(tx0, tx1 + 1) for ty in range(ty0, ty1 + 1)], chunksize=4))
    return shm, (shm.name, shape, tx0, ty0)


# --- one tile ---
def tile_job(job):
    """One source file -> one IXRT file (atomically)."""
    f, out, mosaic = job
    attach_mosaic(*mosaic)
    b = f["bounds"]
    t0 = time.perf_counter()
    pts = np.frombuffer(zlib.decompress((G["raw"] / f["url"]).read_bytes(), 31), G["dtype"])
    t1 = time.perf_counter()
    cls = pts["classification"]
    group = np.where(cls == 2, 0, np.where((cls >= 3) & (cls <= 5), 1, np.where(cls == 6, 2, 3))).astype(np.uint8)
    order = np.argsort(group, kind="stable")
    pts, group = pts[order], group[order]
    x, y = l93_to_local(pts["X"] * 0.01, pts["Y"] * 0.01)
    x = np.clip(x, b[0], b[2] - 1e-6)
    y = np.clip(y, b[1], b[3] - 1e-6)
    t2 = time.perf_counter()
    rgb = ortho_rgb(x, y)
    t3 = time.perf_counter()
    n = len(pts)
    start = np.searchsorted(group, np.arange(5)).astype("<u4")
    with open(out + ".tmp", "wb") as fh:
        fh.write(b"IXRT" + struct.pack("<III4dd8x", 1, n, 0, *b, G["z0"]))
        fh.write(start.tobytes())
        fh.write(x.astype("<f8").tobytes()), fh.write(y.astype("<f8").tobytes()), fh.write(pts["Z"].astype("<i4").tobytes())
        fh.write(np.ascontiguousarray(rgb).tobytes()), fh.write(pts["intensity"].astype("<u2").tobytes()), fh.write(pts["bit_fields"].tobytes())
        fh.write(pts["classification"].tobytes())
    os.replace(out + ".tmp", out)
    t4 = time.perf_counter()
    return n, (t1 - t0, t2 - t1, t3 - t2, t4 - t3)


def read_tile(path, group="vegetation", fields=("x", "y", "Z", "rgb")):
    """Columns of the returns of one group of one IXRT tile, read in place."""
    g = GROUPS[group]
    with open(path, "rb") as fh:
        head = fh.read(HEADER + 4 * 5)
        assert head[:4] == b"IXRT", path
        n = struct.unpack("<I", head[8:12])[0]
        out = {"bounds": struct.unpack("<4d", head[16:48]), "z0": struct.unpack("<d", head[48:56])[0]}
        start = np.frombuffer(head, "<u4", 5, HEADER)
        a, b = int(start[g]), int(start[g + 1])
        base = HEADER + 4 * 5
        layout = {"x": ("<f8", 1, 0), "y": ("<f8", 1, 8 * n), "Z": ("<i4", 1, 16 * n), "rgb": ("u1", 3, 20 * n),
                  "intensity": ("<u2", 1, 23 * n), "bits": ("u1", 1, 25 * n), "class": ("u1", 1, 26 * n)}
        for k in fields:
            dt, w, at = layout[k]
            fh.seek(base + at + a * w * np.dtype(dt).itemsize)
            col = np.fromfile(fh, dt, (b - a) * w)
            out[k] = col.reshape(-1, 3) if w == 3 else col
    return out


def prepare(root, prep_dir, workers=None, log=print, half=None):
    """Builds (or finds) the prepared returns of the scene (or of the tiles
    within `half` metres of the origin, for a test); returns their directory."""
    root, prep_dir = Path(root), Path(prep_dir)
    init(root)
    data = root / "data/world/anglet-1km"
    header = json.loads((data / "manifest.json").read_text())
    inputs = {"tool": "prep returns " + VERSION, "sources": {"points-raw": header["sourceSha256"], "recipe.json": file_sha(data / "recipe.json"),
              "points-imagery/manifest.json": file_sha(root / "public/world/anglet-1km/points-imagery/manifest.json")}}
    if half is not None:
        inputs["options"] = {"half": str(half)}
    key = batch_id(inputs)
    out = prep_dir / "lidar" / key[:16]
    if (out / "manifest.json").exists():
        return out
    out.mkdir(parents=True, exist_ok=True)
    files = sorted(header["files"], key=lambda f: f["url"])
    if half is not None:
        files = [f for f in files if not (f["bounds"][2] <= -half or f["bounds"][0] >= half or f["bounds"][3] <= -half or f["bounds"][1] >= half)]
    workers = workers or min(os.cpu_count(), 8)
    t0 = time.perf_counter()
    tm, total = np.zeros(4), 0
    with Pool(workers, initializer=init, initargs=(str(root),)) as pool:
        box = [min(f["bounds"][0] for f in files), min(f["bounds"][1] for f in files),
               max(f["bounds"][2] for f in files), max(f["bounds"][3] for f in files)]
        shm, mosaic = build_mosaic(pool, box)
        tmo = time.perf_counter() - t0
        jobs = [(f, str(out / f["url"].replace(".lasrecords.gz", ".ixrt")), mosaic) for f in files
                if not (out / f["url"].replace(".lasrecords.gz", ".ixrt")).exists()]
        for n, t in pool.imap_unordered(tile_job, jobs, chunksize=4):
            total += n
            tm += t
    shm.close()
    try:
        shm.unlink()
    except FileNotFoundError:
        pass
    tiles = [{"file": f["url"].replace(".lasrecords.gz", ".ixrt"), "bounds": f["bounds"], "count": f["count"],
              "classes": f["classificationCounts"]} for f in files]
    size = sum((out / t["file"]).stat().st_size for t in tiles)
    man = {"format": "indexus-returns-v1", "key": key, "inputs": inputs, "returns": sum(t["count"] for t in tiles), "bytes": size, "tiles": tiles}
    (out / "manifest.json").write_text(json.dumps(man, indent=1) + "\n")
    log(stage="returns", files=len(files), returns=int(total), bytes=size, seconds=round(time.perf_counter() - t0, 3),
        mosaic_seconds=round(tmo, 3), cpu_seconds=dict(zip(["inflate", "project", "colour", "write"], np.round(tm, 2).tolist())), workers=workers)
    return out


if __name__ == "__main__":
    peak = Peak()
    d = prepare(sys.argv[1], sys.argv[2], log=lambda **k: print(json.dumps(k), flush=True))
    print(json.dumps({"returns_dir": str(d), "peak_rss_mb": peak.mb()}))
