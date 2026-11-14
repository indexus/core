"""Lambert-93 (RGF93, ellipsoïde GRS80), les formules de l'IGN (ALG0003 et
ALG0004), et la grille des dalles LiDAR HD de 1 km.

Une dalle LiDAR HD s'appelle LHD_FXX_<x>_<y>_PTS_..._LAMB93_IGN69 : x est le
kilomètre de son bord ouest, y celui de son bord nord (la dalle 0334_6276
couvre [334 000, 335 000] x [6 275 000, 6 276 000]).

Le repère de la scène : returns.l93_to_local (la même arithmétique, ici avec
le décalage des pavés).
"""

import math

import numpy as np

N, C, XS, YS, E = 0.7256077650, 11754255.426, 700000.0, 12655612.050, 0.0818191910428158
LON0 = math.radians(3.0)
EARTH = 6378137.0


def to_l93(lng, lat):
    """(x, y) Lambert-93 de degrés WGS84 (RGF93 : la même chose à moins d'un mètre)."""
    lam, phi = np.radians(np.asarray(lng, np.float64)), np.radians(np.asarray(lat, np.float64))
    s = np.sin(phi)
    iso = np.log(np.tan(math.pi / 4 + phi / 2) * ((1 - E * s) / (1 + E * s)) ** (E / 2))
    r = C * np.exp(-N * iso)
    g = N * (lam - LON0)
    return XS + r * np.sin(g), YS - r * np.cos(g)


def from_l93(x, y):
    """(lng, lat) degrés de Lambert-93 (latitude itérée, comme returns.l93_to_local)."""
    dx, dy = np.asarray(x, np.float64) - XS, YS - np.asarray(y, np.float64)
    lon = LON0 + np.arctan2(dx, dy) / N
    iso = -np.log(np.hypot(dx, dy) / C) / N
    lat = 2 * np.arctan(np.exp(iso)) - math.pi / 2
    for _ in range(6):
        s = np.sin(lat)
        lat = 2 * np.arctan(((1 + E * s) / (1 - E * s)) ** (E / 2) * np.exp(iso)) - math.pi / 2
    return np.degrees(lon), np.degrees(lat)


def l93_to_local(x, y, origin, shift=(0.0, 0.0)):
    """Mètres de la scène (moins shift) de Lambert-93 : l'arithmétique de returns.l93_to_local, pas à pas."""
    lon0, lat0 = origin
    cos0 = math.cos(math.radians(lat0))
    ox = EARTH * math.radians(lon0)
    oy = EARTH * math.log(math.tan(math.pi / 4 + math.radians(lat0) / 2))
    dx, dy = x - XS, YS - y
    lon = math.radians(3) + np.arctan2(dx, dy) / N
    iso = -np.log(np.hypot(dx, dy) / C) / N
    lat = 2 * np.arctan(np.exp(iso)) - math.pi / 2
    for _ in range(6):
        s = np.sin(lat)
        lat = 2 * np.arctan(((1 + E * s) / (1 - E * s)) ** (E / 2) * np.exp(iso)) - math.pi / 2
    return (EARTH * lon - ox) * cos0 - shift[0], (EARTH * np.log(np.tan(math.pi / 4 + lat / 2)) - oy) * cos0 - shift[1]


def dalle_name(kx, ky):
    """Nom court d'une dalle : kilomètre ouest, kilomètre nord."""
    return f"{kx:04d}_{ky:04d}"


def dalle_bounds(kx, ky):
    """[x0, y0, x1, y1] Lambert-93 de la dalle (ouest kx km, nord ky km)."""
    return (kx * 1000.0, (ky - 1) * 1000.0, (kx + 1) * 1000.0, ky * 1000.0)


def dalles_of_zone(zone_l93, margin=0.0):
    """Les dalles de 1 km qui touchent le contour (en Lambert-93) ou en sont à moins de `margin` m, triées."""
    x0, y0, x1, y1 = zone_l93.bounds
    out = []
    for kx in range(int(math.floor((x0 - margin) / 1000)), int(math.floor((x1 + margin) / 1000)) + 1):
        for ky in range(int(math.floor((y0 - margin) / 1000)) + 1, int(math.floor((y1 + margin) / 1000)) + 2):
            if zone_l93.rect_distance(*dalle_bounds(kx, ky)) <= margin:
                out.append((kx, ky))
    return sorted(out)
