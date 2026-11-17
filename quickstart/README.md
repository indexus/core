# Indexus quickstart

Start Docker and open a small 3D scene of Anglet. The scene is the home page:
terrain, aerial imagery, buildings and trees remain visible while a timeline
controls archived weather. A compact floating panel controls the layers, their loaded-cell grids
and proximity search. No presentation page stands between you and
the scene.

The bundled data archive is **26,000,408 bytes** (26.00 MB compressed). It has
13 collections: six for the 300 m wide 3D scene, and seven for weather. The
small 3D-only archive remains a separate 9.76 MB preparation option.

This is a local preview. The proposed public image and sample release are not
published yet; a new user cannot pull them from GHCR/GitHub at this stage.

## Build the preview

Building needs Docker Desktop/Compose/BuildKit and matching `core`, `sdk`,
`dashboard` and `experiences` preview checkouts. The SDK must include the nearby
root/numeric fixes and GatewaySession's terminal-record option. Running an
already built image needs Docker and a recent Chrome or Edge with WebGPU.

The maintainers' sample tools reuse prepared source exports without downloading
raw LiDAR: first [`build-small-3d.py`](../scripts/local/build-small-3d.py), then
[`build-weather-scene.py`](../scripts/local/build-weather-scene.py). The second
adds temperature across metropolitan France at reduced resolution, preserving
native temperature detail in cells intersecting the 30 km Anglet window.
Outside that window, additive temperature metrics are grouped into real GPS
zones (12 bits per axis, roughly 5–10 km), without duplicating their descendants.
The existing coarse weather grids and 520 town series are retained.
It verifies all 13 batches with `prep verify` before archiving.

Put `indexus-sample-3d-weather-france-v1.tar.xz` in `quickstart/sample/`. Preserve the
matching SHA256. Override `INDEXUS_SAMPLE_SHA256` when rebuilding an archive;
Compose's default identifies the sample checked on 17 November 2026.

From `core/quickstart`:

```sh
docker compose up --build
```

Use `INDEXUS_SDK=../../sdk-js` if that is the SDK checkout's directory name.
Open [the scene](http://localhost:5174/). Drag and zoom the scene, use Play or
the time slider. A single floating **Layers** panel opens below the map icons.
Use its five checkboxes to remove and restore terrain relief, aerial imagery,
buildings/roofs, vegetation and weather. Disabling Weather hides the timeline,
city temperatures and weather readouts as well as the 2D/3D weather layers;
re-enabling it restores them at the selected hour. The eye beside each layer toggles
the ground footprints of its loaded cells, using retained caches only. Grids
update as cells load or leave the cache; 3D vegetation cells share their x/y
footprint. The **Grid depth** slider runs from 0 to the deepest retained level
of the active grids. It uses actual retained cells and never fabricates intermediate grids.
The **Weather** eye inspects nonempty read zones of the temperature cube
(`TempeAROME0128v2`), referenced by the current view's drawing plan. It does
not show the regional raster used to render clouds and rain. At coarser depths
it chooses an already loaded ancestor; an unread level retains the nearest
loaded parent. Unrelated cached zones and empty read responses are excluded.
The counter shows how many zones are included in the view. Native tile layers
without retained cells at a level stay empty. Moving the slider starts no reads. Nearby starts at **0 buildings**. **Search** loads the first five records;
the button then becomes **Next** to continue the same walk. **↻** restarts it. The panel shows only the building count; results stay on the map.
Numbered markers and labelled concentric rings show their order and distance.
Earlier roofs are blue, the latest page orange, and a hovered roof yellow.
Hover a returned building to see its indexed distance above the roof. Picking
uses projected roof bounds, not exact mesh triangles. Optional **ⓘ** details
combine its LiDAR/terrain heights, footprint and regional weather at the chosen
hour. These are approximate geometry and regional forecast values; no cadastral
area or building weather sensor is implied. Distances use indexed locations
from the scene centre, not entrances or distinct houses.

The timeline uses an **AROME archive beginning 28 January 2025**, not today's
weather. Temperature covers metropolitan France, with native detail around
Anglet and reduced detail elsewhere. Zoom out to see the national field and
city temperatures. The coarse atmospheric grids and town series come from the
same prepared France series.
The scene is a static 3D sample, not a record of buildings changing over time.
DVF, cadastral parcels and news are not bundled in this profile.

`docker compose down` stops the app and keeps the data volume. Set
`INDEXUS_PORT` if port 5174 is occupied. The published host port uses loopback.
The final image retains the SDK source exports and production dependencies;
its Rollup build tools stay in the build stage. Geometry, photo and weather are bundled. The default vector basemap uses a
local adapted Dark Matter style, with light/dark colours changed in place;
no MapTiler account or API key is needed. Tiles, fonts and sprites come from
OpenFreeMap and still require Internet. Credits and the preserved style notices
are served at `/basemap-notices.txt`. `VITE_MAP_STYLE_URL` remains an optional
build-time override for another compatible style.

## Pinned build inputs

The default Go, Node and Debian base images and the Dockerfile frontend use
multi-platform SHA256 index references; see [BASE-IMAGES.json](BASE-IMAGES.json).
They retain the exact bases used for the validated local images, with linux/arm64
and linux/amd64 descriptors checked in the registry. Updating a pin is an
explicit maintenance step followed by build/runtime and notice checks.

These defaults do not freeze apt repositories, named source checkouts, external
map resources or a future published image. Dependency lockfiles and the sample
checksum remain necessary. Build-argument overrides can select other bases.

## Validation and release gates

The France-temperature sample has 64,355 records across 13 collections; every
batch passes `prep verify`. The current source versions were built and checked
on linux/arm64 and linux/amd64 (the latter under Docker Desktop emulation).
On amd64, a fresh data volume and a restart return all 13 counts, reject demo
writes, and match 20 nearby records to building roofs. Ten weather locations,
including Ajaccio, agree with the prepared temperature aggregates. The 28 web
assets and preserved browser/basemap notices match between architectures.
These checks do not validate native amd64 hardware or browser GPU rendering.
Exact revisions and runtime evidence live in the launch journal. The latest UI
changes need a fresh browser visual check.
A local boot time is not a download-to-map result.

Source/Go licence files are preserved in the image; see [NOTICES.md](NOTICES.md).
Data provenance is recorded separately in [DATA-PROVENANCE.md](DATA-PROVENANCE.md),
including the Open-Meteo distribution of the archived AROME inputs.
Before public distribution: finish data/software notices and provenance, check
amd64 and a clean machine, publish approved artifacts, then have three people
outside the project start it unaided in under five minutes. No third-party gate
has been passed. The macOS alternative script is a separate, untested preview.

Indexus reads eventually updated summaries. There is no global snapshot or
automatic recovery from the loss of the single serving disk in this demo.
