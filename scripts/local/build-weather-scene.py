#!/usr/bin/env python3
"""Add a local temperature window and coarse weather to an existing small 3D sample."""
import argparse, hashlib, json, math, re, shutil, subprocess, tarfile
from pathlib import Path
ALPHABET='0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_'
INDEX={c:i for i,c in enumerate(ALPHABET)}

def bounds(location,collection):
    lo,hi=[-90.,-180.],[90.,180.]
    for level,c in enumerate(location):
        word=(INDEX[c]-INDEX[collection[level%len(collection)]])%64
        for bit in range(5,-1,-1):
            d=(level*6+5-bit)%2; mid=(lo[d]+hi[d])/2
            if word & (1<<bit): lo[d]=mid
            else: hi[d]=mid
    return lo,hi

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    for name in ['sample','weather','prep','out']:ap.add_argument('--'+name,type=Path,required=True)
    ap.add_argument('--radius-km',type=float,default=30)
    a=ap.parse_args()
    if a.out.exists():ap.error('choose a fresh output directory')
    a.out.mkdir(parents=True)
    batches=a.out/'batches';shutil.copytree(a.sample,batches)
    exports=a.out/'weather';exports.mkdir()
    # Match the unchanged source scene frame; no coordinate or record re-encoding.
    lon,lat=-1.520707,43.484986
    radius=a.radius_km*1000;scale=math.pi*6378137/180;cos=math.cos(math.radians(lat))
    counts={}
    for src in sorted(a.weather.glob('*.ndjson')):
        if not src.name.startswith('Tempe'):
            shutil.copy2(src,exports/src.name);continue
        prefix_cache={};count=0
        with src.open() as f,(exports/src.name).open('w') as dest:
            for line in f:
                m=re.search(r'"Location"\s*:\s*"([^"]+)"',line)
                if not m:raise ValueError('source record without Location')
                location=m[1];prefix=location[:3];collection=src.stem
                if prefix not in prefix_cache:
                    lo,hi=bounds(prefix,collection)
                    prefix_cache[prefix]=(lo[0]<=lat+radius/scale and hi[0]>=lat-radius/scale and lo[1]<=lon+radius/(scale*cos) and hi[1]>=lon-radius/(scale*cos))
                if not prefix_cache[prefix]:continue
                lo,hi=bounds(location,collection)
                x=(((lo[1]+hi[1])/2)-lon)*scale*cos;y=(((lo[0]+hi[0])/2)-lat)*scale
                if x*x+y*y<=radius*radius:dest.write(line);count+=1
        if count==0:raise ValueError('empty temperature window')
        counts[collection]=count;print(collection,count,flush=True)
    subprocess.run([str(a.prep.resolve()),'ndjson','-out',str(batches),*[str(p) for p in sorted(exports.glob('*.ndjson'))]],check=True)
    for directory in sorted(batches.iterdir()):
        if not directory.is_dir():continue
        subprocess.run([str(a.prep.resolve()),'verify',str(directory)],check=True)
        m=json.loads((directory/'manifest.json').read_text());counts[m['collection']]=m['records']
    metadata=json.loads((batches/'sample.json').read_text())
    metadata.update(name='indexus-sample-3d-weather-v1',weather={'run':'AROME archive beginning 2025-01-28','temperature_radius_km':a.radius_km,'coarse_variables':'Original prepared France grids; no new acquisition'},collections=counts)
    (batches/'sample.json').write_text(json.dumps(metadata,indent=2))
    archive=a.out/'indexus-sample-3d-weather-v1.tar.xz'
    with tarfile.open(archive,'w:xz',preset=6) as t:t.add(batches,arcname='indexus-sample-3d-weather-v1')
    digest=hashlib.sha256(archive.read_bytes()).hexdigest()
    Path(str(archive)+'.sha256').write_text(f'{digest}  {archive.name}\n')
    print(json.dumps({'bytes':archive.stat().st_size,'sha256':digest,'collections':counts}),flush=True)
if __name__=='__main__':main()
