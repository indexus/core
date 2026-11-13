#!/usr/bin/env bash
# Explore de bout en bout : Anglet 1 km (3D), météo et immobilier (DVF 2020)
# sur trois nœuds Indexus locaux, la gateway du dashboard et Explore.
#
#   scripts/local/explore.sh         lance tout, ou reprend ce qui manque
#   scripts/local/explore.sh stop    arrête tout ; les données restent
#
# Disposition attendue (voir docs/local-experiences.md) :
#   indexus/{core,sdk-js,dashboard,experiences}        dépôts de travail
#   indexus/_run/{core,sdk-js,dashboard,experiences}   worktrees lancés ici
#   indexus/_run/.data                                 binaires, nœuds, journaux
# L'ancienne base (indexus/core/.local/unified-experiences/backup.causal.db)
# n'est ouverte qu'en lecture, une fois, pour l'export.
#
# Variables (facultatives) :
#   EXPLORE_ORIGIN   dossier des dépôts de travail (défaut : parent de _run)
#   EXPLORE_OLD      dossier de l'ancien montage (défaut : $EXPLORE_ORIGIN/core/.local/unified-experiences)
#   EXPLORE_DATA     état du nouveau montage (défaut : _run/.data)
#   INDEXUS_GO_ENV   fichier à sourcer avant go (une chaîne d'outils sans Go 1.26)
set -euo pipefail

CORE="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RUN="$(dirname "$CORE")"
ORIGIN="${EXPLORE_ORIGIN:-$(dirname "$RUN")}"
OLD="${EXPLORE_OLD:-$ORIGIN/core/.local/unified-experiences}"
DATA="${EXPLORE_DATA:-$RUN/.data}"
BIN="$DATA/bin"
LOGS="$DATA/logs"
PIDS="$DATA/pids"

NETWORK=indexus-explore-local
ISSUER_PORT=22030
P2P_PORTS="21031 21032 21033"   # monitoring = p2p - 2000, la convention du dashboard
GATEWAY_PORT=3847
EXPLORE_PORT=5174
ISSUER="http://127.0.0.1:$ISSUER_PORT"
ENDPOINTS="http://127.0.0.1:21031,http://127.0.0.1:21032,http://127.0.0.1:21033"

# Ce qu'Explore lit, à petite échelle (passer à plus grand : élargir WITHIN) :
#  - la scène 3D Anglet 1 km, sans les points bruts (Explore ne les lit pas) :
#    blocs de contenu world/anglet-1km/… et collections natives Ang… ;
#  - le catalogue des scènes et la météo (data/indexus/arome/, AromeWinter00001) ;
#  - DVF limité au pays basque : locations sous WITHIN, une fois traduites.
# Les variantes « Agrégats » 200 m du catalogue n'ont pas de données dans la
# base : Explore les saute.
SCENE=world/anglet-1km
COLLECTIONS="DvFMV2020idx0001,AromeWinter00001,Ang*"
CONTENT_PATHS="world/catalogue.json,$SCENE/points-ign/,$SCENE/points-lod/,$SCENE/points-scene/,$SCENE/points-imagery/,$SCENE/coarse-proxy/,data/indexus/arome/"
TRANSLATE="DvFMV2020idx0001"
WITHIN="DvFMV2020idx0001:qug"   # ~40 x 55 km autour d'Anglet
EXPORT="$DATA/export/explore.ndjson"

step() { printf '\n%s\n' "== $*"; }
info() { printf '   %s\n' "$*"; }
die() {
  printf '\nERREUR : %s\n' "$1" >&2
  shift
  for line in "$@"; do printf '         %s\n' "$line" >&2; done
  exit 1
}

alive() {
  local state
  [ -n "${1:-}" ] && kill -0 "$1" 2>/dev/null || return 1
  # A detached child can stay a zombie until reaped: it is not running.
  state="$(ps -o stat= -p "$1" 2>/dev/null || true)"
  [ -n "$state" ] && [ "${state#Z}" = "$state" ]
}

listening() { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }

wait_http() { # URL SECONDES QUOI JOURNAL
  local i
  for i in $(seq 1 $(($2 * 4))); do
    curl -sf -o /dev/null --max-time 2 "$1" && return 0
    sleep 0.25
  done
  die "$3 ne répond pas sur $1 après $2 s." "Journal : $4"
}

# Run node on a JSON document: json FILE 'expression on d'.
json() { node -e "const d=JSON.parse(require('fs').readFileSync(process.argv[1],'utf8'));$2" "$1"; }

start() { # NOM PORT DOSSIER COMMANDE...
  local name=$1 port=$2 dir=$3 pid
  shift 3
  pid="$(cat "$PIDS/$name.pid" 2>/dev/null || true)"
  if alive "$pid"; then
    info "$name tourne déjà (pid $pid)"
    return
  fi
  if listening "$port"; then
    die "le port $port, prévu pour $name, est occupé par un autre processus." \
      "Voir : lsof -nP -iTCP:$port -sTCP:LISTEN" "Rien n'a été arrêté."
  fi
  # Job control gives the service its own process group: a Ctrl-C in this
  # terminal stops the script, not the services it started.
  set -m
  (cd "$dir" && exec nohup "$@" >>"$LOGS/$name.log" 2>&1 </dev/null) &
  pid=$!
  set +m
  echo "$pid" >"$PIDS/$name.pid"
  info "$name lancé (pid $pid, journal $LOGS/$name.log)"
}

stop_pid() { # NOM PID
  local i
  alive "$2" || return 0
  kill "$2" 2>/dev/null || true
  for i in $(seq 1 120); do
    alive "$2" || { info "$1 arrêté (pid $2)"; return 0; }
    sleep 0.25
  done
  kill -9 "$2" 2>/dev/null || true
  info "$1 tué après 30 s (pid $2)"
}

stop_all() {
  local name
  for name in experiences gateway node3 node2 node1 issuer; do
    stop_pid "$name" "$(cat "$PIDS/$name.pid" 2>/dev/null || true)"
    rm -f "$PIDS/$name.pid"
  done
}

if [ "${1:-}" = stop ]; then
  step "Arrêt du montage Explore ($DATA)"
  stop_all
  info "Données conservées. Relancer : $0"
  exit 0
fi
[ $# -eq 0 ] || die "usage : $0 [stop]"

step "1. Outils"
if [ -n "${INDEXUS_GO_ENV:-}" ]; then
  # shellcheck disable=SC1090
  source "$INDEXUS_GO_ENV"
fi
command -v go >/dev/null || die "go introuvable. Installez Go 1.26 (https://go.dev/dl/)."
go_version="$(go env GOVERSION)"
go_minor="$(printf '%s' "$go_version" | sed -E 's/^go1\.([0-9]+).*/\1/')"
if [ -z "${INDEXUS_GO_ENV:-}" ] && [ "$go_minor" -lt 26 ] 2>/dev/null; then
  die "$go_version trouvé ; core exige Go 1.26 (go.mod)." "Installez-le depuis https://go.dev/dl/."
fi
command -v node >/dev/null || die "node introuvable (Node 22 ou plus)."
command -v curl >/dev/null || die "curl introuvable."
info "$go_version, node $(node --version)"
for repo in core sdk-js dashboard experiences; do
  [ -d "$RUN/$repo/.git" ] || [ -f "$RUN/$repo/.git" ] || die "worktree absent : $RUN/$repo"
  [ "$repo" = core ] && continue
  # The worktrees reuse the installed packages of the working copies.
  if [ ! -e "$RUN/$repo/node_modules" ]; then
    [ -d "$ORIGIN/$repo/node_modules" ] || die "$ORIGIN/$repo/node_modules absent." "Lancez npm install (ou pnpm install) dans $ORIGIN/$repo."
    if [ -z "${EXPLORE_ORIGIN:-}" ]; then
      ln -s "../../$repo/node_modules" "$RUN/$repo/node_modules"
    else
      ln -s "$ORIGIN/$repo/node_modules" "$RUN/$repo/node_modules"
    fi
    info "$repo/node_modules -> $(readlink "$RUN/$repo/node_modules")"
  fi
  # Local settings stay in the working copy (the basemap key in .env.local).
  if [ -f "$ORIGIN/$repo/.env.local" ] && [ ! -e "$RUN/$repo/.env.local" ]; then
    ln -s "$ORIGIN/$repo/.env.local" "$RUN/$repo/.env.local"
    info "$repo/.env.local -> $ORIGIN/$repo/.env.local"
  fi
done
mkdir -p "$BIN" "$LOGS" "$PIDS" "$DATA/export"

step "2. Construction de node, issuer et localdata ($BIN)"
for command in node issuer; do
  # Build beside, then rename: a running binary is never rewritten in place.
  (cd "$CORE" && go build -o "$BIN/$command.new" "./cmd/$command")
  mv -f "$BIN/$command.new" "$BIN/$command"
done
(cd "$CORE" && go build -o "$BIN/localdata.new" ./tools/localdata)
mv -f "$BIN/localdata.new" "$BIN/localdata"
info "ok"

step "3. Ancien montage ($OLD)"
stopped=0
if [ -f "$OLD/services.json" ]; then
  while read -r name pid command; do
    alive "$pid" || continue
    # Only the process recorded by the old launcher, never a reused pid.
    actual="$(ps -ww -o command= -p "$pid" 2>/dev/null || true)"
    case "$actual" in
      "$command"*)
        stop_pid "ancien $name" "$pid"
        stopped=1
        ;;
    esac
  done < <(json "$OLD/services.json" 'for(const[k,v]of Object.entries(d))console.log(k,v.pid,(v.command||[]).join(" "))')
fi
# The old node may run without a record: stop whatever holds the old base,
# or listens on our ports from the working copies (never from _run).
if command -v lsof >/dev/null; then
  for pid in $(
    { lsof -t "$OLD/backup.causal.db" 2>/dev/null
      for port in 21030 19030 $ISSUER_PORT $P2P_PORTS $GATEWAY_PORT 5173 $EXPLORE_PORT; do
        lsof -t -nP -iTCP:"$port" -sTCP:LISTEN 2>/dev/null
      done; } | sort -u
  ); do
    actual="$(ps -ww -o command= -p "$pid" 2>/dev/null || true)"
    cwd="$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')"
    case "$actual $cwd" in
      *"$RUN"*) continue ;;
      *"$ORIGIN"*)
        stop_pid "ancien ${actual%% *}" "$pid"
        stopped=1
        ;;
    esac
  done
  # A reader such as a backup or a virtual machine may keep the file open
  # without its lock; the export (step 4) reports a real lock.
  holders="$(lsof "$OLD/backup.causal.db" 2>/dev/null | tail -n +2 | awk '{print $1" (pid "$2")"}' | sort -u | tr '\n' ' ')"
  [ -z "$holders" ] || info "base encore ouverte, sans doute en lecture : $holders"
fi
[ "$stopped" = 1 ] || info "ne tourne pas"

step "4. Export de l'ancienne base, en lecture seule"
selection="$COLLECTIONS|$CONTENT_PATHS|$TRANSLATE|$WITHIN"
if [ -f "$DATA/export/done" ] && [ "$(sed -n 2p "$DATA/export/done")" = "$selection" ]; then
  info "déjà fait ($(head -n 1 "$DATA/export/done"))"
else
  [ -f "$OLD/backup.causal.db" ] || die "ancienne base introuvable : $OLD/backup.causal.db" "Indiquez son dossier avec EXPLORE_OLD=…"
  need_kb=$(($(du -k "$OLD/backup.causal.db" | cut -f1) * 2))
  free_kb="$(df -Pk "$DATA" | awk 'NR==2 {print $4}')"
  [ "$free_kb" -ge "$need_kb" ] || die "espace disque insuffisant dans $DATA : $((free_kb / 1048576)) Gio libres, $((need_kb / 1048576)) Gio prévus." \
    "(l'export, puis les trois bases, chacune au plus de la taille de l'ancienne)"
  info "collections : $COLLECTIONS"
  info "contenus    : $CONTENT_PATHS"
  info "traduites   : $TRANSLATE"
  info "zone        : $WITHIN"
  # Native locations go to the single alphabet in the same pass (step 5).
  "$BIN/localdata" -export "$OLD/backup.causal.db" -collections "$COLLECTIONS" -paths "$CONTENT_PATHS" \
    -translate "$TRANSLATE" -within "$WITHIN" >"$EXPORT.part" 2>"$DATA/export/counts.json" ||
    die "export impossible : $(tail -n 3 "$DATA/export/counts.json")" \
      "Si la base est verrouillée, un ancien nœud l'utilise encore : lsof $OLD/backup.causal.db"
  mv -f "$EXPORT.part" "$EXPORT"
  printf '%s\n%s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$selection" >"$DATA/export/done"
  info "écrit : $EXPORT ($(du -h "$EXPORT" | cut -f1))"
fi

step "5. Traduction des locations vers l'alphabet unique (faite pendant l'export)"
json "$DATA/export/counts.json" '
for(const [name,count] of Object.entries(d.exported))console.log("   "+name.padEnd(18)+String(count).padStart(9)+" enregistrements"+(d.translated[name]?", "+d.translated[name]+" traduits":""));
if(!d.exported.DvFMV2020idx0001)console.log("   attention : aucun enregistrement DVF exporté");
for(const [name,count] of Object.entries(d.native??{}))if(!d.translated[name]&&name!=="AromeWinter00001")console.log("   attention : "+name+" a "+count+" enregistrements natifs non traduits (ajoutez-la à TRANSLATE si ses locations sont des cellules)");'

step "6. Issuer et trois nœuds ($NETWORK)"
if [ ! -f "$DATA/names" ]; then
  [ ! -e "$DATA/node1" ] || die "$DATA/node1 existe sans $DATA/names : état incohérent." "Supprimez $DATA/node1-3 pour repartir de zéro."
  # Three vnode names whose XOR cells share the exported zones evenly.
  "$BIN/localdata" -names -records "$EXPORT" >"$DATA/names.part"
  mv -f "$DATA/names.part" "$DATA/names"
fi
start issuer "$ISSUER_PORT" "$DATA" "$BIN/issuer" -addr "127.0.0.1:$ISSUER_PORT" -network "$NETWORK" \
  -key "$DATA/issuer.ed25519" -bootstrap 127.0.0.1 -p2pPort 21031
wait_http "$ISSUER/health" 20 issuer "$LOGS/issuer.log"
n=0
for p2p in $P2P_PORTS; do
  n=$((n + 1))
  name="$(sed -n "${n}p" "$DATA/names")"
  dir="$DATA/node$n"
  mkdir -p "$dir"
  bootstrap=""
  [ "$n" = 1 ] || bootstrap=', "bootstrap": ["http://127.0.0.1:21031"]'
  # omit_history: no per-zone mutation log beside the live records (it would
  # double the disk); a peer that misses writes copies current records instead.
  cat >"$dir/node.json" <<EOF
{
  "storage": {"path": "node", "identity_directory": ".", "omit_history": true},
  "identity": {"name": "$name", "network": "$NETWORK", "cluster": "$NETWORK", "issuer": "$ISSUER"},
  "network": {"listen": "127.0.0.1:$p2p", "monitoring": "127.0.0.1:$((p2p - 2000))", "advertise": ["127.0.0.1"]$bootstrap},
  "limits": {"data_bytes": 34359738368, "memory_refuse_pct": 60}
}
EOF
  if [ "$n" = 1 ] && [ ! -f "$dir/node.causal.db" ]; then
    "$BIN/node" init -config "$dir/node.json" >>"$LOGS/node1.log" 2>&1 || die "init du nœud 1 impossible." "Journal : $LOGS/node1.log"
  fi
  GOMEMLIMIT=1536MiB start "node$n" "$p2p" "$dir" "$BIN/node" serve -config "$dir/node.json"
  wait_http "http://127.0.0.1:$((p2p - 2000))/health" 120 "node$n" "$LOGS/node$n.log"
done
for i in $(seq 1 120); do
  peers="$(for p2p in $P2P_PORTS; do curl -sf --max-time 2 "http://127.0.0.1:$((p2p - 2000))/status" || echo '{}'; echo; done |
    node -e 'const r=require("fs").readFileSync(0,"utf8").split("\n").filter(Boolean).map(l=>JSON.parse(l));console.log(r.every(s=>s.client_ready&&s.peers>=3)?"ok":"")')"
  [ "$peers" = ok ] && break
  [ "$i" -lt 120 ] || die "les trois nœuds ne se voient pas après 60 s." "Journaux : $LOGS/node1.log node2.log node3.log"
  sleep 0.5
done
info "trois nœuds prêts, chacun voit les deux autres"

step "7. Import à travers le maillage"
expected="$(json "$DATA/export/counts.json" 'console.log(Object.values(d.exported).reduce((a,b)=>a+b,0))')"
if [ -f "$DATA/import/done" ]; then
  info "déjà fait ($(cat "$DATA/import/done"))"
else
  [ -f "$EXPORT" ] || die "export absent : $EXPORT" "Supprimez $DATA pour tout refaire depuis l'ancienne base."
  mkdir -p "$DATA/import"
  info "$expected enregistrements ; chaque nœud transmet l'écriture au détenteur de la zone"
  # Request IDs are stable per record: an interrupted import resumes safely.
  "$BIN/localdata" -write "$ENDPOINTS" -issuer "$ISSUER" -records "$EXPORT" -concurrency 16 2>&1 | tee -a "$LOGS/import.log" | sed 's/^/   /' ||
    die "import interrompu." "Journal : $LOGS/import.log" "Relancez $0 : l'import reprend sans doublon."
  date '+%Y-%m-%d %H:%M:%S' >"$DATA/import/done"
  # The old database stays the source; the export is not needed any more.
  rm -f "$EXPORT"
fi
# Monitoring counts are measured in the background: wait for them to settle.
for i in $(seq 1 120); do
  table="$(for p2p in $P2P_PORTS; do curl -sf --max-time 5 "http://127.0.0.1:$((p2p - 2000))/status" || echo '{}'; echo; done |
    node -e '
const rows=require("fs").readFileSync(0,"utf8").split("\n").filter(Boolean).map(l=>JSON.parse(l)),ports=process.argv[2].split(" "),expected=Number(process.argv[1]);
const total=rows.reduce((n,s)=>n+(s.items??0),0);
console.log(total===expected?"ok":"wait");
rows.forEach((s,i)=>console.log(`   node${i+1}  :${ports[i]}  ${s.name}  ${String(s.items).padStart(9)} enregistrements  ${String(s.zones).padStart(9)} zones  ${(100*(s.items??0)/Math.max(1,total)).toFixed(1).padStart(5)} %`));
console.log(`   total ${total} / ${expected} exportés`);' "$expected" "$P2P_PORTS")"
  [ "$(printf '%s\n' "$table" | head -n 1)" = ok ] && break
  [ "$i" -lt 120 ] || { printf '%s\n' "$table" | tail -n +2; die "les comptes des nœuds ne rejoignent pas l'export après 2 min." "Journaux : $LOGS/node*.log"; }
  sleep 1
done
printf '%s\n' "$table" | tail -n +2

step "8. Gateway (:$GATEWAY_PORT) et Explore (:$EXPLORE_PORT)"
cat >"$DATA/networks.json" <<EOF
{
  "active": "$NETWORK",
  "networks": [{
    "id": "$NETWORK", "label": "Local · Explore (3 nœuds)", "kind": "local", "project": "$NETWORK",
    "boot_ip": "127.0.0.1", "issuer_url": "$ISSUER", "mon_port": 19031, "p2p_port": 21031,
    "state": "awake", "run_dir": "$DATA",
    "collections": ["DvFMV2020idx0001", "AromeWinter00001", "LocalAssetData01"]
  }]
}
EOF
PORT=$GATEWAY_PORT NETWORK_ID=$NETWORK BOOT_IP=127.0.0.1 ISSUER_URL=$ISSUER MON_PORT=19031 P2P_PORT=21031 \
  POLL_MS=5000 INDEXUS_NETWORKS_FILE="$DATA/networks.json" \
  start gateway "$GATEWAY_PORT" "$RUN/dashboard" node "$RUN/dashboard/server.js"
wait_http "http://127.0.0.1:$GATEWAY_PORT/api/health" 30 gateway "$LOGS/gateway.log"
for i in $(seq 1 60); do
  up="$(curl -sf --max-time 5 "http://127.0.0.1:$GATEWAY_PORT/api/mesh" | node -e 'const m=JSON.parse(require("fs").readFileSync(0,"utf8"));console.log((m.nodes||[]).filter(n=>n.up).length)' 2>/dev/null || echo 0)"
  [ "$up" = 3 ] && break
  [ "$i" -lt 60 ] || die "la gateway ne voit que $up nœud(s) sur 3." "Journal : $LOGS/gateway.log"
  sleep 1
done
info "la gateway voit les trois nœuds"
start experiences "$EXPLORE_PORT" "$RUN/experiences" node "$RUN/experiences/node_modules/vite/bin/vite.js" \
  --host 127.0.0.1 --port "$EXPLORE_PORT" --strictPort
wait_http "http://127.0.0.1:$EXPLORE_PORT/explore.html" 60 experiences "$LOGS/experiences.log"

step "9. Vérification par le SDK, comme le navigateur (:$EXPLORE_PORT -> gateway -> nœuds)"
dvf="$(json "$DATA/export/counts.json" 'console.log(d.exported.DvFMV2020idx0001??0)')"
node --input-type=module -e '
const [sdk, origin, expected] = process.argv.slice(1);
const {GatewaySession, ContentAssets} = await import(sdk + "/index.js");
const {decodeBlocks} = await import(sdk + "/wire/block.js");
const fail = message => { console.error("   " + message); process.exit(1); };
const network = await new GatewaySession({origin}).network();
const assets = new ContentAssets(network, {collection: "LocalAssetData01", cacheBytes: 0});
const text = async path => new TextDecoder().decode(await assets.read(path));
const anglet = JSON.parse(await text("world/catalogue.json")).find(scene => scene.id === "anglet");
if (!anglet) fail("world/catalogue.json ne contient pas la scène anglet");
const manifest = anglet.manifestPath ?? (anglet.basePath ?? "world/anglet/") + "points-ign/manifest.json";
console.log(`   3D : ${manifest} lu (${(await assets.read(manifest)).length} octets)`);
const weather = JSON.parse(await text("data/indexus/arome/winter.json"));
const [catalogue] = await network.getContentRecords("AromeWinter00001", "@", 1);
console.log(`   météo : winter.json (${weather.schema}) et catalogue AromeWinter00001 (${catalogue?.payload?.schema})`);
const token = (await (await fetch(origin + "/api/token", {method: "POST", headers: {"Content-Type": "application/json"}, body: "{\"scopes\":[\"read\"]}"})).json()).token;
const sales = async refresh => {
  const response = await fetch(origin + `/api/p2p/127.0.0.1/21031/sets?collection=DvFMV2020idx0001&location=%40&deep=true&refresh=${refresh}&format=block`, {headers: {Authorization: "Bearer " + token}});
  const {blocks} = decodeBlocks(new Uint8Array(await response.arrayBuffer()));
  return blocks.reduce((n, block) => n + block.count.reduce((a, c) => a + c, 0), 0);
};
// Parent aggregates follow the writes of the other nodes a little later.
let cached = 0;
for (let attempt = 0; attempt < 30 && (cached = await sales(false)) !== Number(expected); attempt++) await new Promise(r => setTimeout(r, 2000));
if (cached === Number(expected)) console.log(`   immobilier : ${cached} ventes DVF sous la racine (/sets IXB2)`);
else {
  const fresh = await sales(true);
  if (fresh !== Number(expected)) fail(`immobilier : ${fresh} ventes sous la racine, ${expected} attendues`);
  console.log(`   immobilier : ${fresh} ventes DVF sous la racine (/sets IXB2, relu sans cache)`);
  console.log(`   attention : l’agrégat en cache du nœud 1 en compte ${cached} ; la carte peut le montrer tant qu’il n’est pas réparé`);
}
' "$RUN/sdk-js/src" "http://127.0.0.1:$EXPLORE_PORT" "$dvf" ||
  die "Explore ne lit pas toutes ses données ; les services restent lancés." "Journaux : $LOGS"

cat <<EOF

Prêt.
  Explore, Anglet en 3D, météo :      http://127.0.0.1:$EXPLORE_PORT/explore.html?scene=anglet
  … avec l'immobilier sur la météo :  http://127.0.0.1:$EXPLORE_PORT/explore.html?scene=anglet&data=both
    (ou palette de commandes > Données > « Météo + immobilier » ; DVF demande WebGPU)
  Gateway :                           http://127.0.0.1:$GATEWAY_PORT/api/mesh
  Nœuds : p2p 21031-21033, monitoring 19031-19033, issuer $ISSUER_PORT
  Journaux : $LOGS
  Arrêt : $0 stop
EOF
