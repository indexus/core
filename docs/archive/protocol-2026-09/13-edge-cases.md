# 13 — Edge cases à valider méthodiquement

Chaque entrée doit avoir : **setup**, **interleaving**, **invariant attendu**, **oracle**, **résultat**.

## ID / géométrie

- location vide / `@` monde ;
- location 16 chars ;
- collection identique à location bits ;
- plusieurs collections même GPS ;
- sœurs GPS au dernier caractère ;
- ID zone exactement égal à ID vnode ;
- tentative de vnode ID dupliqué ;
- zones très proches mais de tailles extrêmes ;
- safe-atom topologique après longue histoire de splits.

## Ownership

- ajouter J qui ne capture aucune zone existante ;
- J capture 1 zone ; 1000 zones ;
- batch où J2 subdivise virtuellement J1 ;
- retrait d'un vnode dont les zones se dispersent vers 5 recipients ;
- parent et enfant owners différents ;
- owner lookup avec routing table stale mais membership génération courante.

## Capacity / reservations

- deux donors réservent simultanément le même target ;
- target crash après reservation ;
- timeout source mais reservation encore vivante ;
- staging atteint C avant cutover ;
- residual + new staging sur même host ;
- insert arrive alors `Available=0` ;
- GC residual très lent ;
- machine quasi pleine hébergeant un shadow.

## Snapshot / mirror

- write exactement avant `S` ;
- write exactement après `S` ;
- duplicate mirror item ;
- reorder network ;
- receiver reboot et replay ;
- `ρ=0.99`, `ρ=1`, `ρ>1` ;
- huge snapshot, tiny writes ; tiny snapshot, huge writes ;
- child MATERIALIZE pendant copy ;
- delete/materialize race.

## Freeze / activation

- write concurrent avec acquisition `applyGate` ;
- freeze 100 zones en activation component ;
- receiver ACK F puis crash avant intent ;
- intent persisted puis coordinator crash ;
- source crash après intent ;
- membership active mais parked writes non replayed ;
- stale node tente d'ACK un write old generation.

## Forwarding / reads

- client route une génération ancienne ;
- donor residual existe / n'existe plus ;
- donor machine supprimée ;
- target a lui-même bougé ;
- forwarding chain A→B→C ;
- hop limit ; fresh lookup ;
- point read pendant freeze ;
- subtree traversal pendant plusieurs cutovers ;
- read-your-writes client traversant un cutover.

## Skeleton

- cellule vide de données mais anchor présent ;
- cellule dépasse `S` entre deux contrôles ;
- split skeleton pendant hot worker creation ;
- merge parent alors enfant a handoff ;
- oscillation split/merge ;
- skew tel qu'un enfant reste quasi vide ;
- nombreux anchors sur une seule machine.

## Hot scaling

- hotspot sur 2 feuilles disjointes ;
- hotspot sur ancestor + child ;
- write hotspot se déplace toutes les secondes ;
- hotspot revient avant expiration worker lease ;
- aucune adresse ADD unique n'améliore le max heat, W2 oui ;
- atom unique > H ;
- safe donor-only impossible mais regional ADD possible.

## MOVE / placement

- nouvelle machine reçoit vnodes très corrélés ;
- donor avec residual reçoit un second MOVE request ;
- destination devient hot pendant copy ;
- 2 regions disjointes ciblent le même host ;
- cold drain dernier vnode coûte disproportionnellement ;
- offer directory stale ;
- host heterogeneous C/H/B.

## Balloons

- parent/enfant trials simultanés ;
- deux disjoints sur même host ;
- scout crash ;
- lease expire pendant copy ;
- memberDigest change avant commit ;
- hot event pendant trial / copy / after intent ;
- ballon propose target optimal mais très coûteux à atteindre ;
- target légèrement moins compact mais 10× moins de copie ;
- local optimum nécessitant escalation parent.

## Failures

- network partition séparant witnesses ;
- split-brain attempt sur generation ;
- machine loss contenant plusieurs anchors ;
- corrupted snapshot chunk ;
- duplicated topology intent ;
- out-of-order gossip ;
- disk full pendant staging ;
- backpressure client et retry idempotent.
