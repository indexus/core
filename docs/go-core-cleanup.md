# Nettoyage du cœur Go — 6 novembre 2026

## Périmètre

Analyse parallèle du stockage, du runtime Indexus et des adaptateurs/protocole,
puis revue et validation communes. Les changements antérieurs du workspace sont
conservés. Les bases locales, sauvegardes et services actifs ne sont pas modifiés.

## Chemins conservés

- Une écriture passe par l'autorité causale durable, y compris après redémarrage,
  pendant un transfert et lors d'un replay. Une vue de routage seule ne suffit pas.
- Les records utilisent le format plat courant. Aucune lecture d'ancien format
  ni migration automatique n'est ajoutée.
- Les résumés réseau utilisent uniquement le tableau `Contributions`.
- Les codecs `/sets` sont regroupés dans `indexus/sets_codec.go`. Le corps brut
  et l'enveloppe de redirection sont deux réponses utilisées par le SDK actuel.

## Retraits et simplifications

- Anciennes branches de stockage non causal, décisions/fences globales et entrée
  de staging inutilisée ; anciens modèles quorum et tests exclusivement associés.
- Argument `generation` ignoré des quatre méthodes d'écriture du Store, avec
  mise à jour de leurs appelants. Les générations d'inventaire encore actives restent.
- Reconstruction automatique d'un index de planification manquant : les écritures
  et installations courantes maintiennent ses compteurs atomiquement. Un index
  absent ou incohérent est maintenant signalé explicitement, sans scanner/réparer
  silencieusement une ancienne base.
- Calcul des compteurs d'installation à partir des tailles encodées et du nombre
  validé par le seal, sans décoder tous les records.
- Certificat autoscale préémis par l'ancien chemin issuer, flags Raft inutilisés,
  wrapper d'initialisation redondant et champ singleton de contribution réseau.
- Paramètre d'adresse ignoré de la vérification de certificat : `VerifyPeerCert`
  exprime le contrôle effectif, sans changer la politique NAT ni la signature.
- Planificateurs skeleton vides et leurs alias/tests de stubs, placement XOR
  obsolète sans appelant, helpers morts et benchmark d'ancien parcours BST.
- Codecs regroupés et simplifiés ; détection des IP privées via `net.IP.IsPrivate`.
- Anciens moteurs `Collection` et `Zone/Gate` copiés dans les tests, scénarios
  de placement memo/via et suites exclusivement associées : retirés. Les tests
  des vrais `Set`, BST, codecs et projections sont conservés ou portés.
- Ancien oracle de projection remplacé par un ensemble plat de records, avec
  sommes rationnelles exactes indépendantes du code testé. Le modèle de
  membership utilisant le vrai trie reste utile et est conservé.
- Quatre erreurs exportées sans appelant ont été supprimées.

Les anciens moteurs de tests et leurs suites dédiées représentaient plus de
4 000 lignes. Leur retrait allège le code maintenu, pas la RAM du nœud : ces
fichiers de test n'étaient pas compilés dans son binaire.

Les refus d'ouverture d'anciennes bases sont conservés comme garde-fous contre
la perte de données. Ils ne constituent pas un lecteur de compatibilité. Le journal
de migration des zones est celui des transferts actifs entre nœuds, pas une
migration de versions de stockage ; il reste nécessaire.

## Vérification

Les régressions conservées couvrent l'autorité, les ACK après commit, les replays,
les coupures de transfert, les redémarrages, les payloads et la capacité. Des cas
ciblés vérifient le refus d'écriture sans autorité et l'absence de réparation
implicite d'index. Les résultats détaillés sont sous `.local/go-cleanup-*.txt`.

Les microbenchmarks d'insertion sont exécutés sur des bases temporaires avec
fsync, en commits individuels et groupés. Ils ne constituent pas une comparaison
avant/après ni une mesure de mémoire du nœud actif. Aucun gain de RAM chiffré
n'est revendiqué pour ce nettoyage.

### Résultat final

`go test ./...`, `go vet ./...` et `go build ./...` réussissent après le nettoyage.
Les contrôles ciblés avec `-race` réussissent sur l'admission des écritures,
l'index de planification et les certificats. `gofmt`, `git diff --check` et
`go mod tidy -diff` sont propres. Le rapport machine est dans
`.local/go-cleanup-report.json`, la dernière suite complète dans
`.local/go-cleanup-verified-tests.jsonl`.
