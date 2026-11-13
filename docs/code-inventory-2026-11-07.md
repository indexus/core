# Inventaire du code Indexus Core — 7 novembre 2026

Racine : `/Users/remihenriot/Development/github.com/indexus/core`.
État réellement présent : **411 fichiers**, **2242.3 Kio**, **70,941 lignes** toutes catégories confondues.

Périmètre : fichiers suivis ou non ignorés par Git, réellement présents. Les fichiers supprimés dans le workspace ne sont pas comptés. Les trois fichiers de cet inventaire sont exclus pour éviter une référence circulaire. Tailles exactes en octets dans le JSON ; Kio = 1 024 octets. Les tailles de dossiers sont les sommes des fichiers inventoriés, pas leur allocation physique.

## Répartition

| Catégorie | Fichiers | Taille | Lignes |
| --- | ---: | ---: | ---: |
| Documentation | 49 | 382.8 Kio | 6,892 |
| Go hors tests | 132 | 815.9 Kio | 29,560 |
| Outils et configuration | 32 | 110.0 Kio | 3,089 |
| Tests Go | 198 | 933.7 Kio | 31,400 |

## Lecture de l’architecture

`cmd/node` assemble le runtime public `indexus`. Le transport HTTP adapte ce runtime au réseau. `internal/mesh` orchestre les échanges et transferts ; `internal/storage` décide ce que le disque local peut servir/écrire. `internal/causal` porte les faits convergents et preuves. `internal/protocol` reste indépendant du réseau et du disque. Les frontières d’imports sont vérifiées par `internal/architecture/boundaries_test.go`.

Les frontends météo/3D, immobilier/dessin, le SDK JavaScript et le moteur de rendu sont dans des dépôts frères : `weather`, `dashboard`, `sdk-js`, `sdk-js-rendering`. Ils ne sont pas mélangés au présent inventaire du cœur Go.

## Dossiers générés et données locales

`.local/` n’est pas du code maintenu. Après le nettoyage demandé, seul `.local/unified-experiences/` reste : base active, identités/clefs, exécutables et fichiers nécessaires au redémarrage. Les clés et leur contenu ne sont pas inclus dans le listing. Les archives AWS de retour arrière sont sur le serveur et ne sont pas concernées par le nettoyage local.

`.git/` est l’historique Git et reste intact. `.data-local/` et `.vscode/` sont ignorés. `src/utilities/testdata/` existe mais ne contient aucun fichier maintenu/non ignoré.

## Points de vigilance documentaires

Les 65 fichiers historiques ont été déplacés hors du projet dans `../archives/sandbox/core/docs/archive/`. La documentation courante reste dans `docs/`, notamment `docs/protocol/`. Les liens de référence locaux pointent vers la sandbox ; les archives ne sont ni compilées ni nécessaires au runtime.

## Hiérarchie complète, rôle et taille de chaque fichier

```text
core/
├── cmd/ — 84.3 Kio · 17 fichiers — Points d’entrée des exécutables
│   ├── benchmark/ — 13.5 Kio · 1 fichiers
│   │   └── main.go — 13.5 Kio · 267 l. — CLI de génération de charge, exécution des campagnes et rapports de benchmark.
│   ├── gateway/ — 2.1 Kio · 1 fichiers
│   │   └── main.go — 2.1 Kio · 64 l. — Passerelle TLS HTTP/2–HTTP/3 devant un serveur existant, avec arrêt propre.
│   ├── issuer/ — 3.3 Kio · 2 fichiers
│   │   ├── doc.go — 258 o · 10 l. — Documentation du paquet cmd/issuer, responsabilités et frontières de dépendances.
│   │   └── main.go — 3.1 Kio · 102 l. — Démarre le serveur de certificats, tokens clients et orchestration des instances.
│   ├── localaudit/ — 478 o · 1 fichiers
│   │   └── main.go — 478 o · 22 l. — CLI d’audit en lecture seule d’une base Bolt arrêtée.
│   ├── localdata/ — 4.9 Kio · 1 fichiers
│   │   └── main.go — 4.9 Kio · 192 l. — CLI d’export de records et d’import initial hors ligne, identité de destination paramétrable.
│   └── node/ — 60.1 Kio · 11 fichiers
│       ├── aggregate_identity_test.go — 1.5 Kio · 53 l. — Vérification : 1 tests ; scénarios TestCausalAggregatesKeepCoincidentAncestorsDistinctAfterJoin.
│       ├── cluster.go — 950 o · 44 l. — Cycle de vie du runtime durable : démarrage des échanges et fermeture.
│       ├── cluster_test.go — 8.3 Kio · 263 l. — Vérification : 6 tests ; scénarios TestDurableRuntimeHTTPJoinPreservesWritesAndDelete, TestDurableRuntimeSimultaneousJoins.
│       ├── cold_test.go — 2.1 Kio · 57 l. — Vérification : 1 tests ; scénarios TestCausalHTTPCompactionAndRetiredRestart.
│       ├── doc.go — 300 o · 11 l. — Documentation du paquet cmd/node, responsabilités et frontières de dépendances.
│       ├── local_debug.go — 1.6 Kio · 58 l. — Diagnostics mémoire et pprof optionnels, exposés uniquement sur loopback.
│       ├── main.go — 17.5 Kio · 573 l. — Entrée du nœud : flags, configuration, authentification, serveurs et démarrage.
│       ├── mesh.go — 7.8 Kio · 263 l. — Branche le stockage causal, l’identité disque, les pairs et les autorisations HTTP.
│       ├── mesh_test.go — 6.0 Kio · 184 l. — Vérification : 4 tests ; scénarios TestCausalRuntimeHTTPJoinStaleRouteAndRestart, TestCausalStartupRefusesReplacementDatabase.
│       ├── summary_push_test.go — 9.6 Kio · 293 l. — Vérification : 7 tests ; scénarios TestCausalSummarySameVNodeFoldsOnUpdate, TestCausalSummaryPushCoalescesRemoteParent.
│       └── summary_traffic_test.go — 4.5 Kio · 153 l. — Vérification : 1 tests ; scénarios TestPeriodicSummaryTraffic.
├── docs/ — 366.4 Kio · 47 fichiers — Documentation et comptes rendus
│   ├── benchmarks/ — 89.7 Kio · 9 fichiers — Résultats des campagnes de mesure
│   │   ├── README.md — 29.4 Kio · 502 l. — Documentation : Benchmarks incrémentaux du cœur durable.
│   │   ├── counters-results.md — 7.6 Kio · 116 l. — Documentation : Compteurs dérivés sous charge — machines simulées, 22 septembre 2026.
│   │   ├── dvf-2020-local.md — 4.9 Kio · 87 l. — Documentation : DVF maisons 2020 sur trois nœuds HTTP locaux.
│   │   ├── handoff-logical-deadlock-250k.md — 6.6 Kio · 140 l. — Documentation : Deadlock logique du moving — autopsie 250k pessimistic 96-bit.
│   │   ├── initial-results.md — 3.9 Kio · 46 l. — Documentation : Première campagne — 22 septembre 2026.
│   │   ├── scaling-results.md — 11.7 Kio · 208 l. — Documentation : Débit d’écriture et scaling local — 22 septembre 2026.
│   │   ├── scaling-vnodes-results.md — 17.8 Kio · 277 l. — Documentation : Scaling sous charge : création de vnodes, machines simulées — 22 septembre 2026.
│   │   ├── summary-refresh-traffic.md — 6.5 Kio · 117 l. — Documentation : Summary refresh traffic and child push.
│   │   └── zone-handoff-250k.md — 1.3 Kio · 28 l. — Documentation : Handoff par zone vs nosync — pessimistic 250k.
│   ├── plans/ — 404 o · 1 fichiers
│   │   └── README.md — 404 o · 5 l. — Documentation : Plans.
│   ├── protocol/ — 170.9 Kio · 24 fichiers — Spécifications, revues et vérification du protocole
│   │   ├── README.md — 1.7 Kio · 26 l. — Documentation : Protocol.
│   │   ├── aggregation-verification.md — 12.2 Kio · 208 l. — Documentation : Agrégations et croissance locale — 2 novembre 2026.
│   │   ├── causal-topology.md — 8.3 Kio · 144 l. — Documentation : Causal topology and exclusive authority.
│   │   ├── cold-reconfiguration.md — 17.0 Kio · 436 l. — Documentation : Cold reconfiguration: balloons, transition planning, preemption.
│   │   ├── compact-receipts.md — 4.3 Kio · 74 l. — Documentation : Reçus compacts et rejeu exact.
│   │   ├── component-boundaries.md — 14.7 Kio · 223 l. — Documentation : Frontières du runtime causal — revue du 2 novembre 2026.
│   │   ├── consistency.md — 3.5 Kio · 59 l. — Documentation : Consistency.
│   │   ├── distributed-runtime.md — 3.9 Kio · 76 l. — Documentation : Distributed runtime.
│   │   ├── failure-model.md — 2.3 Kio · 36 l. — Documentation : Failure model.
│   │   ├── handoff.md — 6.9 Kio · 113 l. — Documentation : Durable local handoff.
│   │   ├── invariants.md — 17.5 Kio · 318 l. — Documentation : Invariants.
│   │   ├── minimal-kernel.md — 9.8 Kio · 163 l. — Documentation : Noyau actif : responsabilités et contrats minimaux.
│   │   ├── ownership.md — 2.1 Kio · 36 l. — Documentation : Geometry, routing and write authority.
│   │   ├── priorities.md — 1.8 Kio · 38 l. — Documentation : Scheduler priorities and preemption.
│   │   ├── query.md — 5.3 Kio · 108 l. — Documentation : Query index.
│   │   ├── read-modes.md — 4.0 Kio · 68 l. — Documentation : Read policies and availability during handoff.
│   │   ├── read-write-phase-verification.md — 9.8 Kio · 172 l. — Documentation : Lectures, transitions et point d'écriture — 2 novembre 2026.
│   │   ├── review-2026-11-02.md — 2.8 Kio · 54 l. — Documentation : Reprise de l'audit — 2 novembre 2026.
│   │   ├── runtime-audit.md — 5.5 Kio · 96 l. — Documentation : Causal runtime transition audit — 22 September 2026.
│   │   ├── scaling.md — 5.4 Kio · 98 l. — Documentation : Scaling.
│   │   ├── spec-review-2026-09-22.md — 9.2 Kio · 120 l. — Documentation : Revue du ZIP CRDT — 22 septembre 2026.
│   │   ├── testing.md — 2.9 Kio · 57 l. — Documentation : Testing.
│   │   ├── verification.md — 13.9 Kio · 120 l. — Documentation : Verification.
│   │   └── write-authority.md — 6.3 Kio · 122 l. — Documentation : Adresse et droit d'écriture.
│   ├── README.md — 3.9 Kio · 77 l. — Documentation : Indexus Core.
│   ├── cleanup-before-after-2026-11-06.md — 6.1 Kio · 107 l. — Documentation : Nettoyage Go : rapport avant / après.
│   ├── cleanup-review.md — 5.4 Kio · 86 l. — Documentation : Runtime audit and cleanup review.
│   ├── cleanup.md — 15.5 Kio · 355 l. — Documentation : Cleanup.
│   ├── crdt-transition-measurements.md — 3.5 Kio · 65 l. — Documentation : Mesures de la transition CRDT — 22 septembre 2026.
│   ├── experience-organization.md — 3.5 Kio · 75 l. — Documentation : Organisation commune des expériences.
│   ├── go-core-cleanup.md — 4.2 Kio · 74 l. — Documentation : Nettoyage du cœur Go — 6 novembre 2026.
│   ├── http3.md — 2.3 Kio · 50 l. — Documentation : HTTP/3.
│   ├── local-experiences.md — 6.1 Kio · 122 l. — Documentation : Four apps on one local Indexus node.
│   ├── production-2026-11-07.md — 4.3 Kio · 96 l. — Documentation : Production AWS — 7 novembre 2026.
│   ├── protocol-performance-audit.md — 8.3 Kio · 145 l. — Documentation : Audit du protocole et des performances — 6 novembre 2026.
│   ├── refactor-measurements.md — 38.5 Kio · 625 l. — Documentation : Mesures du refactor avant la transition CRDT — 22 septembre 2026.
│   └── sdk-alignment.md — 3.7 Kio · 68 l. — Documentation : Toutes les expériences sur le SDK Indexus.
├── indexus/ — 399.7 Kio · 77 fichiers — Runtime public du nœud et agrégats
│   ├── aggregate.go — 4.6 Kio · 179 l. — Agrégat Abelian : comptes, sommes compensées, métriques et sérialisation.
│   ├── aggregate_precision_test.go — 1.9 Kio · 66 l. — Vérification : 2 tests ; scénarios TestAggregateConcentratedFloatsMatchHighPrecision, TestAggregateCompensationSurvivesCloneMergeAndCancellation.
│   ├── aggregate_test.go — 2.9 Kio · 103 l. — Vérification : 6 tests ; scénarios TestAbelianCloneIsDeepCopy, TestAbelianIsEqualHandlesNilAndShape.
│   ├── architecture_test.go — 1.8 Kio · 82 l. — Vérification : 3 tests ; scénarios TestArchitectureTreeIsNotOwner, TestArchitectureNoSecondOwnerLaw.
│   ├── autoscale.go — 26.0 Kio · 1087 l. — Contrôleur de charge : fenêtres d’insertion, pression et demandes de changement de capacité.
│   ├── autoscale_spawn_test.go — 4.6 Kio · 179 l. — Vérification : 4 tests, 1 cibles de fuzzing ; scénarios TestSpawnTags_PreserveValidatedDelta, TestSpawnTags_PreserveForkCertificate.
│   ├── autoscale_test.go — 21.2 Kio · 777 l. — Vérification : 29 tests ; scénarios TestInsertWindowSum, TestDiskMinFreeZeroFromEnvDisablesSignal.
│   ├── autoscale_wiring_test.go — 1.2 Kio · 48 l. — Vérification : 2 tests ; scénarios TestScalePlanValidatesThenBuildsComponents, TestPreferNearUsesValidatedForkNotHeatPrefix.
│   ├── causal_only_test.go — 2.2 Kio · 69 l. — Vérification : 2 tests ; scénarios TestNodeRequiresDurableRuntime, TestNodeRejectsInvalidConfiguration.
│   ├── compaction.go — 3.0 Kio · 106 l. — Compaction causale : configuration, déclenchement et suivi des regroupements de nœuds.
│   ├── compaction_test.go — 3.6 Kio · 119 l. — Vérification : 1 tests ; scénarios TestAutomaticDurableCompactionAfterInsertions.
│   ├── compaction_volume_test.go — 17.8 Kio · 605 l. — Vérification : 1 tests ; scénarios TestLargeDurableColdCampaign.
│   ├── content_payload_test.go — 1.4 Kio · 41 l. — Vérification : 2 tests ; scénarios TestContentPayloadRoundTrip, TestCanonicalContentReadFiltersDeletesAndChecksBudget.
│   ├── content_records.go — 1.7 Kio · 61 l. — Lecture des records avec payload via le runtime, contexte et limites de requête.
│   ├── crdt_envelope_test.go — 1.0 Kio · 36 l. — Vérification : 2 tests ; scénarios TestSetsEnvelopeRoundTrip, TestSetsEnvelopeRawBody.
│   ├── crdt_set_test.go — 8.3 Kio · 318 l. — Vérification : 11 tests ; scénarios TestSetShrinkCreatesChild, TestSetShrinkReusesChild.
│   ├── data.go — 3.6 Kio · 147 l. — Structures des items et opérations d’insertion, transfert et suppression.
│   ├── data_test.go — 1.1 Kio · 33 l. — Vérification : 3 tests ; scénarios TestParseContentRoundTrip, TestParseContentItemPrefix.
│   ├── doc.go — 1.1 Kio · 31 l. — Documentation du paquet indexus, responsabilités et frontières de dépendances.
│   ├── encoder_fixture_test.go — 1013 o · 31 l. — Fixtures et helpers de test : fakeBase.
│   ├── encoder_test.go — 3.0 Kio · 93 l. — Vérification : 3 tests ; scénarios TestChildCandidatesRootAndNested, TestIsDirectChild.
│   ├── errors.go — 818 o · 22 l. — Erreurs publiques actives et en-tête de forwarding inter-nœuds.
│   ├── helpers_test.go — 3.4 Kio · 115 l. — Fixtures et helpers de test : dialPeer.
│   ├── lifecycle.go — 127 o · 5 l. — État de disponibilité du nœud pour les clients.
│   ├── long_skip_test.go — 169 o · 12 l. — Fixtures et helpers de test.
│   ├── maintenance.go — 1.3 Kio · 57 l. — Rafraîchissement, mise à jour des agrégats et lecture des enfants.
│   ├── membership.go — 14.0 Kio · 534 l. — Pairs connus, découverte, ping, voisins, échantillonnage et enregistrement.
│   ├── membership_discovery_test.go — 3.8 Kio · 133 l. — Vérification : 4 tests ; scénarios TestSampleFanoutTracksTheLogOfTheMesh, TestObserveAsksKnownPeersToNameAStranger.
│   ├── membership_model_test.go — 9.0 Kio · 324 l. — Vérification : 2 tests ; scénarios TestGossipChannelCeiling, TestMembershipConvergenceProbabilities.
│   ├── membership_test.go — 6.9 Kio · 299 l. — Vérification : 10 tests ; scénarios TestObserveReprobesAndRestoresQuarantinedPeer, TestContactDialable.
│   ├── memory_audit_test.go — 5.6 Kio · 165 l. — Vérification : 2 tests, 2 benchmarks ; scénarios TestSummaryMetricsFoldPreservesCompensationAndIgnoresPayload, TestInventoryBatchFoldRetainsDirectRowsAndSharedAncestors.
│   ├── memory_diagnostics.go — 855 o · 23 l. — Compteurs de taille du cache d’agrégats compact, sans reconstruire son contenu.
│   ├── mesh_runtime.go — 16.3 Kio · 475 l. — Relie le Node au service distribué et synchronise vues, écritures et résumés.
│   ├── monitoring.go — 2.0 Kio · 82 l. — Projections de supervision : propriété, volumes, charge et état du nœud.
│   ├── monitoring_planning_test.go — 3.2 Kio · 104 l. — Vérification : 2 tests ; scénarios TestMonitoringPlanningParityIncludingFrozenSource, TestMeasuredOwnershipStatsDoNotScanOrRefreshOnRead.
│   ├── node.go — 2.5 Kio · 90 l. — Structure centrale Node, constructeur, identité et accès à ses composants.
│   ├── node_topo_test.go — 1.7 Kio · 69 l. — Vérification : 1 tests ; scénarios TestNODETOPO1_RegistryDoesNotChangeOwner.
│   ├── phase_reads_test.go — 23.5 Kio · 725 l. — Vérification : 3 tests ; scénarios TestReadsAndSingleWriterThroughHandoffAndLostMessages, TestContinuousReadsKeepEarlierACKsDuringJoinsAndPartition.
│   ├── prefix_reads_test.go — 3.5 Kio · 105 l. — Vérification : 1 tests ; scénarios TestNodePrefixRefreshAndRemoteDeepReadUseFilteredInventory.
│   ├── protocol.go — 10.4 Kio · 238 l. — Façade d’alias vers le kernel interne : types et fonctions exposés par indexus.
│   ├── read.go — 6.1 Kio · 215 l. — Lectures locales/distantes, agrégats et réponses multiples avec contexte.
│   ├── read_context_test.go — 5.2 Kio · 178 l. — Vérification : 5 tests ; scénarios TestReadContextsShareNodeBudgetAndCancelQueuedWork, TestGetMultipleReturnsNoBodyWhenAnyReadFails.
│   ├── read_policy.go — 5.6 Kio · 209 l. — Modes de fraîcheur/disponibilité et cache de lecture borné, copies isolées.
│   ├── read_policy_test.go — 8.0 Kio · 228 l. — Vérification : 4 tests ; scénarios TestReadModesKeepKnownResultsAvailableWithoutReopeningWrites, TestFreshReadWaitsForFrozenTransferAndHonorsCancellation.
│   ├── read_projection.go — 3.0 Kio · 121 l. — Construction à la volée d’une hiérarchie d’agrégats à partir des records.
│   ├── read_projection_alphabet_test.go — 540 o · 19 l. — Vérification : 1 tests ; scénarios TestItemsUnderEveryLetterAreCounted.
│   ├── read_projection_scale_test.go — 2.2 Kio · 76 l. — Vérification : 2 tests, 1 benchmarks ; scénarios TestReadProjectionDenseLeafCanLaterSplitDeeper, TestReadProjectionFallbackUsesCanonicalRecordOrder.
│   ├── read_projection_test.go — 3.9 Kio · 119 l. — Vérification : 2 tests ; scénarios TestReadProjectionRecordsThroughShrinkAndReplacement, TestReadProjectionPreservesAdversarialFloatArithmetic.
│   ├── routing.go — 317 o · 15 l. — Accès à la topologie de routage et comparaison de distances XOR.
│   ├── runtime_test.go — 4.8 Kio · 202 l. — Vérification : 3 tests ; scénarios TestStartSurvivesFailingJobs, TestAutoscaleTicksDuringASlowRebalance.
│   ├── scale_policy.go — 4.0 Kio · 141 l. — Relie statistiques locales, plans validés et choix des identités de nouveaux nœuds.
│   ├── scale_policy_test.go — 8.3 Kio · 256 l. — Vérification : 7 tests ; scénarios TestScalePolicyItemsProduceValidatedPlanWithoutDiskPressure, TestScalePolicyProcessPressureDoesNotInventByteLoad.
│   ├── scale_wire_test.go — 2.0 Kio · 70 l. — Vérification : 2 tests ; scénarios TestSCALEWIRE1_AutoscaleChangeComesFromValidatedPlan, TestSCALEWIRE1_UnvalidatedPlanDoesNotChangeActiveSet.
│   ├── set.go — 8.5 Kio · 373 l. — Ensemble concurrent de valeurs Abelian, agrégat maintenu et snapshots isolés.
│   ├── set_bench_test.go — 692 o · 36 l. — Vérification : 2 benchmarks ; scénarios BenchmarkSetConstruction, BenchmarkCloneReadSet.
│   ├── sets_codec.go — 8.7 Kio · 316 l. — Encodage/décodage binaire de /sets et enveloppes de redirection, tailles contrôlées.
│   ├── sets_codec_bench_test.go — 1019 o · 37 l. — Vérification : 1 benchmarks ; scénarios BenchmarkEncodeSets.
│   ├── sets_codec_test.go — 2.9 Kio · 87 l. — Vérification : 3 tests, 1 cibles de fuzzing ; scénarios TestSetsBinaryWireFixture, TestSetsDecodersRejectUnbackedSizes.
│   ├── settings.go — 1.9 Kio · 111 l. — Paramètres du Node, adresses annoncées et réglages issus de l’environnement.
│   ├── summary.go — 16.0 Kio · 606 l. — Protocole des résumés dérivés : contributions, versions, deltas et échanges.
│   ├── summary_cache.go — 12.2 Kio · 427 l. — Lecture et mise à jour du cache compact, propagation et rafraîchissement des zones.
│   ├── summary_children_test.go — 2.7 Kio · 77 l. — Vérification : 1 tests ; scénarios TestSummaryChildrenMatchMapOracleThroughReorderedVersions.
│   ├── summary_maintenance_test.go — 2.4 Kio · 82 l. — Vérification : 1 tests ; scénarios TestBoundaryDiscoveryRepairsUnseenChildWhenPushesAreLost.
│   ├── summary_radix.go — 6.7 Kio · 281 l. — Arbre radix compressé des agrégats ; préfixes unaires virtuels et ancêtres.
│   ├── summary_radix_test.go — 3.0 Kio · 93 l. — Vérification : 3 tests, 1 benchmarks ; scénarios TestRadixSummariesMatchEveryLogicalPrefix, TestRadixForeignAggregateCutsOffLocalDescendants.
│   ├── summary_repair_test.go — 3.0 Kio · 81 l. — Vérification : 3 tests ; scénarios TestSummaryInventoryFoldRetriesWhenANewerDeltaRejectsTheSnapshot, TestOlderInventoryCompletionCannotClearANewerRetry.
│   ├── summary_restart_test.go — 10.4 Kio · 301 l. — Vérification : 4 tests ; scénarios TestSummaryChildRuntimeRestartConvergesWithRetainedParent, TestSummaryDelayedOldPhysicalContributionCannotRollbackAfterMove.
│   ├── summary_sharing_test.go — 2.0 Kio · 65 l. — Vérification : 3 tests ; scénarios TestPublishedSummaryValuesRemainImmutableOnDirectDelta, TestSharedUnarySummaryMatchesWireCorrectionAndMetricWidths.
│   ├── summary_test.go — 12.1 Kio · 331 l. — Vérification : 9 tests ; scénarios TestAcceptChildIgnoresDuplicateAndOlderRevision, TestAcceptChildNewerRevisionAndGenerationWin.
│   ├── tree.go — 6.7 Kio · 291 l. — Trie binaire générique : insertion, recherche, voisins XOR et parcours.
│   ├── tree_integrity_test.go — 2.0 Kio · 76 l. — Vérification : 3 tests ; scénarios TestShrinkRootItemsDoNotSelfAlias, TestShrinkDropsExistingSelfAggregate.
│   ├── tree_test.go — 11.3 Kio · 414 l. — Vérification : 9 tests ; scénarios TestNearestIsXorMinimum, TestExtractFillsEachBucketWithItsNearest.
│   ├── worker.go — 2.6 Kio · 97 l. — Ordonnance les tâches périodiques et propage leur annulation à l’arrêt.
│   ├── worker_context_test.go — 1.9 Kio · 76 l. — Vérification : 2 tests ; scénarios TestWorkerCloseCancelsInFlightContextualUpdate, TestWorkerCloseCancelsInFlightContextualRefresh.
│   ├── write.go — 1.6 Kio · 75 l. — Entrées d’écriture et suppression, validation des clés et garde mémoire.
│   ├── zone.go — 742 o · 30 l. — Identité géométrique d’une zone et réglages de délégation.
│   └── zonekey_test.go — 2.8 Kio · 86 l. — Vérification : 1 tests ; scénarios TestZoneKeysKeepTheLocationTreeAdjacent.
├── internal/ — 1241.6 Kio · 235 fichiers — Implémentations internes et infrastructure de vérification
│   ├── adapter/ — 134.6 Kio · 28 fichiers — Adaptateurs HTTP, issuer, contacts et observabilité
│   │   ├── http/ — 49.4 Kio · 12 fichiers
│   │   │   ├── http3server/ — 8.1 Kio · 2 fichiers
│   │   │   │   ├── server.go — 2.4 Kio · 106 l. — Serveur HTTPS TCP et HTTP/3 UDP partageant le même handler et l’arrêt.
│   │   │   │   └── server_test.go — 5.6 Kio · 189 l. — Vérification : 2 tests ; scénarios TestHTTP3AndHTTP2SameHandlerAndTCPFallback, TestHTTP3CancellationReleasesProxyUpstream.
│   │   │   ├── monitoring/ — 5.7 Kio · 2 fichiers
│   │   │   │   ├── doc.go — 406 o · 23 l. — Documentation du paquet internal/adapter/http/monitoring, responsabilités et frontières de dépendances.
│   │   │   │   └── monitoring.go — 5.3 Kio · 174 l. — Routes HTTP de santé, compteurs, propriété et état de l’autoscale.
│   │   │   └── p2p/ — 35.6 Kio · 8 fichiers
│   │   │       ├── causal_only_test.go — 468 o · 20 l. — Vérification : 1 tests ; scénarios TestLegacyTransfersAreNotExposed.
│   │   │       ├── content_records.go — 1.2 Kio · 43 l. — Route /records : paramètres, pagination/limites et réponse des contenus.
│   │   │       ├── doc.go — 439 o · 23 l. — Documentation du paquet internal/adapter/http/p2p, responsabilités et frontières de dépendances.
│   │   │       ├── p2p.go — 20.2 Kio · 736 l. — API HTTP publique du nœud : authentification, lectures, écritures et découverte.
│   │   │       ├── p2p_test.go — 8.4 Kio · 242 l. — Vérification : 5 tests ; scénarios TestParseGetFlags, TestDecodeRoutingKeyBase64URL.
│   │   │       ├── read_context_test.go — 1.4 Kio · 44 l. — Vérification : 1 tests ; scénarios TestReadHandlersPropagateRequestCancellation.
│   │   │       ├── read_policy_test.go — 2.5 Kio · 68 l. — Vérification : 2 tests ; scénarios TestHTTPReadPoliciesAreExplicitAndPropagateContexts, TestHTTPRejectsInvalidReadPoliciesBeforeDispatch.
│   │   │       └── write_conflict_test.go — 1.0 Kio · 34 l. — Vérification : 1 tests ; scénarios TestWriteConflictIsPermanentAndUnavailableRemainsRetryable.
│   │   ├── issuer/ — 27.5 Kio · 3 fichiers
│   │   │   ├── doc.go — 452 o · 22 l. — Documentation du paquet internal/adapter/issuer, responsabilités et frontières de dépendances.
│   │   │   ├── server.go — 21.6 Kio · 763 l. — Émission et vérification des identités ; tokens et commandes de scaling.
│   │   │   └── server_scale_test.go — 5.5 Kio · 186 l. — Vérification : 5 tests ; scénarios TestScaleReconcilesGhostScaleCount, TestDrainLockRespectsDownCooldown.
│   │   ├── meshhttp/ — 20.1 Kio · 5 fichiers
│   │   │   ├── doc.go — 232 o · 4 l. — Documentation du paquet internal/adapter/meshhttp, responsabilités et frontières de dépendances.
│   │   │   ├── http.go — 5.7 Kio · 200 l. — Client/serveur HTTP inter-nœuds, enveloppes du protocole et mapping des erreurs.
│   │   │   ├── http_test.go — 2.0 Kio · 48 l. — Vérification : 2 tests ; scénarios TestRefusalRetainsIdentityAndCausalKnowledge, TestKnowledgeReferenceMissSurvivesRPCRefusal.
│   │   │   ├── inventory_page_test.go — 9.7 Kio · 260 l. — Vérification : 5 tests ; scénarios TestInventoryQueryTransfersMoreThan32MiBInBoundedHTTPPages, TestInventoryHTTPAllowsOneRowBeyondSoftPageBudget.
│   │   │   └── transport_test.go — 2.5 Kio · 71 l. — Vérification : 2 tests ; scénarios TestSharedHTTPPoolPreservesRefusalAndCancellation, TestSharedHTTPPoolKeepsRequestDeadline.
│   │   ├── observability/ — 17.8 Kio · 5 fichiers
│   │   │   ├── logging/ — 1.5 Kio · 2 fichiers
│   │   │   │   ├── doc.go — 356 o · 22 l. — Documentation du paquet internal/adapter/observability/logging, responsabilités et frontières de dépendances.
│   │   │   │   └── logging.go — 1.2 Kio · 38 l. — Configuration des logs structurés et adaptation des loggers standards.
│   │   │   └── traffic/ — 16.3 Kio · 3 fichiers
│   │   │       ├── doc.go — 391 o · 22 l. — Documentation du paquet internal/adapter/observability/traffic, responsabilités et frontières de dépendances.
│   │   │       ├── traffic.go — 6.8 Kio · 300 l. — Mesure du trafic entrant/sortant, octets, statuts et préfixes consultés.
│   │   │       └── traffic_test.go — 9.1 Kio · 321 l. — Vérification : 10 tests ; scénarios TestUnknownPathsCannotGrowTheMapWithoutBound, TestDeclaredRoutesKeepTheirOwnCounterUnderAFlood.
│   │   └── peer/ — 19.8 Kio · 3 fichiers
│   │       ├── contact.go — 11.3 Kio · 470 l. — Contact réseau distant : RPC P2P, certificat, token et transport HTTP.
│   │       ├── contact_test.go — 8.1 Kio · 265 l. — Vérification : 8 tests ; scénarios TestNewContactSetsPrimaryIP, TestPingPropagatesNon2xxAsError.
│   │       └── doc.go — 402 o · 23 l. — Documentation du paquet internal/adapter/peer, responsabilités et frontières de dépendances.
│   ├── architecture/ — 2.4 Kio · 1 fichiers — Tests des frontières de dépendances
│   │   └── boundaries_test.go — 2.4 Kio · 85 l. — Vérification : 1 tests ; scénarios TestProductionDependencyBoundaries.
│   ├── auth/ — 9.4 Kio · 3 fichiers — Authentification cryptographique
│   │   ├── cert.go — 7.0 Kio · 287 l. — Clés Ed25519, certificats de nœuds, tokens clients, scopes et vérification.
│   │   ├── cert_test.go — 2.1 Kio · 84 l. — Vérification : 3 tests ; scénarios TestNodeCertSignAndVerify, TestClientTokenScopeAndEncode.
│   │   └── doc.go — 340 o · 22 l. — Documentation du paquet internal/auth, responsabilités et frontières de dépendances.
│   ├── benchmark/ — 134.5 Kio · 14 fichiers — Génération de charge, mesures et oracles
│   │   ├── benchmark_test.go — 10.2 Kio · 323 l. — Vérification : 10 tests ; scénarios TestDatasetDeterminismAndEmpiricalCSV, TestLocationUsesComplete96BitZoneID.
│   │   ├── dataset.go — 9.2 Kio · 241 l. — Configuration et génération déterministe des jeux de charge et distributions.
│   │   ├── diagnosis.go — 840 o · 21 l. — Diagnostic des résultats : saturation, refus et causes des écarts.
│   │   ├── network.go — 13.6 Kio · 493 l. — Réseau contrôlé de benchmark utilisant les services et disques du système.
│   │   ├── post_load_test.go — 1.6 Kio · 57 l. — Vérification : 2 tests ; scénarios TestPostLoadWindowKeepsPolicyAndObservationsActive, TestPostLoadWindowBounds.
│   │   ├── report.go — 12.5 Kio · 157 l. — Production des rapports et graphiques des campagnes.
│   │   ├── resource_test.go — 4.5 Kio · 150 l. — Vérification : 6 tests ; scénarios TestMachineSlotsSerializeServiceDemandWithoutNestedDeadlock, TestFormatProgressIncludesPublicRootPreview.
│   │   ├── routing_test.go — 1.8 Kio · 54 l. — Vérification : 2 tests ; scénarios TestJoinDoesNotBounceWritesBetweenHolders, TestAppliedLocallyDoesNotCrossTheWire.
│   │   ├── run.go — 28.7 Kio · 820 l. — Boucle de campagne : charge, échantillons, latences, résultats et persistance JSON.
│   │   ├── scale.go — 19.8 Kio · 653 l. — Pilotage expérimental du scaling et suivi des événements d’activation.
│   │   ├── scale_state_test.go — 11.4 Kio · 368 l. — Vérification : 4 tests ; scénarios TestScalerBookkeepingStateGraph, TestSplitIDNeverRepeatsForkOnceJoinerIsInView.
│   │   ├── split_test.go — 4.9 Kio · 136 l. — Vérification : 3 tests ; scénarios TestSplitIDRespectsGuardAndValidatesPlan, TestSplitIDPreservesFutureDepthOnEquallyBalancedForks.
│   │   ├── summary.go — 11.5 Kio · 408 l. — Oracle des sommes et comptes, audits de convergence des agrégats.
│   │   └── summary_exact_test.go — 4.0 Kio · 109 l. — Vérification : 4 tests ; scénarios TestSummaryOracleRequiresExactIntegerSumsAndFiniteValues, TestSummaryAuditIncludesDeletedPrefixes.
│   ├── causal/ — 76.2 Kio · 14 fichiers — Connaissance CRDT et preuves d’autorité
│   │   ├── authority.go — 9.6 Kio · 337 l. — Domaines d’autorité, holders, grants, tokens et certificats de transfert.
│   │   ├── causal_test.go — 22.0 Kio · 586 l. — Vérification : 21 tests ; scénarios TestCellMatchesIndependentXORDistance, TestRegionSubtractConservesDisjointCoverage.
│   │   ├── clone.go — 1.2 Kio · 39 l. — Copie détachée de la connaissance causale pour éviter les mutations partagées.
│   │   ├── delta_order_test.go — 981 o · 28 l. — Vérification : 1 tests ; scénarios TestDeltaSinceOrdersAliasedZoneTransfersCanonically.
│   │   ├── insert_bench_test.go — 1.8 Kio · 60 l. — Vérification : 2 benchmarks ; scénarios BenchmarkTopologyDuplicateMerge, BenchmarkTopologyKnowledgeClosure.
│   │   ├── intent.go — 729 o · 24 l. — Intentions de jointure : contenu, digest et validation.
│   │   ├── placement.go — 2.6 Kio · 110 l. — Chaînes de placement physique des vnodes et résolution du détenteur.
│   │   ├── proof_queries_test.go — 1.9 Kio · 66 l. — Vérification : 1 tests ; scénarios TestReplicaProofQueriesReturnOnlyDetachedTerminalGrants.
│   │   ├── region.go — 1.4 Kio · 38 l. — Adaptation de la géométrie des régions aux preuves causales.
│   │   ├── retirement.go — 2.5 Kio · 103 l. — Faits de retrait de vnodes et conditions de validité de leur application.
│   │   ├── retirement_test.go — 3.0 Kio · 66 l. — Vérification : 1 tests ; scénarios TestRetirementUsesCausalClockAndCannotResurrect.
│   │   ├── topology.go — 16.6 Kio · 561 l. — Réplique CRDT : faits, frontier, fusion, dépendances, vues et routage.
│   │   ├── topology_cache_test.go — 11.0 Kio · 319 l. — Vérification : 6 tests, 2 benchmarks ; scénarios TestCachedCurrentPublishesOnlyValidatedReadyMembership, TestCachedCurrentMOVEKeepsMembershipButChangesPhysicalRoute.
│   │   └── zone_transfer_bench_test.go — 1010 o · 38 l. — Vérification : 1 benchmarks ; scénarios BenchmarkZoneTransferHistory.
│   ├── mesh/ — 146.3 Kio · 17 fichiers — Services distribués et reprise inter-nœuds
│   │   ├── cold.go — 6.8 Kio · 229 l. — Exécute et reprend les regroupements à froid et retraits de vnodes.
│   │   ├── cold_test.go — 17.7 Kio · 552 l. — Vérification : 8 tests ; scénarios TestDurableColdFoldTransfersDataReceiptsAndEmptyKeyspace, TestColdFoldRecoversEveryMessageCut.
│   │   ├── handoff_stall_repro_test.go — 6.5 Kio · 173 l. — Vérification : 2 tests ; scénarios TestObservedPreFill250kIsInternallyConsistent, TestLogicalDeadlock_FrozenDonateKeepsFenceAcrossFailedInstall.
│   │   ├── knowledge_clone_test.go — 3.3 Kio · 120 l. — Vérification : 1 tests, 1 benchmarks ; scénarios TestKnowledgeFrameTypedCopiesMatchWireAndOwnAllFields, BenchmarkKnowledgeFrameCopies.
│   │   ├── knowledge_wire.go — 7.8 Kio · 273 l. — Échanges de connaissance par frames/digests, mémorisation de ce que connaît un pair.
│   │   ├── knowledge_wire_test.go — 12.5 Kio · 380 l. — Vérification : 9 tests ; scénarios TestKnowledgeWireFullThenReferencesAndReceiverRestart, TestKnowledgeWireLostACKRetriesFullIdempotently.
│   │   ├── query.go — 7.3 Kio · 252 l. — Lectures distribuées, couverture des zones, budgets, projection et parallélisme borné.
│   │   ├── query_page_test.go — 5.7 Kio · 147 l. — Vérification : 7 tests ; scénarios TestPaginatedQueryRetriesWholeReadAfterMutation, TestPaginatedQueryBoundsRetriesAndNeverReturnsPartialResult.
│   │   ├── query_parallel_test.go — 2.2 Kio · 85 l. — Vérification : 1 tests ; scénarios TestQueryHostFanoutIsBoundedAndResultsRetainCoverageOrder.
│   │   ├── query_test.go — 4.1 Kio · 123 l. — Vérification : 2 tests ; scénarios TestQueryPrefixDoesNotTransferUnrelatedRecords, TestQueryPrefixKeepsCoverageAfterMoveAndRejectsUnavailableShard.
│   │   ├── repeated_handoff_test.go — 1.9 Kio · 71 l. — Vérification : 1 tests ; scénarios TestPreviouslyInstalledZoneCannotBypassNextHandoffFence.
│   │   ├── service.go — 33.2 Kio · 1048 l. — Service distribué central : messages, écritures, synchronisation et transferts.
│   │   ├── service_test.go — 26.3 Kio · 870 l. — Vérification : 12 tests ; scénarios TestConcurrentActivationPublicationUsesOneRecord, TestWriterLearnsJoinAndRoutesNextWriteDirectly.
│   │   ├── writer.go — 5.2 Kio · 186 l. — Writer client : connaissance de topologie, routage direct et traitement des refus.
│   │   ├── writer_bootstrap_test.go — 984 o · 36 l. — Vérification : 2 tests ; scénarios TestWriterRequiresBootstrapKnowledge, TestWriterSkipsEmptyBootstrapForValidSeed.
│   │   ├── writer_refusal_test.go — 1.8 Kio · 57 l. — Vérification : 1 tests ; scénarios TestWriterPreservesVersionOnlyServerRefusal.
│   │   └── zone_identity_test.go — 3.0 Kio · 96 l. — Vérification : 1 tests ; scénarios TestCoincidentAncestorZonesTransferBottomUpWithOneWriterEach.
│   ├── modelcheck/ — 34.3 Kio · 8 fichiers — Exploration de machine d’états
│   │   ├── actions.go — 7.0 Kio · 296 l. — Actions activables de la machine d’états et simulation de reprise.
│   │   ├── causal_test.go — 3.9 Kio · 138 l. — Vérification : 1 tests ; scénarios TestCausalDivergentViewsExplore.
│   │   ├── doc.go — 731 o · 25 l. — Documentation du paquet internal/modelcheck, responsabilités et frontières de dépendances.
│   │   ├── explore.go — 733 o · 41 l. — Exploration des états atteignables et recherche de violations d’invariants.
│   │   ├── model_test.go — 7.9 Kio · 322 l. — Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestModel_ExhaustiveHandoffInterleavings, TestModel_AckedWriteSurvivesCrash.
│   │   ├── summary_tree_test.go — 5.1 Kio · 179 l. — Vérification : 3 tests ; scénarios TestSummaryLocalityWindows, TestDirectChildSummaryModel.
│   │   ├── world.go — 6.2 Kio · 252 l. — État du modèle, copies, empreintes et invariants vérifiés.
│   │   └── zone_tree_test.go — 2.9 Kio · 132 l. — Vérification : 1 tests ; scénarios TestModel_ZoneTreeHandoff.
│   ├── protocol/ — 340.7 Kio · 76 fichiers — Kernel pur : géométrie, propriété, capacité et plans
│   │   ├── architecture_test.go — 5.5 Kio · 210 l. — Vérification : 6 tests ; scénarios TestArchitectureImports, TestArchitectureIdentities.
│   │   ├── autoscale.go — 5.1 Kio · 224 l. — Décision pure de scaling à partir de pression, ressources et horizon temporel.
│   │   ├── balloon.go — 10.3 Kio · 425 l. — Recherche de configurations à froid ; plans consultatifs, sans exécution automatique.
│   │   ├── balloon_test.go — 2.9 Kio · 108 l. — Vérification : 2 tests ; scénarios TestBalloonReducesColdVNodesDeterministically, TestBalloonNoSideEffectsOnView.
│   │   ├── capacity.go — 8.8 Kio · 383 l. — Comptabilité de ressources, offres et réservations d’espace entrant.
│   │   ├── capacity_concurrent_test.go — 1.5 Kio · 85 l. — Vérification : 2 tests, 1 cibles de fuzzing ; scénarios TestCapacity_TwoGoroutinesOneReservation, TestCapacity_ConcurrentHandoffsNeverExceedC.
│   │   ├── capacity_reservation_fuzz_test.go — 908 o · 50 l. — Vérification : 1 cibles de fuzzing ; scénarios FuzzReservationNeverExceedsC.
│   │   ├── capacity_test.go — 893 o · 48 l. — Vérification : 2 tests ; scénarios TestAccountNeverOvershootsC, TestConcurrentAccountNeverOvershootsC.
│   │   ├── chaos_test.go — 1.5 Kio · 58 l. — Vérification : 1 tests ; scénarios TestChaos_OwnerCapacityAndNoUnreadiedOwner.
│   │   ├── codec.go — 21.9 Kio · 879 l. — Alphabets d’encodage, identités et placement de cibles de split pondérées.
│   │   ├── doc.go — 1.1 Kio · 33 l. — Documentation du paquet internal/protocol, responsabilités et frontières de dépendances.
│   │   ├── forwarding.go — 3.2 Kio · 138 l. — Table de forwarding, chaînes de destinations et parcours borné.
│   │   ├── forwarding_test.go — 4.4 Kio · 155 l. — Vérification : 9 tests ; scénarios TestForwardOnly_NeverServesResidual, TestStaleRead_ExpiredTraceResolvesFresh.
│   │   ├── gaps_test.go — 4.4 Kio · 173 l. — Vérification : 5 tests ; scénarios TestHND4_FreezePartitionsMutations, TestHND4_WriteRacingFreezeHasNoThirdCase.
│   │   ├── gc_test.go — 858 o · 35 l. — Vérification : 1 tests ; scénarios TestGC1_ResidualDropRequiresDurabilityFence.
│   │   ├── halfspace_test.go — 1.1 Kio · 39 l. — Vérification : 1 tests ; scénarios TestRangeHalfSpaceIgnoresThirdPartyNeighbors.
│   │   ├── handoff.go — 11.1 Kio · 510 l. — Machine d’états des transferts, snapshots, miroir, freeze et activation.
│   │   ├── handoff_component_build_test.go — 7.8 Kio · 312 l. — Vérification : 6 tests ; scénarios TestACT2_ComponentsCoverValidatedPlan, TestIndependentLeavesAreSeparateComponents.
│   │   ├── handoff_component_fuzz_test.go — 4.3 Kio · 159 l. — Vérification : 2 cibles de fuzzing ; scénarios FuzzACT2_IndependentComponentActivation, FuzzActivationComponents_NoUnpreparedOwnershipChange.
│   │   ├── handoff_dag.go — 10.2 Kio · 426 l. — Dépendances de transferts et composants d’activation ordonnés.
│   │   ├── handoff_dag_test.go — 5.7 Kio · 200 l. — Vérification : 8 tests ; scénarios TestDAG1_ChangedChildrenBeforeParent, TestDAG1_ParentDoesNotRequireChildrenFrozen.
│   │   ├── handoff_freeze_test.go — 820 o · 41 l. — Vérification : 1 cibles de fuzzing ; scénarios FuzzFreeze_NoGap.
│   │   ├── handoff_gates_test.go — 8.6 Kio · 354 l. — Vérification : 16 tests, 3 cibles de fuzzing ; scénarios TestHandoff_MirrorOpenedBeforeSnapshotBoundary, TestHandoff_DuplicateMirrorIdempotent.
│   │   ├── handoff_recovery.go — 2.5 Kio · 116 l. — Résolution des intentions et décision de reprise selon le rôle durable.
│   │   ├── handoff_recovery_test.go — 3.4 Kio · 118 l. — Vérification : 3 tests ; scénarios TestRoleFromView_IgnoresVolatileDonorMemory, TestResolveIntent_IdempotentAfterCAS.
│   │   ├── hottrie.go — 6.1 Kio · 234 l. — Planification des splits chauds avec garanties de propriété et estimation du soulagement.
│   │   ├── hottrie_fuzz_test.go — 1.3 Kio · 54 l. — Vérification : 1 cibles de fuzzing ; scénarios FuzzHotTrie_NoExternalSteal.
│   │   ├── hottrie_gates_test.go — 7.4 Kio · 248 l. — Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestHotTrie_NoExternalStealExhaustive8Bit, TestHotTrie_SafeAtomEscalates.
│   │   ├── hottrie_test.go — 6.6 Kio · 244 l. — Vérification : 7 tests ; scénarios TestValidatePlanIgnoresPlannerChanges, TestHotTrieSafeSpawn.
│   │   ├── id.go — 9.3 Kio · 409 l. — Identifiants 96 bits, distance XOR, préfixes, clés de zones et interfaces d’encodage.
│   │   ├── id_gate1_test.go — 4.5 Kio · 173 l. — Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestZoneID_WorldEqualsCollection, TestZoneID_LocationPrefixWins.
│   │   ├── id_guard_test.go — 3.5 Kio · 125 l. — Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestGuard_SingleCompetitor, TestGuard_ClosestPrefixCompetitorWins.
│   │   ├── invariants_test.go — 2.1 Kio · 81 l. — Vérification : 6 tests ; scénarios TestID1_ZoneIDIs96Bits, TestID1_VNodeEncodeDecodeRoundTrip.
│   │   ├── load_split_fork_test.go — 3.6 Kio · 147 l. — Vérification : 2 tests ; scénarios TestBestLoadSplitForkBalancesItems, TestBestLoadSplitForkHotNameDoesNotEmptyDonor.
│   │   ├── long_skip_test.go — 312 o · 21 l. — Fixtures et helpers de test.
│   │   ├── machine_test.go — 3.8 Kio · 164 l. — Vérification : 7 tests ; scénarios TestMachineAccountingNeverOvershootsC, TestReservationBecomesStagingWithoutDoubleCount.
│   │   ├── mutation.go — 295 o · 19 l. — Types purs des mutations et numéros de séquence.
│   │   ├── mutation_test.go — 3.9 Kio · 139 l. — Vérification : 5 tests ; scénarios TestMUT1_SnapshotAndMirrorCoverThroughF, TestMUT1_HoleBeforeFreezeRefused.
│   │   ├── near_test.go — 2.8 Kio · 133 l. — Vérification : 4 tests ; scénarios TestRandomNameNearKeepsPrefixBits, TestPreferNearTargetsDistinct.
│   │   ├── plan.go — 8.6 Kio · 331 l. — Plans de topologie, raisons persistées, validation XOR et score des offres.
│   │   ├── plan_noglobal_test.go — 694 o · 33 l. — Vérification : 1 tests ; scénarios TestPlanner_NoGlobalOracleAPI.
│   │   ├── plan_relief_test.go — 1.1 Kio · 44 l. — Vérification : 2 tests ; scénarios TestSelectReliefStopsAtHotLeaves, TestSelectReliefEmptyWhenAlreadyUnderTarget.
│   │   ├── plan_score_test.go — 1.6 Kio · 63 l. — Vérification : 2 tests ; scénarios TestAssignHostsSeparatesHotSiblings, TestScoreOfferBeatsNaiveDiskOnRandomOffers.
│   │   ├── plan_test.go — 674 o · 26 l. — Vérification : 2 tests ; scénarios TestPlanHasNoStart, TestPlanReasonEncodingRemainsStable.
│   │   ├── plan_validate_test.go — 6.1 Kio · 197 l. — Vérification : 9 tests ; scénarios TestValidatePlan_IgnoresPredictedOwners, TestValidatePlan_ComputesEveryChangedZone.
│   │   ├── prefer_near_leaf_test.go — 6.9 Kio · 237 l. — Vérification : 3 tests ; scénarios TestBadPreferNearHistoricalFails, TestPreferNearSplit_NoSteal.
│   │   ├── prefer_near_multi_test.go — 4.4 Kio · 132 l. — Vérification : 2 tests ; scénarios TestPreferNearSplitMultiNoSteal, TestPreferNearSplitVsDeepName.
│   │   ├── prefix_bounds_test.go — 730 o · 25 l. — Vérification : 1 tests ; scénarios TestRandomNameNearPreservesRequestedPrefixAtBounds.
│   │   ├── prefix_test.go — 755 o · 35 l. — Vérification : 2 tests ; scénarios TestGuardBitAndPrefix, TestFirstDiffFrom.
│   │   ├── protocol_contract_test.go — 6.6 Kio · 224 l. — Vérification : 11 tests ; scénarios TestProtocolContract, TestOWN1_OwnerIsArgminXOR.
│   │   ├── protocol_scenarios_test.go — 4.6 Kio · 173 l. — Vérification : 8 tests ; scénarios TestScenarioPessimisticNearCapNoOvershoot, TestScenarioMirrorRhoLadder.
│   │   ├── reconfiguration.go — 2.9 Kio · 112 l. — Priorités et préemption des reconfigurations froides par les splits chauds.
│   │   ├── reconfiguration_test.go — 1.9 Kio · 67 l. — Vérification : 3 tests ; scénarios TestColdReconfigurationHotSplitPreemptsTouchedVNode, TestColdReconfigurationUnrelatedHotSplitDoesNotPreempt.
│   │   ├── region.go — 2.4 Kio · 105 l. — Algèbre des régions : intersection, soustraction, couverture et cellule XOR.
│   │   ├── regional.go — 2.0 Kio · 67 l. — Plan d’ajout régional respectant les propriétaires existants.
│   │   ├── regional_gates_test.go — 1.6 Kio · 62 l. — Vérification : 1 tests ; scénarios TestREG1_EveryKeyOutsideRegionUnchanged.
│   │   ├── retired_namespace_test.go — 1.3 Kio · 42 l. — Vérification : 1 tests ; scénarios TestHotGrowthSkipsRetiredAddresses.
│   │   ├── scale_gates_test.go — 8.3 Kio · 319 l. — Vérification : 16 tests, 1 cibles de fuzzing ; scénarios TestAutoscale_IncrementalPeelUntilPressureRelieved, TestAutoscale_DiskPressureMovesNotHotTrie.
│   │   ├── scale_policy_test.go — 2.5 Kio · 64 l. — Vérification : 3 tests ; scénarios TestScalePolicyItemLoadIsDistinctFromByteCapacity, TestScalePolicyCoincidentZonesCannotManufactureRelief.
│   │   ├── scale_test.go — 2.3 Kio · 80 l. — Vérification : 4 tests ; scénarios TestAUTO1_MoveBeforeHotWhenDiskOnly, TestAUTO1_WritePrefersHotTrieNotMove.
│   │   ├── serving_test.go — 5.5 Kio · 210 l. — Vérification : 11 tests ; scénarios TestHandoffPipelineReadyIsNotOwner, TestActivationRequiresEveryCapturedZoneReady.
│   │   ├── spawn_growth_sim_test.go — 12.0 Kio · 461 l. — Vérification : 2 tests ; scénarios TestSuccessiveSplitGrowth, TestSuccessiveSplitGrowthCompare.
│   │   ├── spawn_placement_sim_test.go — 17.7 Kio · 633 l. — Vérification : 1 tests ; scénarios TestSpawnPlacementStrategiesMonteCarlo.
│   │   ├── split_load_test.go — 11.2 Kio · 393 l. — Vérification : 7 tests ; scénarios TestSplitLoadDichotomyHalvesRelievesOwner, TestSplitLoadDichotomyThirdsBalanced.
│   │   ├── topology.go — 9.7 Kio · 427 l. — Vue de topologie, vnodes actifs, métadonnées et index de propriété.
│   │   ├── topology_owner_fuzz_test.go — 1.3 Kio · 52 l. — Vérification : 2 cibles de fuzzing ; scénarios FuzzViewOwner, FuzzDeltaApply.
│   │   ├── topology_test.go — 5.6 Kio · 207 l. — Vérification : 9 tests ; scénarios TestViewOwnerIgnoresCapacity, TestViewRejectsDuplicateID.
│   │   ├── transition.go — 4.0 Kio · 144 l. — Compile les plans validés en transferts, placements, ajouts et retraits.
│   │   ├── transition_test.go — 2.0 Kio · 85 l. — Vérification : 2 tests ; scénarios TestTransitionCompilesAddPairwiseBottomUpAndRetire, TestRetireRequiresEmptyAuthoritySet.
│   │   ├── verification_doc_test.go — 3.4 Kio · 139 l. — Vérification : 1 tests ; scénarios TestVerificationDocMatchesTests.
│   │   ├── visibility_bound_test.go — 2.7 Kio · 76 l. — Vérification : 2 tests ; scénarios TestHotSplitGuardCannotCertifyAnOmittedCompetitor, TestCompleteViewHotWavesCommuteWithoutExternalCapture.
│   │   ├── xor_fuzz_test.go — 712 o · 24 l. — Vérification : 1 cibles de fuzzing ; scénarios FuzzXORCompareOwner.
│   │   ├── xor_index.go — 1.2 Kio · 44 l. — Index de voisinage XOR utilisé pour trouver le propriétaire efficacement.
│   │   ├── xor_index_test.go — 5.2 Kio · 198 l. — Vérification : 3 tests, 1 benchmarks ; scénarios TestXORIndexMatchesLinearAcrossAllBitsAndMutations, TestBulkViewValidationAndDetachedConcurrentClones.
│   │   ├── xor_test.go — 1.7 Kio · 88 l. — Vérification : 4 tests ; scénarios TestXORCompareAgreesWithByteDistances, TestOwnerMatchesStaticOwner.
│   │   └── zone_identity_test.go — 4.3 Kio · 118 l. — Vérification : 6 tests ; scénarios TestDAGPreservesCoincidentAncestorZones, TestComponentKeepsCoincidentZoneMovesDistinct.
│   ├── simulation/ — 83.9 Kio · 15 fichiers — Scénarios de réseau contrôlé
│   │   ├── aggregate_test.go — 7.8 Kio · 237 l. — Vérification : 1 tests ; scénarios TestRootAggregateNeverContradictsItsChildrenDuringHandoff.
│   │   ├── causal_test.go — 3.8 Kio · 117 l. — Fixtures et helpers de test : causalRPC.
│   │   ├── concurrent_join_test.go — 14.6 Kio · 538 l. — Vérification : 5 tests ; scénarios TestConvergence_BurstJoin_FromOneBootstrap, TestConvergence_BurstJoin_RandomBootstraps.
│   │   ├── convergence_test.go — 13.0 Kio · 471 l. — Vérification : 3 tests ; scénarios TestConvergence_TwoNodes_TotalPreserved, TestConvergence_GrowingNetwork_Sequential.
│   │   ├── delete_test.go — 2.1 Kio · 86 l. — Vérification : 2 tests ; scénarios TestDeleteReachesOwnerFromAnyEdge, TestDeleteUnknownIdIsNoOp.
│   │   ├── discovery_test.go — 2.6 Kio · 83 l. — Vérification : 1 tests ; scénarios TestAChainOfNodesReachesFullKnowledgeOfTheMesh.
│   │   ├── doc.go — 1.0 Kio · 30 l. — Documentation du paquet internal/simulation, responsabilités et frontières de dépendances.
│   │   ├── durable_test.go — 2.1 Kio · 76 l. — Fixtures et helpers de test : durableNetwork.
│   │   ├── e2e_test.go — 3.9 Kio · 120 l. — Vérification : 1 tests ; scénarios TestEdgeAbsorbReadWriteDeleteEndToEnd.
│   │   ├── large_scale_test.go — 11.9 Kio · 407 l. — Vérification : 3 tests ; scénarios TestConvergence_LargeScale_Burst, TestConvergence_MixedInsertsAndRebalance.
│   │   ├── long_skip_test.go — 258 o · 20 l. — Vérification : 1 tests ; scénarios TestMain.
│   │   ├── partition_test.go — 6.3 Kio · 193 l. — Vérification : 2 tests ; scénarios TestConvergence_PartitionRemergeKeepsTheUnion, TestPartitionedReadIsAMissNotAnEmptyZone.
│   │   ├── pathfill_test.go — 4.3 Kio · 129 l. — Vérification : 2 tests ; scénarios TestQueueBackpressureOnNode, TestPathFillFromOwnerNeighbor.
│   │   ├── peer.go — 7.4 Kio · 323 l. — Réseau simulé et pairs : transport contrôlé, pertes et accessibilité.
│   │   └── read_policy_test.go — 3.1 Kio · 77 l. — Vérification : 1 tests ; scénarios TestCausalReadModesSurviveDroppedColdTransfersAndPartition.
│   ├── storage/ — 272.6 Kio · 52 fichiers — Persistance Bolt, écritures et transferts durables
│   │   ├── address_authority_test.go — 2.4 Kio · 76 l. — Vérification : 1 tests ; scénarios TestSameXORAddressDoesNotBypassFreezeOrDiskIdentity.
│   │   ├── causal_cache.go — 4.0 Kio · 119 l. — Cache immuable des faits et vues causales, réutilisé entre transactions.
│   │   ├── causal_crash_test.go — 3.8 Kio · 124 l. — Vérification : 1 tests ; scénarios TestCausalCrashCutsPreserveSingleWriterAndAcknowledgedRows.
│   │   ├── causal_data.go — 29.2 Kio · 984 l. — Persistance de l’autorité causale, genèse, transferts, installations et placements.
│   │   ├── causal_data_test.go — 8.5 Kio · 271 l. — Vérification : 4 tests ; scénarios TestBatchedAppliesKeepReceiptsAndContiguousHistory, TestNewZoneRegistrationKeepsCachedControlImmutable.
│   │   ├── causal_merge_test.go — 2.8 Kio · 84 l. — Vérification : 1 tests ; scénarios TestConcurrentKnowledgeMergeCommitsOnceAndNeverInstallsAuthority.
│   │   ├── causal_review_test.go — 4.8 Kio · 154 l. — Vérification : 3 tests ; scénarios TestCausalLateGCDoesNotDeleteReturnedAuthority, TestCausalInventoryRefusesInstalledShadow.
│   │   ├── causal_zone.go — 14.5 Kio · 544 l. — État causal par zone, freeze, staging et journal de découverte des zones transférées.
│   │   ├── causal_zone_test.go — 12.0 Kio · 378 l. — Vérification : 7 tests ; scénarios TestMIG1_EmitCausalRequiresTransferredZones, TestMIG1_CollectTransferredAfterMigrationSet.
│   │   ├── cold.go — 13.6 Kio · 497 l. — Persistance des drains, pins et témoins de compaction/retrait à froid.
│   │   ├── compact_receipts_test.go — 5.3 Kio · 165 l. — Vérification : 3 tests ; scénarios TestCompactReceiptsPreserveOldResultsAcrossHandoffAndRestart, TestCompactReceiptEncodingDoesNotScaleWithOldValue.
│   │   ├── content_payload_test.go — 1.4 Kio · 59 l. — Vérification : 1 tests ; scénarios TestPayloadPersistsAndChangesSnapshotSeal.
│   │   ├── data.go — 34.4 Kio · 1133 l. — Store Bolt : records, mutations, reçus, snapshots, staging et capacité atomique.
│   │   ├── data_test.go — 2.7 Kio · 99 l. — Vérification : 2 tests ; scénarios TestCapacityIncludesRetryHistoryAndRollsBackRejectedWrite, TestUninitializedStoreCannotWriteFromTopologyAlone.
│   │   ├── data_types.go — 1.6 Kio · 58 l. — Structures persistées de topologie, seals et reçus de transfert.
│   │   ├── doc.go — 195 o · 4 l. — Documentation du paquet internal/storage, responsabilités et frontières de dépendances.
│   │   ├── insert_bench_test.go — 2.6 Kio · 83 l. — Vérification : 1 benchmarks ; scénarios BenchmarkCausalInsert.
│   │   ├── inventory_metrics.go — 2.3 Kio · 82 l. — Inventaires projetés sur les métriques, sans charger les payloads.
│   │   ├── inventory_metrics_test.go — 4.2 Kio · 121 l. — Vérification : 2 tests ; scénarios TestWalkInventoryMetricsMatchesSnapshotAndStopsOnError, TestPlanningTotalsCacheTracksCommittedVersionAndRejectsMissingIndex.
│   │   ├── inventory_page.go — 6.2 Kio · 215 l. — Pagination des inventaires avec curseurs et budgets de réponse.
│   │   ├── inventory_page_test.go — 8.3 Kio · 224 l. — Vérification : 5 tests ; scénarios TestInventoryPagesPreserveCanonicalPrefixAndRejectChangedOrUnknownCursor, TestInventoryPagesResumeAfterEmptyZone.
│   │   ├── inventory_projection_bench_test.go — 1.5 Kio · 46 l. — Vérification : 1 benchmarks ; scénarios BenchmarkInventoryPayloadProjection.
│   │   ├── inventory_revision.go — 708 o · 27 l. — Watermark de pagination invalidant les curseurs devenus obsolètes.
│   │   ├── knowledge_bench_test.go — 1.4 Kio · 39 l. — Vérification : 1 benchmarks ; scénarios BenchmarkCausalKnowledgeRebuild.
│   │   ├── local_seed.go — 2.5 Kio · 98 l. — Import initial hors ligne en lots atomiques puis scellement du seed.
│   │   ├── local_seed_test.go — 1.2 Kio · 40 l. — Vérification : 1 tests ; scénarios TestLocalSeedIsAtomicIdempotentAndSealable.
│   │   ├── migration_journal_test.go — 2.6 Kio · 79 l. — Vérification : 1 tests ; scénarios TestWarmZoneJournalSurvivesRestartWithoutRewritingAuthority.
│   │   ├── offline_audit.go — 2.5 Kio · 104 l. — Audit en lecture seule : collections, valeurs, buckets et allocation du disque.
│   │   ├── offline_export.go — 1.6 Kio · 57 l. — Export canonique en flux des records actuels, sans transférer l’autorité du disque.
│   │   ├── offline_export_test.go — 1.2 Kio · 49 l. — Vérification : 1 tests ; scénarios TestOfflineExportPreservesContentAndTombstones.
│   │   ├── permission.go — 2.6 Kio · 78 l. — Vérification du droit local d’écriture pour une zone et une transaction.
│   │   ├── phase_authority_test.go — 10.2 Kio · 324 l. — Vérification : 2 tests ; scénarios TestAuthorityAndCompleteReadsAtEveryDurableHandoffCut, TestRetiredHolderWithStaleTopologyNeverRegainsWriterAfterTwoHandoffs.
│   │   ├── planning_stats.go — 7.8 Kio · 256 l. — Index incrémental des volumes et comptes alimentant monitoring et planification.
│   │   ├── planning_stats_test.go — 11.4 Kio · 347 l. — Vérification : 4 tests, 1 benchmarks ; scénarios TestPlanningStatsTrackMutationsReceiptsAndReopen, TestPlanningStatsRollbackDoesNotPublishDerivedChanges.
│   │   ├── query.go — 2.5 Kio · 94 l. — Inventaires causaux autorisés par préfixe et vérification de couverture.
│   │   ├── query_test.go — 4.4 Kio · 131 l. — Vérification : 4 tests ; scénarios TestCausalPrefixInventoryKeepsCoincidentPathsAndCollectionsSeparate, TestCausalPrefixInventoryFiltersBeforeDecodingRecords.
│   │   ├── revision.go — 457 o · 12 l. — Numéro de révision de la base durable.
│   │   ├── routing.go — 4.7 Kio · 142 l. — Snapshot de routage détaché, placements et projections de supervision.
│   │   ├── routing_test.go — 4.8 Kio · 166 l. — Vérification : 3 tests ; scénarios TestRoutingQueriesCannotMutateDurableKnowledge, TestConcurrentRoutingReadsBuildOneSnapshot.
│   │   ├── seal_bench_test.go — 1.1 Kio · 42 l. — Vérification : 2 benchmarks ; scénarios BenchmarkSnapshotSeal, BenchmarkStoredZoneKeyDecode.
│   │   ├── seal_test.go — 2.6 Kio · 79 l. — Vérification : 2 tests ; scénarios TestSnapshotSealPreservesCanonicalBytesAndInput, TestDecodeZoneKeyPreservesPhysicalKeyContract.
│   │   ├── sealed_stage_replay_test.go — 5.4 Kio · 161 l. — Vérification : 5 tests ; scénarios TestSealedStageRejectsNonEquivalentReplaysBeforeInstall, TestConflictingSealedReplayRollsBackNewSiblingInSameBatch.
│   │   ├── summary_epoch.go — 1.1 Kio · 47 l. — Époque durable des résumés, monotone au redémarrage.
│   │   ├── summary_epoch_test.go — 3.6 Kio · 143 l. — Vérification : 3 tests ; scénarios TestSummaryEpochConcurrentAttachmentsAndReopen, TestSummaryEpochRollbackDoesNotPublishOrConsumeIncarnation.
│   │   ├── write_admission_store_test.go — 5.6 Kio · 169 l. — Vérification : 2 tests ; scénarios TestApplyRecordAdmissionCancellationAndReplay, TestWriteAdmissionCapacityFailureReleasesBudgetAndReopensReplay.
│   │   ├── write_admission_test.go — 3.4 Kio · 112 l. — Vérification : 2 tests ; scénarios TestWriteAdmissionBoundsQueuedAndInFlight, TestWriteAdmissionOversizedAndCanceledNeverRuns.
│   │   ├── write_batch.go — 4.7 Kio · 182 l. — Admission bornée et groupement d’écritures dans une transaction/fsync.
│   │   ├── write_batch_test.go — 3.9 Kio · 163 l. — Vérification : 2 tests ; scénarios TestDiskBatchCoalescesBehindBusyCommitAndDrainsOnClose, TestDiskBatchCallbackFailureKeepsSiblingCommits.
│   │   ├── zone_emit.go — 378 o · 20 l. — Émission des faits de transfert des zones.
│   │   ├── zone_table.go — 3.1 Kio · 116 l. — Format plat courant : préfixes records/reçus, entrées, curseurs et clés de zones.
│   │   ├── zone_tables_test.go — 3.5 Kio · 132 l. — Vérification : 3 tests ; scénarios TestFlatZonesPreserveRecordsReceiptsCountersAndRestart, TestFlatZoneTablesClearOnlyRecordsAndPreserveCursorOrder.
│   │   └── zone_transaction_test.go — 5.2 Kio · 170 l. — Vérification : 3 tests ; scénarios TestZoneTransactionsEnforceOneAdmissionContract, TestEmptyZoneBatchesDoNotCreateControlState.
│   ├── testkit/ — 2.2 Kio · 4 fichiers — Utilitaires de vérification
│   │   ├── doc.go — 470 o · 23 l. — Documentation du paquet internal/testkit, responsabilités et frontières de dépendances.
│   │   ├── eventually.go — 378 o · 21 l. — Assertion de convergence avec attente bornée pour les tests.
│   │   ├── mode.go — 643 o · 33 l. — Modes de tests longs et soak, activés explicitement.
│   │   └── seed.go — 795 o · 40 l. — Seeds reproductibles et signalement de la seed lors d’un échec.
│   └── testoracle/ — 4.5 Kio · 3 fichiers — Oracles indépendants
│       ├── doc.go — 632 o · 24 l. — Documentation du paquet internal/testoracle, responsabilités et frontières de dépendances.
│       ├── oracle.go — 3.1 Kio · 159 l. — Oracle indépendant et lent de géométrie/propriété, utilisé pour vérifier le kernel.
│       └── oracle_test.go — 803 o · 33 l. — Vérification : 2 tests ; scénarios TestOwnerSlow_LinearArgmin, TestOwnershipDiff_OnlyRealChanges.
├── ops/ — 122.8 Kio · 27 fichiers — Outillage d’exploitation
│   ├── audit/ — 50.7 Kio · 2 fichiers — Audit statique du code
│   │   ├── scan.go — 23.9 Kio · 1076 l. — Analyse AST du dépôt : symboles, appels, imports, états, erreurs et tests.
│   │   └── scan.py — 26.8 Kio · 770 l. — Exploite l’inventaire AST pour produire une analyse d’architecture.
│   ├── deploy/ — 42.1 Kio · 12 fichiers — Infrastructure et déploiement AWS
│   │   ├── scripts/ — 19.9 Kio · 5 fichiers
│   │   │   ├── bake-ami.sh — 6.3 Kio · 148 l. — Construit une AMI contenant les binaires et services Indexus.
│   │   │   ├── bake-load-ami.sh — 5.6 Kio · 137 l. — Prépare une AMI de génération de charge.
│   │   │   ├── deploy.sh — 3.0 Kio · 90 l. — Build et déploiement AWS par Terraform, S3 et vérifications.
│   │   │   ├── measure-spawn-boot.sh — 3.0 Kio · 81 l. — Mesure le délai entre création AWS et disponibilité d’un nœud.
│   │   │   └── pack_load_bundle.sh — 2.1 Kio · 61 l. — Assemble et téléverse le bundle de charge/benchmark.
│   │   └── terraform/ — 22.2 Kio · 7 fichiers
│   │       ├── main.tf — 8.3 Kio · 317 l. — Ressources Terraform AWS : instances, réseau, IAM et bucket d’artefacts.
│   │       ├── outputs.tf — 556 o · 27 l. — Valeurs de sortie Terraform : endpoints, instances et bucket.
│   │       ├── terraform.tfvars.example — 223 o · 6 l. — Exemple de paramètres Terraform, sans valeurs privées de déploiement.
│   │       ├── userdata_bootstrap.sh.tftpl — 4.4 Kio · 112 l. — Template Terraform d’initialisation du bootstrap AWS.
│   │       ├── userdata_spawned.sh.tftpl — 4.2 Kio · 107 l. — Template Terraform d’initialisation du nœud créé dynamiquement AWS.
│   │       ├── userdata_worker.sh.tftpl — 1.7 Kio · 56 l. — Template Terraform d’initialisation du worker AWS.
│   │       └── variables.tf — 2.7 Kio · 121 l. — Paramètres d’entrée de l’infrastructure Terraform.
│   └── local/ — 30.0 Kio · 13 fichiers — Lancement et diagnostic de meshes locaux
│       ├── README.md — 2.4 Kio · 54 l. — Documentation : Local mesh (no AWS).
│       ├── count.sh — 483 o · 19 l. — Interroge les compteurs du mesh local.
│       ├── detach.sh — 370 o · 14 l. — Détache une instance du mesh local.
│       ├── ensure_tls.sh — 779 o · 34 l. — Prépare les certificats TLS du mesh de développement.
│       ├── env.sh — 2.7 Kio · 74 l. — Variables et configuration communes des outils de mesh local.
│       ├── list_ids.sh — 264 o · 9 l. — Liste les identités des nœuds locaux.
│       ├── list_spawned.sh — 576 o · 24 l. — Liste les nœuds locaux créés dynamiquement.
│       ├── mesh_down.sh — 2.1 Kio · 61 l. — Arrête le mesh local géré par ces scripts.
│       ├── mesh_up.sh — 5.1 Kio · 137 l. — Lance un mesh local et ses paramètres de fonctionnement.
│       ├── probe_ingest.py — 3.8 Kio · 129 l. — Sonde et mesure l’ingestion dans un mesh.
│       ├── scan_consistency.py — 7.3 Kio · 196 l. — Compare les contenus et agrégats pour détecter des incohérences.
│       ├── spawn.sh — 3.3 Kio · 110 l. — Crée un nœud local additionnel.
│       └── terminate.sh — 825 o · 34 l. — Termine les processus du mesh local.
├── scripts/ — 9.6 Kio · 3 fichiers — Automatisation locale des expériences
│   └── local/ — 9.6 Kio · 3 fichiers — Lancement, restauration et mesures locales
│       ├── measure_restart.py — 1.2 Kio · 20 l. — Mesure le redémarrage et la mémoire du nœud local.
│       ├── restore_local_drawing.py — 2.1 Kio · 30 l. — Restaure une fois le dessin sauvegardé et vérifie les records relus.
│       └── start_experiences.py — 6.2 Kio · 76 l. — Lance météo, immobilier, dessin et 3D sur le nœud local persistant.
├── .gitignore — 485 o · 25 l. — Exclusions Git : données, builds, clés et états Terraform locaux.
├── LICENSE — 1.0 Kio · 21 l. — Licence de distribution du projet.
├── README.md — 14.0 Kio · 402 l. — Documentation : Indexus Core.
├── go.mod — 369 o · 17 l. — Nom du module, version Go requise et dépendances directes/indirectes.
└── go.sum — 2.0 Kio · 26 l. — Empreintes des modules Go et de leurs manifests.
```

## Plus gros fichiers

| Fichier | Taille | Lignes | Catégorie |
| --- | ---: | ---: | --- |
| [docs/refactor-measurements.md](/Users/remihenriot/Development/github.com/indexus/core/docs/refactor-measurements.md) | 38.5 Kio | 625 | Documentation |
| [internal/storage/data.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/data.go) | 34.4 Kio | 1133 | Go hors tests |
| [internal/mesh/service.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/service.go) | 33.2 Kio | 1048 | Go hors tests |
| [docs/benchmarks/README.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/README.md) | 29.4 Kio | 502 | Documentation |
| [internal/storage/causal_data.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_data.go) | 29.2 Kio | 984 | Go hors tests |
| [internal/benchmark/run.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/run.go) | 28.7 Kio | 820 | Go hors tests |
| [ops/audit/scan.py](/Users/remihenriot/Development/github.com/indexus/core/ops/audit/scan.py) | 26.8 Kio | 770 | Outils et configuration |
| [internal/mesh/service_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/service_test.go) | 26.3 Kio | 870 | Tests Go |
| [indexus/autoscale.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/autoscale.go) | 26.0 Kio | 1087 | Go hors tests |
| [ops/audit/scan.go](/Users/remihenriot/Development/github.com/indexus/core/ops/audit/scan.go) | 23.9 Kio | 1076 | Go hors tests |
| [indexus/phase_reads_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/phase_reads_test.go) | 23.5 Kio | 725 | Tests Go |
| [internal/causal/causal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/causal_test.go) | 22.0 Kio | 586 | Tests Go |
| [internal/protocol/codec.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/codec.go) | 21.9 Kio | 879 | Go hors tests |
| [internal/adapter/issuer/server.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/issuer/server.go) | 21.6 Kio | 763 | Go hors tests |
| [indexus/autoscale_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/autoscale_test.go) | 21.2 Kio | 777 | Tests Go |
| [internal/adapter/http/p2p/p2p.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/p2p.go) | 20.2 Kio | 736 | Go hors tests |
| [internal/benchmark/scale.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/scale.go) | 19.8 Kio | 653 | Go hors tests |
| [indexus/compaction_volume_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/compaction_volume_test.go) | 17.8 Kio | 605 | Tests Go |
| [docs/benchmarks/scaling-vnodes-results.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/scaling-vnodes-results.md) | 17.8 Kio | 277 | Documentation |
| [internal/mesh/cold_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/cold_test.go) | 17.7 Kio | 552 | Tests Go |

## Index cliquable par dossier

### Racine

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [.gitignore](/Users/remihenriot/Development/github.com/indexus/core/.gitignore) | 485 | 25 | Exclusions Git : données, builds, clés et états Terraform locaux. |
| [LICENSE](/Users/remihenriot/Development/github.com/indexus/core/LICENSE) | 1,064 | 21 | Licence de distribution du projet. |
| [README.md](/Users/remihenriot/Development/github.com/indexus/core/README.md) | 14,305 | 402 | Documentation : Indexus Core. |
| [go.mod](/Users/remihenriot/Development/github.com/indexus/core/go.mod) | 369 | 17 | Nom du module, version Go requise et dépendances directes/indirectes. |
| [go.sum](/Users/remihenriot/Development/github.com/indexus/core/go.sum) | 2,093 | 26 | Empreintes des modules Go et de leurs manifests. |

### cmd/benchmark/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [main.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/benchmark/main.go) | 13,867 | 267 | CLI de génération de charge, exécution des campagnes et rapports de benchmark. |

### cmd/gateway/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [main.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/gateway/main.go) | 2,141 | 64 | Passerelle TLS HTTP/2–HTTP/3 devant un serveur existant, avec arrêt propre. |

### cmd/issuer/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/issuer/doc.go) | 258 | 10 | Documentation du paquet cmd/issuer, responsabilités et frontières de dépendances. |
| [main.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/issuer/main.go) | 3,129 | 102 | Démarre le serveur de certificats, tokens clients et orchestration des instances. |

### cmd/localaudit/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [main.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/localaudit/main.go) | 478 | 22 | CLI d’audit en lecture seule d’une base Bolt arrêtée. |

### cmd/localdata/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [main.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/localdata/main.go) | 4,976 | 192 | CLI d’export de records et d’import initial hors ligne, identité de destination paramétrable. |

### cmd/node/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [aggregate_identity_test.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/aggregate_identity_test.go) | 1,530 | 53 | Vérification : 1 tests ; scénarios TestCausalAggregatesKeepCoincidentAncestorsDistinctAfterJoin. |
| [cluster.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/cluster.go) | 950 | 44 | Cycle de vie du runtime durable : démarrage des échanges et fermeture. |
| [cluster_test.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/cluster_test.go) | 8,509 | 263 | Vérification : 6 tests ; scénarios TestDurableRuntimeHTTPJoinPreservesWritesAndDelete, TestDurableRuntimeSimultaneousJoins. |
| [cold_test.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/cold_test.go) | 2,113 | 57 | Vérification : 1 tests ; scénarios TestCausalHTTPCompactionAndRetiredRestart. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/doc.go) | 300 | 11 | Documentation du paquet cmd/node, responsabilités et frontières de dépendances. |
| [local_debug.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/local_debug.go) | 1,624 | 58 | Diagnostics mémoire et pprof optionnels, exposés uniquement sur loopback. |
| [main.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/main.go) | 17,915 | 573 | Entrée du nœud : flags, configuration, authentification, serveurs et démarrage. |
| [mesh.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/mesh.go) | 7,960 | 263 | Branche le stockage causal, l’identité disque, les pairs et les autorisations HTTP. |
| [mesh_test.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/mesh_test.go) | 6,173 | 184 | Vérification : 4 tests ; scénarios TestCausalRuntimeHTTPJoinStaleRouteAndRestart, TestCausalStartupRefusesReplacementDatabase. |
| [summary_push_test.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/summary_push_test.go) | 9,880 | 293 | Vérification : 7 tests ; scénarios TestCausalSummarySameVNodeFoldsOnUpdate, TestCausalSummaryPushCoalescesRemoteParent. |
| [summary_traffic_test.go](/Users/remihenriot/Development/github.com/indexus/core/cmd/node/summary_traffic_test.go) | 4,560 | 153 | Vérification : 1 tests ; scénarios TestPeriodicSummaryTraffic. |

### docs/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [README.md](/Users/remihenriot/Development/github.com/indexus/core/docs/README.md) | 4,040 | 77 | Documentation : Indexus Core. |
| [cleanup-before-after-2026-11-06.md](/Users/remihenriot/Development/github.com/indexus/core/docs/cleanup-before-after-2026-11-06.md) | 6,235 | 107 | Documentation : Nettoyage Go : rapport avant / après. |
| [cleanup-review.md](/Users/remihenriot/Development/github.com/indexus/core/docs/cleanup-review.md) | 5,492 | 86 | Documentation : Runtime audit and cleanup review. |
| [cleanup.md](/Users/remihenriot/Development/github.com/indexus/core/docs/cleanup.md) | 15,876 | 355 | Documentation : Cleanup. |
| [crdt-transition-measurements.md](/Users/remihenriot/Development/github.com/indexus/core/docs/crdt-transition-measurements.md) | 3,579 | 65 | Documentation : Mesures de la transition CRDT — 22 septembre 2026. |
| [experience-organization.md](/Users/remihenriot/Development/github.com/indexus/core/docs/experience-organization.md) | 3,552 | 75 | Documentation : Organisation commune des expériences. |
| [go-core-cleanup.md](/Users/remihenriot/Development/github.com/indexus/core/docs/go-core-cleanup.md) | 4,339 | 74 | Documentation : Nettoyage du cœur Go — 6 novembre 2026. |
| [http3.md](/Users/remihenriot/Development/github.com/indexus/core/docs/http3.md) | 2,403 | 50 | Documentation : HTTP/3. |
| [local-experiences.md](/Users/remihenriot/Development/github.com/indexus/core/docs/local-experiences.md) | 6,251 | 122 | Documentation : Four apps on one local Indexus node. |
| [production-2026-11-07.md](/Users/remihenriot/Development/github.com/indexus/core/docs/production-2026-11-07.md) | 4,431 | 96 | Documentation : Production AWS — 7 novembre 2026. |
| [protocol-performance-audit.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol-performance-audit.md) | 8,522 | 145 | Documentation : Audit du protocole et des performances — 6 novembre 2026. |
| [refactor-measurements.md](/Users/remihenriot/Development/github.com/indexus/core/docs/refactor-measurements.md) | 39,407 | 625 | Documentation : Mesures du refactor avant la transition CRDT — 22 septembre 2026. |
| [sdk-alignment.md](/Users/remihenriot/Development/github.com/indexus/core/docs/sdk-alignment.md) | 3,828 | 68 | Documentation : Toutes les expériences sur le SDK Indexus. |

### docs/benchmarks/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [README.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/README.md) | 30,112 | 502 | Documentation : Benchmarks incrémentaux du cœur durable. |
| [counters-results.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/counters-results.md) | 7,795 | 116 | Documentation : Compteurs dérivés sous charge — machines simulées, 22 septembre 2026. |
| [dvf-2020-local.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/dvf-2020-local.md) | 5,059 | 87 | Documentation : DVF maisons 2020 sur trois nœuds HTTP locaux. |
| [handoff-logical-deadlock-250k.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/handoff-logical-deadlock-250k.md) | 6,738 | 140 | Documentation : Deadlock logique du moving — autopsie 250k pessimistic 96-bit. |
| [initial-results.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/initial-results.md) | 3,960 | 46 | Documentation : Première campagne — 22 septembre 2026. |
| [scaling-results.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/scaling-results.md) | 11,989 | 208 | Documentation : Débit d’écriture et scaling local — 22 septembre 2026. |
| [scaling-vnodes-results.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/scaling-vnodes-results.md) | 18,235 | 277 | Documentation : Scaling sous charge : création de vnodes, machines simulées — 22 septembre 2026. |
| [summary-refresh-traffic.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/summary-refresh-traffic.md) | 6,623 | 117 | Documentation : Summary refresh traffic and child push. |
| [zone-handoff-250k.md](/Users/remihenriot/Development/github.com/indexus/core/docs/benchmarks/zone-handoff-250k.md) | 1,337 | 28 | Documentation : Handoff par zone vs nosync — pessimistic 250k. |

### docs/plans/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [README.md](/Users/remihenriot/Development/github.com/indexus/core/docs/plans/README.md) | 404 | 5 | Documentation : Plans. |

### docs/protocol/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [README.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/README.md) | 1,779 | 26 | Documentation : Protocol. |
| [aggregation-verification.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/aggregation-verification.md) | 12,490 | 208 | Documentation : Agrégations et croissance locale — 2 novembre 2026. |
| [causal-topology.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/causal-topology.md) | 8,466 | 144 | Documentation : Causal topology and exclusive authority. |
| [cold-reconfiguration.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/cold-reconfiguration.md) | 17,392 | 436 | Documentation : Cold reconfiguration: balloons, transition planning, preemption. |
| [compact-receipts.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/compact-receipts.md) | 4,417 | 74 | Documentation : Reçus compacts et rejeu exact. |
| [component-boundaries.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/component-boundaries.md) | 15,026 | 223 | Documentation : Frontières du runtime causal — revue du 2 novembre 2026. |
| [consistency.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/consistency.md) | 3,569 | 59 | Documentation : Consistency. |
| [distributed-runtime.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/distributed-runtime.md) | 3,988 | 76 | Documentation : Distributed runtime. |
| [failure-model.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/failure-model.md) | 2,344 | 36 | Documentation : Failure model. |
| [handoff.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/handoff.md) | 7,088 | 113 | Documentation : Durable local handoff. |
| [invariants.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/invariants.md) | 17,908 | 318 | Documentation : Invariants. |
| [minimal-kernel.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/minimal-kernel.md) | 10,014 | 163 | Documentation : Noyau actif : responsabilités et contrats minimaux. |
| [ownership.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/ownership.md) | 2,136 | 36 | Documentation : Geometry, routing and write authority. |
| [priorities.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/priorities.md) | 1,824 | 38 | Documentation : Scheduler priorities and preemption. |
| [query.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/query.md) | 5,397 | 108 | Documentation : Query index. |
| [read-modes.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/read-modes.md) | 4,124 | 68 | Documentation : Read policies and availability during handoff. |
| [read-write-phase-verification.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/read-write-phase-verification.md) | 10,061 | 172 | Documentation : Lectures, transitions et point d'écriture — 2 novembre 2026. |
| [review-2026-11-02.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/review-2026-11-02.md) | 2,819 | 54 | Documentation : Reprise de l'audit — 2 novembre 2026. |
| [runtime-audit.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/runtime-audit.md) | 5,642 | 96 | Documentation : Causal runtime transition audit — 22 September 2026. |
| [scaling.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/scaling.md) | 5,496 | 98 | Documentation : Scaling. |
| [spec-review-2026-09-22.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/spec-review-2026-09-22.md) | 9,414 | 120 | Documentation : Revue du ZIP CRDT — 22 septembre 2026. |
| [testing.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/testing.md) | 2,920 | 57 | Documentation : Testing. |
| [verification.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/verification.md) | 14,274 | 120 | Documentation : Verification. |
| [write-authority.md](/Users/remihenriot/Development/github.com/indexus/core/docs/protocol/write-authority.md) | 6,412 | 122 | Documentation : Adresse et droit d'écriture. |

### indexus/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [aggregate.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/aggregate.go) | 4,716 | 179 | Agrégat Abelian : comptes, sommes compensées, métriques et sérialisation. |
| [aggregate_precision_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/aggregate_precision_test.go) | 1,959 | 66 | Vérification : 2 tests ; scénarios TestAggregateConcentratedFloatsMatchHighPrecision, TestAggregateCompensationSurvivesCloneMergeAndCancellation. |
| [aggregate_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/aggregate_test.go) | 2,970 | 103 | Vérification : 6 tests ; scénarios TestAbelianCloneIsDeepCopy, TestAbelianIsEqualHandlesNilAndShape. |
| [architecture_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/architecture_test.go) | 1,867 | 82 | Vérification : 3 tests ; scénarios TestArchitectureTreeIsNotOwner, TestArchitectureNoSecondOwnerLaw. |
| [autoscale.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/autoscale.go) | 26,660 | 1087 | Contrôleur de charge : fenêtres d’insertion, pression et demandes de changement de capacité. |
| [autoscale_spawn_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/autoscale_spawn_test.go) | 4,722 | 179 | Vérification : 4 tests, 1 cibles de fuzzing ; scénarios TestSpawnTags_PreserveValidatedDelta, TestSpawnTags_PreserveForkCertificate. |
| [autoscale_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/autoscale_test.go) | 21,721 | 777 | Vérification : 29 tests ; scénarios TestInsertWindowSum, TestDiskMinFreeZeroFromEnvDisablesSignal. |
| [autoscale_wiring_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/autoscale_wiring_test.go) | 1,185 | 48 | Vérification : 2 tests ; scénarios TestScalePlanValidatesThenBuildsComponents, TestPreferNearUsesValidatedForkNotHeatPrefix. |
| [causal_only_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/causal_only_test.go) | 2,268 | 69 | Vérification : 2 tests ; scénarios TestNodeRequiresDurableRuntime, TestNodeRejectsInvalidConfiguration. |
| [compaction.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/compaction.go) | 3,108 | 106 | Compaction causale : configuration, déclenchement et suivi des regroupements de nœuds. |
| [compaction_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/compaction_test.go) | 3,705 | 119 | Vérification : 1 tests ; scénarios TestAutomaticDurableCompactionAfterInsertions. |
| [compaction_volume_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/compaction_volume_test.go) | 18,262 | 605 | Vérification : 1 tests ; scénarios TestLargeDurableColdCampaign. |
| [content_payload_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/content_payload_test.go) | 1,451 | 41 | Vérification : 2 tests ; scénarios TestContentPayloadRoundTrip, TestCanonicalContentReadFiltersDeletesAndChecksBudget. |
| [content_records.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/content_records.go) | 1,737 | 61 | Lecture des records avec payload via le runtime, contexte et limites de requête. |
| [crdt_envelope_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/crdt_envelope_test.go) | 1,044 | 36 | Vérification : 2 tests ; scénarios TestSetsEnvelopeRoundTrip, TestSetsEnvelopeRawBody. |
| [crdt_set_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/crdt_set_test.go) | 8,505 | 318 | Vérification : 11 tests ; scénarios TestSetShrinkCreatesChild, TestSetShrinkReusesChild. |
| [data.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/data.go) | 3,685 | 147 | Structures des items et opérations d’insertion, transfert et suppression. |
| [data_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/data_test.go) | 1,093 | 33 | Vérification : 3 tests ; scénarios TestParseContentRoundTrip, TestParseContentItemPrefix. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/doc.go) | 1,079 | 31 | Documentation du paquet indexus, responsabilités et frontières de dépendances. |
| [encoder_fixture_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/encoder_fixture_test.go) | 1,013 | 31 | Fixtures et helpers de test : fakeBase. |
| [encoder_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/encoder_test.go) | 3,038 | 93 | Vérification : 3 tests ; scénarios TestChildCandidatesRootAndNested, TestIsDirectChild. |
| [errors.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/errors.go) | 818 | 22 | Erreurs publiques actives et en-tête de forwarding inter-nœuds. |
| [helpers_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/helpers_test.go) | 3,521 | 115 | Fixtures et helpers de test : dialPeer. |
| [lifecycle.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/lifecycle.go) | 127 | 5 | État de disponibilité du nœud pour les clients. |
| [long_skip_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/long_skip_test.go) | 169 | 12 | Fixtures et helpers de test. |
| [maintenance.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/maintenance.go) | 1,284 | 57 | Rafraîchissement, mise à jour des agrégats et lecture des enfants. |
| [membership.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/membership.go) | 14,302 | 534 | Pairs connus, découverte, ping, voisins, échantillonnage et enregistrement. |
| [membership_discovery_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/membership_discovery_test.go) | 3,932 | 133 | Vérification : 4 tests ; scénarios TestSampleFanoutTracksTheLogOfTheMesh, TestObserveAsksKnownPeersToNameAStranger. |
| [membership_model_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/membership_model_test.go) | 9,252 | 324 | Vérification : 2 tests ; scénarios TestGossipChannelCeiling, TestMembershipConvergenceProbabilities. |
| [membership_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/membership_test.go) | 7,087 | 299 | Vérification : 10 tests ; scénarios TestObserveReprobesAndRestoresQuarantinedPeer, TestContactDialable. |
| [memory_audit_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/memory_audit_test.go) | 5,754 | 165 | Vérification : 2 tests, 2 benchmarks ; scénarios TestSummaryMetricsFoldPreservesCompensationAndIgnoresPayload, TestInventoryBatchFoldRetainsDirectRowsAndSharedAncestors. |
| [memory_diagnostics.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/memory_diagnostics.go) | 855 | 23 | Compteurs de taille du cache d’agrégats compact, sans reconstruire son contenu. |
| [mesh_runtime.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/mesh_runtime.go) | 16,662 | 475 | Relie le Node au service distribué et synchronise vues, écritures et résumés. |
| [monitoring.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/monitoring.go) | 2,020 | 82 | Projections de supervision : propriété, volumes, charge et état du nœud. |
| [monitoring_planning_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/monitoring_planning_test.go) | 3,281 | 104 | Vérification : 2 tests ; scénarios TestMonitoringPlanningParityIncludingFrozenSource, TestMeasuredOwnershipStatsDoNotScanOrRefreshOnRead. |
| [node.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/node.go) | 2,513 | 90 | Structure centrale Node, constructeur, identité et accès à ses composants. |
| [node_topo_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/node_topo_test.go) | 1,735 | 69 | Vérification : 1 tests ; scénarios TestNODETOPO1_RegistryDoesNotChangeOwner. |
| [phase_reads_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/phase_reads_test.go) | 24,033 | 725 | Vérification : 3 tests ; scénarios TestReadsAndSingleWriterThroughHandoffAndLostMessages, TestContinuousReadsKeepEarlierACKsDuringJoinsAndPartition. |
| [prefix_reads_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/prefix_reads_test.go) | 3,545 | 105 | Vérification : 1 tests ; scénarios TestNodePrefixRefreshAndRemoteDeepReadUseFilteredInventory. |
| [protocol.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/protocol.go) | 10,609 | 238 | Façade d’alias vers le kernel interne : types et fonctions exposés par indexus. |
| [read.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read.go) | 6,221 | 215 | Lectures locales/distantes, agrégats et réponses multiples avec contexte. |
| [read_context_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read_context_test.go) | 5,344 | 178 | Vérification : 5 tests ; scénarios TestReadContextsShareNodeBudgetAndCancelQueuedWork, TestGetMultipleReturnsNoBodyWhenAnyReadFails. |
| [read_policy.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read_policy.go) | 5,768 | 209 | Modes de fraîcheur/disponibilité et cache de lecture borné, copies isolées. |
| [read_policy_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read_policy_test.go) | 8,173 | 228 | Vérification : 4 tests ; scénarios TestReadModesKeepKnownResultsAvailableWithoutReopeningWrites, TestFreshReadWaitsForFrozenTransferAndHonorsCancellation. |
| [read_projection.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read_projection.go) | 3,106 | 121 | Construction à la volée d’une hiérarchie d’agrégats à partir des records. |
| [read_projection_alphabet_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read_projection_alphabet_test.go) | 540 | 19 | Vérification : 1 tests ; scénarios TestItemsUnderEveryLetterAreCounted. |
| [read_projection_scale_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read_projection_scale_test.go) | 2,234 | 76 | Vérification : 2 tests, 1 benchmarks ; scénarios TestReadProjectionDenseLeafCanLaterSplitDeeper, TestReadProjectionFallbackUsesCanonicalRecordOrder. |
| [read_projection_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/read_projection_test.go) | 4,023 | 119 | Vérification : 2 tests ; scénarios TestReadProjectionRecordsThroughShrinkAndReplacement, TestReadProjectionPreservesAdversarialFloatArithmetic. |
| [routing.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/routing.go) | 317 | 15 | Accès à la topologie de routage et comparaison de distances XOR. |
| [runtime_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/runtime_test.go) | 4,934 | 202 | Vérification : 3 tests ; scénarios TestStartSurvivesFailingJobs, TestAutoscaleTicksDuringASlowRebalance. |
| [scale_policy.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/scale_policy.go) | 4,139 | 141 | Relie statistiques locales, plans validés et choix des identités de nouveaux nœuds. |
| [scale_policy_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/scale_policy_test.go) | 8,481 | 256 | Vérification : 7 tests ; scénarios TestScalePolicyItemsProduceValidatedPlanWithoutDiskPressure, TestScalePolicyProcessPressureDoesNotInventByteLoad. |
| [scale_wire_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/scale_wire_test.go) | 2,019 | 70 | Vérification : 2 tests ; scénarios TestSCALEWIRE1_AutoscaleChangeComesFromValidatedPlan, TestSCALEWIRE1_UnvalidatedPlanDoesNotChangeActiveSet. |
| [set.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/set.go) | 8,665 | 373 | Ensemble concurrent de valeurs Abelian, agrégat maintenu et snapshots isolés. |
| [set_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/set_bench_test.go) | 692 | 36 | Vérification : 2 benchmarks ; scénarios BenchmarkSetConstruction, BenchmarkCloneReadSet. |
| [sets_codec.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/sets_codec.go) | 8,891 | 316 | Encodage/décodage binaire de /sets et enveloppes de redirection, tailles contrôlées. |
| [sets_codec_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/sets_codec_bench_test.go) | 1,019 | 37 | Vérification : 1 benchmarks ; scénarios BenchmarkEncodeSets. |
| [sets_codec_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/sets_codec_test.go) | 3,014 | 87 | Vérification : 3 tests, 1 cibles de fuzzing ; scénarios TestSetsBinaryWireFixture, TestSetsDecodersRejectUnbackedSizes. |
| [settings.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/settings.go) | 1,970 | 111 | Paramètres du Node, adresses annoncées et réglages issus de l’environnement. |
| [summary.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary.go) | 16,370 | 606 | Protocole des résumés dérivés : contributions, versions, deltas et échanges. |
| [summary_cache.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_cache.go) | 12,490 | 427 | Lecture et mise à jour du cache compact, propagation et rafraîchissement des zones. |
| [summary_children_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_children_test.go) | 2,736 | 77 | Vérification : 1 tests ; scénarios TestSummaryChildrenMatchMapOracleThroughReorderedVersions. |
| [summary_maintenance_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_maintenance_test.go) | 2,445 | 82 | Vérification : 1 tests ; scénarios TestBoundaryDiscoveryRepairsUnseenChildWhenPushesAreLost. |
| [summary_radix.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_radix.go) | 6,877 | 281 | Arbre radix compressé des agrégats ; préfixes unaires virtuels et ancêtres. |
| [summary_radix_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_radix_test.go) | 3,072 | 93 | Vérification : 3 tests, 1 benchmarks ; scénarios TestRadixSummariesMatchEveryLogicalPrefix, TestRadixForeignAggregateCutsOffLocalDescendants. |
| [summary_repair_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_repair_test.go) | 3,042 | 81 | Vérification : 3 tests ; scénarios TestSummaryInventoryFoldRetriesWhenANewerDeltaRejectsTheSnapshot, TestOlderInventoryCompletionCannotClearANewerRetry. |
| [summary_restart_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_restart_test.go) | 10,677 | 301 | Vérification : 4 tests ; scénarios TestSummaryChildRuntimeRestartConvergesWithRetainedParent, TestSummaryDelayedOldPhysicalContributionCannotRollbackAfterMove. |
| [summary_sharing_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_sharing_test.go) | 2,047 | 65 | Vérification : 3 tests ; scénarios TestPublishedSummaryValuesRemainImmutableOnDirectDelta, TestSharedUnarySummaryMatchesWireCorrectionAndMetricWidths. |
| [summary_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/summary_test.go) | 12,405 | 331 | Vérification : 9 tests ; scénarios TestAcceptChildIgnoresDuplicateAndOlderRevision, TestAcceptChildNewerRevisionAndGenerationWin. |
| [tree.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/tree.go) | 6,830 | 291 | Trie binaire générique : insertion, recherche, voisins XOR et parcours. |
| [tree_integrity_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/tree_integrity_test.go) | 2,033 | 76 | Vérification : 3 tests ; scénarios TestShrinkRootItemsDoNotSelfAlias, TestShrinkDropsExistingSelfAggregate. |
| [tree_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/tree_test.go) | 11,603 | 414 | Vérification : 9 tests ; scénarios TestNearestIsXorMinimum, TestExtractFillsEachBucketWithItsNearest. |
| [worker.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/worker.go) | 2,655 | 97 | Ordonnance les tâches périodiques et propage leur annulation à l’arrêt. |
| [worker_context_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/worker_context_test.go) | 1,922 | 76 | Vérification : 2 tests ; scénarios TestWorkerCloseCancelsInFlightContextualUpdate, TestWorkerCloseCancelsInFlightContextualRefresh. |
| [write.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/write.go) | 1,636 | 75 | Entrées d’écriture et suppression, validation des clés et garde mémoire. |
| [zone.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/zone.go) | 742 | 30 | Identité géométrique d’une zone et réglages de délégation. |
| [zonekey_test.go](/Users/remihenriot/Development/github.com/indexus/core/indexus/zonekey_test.go) | 2,846 | 86 | Vérification : 1 tests ; scénarios TestZoneKeysKeepTheLocationTreeAdjacent. |

### internal/adapter/http/http3server/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [server.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/http3server/server.go) | 2,489 | 106 | Serveur HTTPS TCP et HTTP/3 UDP partageant le même handler et l’arrêt. |
| [server_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/http3server/server_test.go) | 5,784 | 189 | Vérification : 2 tests ; scénarios TestHTTP3AndHTTP2SameHandlerAndTCPFallback, TestHTTP3CancellationReleasesProxyUpstream. |

### internal/adapter/http/monitoring/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/monitoring/doc.go) | 406 | 23 | Documentation du paquet internal/adapter/http/monitoring, responsabilités et frontières de dépendances. |
| [monitoring.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/monitoring/monitoring.go) | 5,383 | 174 | Routes HTTP de santé, compteurs, propriété et état de l’autoscale. |

### internal/adapter/http/p2p/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [causal_only_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/causal_only_test.go) | 468 | 20 | Vérification : 1 tests ; scénarios TestLegacyTransfersAreNotExposed. |
| [content_records.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/content_records.go) | 1,258 | 43 | Route /records : paramètres, pagination/limites et réponse des contenus. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/doc.go) | 439 | 23 | Documentation du paquet internal/adapter/http/p2p, responsabilités et frontières de dépendances. |
| [p2p.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/p2p.go) | 20,721 | 736 | API HTTP publique du nœud : authentification, lectures, écritures et découverte. |
| [p2p_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/p2p_test.go) | 8,593 | 242 | Vérification : 5 tests ; scénarios TestParseGetFlags, TestDecodeRoutingKeyBase64URL. |
| [read_context_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/read_context_test.go) | 1,431 | 44 | Vérification : 1 tests ; scénarios TestReadHandlersPropagateRequestCancellation. |
| [read_policy_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/read_policy_test.go) | 2,547 | 68 | Vérification : 2 tests ; scénarios TestHTTPReadPoliciesAreExplicitAndPropagateContexts, TestHTTPRejectsInvalidReadPoliciesBeforeDispatch. |
| [write_conflict_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/http/p2p/write_conflict_test.go) | 1,025 | 34 | Vérification : 1 tests ; scénarios TestWriteConflictIsPermanentAndUnavailableRemainsRetryable. |

### internal/adapter/issuer/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/issuer/doc.go) | 452 | 22 | Documentation du paquet internal/adapter/issuer, responsabilités et frontières de dépendances. |
| [server.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/issuer/server.go) | 22,163 | 763 | Émission et vérification des identités ; tokens et commandes de scaling. |
| [server_scale_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/issuer/server_scale_test.go) | 5,581 | 186 | Vérification : 5 tests ; scénarios TestScaleReconcilesGhostScaleCount, TestDrainLockRespectsDownCooldown. |

### internal/adapter/meshhttp/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/meshhttp/doc.go) | 232 | 4 | Documentation du paquet internal/adapter/meshhttp, responsabilités et frontières de dépendances. |
| [http.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/meshhttp/http.go) | 5,804 | 200 | Client/serveur HTTP inter-nœuds, enveloppes du protocole et mapping des erreurs. |
| [http_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/meshhttp/http_test.go) | 2,072 | 48 | Vérification : 2 tests ; scénarios TestRefusalRetainsIdentityAndCausalKnowledge, TestKnowledgeReferenceMissSurvivesRPCRefusal. |
| [inventory_page_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/meshhttp/inventory_page_test.go) | 9,905 | 260 | Vérification : 5 tests ; scénarios TestInventoryQueryTransfersMoreThan32MiBInBoundedHTTPPages, TestInventoryHTTPAllowsOneRowBeyondSoftPageBudget. |
| [transport_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/meshhttp/transport_test.go) | 2,568 | 71 | Vérification : 2 tests ; scénarios TestSharedHTTPPoolPreservesRefusalAndCancellation, TestSharedHTTPPoolKeepsRequestDeadline. |

### internal/adapter/observability/logging/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/observability/logging/doc.go) | 356 | 22 | Documentation du paquet internal/adapter/observability/logging, responsabilités et frontières de dépendances. |
| [logging.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/observability/logging/logging.go) | 1,205 | 38 | Configuration des logs structurés et adaptation des loggers standards. |

### internal/adapter/observability/traffic/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/observability/traffic/doc.go) | 391 | 22 | Documentation du paquet internal/adapter/observability/traffic, responsabilités et frontières de dépendances. |
| [traffic.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/observability/traffic/traffic.go) | 6,996 | 300 | Mesure du trafic entrant/sortant, octets, statuts et préfixes consultés. |
| [traffic_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/observability/traffic/traffic_test.go) | 9,314 | 321 | Vérification : 10 tests ; scénarios TestUnknownPathsCannotGrowTheMapWithoutBound, TestDeclaredRoutesKeepTheirOwnCounterUnderAFlood. |

### internal/adapter/peer/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [contact.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/peer/contact.go) | 11,551 | 470 | Contact réseau distant : RPC P2P, certificat, token et transport HTTP. |
| [contact_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/peer/contact_test.go) | 8,310 | 265 | Vérification : 8 tests ; scénarios TestNewContactSetsPrimaryIP, TestPingPropagatesNon2xxAsError. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/adapter/peer/doc.go) | 402 | 23 | Documentation du paquet internal/adapter/peer, responsabilités et frontières de dépendances. |

### internal/architecture/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [boundaries_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/architecture/boundaries_test.go) | 2,478 | 85 | Vérification : 1 tests ; scénarios TestProductionDependencyBoundaries. |

### internal/auth/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [cert.go](/Users/remihenriot/Development/github.com/indexus/core/internal/auth/cert.go) | 7,137 | 287 | Clés Ed25519, certificats de nœuds, tokens clients, scopes et vérification. |
| [cert_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/auth/cert_test.go) | 2,127 | 84 | Vérification : 3 tests ; scénarios TestNodeCertSignAndVerify, TestClientTokenScopeAndEncode. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/auth/doc.go) | 340 | 22 | Documentation du paquet internal/auth, responsabilités et frontières de dépendances. |

### internal/benchmark/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [benchmark_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/benchmark_test.go) | 10,411 | 323 | Vérification : 10 tests ; scénarios TestDatasetDeterminismAndEmpiricalCSV, TestLocationUsesComplete96BitZoneID. |
| [dataset.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/dataset.go) | 9,436 | 241 | Configuration et génération déterministe des jeux de charge et distributions. |
| [diagnosis.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/diagnosis.go) | 840 | 21 | Diagnostic des résultats : saturation, refus et causes des écarts. |
| [network.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/network.go) | 13,887 | 493 | Réseau contrôlé de benchmark utilisant les services et disques du système. |
| [post_load_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/post_load_test.go) | 1,656 | 57 | Vérification : 2 tests ; scénarios TestPostLoadWindowKeepsPolicyAndObservationsActive, TestPostLoadWindowBounds. |
| [report.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/report.go) | 12,827 | 157 | Production des rapports et graphiques des campagnes. |
| [resource_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/resource_test.go) | 4,572 | 150 | Vérification : 6 tests ; scénarios TestMachineSlotsSerializeServiceDemandWithoutNestedDeadlock, TestFormatProgressIncludesPublicRootPreview. |
| [routing_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/routing_test.go) | 1,858 | 54 | Vérification : 2 tests ; scénarios TestJoinDoesNotBounceWritesBetweenHolders, TestAppliedLocallyDoesNotCrossTheWire. |
| [run.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/run.go) | 29,342 | 820 | Boucle de campagne : charge, échantillons, latences, résultats et persistance JSON. |
| [scale.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/scale.go) | 20,255 | 653 | Pilotage expérimental du scaling et suivi des événements d’activation. |
| [scale_state_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/scale_state_test.go) | 11,690 | 368 | Vérification : 4 tests ; scénarios TestScalerBookkeepingStateGraph, TestSplitIDNeverRepeatsForkOnceJoinerIsInView. |
| [split_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/split_test.go) | 5,059 | 136 | Vérification : 3 tests ; scénarios TestSplitIDRespectsGuardAndValidatesPlan, TestSplitIDPreservesFutureDepthOnEquallyBalancedForks. |
| [summary.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/summary.go) | 11,744 | 408 | Oracle des sommes et comptes, audits de convergence des agrégats. |
| [summary_exact_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/benchmark/summary_exact_test.go) | 4,109 | 109 | Vérification : 4 tests ; scénarios TestSummaryOracleRequiresExactIntegerSumsAndFiniteValues, TestSummaryAuditIncludesDeletedPrefixes. |

### internal/causal/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [authority.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/authority.go) | 9,864 | 337 | Domaines d’autorité, holders, grants, tokens et certificats de transfert. |
| [causal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/causal_test.go) | 22,488 | 586 | Vérification : 21 tests ; scénarios TestCellMatchesIndependentXORDistance, TestRegionSubtractConservesDisjointCoverage. |
| [clone.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/clone.go) | 1,179 | 39 | Copie détachée de la connaissance causale pour éviter les mutations partagées. |
| [delta_order_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/delta_order_test.go) | 981 | 28 | Vérification : 1 tests ; scénarios TestDeltaSinceOrdersAliasedZoneTransfersCanonically. |
| [insert_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/insert_bench_test.go) | 1,885 | 60 | Vérification : 2 benchmarks ; scénarios BenchmarkTopologyDuplicateMerge, BenchmarkTopologyKnowledgeClosure. |
| [intent.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/intent.go) | 729 | 24 | Intentions de jointure : contenu, digest et validation. |
| [placement.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/placement.go) | 2,631 | 110 | Chaînes de placement physique des vnodes et résolution du détenteur. |
| [proof_queries_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/proof_queries_test.go) | 1,964 | 66 | Vérification : 1 tests ; scénarios TestReplicaProofQueriesReturnOnlyDetachedTerminalGrants. |
| [region.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/region.go) | 1,419 | 38 | Adaptation de la géométrie des régions aux preuves causales. |
| [retirement.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/retirement.go) | 2,547 | 103 | Faits de retrait de vnodes et conditions de validité de leur application. |
| [retirement_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/retirement_test.go) | 3,070 | 66 | Vérification : 1 tests ; scénarios TestRetirementUsesCausalClockAndCannotResurrect. |
| [topology.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/topology.go) | 17,024 | 561 | Réplique CRDT : faits, frontier, fusion, dépendances, vues et routage. |
| [topology_cache_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/topology_cache_test.go) | 11,256 | 319 | Vérification : 6 tests, 2 benchmarks ; scénarios TestCachedCurrentPublishesOnlyValidatedReadyMembership, TestCachedCurrentMOVEKeepsMembershipButChangesPhysicalRoute. |
| [zone_transfer_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/causal/zone_transfer_bench_test.go) | 1,010 | 38 | Vérification : 1 benchmarks ; scénarios BenchmarkZoneTransferHistory. |

### internal/mesh/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [cold.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/cold.go) | 6,977 | 229 | Exécute et reprend les regroupements à froid et retraits de vnodes. |
| [cold_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/cold_test.go) | 18,123 | 552 | Vérification : 8 tests ; scénarios TestDurableColdFoldTransfersDataReceiptsAndEmptyKeyspace, TestColdFoldRecoversEveryMessageCut. |
| [handoff_stall_repro_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/handoff_stall_repro_test.go) | 6,672 | 173 | Vérification : 2 tests ; scénarios TestObservedPreFill250kIsInternallyConsistent, TestLogicalDeadlock_FrozenDonateKeepsFenceAcrossFailedInstall. |
| [knowledge_clone_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/knowledge_clone_test.go) | 3,382 | 120 | Vérification : 1 tests, 1 benchmarks ; scénarios TestKnowledgeFrameTypedCopiesMatchWireAndOwnAllFields, BenchmarkKnowledgeFrameCopies. |
| [knowledge_wire.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/knowledge_wire.go) | 7,999 | 273 | Échanges de connaissance par frames/digests, mémorisation de ce que connaît un pair. |
| [knowledge_wire_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/knowledge_wire_test.go) | 12,842 | 380 | Vérification : 9 tests ; scénarios TestKnowledgeWireFullThenReferencesAndReceiverRestart, TestKnowledgeWireLostACKRetriesFullIdempotently. |
| [query.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/query.go) | 7,443 | 252 | Lectures distribuées, couverture des zones, budgets, projection et parallélisme borné. |
| [query_page_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/query_page_test.go) | 5,834 | 147 | Vérification : 7 tests ; scénarios TestPaginatedQueryRetriesWholeReadAfterMutation, TestPaginatedQueryBoundsRetriesAndNeverReturnsPartialResult. |
| [query_parallel_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/query_parallel_test.go) | 2,257 | 85 | Vérification : 1 tests ; scénarios TestQueryHostFanoutIsBoundedAndResultsRetainCoverageOrder. |
| [query_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/query_test.go) | 4,193 | 123 | Vérification : 2 tests ; scénarios TestQueryPrefixDoesNotTransferUnrelatedRecords, TestQueryPrefixKeepsCoverageAfterMoveAndRejectsUnavailableShard. |
| [repeated_handoff_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/repeated_handoff_test.go) | 1,947 | 71 | Vérification : 1 tests ; scénarios TestPreviouslyInstalledZoneCannotBypassNextHandoffFence. |
| [service.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/service.go) | 33,964 | 1048 | Service distribué central : messages, écritures, synchronisation et transferts. |
| [service_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/service_test.go) | 26,982 | 870 | Vérification : 12 tests ; scénarios TestConcurrentActivationPublicationUsesOneRecord, TestWriterLearnsJoinAndRoutesNextWriteDirectly. |
| [writer.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/writer.go) | 5,288 | 186 | Writer client : connaissance de topologie, routage direct et traitement des refus. |
| [writer_bootstrap_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/writer_bootstrap_test.go) | 984 | 36 | Vérification : 2 tests ; scénarios TestWriterRequiresBootstrapKnowledge, TestWriterSkipsEmptyBootstrapForValidSeed. |
| [writer_refusal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/writer_refusal_test.go) | 1,824 | 57 | Vérification : 1 tests ; scénarios TestWriterPreservesVersionOnlyServerRefusal. |
| [zone_identity_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/mesh/zone_identity_test.go) | 3,067 | 96 | Vérification : 1 tests ; scénarios TestCoincidentAncestorZonesTransferBottomUpWithOneWriterEach. |

### internal/modelcheck/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [actions.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/actions.go) | 7,119 | 296 | Actions activables de la machine d’états et simulation de reprise. |
| [causal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/causal_test.go) | 3,960 | 138 | Vérification : 1 tests ; scénarios TestCausalDivergentViewsExplore. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/doc.go) | 731 | 25 | Documentation du paquet internal/modelcheck, responsabilités et frontières de dépendances. |
| [explore.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/explore.go) | 733 | 41 | Exploration des états atteignables et recherche de violations d’invariants. |
| [model_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/model_test.go) | 8,108 | 322 | Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestModel_ExhaustiveHandoffInterleavings, TestModel_AckedWriteSurvivesCrash. |
| [summary_tree_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/summary_tree_test.go) | 5,185 | 179 | Vérification : 3 tests ; scénarios TestSummaryLocalityWindows, TestDirectChildSummaryModel. |
| [world.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/world.go) | 6,330 | 252 | État du modèle, copies, empreintes et invariants vérifiés. |
| [zone_tree_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/modelcheck/zone_tree_test.go) | 2,987 | 132 | Vérification : 1 tests ; scénarios TestModel_ZoneTreeHandoff. |

### internal/protocol/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [architecture_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/architecture_test.go) | 5,612 | 210 | Vérification : 6 tests ; scénarios TestArchitectureImports, TestArchitectureIdentities. |
| [autoscale.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/autoscale.go) | 5,172 | 224 | Décision pure de scaling à partir de pression, ressources et horizon temporel. |
| [balloon.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/balloon.go) | 10,573 | 425 | Recherche de configurations à froid ; plans consultatifs, sans exécution automatique. |
| [balloon_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/balloon_test.go) | 2,943 | 108 | Vérification : 2 tests ; scénarios TestBalloonReducesColdVNodesDeterministically, TestBalloonNoSideEffectsOnView. |
| [capacity.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/capacity.go) | 9,012 | 383 | Comptabilité de ressources, offres et réservations d’espace entrant. |
| [capacity_concurrent_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/capacity_concurrent_test.go) | 1,514 | 85 | Vérification : 2 tests, 1 cibles de fuzzing ; scénarios TestCapacity_TwoGoroutinesOneReservation, TestCapacity_ConcurrentHandoffsNeverExceedC. |
| [capacity_reservation_fuzz_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/capacity_reservation_fuzz_test.go) | 908 | 50 | Vérification : 1 cibles de fuzzing ; scénarios FuzzReservationNeverExceedsC. |
| [capacity_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/capacity_test.go) | 893 | 48 | Vérification : 2 tests ; scénarios TestAccountNeverOvershootsC, TestConcurrentAccountNeverOvershootsC. |
| [chaos_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/chaos_test.go) | 1,565 | 58 | Vérification : 1 tests ; scénarios TestChaos_OwnerCapacityAndNoUnreadiedOwner. |
| [codec.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/codec.go) | 22,436 | 879 | Alphabets d’encodage, identités et placement de cibles de split pondérées. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/doc.go) | 1,127 | 33 | Documentation du paquet internal/protocol, responsabilités et frontières de dépendances. |
| [forwarding.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/forwarding.go) | 3,297 | 138 | Table de forwarding, chaînes de destinations et parcours borné. |
| [forwarding_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/forwarding_test.go) | 4,520 | 155 | Vérification : 9 tests ; scénarios TestForwardOnly_NeverServesResidual, TestStaleRead_ExpiredTraceResolvesFresh. |
| [gaps_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/gaps_test.go) | 4,510 | 173 | Vérification : 5 tests ; scénarios TestHND4_FreezePartitionsMutations, TestHND4_WriteRacingFreezeHasNoThirdCase. |
| [gc_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/gc_test.go) | 858 | 35 | Vérification : 1 tests ; scénarios TestGC1_ResidualDropRequiresDurabilityFence. |
| [halfspace_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/halfspace_test.go) | 1,088 | 39 | Vérification : 1 tests ; scénarios TestRangeHalfSpaceIgnoresThirdPartyNeighbors. |
| [handoff.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff.go) | 11,393 | 510 | Machine d’états des transferts, snapshots, miroir, freeze et activation. |
| [handoff_component_build_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_component_build_test.go) | 7,999 | 312 | Vérification : 6 tests ; scénarios TestACT2_ComponentsCoverValidatedPlan, TestIndependentLeavesAreSeparateComponents. |
| [handoff_component_fuzz_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_component_fuzz_test.go) | 4,397 | 159 | Vérification : 2 cibles de fuzzing ; scénarios FuzzACT2_IndependentComponentActivation, FuzzActivationComponents_NoUnpreparedOwnershipChange. |
| [handoff_dag.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_dag.go) | 10,442 | 426 | Dépendances de transferts et composants d’activation ordonnés. |
| [handoff_dag_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_dag_test.go) | 5,886 | 200 | Vérification : 8 tests ; scénarios TestDAG1_ChangedChildrenBeforeParent, TestDAG1_ParentDoesNotRequireChildrenFrozen. |
| [handoff_freeze_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_freeze_test.go) | 820 | 41 | Vérification : 1 cibles de fuzzing ; scénarios FuzzFreeze_NoGap. |
| [handoff_gates_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_gates_test.go) | 8,832 | 354 | Vérification : 16 tests, 3 cibles de fuzzing ; scénarios TestHandoff_MirrorOpenedBeforeSnapshotBoundary, TestHandoff_DuplicateMirrorIdempotent. |
| [handoff_recovery.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_recovery.go) | 2,555 | 116 | Résolution des intentions et décision de reprise selon le rôle durable. |
| [handoff_recovery_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/handoff_recovery_test.go) | 3,459 | 118 | Vérification : 3 tests ; scénarios TestRoleFromView_IgnoresVolatileDonorMemory, TestResolveIntent_IdempotentAfterCAS. |
| [hottrie.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/hottrie.go) | 6,250 | 234 | Planification des splits chauds avec garanties de propriété et estimation du soulagement. |
| [hottrie_fuzz_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/hottrie_fuzz_test.go) | 1,343 | 54 | Vérification : 1 cibles de fuzzing ; scénarios FuzzHotTrie_NoExternalSteal. |
| [hottrie_gates_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/hottrie_gates_test.go) | 7,612 | 248 | Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestHotTrie_NoExternalStealExhaustive8Bit, TestHotTrie_SafeAtomEscalates. |
| [hottrie_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/hottrie_test.go) | 6,784 | 244 | Vérification : 7 tests ; scénarios TestValidatePlanIgnoresPlannerChanges, TestHotTrieSafeSpawn. |
| [id.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/id.go) | 9,537 | 409 | Identifiants 96 bits, distance XOR, préfixes, clés de zones et interfaces d’encodage. |
| [id_gate1_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/id_gate1_test.go) | 4,640 | 173 | Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestZoneID_WorldEqualsCollection, TestZoneID_LocationPrefixWins. |
| [id_guard_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/id_guard_test.go) | 3,552 | 125 | Vérification : 8 tests, 1 cibles de fuzzing ; scénarios TestGuard_SingleCompetitor, TestGuard_ClosestPrefixCompetitorWins. |
| [invariants_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/invariants_test.go) | 2,122 | 81 | Vérification : 6 tests ; scénarios TestID1_ZoneIDIs96Bits, TestID1_VNodeEncodeDecodeRoundTrip. |
| [load_split_fork_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/load_split_fork_test.go) | 3,656 | 147 | Vérification : 2 tests ; scénarios TestBestLoadSplitForkBalancesItems, TestBestLoadSplitForkHotNameDoesNotEmptyDonor. |
| [long_skip_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/long_skip_test.go) | 312 | 21 | Fixtures et helpers de test. |
| [machine_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/machine_test.go) | 3,906 | 164 | Vérification : 7 tests ; scénarios TestMachineAccountingNeverOvershootsC, TestReservationBecomesStagingWithoutDoubleCount. |
| [mutation.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/mutation.go) | 295 | 19 | Types purs des mutations et numéros de séquence. |
| [mutation_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/mutation_test.go) | 4,039 | 139 | Vérification : 5 tests ; scénarios TestMUT1_SnapshotAndMirrorCoverThroughF, TestMUT1_HoleBeforeFreezeRefused. |
| [near_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/near_test.go) | 2,899 | 133 | Vérification : 4 tests ; scénarios TestRandomNameNearKeepsPrefixBits, TestPreferNearTargetsDistinct. |
| [plan.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/plan.go) | 8,830 | 331 | Plans de topologie, raisons persistées, validation XOR et score des offres. |
| [plan_noglobal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/plan_noglobal_test.go) | 694 | 33 | Vérification : 1 tests ; scénarios TestPlanner_NoGlobalOracleAPI. |
| [plan_relief_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/plan_relief_test.go) | 1,172 | 44 | Vérification : 2 tests ; scénarios TestSelectReliefStopsAtHotLeaves, TestSelectReliefEmptyWhenAlreadyUnderTarget. |
| [plan_score_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/plan_score_test.go) | 1,689 | 63 | Vérification : 2 tests ; scénarios TestAssignHostsSeparatesHotSiblings, TestScoreOfferBeatsNaiveDiskOnRandomOffers. |
| [plan_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/plan_test.go) | 674 | 26 | Vérification : 2 tests ; scénarios TestPlanHasNoStart, TestPlanReasonEncodingRemainsStable. |
| [plan_validate_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/plan_validate_test.go) | 6,249 | 197 | Vérification : 9 tests ; scénarios TestValidatePlan_IgnoresPredictedOwners, TestValidatePlan_ComputesEveryChangedZone. |
| [prefer_near_leaf_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/prefer_near_leaf_test.go) | 7,081 | 237 | Vérification : 3 tests ; scénarios TestBadPreferNearHistoricalFails, TestPreferNearSplit_NoSteal. |
| [prefer_near_multi_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/prefer_near_multi_test.go) | 4,497 | 132 | Vérification : 2 tests ; scénarios TestPreferNearSplitMultiNoSteal, TestPreferNearSplitVsDeepName. |
| [prefix_bounds_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/prefix_bounds_test.go) | 730 | 25 | Vérification : 1 tests ; scénarios TestRandomNameNearPreservesRequestedPrefixAtBounds. |
| [prefix_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/prefix_test.go) | 755 | 35 | Vérification : 2 tests ; scénarios TestGuardBitAndPrefix, TestFirstDiffFrom. |
| [protocol_contract_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/protocol_contract_test.go) | 6,807 | 224 | Vérification : 11 tests ; scénarios TestProtocolContract, TestOWN1_OwnerIsArgminXOR. |
| [protocol_scenarios_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/protocol_scenarios_test.go) | 4,754 | 173 | Vérification : 8 tests ; scénarios TestScenarioPessimisticNearCapNoOvershoot, TestScenarioMirrorRhoLadder. |
| [reconfiguration.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/reconfiguration.go) | 2,992 | 112 | Priorités et préemption des reconfigurations froides par les splits chauds. |
| [reconfiguration_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/reconfiguration_test.go) | 1,928 | 67 | Vérification : 3 tests ; scénarios TestColdReconfigurationHotSplitPreemptsTouchedVNode, TestColdReconfigurationUnrelatedHotSplitDoesNotPreempt. |
| [region.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/region.go) | 2,469 | 105 | Algèbre des régions : intersection, soustraction, couverture et cellule XOR. |
| [regional.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/regional.go) | 2,072 | 67 | Plan d’ajout régional respectant les propriétaires existants. |
| [regional_gates_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/regional_gates_test.go) | 1,598 | 62 | Vérification : 1 tests ; scénarios TestREG1_EveryKeyOutsideRegionUnchanged. |
| [retired_namespace_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/retired_namespace_test.go) | 1,321 | 42 | Vérification : 1 tests ; scénarios TestHotGrowthSkipsRetiredAddresses. |
| [scale_gates_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/scale_gates_test.go) | 8,542 | 319 | Vérification : 16 tests, 1 cibles de fuzzing ; scénarios TestAutoscale_IncrementalPeelUntilPressureRelieved, TestAutoscale_DiskPressureMovesNotHotTrie. |
| [scale_policy_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/scale_policy_test.go) | 2,513 | 64 | Vérification : 3 tests ; scénarios TestScalePolicyItemLoadIsDistinctFromByteCapacity, TestScalePolicyCoincidentZonesCannotManufactureRelief. |
| [scale_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/scale_test.go) | 2,307 | 80 | Vérification : 4 tests ; scénarios TestAUTO1_MoveBeforeHotWhenDiskOnly, TestAUTO1_WritePrefersHotTrieNotMove. |
| [serving_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/serving_test.go) | 5,598 | 210 | Vérification : 11 tests ; scénarios TestHandoffPipelineReadyIsNotOwner, TestActivationRequiresEveryCapturedZoneReady. |
| [spawn_growth_sim_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/spawn_growth_sim_test.go) | 12,243 | 461 | Vérification : 2 tests ; scénarios TestSuccessiveSplitGrowth, TestSuccessiveSplitGrowthCompare. |
| [spawn_placement_sim_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/spawn_placement_sim_test.go) | 18,121 | 633 | Vérification : 1 tests ; scénarios TestSpawnPlacementStrategiesMonteCarlo. |
| [split_load_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/split_load_test.go) | 11,505 | 393 | Vérification : 7 tests ; scénarios TestSplitLoadDichotomyHalvesRelievesOwner, TestSplitLoadDichotomyThirdsBalanced. |
| [topology.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/topology.go) | 9,909 | 427 | Vue de topologie, vnodes actifs, métadonnées et index de propriété. |
| [topology_owner_fuzz_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/topology_owner_fuzz_test.go) | 1,350 | 52 | Vérification : 2 cibles de fuzzing ; scénarios FuzzViewOwner, FuzzDeltaApply. |
| [topology_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/topology_test.go) | 5,783 | 207 | Vérification : 9 tests ; scénarios TestViewOwnerIgnoresCapacity, TestViewRejectsDuplicateID. |
| [transition.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/transition.go) | 4,138 | 144 | Compile les plans validés en transferts, placements, ajouts et retraits. |
| [transition_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/transition_test.go) | 2,056 | 85 | Vérification : 2 tests ; scénarios TestTransitionCompilesAddPairwiseBottomUpAndRetire, TestRetireRequiresEmptyAuthoritySet. |
| [verification_doc_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/verification_doc_test.go) | 3,494 | 139 | Vérification : 1 tests ; scénarios TestVerificationDocMatchesTests. |
| [visibility_bound_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/visibility_bound_test.go) | 2,779 | 76 | Vérification : 2 tests ; scénarios TestHotSplitGuardCannotCertifyAnOmittedCompetitor, TestCompleteViewHotWavesCommuteWithoutExternalCapture. |
| [xor_fuzz_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/xor_fuzz_test.go) | 712 | 24 | Vérification : 1 cibles de fuzzing ; scénarios FuzzXORCompareOwner. |
| [xor_index.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/xor_index.go) | 1,276 | 44 | Index de voisinage XOR utilisé pour trouver le propriétaire efficacement. |
| [xor_index_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/xor_index_test.go) | 5,308 | 198 | Vérification : 3 tests, 1 benchmarks ; scénarios TestXORIndexMatchesLinearAcrossAllBitsAndMutations, TestBulkViewValidationAndDetachedConcurrentClones. |
| [xor_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/xor_test.go) | 1,789 | 88 | Vérification : 4 tests ; scénarios TestXORCompareAgreesWithByteDistances, TestOwnerMatchesStaticOwner. |
| [zone_identity_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/protocol/zone_identity_test.go) | 4,376 | 118 | Vérification : 6 tests ; scénarios TestDAGPreservesCoincidentAncestorZones, TestComponentKeepsCoincidentZoneMovesDistinct. |

### internal/simulation/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [aggregate_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/aggregate_test.go) | 7,949 | 237 | Vérification : 1 tests ; scénarios TestRootAggregateNeverContradictsItsChildrenDuringHandoff. |
| [causal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/causal_test.go) | 3,882 | 117 | Fixtures et helpers de test : causalRPC. |
| [concurrent_join_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/concurrent_join_test.go) | 14,937 | 538 | Vérification : 5 tests ; scénarios TestConvergence_BurstJoin_FromOneBootstrap, TestConvergence_BurstJoin_RandomBootstraps. |
| [convergence_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/convergence_test.go) | 13,275 | 471 | Vérification : 3 tests ; scénarios TestConvergence_TwoNodes_TotalPreserved, TestConvergence_GrowingNetwork_Sequential. |
| [delete_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/delete_test.go) | 2,125 | 86 | Vérification : 2 tests ; scénarios TestDeleteReachesOwnerFromAnyEdge, TestDeleteUnknownIdIsNoOp. |
| [discovery_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/discovery_test.go) | 2,616 | 83 | Vérification : 1 tests ; scénarios TestAChainOfNodesReachesFullKnowledgeOfTheMesh. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/doc.go) | 1,043 | 30 | Documentation du paquet internal/simulation, responsabilités et frontières de dépendances. |
| [durable_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/durable_test.go) | 2,101 | 76 | Fixtures et helpers de test : durableNetwork. |
| [e2e_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/e2e_test.go) | 3,997 | 120 | Vérification : 1 tests ; scénarios TestEdgeAbsorbReadWriteDeleteEndToEnd. |
| [large_scale_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/large_scale_test.go) | 12,177 | 407 | Vérification : 3 tests ; scénarios TestConvergence_LargeScale_Burst, TestConvergence_MixedInsertsAndRebalance. |
| [long_skip_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/long_skip_test.go) | 258 | 20 | Vérification : 1 tests ; scénarios TestMain. |
| [partition_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/partition_test.go) | 6,473 | 193 | Vérification : 2 tests ; scénarios TestConvergence_PartitionRemergeKeepsTheUnion, TestPartitionedReadIsAMissNotAnEmptyZone. |
| [pathfill_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/pathfill_test.go) | 4,361 | 129 | Vérification : 2 tests ; scénarios TestQueueBackpressureOnNode, TestPathFillFromOwnerNeighbor. |
| [peer.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/peer.go) | 7,565 | 323 | Réseau simulé et pairs : transport contrôlé, pertes et accessibilité. |
| [read_policy_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/simulation/read_policy_test.go) | 3,153 | 77 | Vérification : 1 tests ; scénarios TestCausalReadModesSurviveDroppedColdTransfersAndPartition. |

### internal/storage/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [address_authority_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/address_authority_test.go) | 2,505 | 76 | Vérification : 1 tests ; scénarios TestSameXORAddressDoesNotBypassFreezeOrDiskIdentity. |
| [causal_cache.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_cache.go) | 4,104 | 119 | Cache immuable des faits et vues causales, réutilisé entre transactions. |
| [causal_crash_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_crash_test.go) | 3,929 | 124 | Vérification : 1 tests ; scénarios TestCausalCrashCutsPreserveSingleWriterAndAcknowledgedRows. |
| [causal_data.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_data.go) | 29,877 | 984 | Persistance de l’autorité causale, genèse, transferts, installations et placements. |
| [causal_data_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_data_test.go) | 8,724 | 271 | Vérification : 4 tests ; scénarios TestBatchedAppliesKeepReceiptsAndContiguousHistory, TestNewZoneRegistrationKeepsCachedControlImmutable. |
| [causal_merge_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_merge_test.go) | 2,890 | 84 | Vérification : 1 tests ; scénarios TestConcurrentKnowledgeMergeCommitsOnceAndNeverInstallsAuthority. |
| [causal_review_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_review_test.go) | 4,892 | 154 | Vérification : 3 tests ; scénarios TestCausalLateGCDoesNotDeleteReturnedAuthority, TestCausalInventoryRefusesInstalledShadow. |
| [causal_zone.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_zone.go) | 14,885 | 544 | État causal par zone, freeze, staging et journal de découverte des zones transférées. |
| [causal_zone_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/causal_zone_test.go) | 12,334 | 378 | Vérification : 7 tests ; scénarios TestMIG1_EmitCausalRequiresTransferredZones, TestMIG1_CollectTransferredAfterMigrationSet. |
| [cold.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/cold.go) | 13,953 | 497 | Persistance des drains, pins et témoins de compaction/retrait à froid. |
| [compact_receipts_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/compact_receipts_test.go) | 5,380 | 165 | Vérification : 3 tests ; scénarios TestCompactReceiptsPreserveOldResultsAcrossHandoffAndRestart, TestCompactReceiptEncodingDoesNotScaleWithOldValue. |
| [content_payload_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/content_payload_test.go) | 1,430 | 59 | Vérification : 1 tests ; scénarios TestPayloadPersistsAndChangesSnapshotSeal. |
| [data.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/data.go) | 35,225 | 1133 | Store Bolt : records, mutations, reçus, snapshots, staging et capacité atomique. |
| [data_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/data_test.go) | 2,780 | 99 | Vérification : 2 tests ; scénarios TestCapacityIncludesRetryHistoryAndRollsBackRejectedWrite, TestUninitializedStoreCannotWriteFromTopologyAlone. |
| [data_types.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/data_types.go) | 1,602 | 58 | Structures persistées de topologie, seals et reçus de transfert. |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/doc.go) | 195 | 4 | Documentation du paquet internal/storage, responsabilités et frontières de dépendances. |
| [insert_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/insert_bench_test.go) | 2,690 | 83 | Vérification : 1 benchmarks ; scénarios BenchmarkCausalInsert. |
| [inventory_metrics.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/inventory_metrics.go) | 2,405 | 82 | Inventaires projetés sur les métriques, sans charger les payloads. |
| [inventory_metrics_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/inventory_metrics_test.go) | 4,303 | 121 | Vérification : 2 tests ; scénarios TestWalkInventoryMetricsMatchesSnapshotAndStopsOnError, TestPlanningTotalsCacheTracksCommittedVersionAndRejectsMissingIndex. |
| [inventory_page.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/inventory_page.go) | 6,400 | 215 | Pagination des inventaires avec curseurs et budgets de réponse. |
| [inventory_page_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/inventory_page_test.go) | 8,527 | 224 | Vérification : 5 tests ; scénarios TestInventoryPagesPreserveCanonicalPrefixAndRejectChangedOrUnknownCursor, TestInventoryPagesResumeAfterEmptyZone. |
| [inventory_projection_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/inventory_projection_bench_test.go) | 1,490 | 46 | Vérification : 1 benchmarks ; scénarios BenchmarkInventoryPayloadProjection. |
| [inventory_revision.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/inventory_revision.go) | 708 | 27 | Watermark de pagination invalidant les curseurs devenus obsolètes. |
| [knowledge_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/knowledge_bench_test.go) | 1,426 | 39 | Vérification : 1 benchmarks ; scénarios BenchmarkCausalKnowledgeRebuild. |
| [local_seed.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/local_seed.go) | 2,606 | 98 | Import initial hors ligne en lots atomiques puis scellement du seed. |
| [local_seed_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/local_seed_test.go) | 1,259 | 40 | Vérification : 1 tests ; scénarios TestLocalSeedIsAtomicIdempotentAndSealable. |
| [migration_journal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/migration_journal_test.go) | 2,701 | 79 | Vérification : 1 tests ; scénarios TestWarmZoneJournalSurvivesRestartWithoutRewritingAuthority. |
| [offline_audit.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/offline_audit.go) | 2,510 | 104 | Audit en lecture seule : collections, valeurs, buckets et allocation du disque. |
| [offline_export.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/offline_export.go) | 1,614 | 57 | Export canonique en flux des records actuels, sans transférer l’autorité du disque. |
| [offline_export_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/offline_export_test.go) | 1,262 | 49 | Vérification : 1 tests ; scénarios TestOfflineExportPreservesContentAndTombstones. |
| [permission.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/permission.go) | 2,620 | 78 | Vérification du droit local d’écriture pour une zone et une transaction. |
| [phase_authority_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/phase_authority_test.go) | 10,433 | 324 | Vérification : 2 tests ; scénarios TestAuthorityAndCompleteReadsAtEveryDurableHandoffCut, TestRetiredHolderWithStaleTopologyNeverRegainsWriterAfterTwoHandoffs. |
| [planning_stats.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/planning_stats.go) | 7,973 | 256 | Index incrémental des volumes et comptes alimentant monitoring et planification. |
| [planning_stats_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/planning_stats_test.go) | 11,691 | 347 | Vérification : 4 tests, 1 benchmarks ; scénarios TestPlanningStatsTrackMutationsReceiptsAndReopen, TestPlanningStatsRollbackDoesNotPublishDerivedChanges. |
| [query.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/query.go) | 2,601 | 94 | Inventaires causaux autorisés par préfixe et vérification de couverture. |
| [query_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/query_test.go) | 4,514 | 131 | Vérification : 4 tests ; scénarios TestCausalPrefixInventoryKeepsCoincidentPathsAndCollectionsSeparate, TestCausalPrefixInventoryFiltersBeforeDecodingRecords. |
| [revision.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/revision.go) | 457 | 12 | Numéro de révision de la base durable. |
| [routing.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/routing.go) | 4,814 | 142 | Snapshot de routage détaché, placements et projections de supervision. |
| [routing_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/routing_test.go) | 4,927 | 166 | Vérification : 3 tests ; scénarios TestRoutingQueriesCannotMutateDurableKnowledge, TestConcurrentRoutingReadsBuildOneSnapshot. |
| [seal_bench_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/seal_bench_test.go) | 1,126 | 42 | Vérification : 2 benchmarks ; scénarios BenchmarkSnapshotSeal, BenchmarkStoredZoneKeyDecode. |
| [seal_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/seal_test.go) | 2,647 | 79 | Vérification : 2 tests ; scénarios TestSnapshotSealPreservesCanonicalBytesAndInput, TestDecodeZoneKeyPreservesPhysicalKeyContract. |
| [sealed_stage_replay_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/sealed_stage_replay_test.go) | 5,523 | 161 | Vérification : 5 tests ; scénarios TestSealedStageRejectsNonEquivalentReplaysBeforeInstall, TestConflictingSealedReplayRollsBackNewSiblingInSameBatch. |
| [summary_epoch.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/summary_epoch.go) | 1,124 | 47 | Époque durable des résumés, monotone au redémarrage. |
| [summary_epoch_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/summary_epoch_test.go) | 3,672 | 143 | Vérification : 3 tests ; scénarios TestSummaryEpochConcurrentAttachmentsAndReopen, TestSummaryEpochRollbackDoesNotPublishOrConsumeIncarnation. |
| [write_admission_store_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/write_admission_store_test.go) | 5,690 | 169 | Vérification : 2 tests ; scénarios TestApplyRecordAdmissionCancellationAndReplay, TestWriteAdmissionCapacityFailureReleasesBudgetAndReopensReplay. |
| [write_admission_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/write_admission_test.go) | 3,512 | 112 | Vérification : 2 tests ; scénarios TestWriteAdmissionBoundsQueuedAndInFlight, TestWriteAdmissionOversizedAndCanceledNeverRuns. |
| [write_batch.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/write_batch.go) | 4,795 | 182 | Admission bornée et groupement d’écritures dans une transaction/fsync. |
| [write_batch_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/write_batch_test.go) | 3,961 | 163 | Vérification : 2 tests ; scénarios TestDiskBatchCoalescesBehindBusyCommitAndDrainsOnClose, TestDiskBatchCallbackFailureKeepsSiblingCommits. |
| [zone_emit.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/zone_emit.go) | 378 | 20 | Émission des faits de transfert des zones. |
| [zone_table.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/zone_table.go) | 3,161 | 116 | Format plat courant : préfixes records/reçus, entrées, curseurs et clés de zones. |
| [zone_tables_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/zone_tables_test.go) | 3,603 | 132 | Vérification : 3 tests ; scénarios TestFlatZonesPreserveRecordsReceiptsCountersAndRestart, TestFlatZoneTablesClearOnlyRecordsAndPreserveCursorOrder. |
| [zone_transaction_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/storage/zone_transaction_test.go) | 5,306 | 170 | Vérification : 3 tests ; scénarios TestZoneTransactionsEnforceOneAdmissionContract, TestEmptyZoneBatchesDoNotCreateControlState. |

### internal/testkit/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/testkit/doc.go) | 470 | 23 | Documentation du paquet internal/testkit, responsabilités et frontières de dépendances. |
| [eventually.go](/Users/remihenriot/Development/github.com/indexus/core/internal/testkit/eventually.go) | 378 | 21 | Assertion de convergence avec attente bornée pour les tests. |
| [mode.go](/Users/remihenriot/Development/github.com/indexus/core/internal/testkit/mode.go) | 643 | 33 | Modes de tests longs et soak, activés explicitement. |
| [seed.go](/Users/remihenriot/Development/github.com/indexus/core/internal/testkit/seed.go) | 795 | 40 | Seeds reproductibles et signalement de la seed lors d’un échec. |

### internal/testoracle/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [doc.go](/Users/remihenriot/Development/github.com/indexus/core/internal/testoracle/doc.go) | 632 | 24 | Documentation du paquet internal/testoracle, responsabilités et frontières de dépendances. |
| [oracle.go](/Users/remihenriot/Development/github.com/indexus/core/internal/testoracle/oracle.go) | 3,168 | 159 | Oracle indépendant et lent de géométrie/propriété, utilisé pour vérifier le kernel. |
| [oracle_test.go](/Users/remihenriot/Development/github.com/indexus/core/internal/testoracle/oracle_test.go) | 803 | 33 | Vérification : 2 tests ; scénarios TestOwnerSlow_LinearArgmin, TestOwnershipDiff_OnlyRealChanges. |

### ops/audit/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [scan.go](/Users/remihenriot/Development/github.com/indexus/core/ops/audit/scan.go) | 24,488 | 1076 | Analyse AST du dépôt : symboles, appels, imports, états, erreurs et tests. |
| [scan.py](/Users/remihenriot/Development/github.com/indexus/core/ops/audit/scan.py) | 27,422 | 770 | Exploite l’inventaire AST pour produire une analyse d’architecture. |

### ops/deploy/scripts/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [bake-ami.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/scripts/bake-ami.sh) | 6,436 | 148 | Construit une AMI contenant les binaires et services Indexus. |
| [bake-load-ami.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/scripts/bake-load-ami.sh) | 5,695 | 137 | Prépare une AMI de génération de charge. |
| [deploy.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/scripts/deploy.sh) | 3,036 | 90 | Build et déploiement AWS par Terraform, S3 et vérifications. |
| [measure-spawn-boot.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/scripts/measure-spawn-boot.sh) | 3,076 | 81 | Mesure le délai entre création AWS et disponibilité d’un nœud. |
| [pack_load_bundle.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/scripts/pack_load_bundle.sh) | 2,185 | 61 | Assemble et téléverse le bundle de charge/benchmark. |

### ops/deploy/terraform/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [main.tf](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/terraform/main.tf) | 8,529 | 317 | Ressources Terraform AWS : instances, réseau, IAM et bucket d’artefacts. |
| [outputs.tf](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/terraform/outputs.tf) | 556 | 27 | Valeurs de sortie Terraform : endpoints, instances et bucket. |
| [terraform.tfvars.example](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/terraform/terraform.tfvars.example) | 223 | 6 | Exemple de paramètres Terraform, sans valeurs privées de déploiement. |
| [userdata_bootstrap.sh.tftpl](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/terraform/userdata_bootstrap.sh.tftpl) | 4,514 | 112 | Template Terraform d’initialisation du bootstrap AWS. |
| [userdata_spawned.sh.tftpl](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/terraform/userdata_spawned.sh.tftpl) | 4,346 | 107 | Template Terraform d’initialisation du nœud créé dynamiquement AWS. |
| [userdata_worker.sh.tftpl](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/terraform/userdata_worker.sh.tftpl) | 1,778 | 56 | Template Terraform d’initialisation du worker AWS. |
| [variables.tf](/Users/remihenriot/Development/github.com/indexus/core/ops/deploy/terraform/variables.tf) | 2,779 | 121 | Paramètres d’entrée de l’infrastructure Terraform. |

### ops/local/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [README.md](/Users/remihenriot/Development/github.com/indexus/core/ops/local/README.md) | 2,441 | 54 | Documentation : Local mesh (no AWS). |
| [count.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/count.sh) | 483 | 19 | Interroge les compteurs du mesh local. |
| [detach.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/detach.sh) | 370 | 14 | Détache une instance du mesh local. |
| [ensure_tls.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/ensure_tls.sh) | 779 | 34 | Prépare les certificats TLS du mesh de développement. |
| [env.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/env.sh) | 2,805 | 74 | Variables et configuration communes des outils de mesh local. |
| [list_ids.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/list_ids.sh) | 264 | 9 | Liste les identités des nœuds locaux. |
| [list_spawned.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/list_spawned.sh) | 576 | 24 | Liste les nœuds locaux créés dynamiquement. |
| [mesh_down.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/mesh_down.sh) | 2,114 | 61 | Arrête le mesh local géré par ces scripts. |
| [mesh_up.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/mesh_up.sh) | 5,234 | 137 | Lance un mesh local et ses paramètres de fonctionnement. |
| [probe_ingest.py](/Users/remihenriot/Development/github.com/indexus/core/ops/local/probe_ingest.py) | 3,939 | 129 | Sonde et mesure l’ingestion dans un mesh. |
| [scan_consistency.py](/Users/remihenriot/Development/github.com/indexus/core/ops/local/scan_consistency.py) | 7,519 | 196 | Compare les contenus et agrégats pour détecter des incohérences. |
| [spawn.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/spawn.sh) | 3,353 | 110 | Crée un nœud local additionnel. |
| [terminate.sh](/Users/remihenriot/Development/github.com/indexus/core/ops/local/terminate.sh) | 825 | 34 | Termine les processus du mesh local. |

### scripts/local/

| Fichier | Octets | Lignes | Description |
| --- | ---: | ---: | --- |
| [measure_restart.py](/Users/remihenriot/Development/github.com/indexus/core/scripts/local/measure_restart.py) | 1,249 | 20 | Mesure le redémarrage et la mémoire du nœud local. |
| [restore_local_drawing.py](/Users/remihenriot/Development/github.com/indexus/core/scripts/local/restore_local_drawing.py) | 2,201 | 30 | Restaure une fois le dessin sauvegardé et vérifie les records relus. |
| [start_experiences.py](/Users/remihenriot/Development/github.com/indexus/core/scripts/local/start_experiences.py) | 6,335 | 76 | Lance météo, immobilier, dessin et 3D sur le nœud local persistant. |


## Nettoyage local mesuré le 7 novembre

`.local/` : 25.68 → 2.07 Gio, soit 23.62 Gio récupérés. Les 17 fichiers du runtime local et les 564 837 records sont conservés. La production AWS est inchangée par le nettoyage documentaire.
