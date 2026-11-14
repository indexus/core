# Verification

The causal runtime evidence below is separate from the retained kernel tests. A named test is bounded engineering evidence, never a claim about all executions.

Checklist for [invariants.md](invariants.md).

A row is one of `PROVED`, `PARTIAL`, `GAP`, `OPERATIONAL`, `EXPERIMENTAL`.

`PROVED` means an engineering proof: a named test checks the safety statement and accepts zero counter-examples. It is not a formal mathematical proof. `PARTIAL` means one piece of the chain is tested, not the whole chain. `GAP` means there is no sufficient proof. `OPERATIONAL` means a behavioural condition, not a safety theorem. `EXPERIMENTAL` means the mechanism is unwired, so the runtime claims nothing.

`Method` says why that status holds: oracle, property, exhaustive-small, fuzz, scenario, race, decision table, wiring, or simulation. A scenario is not an exhaustive proof.

`INDEXUS_LONG=1` widens a `PROVED` row. It never adds a row. Simulation numbers are not rows.

`Blocks` is the claim that cannot be made while the row is not `PROVED`. A `PROVED` row blocks nothing (`—`).

## Causal runtime

| ID | Status | Method | Tests | Limits |
| --- | --- | --- | --- | --- |
| CRDT-1 | PARTIAL | deterministic laws, dependency holes and independent dots | `TestCRDTMergeLawsAndReverseDelivery` `TestFrontierDoesNotAcknowledgeSequenceHoles` `TestConcurrentActivationDotsConvergeWithoutSharedView` | compatible valid histories; not Byzantine equivocation |
| CRDT-2 | PARTIAL | partition/reunion and reordered delivery | `TestCRDTPartitionHealAndDuplicateDelivery` `TestConcurrentJoinsStaleRoutingAndPartitionHeal` | eventual delivery is an assumption |
| AUTH-1 | PARTIAL | actual disks at every durable cut + independent bounded scheduler | `TestCausalCrashCutsPreserveSingleWriterAndAcknowledgedRows` `TestCausalDivergentViewsExplore` | six disk cuts; 398 model states, not unbounded proof |
| AUTH-2 | PARTIAL | complete partitions and fork rejection | `TestAUTHConcurrentSuccessorAndImpersonationRejected` `TestRegionSubtractConservesDisjointCoverage` | trusted crash-faulty participants |
| AUTH-3 | PARTIAL | divergent routes and shadow refusal | `TestConcurrentJoinsStaleRoutingAndPartitionHeal` `TestCausalInventoryRefusesInstalledShadow` | no cloned concurrently serving disks |
| AUTH-4 | PARTIAL | reopen disks and replay | `TestCausalAuthorityDiskFenceRestartAndReplay` `TestCausalCrashCutsPreserveSingleWriterAndAcknowledgedRows` | no silent rollback |
| ADD-1 | PARTIAL | seeded finite-space property | `TestADD1_ConcurrentAddsOnlyShrinkCells` | 64 sets, 256 keys per set |
| PLAN-CRDT-1 | PARTIAL | current changed-domain inclusion | `TestADD1_ConcurrentAddsOnlyShrinkCells` `TestValidatePlanRejectsExternalStealWithoutExistingRows` | singleton mesh activations; current-holder rebase also exercised by concurrent joins |
| CRDT-3 | PROVED | mutation isolation | `TestCRDT3_CurrentCannotMutateReplica` | — |
| MOVE-2 | PARTIAL | disk fencing and empty incoming reservation | `TestMoveHostKeepsXORAndFencesOldDisk` `TestCausalEmptyPreloadReservesAgainstMove` | same disk incarnation assumptions as AUTH-4 |
| GC-1 | PARTIAL | delayed ACK after authority returns | `TestCausalLateGCDoesNotDeleteReturnedAuthority` | local disk schedule; bounded evidence |
| ROUTE-1 | PARTIAL | stale HTTP route, topology-aware writer and piggybacked knowledge | `TestCausalRuntimeHTTPJoinStaleRouteAndRestart` `TestConcurrentJoinsStaleRoutingAndPartitionHeal` `TestWriterLearnsJoinAndRoutesNextWriteDirectly` | bounded forwarding, unavailable holders cause errors |
| HND-2 | PARTIAL | writes during copy, replay and lost install ACK | `TestMirrorConcurrentWritesAndLostInstallACK` `TestShadowReceiverResumesDroppedInstallWithoutDonorWorker` `TestCausalCrashCutsPreserveSingleWriterAndAcknowledgedRows` | process restart and message faults, not hardware failure |
| ZONE-1 | PARTIAL | per-zone ACK exclusion during an in-flight MigrationSet | `TestZONE1_HolderOfFollowsZoneTransfer` `TestZONE1_HolderOfZoneIsCollectionScoped` `TestZONE1_WriteAckedByOneSideDuringMigration` `TestZONE1_RegionCertKeepsReceiverWrites` `TestCausalZoneCycleAndCrashCuts` | one ACK authority per zone; not all crash interleavings |
| ZONE-2 | PARTIAL | FreezeLevels and parent blocked on descendants | `TestZONE2_ParentFlipsAfterChildren` `TestZONE2_FreezeLevelsOrder` `TestModel_ZoneTreeHandoff` | small trees |
| MIG-1 | PARTIAL | certificate and GC gated on MigrationSet | `TestMIG1_EmitCausalRequiresTransferredZones` `TestMIG1_CollectTransferredAfterMigrationSet` | local disk schedule |
| MIR-1 | OPERATIONAL | refuse freeze on a nondecreasing mirror backlog above the freeze floor; a bounded small backlog freezes and is caught up frozen | `TestDivergentMirrorKeepsSourceWritable` | four-pass progress heuristic with a 256-mutation / 1/20-region floor, not a throughput theorem |
| MOVE-1 | PARTIAL | physical successor and data replay | `TestMoveHostKeepsXORAndFencesOldDisk` | explicit MOVE; logical retirement uses the separate cold fold protocol |
| REC-1 | PARTIAL | disk identity and reopened stores | `TestCausalStartupRefusesReplacementDatabase` `TestCausalAuthorityDiskFenceRestartAndReplay` | total loss of both disk and external identity has no automatic recovery |
| AGG-1 | PARTIAL | versioned child replace, sequence-reconciled fold/delta (an older first-write snapshot never replaces a newer fold), same-vnode fold on Update, batched remote push/poll, join handoff, partition retains stale totals | `TestAcceptChildIgnoresDuplicateAndOlderRevision` `TestSummaryZoneSequencesKeepFoldAndDeltaIdempotent` `TestCausalSummarySameVNodeFoldsOnUpdate` `TestCausalAggregateRefreshAcrossChildrenAndRestart` `TestCausalSummaryPushCoalescesRemoteParent` `TestCausalSummaryPushBatchesDistinctRemoteEdges` `TestCausalJoinerAggregatesFreshWithoutUpdate` `TestRepushBoundariesMarksOnlyMovedParentEdges` `TestCausalSummaryDuplicateContributeDoesNotDoubleCount` `TestCausalSummaryParentRestartPollReconstructs` `TestSummaryInventoryFoldRetriesWhenANewerDeltaRejectsTheSnapshot` `TestSummaryRootConvergesAfterConcurrentMeshWrites` | advisory cache, float64 metrics, no bounded freshness under partition; without partition the three-node concurrent-write test bounds root convergence at 10 s, but it is probabilistic (it caught the stale-fold race in about half of its runs before the fix) and a write whose summary hook fails before applying is repaired only by the quiet five-minute inventory fold; no MachineID locality |

## Wire

| ID | Status | Method | Tests | Limits |
| --- | --- | --- | --- | --- |
| WIRE-1 | PARTIAL | independent oracle (`testdata/sets_block/reference.py`) byte for byte on both sides, seeded v1 parity, HTTP negotiation | `TestSetsBlockMatchesReferenceGolden` `TestSetsBlockKeyPacking` `TestSetsBlockEdges` `TestSetsBlockMatchesV1` `TestGetSetsBlockServesTheV1Read` `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestGetSetsNegotiatesBlockFormat` `TestGetSetsBlockFailureIsNotABody` `TestRelayedBlockReadEqualsTheOwners` (two HTTP nodes: relayed f64 block equals the owner's byte for byte, every metric) `TestZoneKeysAreTheSameFromOwnerAndRelay` (three HTTP nodes: owner summary, owner scan and relays send the same keys and bytes for 17 named zones and the 1- and 2-character zones above 40 random lone records, deep keys included, some naming a location held by another node) `TestGetDecodesBlockWithEveryMetric` `TestGetFallsBackToV1FromAnOlderPeer`; sdk-js `src/wire/block.test.mjs` (`golden file basic/edges decodes to its expectation`) | golden vectors `basic`, `edges` (self-key k=0, keys outside the parent, k=2 straddling and k=6 keys, truncation folding, several parents, metric widths 0-5, float32 rounding), `dvf`, and `basic-f64`, `align-f64` (metrics=f64, column padding from the body start), Go encodes them and sdk-js decodes them from the same files; parity with v1 is checked on counts and metrics 2-4 within float32 and v1 quantisation; float32 metrics lose precision on sums wider than 24 bits |

## Kernel and historical local-model regressions

These tests retain their original narrow statements. They do not define the
causal mesh's distributed authority.

| ID | Status | Method | Tests | Blocks |
| --- | --- | --- | --- | --- |
| ID-1 | PROVED | property | `TestID1_ZoneIDIs96Bits` `TestID1_VNodeEncodeDecodeRoundTrip` `TestID1_EmptyLocationIsRoot` `TestID1_ChildSharesParentPrefix` | — |
| OWN-1 | PROVED | oracle + exhaustive-small + fuzz | `TestOWN1_OwnerIsArgminXOR` `TestOWN1_OwnerMatchesOracleExhaustive8Bit` `FuzzViewOwner` | — |
| TOPO-1 | PROVED | property | `TestTOPO1_SameActiveSetSameOwner` | — |
| NODE-TOPO-1 | PROVED | wiring | `TestNODETOPO1_RegistryDoesNotChangeOwner` | — |
| PLAN-1 | PROVED | property | `TestPLAN1_IgnorePlannerPredictions` | — |
| HOT-1 | PROVED | exhaustive-small + fuzz + canonical address | `TestHOT1_NoExternalSteal` `TestHotTrie_NoExternalStealExhaustive8Bit` `FuzzHotTrie_NoExternalSteal` `TestHotSplitAddressFlipsExactlyOneBit` `TestHotSplitAddressRejectsReservedZero` | — |
| HOT-2 | PROVED | scenario | `TestHOT2_ImpossibleSplitHasNoSideEffect` | — |
| REG-1 | PROVED | exhaustive-small | `TestREG1_NoChangeOutsideRegion` `TestREG1_EveryKeyOutsideRegionUnchanged` | — |
| HND-3 | PARTIAL | scenario | `TestHND3_SingleWriteLeader` `TestZONE1_WriteAckedByOneSideDuringMigration` | mesh-wide single writer per zone |
| MIR-1 | OPERATIONAL | simulation/state | `TestShrinkingAggregateMirrorCanFreezeWithStablePerZoneLag` | universal mirror safety |
| ACT-1 | PARTIAL | property + scenario | `TestACT1_PartialProofActivatesEmptyOrForeignProofDoesNot` `TestACT1_ZoneProofActivates` `TestJoinActivatesOnFirstInstallAndForwardsTheRest` | zone-proof activation through an in-flight MigrationSet under crash |
| ACT-2 | PROVED | property + fuzz | `TestACT2_ComponentsCoverValidatedPlan` `FuzzACT2_IndependentComponentActivation` | — |
| ZONE-1 | PARTIAL | property + scenario | `TestZONE1_HolderOfFollowsZoneTransfer` `TestZONE1_HolderOfZoneIsCollectionScoped` `TestZONE1_WriteAckedByOneSideDuringMigration` `TestZONE1_RegionCertKeepsReceiverWrites` `TestCausalZoneCycleAndCrashCuts` | mesh-wide single writer per zone under arbitrary interleavings |
| ZONE-2 | PARTIAL | scenario | `TestZONE2_ParentFlipsAfterChildren` `TestZONE2_FreezeLevelsOrder` `TestModel_ZoneTreeHandoff` | unbounded trees |
| MIG-1 | PARTIAL | scenario | `TestMIG1_EmitCausalRequiresTransferredZones` `TestMIG1_CollectTransferredAfterMigrationSet` `TestModel_ZoneTreeHandoff` | residual GC across delayed ACKs of concurrent MigrationSets |
| AUTO-1 | PROVED | decision table | `TestAUTO1_NoPressureIsNoop` `TestAUTO1_MoveBeforeHotWhenDiskOnly` `TestAUTO1_WritePrefersHotTrieNotMove` | — |
| AUTO-2 | PROVED | decision table | `TestAUTO2_PositiveGrowthScalesNow` `TestAUTO2_FarExhaustionWaits` `TestAUTO2_ZeroGrowthDoesNotScale` `TestAUTO2_NegativeGrowthDoesNotScale` `TestAUTO2_UnknownGrowthUsesThreshold` `TestAUTO2_SingleSpikeDoesNotPinGrowth` | — |
| NODE-OWN-1 | PARTIAL | durable disk phase probes | `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestNodeRequiresDurableRuntime` | bounded causal schedules; legacy local ownership engine removed |
| PLAN-2 | PROVED | wiring | `TestPLAN2_NoPlanDoesNotSpawnSplit` | — |
| READ-1 | PARTIAL | reads through joins, partitions and physical moves | `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestContinuousReadsKeepEarlierACKsDuringJoinsAndPartition` `TestSummaryOwnershipRefreshAfterPlacementOnlyMove` | bounded schedules; no availability guarantee during freeze |
| SCALE-WIRE-1 | PARTIAL | wiring | `TestSCALEWIRE1_AutoscaleChangeComesFromValidatedPlan` `TestSCALEWIRE1_UnvalidatedPlanDoesNotChangeActiveSet` | every autoscale mutation of V_active comes from a validated plan |


## Bulk ingest

A staged batch installed in one cut ([storage/bulk.md](../storage/bulk.md)).
It writes no history, no per-record receipt and no sequence, so it leans on
the invariants below instead of on the write path. Every test here runs on
the zonelog engine, which a batch needs.

| ID | Status | Method | Tests | Limits |
| --- | --- | --- | --- | --- |
| AUTH-3 | PARTIAL | the writable authority of the disk for every zone of the batch, under the write lock, against one causal state no transition can change meanwhile; an active vnode after handing its region away, a disk without authority | `TestBulkIntoAZoneOwnedElsewhereIsRefused` `TestBulkIngestReachesTheParentOnce` | one snapshot of the causal state per batch: a long batch delays every transition |
| HND-4 / ZONE-1 | PARTIAL | refused while a transfer, a move or a cold fold is in progress; the fence check above for the rest | `TestBulkIntoAZoneOwnedElsewhereIsRefused` | refusal, not ordering: a batch never races a freeze |
| AUTH-4 | PARTIAL | power cut at any disk operation of a bulk replace on a modelled disk (40 cuts, both outcomes reached); a killed ingesting process with real fsync; the window between the zonelog cut and the bbolt receipt | `TestPowerLossDuringBulkIsAllOrNothing` `TestKillDuringBulkIsAllOrNothing` `TestBulkCutWithoutBboltReceiptIsReconciledAtOpen` | the disk is a model, eight kills; removing the segment sync makes the first fail |
| READ-1 | PARTIAL | nothing of a refused, corrupt, overlapping or mis-summed batch is visible; a replace is exactly the batch, against a brute-force model through later writes, merges and reopen | `TestBulkCorruptBatchLeavesNothing` `TestBulkOverlapIsRefusedUnlessReplace` `TestBulkChecksZoneSumsAndFileNames` `TestBulkReplaceMatchesModel` | readers wait only for the cut, not for the pass |
| RETRY-1 | PARTIAL | the same batch again is a no-op, known from its manifest alone; by content hash, not by sender | `TestBulkIngestInstallsOnceAndCountsLikeWrites` `TestBulkStreamSpoolsAndAnswersAKnownBatchEarly` | a batch with any other byte is another batch |
| CAP-1 | PARTIAL | rows counted as writes count theirs, checked before the cut; stored usage equals a recount after ingest, replace, a write over a bulk record, and reconcile | `TestBulkIngestInstallsOnceAndCountsLikeWrites` `TestBulkOverlapIsRefusedUnlessReplace` `TestBulkCutWithoutBboltReceiptIsReconciledAtOpen` | a bound one batch may exceed by its spool |
| HND-2 | PARTIAL | a handoff after a batch carries its zones in the frozen snapshot (sequence 0, no history), with a later write; a node that joins after a batch takes its share through the mesh | `TestHandoffCarriesBulkZones` `TestJoinAfterBulkMovesItsZones` | the receiver of the storage test is not an active vnode: its installed zones are read directly |
| AGG-1 | PARTIAL | one fold after the cut; every boundary reaches the remote parent once, in one push round; the root sums the batch once after a join | `TestBulkIngestReachesTheParentOnce` `TestJoinAfterBulkMovesItsZones` | the fold rebuilds every summary of the node |

## Storage engines

With `storage.engine: "zonelog"` (the default for a new node) the record rows
of live zones are in zonelog and the rest stays in bbolt
([storage/interface.md](../storage/interface.md), status). The protocol suite
runs on both engines: `INDEXUS_STORAGE_ENGINE=bbolt|zonelog go test ./...`,
both green on 2026-11-14. Five storage tests read bbolt's own layout and pin
bbolt; one more stops on zonelog before the part that edits bbolt's counters. The rows below say what the zonelog store alone shows, on one machine
([storage/zonelog.md](../storage/zonelog.md)); with the engine they back the
rows above only for the record rows it now holds.

| ID | Status | Method | Tests | Limits |
| --- | --- | --- | --- | --- |
| AUTH-4 | EXPERIMENTAL | power cut at a random disk operation on a modelled disk (unsynced writes lost or torn, renames and creations undone without a directory sync), three cuts in a row; process kill with real fsync; log cut at any byte | `TestPowerLossKeepsAcknowledgedBatches` `TestKillDuringWritesKeepsAcknowledgedBatches` `TestTornLogKeepsAcknowledgedBatches` | the disk is a model: an fsync that lies, bit rot in synced data and a full disk are not covered |
| HND-2 | EXPERIMENTAL | paged copy under writes, tails with a gap, a replay and a lost mutation, seal on both sides, one ingest, retry at the receiver | `TestHandoffCopyMirrorSealIngestDrop` | two stores in one process; completeness is contiguous seq intervals plus the seal, not a per-zone counter |
| RETRY-1 | EXPERIMENTAL | scenario across restart, merges and a handoff | `TestRetryReceiptsAndExpectedSeq` `TestHandoffCopyMirrorSealIngestDrop` | receipts of replaced writes do not move with a zone; a blind retry beyond the window is applied |
| ZONE-1 | EXPERIMENTAL | a check under the write lock refuses the batch; a fence is a control record of the same frame as data | `TestCheckAndControlRecords` | the fence rules themselves stay in `internal/storage` |
| READ-1 | EXPERIMENTAL | a held fsync: the write is in no get, scan or sum until it returns | `TestWriteIsInvisibleUntilSynced` | one writer |
| AGG-1 | EXPERIMENTAL | zone sums, counts and the one-location rule against a brute-force model through inserts, replaces, deletes, flushes, merges and reopen | `TestRandomMutationsMatchModel` | one disk; float64 sums; remote contributions are outside the store |
| REC-1 | EXPERIMENTAL | identity kept across reopen, another format refused | `TestIdentityAndFormat` | — |
| GC-1 | EXPERIMENTAL | a transferred zone is dropped in bounded steps and stays out of the sums | `TestHandoffCopyMirrorSealIngestDrop` | the gate (when a drop is allowed) stays in `internal/storage` |

## Qualification record

See the archived [runtime-audit.md](../../../archives/core/docs/protocol/runtime-audit.md) for passing and failing runs at their
actual code snapshots. The simulation fixture now uses the causal serving path
by default. Historical quorum runs are not evidence for CRDT behavior. The old
refactor LONG run had failures; its earlier blanket twenty-scenario claim is not
carried forward. No power-loss, Byzantine, global-snapshot or automatic disk-failover
claim is made here.

## Bounded durable cold compaction

| ID | Status | Scope | Evidence | Remaining scope |
|---|---|---|---|---|
| COLD-1 | PARTIAL | durable pair fold, no global validator | `TestAutomaticDurableCompactionAfterInsertions`, `TestColdFoldRecoversEveryMessageCut`, `TestColdFoldHeatPreemptsAndLostReleaseResumes`, `TestColdFoldSingleWriterAtTransferBoundaries`, `TestCausalHTTPCompactionAndRetiredRestart`, `TestDurableColdFoldAllowsAnotherGrowthCycle` | finite local tests; general balloon executor, permanent failure recovery, mixed versions and extreme-volume latency unqualified |

See [cold reconfiguration](cold-reconfiguration.md) for admission, permanent ID
exclusion, witness/pin lifecycle and conservative hot preemption. This feature is
opt-in; skeleton W1 and general automatic balloon execution remain unwired.

## Causal-only facade refactor, 2026-11-02

`Node` no longer has a local queue/WAL/collection ownership fallback. The node
constructor accepts settings, a contact factory and bootstrap contacts; attach
`mesh.Service` with `EnableCausalCluster` before data APIs. Unconfigured data
operations return `ErrNotReady`. `NewSettings` no longer takes a cache expiration.
`/copy`, `/transfer`, `/leave`, `/queue`, `/checkpoint` and S3 snapshot management
are removed. Durable handoffs use `/cluster/`; logical cold folds remain opt-in.
Stopping a process preserves its durable vnode state for restart; it does not
claim to drain or safely terminate a physical host.

Tests specific to the removed local engine and WAL were retired, not passed or
translated into causal guarantees. Current causal disk, message cut, partition,
read, aggregation, no-steal and compaction tests remain. Pure kernel and historical
mathematical models are still tests of their own statements, not executable modes.

## Retired 2026-11-13

These rows checked kernel mechanisms that were never wired to the runtime. The
code and its tests were removed; the rows claim nothing any more.

| ID | Former status | Reason |
| --- | --- | --- |
| EXP-1 | PARTIAL | Cold balloon planner (`PlanBalloon`, `BuildTransition`, `ColdReconfiguration`): mécanisme jamais branché au runtime, retiré. |
| HND-2 (kernel row) | PARTIAL | Local `Durable` ACK ledger: mécanisme jamais branché au runtime, retiré; the causal HND-2 row above stays. |
| REC-1 (kernel row) | PROVED | Local topology intent and `ResolveIntent` recovery over `TopologyStore`: mécanisme jamais branché au runtime, retiré; the causal REC-1 row above stays. |
| FWD-1 | PROVED | Kernel forwarding table (`Table`, `Trace`, `RoleFromView`): mécanisme jamais branché au runtime, retiré. |
| FWD-2 | PARTIAL | Kernel forwarding hop limit and cycle check: mécanisme jamais branché au runtime, retiré. |
| TOPO-2 | PARTIAL | `TopologyStore.CAS` stale-digest and generation checks: mécanisme jamais branché au runtime, retiré. |
| TOPO-3 | PROVED | `TopologyStore` copy isolation and CAS-only mutation: mécanisme jamais branché au runtime, retiré; CRDT-3 covers the runtime replica. |
| MOVE-1 (kernel row) | PROVED | Kernel `MoveHost` over the `Machine` ledger and `VNode` states: mécanisme jamais branché au runtime, retiré; the causal MOVE-1 row above stays. |
| HND-1 | PROVED | Kernel `ZoneHandoff` pipeline (`Ready()` is not ownership): mécanisme jamais branché au runtime, retiré. |
| HND-4 | PROVED | Kernel `ZoneHandoff` freeze and `FreezeGate`: mécanisme jamais branché au runtime, retiré. |
| DAG-1 | PROVED | `DAG.ReadyToStart` over the kernel pipeline: mécanisme jamais branché au runtime, retiré; the runtime order `FreezeLevels` stays covered by ZONE-2. |
| HIER-1 | PROVED | Kernel materialize windows (`AllowMaterialize`, `OnMaterialize`): mécanisme jamais branché au runtime, retiré. |
| MUT-1 | PROVED | Kernel mirror log (`Mutation`, `MirrorApply`, `CoveredThroughF`): mécanisme jamais branché au runtime, retiré. |
| MUT-2 | PROVED | Kernel mirror replay idempotence: mécanisme jamais branché au runtime, retiré. |
| CAP-1 | PROVED | Kernel `Machine` reservation/staging/residual ledger: mécanisme jamais branché au runtime, retiré; the runtime counts capacity in storage. |

Two rows keep their status and lose only their kernel-model tests, for the same reason:
MIR-1 (kernel) drops `TestMIR1_ConvergesWhenDrainExceedsArrival` and
`TestMIR1_DoesNotFreezeWhilePersistentlyDiverging` (`MirrorStats`), ACT-1 drops
`TestACT1_ChangedZonesMustBeReady` (kernel model).
