# Verification

The causal runtime evidence below is separate from the retained kernel and historical CAS tests. A named test is bounded engineering evidence, never a claim about all executions.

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
| AGG-1 | PARTIAL | versioned child replace, sequence-reconciled fold/delta, same-vnode fold on Update, batched remote push/poll, join handoff, partition retains stale totals | `TestAcceptChildIgnoresDuplicateAndOlderRevision` `TestSummaryZoneSequencesKeepFoldAndDeltaIdempotent` `TestCausalSummarySameVNodeFoldsOnUpdate` `TestCausalAggregateRefreshAcrossChildrenAndRestart` `TestCausalSummaryPushCoalescesRemoteParent` `TestCausalSummaryPushBatchesDistinctRemoteEdges` `TestCausalJoinerAggregatesFreshWithoutUpdate` `TestRepushBoundariesMarksOnlyMovedParentEdges` `TestCausalSummaryDuplicateContributeDoesNotDoubleCount` `TestCausalSummaryParentRestartPollReconstructs` `TestSummariesConvergeAcrossMachinesAndJoin` `TestSummaryOracleDetectsDrift` `TestSummaryInventoryFoldRepairsDrift` | advisory cache, float64 metrics, no bounded freshness under partition, no MachineID locality; bench oracle is in-memory transport with injected latency |

## Wire

| ID | Status | Method | Tests | Limits |
| --- | --- | --- | --- | --- |
| WIRE-1 | PARTIAL | independent oracle (`testdata/sets_block/reference.py`) byte for byte, seeded v1 parity, HTTP negotiation | `TestSetsBlockMatchesReferenceGolden` `TestSetsBlockKeyPacking` `TestSetsBlockEdges` `TestSetsBlockMatchesV1` `TestGetSetsBlockServesTheV1Read` `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestGetSetsNegotiatesBlockFormat` `TestGetSetsBlockFailureIsNotABody` | Go encoder only; one golden vector; parity is checked on counts and metrics 2-4 within float32 and v1 quantisation; the sdk-js decoder is not yet tested against the same files |

## Kernel and historical local-model regressions

These tests retain their original narrow statements. In particular TOPO-2/3 CAS
and RoleFromView tests do not define the causal mesh's distributed authority.

| ID | Status | Method | Tests | Blocks |
| --- | --- | --- | --- | --- |
| ID-1 | PROVED | property | `TestID1_ZoneIDIs96Bits` `TestID1_VNodeEncodeDecodeRoundTrip` | — |
| OWN-1 | PROVED | oracle + property | `TestOWN1_OwnerIsArgminXOR` | — |
| TOPO-1 | PROVED | property | `TestTOPO1_SameActiveSetSameOwner` | — |
| NODE-TOPO-1 | PROVED | wiring | `TestNODETOPO1_RegistryDoesNotChangeOwner` | — |
| PLAN-1 | PROVED | property | `TestPLAN1_IgnorePlannerPredictions` | — |
| HOT-1 | PROVED | exhaustive-small + fuzz + canonical address | `TestHOT1_NoExternalSteal` `TestHotTrie_NoExternalStealExhaustive8Bit` `FuzzHotTrie_NoExternalSteal` `TestHotSplitAddressFlipsExactlyOneBit` `TestHotSplitAddressRejectsReservedZero` | — |
| HOT-2 | PROVED | scenario | `TestHOT2_ImpossibleSplitHasNoSideEffect` | — |
| REG-1 | PROVED | exhaustive-small | `TestREG1_NoChangeOutsideRegion` `TestREG1_EveryKeyOutsideRegionUnchanged` | — |
| CAP-1 | PROVED | property | `TestCAP1_PhysicalLoadNeverExceedsC` | — |
| MOVE-1 | PROVED | property | `TestMOVE1_OwnershipUnchanged` | — |
| HND-1 | PROVED | scenario | `TestHND1_ReadyIsNotOwner` | — |
| HND-2 | PARTIAL | scenario | `TestHND2_AckedWritesSurviveCutover` | no acknowledged write loss across arbitrary interleavings |
| HND-3 | PARTIAL | scenario | `TestHND3_SingleWriteLeader` `TestZONE1_WriteAckedByOneSideDuringMigration` | mesh-wide single writer per zone |
| HND-4 | PROVED | race/property | `TestHND4_FreezePartitionsMutations` `TestHND4_WriteRacingFreezeHasNoThirdCase` | — |
| REC-1 | PROVED | scenario | `TestREC1_CrashBeforeIntentKeepsOldTopology` `TestREC1_CrashAfterIntentRecoversCommittedDecision` | — |
| MIR-1 | OPERATIONAL | simulation/state | `TestMIR1_ConvergesWhenDrainExceedsArrival` `TestMIR1_DoesNotFreezeWhilePersistentlyDiverging` `TestShrinkingAggregateMirrorCanFreezeWithStablePerZoneLag` | universal mirror safety |
| ACT-1 | PARTIAL | property + scenario | `TestACT1_PartialProofActivatesEmptyOrForeignProofDoesNot` `TestACT1_ZoneProofActivates` `TestJoinActivatesOnFirstInstallAndForwardsTheRest` `TestACT1_ChangedZonesMustBeReady` (kernel model) | zone-proof activation through an in-flight MigrationSet under crash |
| ACT-2 | PROVED | property + fuzz | `TestACT2_ComponentsCoverValidatedPlan` `FuzzACT2_IndependentComponentActivation` | — |
| DAG-1 | PROVED | scenario | `TestDAG1_ChangedChildrenBeforeParent` `TestDAG1_UnchangedChildDoesNotBlock` `TestDAG1_ParentDoesNotRequireChildrenFrozen` | — |
| ZONE-1 | PARTIAL | property + scenario | `TestZONE1_HolderOfFollowsZoneTransfer` `TestZONE1_HolderOfZoneIsCollectionScoped` `TestZONE1_WriteAckedByOneSideDuringMigration` `TestZONE1_RegionCertKeepsReceiverWrites` `TestCausalZoneCycleAndCrashCuts` | mesh-wide single writer per zone under arbitrary interleavings |
| ZONE-2 | PARTIAL | scenario | `TestZONE2_ParentFlipsAfterChildren` `TestZONE2_FreezeLevelsOrder` `TestModel_ZoneTreeHandoff` | unbounded trees |
| MIG-1 | PARTIAL | scenario | `TestMIG1_EmitCausalRequiresTransferredZones` `TestMIG1_CollectTransferredAfterMigrationSet` `TestModel_ZoneTreeHandoff` | residual GC across delayed ACKs of concurrent MigrationSets |
| HIER-1 | PROVED | scenario | `TestHIER1_MaterializeWindows` | — |
| FWD-1 | PROVED | scenario | `TestFWD1_NeverReadResidual` | — |
| FWD-2 | PARTIAL | property | `TestFWD2_StaleForwardingTerminates` `TestFWD2_CycleDoesNotSpin` | the serving path terminates by generation progress |
| AUTO-1 | PROVED | decision table | `TestAUTO1_NoPressureIsNoop` `TestAUTO1_MoveBeforeHotWhenDiskOnly` `TestAUTO1_WritePrefersHotTrieNotMove` | — |
| AUTO-2 | PROVED | decision table | `TestAUTO2_PositiveGrowthScalesNow` `TestAUTO2_FarExhaustionWaits` `TestAUTO2_ZeroGrowthDoesNotScale` `TestAUTO2_NegativeGrowthDoesNotScale` `TestAUTO2_UnknownGrowthUsesThreshold` `TestAUTO2_SingleSpikeDoesNotPinGrowth` | — |
| EXP-1 | PARTIAL | scenario | `TestEXP1_BalloonNoSideEffects` `TestBalloonReducesColdVNodesDeterministically` `TestColdReconfigurationHotSplitPreemptsTouchedVNode` `TestBalloon_NotReachableFromAutoscale` | Skeleton refinement not implemented; balloon execution against live mesh residual GC / concurrent retire |
| TOPO-2 | PARTIAL | scenario | `TestTOPO2_StaleDigestRejected` `TestTOPO2_GenerationMonotonic` `TestTOPO2_FailedCASDoesNotMutateView` | mesh-wide agreement on the authoritative generation |
| TOPO-3 | PROVED | property | `TestTOPO3_CurrentCannotMutateStore` `TestTOPO3_OnlyCASChangesActiveSet` | — |
| MUT-1 | PROVED | property | `TestMUT1_SnapshotAndMirrorCoverThroughF` `TestMUT1_HoleBeforeFreezeRefused` `TestMUT1_EmptyMirrorWhenFreezeEqualsSnapshot` | — |
| MUT-2 | PROVED | property | `TestMUT2_ReplaySameSeqIsIdempotent` `TestMUT2_ReplayDoesNotFillAHole` | — |
| NODE-OWN-1 | PARTIAL | durable disk phase probes | `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestNodeRequiresDurableRuntime` | bounded causal schedules; legacy local ownership engine removed |
| PLAN-2 | PROVED | wiring | `TestPLAN2_NoPlanDoesNotSpawnSplit` | — |
| READ-1 | PARTIAL | reads through joins, partitions and physical moves | `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestContinuousReadsKeepEarlierACKsDuringJoinsAndPartition` `TestSummaryOwnershipRefreshAfterPlacementOnlyMove` | bounded schedules; no availability guarantee during freeze |
| SCALE-WIRE-1 | PARTIAL | wiring | `TestSCALEWIRE1_AutoscaleChangeComesFromValidatedPlan` `TestSCALEWIRE1_UnvalidatedPlanDoesNotChangeActiveSet` | every autoscale mutation of V_active comes from a validated plan |


## Qualification record

See [runtime-audit.md](runtime-audit.md) for passing and failing runs at their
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
