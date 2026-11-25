# Verification

**Statut : qualification du remplacement en cours, 25 novembre 2026.**

This register names existing tests for the current working tree. The former
[qualification record](../archive/verification-frontier-20261125.md) is historical;
its passing runs do not automatically qualify the replacement. The
[target evidence map](local-permissions-verification.md) distinguishes tested pure
kernels, bounded TLA+ models and still-pending storage/HTTP integration.

A named test is scoped engineering evidence, not a general mathematical proof.
`PARTIAL` below means that a relevant test exists, often retained from the previous
runtime, while its complete current integration qualification remains pending.
`GAP` names an obligation without sufficient current evidence. No `PROVED` claim
is carried over merely because a test kept its name. The guard
`TestVerificationDocMatchesTests` still rejects references to missing tests and
requires normative test IDs to remain represented.

## Current test map

| ID | Status | Method | Tests | Limits |
| --- | --- | --- | --- | --- |
| CRDT-2 | PARTIAL | pure/kernel and retained scenarios | `TestConcurrentJoinsStaleRoutingAndPartitionHeal` `TestMembership64PeersRepartitionAndDrain` `TestMembershipRetirementBeforeActivationAndRedirectMove` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| AUTH-1 | PARTIAL | pure/kernel and retained scenarios | `TestCausalDivergentViewsExplore` `TestLocalPermissionsTicketLifecycle` `TestZONE1_WriteAckedByOneSideDuringMigration` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| AUTH-3 | PARTIAL | pure/kernel and retained scenarios | `TestBulkIngestReachesTheParentOnce` `TestBulkIntoAZoneOwnedElsewhereIsRefused` `TestConcurrentJoinsStaleRoutingAndPartitionHeal` `TestLocalPermissionsTentativeCancelAndValidation` `TestLocalPermissionsTicketLifecycle` `TestMoveHostKeepsXORAndFencesOldDisk` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| PLAN-CRDT-1 | PARTIAL | retained scenarios; requalification pending | `TestValidatePlanRejectsExternalStealWithoutExistingRows` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| MOVE-2 | PARTIAL | retained scenarios; requalification pending | `TestMoveHostKeepsXORAndFencesOldDisk` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| ROUTE-1 | PARTIAL | pure/kernel and retained scenarios | `TestCausalRuntimeHTTPJoinStaleRouteAndRestart` `TestConcurrentJoinsStaleRoutingAndPartitionHeal` `TestMembershipFutureEndpointAndPhysicalReturn` `TestMoveHostKeepsXORAndFencesOldDisk` `TestWriterLearnsJoinAndRoutesNextWriteDirectly` `TestJoinActivatesOnFirstInstallAndForwardsTheRest` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| HND-2 | PARTIAL | retained scenarios; requalification pending | `TestHandoffCarriesBulkZones` `TestJoinAfterBulkMovesItsZones` `TestMirrorConcurrentWritesAndLostInstallACK` `TestShadowReceiverResumesDroppedInstallWithoutDonorWorker` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| ZONE-1 | PARTIAL | retained scenarios; requalification pending | `TestUnchangedWritesAndControlRecords` `TestZONE1_WriteAckedByOneSideDuringMigration` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| ZONE-2 | PARTIAL | retained scenarios; requalification pending | `TestFlipUnitsPutChildrenBeforeParentsInBoundedUnits` `TestModel_ZoneTreeHandoff` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| MIR-1 | PARTIAL | retained scenarios; requalification pending | `TestDivergentMirrorKeepsSourceWritable` `TestShrinkingAggregateMirrorCanFreezeWithStablePerZoneLag` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| MOVE-1 | PARTIAL | retained scenarios; requalification pending | `TestMoveHostKeepsXORAndFencesOldDisk` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| REC-1 | PARTIAL | retained scenarios; requalification pending | `TestCausalStartupRefusesReplacementDatabase` `TestIdentityAndFormat` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| AGG-1 | PARTIAL | retained scenarios; requalification pending | `TestAcceptChildIgnoresDuplicateAndOlderRevision` `TestBulkIngestReachesTheParentOnce` `TestCausalAggregateRefreshAcrossChildrenAndRestart` `TestCausalJoinerAggregatesFreshWithoutUpdate` `TestCausalSummaryDuplicateContributeDoesNotDoubleCount` `TestCausalSummaryParentRestartPollReconstructs` `TestCausalSummaryPushBatchesDistinctRemoteEdges` `TestCausalSummaryPushCoalescesRemoteParent` `TestCausalSummarySameVNodeFoldsOnUpdate` `TestJoinAfterBulkMovesItsZones` `TestRandomMutationsMatchModel` `TestRepushBoundariesMarksOnlyMovedParentEdges` `TestSummaryRootConvergesAfterConcurrentMeshWrites` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| WIRE-1 | PARTIAL | retained scenarios; requalification pending | `TestGetDecodesBlockWithEveryMetric` `TestGetRecordsServesBinaryPayloadsWhenAsked` `TestGetRefusesAnythingButIXB2` `TestGetSetsAnswersIXB2` `TestGetSetsBlockFailureIsNotABody` `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestRelayedBlockReadEqualsTheOwners` `TestSetsBlockEdges` `TestSetsBlockKeyPacking` `TestSetsBlockMatchesReferenceGolden` `TestZoneKeysAreTheSameFromOwnerAndRelay` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| DESC-1 | PARTIAL | retained scenarios; requalification pending | `TestBulkBatchesFollowTheDescription` `TestCoveredByFindsTheRemoteChildOfALocation` `TestSparseStorageGivesTheSameValuesWhereverItemsAreHeld` `TestTypedCollectionAcrossVnodesMatchesASequentialFold` `TestWritesFollowTheDescription` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| DESC-2 | PARTIAL | retained scenarios; requalification pending | `FuzzDecode` `TestCatalogAdmitsVerifiesAndSurvivesARestart` `TestCatalogRefusesASecondDescriptionForAHeldName` `TestDescriptionIsAdmittedOnEveryHostBeforeItIsAcknowledged` `TestNameIsDeterministicAndRoundTrips` `TestVerifyRejectsTamperingAndWrongNames` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| DESC-3 | PARTIAL | retained scenarios; requalification pending | `TestAJoiningDiskReceivesTheCatalogWithItsZones` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| DESC-4 | PARTIAL | retained scenarios; requalification pending | `TestADiskFetchesAnUnknownDescriptionFromAPeer` `TestContributionsAreFoldedOnlyWithTheirDescription` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| DESC-5 | PARTIAL | retained scenarios; requalification pending | `TestCellOrderSortsPrefixFirstWithoutRotation` `TestDescriptionVectorsForTheClient` `TestSchemaRunsAreCompactAndCanonical` `TestSmallBasesRotateWithinTheirOwnCharacters` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| ID-1 | PARTIAL | retained scenarios; requalification pending | `TestID1_ChildSharesParentPrefix` `TestID1_EmptyLocationIsRoot` `TestID1_VNodeEncodeDecodeRoundTrip` `TestID1_ZoneIDIs96Bits` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| OWN-1 | PARTIAL | retained scenarios; requalification pending | `FuzzViewOwner` `TestOWN1_OwnerIsArgminXOR` `TestOWN1_OwnerMatchesOracleExhaustive8Bit` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| TOPO-1 | PARTIAL | retained scenarios; requalification pending | `TestTOPO1_SameActiveSetSameOwner` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| NODE-TOPO-1 | PARTIAL | retained scenarios; requalification pending | `TestNODETOPO1_RegistryDoesNotChangeOwner` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| PLAN-1 | PARTIAL | retained scenarios; requalification pending | `TestPLAN1_IgnorePlannerPredictions` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| HOT-1 | PARTIAL | retained scenarios; requalification pending | `FuzzHotTrie_NoExternalSteal` `TestHOT1_NoExternalSteal` `TestHotSplitAddressFlipsExactlyOneBit` `TestHotSplitAddressRejectsReservedZero` `TestHotTrie_NoExternalStealExhaustive8Bit` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| HOT-2 | PARTIAL | retained scenarios; requalification pending | `TestHOT2_ImpossibleSplitHasNoSideEffect` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| REG-1 | PARTIAL | retained scenarios; requalification pending | `TestREG1_EveryKeyOutsideRegionUnchanged` `TestREG1_NoChangeOutsideRegion` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| HND-3 | PARTIAL | retained scenarios; requalification pending | `TestHND3_SingleWriteLeader` `TestZONE1_WriteAckedByOneSideDuringMigration` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| ACT-1 | PARTIAL | retained scenarios; requalification pending | `TestJoinActivatesOnFirstInstallAndForwardsTheRest` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| ACT-2 | PARTIAL | retained scenarios; requalification pending | `FuzzACT2_IndependentComponentActivation` `TestACT2_ComponentsCoverValidatedPlan` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| MIG-1 | PARTIAL | retained scenarios; requalification pending | `TestModel_ZoneTreeHandoff` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| AUTO-1 | PARTIAL | retained scenarios; requalification pending | `TestAUTO1_MoveBeforeHotWhenDiskOnly` `TestAUTO1_NoPressureIsNoop` `TestAUTO1_WritePrefersHotTrieNotMove` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| AUTO-2 | PARTIAL | retained scenarios; requalification pending | `TestAUTO2_FarExhaustionWaits` `TestAUTO2_NegativeGrowthDoesNotScale` `TestAUTO2_PositiveGrowthScalesNow` `TestAUTO2_SingleSpikeDoesNotPinGrowth` `TestAUTO2_UnknownGrowthUsesThreshold` `TestAUTO2_ZeroGrowthDoesNotScale` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| NODE-OWN-1 | PARTIAL | retained scenarios; requalification pending | `TestNodeRequiresDurableRuntime` `TestReadsAndSingleWriterThroughHandoffAndLostMessages` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| PLAN-2 | PARTIAL | retained scenarios; requalification pending | `TestPLAN2_NoPlanDoesNotSpawnSplit` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| READ-1 | PARTIAL | retained scenarios; requalification pending | `TestBulkChecksZoneSumsAndFileNames` `TestBulkCorruptBatchLeavesNothing` `TestBulkOverlapIsRefusedUnlessReplace` `TestBulkReplaceMatchesModel` `TestContinuousReadsKeepEarlierACKsDuringJoinsAndPartition` `TestQueryKeepsEarlierACKWhenTransferCompletesDuringSourceInventory` `TestReadsAndSingleWriterThroughHandoffAndLostMessages` `TestSummaryOwnershipRefreshAfterPlacementOnlyMove` `TestWriteIsInvisibleUntilSynced` `TestQueryCoverageFailedHintCannotSatisfyMandatoryReferral` `TestQueryCoverageJSONDistinguishesKnownEmptyFromUnknown` `TestQueryCoverageIgnoresOutOfScopeJSONReferral` `TestQueryCoverageJSONFollowsMandatoryLatestACK` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| SCALE-WIRE-1 | PARTIAL | retained scenarios; requalification pending | `TestSCALEWIRE1_AutoscaleChangeComesFromValidatedPlan` `TestSCALEWIRE1_UnvalidatedPlanDoesNotChangeActiveSet` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| AUTH-4 | PARTIAL | pure/kernel and retained scenarios | `FuzzLocalPermissionsReplay` `TestBulkCutWithoutControlReceiptIsReconciledAtOpen` `TestKillDuringBulkIsAllOrNothing` `TestKillDuringWritesKeepsAcknowledgedBatches` `TestLocalPermissionsReturnAndCompactedReplay` `TestPowerLossDuringBulkIsAllOrNothing` `TestPowerLossKeepsAcknowledgedBatches` `TestTornLogKeepsAcknowledgedBatches` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| RETRY-1 | PARTIAL | retained scenarios; requalification pending | `TestBulkIngestInstallsOnceAndCountsLikeWrites` `TestBulkStreamAnswersAKnownBatchEarly` `TestUnchangedWritesAndControlRecords` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| CAP-1 | PARTIAL | retained scenarios; requalification pending | `TestBulkCutWithoutControlReceiptIsReconciledAtOpen` `TestBulkIngestInstallsOnceAndCountsLikeWrites` `TestBulkOverlapIsRefusedUnlessReplace` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| GC-1 | PARTIAL | retained scenarios; requalification pending | `TestCollectTransferredWithoutStagedBytesDoesNotCommit` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| COLD-1 | PARTIAL | retained scenarios; requalification pending | `TestAutomaticDurableCompactionAfterInsertions` `TestCausalHTTPCompactionAndRetiredRestart` `TestColdFoldHeatPreemptsAndLostReleaseResumes` `TestColdFoldRecoversEveryMessageCut` `TestColdFoldSingleWriterAtTransferBoundaries` `TestDurableColdFoldAllowsAnotherGrowthCycle` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| COLD-2 | PARTIAL | retained scenarios; requalification pending | `TestCOLD2_CoolMeterMeasuresRateNotSilence` `TestCOLD2_FoldRespectsTheItemBound` `TestCOLD2_HeatDuringLastPieceCompletesFold` `TestCOLD2_HeatUnderBudgetStillFolds` `TestCOLD2_SurvivorFractionBoundary` `TestCOLD2_TepidClusterStillCompacts` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| REPL-1 | PARTIAL | retained scenarios; requalification pending | `TestREPL1_ReplicaSetOnTheRoutingView` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| REPL-3 | PARTIAL | retained scenarios; requalification pending | `TestREPL3_ReplicateSyncsShadowCopies` `TestREPL3_WriteWaitsForOneMember` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| REPL-4 | PARTIAL | retained scenarios; requalification pending | `TestREPL4_FallbackWriteRepairAndConvergence` `TestREPL4_TwoReplicasRepairConvergeInEitherOrder` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| GOS-1 | PARTIAL | retained scenarios; requalification pending | `TestGOS1_BucketGossipCrossesNetworkWithinTrieDepth` `TestGOS1_EveryRoundContactsCloserToEveryTarget` `TestGOS1_RealJoinsConvergeByBucketGossip` `TestGossipRotationCoversEveryMember` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| SUM-2 | PARTIAL | retained scenarios; requalification pending | `TestSUM2_BoundedPollRotatesOverEveryHost` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| PREFIX-1 | PARTIAL | retained scenarios; requalification pending | `TestPREFIX1_DescendantsStayInPrefixRegion` `TestPREFIX1_ScopedPrefixReadsMatchAskingEveryone` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| JOIN-1 | PARTIAL | retained scenarios; requalification pending | `TestJOIN1_HintedJoinsKeepCellsWithinFactorTwo` `TestJOIN1_RecentHintsForgetJoinedAndExpired` `TestJOIN1_StaleViewHintsKeepCellsWithinFactorTwo` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| NET-2 | PARTIAL | retained scenarios; requalification pending | `TestHTTP3OneConnectionCarriesManyConcurrentRequests` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| NET-1 | PARTIAL | retained scenarios; requalification pending | `TestInstallFillsTheTransportHooks` `TestMeshCallsHTTPSPeersOverHTTP3` `TestMeshFallsBackToTCPWithoutHTTP3` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| CAP-2 | PARTIAL | retained scenarios; requalification pending | `TestCAP2_LocalRetryAfterAbortedCutoverSpendsOneToken` `TestCAP2_WriteRateCapsAppliedWrites` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| STORE-1 | PARTIAL | retained scenarios; requalification pending | `TestMVCCViewDoesNotBlockUpdates` `TestSnapshotAtomicMultiKeyConsistency` `TestSnapshotPointInTimeIsolation` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| STORE-2 | PARTIAL | retained scenarios; requalification pending | `TestApplyRecordAdmissionCancellationAndReplay` `TestWriteAdmissionCapacityFailureReleasesBudgetAndReopensReplay` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| XFER-LOT-1 | PARTIAL | retained scenarios; requalification pending | `TestAbortCausalRefusesAfterEmit` `TestCutoverWaitWakesOnEndCutoverAndRespectsContext` `TestGranularHandoffResumesFrozenAndLostACKWithoutOverwritingLiveWrites` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| WRITE-HINT-1 | PARTIAL | retained scenarios; requalification pending | `TestEntryWriteFollowsAppliedByHint` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| SUM-3 | PARTIAL | retained scenarios; requalification pending | `TestSummaryOldContributionPausedBeforeLockCannotOverwriteNewHolder` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| SUM-4 | PARTIAL | pure/kernel and retained scenarios | `TestJoinAfterBulkMovesItsZones` `TestRemoteCessionDoesNotRefoldUnchangedLocalData` `TestRootTotalReadsOneVersionWhileCollectionDeletesHandedRows` `TestZoneSumsMatchTheStore` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| AUTO-3 | PARTIAL | retained scenarios; requalification pending | `TestHoldForTransfersFollowsStepsNotTotalDuration` `TestLastTransferStepCountsOnlyCommitsThatWrite` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| SCALE-1 | PARTIAL | retained scenarios; requalification pending | `TestSCALE1_DonorNearTheTargetDoesNotLandIt` `TestSCALE1_OneScaleUpInFlightPerVNode` | Existence is checked; complete current suite and changed-path results remain to be recorded |
| CRDT-1 | PARTIAL | pure/kernel and retained scenarios | `TestMembershipConvergesWithoutHandoffHistory` `TestMembershipRejectsConflictsAtomically` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| CRDT-3 | PARTIAL | pure/kernel and retained scenarios | `TestMembershipConcurrentPublication` `TestMembershipDetachedViewsAndXORRouting` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| AUTH-2 | PARTIAL | pure/kernel and retained scenarios | `TestLocalPermissionsCoalesceAndOverflow` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| KNOW-FAST | PARTIAL | pure/kernel and retained scenarios | `TestMembershipWireScheduleNeverWaitsAndClosesFlights` | See target evidence map; no complete current disk/HTTP proof or latency bound |
| KNOW-LAZY | PARTIAL | pure/kernel and retained scenarios | `TestMembershipWireLostReplyAndReceiverRestart` | See target evidence map; no complete current disk/HTTP proof or latency bound |

## Explicit outstanding obligations

- New ticket storage transactions must pass durable cut/reopen, replay after
  return, first-fence cancellation and old-collector scenarios.
- Fresh reads must require actual regional coverage and every mandatory referral,
  including initial hinted failures that become mandatory later. JSON transport
  must retain coverage/referrals; in-process pointer passing is insufficient.
- The complete current unit, race and behavioral integration suites must pass
  before reporting the replacement delivered. A model or helper test cannot
  replace these checks.
- The 64-peer membership schedule checks compact routing convergence. Actual
  64-disk transfer/fault schedules are separate and must identify their binary,
  seed, faults and assertions.
- No historical AWS throughput, freeze distribution or cost figure is assigned
  to the new runtime. No new AWS run is authorized by this map.

Reproduction and model bounds are in [spec/handoff](../../spec/handoff/README.md).
The [failure model](failure-model.md) retains honest peers, stable storage
incarnations, durable counters and no automatic takeover of lost owning disks.
