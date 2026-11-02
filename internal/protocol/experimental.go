package protocol

// W1 skeleton refine/merge is not live control. The mesh stays correct while
// these return ErrNotWired. Autoscale must not call them.

func PlanSkeletonRefine(in HotInput) (TopologyPlan, error) {
	_ = in
	return TopologyPlan{Reason: ReasonSkeletonRefine}, ErrNotWired
}

func PlanSkeletonMerge(in HotInput) (TopologyPlan, error) {
	_ = in
	return TopologyPlan{Reason: ReasonSkeletonMerge}, ErrNotWired
}
