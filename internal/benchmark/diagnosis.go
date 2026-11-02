package benchmark

// Diagnose preserves safety failures; slower success cannot erase a fast-run bug.
func Diagnose(fast, slow Result) string {
	if fast.DatasetSHA256 != slow.DatasetSHA256 {
		return "invalid_replay: dataset mismatch"
	}
	if fast.Classification == "bug" || slow.Classification == "bug" {
		return "bug: safety violation or unexpected error; preserve both traces"
	}
	if slow.Classification == "pass" {
		return "rate_sensitive: consistent with overload, not proof of no timing bug"
	}
	if slow.Classification == "inconclusive" {
		return "inconclusive: recovery remains unavailable at lower rate"
	}
	if fast.Rejected > 0 && slow.Rejected > 0 {
		return "persistent_pressure: inspect disk, atomic hotspot and generator queue"
	}
	return "inconclusive: inspect liveness and unavailable authority; do not infer saturation"
}
