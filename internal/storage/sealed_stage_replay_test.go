package storage

import (
	"errors"
	"github.com/indexus/go-indexus-core/internal/tree"
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
)

func TestSealedStageRejectsNonEquivalentReplaysBeforeInstall(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, change := range []string{"records", "receipts", "sequence", "source"} {
			t.Run(map[bool]string{false: "live", true: "reopened"}[restart]+"/"+change, func(t *testing.T) {
				target, snaps, proofs := frozenZoneTransaction(t)
				if err := target.StageZones("op", "D", snaps); err != nil {
					t.Fatal(err)
				}
				if restart {
					path := target.path
					if err := target.Close(); err != nil {
						t.Fatal(err)
					}
					var err error
					target, err = OpenWithOptions(path, "J", "test", 1<<26, Options{NoSync: true})
					if err != nil {
						t.Fatal(err)
					}
					defer target.Close()
				}
				altered := snaps[0]
				altered.Records = append([]Record(nil), altered.Records...)
				altered.Requests = append([]RequestReceipt(nil), altered.Requests...)
				source := "D"
				switch change {
				case "records":
					altered.Records[0].Metrics = []float64{99}
				case "receipts":
					altered.Requests[0].RequestID = "replaced-receipt"
				case "sequence":
					altered.Seq++
				case "source":
					source = "different-source"
				}
				// The counterexample must be a well-formed snapshot: rejection must
				// protect the original seal, not merely reject an invalid payload.
				if _, err := altered.Seal(); err != nil {
					t.Fatalf("invalid adversarial fixture: %v", err)
				}
				if err := target.StageZone("op", source, altered); !errors.Is(err, ErrConflict) {
					t.Fatalf("changed %s accepted after sealing and before installation: %v", change, err)
				}
				if err := target.InstallZones("op", proofs); err != nil {
					t.Fatalf("rejected replay poisoned original install: %v", err)
				}
				got, err := target.Snapshot(snaps[0].Zone)
				if err != nil {
					t.Fatal(err)
				}
				a, _ := got.Seal()
				b, _ := snaps[0].Seal()
				if a != b {
					t.Fatal("replay changed data or receipt ledger")
				}
			})
		}
	}
}

func TestConflictingSealedReplayRollsBackNewSiblingInSameBatch(t *testing.T) {
	target, snaps, _ := frozenZoneTransaction(t)
	if err := target.StageZone("op", "D", snaps[1]); err != nil {
		t.Fatal(err)
	}
	before, err := target.CausalState()
	if err != nil {
		t.Fatal(err)
	}
	changed := snaps[1]
	changed.Records = append([]Record(nil), changed.Records...)
	changed.Records[0].Metrics = []float64{99}
	if err := target.StageZones("op", "D", []Snapshot{snaps[0], changed}); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting final snapshot accepted: %v", err)
	}
	if _, err := stagedProgress(target, "op", snaps[0].Zone); !errors.Is(err, ErrNotReady) {
		t.Fatalf("failed batch retained new sibling: %v", err)
	}
	after, err := target.CausalState()
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("failed replay changed control state")
	}
	seal, _ := snaps[1].Seal()
	if _, err := target.Certify("op", "D", seal); err != nil {
		t.Fatalf("failed replay changed original bytes: %v", err)
	}
}

func TestFinalStageCannotRegressUnsealedMirrorProgress(t *testing.T) {
	target, snaps, _ := frozenZoneTransaction(t)
	if _, err := target.Prepare("op", "D", snaps); err != nil {
		t.Fatal(err)
	}
	stale := Snapshot{Zone: snaps[0].Zone}
	if err := target.StageZone("op", "D", stale); !errors.Is(err, ErrSequence) {
		t.Fatalf("final stage discarded a newer warm snapshot: %v", err)
	}
	original, _ := snaps[0].Seal()
	if _, err := target.Certify("op", "D", original); err != nil {
		t.Fatalf("rejection lost warm bytes: %v", err)
	}
}

func TestCaptureWithPlaceholderOperationAndInvalidTokenDoesNotPanic(t *testing.T) {
	target, snaps, _ := frozenZoneTransaction(t)
	if err := target.StageZone("op", "D", snaps[0]); err != nil {
		t.Fatal(err)
	}
	_, err := target.CaptureCausal("op", causal.Token{}, causal.Holder{VNode: "K", Host: "K", Storage: "disk-k"}, tree.Region{})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("placeholder reused for an unrelated outgoing transfer: %v", err)
	}
}

func TestFirstFrozenCopyMustMatchSourceProofBytes(t *testing.T) {
	for _, change := range []string{"records", "receipts", "receipt-digest"} {
		t.Run(change, func(t *testing.T) {
			target, snaps, proofs := frozenZoneTransaction(t)
			wrong := snaps[0]
			wrong.Records = append([]Record(nil), wrong.Records...)
			wrong.Requests = append([]RequestReceipt(nil), wrong.Requests...)
			if change == "records" {
				wrong.Records[0].Metrics = []float64{99}
			} else if change == "receipts" {
				wrong.Requests[0].RequestID = "different-receipt"
			} else {
				wrong.Requests[0].Digest[0] ^= 1
			}
			if err := target.StageZone("op", "D", wrong); err != nil {
				t.Fatal(err)
			}
			before, err := target.CausalState()
			if err != nil {
				t.Fatal(err)
			}
			if err := target.InstallZone("op", proofs[0]); !errors.Is(err, ErrSequence) {
				t.Fatalf("source proof accepted different %s at the same sequence: %v", change, err)
			}
			after, err := target.CausalState()
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatal("rejected proof changed authority or installation state")
			}
			got, err := target.Snapshot(snaps[0].Zone)
			if err != nil || len(got.Records) != 0 {
				t.Fatalf("failed proof installed data: %+v %v", got, err)
			}
			if err := target.StageZone("op", "D", wrong); err != nil {
				t.Fatalf("rejected install damaged the staged seal: %v", err)
			}
		})
	}
}
