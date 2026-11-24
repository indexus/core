package causal

import (
	"maps"
	"slices"
)

// Clone detaches every mutable field while retaining canonical wire values.
// It copies facts only: neither validation nor authority installation occurs.
func (d TopologyDelta) Clone() TopologyDelta {
	d.Checkpoint = d.Checkpoint.Clone()
	d.Skipped = slices.Clone(d.Skipped)
	d.Intents = slices.Clone(d.Intents)
	for i := range d.Intents {
		v := &d.Intents[i]
		v.Dependencies = maps.Clone(v.Dependencies)
		v.Plan.Add = slices.Clone(v.Plan.Add)
		v.Plan.Remove = slices.Clone(v.Plan.Remove)
		v.Plan.Changes = slices.Clone(v.Plan.Changes)
	}
	d.Placements = slices.Clone(d.Placements)
	for i := range d.Placements {
		v := &d.Placements[i]
		v.Dependencies = maps.Clone(v.Dependencies)
		v.Proof = slices.Clone(v.Proof)
	}
	d.Activations = slices.Clone(d.Activations)
	for i := range d.Activations {
		d.Activations[i] = cloneRecord(d.Activations[i])
	}
	d.Certificates = slices.Clone(d.Certificates)
	for i := range d.Certificates {
		d.Certificates[i].Outputs = slices.Clone(d.Certificates[i].Outputs)
		d.Certificates[i].Additional = slices.Clone(d.Certificates[i].Additional)
	}
	d.ZoneTransfers = slices.Clone(d.ZoneTransfers)
	d.Retirements = slices.Clone(d.Retirements)
	for i := range d.Retirements {
		d.Retirements[i] = cloneRetirement(d.Retirements[i])
	}
	return d
}
