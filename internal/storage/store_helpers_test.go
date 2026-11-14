package storage

// Single-zone forms of the batch calls, for the tests.

func (s *Store) StageZone(operation, source string, snapshot Snapshot) error {
	return s.StageZones(operation, source, []Snapshot{snapshot})
}

func (s *Store) Certify(transaction, source string, seal ZoneSeal) (Receipt, error) {
	receipts, err := s.CertifyBatch(transaction, source, []ZoneSeal{seal})
	if err != nil {
		return Receipt{}, err
	}
	return receipts[0], nil
}

func emitAllZoneTransfers(s *Store, operation string) error {
	transfer, ok, err := s.LoadCausalTransfer(operation)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotReady
	}
	for _, st := range transfer.Zones {
		if st.Transferred {
			continue
		}
		if _, err := s.EmitZoneTransfer(operation, st.Zone); err != nil {
			return err
		}
	}
	return nil
}
