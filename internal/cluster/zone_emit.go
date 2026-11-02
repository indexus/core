package cluster

func emitAllZoneTransfers(s *DataStore, operation string) error {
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
