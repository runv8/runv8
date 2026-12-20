//go:build linux && amd64

package supervisor

import (
	"bytes"
	"encoding/json"
	"sort"
)

// copiedRecord returns a deep copy of process, so that no caller shares the
// table's pointers.
func copiedRecord(process ProcessRecord) ProcessRecord {
	if process.CgroupIdentity != nil {
		identity := *process.CgroupIdentity
		identity.Handle = bytes.Clone(identity.Handle)
		process.CgroupIdentity = &identity
	}
	if process.ExitProof != nil {
		proof := *process.ExitProof
		process.ExitProof = &proof
	}
	return process
}

// putRecord stores a copy of process as the record of its SpawnID.
func (s *Supervisor) putRecord(process ProcessRecord) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	s.state.records[process.SpawnID] = copiedRecord(process)
}

// getRecord returns a copy of the record of spawnID, or ErrNotFound.
func (s *Supervisor) getRecord(spawnID string) (ProcessRecord, error) {
	s.state.mu.Lock()
	stored, ok := s.state.records[spawnID]
	s.state.mu.Unlock()
	if !ok {
		return ProcessRecord{}, ErrNotFound
	}
	return copiedRecord(stored), nil
}

// removeRecord forgets the record of spawnID; an absent one is no error.
func (s *Supervisor) removeRecord(spawnID string) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	delete(s.state.records, spawnID)
}

// Process returns a copy of the record of spawnID, or ErrNotFound when
// the supervisor holds none. It establishes no live process authority.
func (s *Supervisor) Process(spawnID string) (ProcessRecord, error) {
	if s == nil || s.state == nil {
		return ProcessRecord{}, ErrInvalidConfig
	}
	return s.getRecord(spawnID)
}

// Processes returns copies of the records of role and subject, sorted by
// spawn ID. Any record of the table that is not well formed fails the whole
// answer with ErrCorrupt.
func (s *Supervisor) Processes(role Role, subject string) ([]ProcessRecord, error) {
	if s == nil || s.state == nil {
		return nil, ErrInvalidConfig
	}
	s.state.mu.Lock()
	var stored []ProcessRecord
	for spawnID, process := range s.state.records {
		if spawnID != process.SpawnID || process.Validate() != nil {
			s.state.mu.Unlock()
			return nil, ErrCorrupt
		}
		if process.Role == role && process.SubjectID == subject {
			stored = append(stored, process)
		}
	}
	s.state.mu.Unlock()
	processes := make([]ProcessRecord, 0, len(stored))
	for _, process := range stored {
		processes = append(processes, copiedRecord(process))
	}
	sort.Slice(processes, func(i, j int) bool { return processes[i].SpawnID < processes[j].SpawnID })
	return processes, nil
}

// DumpRecords gives every record by name, supervisor-process.<spawn ID>.json
// -> its JSON object, under the table's lock. It is for the Manager's
// diagnostic dump only.
func (s *Supervisor) DumpRecords() map[string][]byte {
	if s == nil || s.state == nil {
		return nil
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	out := make(map[string][]byte, len(s.state.records))
	for spawnID, process := range s.state.records {
		if data, err := json.Marshal(process); err == nil {
			out[ProcessRecordKind+"."+spawnID+".json"] = data
		}
	}
	return out
}
