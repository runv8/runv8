package supervisor

import "reflect"

// FailedStartRetiredEvidence confirms inactive resources of one exact failed
// spawn, which may never have issued a PID identity. It deliberately does not
// implement Evidence and cannot terminalize a task or supply an exit status.
// Only Supervisor confirmation creates a valid value; the record stays in the
// supervisor's in-memory table until ForgetFailedRetired succeeds.
type FailedStartRetiredEvidence struct {
	record ProcessRecord
	valid  bool
}

func (proof FailedStartRetiredEvidence) Matches(process ProcessRecord) bool {
	return proof.valid && reflect.DeepEqual(proof.record, process)
}
