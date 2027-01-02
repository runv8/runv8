package hosts

type LaunchPhase uint8

const (
	LaunchIntent LaunchPhase = iota + 1
	LaunchAttested
)

// RetirementEvidence is what is known about the resources of a dedicated Host.
type RetirementEvidence struct {
	PIDExited        bool
	LeafGone         bool
	InvocationAbsent bool
	UnitAbsent       bool
}

// ProvesEnded requires the generation's lock to have been seen free before
// these facts were observed. An intent never reached a process.
func (e RetirementEvidence) ProvesEnded(phase LaunchPhase) bool {
	switch phase {
	case LaunchIntent:
		return e.UnitAbsent && e.LeafGone
	case LaunchAttested:
		return e.PIDExited && e.LeafGone && e.InvocationAbsent && e.UnitAbsent
	}
	return false
}
