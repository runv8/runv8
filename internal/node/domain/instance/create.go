package instance

// CreateRequestMatches checks the recorded request of a Create sequence.
// Reusing a sequence requires both the same work and the same task ID.
func CreateRequestMatches(recordedFingerprint, fingerprint, recordedTaskID, taskID string) bool {
	return recordedFingerprint == fingerprint && recordedTaskID == taskID
}

// AppCreateSucceeded reports whether a retry can observe a successful Create
// in a record whose earlier call has finished with no error.
func AppCreateSucceeded(settlement Settlement) bool {
	return settlement == Prepared || settlement == Live
}

// CreateProgress holds the local conditions for publishing an app Create.
// The current instance and the Host gate are checked in the same hold by
// the state owner, only if these conditions allow the Create to advance.
type CreateProgress struct {
	OwnerValid, ManagerOpen, Aborted bool
	End                              EndMode
}

func (p CreateProgress) MayAdvance() bool {
	return p.OwnerValid && p.ManagerOpen && !p.Aborted && p.End == NoEnd
}

type CreateFailure uint8

const (
	CreateUnexplained CreateFailure = iota
	CreateOwnerUnavailable
	CreateManagerUnavailable
	CreateEndRequested
	CreateHostLost
)

// Failure selects the cause once a Create cannot complete or keep waiting.
func (p CreateProgress) Failure(settlement Settlement) CreateFailure {
	switch {
	case !p.OwnerValid:
		return CreateOwnerUnavailable
	case !p.ManagerOpen:
		return CreateManagerUnavailable
	case p.End != NoEnd:
		return CreateEndRequested
	case settlement == Prepared:
		return CreateHostLost
	default:
		return CreateUnexplained
	}
}
