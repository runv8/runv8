package instance

// StartAdmission describes the instance after its Create, before Initialize.
type StartAdmission struct {
	StartClosed     bool
	Prepared        bool
	CreatePublished bool
	Created         bool
	EndRequested    bool
	Finalized       bool
}

func (a StartAdmission) AllowsInitialize() bool {
	return !a.StartClosed && a.Prepared && a.CreatePublished && a.Created && !a.EndRequested && !a.Finalized
}

type StartDecision uint8

const (
	StartDone StartDecision = iota
	StartWait
	StartPublish
)

// DecideStart determines whether a current, eligible instance can publish
// its start. A still-outstanding Initialize takes precedence over success.
func DecideStart(eligible, pending, initialized bool) StartDecision {
	switch {
	case eligible && pending:
		return StartWait
	case eligible && initialized:
		return StartPublish
	default:
		return StartDone
	}
}

// InitializeWorkerFits checks the reported worker against the known Host
// worker count and any assignment already observed for this instance.
func InitializeWorkerFits(reported, workerCount, assignedWorker uint16, assigned bool) bool {
	return (workerCount == 0 || reported < workerCount) && (!assigned || reported == assignedWorker)
}

// InitializeRejection describes what the execution host reported.
type InitializeRejection uint8

const (
	InitializeUnrecognized InitializeRejection = iota
	InitializeExecutionFailed
	InitializeConfigurationRefused
	InitializeDeadlineExceeded
	InitializeBusy
	InitializeTaskKilled
	InitializeTaskTerminating
	InitializeTaskMissing
)

// InitializeFailure describes what a failed Initialize establishes.
type InitializeFailure uint8

const (
	// InitializeHostFailure leaves the outcome unknown.
	InitializeHostFailure InitializeFailure = iota
	// InitializeModuleFailure covers execution and configuration failures.
	InitializeModuleFailure
	InitializeDeadline
	// InitializeCapacity means the Host refused Initialize before entry.
	InitializeCapacity
	InitializeLifecycle
	InitializeNotWritten
)

// ClassifyInitializeRejection checks whether the reported reason can carry
// a receipt and whether it fits the instance's current lifecycle.
func ClassifyInitializeRejection(reason InitializeRejection, receipt, ending bool) InitializeFailure {
	switch reason {
	case InitializeExecutionFailed:
		if receipt {
			return InitializeModuleFailure
		}
	case InitializeConfigurationRefused:
		if !receipt {
			return InitializeModuleFailure
		}
	case InitializeDeadlineExceeded:
		return InitializeDeadline
	case InitializeBusy:
		if !receipt {
			return InitializeCapacity
		}
	case InitializeTaskKilled:
		return InitializeLifecycle
	case InitializeTaskTerminating:
		if !receipt {
			return InitializeLifecycle
		}
	case InitializeTaskMissing:
		if !receipt && ending {
			return InitializeLifecycle
		}
	}
	return InitializeHostFailure
}
