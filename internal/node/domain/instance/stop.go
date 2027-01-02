package instance

import "time"

// Settlement tracks an instance from reservation through release and finalization.
type Settlement uint8

const (
	Open Settlement = iota
	Preparing
	Prepared
	Live
	Ending
	Ended
	Settled
	Finalized
)

func (s Settlement) String() string {
	switch s {
	case Open:
		return "open"
	case Preparing:
		return "preparing"
	case Prepared:
		return "prepared"
	case Live:
		return "live"
	case Ending:
		return "ending"
	case Ended:
		return "ended"
	case Settled:
		return "settled"
	case Finalized:
		return "finalized"
	}
	return ""
}

type EndMode uint8

const (
	NoEnd EndMode = iota
	Terminate
	Kill
)

func (m EndMode) String() string {
	switch m {
	case Terminate:
		return "term"
	case Kill:
		return "kill"
	}
	return ""
}

// SettlementState contains the facts that select the next settlement action.
// The caller captures it and applies the action within the same hold.
type SettlementState struct {
	Phase                                                     Settlement
	Want, Accepted                                            EndMode
	EndBy, RetryAt                                            time.Time
	HostAvailable, HostInDoubt                                bool
	ControlPending, HasPrepare, HasReceipt, InitializePending bool
	FinalizeRequested, FinalizeFailed                         bool
	InvokesPending                                            bool
}

type SettlementAction uint8

const (
	Wait SettlementAction = iota
	Finalize
	Refuse
	Prepare
	BeginEnd
	CommitReceipt
	EscalateEnd
	MarkHostInDoubt
	SendEnd
	SendForget
)

// Next selects the first matching action. It reads exitConfirmed only for a
// held receipt that reaches the commit row. Prepare also requires a live
// Create context, which the caller checks only when Prepare is selected.
func (s SettlementState) Next(now time.Time, exitConfirmed func() bool) SettlementAction {
	endingOrEnded := s.Phase == Ending || s.Phase == Ended
	switch {
	case s.Phase == Settled && s.FinalizeRequested && !s.FinalizeFailed:
		return Finalize
	// Nothing has been admitted. A preparing instance with a closed gate
	// instead waits for the Host exit evidence.
	case (s.Phase == Open || s.Phase == Preparing && s.HostAvailable) && !s.ControlPending &&
		(s.Want != NoEnd || !s.EndBy.IsZero() && !now.Before(s.EndBy)):
		return Refuse
	case s.Phase == Preparing && !s.ControlPending && s.Want == NoEnd && s.HasPrepare &&
		(s.EndBy.IsZero() || now.Before(s.EndBy)) && !now.Before(s.RetryAt) && s.HostAvailable:
		return Prepare
	case s.Want != NoEnd && (s.Phase == Prepared || s.Phase == Live):
		return BeginEnd
	case s.HasReceipt && !exitConfirmed() && !s.InvokesPending && endingOrEnded:
		return CommitReceipt
	case endingOrEnded && !s.EndBy.IsZero() && !now.Before(s.EndBy) && !s.HostInDoubt:
		if !s.HasReceipt && s.Want == Terminate {
			return EscalateEnd
		}
		return MarkHostInDoubt
	case s.Phase == Ending && !s.HasReceipt && s.Want != NoEnd && !s.ControlPending &&
		s.Accepted < s.Want && !now.Before(s.RetryAt) && s.HostAvailable:
		return SendEnd
	case s.Phase == Ended && !s.ControlPending && !s.InitializePending && !now.Before(s.RetryAt) && s.HostAvailable:
		return SendForget
	}
	return Wait
}

// NextWake picks the earliest pending deadline the settlement loop can use.
func (s SettlementState) NextWake(now time.Time) time.Time {
	var at time.Time
	var waitsRetry bool
	switch {
	case s.Phase == Preparing && !s.ControlPending && s.Want == NoEnd:
		waitsRetry = true
	case s.Phase == Ending || s.Phase == Ended:
		waitsRetry = !s.ControlPending && (s.Phase == Ended || !s.HasReceipt)
	default:
		return at
	}
	if s.EndBy.After(now) {
		at = s.EndBy
	}
	if waitsRetry && s.RetryAt.After(now) && (at.IsZero() || s.RetryAt.Before(at)) {
		at = s.RetryAt
	}
	return at
}

// StrongerEnd preserves a request to kill when a later stop requests termination.
func StrongerEnd(current, requested EndMode) EndMode {
	return max(current, requested)
}

// ReceiptModeAllowed compares a termination receipt with the strongest End
// known to be written or still being applied.
func ReceiptModeAllowed(receipt, written, pending EndMode) bool {
	return receipt <= max(written, pending)
}

type Execution uint8

const (
	UnknownExecution Execution = iota
	WithoutExecution
	IdleExecution
	Initialization
	Invocation
)

// ReceiptFitsInitialization checks whether a receipt names an execution the
// instance could have reached. Invocation requires a published Start.
func ReceiptFitsInitialization(execution Execution, mayHaveEntered, acknowledged, published bool) bool {
	initialized := acknowledged || published
	entered := mayHaveEntered || initialized
	switch execution {
	case WithoutExecution:
		return !initialized
	case IdleExecution:
		return entered
	case Initialization:
		return entered && !initialized
	case Invocation:
		return published
	}
	return false
}
