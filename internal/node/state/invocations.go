package state

type invokeCorrelationState string

const (
	InvokeIssued         invokeCorrelationState = "issued"
	InvokeOutcomeUnknown invokeCorrelationState = "outcome_unknown"
)

type InvokeCorrelation struct {
	Sequence uint64                 `json:"sequence"`
	State    invokeCorrelationState `json:"state"`
}

// InvokeCorrelations holds the unresolved calls of one instance. The caller
// holds the instance's state lock while inspecting or changing the list.
type InvokeCorrelations []InvokeCorrelation

func (calls InvokeCorrelations) Index(sequence uint64) int {
	if sequence == 0 {
		return -1
	}
	for index := range calls {
		if calls[index].Sequence == sequence {
			return index
		}
	}
	return -1
}

// Retire removes a resolved call, returning its sequence for the recorded
// disposition. The backing array is released when no unresolved calls remain.
func (calls *InvokeCorrelations) Retire(index int) (uint64, bool) {
	if index < 0 || index >= len(*calls) {
		return 0, false
	}
	rows := *calls
	sequence := rows[index].Sequence
	copy(rows[index:], rows[index+1:])
	rows = rows[:len(rows)-1]
	if len(rows) == 0 {
		rows = nil
	}
	*calls = rows
	return sequence, true
}

// SettleTerminal drops calls whose outcomes can no longer be learned. A
// recorded outcome is preserved when there are no unresolved calls.
func (calls *InvokeCorrelations) SettleTerminal(status *string) {
	if len(*calls) > 0 {
		*status = "unknown"
	}
	*calls = nil
}
