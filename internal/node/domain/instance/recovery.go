package instance

// Causes of an instance's end, as recorded during its lifecycle.
const (
	EndCauseAborted       = "create_aborted"
	EndCauseCreateFailed  = "create_failed"
	EndCauseCreateRefused = "create_refused"
	EndCauseDeleted       = "deleted"
	EndCauseOwnerLost     = "task_service_lost"
	EndCauseStartFailed   = "start_failed"
	EndCauseStopped       = "stopped"
	EndCauseFrontLost     = "front_lost"
)

type ReceiptDisposition uint8

const (
	ReceiptAccept ReceiptDisposition = iota
	ReceiptStale
	ReceiptImpossible
)

// ClassifyReceipt applies after checking the reporting Host and the retained
// instance. A reservation still in a creation phase cannot hold a receipt.
func ClassifyReceipt(phase Settlement) ReceiptDisposition {
	if phase >= Settled {
		return ReceiptStale
	}
	switch phase {
	case Open, Preparing, Prepared:
		return ReceiptImpossible
	default:
		return ReceiptAccept
	}
}

// ReceiptExit generally follows the proven exit. Before initialization the
// reason for releasing the instance instead determines the outcome.
func ReceiptExit(code int32, message string, beforeInitialize bool, cause string) (int32, string) {
	if code < 0 {
		code, message = 1, "invalid_destroy_ack"
	}
	if beforeInitialize {
		switch cause {
		case EndCauseCreateFailed, EndCauseAborted, EndCauseStartFailed:
			return 1, "released before it ran: " + cause
		case EndCauseDeleted, EndCauseOwnerLost:
			return 0, "released before it ran: " + cause
		}
	}
	return code, message
}

// UnadmittedExit determines what to report when no Host admitted the task.
func UnadmittedExit(cause string, want EndMode, terminatedStatus, killedStatus int32) (int32, string) {
	message := "released before it was admitted: " + cause
	switch cause {
	case EndCauseDeleted, EndCauseOwnerLost:
		return 0, message
	case EndCauseStopped:
		if want == Kill {
			return killedStatus, message
		}
		return terminatedStatus, message
	case EndCauseFrontLost:
		return killedStatus, message
	default:
		return 1, message
	}
}
