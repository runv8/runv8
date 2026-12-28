package diag

import "testing"

// Words that the Manager and the Host write must be in the vocabulary. The
// Host writes its records itself, so only this list tells the Go side of them.
func TestEmittedWordsAreInTheVocabulary(t *testing.T) {
	for _, record := range []Record{
		{Op: "start", Reason: "activation_bind"},
		{Op: "execute", Reason: "worker_panic"},
		{Op: "connection", Reason: "peer_disconnected"},
		{Op: "read", Reason: "unsupported_version"},
		{Op: "read", Reason: "invalid_request"},
	} {
		record.Level, record.Event = LevelWarn, EventManagerExit
		kept := record
		kept.Sanitize()
		if kept.Op != record.Op || kept.Reason != record.Reason {
			t.Errorf("op %q reason %q became op %q reason %q", record.Op, record.Reason, kept.Op, kept.Reason)
		}
	}
	for _, field := range []struct {
		key   Field
		value string
	}{
		{FieldStage, "start"},
		{FieldOption, "--dedicated"},
		{FieldOption, "--dedicated-host-user"},
	} {
		if !validValue(field.key, field.value) {
			t.Errorf("field %s value %q is written as invalid", fieldKeys[field.key], field.value)
		}
	}
}
