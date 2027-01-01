package hostclient

import (
	"encoding/json"
	"fmt"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/logs/logbuf"
)

// LogLimits bound the console records the client holds for one task until
// the Manager takes them; a record past them is not passed on.
var LogLimits = logbuf.Limits{Lines: 256, Bytes: 256 << 10}

// LogAdmit decides whether the client holds a task's console records: only
// for a task the Manager has on this Host (ok); an error is the Host's
// violation and fails the connection.
type LogAdmit func(hostproto.TaskKey) (ok bool, err error)

// Logs is the Host's console records, held per task and apart from Events:
// the reader adds to it without waiting, so a flooding task neither slows
// the Host's other events nor takes another task's room. It holds records
// only for the tasks SetLogAdmit admits, so its size is those tasks times
// LogLimits.
func (c *Client) Logs() *logbuf.Buffer[hostproto.TaskKey] { return c.logs }

// SetLogAdmit sets the admission of tasks' records; until it is set, none is
// held.
func (c *Client) SetLogAdmit(admit LogAdmit) { c.logAdmit.Store(&admit) }

func (c *Client) admitLog(key hostproto.TaskKey) (bool, error) {
	admit := c.logAdmit.Load()
	if admit == nil {
		return false, nil
	}
	return (*admit)(key)
}

// deliverLog adds a validated Log event to its task's records. The Host
// sends them on the invoke connection only, so one reader sees each task's
// records in their order.
func (c *Client) deliverLog(s *stream, event hostproto.Event) error {
	if s != c.invoke {
		return fmt.Errorf("%w: Log event on the control connection", ErrProtocolViolation)
	}
	var payload hostproto.LogEventPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("%w: %v", ErrProtocolViolation, err)
	}
	_, err := c.logs.Push(logbuf.Item[hostproto.TaskKey]{Key: payload.Key, Stderr: payload.Level == hostproto.LogStderr, Seq: payload.Seq, Message: payload.Message})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrProtocolViolation, err)
	}
	return nil
}
