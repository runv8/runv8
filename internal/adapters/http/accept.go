package podfront

import (
	"errors"
	"net"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
)

// acceptReportInterval is the least time between two records of one Front's
// failed accepts.
const acceptReportInterval = time.Minute

// reportingListener has the accepts that fail for want of a file descriptor
// recorded. net/http retries them, so the Front stays up, and only the record
// tells why it does not answer. It changes nothing of what Accept returns.
// Serve's goroutine alone calls Accept.
type reportingListener struct {
	net.Listener
	runs     *rolerun.Runner
	identity rolerun.Identity
	every    time.Duration
	last     time.Time // of the last record the log queued
	failed   int64     // since then
}

func (l *reportingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) {
		l.report(err)
	}
	return conn, err
}

func (l *reportingListener) report(err error) {
	l.failed++
	now := time.Now()
	if !l.last.IsZero() && now.Sub(l.last) < l.every {
		return
	}
	// A record the log's limits drop leaves the count to the next failure.
	if l.runs.FrontAcceptFailed(l.identity, err, l.failed) {
		l.last, l.failed = now, 0
	}
}
