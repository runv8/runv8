package diaglog

import (
	"os"
	"os/signal"
	"syscall"
)

// CatchSIGPIPE makes a write to a closed stderr or stdout return EPIPE
// instead of ending the process: losing the log reader must not end the
// process. The handler is a
// notification on a buffered channel that nobody reads; unlike SIG_IGN it is
// not inherited across exec.
func CatchSIGPIPE() {
	signal.Notify(make(chan os.Signal, 1), syscall.SIGPIPE)
}
