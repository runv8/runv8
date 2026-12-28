// Package childtest runs a panicking case in a child process and judges how
// the process ends. It is used by tests only.
//
// A case panics on purpose while it holds a lock of the code under test, and a
// deferred step of that code takes the same lock again. Whatever the guard
// against that is, the process must end, promptly and by itself: a child that
// hangs, or that returns normally, fails. A child that ends with Go's panic
// (exit status 2) must show exactly one panic, with the frame the case expects
// in its stack. A child killed by SIGKILL passes only where the guard is a kill.
package childtest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Case is one panic. Frame is a function name that must appear in the stack of
// the panic: the product code that holds the lock. It is required.
type Case struct {
	Run   func()
	Frame string
}

// Timeout bounds one child.
const Timeout = 20 * time.Second

const returnedStatus = 3

// Child runs the case named by the environment variable env, if it is set, and
// never returns then: call it first in the test function. A case that returns
// without a panic ends the child with a status of its own.
func Child(env string, cases map[string]Case) {
	name := os.Getenv(env)
	if name == "" {
		return
	}
	c, ok := cases[name]
	if !ok {
		fmt.Fprintf(os.Stderr, "childtest: unknown case %q\n", name)
		os.Exit(4)
	}
	// A goroutine of its own: the test runner recovers a panic of the test's
	// goroutine and raises it again, which would print a second panic.
	go func() {
		c.Run()
		fmt.Fprintln(os.Stderr, "childtest: the case returned without a panic")
		os.Exit(returnedStatus)
	}()
	select {}
}

// Run judges every case in a child process that runs the calling test again
// with env set. allowKill accepts a child killed by SIGKILL as well as one that
// ends with Go's panic.
func Run(t *testing.T, env string, cases map[string]Case, allowKill bool) {
	top, _, _ := strings.Cut(t.Name(), "/")
	names := make([]string, 0, len(cases))
	for name := range cases {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		c := cases[name]
		t.Run(name, func(t *testing.T) {
			if c.Frame == "" {
				// A case that names no frame passes on any panic, a failed setup included.
				t.Fatalf("case %q names no Frame", name)
			}
			// The child ends by the panic and removes nothing it made, so its
			// temporary files go to a directory that is removed here. The name is
			// short, not t.TempDir's: the paths of the child's Unix sockets start
			// with it, and they have a low limit.
			temporary, err := os.MkdirTemp("", "ct")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.RemoveAll(temporary); err != nil {
					t.Errorf("remove the child's temporary files: %v", err)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), Timeout)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(top)+"$")
			cmd.Env = append(os.Environ(), env+"="+name, "TMPDIR="+temporary)
			started := time.Now()
			output, err := cmd.CombinedOutput()
			elapsed := time.Since(started)
			switch outcome := classify(ctx, err); outcome {
			case "hung":
				t.Logf("RESULT %s hung", name)
				t.Fatalf("hung: the process was still alive after %v:\n%s", Timeout, output)
			case "returned":
				t.Logf("RESULT %s returned", name)
				t.Fatalf("the case returned without a panic:\n%s", output)
			case "killed":
				t.Logf("RESULT %s killed %v", name, elapsed)
				if !allowKill {
					t.Fatalf("killed by SIGKILL, but this guard ends the process with Go's panic:\n%s", output)
				}
			case "panic":
				t.Logf("RESULT %s panic %v", name, elapsed)
				if message := judgePanic(string(output), c.Frame); message != "" {
					t.Fatalf("%s:\n%s", message, output)
				}
			default:
				t.Fatalf("unexpected end of the child (%s): %v\n%s", outcome, err, output)
			}
		})
	}
}

func classify(ctx context.Context, err error) string {
	if ctx.Err() != nil {
		return "hung"
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return fmt.Sprintf("no exit error: %v", err)
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	switch {
	case ok && status.Signaled() && status.Signal() == syscall.SIGKILL:
		return "killed"
	case exit.ExitCode() == returnedStatus:
		return "returned"
	case exit.ExitCode() == 2:
		return "panic"
	}
	return fmt.Sprintf("exit %v", exit)
}

// judgePanic checks the output of a child that ended with Go's panic: one panic
// only, in the stack of the expected frame. It returns "" when all is well.
func judgePanic(output, frame string) string {
	panics := 0
	for _, line := range strings.Split(output, "\n") {
		switch {
		case strings.HasPrefix(line, "panic: "):
			panics++
		case strings.HasPrefix(line, "\tpanic: "):
			return "a second panic followed the first (a deferred step panicked while the first unwound)"
		}
	}
	if panics != 1 {
		return fmt.Sprintf("want exactly one panic, got %d", panics)
	}
	if !strings.Contains(output, frame) {
		return fmt.Sprintf("the stack has no frame %q", frame)
	}
	return ""
}
