//go:build linux

package stdio

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/api"
)

// testFIFO is a FIFO in a private root.
func testFIFO(t *testing.T) Paths {
	t.Helper()
	root := filepath.Join(t.TempDir(), "root")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "out")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Fatal(err)
	}
	return Paths{Root: root, Stdout: path, Stderr: path}
}

func openReader(t *testing.T, path string) *os.File {
	t.Helper()
	reader, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	if err := reader.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return reader
}

func openSink(t *testing.T, paths Paths) *Sink {
	t.Helper()
	sink, err := Open(context.Background(), paths)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sink.Close() })
	return sink
}

func writeLine(t *testing.T, sink *Sink, level api.LogLevel, seq uint64, message string) {
	t.Helper()
	if err := sink.Write(LogEvent{Level: level, Seq: seq, Message: message}); err != nil {
		t.Fatal(err)
	}
}

// waitCounters waits until the sink's writer has got as far as done says.
func waitCounters(t *testing.T, sink *Sink, done func(Counters) bool) {
	t.Helper()
	limit := time.Now().Add(30 * time.Second)
	for !done(sink.QueueSnapshot().Counters) {
		if time.Now().After(limit) {
			t.Fatalf("counters = %+v", sink.QueueSnapshot().Counters)
		}
		time.Sleep(time.Millisecond)
	}
}

// finishAndRead ends the sink and returns what the reader still gets.
func finishAndRead(t *testing.T, sink *Sink, reader *os.File, last uint64) string {
	t.Helper()
	sink.Finish(time.Now().Add(10*time.Second), last, true)
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read the output to its end: %v (got %q)", err, content)
	}
	<-sink.Done()
	return string(content)
}

// The lines written while no reader has the output open stay in the FIFO, and
// the next reader gets them before the later ones.
func TestLinesWrittenWithoutAReaderReachTheNextOne(t *testing.T) {
	paths := testFIFO(t)
	reader := openReader(t, paths.Stdout)
	sink := openSink(t, paths)
	writeLine(t, sink, api.LogStdout, 1, "one")
	waitCounters(t, sink, func(c Counters) bool { return c.Written == 1 })
	held := make([]byte, 64)
	n, err := reader.Read(held)
	if got := string(held[:n]); got != "one\n" {
		t.Fatalf("output = %q (%v), want %q", got, err, "one\n")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	writeLine(t, sink, api.LogStdout, 2, "two")
	writeLine(t, sink, api.LogStderr, 3, "three")
	waitCounters(t, sink, func(c Counters) bool { return c.Written+c.DroppedUnavailable+c.RejectedUnavailable == 3 })
	again := openReader(t, paths.Stdout)
	writeLine(t, sink, api.LogStdout, 4, "four")
	if got, want := finishAndRead(t, sink, again, 4), "two\nthree\nfour\n"; got != want {
		t.Fatalf("output to the next reader = %q, want %q", got, want)
	}
}

// A reader that first opens the output after lines were written to it reads
// from the first one.
func TestLateReaderReadsFromTheFirstLine(t *testing.T) {
	paths := testFIFO(t)
	sink := openSink(t, paths)
	writeLine(t, sink, api.LogStdout, 1, "one")
	writeLine(t, sink, api.LogStdout, 2, "two")
	waitCounters(t, sink, func(c Counters) bool { return c.Written == 2 })
	reader := openReader(t, paths.Stdout)
	writeLine(t, sink, api.LogStdout, 3, "three")
	if got, want := finishAndRead(t, sink, reader, 3), "one\ntwo\nthree\n"; got != want {
		t.Fatalf("output = %q, want %q", got, want)
	}
}

// What the FIFO cannot take while it has no reader is counted: the lines the
// next reader gets and the reported counts add up to the lines written.
func TestLinesBeyondTheFIFOAreCounted(t *testing.T) {
	paths := testFIFO(t)
	sink := openSink(t, paths)
	// One page, so a few lines fill it. The FIFO keeps the size after this
	// reader has gone, as the sink holds it.
	const pageSize, setPipeSize, count = 4096, 1031, 20
	gone := openReader(t, paths.Stdout)
	size, _, errno := syscall.Syscall(syscall.SYS_FCNTL, gone.Fd(), setPipeSize, pageSize)
	if errno != 0 || size != pageSize {
		t.Skipf("the FIFO's capacity is %d (%v), not one page", size, errno)
	}
	if err := gone.Close(); err != nil {
		t.Fatal(err)
	}
	line := func(number int) string { return fmt.Sprintf("%02d %s", number, strings.Repeat("x", 1000)) }
	for number := 1; number <= count; number++ {
		writeLine(t, sink, api.LogStdout, uint64(number), line(number))
	}
	waitCounters(t, sink, func(c Counters) bool { return c.Written+c.DroppedWrite == count })

	reader := openReader(t, paths.Stdout)
	held := make([]byte, 2*pageSize)
	n, err := reader.Read(held)
	if err != nil {
		t.Fatal(err)
	}
	got := string(held[:n]) + finishAndRead(t, sink, reader, count)
	lines, dropped := 0, 0
	for _, text := range strings.Split(strings.TrimSuffix(got, "\n"), "\n") {
		if value, ok := strings.CutPrefix(text, "[runv8] dropped="); ok {
			number, err := strconv.Atoi(value)
			if err != nil {
				t.Fatalf("report %q: %v", text, err)
			}
			dropped += number
			continue
		}
		// The FIFO was never read while the lines were written, so it holds
		// the first ones.
		if lines++; text != line(lines) {
			t.Fatalf("line %d of the output is %.10q", lines, text)
		}
	}
	if lines == 0 || dropped == 0 || lines+dropped != count {
		t.Fatalf("%d lines and %d reported lost of %d written", lines, dropped, count)
	}
	if got := sink.Unwritten(); got != 0 {
		t.Fatalf("unwritten = %d, want 0", got)
	}
}

// The sink's end is the output's end: a reader that had it open gets what the
// FIFO still holds, then end of file.
func TestEndedSinkEndsTheOutput(t *testing.T) {
	for _, test := range []struct {
		name string
		end  func(*testing.T, *Sink)
	}{
		// The reader reads nothing until the sink has ended: the end does not
		// wait for it until the Finish deadline.
		{"finish", func(t *testing.T, s *Sink) {
			s.Finish(time.Now().Add(time.Minute), 1, true)
			select {
			case <-s.Done():
			case <-time.After(30 * time.Second):
				t.Fatal("the sink waits for a reader that does not read")
			}
		}},
		{"close", func(_ *testing.T, s *Sink) { _ = s.Close() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			paths := testFIFO(t)
			reader := openReader(t, paths.Stdout)
			sink := openSink(t, paths)
			writeLine(t, sink, api.LogStdout, 1, "one")
			waitCounters(t, sink, func(c Counters) bool { return c.Written == 1 })
			test.end(t, sink)
			content, err := io.ReadAll(reader)
			if err != nil || string(content) != "one\n" {
				t.Fatalf("output = %q (%v), want %q and its end", content, err, "one\n")
			}
		})
	}
}

// A finished sink gives its readers readWait to take what is left in either
// output before it ends them.
func TestFinishWaitsForEitherOutputToBeRead(t *testing.T) {
	for _, test := range []struct {
		name  string
		level api.LogLevel
	}{
		{"stdout", api.LogStdout},
		{"stderr", api.LogStderr},
	} {
		t.Run(test.name, func(t *testing.T) {
			paths := testFIFO(t)
			paths.Stderr = filepath.Join(paths.Root, "err")
			if err := syscall.Mkfifo(paths.Stderr, 0o600); err != nil {
				t.Fatal(err)
			}
			stdout, stderr := openReader(t, paths.Stdout), openReader(t, paths.Stderr)
			sink := openSink(t, paths)
			writeLine(t, sink, test.level, 1, "one")
			start := time.Now()
			sink.Finish(start.Add(time.Minute), 1, true)
			select {
			case <-sink.Done():
			case <-time.After(30 * time.Second):
				t.Fatal("the sink waits for a reader that does not read")
			}
			if waited := time.Since(start); waited < readWait {
				t.Fatalf("the sink ended %v after Finish with a line unread, want %v or more", waited, readWait)
			}
			written, empty := stdout, stderr
			if test.level == api.LogStderr {
				written, empty = stderr, stdout
			}
			for reader, want := range map[*os.File]string{written: "one\n", empty: ""} {
				if got, err := io.ReadAll(reader); err != nil || string(got) != want {
					t.Fatalf("output = %q (%v), want %q", got, err, want)
				}
			}
		})
	}
}

// Once the name is no longer the FIFO the sink opened, nothing is written.
func TestReplacedNameIsNotWritten(t *testing.T) {
	paths := testFIFO(t)
	sink := openSink(t, paths)
	if err := os.Rename(paths.Stdout, paths.Stdout+".old"); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(paths.Stdout, 0o600); err != nil {
		t.Fatal(err)
	}
	reader := openReader(t, paths.Stdout)
	writeLine(t, sink, api.LogStdout, 1, "one")
	waitCounters(t, sink, func(c Counters) bool { return c.DroppedUnavailable == 1 })
	old := openReader(t, paths.Stdout+".old")
	if got := finishAndRead(t, sink, reader, 1); got != "" {
		t.Fatalf("output to the replacing FIFO = %q", got)
	}
	if got, err := io.ReadAll(old); err != nil || len(got) != 0 {
		t.Fatalf("output to the replaced FIFO = %q (%v)", got, err)
	}
	if got := sink.Unwritten(); got != 1 {
		t.Fatalf("unwritten = %d, want 1", got)
	}
}

// A report and the line after it go together when they fit one atomic write:
// a full FIFO takes both or neither, so no report stands without its line and
// is followed by another.
func TestReportAndLineAreWrittenTogether(t *testing.T) {
	paths := testFIFO(t)
	reader := openReader(t, paths.Stdout)
	sink := openSink(t, paths)
	const pageSize, setPipeSize, room = 4096, 1031, 40
	size, _, errno := syscall.Syscall(syscall.SYS_FCNTL, reader.Fd(), setPipeSize, pageSize)
	if errno != 0 || size != pageSize {
		t.Skipf("the FIFO's capacity is %d (%v), not one page", size, errno)
	}
	filler, err := os.OpenFile(paths.Stdout, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Room for a report, not for a report and the line after it.
	full := strings.Repeat("f", pageSize-room)
	if _, err := filler.WriteString(full); err != nil {
		t.Fatal(err)
	}
	if err := filler.Close(); err != nil {
		t.Fatal(err)
	}
	writeLine(t, sink, api.LogStdout, 2, strings.Repeat("x", 100))
	waitCounters(t, sink, func(c Counters) bool { return c.DroppedWrite == 1 })
	held := make([]byte, 2*pageSize)
	n, err := reader.Read(held)
	if err != nil {
		t.Fatal(err)
	}
	writeLine(t, sink, api.LogStdout, 3, "three")
	got := string(held[:n]) + finishAndRead(t, sink, reader, 3)
	if want := full + "[runv8] dropped=2\nthree\n"; got != want {
		t.Fatalf("after the filler: %q", strings.TrimPrefix(got, full))
	}
}

// A line too long for one atomic write follows its report as before.
func TestLongLineFollowsItsReport(t *testing.T) {
	paths := testFIFO(t)
	reader := openReader(t, paths.Stdout)
	sink := openSink(t, paths)
	long := strings.Repeat("x", 8000)
	writeLine(t, sink, api.LogStdout, 2, long)
	if got, want := finishAndRead(t, sink, reader, 2), "[runv8] dropped=1\n"+long+"\n"; got != want {
		t.Fatalf("output of %d bytes, want %d: starts %.40q", len(got), len(want), got)
	}
}
