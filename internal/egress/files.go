package egress

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// The files of the bindings of a Workers module: env.NAME.get(key). The Host
// asks for one by the binding's name and the key; the Manager reads it where
// the kubelet keeps the Pod's volume, as it is at that moment, and passes a
// sealed copy of it in memory. While the road lasts, every request gets one
// answer, even if its task or deadline ends.

// BindingLimits are the Manager's validated settings for file reads.
type BindingLimits struct {
	FileBytes                                  int64
	KeyBytes, CopyChunkBytes, RoadRequestBytes int
	ConcurrentReads, ReadRetries               uint32
	GetTime                                    time.Duration
}

// errChanged is a file that was written to while it was copied.
var errChanged = errors.New("the file changed while it was read")

// monotonicNS uses the clock shared with the Host for deadlines on the road.
func monotonicNS() (uint64, error) {
	var now unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &now); err != nil {
		return 0, err
	}
	seconds, nanos := uint64(now.Sec), uint64(now.Nsec)
	if nanos >= uint64(time.Second) || seconds > (math.MaxUint64-nanos)/uint64(time.Second) {
		return 0, errors.New("the monotonic clock is out of range")
	}
	return seconds*uint64(time.Second) + nanos, nil
}

// bindingWait is the time left under the absolute deadline when the task lives.
// The deadline has already been capped by the Manager's get time.
func bindingWait(t *task, deadline uint64) (time.Duration, error) {
	if err := t.road.ctx.Err(); err != nil {
		return 0, &failure{failedNetwork, err}
	}
	if err := t.ctx.Err(); err != nil {
		return 0, &failure{failedNetwork, err}
	}
	now, err := monotonicNS()
	if err != nil {
		return 0, &failure{failedRead, err}
	}
	if now >= deadline {
		return 0, &failure{failedRead, context.DeadlineExceeded}
	}
	return time.Duration(deadline - now), nil
}

// takeBindingRead waits outside the road's reader. Take the Go monotonic
// timestamp before sampling CLOCK_MONOTONIC, so a pause in this goroutine
// cannot extend the deadline. If the Go timer wakes early, check again.
func (r *road) takeBindingRead(t *task, deadline uint64) error {
	for {
		start := time.Now()
		wait, err := bindingWait(t, deadline)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithDeadline(t.ctx, start.Add(wait))
		select {
		case r.reads <- struct{}{}:
			cancel()
			return nil
		case <-ctx.Done():
			cancel()
		}
	}
}

// file answers a request for one file of a binding, in a goroutine of its own.
// It reports whether the message could be read.
func (r *road) file(number uint64, body []byte) bool {
	received, clockErr := monotonicNS()
	read := reader{data: body}
	deadline := read.u64()
	name := read.short()
	key := read.short()
	owner := read.key()
	if read.bad || len(read.data) != 0 {
		return false
	}
	limits := r.egress.config.Bindings
	go func() {
		if clockErr != nil || deadline == 0 || uint64(limits.GetTime) > math.MaxUint64-received {
			r.send(r.ctx, roadRefused, failedRead, number, nil)
			return
		}
		deadline = min(deadline, received+uint64(limits.GetTime))
		t, err := r.taskOf(owner)
		if err != nil {
			r.send(r.ctx, roadRefused, kindOf(err), number, nil)
			return
		}
		check := func() error {
			_, err := bindingWait(t, deadline)
			return err
		}
		if err := r.takeBindingRead(t, deadline); err != nil {
			r.sendAnswer(r.ctx, roadRefused, kindOf(err), number, nil, check)
			return
		}
		// Held until the answer is sent and the copy closed.
		defer func() { <-r.reads }()
		if err := check(); err != nil {
			r.sendAnswer(r.ctx, roadRefused, kindOf(err), number, nil, check)
			return
		}
		volume, declared := t.volumes[name]
		if !declared || !validBindingKey(key, limits.KeyBytes) {
			r.sendAnswer(r.ctx, roadRefused, failedRead, number, nil, check)
			return
		}
		copied, err := readBinding(r.egress.config.KubeletRoot, "pods/"+t.podUID+"/volumes/"+volume, key, limits, check)
		// The source and directories are now closed, so the kubelet may
		// unmount the volume even while the response is waiting for the road.
		if err != nil {
			r.sendAnswer(r.ctx, roadRefused, kindOf(err), number, nil, check)
			return
		}
		if err := check(); err != nil {
			_ = copied.Close()
			r.sendAnswer(r.ctx, roadRefused, kindOf(err), number, nil, check)
			return
		}
		r.sendAnswer(r.ctx, roadOpened, 0, number, copied, check)
		_ = copied.Close()
	}()
	return true
}

// validBindingKey is a relative path of components that are not empty, not "."
// and do not begin with "..", the names the kubelet keeps for itself.
func validBindingKey(key string, keyBytes int) bool {
	if len(key) > keyBytes || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return false
	}
	for _, component := range strings.Split(key, "/") {
		if component == "" || component == "." || strings.HasPrefix(component, "..") {
			return false
		}
	}
	return true
}

// readBinding is a sealed copy in memory of the file key of the volume whose
// directory is volume below root. A failure says whether the volume has no such
// file (failedMissing) or it could not be read (failedRead).
//
// The kubelet replaces the files of a volume by writing a new directory,
// pointing the volume's ..data at it and removing the old one, so a read that
// meets the change may be started again while it has retries and time left.
func readBinding(root, volume, key string, limits BindingLimits, check func() error) (*os.File, error) {
	for retries := limits.ReadRetries; ; retries-- {
		copied, missing, err := openBinding(root, volume, key, limits, check)
		if err == nil {
			return copied, nil
		}
		var stopped *failure
		if errors.As(err, &stopped) {
			return nil, stopped
		}
		if retries != 0 && (errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EAGAIN) || errors.Is(err, errChanged)) {
			continue
		}
		if missing {
			return nil, &failure{failedMissing, err}
		}
		return nil, &failure{failedRead, err}
	}
}

// openBinding is one attempt of readBinding. It leaves nothing open but the
// copy. missing reports that the volume is there, written by the kubelet, and
// has no file of that name.
func openBinding(root, volume, key string, limits BindingLimits, check func() error) (_ *os.File, missing bool, _ error) {
	// The root is the administrator's word, links included. Below it the
	// volume's directory is reached through no link, and the key stays inside
	// the volume, whose files are the kubelet's links.
	if err := check(); err != nil {
		return nil, false, err
	}
	rootFD, err := unix.Open(root, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, false, err
	}
	defer unix.Close(rootFD)
	if err := check(); err != nil {
		return nil, false, err
	}
	directory, err := unix.Openat2(rootFD, volume, &unix.OpenHow{Flags: unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS})
	if err != nil {
		return nil, false, err
	}
	defer unix.Close(directory)
	// Nonblocking: what is not a regular file is not waited for.
	if err := check(); err != nil {
		return nil, false, err
	}
	fd, err := unix.Openat2(directory, key, &unix.OpenHow{Flags: unix.O_RDONLY | unix.O_NONBLOCK | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_MAGICLINKS})
	if errors.Is(err, unix.ENOENT) {
		var data unix.Stat_t
		// The kubelet makes ..data for each kind of volume a binding can be.
		missing = unix.Fstatat(directory, "..data", &data, unix.AT_SYMLINK_NOFOLLOW) == nil
	}
	if err != nil {
		return nil, missing, err
	}
	source := os.NewFile(uintptr(fd), "binding")
	defer source.Close()
	copied, err := sealedCopy(source, limits, check)
	return copied, false, err
}

// sealedCopy is the content of a regular file that did not change while it was
// read, in a memory file that nothing can change.
func sealedCopy(source *os.File, limits BindingLimits, check func() error) (*os.File, error) {
	info, err := source.Stat()
	if err != nil {
		return nil, err
	}
	version := versionOf("", info)
	if !info.Mode().IsRegular() || version.size < 0 || version.size > limits.FileBytes {
		return nil, errors.New("the file is not regular or exceeds the binding file size limit")
	}
	if err := check(); err != nil {
		return nil, err
	}
	fd, err := unix.MemfdCreate("runv8-binding", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, os.NewSyscallError("memfd_create", err)
	}
	copied := os.NewFile(uintptr(fd), "runv8-binding")
	err = func() error {
		written, err := copyBinding(int(source.Fd()), fd, version.size+1, limits.CopyChunkBytes, check)
		if err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		after, err := source.Stat()
		if err != nil {
			return err
		}
		if written != version.size || versionOf("", after) != version {
			return errChanged
		}
		_, err = unix.FcntlInt(uintptr(fd), unix.F_ADD_SEALS, unix.F_SEAL_WRITE|unix.F_SEAL_GROW|unix.F_SEAL_SHRINK|unix.F_SEAL_SEAL)
		return err
	}()
	if err != nil {
		_ = copied.Close()
		return nil, err
	}
	return copied, nil
}

// copyBinding reads up to one byte beyond the initial size to detect growth.
// Each I/O, including a retry after an interrupt, rechecks the read's deadline.
func copyBinding(source, destination int, remaining int64, chunkBytes int, check func() error) (int64, error) {
	buffer := make([]byte, min(int64(chunkBytes), remaining))
	var written int64
	for remaining > 0 {
		if err := check(); err != nil {
			return written, err
		}
		n, err := unix.Read(source, buffer[:min(int64(len(buffer)), remaining)])
		if err == unix.EINTR {
			continue
		}
		if err != nil || n == 0 {
			return written, err
		}
		if err := writeBindingChunk(destination, buffer[:n], check); err != nil {
			return written, err
		}
		remaining -= int64(n)
		written += int64(n)
	}
	return written, nil
}

func writeBindingChunk(destination int, chunk []byte, check func() error) error {
	for {
		if err := check(); err != nil {
			return err
		}
		n, err := unix.Write(destination, chunk)
		if err == unix.EINTR {
			continue
		}
		if err == nil && n != len(chunk) {
			return io.ErrShortWrite
		}
		return err
	}
}
