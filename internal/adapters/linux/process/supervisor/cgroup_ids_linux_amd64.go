//go:build linux && amd64

package supervisor

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// walkCgroupIDs reads a known PID or TID list on the pinned cgroup. A caller
// that needs a complete observation keeps visiting until EOF. Returning
// false stops the walk, but still requires a successful close.
func walkCgroupIDs(ctx context.Context, leafFD int, name string, visit func(int) bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := openKernelDataAt(leafFD, name, cgroup2SuperMagic)
	if err != nil {
		return errors.Join(err, ctx.Err())
	}
	reader := bufio.NewReader(file)
	readErr := readCgroupIDs(ctx, reader, visit)
	closeErr := file.Close()
	return errors.Join(readErr, closeErr, ctx.Err())
}

func readCgroupIDs(ctx context.Context, reader *bufio.Reader, visit func(int) bool) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, err := reader.ReadSlice('\n')
		if err == io.EOF {
			if len(line) == 0 {
				return nil
			}
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return fmt.Errorf("read cgroup ID line: %w", err)
		}
		// Linux prints one positive decimal pid_t (signed 32-bit) per
		// line. Any such line fits in the Reader's standard buffer.
		value, err := strconv.ParseInt(string(line[:len(line)-1]), 10, 32)
		if err != nil || line[0] < '1' || line[0] > '9' {
			return errors.New("invalid cgroup ID")
		}
		if !visit(int(value)) {
			return nil
		}
	}
}

func cgroupHasPID(ctx context.Context, leafFD, pid int) (bool, error) {
	found := false
	err := walkCgroupIDs(ctx, leafFD, "cgroup.procs", func(id int) bool {
		found = found || id == pid
		return true
	})
	return found, err
}
