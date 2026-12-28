//go:build linux && amd64

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// canceledOnceRecorded is canceled from the moment owner has recorded its
// bound socket: Listen's next look at the context is the one after the record.
type canceledOnceRecorded struct {
	context.Context
	owner *managerControlSocketOwner
}

func (c canceledOnceRecorded) Err() error {
	if c.owner.boundRecord != nil {
		return context.Canceled
	}
	return nil
}

// A start canceled after the socket was recorded as this process's gets the
// identity back with the error, and that identity removes the socket it names
// and no other.
func TestListenCanceledAfterTheRecordLeavesTheSocketRemovable(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		name := "the recorded socket"
		if replaced {
			name = "another socket under the name"
		}
		t.Run(name, func(t *testing.T) {
			// Not t.TempDir: the socket path starts with it and has a low limit.
			dir, err := os.MkdirTemp("", "ms")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			lock, err := acquireManagerRuntimeWriterLock(context.Background(), dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = lock.Close() })
			path := filepath.Join(dir, "m.sock")
			owner, err := newManagerControlSocketOwner(lock, dir, path, "0123456789abcdef0123456789abcdef")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = owner.Close() })
			if err := owner.Reconcile(context.Background()); err != nil {
				t.Fatal(err)
			}

			listener, identity, err := owner.Listen(canceledOnceRecorded{context.Background(), owner}, path)

			if !errors.Is(err, context.Canceled) || listener != nil {
				t.Fatalf("Listen = %v, %v, want no listener and the cancellation", listener, err)
			}
			if identity.Path != path || identity.Device == 0 || identity.Inode == 0 {
				t.Fatalf("identity = %+v, want the recorded socket", identity)
			}
			if replaced {
				// The old inode is kept under another name, so the new
				// socket cannot get its number.
				if err := os.Rename(path, path+".old"); err != nil {
					t.Fatal(err)
				}
				other, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
				if err != nil {
					t.Fatal(err)
				}
				other.SetUnlinkOnClose(false)
				if err := other.Close(); err != nil {
					t.Fatal(err)
				}
				// Private like the recorded one and on its device, so that
				// only the inode tells them apart.
				if err := os.Chmod(path, 0o600); err != nil {
					t.Fatal(err)
				}
				var named unix.Stat_t
				if err := unix.Lstat(path, &named); err != nil {
					t.Fatal(err)
				}
				if uint64(named.Dev) != identity.Device || named.Ino == identity.Inode {
					t.Fatalf("the other socket is %d:%d, the recorded one %d:%d", named.Dev, named.Ino, identity.Device, identity.Inode)
				}
			}
			cleanupErr := owner.CleanupOwned(context.Background(), identity)
			_, statErr := os.Lstat(path)
			if replaced {
				if cleanupErr == nil || statErr != nil {
					t.Fatalf("CleanupOwned = %v, stat = %v: another socket must stay", cleanupErr, statErr)
				}
				return
			}
			if cleanupErr != nil || !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("CleanupOwned = %v, stat = %v: the socket must be gone", cleanupErr, statErr)
			}
		})
	}
}
