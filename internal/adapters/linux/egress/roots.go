package egress

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/runv8/runv8/internal/adapters/logs/diag"
)

// The certificate authorities the node trusts, for the TLS a Host speaks on the
// connections of fetch(). The Manager reads the node's bundle and passes its text
// on the road. It looks at the file before each connection it makes, so that a
// connection made after the node changed it is checked against what it holds
// then. A Host that was never passed one has the built-in list. Once passed one,
// a Host is passed what that same file holds, and an empty bundle while it cannot
// be read: the Host then trusts nothing, rather than another list.

// rootFiles is where distributions keep their bundle: the paths crypto/x509
// looks at, in its order. The first that is there is the node's.
var rootFiles = []string{
	"/etc/ssl/certs/ca-certificates.crt",                // Debian, Ubuntu
	"/etc/pki/tls/certs/ca-bundle.crt",                  // Fedora, RHEL
	"/etc/ssl/ca-bundle.pem",                            // openSUSE, SLES
	"/etc/pki/tls/cacert.pem",                           // OpenELEC
	"/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem", // CentOS, RHEL 7
	"/etc/ssl/cert.pem",                                 // Alpine
}

const (
	rootsPiece = 32 << 10
	// The bundle of a distribution is about 200 KiB (RHEL 10.2: 183 KB, 119
	// certificates), and a Kubernetes ConfigMap, which is how a bundle is handed
	// round a cluster, holds at most 1 MiB. The Host takes no more either.
	maxRoots = 1 << 20
)

// The argument of a message of the bundle.
const (
	rootsMore byte = iota // a piece, and more follows
	rootsLast             // the bundle ends with this piece
)

// rootsVersion is what a Host was passed: the file and which content of it. The
// zero value is that of a Host that was passed none; a path alone, that of one
// passed an empty bundle because the file could not be read.
type rootsVersion struct {
	path             string
	device, inode    uint64
	size             int64
	modified, change syscall.Timespec
}

func versionOf(path string, info fs.FileInfo) rootsVersion {
	stat := info.Sys().(*syscall.Stat_t)
	return rootsVersion{path: path, device: stat.Dev, inode: stat.Ino, size: stat.Size,
		modified: stat.Mtim, change: stat.Ctim}
}

// findRoots is the first of rootFiles that is there, if any is. One that cannot
// be read, a link that leads nowhere included, is the node's all the same.
func findRoots() string {
	for _, path := range rootFiles {
		if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			return path
		}
	}
	return ""
}

// readRoots is the content of the bundle at path and its version, both of one
// open file that did not change while it was read. When that version is the one
// sent, nothing is read.
func readRoots(path string, sent rootsVersion) ([]byte, rootsVersion, error) {
	// Nonblocking: what is not a regular file is not waited for.
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, rootsVersion{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, rootsVersion{}, err
	}
	version := versionOf(path, info)
	switch {
	case version == sent:
		return nil, version, nil
	case !info.Mode().IsRegular():
		return nil, version, &fs.PathError{Op: "read", Path: path, Err: syscall.EINVAL}
	case version.size > maxRoots:
		return nil, version, &fs.PathError{Op: "read", Path: path, Err: syscall.EFBIG}
	}
	data, err := io.ReadAll(io.LimitReader(file, maxRoots+1))
	if err != nil {
		return nil, version, err
	}
	info, err = file.Stat()
	if err != nil {
		return nil, version, err
	}
	if versionOf(path, info) != version || int64(len(data)) != version.size {
		return nil, version, &fs.PathError{Op: "read", Path: path, Err: syscall.EAGAIN}
	}
	return data, version, nil
}

// sendRoots gives the Host what the node trusts now, if the Host has not got
// that. It is on the road when this returns, ahead of what is written after,
// unless attempt ended while another was giving it. Once begun it is written
// whole, whatever becomes of attempt: the Host is not left with part of a bundle.
// Other messages of the road go between its pieces.
func (r *road) sendRoots(attempt context.Context) {
	select {
	case r.rootsTurn <- struct{}{}:
	case <-attempt.Done():
		return
	}
	defer func() { <-r.rootsTurn }()
	path := r.rootsSent.path
	if path == "" {
		if path = findRoots(); path == "" {
			return
		}
	}
	data, version, unreadable := readRoots(path, r.rootsSent)
	if unreadable != nil {
		// Not the version of any file, so it is read again for the next
		// connection; passed and recorded once.
		version, data = rootsVersion{path: path}, nil
	}
	if version == r.rootsSent {
		return
	}
	for len(data) > rootsPiece {
		if err := r.writeMessage(context.Background(), roadRoots, rootsMore, 0, data[:rootsPiece], nil); err != nil {
			r.lose(err)
			return
		}
		data = data[rootsPiece:]
	}
	if err := r.writeMessage(context.Background(), roadRoots, rootsLast, 0, data, nil); err != nil {
		r.lose(err)
		return
	}
	r.rootsSent = version
	if unreadable != nil {
		record := diag.New(diag.LevelWarn, diag.EventNodeRootsUnreadable)
		record.Result, record.Reason, record.Scope, record.Next = diag.ResultFailed, "https_fetch_fails", diag.ScopeHost, diag.NextOperator
		diag.Classify(unreadable).Apply(&record)
		r.egress.config.Diag.Emit(record)
	}
}
