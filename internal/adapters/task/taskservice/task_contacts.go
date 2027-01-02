package taskservice

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/containerd/ttrpc"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// The Service owns every authenticated TaskService transport, including the
// brief handshake/newConn shutdown race where ttrpc closes the original raw
// connection rather than the wrapper returned by the handshaker.
// The pinned containerd shim load and cleanup contexts are 5s (v2.3.4-k3s1.36
// core/runtime/v2/shim.go init). Bookkeeping gets that existing cleanup budget,
// independently of the 1s frame-write bound. Snapshot slots keep it separate
// from long-running Stop/Delete Control calls.
const taskServiceContactBudget = cleanupContextBudget

type managedTaskContactTransport struct {
	raw     net.Conn
	wrapped *taskServiceContactConn
}

type managedTaskContacts struct {
	manager              ManagerClient
	service              *Service
	mu                   sync.Mutex
	connections          map[string]*managedTaskContactTransport
	closing              bool
	managerOwnedTeardown bool
	deadline             time.Time
	handshakes           sync.WaitGroup
	closeOnce            sync.Once
	closeErr             error
}

func newManagedTaskContacts(manager ManagerClient) *managedTaskContacts {
	return &managedTaskContacts{manager: manager, connections: make(map[string]*managedTaskContactTransport)}
}

// ttrpc authenticates and calls this handshaker in its accept loop. A slow
// connect report holds new accepts for at most taskServiceContactBudget.
func (s *managedTaskContacts) wrap(raw net.Conn, credentials *unix.Ucred) (*taskServiceContactConn, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		_ = raw.Close()
		return nil, err
	}
	id := hex.EncodeToString(nonce[:])
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		_ = raw.Close()
		return nil, net.ErrClosed
	}
	s.connections[id] = &managedTaskContactTransport{raw: raw}
	s.handshakes.Add(1)
	s.mu.Unlock()
	defer s.handshakes.Done()
	conn, err := newTaskServiceContactConn(raw, func(phase string, stream uint32) error { return s.report(id, phase, stream) })
	if err != nil {
		return nil, err
	}
	var pid, start uint64
	if credentials != nil && credentials.Pid > 0 {
		pid = uint64(credentials.Pid)
		start = taskCallPeerStart(credentials.Pid)
	}
	if s.service != nil && s.service.diag != nil {
		conn.observeCalls(newTaskCallObservation(s.service, uint64(nextTaskServiceDiagConnection()), pid, start))
	}
	s.mu.Lock()
	if transport := s.connections[id]; transport != nil {
		transport.wrapped = conn
	}
	closing := s.closing
	s.mu.Unlock()
	if closing {
		_ = conn.Close()
		return nil, net.ErrClosed
	}
	return conn, nil
}

func (s *managedTaskContacts) report(id, phase string, stream uint32) error {
	s.mu.Lock()
	closing, deadline := s.closing, s.deadline
	managerOwnedTeardown := closing && s.managerOwnedTeardown
	s.mu.Unlock()
	if closing && (phase == "connect" || phase == "request") {
		return net.ErrClosed
	}
	end := time.Now().Add(taskServiceContactBudget)
	if closing && deadline.Before(end) {
		end = deadline
	}
	ctx, cancel := context.WithDeadline(context.Background(), end)
	managerGone := false
	if phase == "disconnect" && s.service != nil {
		select {
		case <-s.service.clientGone:
			managerGone = true
		case <-s.manager.Done():
			// The session has ended, and its last events are still being forwarded.
			managerGone = true
		default:
		}
	}
	err := s.manager.TaskServiceContact(ctx, api.TaskServiceContactRequest{ConnectionID: id, Phase: phase, StreamID: stream})
	cancel()
	if phase == "disconnect" {
		if err != nil {
			// A lost/ambiguous disconnect must not leave phantom clients or
			// response leases in a live Manager session. Closing it ends the
			// TaskService; its run's ended evidence owns the remaining lease cleanup.
			_ = s.manager.Close()
		}
		s.mu.Lock()
		delete(s.connections, id)
		s.mu.Unlock()
		// Capture teardown authority before reporting so a Manager loss
		// during a live disconnect cannot hide its unacknowledged result.
		if (managerGone || managerOwnedTeardown) && isManagerTeardownError(err, managerOwnedTeardown) {
			return nil
		}
	}
	return err
}

func isManagerTeardownError(err error, allowRevokedOwner bool) bool {
	if err == io.EOF {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, api.ErrProtocol) || errors.Is(err, api.ErrResultUnknown) {
		return false
	}
	return errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, net.ErrClosed) || (allowRevokedOwner && errors.Is(err, api.ErrInvalidOwner))
}

func (s *managedTaskContacts) markManagerOwnedTeardown() {
	if s != nil {
		s.mu.Lock()
		s.managerOwnedTeardown = true
		s.mu.Unlock()
	}
}

func (s *managedTaskContacts) close() error {
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closing = true
		s.deadline = time.Now().Add(cleanupContextBudget)
		raw := make([]net.Conn, 0, len(s.connections))
		for _, conn := range s.connections {
			raw = append(raw, conn.raw)
		}
		s.mu.Unlock()
		// Stop all transports first, before any potentially slow reporting. New
		// connections are barred and every in-progress handshake has a bounded
		// Manager call; join them before taking the final contact inventory.
		for _, conn := range raw {
			if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				s.closeErr = errors.Join(s.closeErr, err)
			}
		}
		s.handshakes.Wait()
		s.mu.Lock()
		transports := make([]*taskServiceContactConn, 0, len(s.connections))
		for _, transport := range s.connections {
			if transport.wrapped != nil {
				transports = append(transports, transport.wrapped)
			}
		}
		s.mu.Unlock()
		// Close the wrapper too: it joins that connection's report critical
		// section. No response callback may outlive the Manager client teardown.
		for _, transport := range transports {
			s.closeErr = errors.Join(s.closeErr, transport.Close())
		}
	})
	return s.closeErr
}

type taskContactHandshaker struct {
	inner    ttrpc.Handshaker
	contacts *managedTaskContacts
}

func (h taskContactHandshaker) Handshake(ctx context.Context, raw net.Conn) (net.Conn, interface{}, error) {
	approved, credentials, err := h.inner.Handshake(ctx, raw)
	if err != nil {
		return nil, nil, err
	}
	peer, _ := credentials.(*unix.Ucred)
	conn, err := h.contacts.wrap(approved, peer)
	if err != nil {
		return nil, nil, err
	}
	return conn, credentials, nil
}

// A missing proc pin only makes diagnostics incomplete; authentication and
// the existing Manager contact protocol retain their independent results.
func taskCallPeerStart(pid int32) uint64 {
	data, err := os.ReadFile("/proc/" + strconv.FormatInt(int64(pid), 10) + "/stat")
	if err != nil {
		return 0
	}
	end := strings.LastIndexByte(string(data), ')')
	if end < 0 {
		return 0
	}
	fields := strings.Fields(string(data[end+1:]))
	if len(fields) <= 19 {
		return 0
	}
	start, _ := strconv.ParseUint(fields[19], 10, 64)
	return start
}
