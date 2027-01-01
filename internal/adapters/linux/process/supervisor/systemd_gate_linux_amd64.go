//go:build linux && amd64

package supervisor

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const maxSystemdGatePacket = maxGateConfig + 1024

type systemdGateHello struct {
	PID        int    `json:"pid"`
	Invocation string `json:"invocation"`
}

type systemdGateCommit struct {
	PID        int             `json:"pid"`
	Invocation string          `json:"invocation"`
	Config     json.RawMessage `json:"config"`
}

func validInvocation(value string) bool {
	if len(value) != 32 || value != strings.ToLower(value) || strings.Trim(value, "0") == "" {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func decodeSystemdPacket(data []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("invalid packet suffix")
	}
	return nil
}

// reservedDescriptorName names the unit's one opened file, /dev/null at
// descriptor 3 (see dedicatedUnitProperties).
const reservedDescriptorName = "reserved"

// systemdGateDescriptors validates what the unit gave the gate: the private
// channel on standard input, a duplicate of the generation's lock on standard
// error and the reserved file at 3. It then makes standard error a copy of
// standard output (the journal, unless the node sets its units up otherwise),
// which closes the gate's lock duplicate without unlocking the open file
// description held by PID 1.
func systemdGateDescriptors() (int, *unix.Ucred, error) {
	if os.Getenv("LISTEN_PID") != strconv.Itoa(os.Getpid()) || os.Getenv("LISTEN_FDS") != "1" ||
		os.Getenv("LISTEN_FDNAMES") != reservedDescriptorName {
		return -1, nil, errors.New("invalid inherited descriptors")
	}
	const channel, lock = 0, 2
	kind, err := unix.GetsockoptInt(channel, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil || kind != unix.SOCK_SEQPACKET {
		return -1, nil, errors.New("private descriptor is not a seqpacket socket")
	}
	if peer, err := unix.Getpeername(channel); err != nil {
		return -1, nil, err
	} else if _, ok := peer.(*unix.SockaddrUnix); !ok {
		return -1, nil, errors.New("private descriptor is not a connected Unix socket")
	}
	peer, err := unix.GetsockoptUcred(channel, unix.SOL_SOCKET, unix.SO_PEERCRED)
	if err != nil || peer.Uid != 0 || peer.Pid <= 0 {
		return -1, nil, errors.New("invalid creator credentials")
	}
	// The creator hands over a blocking end, so os.Stdin, which wraps
	// descriptor 0 from the start, has not put it in the runtime's poller.
	// The peer has a distinct open file description: making sure of it here
	// does not change the creator's flags.
	if err := unix.SetNonblock(channel, false); err != nil {
		return -1, nil, err
	}
	configuredTimeout, err := unix.GetsockoptTimeval(channel, unix.SOL_SOCKET, unix.SO_RCVTIMEO)
	if err != nil {
		return -1, nil, err
	}
	if timeout := unix.TimevalToNsec(*configuredTimeout); timeout == 0 || timeout > MaxStartupTimeout.Nanoseconds() {
		limit := unix.NsecToTimeval(MaxStartupTimeout.Nanoseconds())
		if err := unix.SetsockoptTimeval(channel, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &limit); err != nil {
			return -1, nil, err
		}
	}
	var st unix.Stat_t
	if err := unix.Fstat(lock, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return -1, nil, errors.New("invalid ownership descriptor")
	}
	if err := unix.SetsockoptInt(channel, unix.SOL_SOCKET, unix.SO_PASSCRED, 1); err != nil {
		return -1, nil, err
	}
	if err := unix.Dup3(1, lock, 0); err != nil {
		return -1, nil, err
	}
	return channel, peer, nil
}

// managedListenersFlag is the argument that says the Host takes its two
// listening sockets as inherited descriptors (the control and then the invoke
// socket) instead of binding them itself.
const managedListenersFlag = "--managed-listeners"

// receiveSystemdCommit returns the configuration and the descriptors the COMMIT
// carried: always the READY writer, the control listening socket and the invoke
// listening socket, in that order.
func receiveSystemdCommit(channel int, peer *unix.Ucred, expected systemdGateHello) (gateConfig, []int, error) {
	var zero gateConfig
	data := make([]byte, maxSystemdGatePacket)
	control := make([]byte, unix.CmsgSpace(3*4)+unix.CmsgSpace(unix.SizeofUcred))
	n, oobn, flags, _, err := unix.Recvmsg(channel, data, control, unix.MSG_CMSG_CLOEXEC)
	if err != nil {
		return zero, nil, err
	}
	messages, err := unix.ParseSocketControlMessage(control[:oobn])
	if err != nil {
		return zero, nil, err
	}
	var rights []int
	var creds *unix.Ucred
	defer func() {
		for _, fd := range rights {
			_ = unix.Close(fd)
		}
	}()
	for _, message := range messages {
		switch {
		case message.Header.Level == unix.SOL_SOCKET && message.Header.Type == unix.SCM_RIGHTS:
			fds, e := unix.ParseUnixRights(&message)
			if e != nil {
				return zero, nil, e
			}
			rights = append(rights, fds...)
		case message.Header.Level == unix.SOL_SOCKET && message.Header.Type == unix.SCM_CREDENTIALS:
			if creds != nil {
				return zero, nil, errors.New("duplicate credentials")
			}
			creds, err = unix.ParseUnixCredentials(&message)
			if err != nil {
				return zero, nil, err
			}
		default:
			return zero, nil, errors.New("unexpected control message")
		}
	}
	if flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 || n == 0 || len(rights) == 0 ||
		creds == nil || creds.Uid != 0 || creds.Pid != peer.Pid || creds.Gid != peer.Gid {
		return zero, nil, errors.New("invalid commit descriptors or credentials")
	}
	var commit systemdGateCommit
	if err := decodeSystemdPacket(data[:n], &commit); err != nil {
		return zero, nil, err
	}
	if commit.PID != expected.PID || commit.Invocation != expected.Invocation {
		return zero, nil, errors.New("commit identity mismatch")
	}
	if len(commit.Config) == 0 || len(commit.Config) > maxGateConfig {
		return zero, nil, errors.New("invalid config size")
	}
	cfg, err := decodeGateConfig(commit.Config)
	if err != nil {
		return zero, nil, err
	}
	if len(rights) != 3 {
		return zero, nil, errors.New("commit carries the wrong number of descriptors")
	}
	var st unix.Stat_t
	if err := unix.Fstat(rights[0], &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO {
		return zero, nil, errors.New("ready descriptor is not a pipe")
	}
	fileFlags, err := unix.FcntlInt(uintptr(rights[0]), unix.F_GETFL, 0)
	if err != nil || fileFlags&unix.O_ACCMODE != unix.O_WRONLY {
		return zero, nil, errors.New("ready descriptor is not a pipe writer")
	}
	for _, fd := range rights[1:] {
		kind, kindErr := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
		listening, listenErr := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
		local, nameErr := unix.Getsockname(fd)
		if _, unixSocket := local.(*unix.SockaddrUnix); kindErr != nil || listenErr != nil || nameErr != nil || !unixSocket ||
			kind != unix.SOCK_STREAM || listening != 1 {
			return zero, nil, errors.New("listener descriptor is not a listening Unix stream socket")
		}
	}
	fds := rights
	rights = nil
	return cfg, fds, nil
}

// placeGateDescriptors puts what the COMMIT carried where the Host expects it:
// the READY writer at descriptor 3, which the unit's reserved file has held
// since before the Go runtime started, and the control and invoke sockets at
// free numbers from 10 up, which it returns for the Host's argument. The
// numbers 6 and 7 cannot be promised here: the Go runtime holds low descriptors
// (its poller's epoll and eventfd) that this process cannot move. Every received
// descriptor is first moved above the ones to fill so none replaces another,
// and only the final ones stay open for the exec.
func placeGateDescriptors(fds []int) (control, invoke int, err error) {
	moved := make([]int, 0, len(fds))
	defer func() {
		for _, fd := range moved {
			_ = unix.Close(fd)
		}
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
	}()
	for _, fd := range fds {
		duplicate, e := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 10)
		if e != nil {
			return 0, 0, e
		}
		moved = append(moved, duplicate)
	}
	for _, fd := range fds {
		_ = unix.Close(fd)
	}
	fds = nil
	if len(moved) != 3 {
		return 0, 0, errors.New("commit carries the wrong number of descriptors")
	}
	if e := unix.Dup3(moved[0], gateReadyFD, 0); e != nil {
		return 0, 0, e
	}
	// F_DUPFD without close-on-exec: the copies stay open for the exec.
	placed := [2]int{}
	for i, fd := range moved[1:] {
		kept, e := unix.FcntlInt(uintptr(fd), unix.F_DUPFD, 10)
		if e != nil {
			return 0, 0, e
		}
		placed[i] = kept
	}
	return placed[0], placed[1], nil
}

// withListenerDescriptors names the numbers the Host finds its two listening
// sockets at: the flag that says it takes them as inherited descriptors gets
// them as its value. Exactly one such flag must be there.
func withListenerDescriptors(args []string, control, invoke int) ([]string, bool) {
	out := append([]string(nil), args...)
	found := false
	for i, arg := range out {
		if arg == managedListenersFlag {
			if found {
				return nil, false
			}
			out[i] = managedListenersFlag + "=" + strconv.Itoa(control) + "," + strconv.Itoa(invoke)
			found = true
		}
	}
	return out, found
}

func runSystemdExecGate() int {
	invocation := os.Getenv("INVOCATION_ID")
	if !validInvocation(invocation) {
		return 126
	}
	channel, peer, err := systemdGateDescriptors()
	if err != nil {
		return 126
	}
	defer func() {
		if channel >= 0 {
			_ = unix.Close(channel)
		}
	}()
	hello := systemdGateHello{PID: os.Getpid(), Invocation: invocation}
	packet, err := json.Marshal(hello)
	if err != nil {
		return 126
	}
	pidfd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		return 126
	}
	err = unix.Sendmsg(channel, packet, unix.UnixRights(pidfd), nil, unix.MSG_NOSIGNAL)
	_ = unix.Close(pidfd)
	if err != nil {
		return 126
	}
	cfg, received, err := receiveSystemdCommit(channel, peer, hello)
	if err != nil {
		return 126
	}
	// The Host's standard input is /dev/null: the reserved file, still at 3,
	// takes the channel's place, which closes the gate's end of it.
	if err := unix.Dup3(gateReadyFD, channel, 0); err != nil {
		return 126
	}
	channel = -1
	control, invoke, err := placeGateDescriptors(received)
	if err != nil {
		return 126
	}
	args, ok := withListenerDescriptors(cfg.Args, control, invoke)
	if !ok {
		return 126
	}
	cfg.Args = args
	// The unit's user may be kept out of the Host's directory, which the
	// READY writer alone can tell the Manager.
	if err := syscall.Chdir(cfg.WorkingDir); err != nil {
		reportGateFailure(gateChdirFailed, err)
		return 126
	}
	return execGateTarget(cfg)
}

// configureSystemdGatePeer must run before systemd can send HELLO.
func configureSystemdGatePeer(channel int) error {
	kind, err := unix.GetsockoptInt(channel, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil || kind != unix.SOCK_SEQPACKET {
		return errors.New("creator channel is not a seqpacket socket")
	}
	peer, err := unix.Getpeername(channel)
	if err != nil {
		return err
	}
	if _, ok := peer.(*unix.SockaddrUnix); !ok {
		return errors.New("creator channel is not a connected Unix socket")
	}
	return unix.SetsockoptInt(channel, unix.SOL_SOCKET, unix.SO_PASSCRED, 1)
}

// receiveSystemdGateHello uses per-message credentials rather than the
// socketpair creator's SO_PEERCRED to identify the process that sent HELLO. The
// pid and the invocation come from the Hello itself: the pid is the kernel's
// record of the sender and must match the Hello and its pidfd. The uid and gid
// returned are the kernel's record of the sender too, which the caller judges
// and asks PID 1 about, with the same pidfd.
func receiveSystemdGateHello(ctx context.Context, channel *net.UnixConn) (systemdGateHello, unix.Ucred, int, error) {
	var zero systemdGateHello
	var none unix.Ucred
	if ctx == nil || channel == nil {
		return zero, none, -1, errors.New("invalid gate identity")
	}
	if err := ctx.Err(); err != nil {
		return zero, none, -1, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := channel.SetReadDeadline(deadline); err != nil {
			return zero, none, -1, err
		}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); _ = channel.SetReadDeadline(time.Now()) })
	defer func() {
		if !stop() {
			<-done
		}
		_ = channel.SetReadDeadline(time.Time{})
	}()
	data := make([]byte, 256)
	control := make([]byte, unix.CmsgSpace(unix.SizeofUcred)+unix.CmsgSpace(4))
	n, oobn, flags, _, readErr := channel.ReadMsgUnix(data, control)
	messages, err := unix.ParseSocketControlMessage(control[:oobn])
	if err != nil {
		return zero, none, -1, err
	}
	unexpected := false
	var rights []int
	defer func() {
		for _, fd := range rights {
			_ = unix.Close(fd)
		}
	}()
	// A zero-length seqpacket may still carry descriptors on EOF.
	for _, message := range messages {
		if message.Header.Level == unix.SOL_SOCKET && message.Header.Type == unix.SCM_RIGHTS {
			fds, err := unix.ParseUnixRights(&message)
			if err != nil {
				return zero, none, -1, err
			}
			rights = append(rights, fds...)
		}
	}
	if readErr != nil {
		return zero, none, -1, readErr
	}
	var creds *unix.Ucred
	for _, message := range messages {
		switch {
		case message.Header.Level == unix.SOL_SOCKET && message.Header.Type == unix.SCM_CREDENTIALS:
			if creds != nil {
				unexpected = true
				continue
			}
			creds, err = unix.ParseUnixCredentials(&message)
			if err != nil {
				return zero, none, -1, err
			}
		case message.Header.Level == unix.SOL_SOCKET && message.Header.Type == unix.SCM_RIGHTS:
			// Collected above and released on every failed return.
		default:
			unexpected = true
		}
	}
	if flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 || n == 0 || unexpected || len(rights) != 1 || creds == nil || creds.Pid <= 0 {
		return zero, none, -1, errors.New("invalid gate hello credentials or descriptor")
	}
	var hello systemdGateHello
	if err := decodeSystemdPacket(data[:n], &hello); err != nil {
		return zero, none, -1, err
	}
	if hello.PID != int(creds.Pid) || !validInvocation(hello.Invocation) {
		return zero, none, -1, errors.New("gate hello identity mismatch")
	}
	info, err := os.ReadFile(fmt.Sprintf("/proc/self/fdinfo/%d", rights[0]))
	if err != nil || !strings.Contains(string(info), fmt.Sprintf("Pid:\t%d\n", hello.PID)) {
		return zero, none, -1, errors.New("gate pidfd does not match hello")
	}
	if err := unix.PidfdSendSignal(rights[0], 0, nil, 0); err != nil {
		return zero, none, -1, err
	}
	pidfd := rights[0]
	rights = nil
	return hello, *creds, pidfd, nil
}

// sendSystemdGateCommit transfers the ready writer directly to the gate.
// A successful send is a commit and remains so if the caller then disconnects.
// The channel is a SOCK_SEQPACKET socket, whose send is the whole message or
// nothing: an error means nothing reached the gate.
func sendSystemdGateCommit(ctx context.Context, channel *net.UnixConn, hello systemdGateHello, cfg gateConfig, ready *os.File, listeners []*os.File) error {
	if ctx == nil || channel == nil || ready == nil || hello.PID <= 0 || !validInvocation(hello.Invocation) || !validGateConfig(cfg) ||
		len(listeners) != 2 {
		return errors.New("invalid gate commit")
	}
	for _, listener := range listeners {
		if listener == nil {
			return errors.New("invalid gate commit")
		}
	}
	config, err := json.Marshal(cfg)
	if err != nil || len(config) > maxGateConfig {
		return errors.New("invalid gate configuration")
	}
	packet, err := json.Marshal(systemdGateCommit{PID: hello.PID, Invocation: hello.Invocation, Config: config})
	if err != nil || len(packet) > maxSystemdGatePacket {
		return errors.New("invalid gate packet")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := channel.SetWriteDeadline(deadline); err != nil {
			return err
		}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); _ = channel.SetWriteDeadline(time.Now()) })
	defer func() {
		if !stop() {
			<-done
		}
		_ = channel.SetWriteDeadline(time.Time{})
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	descriptors := []int{int(ready.Fd())}
	for _, listener := range listeners {
		descriptors = append(descriptors, int(listener.Fd()))
	}
	rights := unix.UnixRights(descriptors...)
	n, oobn, err := channel.WriteMsgUnix(packet, rights, nil)
	runtime.KeepAlive(ready)
	runtime.KeepAlive(listeners)
	if err != nil {
		return err
	}
	if n != len(packet) || oobn != len(rights) {
		return fmt.Errorf("incomplete gate commit")
	}
	return nil
}
