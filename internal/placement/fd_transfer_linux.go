package placement

import (
	"errors"
	"fmt"
	"net"

	"golang.org/x/sys/unix"
)

const maxTransferPayload = 16 * 1024

// checkTransferConn checks both ends' credentials and the packet boundary.
func checkTransferConn(conn *net.UnixConn) error {
	if conn == nil || unix.Geteuid() != 0 {
		return errors.New("fd transfer requires a root Unix connection")
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var checkErr error
	err = raw.Control(func(fd uintptr) {
		var typ int
		typ, checkErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_TYPE)
		if checkErr != nil {
			return
		}
		if typ != unix.SOCK_SEQPACKET {
			checkErr = errors.New("fd transfer requires SOCK_SEQPACKET")
			return
		}
		var cred *unix.Ucred
		cred, checkErr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if checkErr == nil && cred.Uid != 0 {
			checkErr = errors.New("fd transfer peer is not root")
		}
	})
	if err != nil {
		return err
	}
	return checkErr
}

// SendFDs sends one nonempty payload and one or two descriptors in one packet.
// The sender retains ownership of its descriptors, including after success.
// A send error does not prove that the peer failed to receive the packet.
func SendFDs(conn *net.UnixConn, payload []byte, fds []int) error {
	_, err := sendFDs(conn, payload, fds)
	return err
}

// sendFDs reports whether the packet write was attempted, including on error.
func sendFDs(conn *net.UnixConn, payload []byte, fds []int) (bool, error) {
	if len(payload) == 0 || len(payload) > maxTransferPayload || (len(fds) != 1 && len(fds) != 2) {
		return false, errors.New("invalid fd transfer payload or descriptor count")
	}
	for _, fd := range fds {
		if fd < 0 {
			return false, errors.New("invalid fd transfer descriptor")
		}
	}
	if err := checkTransferConn(conn); err != nil {
		return false, err
	}
	oob := unix.UnixRights(fds...)
	n, oobn, err := conn.WriteMsgUnix(payload, oob, nil)
	if err != nil {
		return true, err
	}
	if n != len(payload) || oobn != len(oob) {
		return true, errors.New("incomplete fd transfer send")
	}
	return true, nil
}

// ReceiveFDs receives one packet with exactly expected descriptors (one or two).
// On success the caller owns the returned CLOEXEC descriptors; on error all
// descriptors delivered by the kernel are closed. Payload semantics and the
// identities and types of the descriptors must be validated by the caller.
func ReceiveFDs(conn *net.UnixConn, expected int) ([]byte, []int, error) {
	if expected != 1 && expected != 2 {
		return nil, nil, errors.New("invalid expected descriptor count")
	}
	return receiveFDs(conn, expected, expected)
}

func receiveFDs(conn *net.UnixConn, min, max int) ([]byte, []int, error) {
	if err := checkTransferConn(conn); err != nil {
		return nil, nil, err
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return nil, nil, err
	}
	payload := make([]byte, maxTransferPayload)
	// Linux permits up to 253 descriptors in one SCM_RIGHTS message.
	oob := make([]byte, unix.CmsgSpace(253*4)+unix.CmsgSpace(unix.SizeofUcred))
	var n, oobn, flags int
	var recvErr error
	err = raw.Read(func(fd uintptr) bool {
		n, oobn, flags, _, recvErr = unix.Recvmsg(int(fd), payload, oob, unix.MSG_CMSG_CLOEXEC)
		return recvErr != unix.EAGAIN && recvErr != unix.EWOULDBLOCK
	})
	if err != nil {
		return nil, nil, err
	}
	if recvErr != nil {
		return nil, nil, recvErr
	}
	var fds []int
	valid := true
	messages := 0
	for rest := oob[:oobn]; len(rest) > 0; {
		hdr, data, next, parseErr := unix.ParseOneSocketControlMessage(rest)
		if parseErr != nil {
			valid = false
			break
		}
		messages++
		if hdr.Level == unix.SOL_SOCKET && hdr.Type == unix.SCM_RIGHTS {
			m := unix.SocketControlMessage{Header: hdr, Data: data}
			rights, rightsErr := unix.ParseUnixRights(&m)
			fds = append(fds, rights...)
			if rightsErr != nil || len(data)%4 != 0 {
				valid = false
			}
		} else {
			valid = false
		}
		rest = next
	}
	if !valid || messages != 1 || len(fds) < min || len(fds) > max || n == 0 || n > len(payload) || flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 {
		for _, fd := range fds {
			_ = unix.Close(fd)
		}
		return nil, nil, fmt.Errorf("invalid fd transfer packet (payload=%d descriptors=%d flags=%#x)", n, len(fds), flags)
	}
	return payload[:n], fds, nil
}
