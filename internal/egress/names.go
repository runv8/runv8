package egress

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// names is what a Pod's /etc/hosts and /etc/resolv.conf say.
type names struct {
	hosts    map[string][]netip.Addr
	servers  []netip.Addr
	search   []string
	ndots    int
	timeout  time.Duration
	attempts int
}

const maxNameFile = 64 << 10

// podNames reads, once for a task, the files its app container has as
// /etc/hosts and /etc/resolv.conf.
func (t *task) podNames() *names {
	t.namesOnce.Do(func() { t.names = readNames(t.bundle) })
	return &t.names
}

func readNames(bundle string) names {
	var config struct {
		Mounts []struct {
			Destination string `json:"destination"`
			Source      string `json:"source"`
		} `json:"mounts"`
	}
	// A task with a module given inline has no bundle, and no names.
	if filepath.IsAbs(bundle) {
		if data, err := readLimited(filepath.Join(bundle, "config.json"), 4<<20); err == nil {
			_ = json.Unmarshal(data, &config)
		}
	}
	var hosts, resolv []byte
	for _, mount := range config.Mounts {
		switch mount.Destination {
		case "/etc/hosts":
			hosts, _ = readLimited(mount.Source, maxNameFile)
		case "/etc/resolv.conf":
			resolv, _ = readLimited(mount.Source, maxNameFile)
		}
	}
	return parseNames(string(hosts), string(resolv))
}

// readLimited reads a regular file of at most limit bytes.
func readLimited(path string, limit int64) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, fmt.Errorf("%s is not a file of at most %d bytes", path, limit)
	}
	return io.ReadAll(io.LimitReader(file, limit))
}

func parseNames(hosts, resolv string) names {
	n := names{hosts: make(map[string][]netip.Addr), ndots: 1, timeout: 5 * time.Second, attempts: 2}
	for _, line := range strings.Split(hosts, "\n") {
		line, _, _ = strings.Cut(line, "#")
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		address, err := netip.ParseAddr(fields[0])
		if err != nil {
			continue
		}
		for _, name := range fields[1:] {
			name = strings.ToLower(name)
			n.hosts[name] = append(n.hosts[name], address)
		}
	}
	for _, line := range strings.Split(resolv, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "nameserver":
			if address, err := netip.ParseAddr(fields[1]); err == nil && len(n.servers) < 3 {
				n.servers = append(n.servers, address)
			}
		case "search", "domain":
			n.search = nil
			for _, domain := range fields[1:] {
				if domain = strings.Trim(domain, "."); domain != "" {
					n.search = append(n.search, strings.ToLower(domain))
				}
			}
		case "options":
			for _, option := range fields[1:] {
				name, value, _ := strings.Cut(option, ":")
				number, err := strconv.Atoi(value)
				if err != nil || number < 0 {
					continue
				}
				switch name {
				case "ndots":
					n.ndots = min(number, 15)
				case "timeout":
					n.timeout = time.Duration(max(1, min(number, 30))) * time.Second
				case "attempts":
					n.attempts = max(1, min(number, 5))
				}
			}
		}
	}
	return n
}

// lookup returns the addresses of name: the literal address, those of the
// hosts file, or those the Pod's name servers give for the first name of the
// search list that has one.
func (n *names) lookup(ctx context.Context, ns *os.File, name string) ([]netip.Addr, error) {
	if address, err := netip.ParseAddr(name); err == nil {
		return []netip.Addr{address}, nil
	}
	absolute := strings.HasSuffix(name, ".")
	plain := strings.TrimSuffix(name, ".")
	if addresses := n.hosts[plain]; len(addresses) > 0 {
		return addresses, nil
	}
	candidates := []string{plain}
	if !absolute {
		var searched []string
		for _, domain := range n.search {
			searched = append(searched, plain+"."+domain)
		}
		if strings.Count(plain, ".") >= n.ndots {
			candidates = append(candidates, searched...)
		} else {
			candidates = append(searched, plain)
		}
	}
	if len(n.servers) == 0 {
		return nil, errors.New("the Pod has no name server")
	}
	var last error
	for _, candidate := range candidates {
		addresses, err := n.query(ctx, ns, candidate)
		if len(addresses) > 0 {
			return addresses, nil
		}
		last = err
		if ctx.Err() != nil {
			break
		}
	}
	if last == nil {
		last = fmt.Errorf("%q has no address", name)
	}
	return nil, last
}

const (
	typeA    = 1
	typeAAAA = 28
)

// query asks the servers, in turn, for the IPv4 and IPv6 addresses of name.
// No address and no error: the name has none.
func (n *names) query(ctx context.Context, ns *os.File, name string) ([]netip.Addr, error) {
	var last error
	for range n.attempts {
		for _, server := range n.servers {
			var addresses []netip.Addr
			answered := true
			for _, kind := range []uint16{typeA, typeAAAA} {
				found, err := n.ask(ctx, ns, server, name, kind)
				if err != nil {
					last, answered = err, false
					break
				}
				addresses = append(addresses, found...)
			}
			if answered || len(addresses) > 0 {
				return addresses, nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
	}
	return nil, last
}

// question is a query for name with one question.
func question(id uint16, name string, kind uint16) ([]byte, error) {
	message := binary.BigEndian.AppendUint16(nil, id)
	// Recursion desired, one question.
	message = append(message, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0)
	for _, label := range strings.Split(name, ".") {
		if len(label) == 0 || len(label) > 63 {
			return nil, fmt.Errorf("%q is not a domain name", name)
		}
		message = append(append(message, byte(len(label))), label...)
	}
	message = append(message, 0)
	message = binary.BigEndian.AppendUint16(message, kind)
	return binary.BigEndian.AppendUint16(message, 1), nil
}

func (n *names) ask(ctx context.Context, ns *os.File, server netip.Addr, name string, kind uint16) ([]netip.Addr, error) {
	var id [2]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	sent, err := question(binary.BigEndian.Uint16(id[:]), name, kind)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, n.timeout)
	defer cancel()
	answer, truncated, err := exchange(ctx, ns, unix.SOCK_DGRAM, netip.AddrPortFrom(server, 53), sent)
	if err == nil && truncated {
		answer, _, err = exchange(ctx, ns, unix.SOCK_STREAM, netip.AddrPortFrom(server, 53), sent)
	}
	if err != nil {
		return nil, err
	}
	return answer, nil
}

// exchange sends one query and reads its answer, over UDP or TCP.
func exchange(ctx context.Context, ns *os.File, kind int, server netip.AddrPort, query []byte) (addresses []netip.Addr, truncated bool, err error) {
	socket, err := connected(ctx, ns, kind, 0, server)
	if err != nil {
		return nil, false, err
	}
	defer socket.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := socket.SetDeadline(deadline); err != nil {
			return nil, false, err
		}
	}
	stop := context.AfterFunc(ctx, func() { _ = socket.SetDeadline(time.Unix(1, 0)) })
	defer stop()
	message := query
	if kind == unix.SOCK_STREAM {
		message = append(binary.BigEndian.AppendUint16(nil, uint16(len(query))), query...)
	}
	if _, err := socket.Write(message); err != nil {
		return nil, false, err
	}
	buffer := make([]byte, 4096)
	for {
		var reply []byte
		if kind == unix.SOCK_STREAM {
			var length [2]byte
			if _, err := io.ReadFull(socket, length[:]); err != nil {
				return nil, false, err
			}
			reply = make([]byte, binary.BigEndian.Uint16(length[:]))
			if _, err := io.ReadFull(socket, reply); err != nil {
				return nil, false, err
			}
		} else {
			read, err := socket.Read(buffer)
			if err != nil {
				return nil, false, err
			}
			reply = buffer[:read]
		}
		addresses, truncated, mine, err := parseAnswer(reply, query)
		// A datagram that answers another query is passed over.
		if mine || kind == unix.SOCK_STREAM {
			return addresses, truncated, err
		}
	}
}

// parseAnswer reads the addresses of an answer to query. mine is false for a
// message that answers something else.
func parseAnswer(reply, query []byte) (addresses []netip.Addr, truncated, mine bool, err error) {
	if len(reply) < len(query) || reply[0] != query[0] || reply[1] != query[1] || reply[2]&0x80 == 0 ||
		!strings.EqualFold(string(reply[12:len(query)]), string(query[12:])) {
		return nil, false, false, errors.New("the answer is for another query")
	}
	truncated = reply[2]&0x02 != 0
	switch code := reply[3] & 0x0f; code {
	case 0:
	case 3: // no such name
		return nil, false, true, nil
	default:
		return nil, false, true, fmt.Errorf("the name server answered with error %d", code)
	}
	at := len(query)
	for range binary.BigEndian.Uint16(reply[6:]) {
		// The owner's name: labels, ended by zero or by a pointer.
		for at < len(reply) && reply[at] != 0 && reply[at]&0xc0 != 0xc0 {
			at += 1 + int(reply[at])
		}
		if at < len(reply) && reply[at] != 0 {
			at++
		}
		at++
		if at+10 > len(reply) {
			return addresses, truncated, true, nil
		}
		kind := binary.BigEndian.Uint16(reply[at:])
		length := int(binary.BigEndian.Uint16(reply[at+8:]))
		at += 10
		if at+length > len(reply) {
			return addresses, truncated, true, nil
		}
		if kind == typeA && length == 4 || kind == typeAAAA && length == 16 {
			if address, ok := netip.AddrFromSlice(reply[at : at+length]); ok {
				addresses = append(addresses, address)
			}
		}
		at += length
	}
	return addresses, truncated, true, nil
}
