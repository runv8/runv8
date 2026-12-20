package placement

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/fsguard"
	"golang.org/x/sys/unix"
)

// GatewayActivation carries the assignment and startup parameters for one sandbox.
type GatewayActivation struct {
	Assignment     SandboxAssignment `json:"assignment"`
	BundleDir      string            `json:"bundle_dir"`
	ConfigSHA256   string            `json:"config_sha256"`
	LogLevel       string            `json:"log_level"`
	RuntimeHandler string            `json:"runtime_handler"`
	// HostGroup and ByImage are the placement Manager's Decision for the sandbox:
	// the Gateway registers the sandbox in that group and decides nothing itself.
	HostGroup      string `json:"host_group"`
	ByImage        bool   `json:"by_image"`
	ExpiryUnixNano int64  `json:"expiry_unix_nano"`
	HasHTTPFD      bool   `json:"has_http_fd"`
}

func (a GatewayActivation) validate() error {
	if err := a.Assignment.validate(a.Assignment.SandboxID); err != nil {
		return err
	}
	if !fsguard.ValidID(a.HostGroup) {
		return fmt.Errorf("invalid host group")
	}
	if len(a.ConfigSHA256) != 64 || strings.Trim(a.ConfigSHA256, "0123456789abcdef") != "" {
		return fmt.Errorf("invalid config digest")
	}
	if !utf8.ValidString(a.BundleDir) || !filepath.IsAbs(a.BundleDir) || filepath.Clean(a.BundleDir) != a.BundleDir || len(a.BundleDir) > fsguard.MaxPathBytes || strings.IndexByte(a.BundleDir, 0) >= 0 || (a.LogLevel != "" && a.LogLevel != "debug") || !utf8.ValidString(a.RuntimeHandler) || strings.IndexByte(a.RuntimeHandler, 0) >= 0 || a.ExpiryUnixNano <= time.Now().UnixNano() {
		return fmt.Errorf("invalid gateway activation")
	}
	return nil
}

// SendGatewayActivation transfers duplicates of the lock and optional HTTP FD.
// The sender retains ownership even when sending fails.
func SendGatewayActivation(conn *net.UnixConn, a GatewayActivation, fds []int) error {
	_, err := SendGatewayActivationAttempt(conn, a, fds)
	return err
}

// SendGatewayActivationAttempt reports whether the packet write was attempted.
// Once attempted, an error does not establish whether the peer received it.
func SendGatewayActivationAttempt(conn *net.UnixConn, a GatewayActivation, fds []int) (bool, error) {
	if err := a.validate(); err != nil {
		return false, err
	}
	if len(fds) != 1+boolInt(a.HasHTTPFD) {
		return false, fmt.Errorf("activation descriptor count mismatch")
	}
	data, err := json.Marshal(a)
	if err != nil {
		return false, err
	}
	return sendFDs(conn, data, fds)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// strictObject rejects missing, unknown, duplicate and null fields.
func strictObject(data []byte, fields map[string]any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	t, err := d.Token()
	if err != nil || t != json.Delim('{') {
		return fmt.Errorf("invalid activation object")
	}
	seen := map[string]bool{}
	for d.More() {
		t, err = d.Token()
		if err != nil {
			return err
		}
		key, ok := t.(string)
		if !ok || seen[key] {
			return fmt.Errorf("duplicate activation field")
		}
		dst, ok := fields[key]
		if !ok {
			return fmt.Errorf("unknown activation field %q", key)
		}
		seen[key] = true
		var raw json.RawMessage
		if err = d.Decode(&raw); err != nil {
			return err
		}
		if bytes.Equal(raw, []byte("null")) {
			return fmt.Errorf("null activation field")
		}
		if err = json.Unmarshal(raw, dst); err != nil {
			return err
		}
	}
	if _, err = d.Token(); err != nil {
		return err
	}
	if len(seen) != len(fields) {
		return fmt.Errorf("missing activation field")
	}
	if _, err = d.Token(); err != io.EOF {
		return fmt.Errorf("trailing activation data")
	}
	return nil
}

// ReceiveGatewayActivation verifies the current assignment and held lock.
// On success the caller owns the returned CLOEXEC FDs in lock, HTTP order;
// on any error all received FDs are closed.
func ReceiveGatewayActivation(conn *net.UnixConn, path, root string) (GatewayActivation, []int, error) {
	var a GatewayActivation
	data, fds, err := receiveFDs(conn, 1, 2)
	if err != nil {
		return a, nil, err
	}
	ok := false
	defer func() {
		if !ok {
			for _, fd := range fds {
				_ = unix.Close(fd)
			}
		}
	}()
	var assignment json.RawMessage
	if !utf8.Valid(data) {
		return a, nil, fmt.Errorf("invalid activation UTF-8")
	}
	err = strictObject(data, map[string]any{"assignment": &assignment, "bundle_dir": &a.BundleDir, "config_sha256": &a.ConfigSHA256, "log_level": &a.LogLevel, "runtime_handler": &a.RuntimeHandler, "host_group": &a.HostGroup, "by_image": &a.ByImage, "expiry_unix_nano": &a.ExpiryUnixNano, "has_http_fd": &a.HasHTTPFD})
	if err != nil {
		return a, nil, err
	}
	r := &a.Assignment
	err = strictObject(assignment, map[string]any{"sandbox_id": &r.SandboxID, "assignment_id": &r.AssignmentID, "gateway_generation": &r.GatewayGeneration, "socket_path": &r.SocketPath, "socket_dev": &r.SocketDev, "socket_ino": &r.SocketIno})
	if err != nil {
		return a, nil, err
	}
	if err = a.validate(); err != nil {
		return a, nil, err
	}
	if len(fds) != 1+boolInt(a.HasHTTPFD) {
		return a, nil, fmt.Errorf("activation descriptor count mismatch")
	}
	dir, name, err := sandboxLockDir(path, root, r.SandboxID)
	if err != nil {
		return a, nil, err
	}
	defer unix.Close(dir)
	if err = checkSandboxLock(dir, name, fds[0]); err != nil {
		return a, nil, err
	}
	actual, err := loadSandboxAssignment(dir, r.SandboxID, nil, nil)
	if err != nil {
		return a, nil, err
	}
	if actual != *r {
		return a, nil, fmt.Errorf("activation assignment changed: %w", unix.ESTALE)
	}
	if err = a.validate(); err != nil {
		return a, nil, err
	}
	ok = true
	return a, fds, nil
}
