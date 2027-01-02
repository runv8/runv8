//go:build linux && amd64

package supervisor

import (
	"encoding/json"
	"strings"
)

// The launch configuration a dedicated gate receives travels in one
// SOCK_SEQPACKET message, which is sent whole or fails (a message larger than
// the socket's send buffer cannot be sent at all). Its size is therefore fixed
// before anything is sent: the arguments and the environment, each string with
// its terminating NUL, take at most half of maxGateConfig (the limit the shared
// path already applies), and the encoded configuration and the whole COMMIT
// packet stay within maxGateConfig and maxSystemdGatePacket (about 65 KB, far
// below any send buffer).

// gateArgumentBytes is what args and env take as they are handed to exec.
func gateArgumentBytes(args, env []string) int {
	total := 0
	for _, value := range args {
		total += len(value) + 1
	}
	for _, value := range env {
		total += len(value) + 1
	}
	return total
}

// validLaunchSize reports whether cfg is small enough for the COMMIT that will
// carry it. It checks sizes only: validGateConfig judges the content.
func validLaunchSize(cfg gateConfig) bool {
	if gateArgumentBytes(cfg.Args, cfg.Env) > maxGateConfig/2 {
		return false
	}
	config, err := json.Marshal(cfg)
	if err != nil || len(config) > maxGateConfig {
		return false
	}
	// The largest pid and a well-formed invocation: the packet cannot be larger.
	packet, err := json.Marshal(systemdGateCommit{PID: 1<<31 - 1, Invocation: strings.Repeat("f", 32), Config: config})
	return err == nil && len(packet) <= maxSystemdGatePacket
}
