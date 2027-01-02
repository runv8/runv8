//go:build !linux

package launchsvc

import (
	"net"

	"github.com/runv8/runv8/internal/adapters/task/api"
)

func unixPeerIdentity(*net.UnixConn) (PeerIdentity, error) {
	return PeerIdentity{}, api.ErrInvalidConfig
}
