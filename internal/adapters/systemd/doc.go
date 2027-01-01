// Package systembus is a small client for systemd's private socket
// (/run/systemd/private), used to read what PID 1 knows about a unit before the
// product trusts a process placed in it.
//
// It exists because the general D-Bus clients cannot give three things at once:
// every step bounded by a context, descriptor passing on the very connection
// that was checked, and a check that the peer is PID 1. The connection is made
// directly to the socket, authenticated, checked with SO_PEERCRED, and only
// then used. PID 1 closes a private connection that receives a descriptor
// while it is still authenticating, and it does not look at data that arrived
// in the same read as BEGIN until the next event on the socket, so the first
// thing sent after BEGIN is a Peer.Ping without descriptors, repeated until a
// reply proves PID 1 has finished authentication; no descriptor is sent before
// that reply.
//
// A connection is bound to the one context given to Open, which must have a
// deadline: that deadline is the socket's deadline from the first byte until
// Close, and the end of the context aborts whatever is blocked.
//
// The wire format is the public codec of github.com/godbus/dbus/v5. One call
// is outstanding at a time.
package systembus
