// Package api is the runv8 runtime's local management API contract: the
// envelope, method names, frame limits, the frame layout, the
// direction-specific codecs, the error sentinels and codes, the validators the
// adapter side needs, and the request/response DTOs.
//
// It depends on the Go standard library only. The Manager (server) and the
// launcher (client) both use it; a connection carries one request and
// one reply. The protocol is version 2, pre-1.0, and not stable.
package api
