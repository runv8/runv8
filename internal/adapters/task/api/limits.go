package api

// Frame limits. A frame is a 4-byte big-endian length and that many bytes of
// JSON envelope; the limits are on the length.
const (
	// RequestMaxBytes is the largest request the Manager accepts.
	RequestMaxBytes = 16 << 10
	// ReplyMaxBytes is the largest reply the Manager sends.
	ReplyMaxBytes = 32 << 10
	// IDMaxBytes is the longest request ID.
	IDMaxBytes = 128
)
