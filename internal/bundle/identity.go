package bundle

// FileIdentity distinguishes inode reuse as well as a different file.
// Birth time is mandatory; it is never replaced by mtime or a clock reading.
type FileIdentity struct {
	Device       uint64 `json:"device"`
	Inode        uint64 `json:"inode"`
	BirthSeconds int64  `json:"birth_seconds"`
	BirthNanos   uint32 `json:"birth_nanos"`
}

// Identity describes the directory and the exact config bytes that were parsed.
// ConfigSHA256 is separate from Bundle.Digest, which covers module bytes.
type Identity struct {
	Directory    FileIdentity `json:"directory"`
	Config       FileIdentity `json:"config"`
	ConfigSHA256 string       `json:"config_sha256"`
}
