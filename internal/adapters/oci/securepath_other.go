//go:build !linux || !amd64

package bundle

func closeRootFS(rootFD int) error {
	return ErrSecurePathUnsupported
}

func readRootFile(rootFD int, relativePath string, maxBytes int64) ([]byte, error) {
	return nil, ErrSecurePathUnsupported
}
