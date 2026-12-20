//go:build !linux || !amd64

package bundle

func ProbeBirthTime(string) error { return ErrSecurePathUnsupported }
func readConfig(string) ([]byte, Identity, int, error) {
	return nil, Identity{}, -1, ErrSecurePathUnsupported
}
