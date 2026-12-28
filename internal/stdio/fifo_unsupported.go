//go:build !linux

package stdio

import "context"

func openBackend(context.Context, Paths) (sinkBackend, error) {
	return nil, ErrUnsupportedPlatform
}
