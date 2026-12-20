//go:build !linux

package stdio

import "context"

func openBackend(context.Context, Paths, Observer) (sinkBackend, error) {
	return nil, ErrUnsupportedPlatform
}
