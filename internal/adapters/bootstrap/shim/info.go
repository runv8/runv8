package shim

import (
	"io"

	"github.com/containerd/containerd/api/types"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/runv8/runv8/internal/version"
)

const (
	runtimeName = "io.containerd.runv8.v2"
	// featuresTypeURL is the type URL containerd registers for the features
	// document of the OCI runtime spec, which is carried as JSON.
	featuresTypeURL = "types.containerd.io/opencontainers/runtime-spec/1/features/Features"
	// ociFeatures says that runv8 takes no idmapped mount, so containerd refuses a
	// container that asks for one. It names no user namespace either: the CRI then
	// reports neither user namespaces nor recursive read-only mounts for runv8.
	// linux must be there: containerd reads mountExtensions through it.
	ociFeatures = `{"linux":{"mountExtensions":{"idmap":{"enabled":false}}}}`
)

// writeRuntimeInfo answers -info, with which containerd asks a runtime's binary
// what it is: a containerd.types.RuntimeInfo. The runtime options containerd
// writes to stdin change nothing in it and are not read.
func writeRuntimeInfo(stdout io.Writer) error {
	data, err := proto.Marshal(&types.RuntimeInfo{
		Name:     runtimeName,
		Version:  &types.RuntimeVersion{Version: version.Build()},
		Features: &anypb.Any{TypeUrl: featuresTypeURL, Value: []byte(ociFeatures)},
	})
	if err != nil {
		return err
	}
	n, err := stdout.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return err
}
