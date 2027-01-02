package manager

import (
	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/node/domain/hosts"
)

// MaxFetchResponseBody is the largest fetch response body the config can allow.
const MaxFetchResponseBody = hosts.MaxFetchResponseBody

// MaxBindingReadBytes is the largest binding read weight that fits on its own.
func MaxBindingReadBytes(responseBody uint64) uint64 {
	return hosts.MaxBindingReadBytes(responseBody)
}

func hostRooms(pod *supervisor.DedicatedPod, heaps, cost, responseBody uint64) [4]uint64 {
	var podMemory *uint64
	if pod != nil {
		podMemory = &pod.MemoryBytes
	}
	return hosts.Rooms(podMemory, heaps, cost, responseBody, maxInvokeCorrelations)
}
