package manager

import "github.com/runv8/runv8/internal/supervisor"

const (
	// connectionBytes is what a connection weighs before any head: CONNECTION
	// of the Host's net/front/room.rs.
	connectionBytes = 34 << 10
	// The rooms of a shared Host. The input's also holds what its most calls,
	// 4064, weigh as connections before any head.
	sharedRoomBytes  uint64 = 224 << 20
	sharedInputBytes        = sharedRoomBytes + 4064*connectionBytes
	// leastWaitingBytes is the least the room of the waiting connections of a
	// dedicated Host is. It holds all the requests one container takes at a time
	// while their bodies are still on the way, each counting its connection, the
	// largest body (MAX_REQUEST_BODY of the Host's net/front.rs) and 8 KiB
	// (MAX_READ of its net/front/room.rs) for what a head of a few dozen lines
	// adds. With larger heads, or an answer being sent beside them, it does not
	// hold them all.
	leastWaitingBytes uint64 = maxInvokeCorrelations * (connectionBytes + 512<<10 + 8<<10)
	// fetchHeadBytes is what a fetch() holds before the body of its response,
	// rounded up: with the largest request and response heads, the largest
	// request body and the connection it is about 3.4 MiB at most. A URL that
	// grows as it is percent-encoded is in that: a path of more than 64 KiB as
	// sent is not sent.
	fetchHeadBytes uint64 = 4 << 20
	// MaxFetchResponseBody is the most the config file may allow a response body
	// of fetch(): what one task can take of the room of a shared Host.
	MaxFetchResponseBody = sharedRoomBytes/2 - fetchHeadBytes
)

// leastFetchBytes is the least the room of fetch() of a dedicated Host is, with
// response bodies of up to responseBody bytes. A task takes more only while what
// it then holds is no more than was free, so as the buffer of a chunked body
// grows it needs twice what it holds before the body, and twice the body.
func leastFetchBytes(responseBody uint64) uint64 { return 2 * (fetchHeadBytes + responseBody) }

// MaxBindingReadBytes is the largest binding read weight that can fit by itself
// in the fetch room of either a shared Host or the smallest dedicated Host.
func MaxBindingReadBytes(responseBody uint64) uint64 {
	return leastFetchBytes(min(responseBody, MaxFetchResponseBody)) / 2
}

// hostRooms is the sizes of a Host's four rooms, in bytes: the input of the
// calls, the answers, the connections that wait and fetch(). The first two are
// the same for every Host: a task is refused what would make it hold more of a
// room than is free, so one that takes piece by piece gets about half of a
// room, and smaller rooms would refuse the requests and answers a container is
// to take, however small its Pod. The other two are sized from the Pod: a
// dedicated Host has for each of them a third of what its Pod's memory limit
// leaves beside the heaps of its tasks and its own cost (cost), no more than a
// shared Host and no less than leastWaitingBytes and leastFetchBytes. With
// those floors, these rooms and the heaps can come to more than a small Pod's
// limit.
func hostRooms(pod *supervisor.DedicatedPod, heaps, cost, responseBody uint64) [4]uint64 {
	waiting, fetch := sharedRoomBytes, sharedRoomBytes
	if pod != nil {
		share := (pod.MemoryBytes - min(pod.MemoryBytes, heaps+cost)) / 3
		waiting = max(leastWaitingBytes, min(share, sharedRoomBytes))
		fetch = max(leastFetchBytes(responseBody), min(share, sharedRoomBytes))
	}
	return [4]uint64{sharedInputBytes, sharedRoomBytes, waiting, fetch}
}
