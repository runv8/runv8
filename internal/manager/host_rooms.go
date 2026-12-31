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
)

// hostRooms is the sizes of a Host's three rooms, in bytes: the input of the
// calls, the answers and the connections that wait. The first two are the same
// for every Host: a task is refused what would make it hold more of a room than
// is free, so one that takes piece by piece gets about half of a room, and
// smaller rooms would refuse the requests and answers a container is to take,
// however small its Pod. The waiting connections are sized from the Pod: a
// dedicated Host has for them a third of what its Pod's memory limit leaves
// beside the heaps of its tasks and its own cost (cost), no more than a shared
// Host and no less than leastWaitingBytes. With that floor, this room and the
// heaps can come to more than a small Pod's limit.
func hostRooms(pod *supervisor.DedicatedPod, heaps, cost uint64) [3]uint64 {
	waiting := sharedRoomBytes
	if pod != nil {
		share := (pod.MemoryBytes - min(pod.MemoryBytes, heaps+cost)) / 3
		waiting = max(leastWaitingBytes, min(share, sharedRoomBytes))
	}
	return [3]uint64{sharedInputBytes, sharedRoomBytes, waiting}
}
