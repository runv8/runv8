// Package hostpool is the Host pool: it starts one Host process per sharing
// group, holds the connection to it (Backend), receives its events
// (EventPumps), allocates and retires its socket directory and pins its
// sockets. Its lock contract with the Manager is written on Pool and
// EventPumps.
//
// # Lock order
//
// A lock may be held while a lock after it is taken, never the reverse:
//
//   - The Manager's Host-exit slot, then Manager.mu, then the pool's mu, then
//     its socketPinMu. The Host-exit slot is also taken directly before
//     socketPinMu.
//   - The event pumps' mu (EventPumps), then Manager.mu, then the pool's mu:
//     the pumps run the callbacks they are given (the current-task check,
//     quiescence, forgetting a retired Host) with their mu held, and those
//     take Manager.mu and the pool's mu.
//   - A Host call gate's mu (CallGate) is held alone.
//   - The Manager's dump holds Manager.mu, the pool's mu (WithGroupsHeld) and
//     socketPinMu (DumpRecords, read), and under them the Pod front
//     registry's mu, the control socket owner's mu and the supervisor's table
//     lock. No other holder of socketPinMu takes a lock.
//
// The same order, with the Manager's other locks, is in the manager package
// comment.
//
// The Host pool imports neither the Manager nor another role: its user drives
// it through its methods and the interfaces it declares (Processes,
// EventHandler).
package hostpool
