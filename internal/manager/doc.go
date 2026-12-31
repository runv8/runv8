// Package manager is the runv8 Manager: it owns task, sandbox and Host state,
// serves the task services over its IPC server, and retires what a Pod leaves behind.
//
// # Lock order
//
// A lock may be held while a lock after it is taken, never the reverse. This
// is the order the code uses (read from the code, not a design):
//
//   - The Host-exit slot (lockHostExit), then Manager.mu, then the Host pool's
//     mu. The pool's mu is taken with a plain Lock on the Host-exit paths and
//     when a refused Create reports what blocks its group (GroupHostHeld);
//     an RSS sample takes it by polling TryLock (lockHostPoolUntil), with
//     Manager.mu not held: Create and the observer read the sample first and
//     take Manager.mu after it. The Host-exit slot is also taken before
//     Manager.rssMu.
//   - IPCServer.mu, then a taskServiceBootstrapState's mu, then Manager.mu.
//     IPCServer.mu is also held directly across Manager.mu (registerOwnerConn,
//     a DeleteDead's decisions: lockDeadDelete) and across an rpcConn's mu
//     (quiesceSandboxIPC).
//   - The launcher transport's accept loop takes IPCServer.mu itself (the gate
//     it is given) to read whether the server stopped and to start a
//     connection's worker, with nothing taken under it; a launcher
//     connection's mu (launchsvc.Conn) is held alone. The transport calls the
//     server (its handler) with neither held.
//   - A task service's lock of its list of client Waits is taken last: under
//     Manager.mu when a delete launcher's Delete is decided
//     (TaskServiceIdentity.HeldAll), and alone by the task service, with
//     nothing taken under it.
//   - A DirectOwner's mu is taken last, with nothing taken under it.
//     IPCServer.mu is held across it (quiesceSandboxIPC).
//   - A console record queue's lock (logbuf.Buffer: the Host client's, a
//     DirectOwner's) is taken last, with nothing taken under it. The Host
//     client's admission takes Manager.mu without it.
//   - The Host event pumps' mu, then Manager.mu, then the Host pool's mu. The
//     pumps' mu is held across Manager.mu when a pump starts (the current-task
//     check) and when a Host's events are quiesced, and across Manager.mu and
//     the pool's mu when a retired Host is forgotten
//     (forgetRetiredHostBookkeeping). It is never taken under IPCServer.mu.
//   - The Host-exit slot is never held together with IPCServer.mu or the Host
//     event pumps' mu.
//   - Manager.workerMu is taken last, with nothing taken under it. It is
//     taken under the Host-exit slot, Manager.mu, IPCServer.mu and a
//     taskServiceBootstrapState's mu.
//   - A Host call gate's mu is taken last: under Manager.mu when a Host's end
//     begins and closes it, and alone by the calls and the end's drain, with
//     nothing taken under it.
//   - Manager.mu, then Manager.rssMu: an RSS observer's deregistration and a
//     Host record's drop check (dropHostLifeIfUnnamedLocked) read the
//     observers under Manager.mu. IPCServer.mu, then Manager.rssMu: the
//     server's Stop ends the Manager's lifetime (BeginClose) under
//     IPCServer.mu.
//   - The SIGUSR1 dump (Dump) holds, one inside the other, Manager.mu, the
//     Host pool's mu, its socketPinMu (read), the Front Registry's mu, the
//     control socket owner's mu and the supervisor's table lock. Every other
//     holder of socketPinMu, the Registry's mu, the owner's mu or the table
//     lock takes none of the locks before it in that list.
//
// Manager.mu is sometimes taken by polling TryLock until a deadline
// (lockForStats); that wait still follows the order
// above.
package manager
