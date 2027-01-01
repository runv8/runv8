// Package podfront is the Pod front: each sandbox's Front listens in the Pod's
// network namespace and answers the Pod's HTTP requests through the call the
// Manager installs (SetInvoke). The Registry starts and stops a sandbox's
// Front as a run of the Manager and keeps its record.
//
// The Pod front imports neither the Manager nor another role. The wiring
// package connects it to the Manager (SetInvoke and the Manager's interfaces).
package podfront
