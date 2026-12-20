// Package taskservice is the task service containerd calls for each Pod
// sandbox: the Manager runs it in its own process, where it serves
// containerd's task API on the sandbox's task socket and asks the Manager to
// create, start and delete the tasks. The launcher binary uses its launch
// half, which asks the Manager for that socket and prints its address.
//
// The task service imports neither the Manager nor another role: it reaches
// the Manager only through the ManagerClient and ManagerRegistrar it is given.
package taskservice
