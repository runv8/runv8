package api

// Runtime methods: Message.Method of the launcher's two socket calls
// (BootstrapEnsureTaskService, DeleteDead), and the call names of the Manager's
// in-process handle.
const (
	MethodCreate = "Create"
	MethodStart  = "Start"
	// MethodInvoke names an invocation in records; the Manager serves it to
	// each sandbox's Front in-process, not over the socket.
	MethodInvoke       = "Invoke"
	MethodStop         = "Stop"
	MethodWait         = "Wait"
	MethodState        = "State"
	MethodLookupTask   = "LookupTask"
	MethodDelete       = "Delete"
	MethodAbortCreate  = "AbortCreate"
	MethodFinalizeTask = "FinalizeTask"
	// MethodStats reads what an app task's isolate uses (AppStats).
	MethodStats = "Stats"
	// MethodAwaitTaskGone waits until a task's record is ended (finalized).
	MethodAwaitTaskGone = "AwaitTaskGone"
)

// Adapter methods: Pod and task service concepts the runtime serves for the launcher
// and the task service; they are not the runtime's own.
const (
	MethodBootstrapEnsureTaskService       = "BootstrapEnsureTaskService"
	MethodDeleteDead                       = "DeleteDead"
	MethodTaskServiceContact               = "TaskServiceContact"
	MethodReadPodCgroup                    = "ReadPodCgroup"
	MethodRegisterOwner                    = "RegisterOwner"
	MethodPublishTaskServiceSocket         = "PublishTaskServiceSocket"
	MethodBeginTaskServiceSocketRetirement = "BeginTaskServiceSocketRetirement"
	MethodClearTaskServiceSocket           = "ClearTaskServiceSocket"
)

// CallKindForMethod returns the concurrency class of a method's call in the
// Manager's in-process handle, or 0 for an unknown method.
func CallKindForMethod(method string) CallKind {
	switch method {
	case MethodCreate, MethodStart:
		return CallWork
	case MethodWait, MethodAwaitTaskGone:
		return CallWait
	case MethodStop, MethodAbortCreate, MethodDelete, MethodFinalizeTask, MethodBootstrapEnsureTaskService, MethodRegisterOwner,
		MethodPublishTaskServiceSocket, MethodBeginTaskServiceSocketRetirement, MethodClearTaskServiceSocket, MethodDeleteDead:
		return CallControl
	case MethodState, MethodLookupTask, MethodTaskServiceContact, MethodReadPodCgroup, MethodStats:
		return CallSnapshot
	default:
		return 0
	}
}
