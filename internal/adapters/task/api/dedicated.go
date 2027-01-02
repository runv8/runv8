package api

// DedicatedRuntimeHandler is the runtime handler of a Pod that runs on a Host
// of its own, in its Pod's cgroup. The launcher learns it from its executable
// name, and every Manager role decides by it which Pods it takes; this is the
// one place the string is written.
const DedicatedRuntimeHandler = "runv8-dedicated"

// SharedRuntimeHandler is the runtime handler of a Pod that shares a Host with
// others, as far as the administrator's policy lets it. It and
// DedicatedRuntimeHandler are the only handlers a runv8 Manager takes.
const SharedRuntimeHandler = "runv8-shared"
