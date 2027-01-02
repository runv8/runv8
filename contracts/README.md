# Runtime contracts

[日本語](README.ja.md)

This guide follows the requests and results in runv8 v0.2.2. A **sandbox** is the container runtime's
record for a Pod and its network environment. A **task** is a container as seen through the runtime's
task API. A **Host** is a Linux process that runs app tasks in V8 **isolates**, each with its own
JavaScript execution state. A **Front** is the HTTP entry point in the Pod's network namespace.

## From a Pod to a running app

1. Kubelet asks containerd or CRI-O to set up the Pod. The runtime gives the shim an OCI bundle,
   a directory with launch metadata such as the container type and sandbox ID. On `start` the shim
   asks for the sandbox's TaskService and prints its socket address. The runtime then calls
   `Create`, `Start`, `State`, `Kill`, `Wait` and `Delete` on that TaskService inside the Manager.
2. In the Gateway layout, the placement Manager chooses the scope and Host group for a shared
   sandbox and records the sandbox's assignment to the Gateway for that scope. The Gateway uses
   the Host group and the flag for grouping by module sent separately in the handoff. If the
   handoff may have reached the Gateway, a missing acknowledgement leaves its outcome unknown to
   the sender. Each subsequent container uses the sandbox's assignment. For shared Pods with
   `group_by: image`, app creation further narrows the Host group by the validated module's digest.
   The Single Manager layout makes both decisions in one process. A dedicated Pod gets its own
   Host in its Linux control group (cgroup), which applies the Pod's CPU and memory limits.
3. TaskService reads the app's bundle and module and sends a create request. The Manager reserves a
   task generation and a place on a Host. The supervisor starts and tracks the Linux process when a
   new Host is needed. For an app, `Prepare` gives the Host the module, heap budget, environment and
   binding names. A successful `Create` means preparation has been published. `Start` sends
   `Initialize` to evaluate the module and publishes the running state only when the successful
   result still belongs to the current task and the task can start.

## From an HTTP request to a response

1. The Manager's Front chooses the Pod's sole running app. With zero or multiple candidates the
   request fails. The Front stays in Go for shared Pods with `group_by: image`. For other Pods, the
   Manager can offer a copy of the listening socket to an eligible Host. It keeps accepting while it
   waits for the Host to confirm it is listening and can continue if the Host declines the offer.
   The Host rechecks permission and the task under its lifecycle lock when admitting a direct
   request. Go can resume accepting while the Host still holds a copy.
2. Both paths feed the Host's invocation admission and scheduling. The Host checks capacity,
   cancellation and deadlines before running JavaScript. The module's `handle(input)` receives the
   request data, or the default export's `fetch(request, env)` receives a Workers-style request.
   The Front turns the returned status, headers and body into HTTP. See the [JavaScript examples](../examples/README.md).
3. For outbound `fetch()`, the Host can ask the Manager on a Unix socket called the **road** for a
   connection. The Manager checks the Host and task generation, resolves and connects in the Pod's
   network namespace, and passes an open socket. The Host runs HTTP or HTTPS on it. For a file
   binding, the Manager checks the declared volume and sends an open, sealed copy of the requested
   file. The receiver owns its copy of the file descriptor, the OS handle for an open socket or file.
4. Network results and timers can resume a waiting request. After dispatch, a client disconnect can
   leave the outcome unknown to the client. The Manager still applies the result of an invocation
   it sent. The response capacity stays reserved until the response is written or discarded.

## Stop, exit and recovery

The Manager withdraws new HTTP admission before recording a stop. A graceful `End` lets running
work finish. A forceful `End` can interrupt it. An `accepted` reply only acknowledges the stop
request. The destruction receipt is reported separately and can reach the Manager before that reply.
For an app the Host admitted, the Manager confirms exit after matching a destruction receipt to
that task and Host, or after verifying the assigned Host's exit. The Manager settles the results of
outstanding calls before releasing the task. `Forget` tells the Host to release its record for the
destroyed task. On a proven Host exit, the Manager settles the tasks assigned to that process and
preserves any exits it already confirmed.

containerd learns the exit status and time from `Wait`. CRI-O also watches for an empty file named
for the container in its exits directory. Before publishing a create, runv8 prepares markers that
it can rename into that directory. If delivery fails, runv8 retries. A lock on the marker directory
lets another owner finish delivering notices after the former owner has exited. When a sandbox loses
its TaskService, the Manager withdraws that sandbox's privileges and settles its tasks. It holds
new creates in the relevant group while recovery is unresolved. Kubelet applies the Pod's restart
policy to exited containers.

## Where to make a change

| Change | Start here |
| --- | --- |
| How the runtime finds TaskService or what `Create`, `Start` and `Wait` return | [Shim](../internal/adapters/bootstrap/shim), [TaskService](../internal/adapters/task/taskservice) |
| Which app inputs and limits are valid | [OCI bundle reader](../internal/adapters/oci), [Workload rules](../internal/workload/domain) |
| Which Pods can share and how a sandbox gets its Manager | [Placement rules](../internal/placement/domain), [Assignment steps](../internal/placement/usecase) |
| When a task is created or running and which task receives HTTP | [Node lifecycle steps](../internal/node/usecase), [Routing rules](../internal/node/domain/routing), [Go Front](../internal/adapters/http) |
| Which fields and results cross the Go–Rust boundary | [Go Host protocol](../internal/adapters/hostlink/hostproto), [Rust adapters](../host/src/adapters) |
| Request budgets, resuming JavaScript or direct HTTP admission | [Execution rules](../host/crates/execution/src), [Runtime steps](../host/crates/runtime/src), [Host driver](../host/src/driver) |
| JavaScript functions exposed to a module | [Workers implementation](../host/src/adapters/workers) |
| Pod networking or file binding access | [Access rules](../internal/node/domain/access), [Egress](../internal/adapters/linux/egress) |
| Process start, exit evidence or cleanup after a failure | [Supervisor](../internal/adapters/linux/process/supervisor), [Recovery steps](../internal/node/usecase/recover), [Manager](../internal/adapters/roles/manager) |
| How each container runtime learns a container ended | [containerd](../internal/adapters/containerd), [CRI-O](../internal/adapters/crio) |

The Manager owns task, sandbox and Host assignment state. The Host driver synchronizes admission,
execution and teardown, and the V8 worker thread owns the isolate. A task key carries the task ID,
Manager boot ID, owner session and create sequence. Use it with the Host process identity when
applying Host results. The control link matches message replies by request ID. An invocation sequence
identifies the execution within a task. Check the current state under the same lock as its update.
After an external call, recheck the identities relevant to that result before applying it.

[Go wiring](../internal/wiring) connects adapters to use cases and their rules. Use cases call the
operations they need through interfaces or function parameters. In Rust, the driver and adapters
use the runtime procedures and execution rules. The outer layers handle Linux, sockets and V8.
