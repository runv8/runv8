# Changelog

This file records the changes of each runv8 version, newest first. Under a version, a change
sits under one of these headings, and a heading with nothing to say is left out: `Added`,
`Fixed`, `Improved`, `Behavior changes`, `Upgrade notes`, `Known limits`.

A release that holds only backward-compatible fixes and improvements is a patch release (0.1.1,
for example). A patch release may also add support for another environment to run in, as 0.1.2
does for CRI-O. A release with any other new feature, or with any change that breaks
compatibility, is a minor release (0.2.0, for example).

## 0.1.2 - 2026-12-29

### Added

- runv8 can be installed for CRI-O, under k3s or another Kubernetes distribution, in both layouts:
  `sudo sh deploy/install.sh --cri-o`. It needs CRI-O 1.36.8 or later (1.37.3 or later for 1.37):
  with an older one a restart of a runv8 service leaves Pods that cannot be deleted. `runv8-image`
  cannot import into CRI-O, so images are copied with `skopeo`, and for the figures of runv8 Pods
  to show in `kubectl top`, kubelet needs the feature gate `PodAndContainerStatsFromCRI`, which can
  keep it from evicting Pods, above all after a restart of kubelet without a reboot of the node.
  Checked with CRI-O 1.36.8 and no SELinux labels on containers, under k3s 1.36.5 and under a
  kubeadm cluster with Cilium (see `deploy/README.md`).

### Improved

- The Host wakes its own threads less often. Measured with small Invokes called one after another,
  it uses about a fifth less CPU time for each.

- The Manager uses less CPU time for each request it gets through a Pod's address. Measured with
  requests sent one after another to the Manager and its Host, without Kubernetes: about a fifth
  less for a small request, and about 70% less for one whose 64 KiB body is sent back.

- When a node shuts down, the Gateways now stop after k3s, as the other runv8 services do; they
  stopped before it.

- The Manager and the program containerd runs to start a Pod are now built with grpc 1.86.0,
  protobuf 1.36.12 and golang.org/x/sys 0.48.0 (0.1.1: 1.59.0, 1.35.2 and 0.34.0). Dependency
  scanners that read the `go.mod` of 0.1.1 report six advisories against grpc 1.59.0 and
  golang.org/x/net 0.42.0; the code those six are about is not in the binaries of 0.1.1. Both
  programs are also about 3 MB smaller.

- A Pod whose module uses a regular expression, or runs a function often enough for V8 to compile
  it, can take about 2 MB less memory on a node where transparent huge pages are always on, as
  they are by default on RHEL: the Host asks the kernel not to give it any. The setting of the
  node is not changed.

### Upgrade notes

- To upgrade from 0.1.1, build this version and run `sudo sh deploy/install.sh` with the same
  options as before. No data has to be converted, and the same Go, Rust and rusty_v8 are used.
- The installer stops every runv8 Manager and Gateway on the node, so what the modules hold in
  memory is lost, and requests fail until the Pods are back. With the default restart policy,
  kubelet creates their containers again.
- To go back, build 0.1.1 and run its installer with the same options. Its executables alone are
  not enough: they do not start with the units of 0.1.2. A node installed with `--cri-o` cannot
  go back, since 0.1.1 does not support CRI-O.
- In both directions, restart k3s if the last line of `install.sh` asks for it.

### Known limits

- Promise callbacks queued by `handle` never run. They and the objects they refer to stay in
  memory until the container exits. Repeating this on every request can exhaust the heap.

## 0.1.1 - 2026-12-28

### Fixed

- With systemd older than 256, the Host of a `runv8-dedicated` Pod did not start: its unit used a
  property that systemd has had only since 256. The unit now does without it.
- With systemd 258 and later, the services that run Hosts (the Gateways, `runv8-dedicated` and the
  single Manager) did not start: the journal said `Failed to spawn executor: Device or resource
  busy`. Their units now delegate the memory controller after systemd has placed the Manager's
  process, which works with older systemd as before. When the single Manager ends, systemd now
  also ends the shared Hosts it leaves, so that they cannot keep the service from starting again.
- With k3s 1.37.4 and its default settings, the containers of runv8 Pods did not start, and the
  Pod's events said `linux.resources.unified refused`. Kubernetes 1.37 also sets `memory.min` and
  `memory.low` for a container; runv8 now accepts them when they are 0. Any other value of the two
  is still refused.
- The Host is now built with V8 15.8.62.23 (rusty_v8 158.1.0). The V8 of 0.1.0, 15.2.124.1, lacks
  the fixes of many published vulnerabilities, two of which are known to have been exploited
  (CVE-2026-85046 and CVE-2026-87491). A module made to use such a vulnerability could run code of
  its choice in the Host's process, so upgrade if you run code you do not trust. V8 has made
  security fixes since 15.8.62.23 too, and those are not in this version. The JavaScript features
  that V8 turned on in between stay off; what V8 corrected in between can show in a module, see the
  upgrade notes.
- The Manager, the shim and `runv8-image` are now built with Go 1.27.5. The Go of 0.1.0, 1.24.2,
  no longer gets security fixes, and a fault in its runtime could end a Manager with a segmentation
  fault after it failed to leave a Pod's network namespace.
- After a Gateway was restarted with `systemctl restart`, new Pods of that Gateway were refused
  for as long as it kept running, and if the restarted Gateway then ended with its unit `failed`,
  they stayed refused until the unit was reset. Placement on that Gateway now works again after a
  restart: if the placement Manager recorded an earlier run as ready but not its end, it stops the
  restarted Gateway and starts it once more when it next places a Pod there.
- Removing a Pod's sandbox could now and then take about 200 ms longer than usual, and during that
  time new Pods and containers that would share a Host with it were refused and had to be tried
  again. The sandbox's task service now checks more often whether its connections have drained.
- A Host whose Manager ended just after starting it, before connecting to it, stayed running and
  kept its memory; a dedicated Host could remain next to its replacement. When the Manager ends
  before both of its connections to a Host it started are made, the Host now ends too, after
  waiting about 30 seconds for the missing ones.
- When the deletion of a Pod's sandbox that had not been started ran out of time while the
  sandbox was stopping, later deletions of it were refused. A later deletion now completes it.
- A start of the single Manager or of `runv8-dedicated` could be reported as done at once, before
  the Manager was listening and even when it then failed, because of the socket file that an
  earlier run had left. The file is now removed before the Manager starts.
- The Manager now closes a connection to its socket that does not send a complete request within
  10 seconds. Before, 256 such connections blocked further requests on that socket, such as the
  ones that start Pods.
- Deleting a Pod that had a Host of its own could leave an unused entry for that Host's group in
  the Manager's memory until the Manager restarted; the Manager now removes it.
- When `install.sh` could not register the RuntimeClasses (for example because the k3s API was
  not up yet), it stopped there and left the Manager of `runv8-dedicated` Pods stopped. It now
  still starts the services, and says at the end what failed.
- Single Manager: a shared Host of the previous run that was told to stop but takes more than a
  second to end no longer keeps the Manager from starting.
- When creating a Pod's sandbox failed at its very end (the request was canceled or timed out
  just as the sandbox was made, or the task's address file could not be written), the task
  service kept refusing containerd's Delete and Shutdown of it. Both now clean it up as usual.
- Some diagnostic records said `invalid` instead of a value: the Manager's exit record when a
  Gateway could not bind its activation socket, the task service's record of a request it could
  not read (which now has no method), the stage at which the unit of a dedicated Host could not
  be started, and the `--dedicated` and `--dedicated-host-user` option names in a refused start.
- The record of a Pod refused with `rss_unavailable` now has `class` `deadline_exceeded` when no
  new measurement of the Host's memory use was available before the deadline, and no `class` when
  it could not be measured.
- A `task.end_failed` record could say `next` `retry` although the call was not set to be sent
  again (for example after a `Prepare` that was not written, or when the Host was already being
  ended). It now says `none` then.
- On a busy node the Manager's record of a group reopening (`group.fence_cleared`) could be
  dropped while the record of its closing was kept; both are now admitted alike.
  `group.blocked` records now count against the log's rate limit.
- A closed group that was doubted again for another reason about the same task, sandbox or Host
  logged nothing; it now writes `group.fence_set` once for each such subject and reason while the
  group stays closed, subject to the log's limits.
- When a Pod's task service failed to start, the diagnostics did not say where. Its `role.ended`
  record now has the `stage` that failed (`bundle`, `register`, `bind` or `serve`).
- An object in what `handle` returns may have symbol keys, which are skipped, and enumerable
  properties whose value, after its `toJSON` if it has one, is `undefined`, a function or a
  symbol, which are left out of the JSON. Before, such a property failed the request with a 500.
  Such a value in an array or as the whole result is still an error, and so are `NaN`,
  `Infinity`, a BigInt, a Promise and a cycle.
- `console.log` and `console.error` of a very long string no longer copy the whole string in
  memory only to write `[large string]` for it.
- An object held only by a `WeakRef` can be freed once the module's evaluation, or the request,
  that created or dereferenced the `WeakRef` has ended. Before, such objects stayed in memory
  for as long as the container ran, and enough of them used up its heap, which ended the Host
  process.
- A call that had waited behind other calls is no longer started with too little of its request's
  5 seconds left to finish. If the request's time ended while the call ran, the container exited
  with code 1 and the requests waiting behind it failed. A call is now started only if its full
  1 second is left; otherwise it is not run and the container keeps running. The request is then
  answered 504, or 502 if its 5 seconds end just before the refusal arrives.
- A Manager or Gateway that stops now also stops the HTTP entrances it runs and waits for them, for
  a second at most. Before, they went on accepting requests until the process exited.
- The program containerd runs to start a Pod or container waited for the Manager or a Gateway until
  containerd killed it, and recorded nothing. It now waits for 100 seconds in all, then fails the
  start with a `launcher.start` record whose reason is `deadline`. A CRI request that ends before
  that still ends it without a record.
- A Manager or Gateway told to stop could wait with no limit before it stopped accepting requests,
  if a Pod's start in it held one internal lock while it waited for another. It now stops accepting
  requests without waiting for them; the rest of the stop has the same time limit as before.
- A Pod sandbox whose TaskService is stopping or has ended is no longer given its address; the
  start fails instead. Before, a start asked again just after the TaskService ended could go on
  being told that the Manager was not ready.
- The Manager's memory no longer grows, for as long as it runs, by an internal lock for every
  Pod and every Host it has finished with.
- With `group_by` set to `image`, the Manager could keep an entry in its memory for a module whose
  Pods were all gone, until the Manager restarted. It now removes the entry once the last of those
  Pods is gone and nothing else uses it.
- While other Hosts kept starting, the Manager could put off the last cleanup of a Host that had
  ended, and log `host.exit_failed` warnings for it. It no longer waits for them.
- When a stopped container was deleted before its exit had been read, the lines lost at the very
  end of its output were not counted. `kubectl logs` now shows the `[runv8] dropped=N` line for
  them in that order too.
- When containerd gave up on a Delete while a container's last lines were still on their way, the
  output was closed at once and those lines were lost without a count. The output now ends as it
  would have.
- A client that started a container while its Create was still returning could lose the first
  lines it logged; they now go to the container's log.
- When a container failed to start, the last lines its module logged could be missing from
  `kubectl logs`, without a `[runv8] dropped=N` line. The Manager now waits a short time for
  containerd to read them.
- When the log was read too slowly, two `[runv8] dropped=N` lines could follow each other, the
  first one standing where the second belonged.
- When a container logged while k3s was stopped or restarting, nothing more from it appeared in
  `kubectl logs` for as long as it ran. Its later lines now appear, and so do those written
  meanwhile, as far as they fit in about 64 KiB for each of stdout and stderr; runv8 tries to
  report dropped records in a `[runv8] dropped=N` line. A container that ends before k3s is back
  still loses what it wrote meanwhile.
- In `examples/`, the readiness probe of `http.yaml` now asks for `/healthz`, which `http.js` does
  not count in its `request N`, and `hello.js` and `hello-pod.yaml`, which had no steps to build
  their image and whose response was empty, are removed.

### Improved

- When a module fails to load, `handle` throws, or what it returns cannot be sent as JSON, the
  reason is now written to the Pod's log as a `[runv8]` line on stderr, with the line and column
  that V8 gives, where it gives one in the module. The HTTP response is unchanged.
- The Manager now warns at startup if its runtime directory is too long (more than 18 bytes)
  for the task service socket of a sandbox with a 64-byte ID, as containerd's are: left so,
  Pods do not start.
- `install.sh` now says at the end when k3s has to be restarted, with the command; later runs ask
  again as long as the running k3s does not have the installed settings. A successful run also
  says when no restart is needed.
- The installation guide says how to tell that a Manager or a Gateway has stopped taking Pods,
  which service to stop or restart, and which Pods have their containers recreated.
- The README has a Quick start from a fresh machine to a first answer from the example,
  including how to fetch and check the rusty_v8 archive the build needs.
- A Manager or Gateway that stops taking work because its records no longer agree had no log
  record that says so. It now writes `manager.admission_closed` once, with what was wrong,
  subject to the log's limits.
- A Host used to give new containers to its worker threads in turn, even to a thread that a busy
  module held. It now gives a new container to the thread that has the least work at that
  moment (requests not yet answered, and modules being loaded). It only looks when the container
  is created: a container stays on its thread, even if a module there gets busy later.
- The Manager uses less CPU to watch the memory of its Hosts, which it does ten times a second
  for each Host. In our measurements with idle Hosts, the CPU used for this fell by about 40%
  with 100 Hosts and by about 48% with 250.
- The other work of a Manager or Gateway now waits much less while it writes its diagnostic dump
  (`SIGUSR1`): what goes into the dump is copied first and turned into JSON afterwards. Writing
  the dump itself takes as long as before.
- The Manager's log now counts the cgroup trees of the previous run that the Manager listed at
  start: those removed (`cgroup.empty_confirmed`) and those still populated
  (`cgroup.not_empty`), with reason `start_empty`. A count of zero is not logged.
- When a Pod's HTTP entrance cannot accept connections because the Manager or a Gateway is out of
  file descriptors, the log now says so (`front.accept_failed`). The installation guide says what
  to look for in the log for this, and for exit code 137 that comes from a lost entrance.

### Upgrade notes

- This version is built with Go 1.27.5, Rust 1.100.1 and the rusty_v8 158.1.0 archive. With the
  tools of 0.1.0, `make` lets Go and rustup fetch their new versions. If you set
  `RUSTY_V8_ARCHIVE`, fetch the new archive as the README's Quick start does and set it to that
  file: the build fails with the archive of 0.1.0. To install the new Go by hand, remove the old
  `/usr/local/go` before you unpack it.
- To upgrade from 0.1.0, build this version and run `sudo sh deploy/install.sh` with the same
  options as before. No data has to be converted.
- The newer V8 corrects results that a module may have relied on. Its time zone rules are newer:
  Vancouver, Edmonton, Winnipeg and Casablanca, for example, have other offsets in 2026 and 2027
  than before. `Temporal.ZonedDateTime.from` now refuses a stored time that has both an offset and
  such a zone where the two no longer agree; `{ offset: "use" }` keeps the instant. Some invalid
  JavaScript, such as the assignment `f() = 0`, fails when the module loads and not when the line
  runs. Formatting very long decimal strings or BigInts with `Intl.NumberFormat` or
  `BigInt.prototype.toLocaleString()` can throw a `TypeError`. `/^\p{ASCII}+$/vi` now matches two
  letters that are not ASCII, U+212A and U+017F; to accept ASCII only, omit the `i`. Details of
  locale formatting and some error messages changed too.
- With the new Go, the Managers and Gateways of a node together used 4 to 7 MB more memory in our
  tests with 1 Pod and with 31 Pods.
- The installer stops every runv8 Manager and Gateway on the node, so what the modules hold in
  memory is lost, and requests fail until the Pods are back. With the default restart policy,
  kubelet creates their containers again. In ten upgrades of a test node with three Pods, over
  both layouts, the longest time between two successful requests to a Service with two shared Pods
  was 3.3 to 6.2 seconds in nine, and 11.3 seconds in one. Several restarts in a short time can
  make it longer, because kubelet can then wait before it starts a container again.
- Restart k3s if the last line of `install.sh` asks for it. With the same layout as before it
  normally does not.
- To go back, build 0.1.0 with its rusty_v8 152.2.0 archive and run its installer with the same
  options. It does not say whether k3s has to be restarted; restart it afterwards, as both of our
  tests of going back did.

## 0.1.0 - 2026-12-20

The first release.

- Run a JavaScript module as a Kubernetes Pod on Linux x86-64: a Pod with
  `runtimeClassName: runv8-shared` is served by a V8 isolate, and the Pod's own HTTP endpoint
  (port 8080) calls the module's `handle` function.
- Kubernetes places, restarts, exposes (Service) and observes these Pods like any other.
- Two install layouts on a single-node k3s: the Gateway layout (the default) and a single
  Manager (`--single-manager`).
- A Pod with `runtimeClassName: runv8-dedicated` gets a Host of its own, in the Pod's own
  cgroup, with the Pod's CPU and memory limits.
- The node's administrator decides in `/etc/runv8/policy.json` how widely Pods may share a
  Host (`group_by`), and a Pod can narrow that with the annotation `runv8.dev/host-group`.
- `runv8-image` builds a container image from a `.js` file and imports it into k3s; `examples/`
  runs one as a Deployment behind a Service.

### Known limits

- `handle` must return synchronously: it cannot return a Promise, and there is no `await`,
  `fetch` or timer. The only APIs are `console.log` and `console.error`.
- A module is one file of at most 1 MiB. `import`, static or dynamic, is not supported.
- Output of `console.log` and `console.error` may be dropped when it backs up, or when a
  container logs more than its limits (see [`examples/README.md`](examples/README.md)). runv8
  tries to report what was dropped as a `[runv8] dropped=N` line in the Pod's log.
- One call of `handle` takes at most 1 second. A longer call ends the container with exit 1,
  and with the default restart policy kubelet restarts it.
- A request body is at most 512 KiB. The whole request, encoded as the JSON that `handle`
  receives, is at most 1 MiB, so a body with many characters to escape can fail below 512 KiB.
- The value `handle` returns, encoded as JSON, is at most 1 MiB.
- The Pod listens on port 8080; it cannot be changed. Set the Service's `targetPort` to 8080.
- A Pod serves HTTP only with exactly one running app container.
- `runv8-shared` is for code that can trust the code it shares a Host with; a shared Host is
  not a security boundary between Pods. The policy the installer adds when the node has none
  lets all the `runv8-shared` Pods of the node share Hosts. Pods that share a Host fail together when one of
  them uses up the Host's memory, and runv8 does not promise how long a recovery takes. Use
  `runv8-dedicated` for code you do not trust to share a Host, or to bound a Pod's memory.
- A `runv8-shared` Pod that has CPU or memory limits (after the defaults of a `LimitRange`
  are applied) is refused with `pod_limits_declared`; a `runv8-dedicated` Pod needs both, with
  memory of at least 192 MiB, or it is refused with `pod_limits_required`.
- For a `runv8-shared` Pod, the CPU and memory kubelet reports for the whole Pod stay 0; the
  app container's own values are reported.
- The installer targets only a single-node k3s with containerd, and this release was tested
  only there.
