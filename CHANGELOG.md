# Changelog

This file records the changes of each runv8 version, newest first. Under a version, a change
sits under one of these headings, and a heading with nothing to say is left out: `Fixed`,
`Improved`, `Behavior changes`, `Upgrade notes`, `Known limits`.

A release that holds only backward-compatible fixes and improvements, and adds no feature, is
a patch release (0.1.1, for example). A release with a new feature, or with any change that
breaks compatibility, is a minor release (0.2.0, for example).

## Unreleased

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
