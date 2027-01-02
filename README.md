# runv8

Run JavaScript tasks in V8 on Linux x86-64 as Kubernetes Pods. A Pod with
`runtimeClassName: runv8-shared` is served by a V8 isolate: the Pod's own HTTP endpoint (the
Front, port 8080) calls the module's `handle` function, or the `fetch` method of its default export
as [Cloudflare Workers write it](examples/README.md#modules-written-the-way-cloudflare-workers-are),
which can also [`fetch()`](examples/README.md#fetch) from other servers over HTTP and HTTPS.
Workers can return text and [binary HTTP bodies](examples/README.md#http-bodies). They can read
Pod volume files through [bindings](examples/README.md#bindings), with limits set in
`/etc/runv8/config.json`. Kubernetes places, restarts and exposes (Service) these Pods like any
other, and `kubectl` shows their logs and events. runv8 is installed on a single node, for the
containerd that k3s brings or for CRI-O
(under k3s or another Kubernetes distribution). What `kubectl top` shows of these Pods has limits,
above all with CRI-O (see [`deploy/README.md`](deploy/README.md)).

A Manager coordinates tasks and runs, inside its own process, each sandbox's TaskService
(the container task API) and its Front; Hosts run the tasks' isolates. While a Host runs a Pod's
task, it accepts new connections to the Front itself; for shared Pods grouped by image, and where a
Host could not take over the Front's socket, the Manager accepts them all.

Pods of `runv8-shared` may share a Host. If one Pod exhausts the Host's memory, all app
containers running on that Host stop together (see
[Sharing a Host](#sharing-a-host-what-to-expect)). A Pod that needs its own memory limit uses
`runv8-dedicated`.

The changes of each version, and the limits that are known, are in [`CHANGELOG.md`](CHANGELOG.md).
For the runtime boundaries and where to read their code, see [Runtime contracts](contracts/README.md) or [日本語](contracts/README.ja.md).

## Quick start

On a fresh x86-64 machine with AlmaLinux or RHEL 10, Debian 13, Ubuntu 24.04 or Fedora 45, as a
user with `sudo` and network access, first install git, a C/C++ toolchain, GNU Make, the packages
with `lsattr` and `flock`, which the installer uses, and, on AlmaLinux and RHEL, the kernel modules
that k3s needs for Services:

```sh
# AlmaLinux and RHEL
sudo dnf install -y git gcc gcc-c++ make tar gzip e2fsprogs util-linux "kernel-modules-extra-$(uname -r)"
```

```sh
# Debian and Ubuntu
sudo apt-get update && sudo apt-get install -y git gcc g++ make tar gzip e2fsprogs util-linux curl ca-certificates
```

```sh
# Fedora
sudo dnf install -y git gcc gcc-c++ make tar gzip e2fsprogs util-linux
```

If `dnf` does not find the modules of the running kernel, run `sudo dnf upgrade -y`, restart the
machine and begin again. If a firewall is running, first set it up as the
[k3s requirements](https://docs.k3s.io/installation/requirements) say.

Then paste these four blocks in order: Go 1.27.5 and Rust 1.100.1, the rusty_v8 archive the Host
links, k3s and runv8, and the example (2 Pods behind a Service). A block stops at its first
command that fails; go on to the next one only when none did.

```sh
cd "$HOME" &&
  curl -fLO https://go.dev/dl/go1.27.5.linux-amd64.tar.gz &&
  echo "174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91  go1.27.5.linux-amd64.tar.gz" | sha256sum --check &&
  sudo tar -C /usr/local -xzf go1.27.5.linux-amd64.tar.gz &&
  export PATH="/usr/local/go/bin:$PATH" &&
  curl --proto '=https' --tlsv1.2 -sSfL -o rustup-init.sh https://sh.rustup.rs &&
  sh rustup-init.sh -y --profile minimal --default-toolchain 1.100.1 &&
  . "$HOME/.cargo/env"
```

```sh
cd "$HOME" &&
  curl -fL -o librusty_v8-158.1.0.a.gz https://github.com/denoland/rusty_v8/releases/download/v158.1.0/librusty_v8_release_x86_64-unknown-linux-gnu.a.gz &&
  echo "c5182b69b5530da17d086a99deb595509af439cc26cc3612713087ebd75b7894  librusty_v8-158.1.0.a.gz" | sha256sum --check &&
  gzip --decompress --stdout librusty_v8-158.1.0.a.gz > librusty_v8-158.1.0.a &&
  export RUSTY_V8_ARCHIVE="$HOME/librusty_v8-158.1.0.a"
```

```sh
curl -fsSL -o install-k3s.sh https://get.k3s.io &&
  sh install-k3s.sh &&
  git clone https://github.com/runv8/runv8.git &&
  cd runv8 &&
  make &&
  sudo sh deploy/install.sh &&
  sudo systemctl restart k3s
```

```sh
sudo ./bin/runv8-image -t runv8-http:1 --import examples/http.js &&
  sudo /usr/local/bin/k3s kubectl apply -f examples/http.yaml &&
  sudo /usr/local/bin/k3s kubectl rollout status deployment/runv8-http --timeout=120s &&
  service_ip=$(sudo /usr/local/bin/k3s kubectl get svc runv8-http -o jsonpath='{.spec.clusterIP}') &&
  curl -f --connect-timeout 2 --retry 10 --retry-delay 1 --retry-connrefused "http://$service_ip/hello"
```

The last command prints a line that starts with `hello from runv8: GET`. The node can need a
moment to route a new Service to its Pods, so `curl` tries again, up to 10 times, when the
connection is refused, when it is not made within 2 seconds, and after a transient HTTP error such
as a 503. An error such as a 404 ends it at once.
[`examples/README.md`](examples/README.md) goes on from here.

## Install layouts

`deploy/install.sh` installs one of two layouts on a single node, for the containerd of k3s,
or for CRI-O when `--cri-o` is added (installed files, restarts, removal and what differs with
CRI-O are in [`deploy/README.md`](deploy/README.md)):

| Layout | Command | Processes |
|---|---|---|
| Gateway (the default) | `sudo sh deploy/install.sh` | A placement Manager starts one Gateway (`runv8-gw@<range>.service`) per range of Pods (the node, a namespace or a Pod sandbox, as `group_by` says). The Gateway is that range's Manager; its Hosts run as a non-root user. |
| Single Manager | `sudo sh deploy/install.sh --single-manager` | One Manager does all of it and runs every Host itself. |

To switch layouts, install again with the arguments of the layout you want.

On a node whose kubelet already uses CRI-O, run `sudo sh deploy/install.sh --cri-o` after `make`.
Run `sudo systemctl restart crio` if the installer asks you to. The installer does not switch the
node to CRI-O. See [With CRI-O](deploy/README.md#with-cri-o) for the other differences. runv8 needs
CRI-O 1.36.8 or later (1.37.3 or later for 1.37), and has been checked with CRI-O 1.36.8 and no
SELinux labels on containers, under k3s 1.36.5 and under a kubeadm cluster with Cilium.

### A Host of the Pod's own: `runv8-dedicated`

A Pod with `runtimeClassName: runv8-dedicated` gets a Host of its own instead of a share
of one. In both layouts the installer registers that RuntimeClass (handler `runv8-dedicated`)
if `/usr/local/bin/k3s` is an executable file. No policy setting is needed.

- The Host runs in the Pod's own cgroup, with exactly the Pod's `resources.limits` for CPU
  and memory and no swap. A Pod's memory limit also bounds the tasks the Host takes: its
  heaps and the Host's own cost must fit in it.
- The Host runs as a non-root user of its own, confined: a system call filter, the node's
  disks read-only and no new namespaces, among other things (see
  [What confines a dedicated Host](SECURITY.md#what-confines-a-dedicated-host)).
- Both limits are required. A Pod without a CPU limit or without a memory limit is
  refused, and so is one whose memory limit is below 192 MiB (the Host's own cost plus one
  task's heap). The Host has 5 seconds to start within these limits, so with a very small
  CPU limit the Pod may never run.
- A refused Pod stays in `ContainerCreating`. `kubectl describe pod` shows a
  `FailedCreatePodSandBox` event whose message carries the reason: `pod_limits_required`
  for the limits above. `handler_not_served` means the Manager that took the Pod does not
  serve dedicated Pods: either it cannot start dedicated Hosts (it needs its journal,
  `--dedicated-host-user` and the systemd cgroup driver; the installer's Manager has all
  three), or the runtime's service (k3s; with `--cri-o`, `crio`) still runs without the
  drop-in the Gateway layout installs, so the Pod went to the placement Manager. Restart it
  after installing or switching layouts.
- `manager_unreachable` means the launcher could not reach the Manager of dedicated Pods, or did
  not accept its socket. Check that the Manager is running (in the Gateway layout that is
  `runv8-dedicated.service`) and that its runtime directory and socket still have the owner and
  mode it gave them. After switching away from the Gateway layout, the same reason appears until
  the runtime's service is restarted.

## Sharing a Host: what to expect

`runv8-shared` is for code that can trust the other code it shares a Host with. When one Pod
uses up the memory of a Host, the whole Host goes down and all app containers that run on it
end together; with the default restart policy kubelet restarts them all. If an app container
exhausts the Host's memory while loading its module, each restart of that container can bring
down the Host again. Other app containers sharing that Host may then stop repeatedly. runv8 does
not promise how long a recovery takes. To bound the memory of a Pod, use `runv8-dedicated`: its
Host runs in the Pod's own cgroup with the Pod's limits.

### Limits: shared and dedicated Pods take opposite rules

A shared Host runs outside the Pod's cgroup and cannot honour the Pod's `resources.limits`;
a dedicated Host runs in it and needs them. So the two RuntimeClasses refuse opposite things.
What counts is the CPU and memory limits the Pod has once Kubernetes has applied defaults:
a `LimitRange` that sets default limits (`default` under `type: Container`) gives them to
every Pod of its namespace that writes none, when the Pod is created, and runv8 sees the Pod
after that.

| Limits the Pod has, defaults applied | `runv8-shared` | `runv8-dedicated` |
|---|---|---|
| none | passes runv8's check | **refused**: `pod_limits_required` |
| CPU or memory, but not both | **refused**: `pod_limits_declared` | **refused**: `pod_limits_required` |
| CPU and memory (memory at least 192 MiB) | **refused**: `pod_limits_declared` | passes runv8's check |

A refused Pod stays in `ContainerCreating`; the reason is in the `FailedCreatePodSandBox` event
of `kubectl describe pod`, with the limits the Pod declared and their values and, when it has both
but too little memory, the least memory limit that is taken (`memory_needed`, in bytes). `requests` are
not limits and are accepted by both. In a namespace whose `LimitRange` gives every Pod CPU
and memory limits, use `runv8-dedicated`: a `runv8-shared` Pod is refused there although it
wrote none, and kubelet keeps retrying it.

The memory of a shared Host, what is counted for a Host itself and the heap of a container can be
changed in `/etc/runv8/config.json` (see [Settings](deploy/README.md#settings-etcrunv8configjson));
the figures on this page, such as 192 MiB, are the defaults.

## Which Pods share a Host

The administrator of the node decides how widely Pods may share a Host, in
`/etc/runv8/policy.json`; a Pod can only narrow that:

```json
{"version":1,"group_by":"node"}
```

`group_by` is the widest set of Pods that may share a Host: `pod` (the default when the
policy leaves `group_by` out: one Host per Pod), `namespace` (the Pods of one namespace) or
`node` (every Pod of the node). `image` also exists, for a cluster whose users trust one
another: it groups a Pod's apps by their module across Pods, and must not be used where
the code is not trusted. On a first install, when no policy exists yet, the installer
copies `deploy/policy.json`, which sets `node`, so a node installed that way lets its Pods
share Hosts across the whole node unless the administrator changes it. The policy file
must exist: a Manager without it, or with a mistake in it, does not start (see
[`deploy/README.md`](deploy/README.md)).

`group_by: pod` gives each Pod a Host process of its own, so a Host that goes down takes
only its one Pod with it. It does not give the Pod a memory limit: a Pod of `runv8-shared`
is still refused when it declares `resources.limits` (see
[Limits](#limits-shared-and-dedicated-pods-take-opposite-rules)), and a Host process per Pod
costs more memory per Pod than `node`. For a memory limit, use
`runv8-dedicated`.

There are two RuntimeClasses. The installer applies both if `/usr/local/bin/k3s` is an executable
file. Otherwise, on a node with CRI-O, apply `deploy/runtimeclass.yaml` yourself (see
[deploy/README.md](deploy/README.md#with-cri-o)):

- `runv8-shared`: the Pod may share a Host with other Pods, as far as `group_by` allows.
  With `group_by: pod` it is a Host of its own too.
- `runv8-dedicated`: a Host of the Pod's own (see above).

A Pod can further restrict sharing with the `runv8.dev/host-group` annotation. Within the range
allowed by the policy, only Pods with the same annotation value may share a Host. With
`group_by: image`, app containers in `runv8-shared` Pods may share a Host only if their modules
have the same digest. An empty annotation value is equivalent to omitting the annotation.

The policy is read when the Manager starts. In the default (Gateway) layout, the placement
Manager chooses the Gateway and the grouping for each new assignment of a `runv8-shared` Pod
sandbox, and the Gateway reads no policy. With `group_by: image`, the Gateway combines the
sandbox's group with the digest of the app container's module when the container is created.
There is one Gateway per range (the node, a namespace or a Pod sandbox), whatever the
annotations say. In the `--single-manager` layout, the Manager does both steps itself. A changed
policy applies to the sandboxes placed after `sudo systemctl restart runv8-manager`. In the default
layout, existing sandboxes keep their place. In the `--single-manager` layout, the restart
stops every runv8 container of the node, and the new policy applies when kubelet creates their
sandboxes again. Have the Manager check an edited
`/etc/runv8/policy.json` first (it starts nothing and prints nothing when the policy is
accepted), so a policy it would refuse never reaches a restart:
`sudo /usr/local/bin/runv8-manager --check-policy=/etc/runv8/policy.json && sudo systemctl restart runv8-manager`.
To move every `runv8-shared` Pod to the new policy at once,
in the default (Gateway) layout, stop the Manager, then the Gateways, then start the
Manager; with the default restart policy, kubelet recreates those Pods'
containers:

```sh
sudo systemctl stop runv8-manager
sudo systemctl stop 'runv8-gw@*.service'
sudo systemctl start runv8-manager
```

## Examples

[`examples/`](examples/) runs a JavaScript module as a Deployment behind a Service:
`runv8-image` builds a container image from a `.js` file and imports it into k3s (for CRI-O,
see [`deploy/README.md`](deploy/README.md#with-cri-o)),
`examples/http.yaml` is the Deployment and Service, and `examples/README.md` walks through
the steps, the shape of `handle`, the responses runv8 makes itself and the current limits.

## Build

Use Go 1.27.5, Rust 1.100.1, a C/C++ toolchain and GNU Make.
Cargo needs the rusty_v8 158.1.0 archive for the build platform. Set
`RUSTY_V8_ARCHIVE` to a local copy for offline builds with cached dependencies. CI takes
`librusty_v8_release_x86_64-unknown-linux-gnu.a.gz` from the v158.1.0 release of
[denoland/rusty_v8](https://github.com/denoland/rusty_v8/releases/tag/v158.1.0), checks its
SHA-256 and unpacks it (see `.github/workflows/check.yml`).

Building the Host also requires a linker that supports `--wrap`. The Host uses it with the pinned
rusty_v8 archive to suppress V8's reporting of exceptions that escape a microtask. When updating
rusty_v8, check that the replacement still takes effect in the linked Host.

```sh
make
./bin/runv8-host --version
```

The build produces `runv8-manager`, `containerd-shim-runv8-v2`, `runv8-image`
(built with `-trimpath`) and `runv8-host` (a release build) in `bin/`.
Deployment requires systemd 254 or later (checked with 255, 257 and 262), cgroup v2 with
`cgroup.kill` (Linux 5.14 or later), runtime directories and a policy file. The confinement of
dedicated Hosts has been checked only with systemd 255 and 257. A Host needs to be allowed
524288 open files and does not start with less. The units that run shared Hosts set this
(`LimitNOFILE=` in `runv8-gw@.service`, and in `runv8-manager.service` of the single-Manager layout),
and a dedicated Host is given it with its own unit. The Managers and the
Gateways run as root on the node itself, not in a container; the Hosts of a Gateway run as UID/GID
61001, and each dedicated Host as a dynamic user of its own. In the single-Manager layout a shared
Host runs as root too. A dedicated Host also needs a systemd and kernel that can apply its system
call filter, and a UID and GID in systemd's default range of dynamic users (see
[deploy/README.md](deploy/README.md#a-host-of-the-pods-own-runtimeclass-runv8-dedicated)). A service
that starts Hosts needs the memory controller for its cgroup, and first tries what else it needs there:
to make and remove cgroups below its own, and to open one again by its file handle
(`open_by_handle_at`), which root may not do where `CAP_DAC_READ_SEARCH` has been taken away. If you add
systemd restrictions of your own to the units of runv8, keep the parts of `/proc` that they need. The
services read their own cgroup, mounts and file descriptors under `/proc/self`. They also look at other
processes under `/proc/<pid>`, for example when they check a dedicated Host. A service that runs Hosts
also needs `/proc/sys/kernel/random/boot_id`, which `ProcSubset=pid` hides. When a task service starts, it
checks that it can make and read an OverlayFS view in its runtime directory. If it cannot, it refuses every
container with `task rootfs startup probe failed`. Building does not install services; `deploy/install.sh`
installs what `make` built (see `deploy/README.md`).

## Check

```sh
make check
```

runs `tools/gate.sh` (`gofmt` of every Go file git knows, build and vet of all
the Go packages, import boundaries, the shell syntax of the installer, `cargo check`, the module
path and the checks on `defer` and `recover()` in the product Go code of `cmd` and `internal`), a
check that `THIRD_PARTY_NOTICES` still lists the Go modules, Rust crates and V8 components the
binaries are built from, and the Host's `cargo clippy`. CI runs it too, and also checks the table of
V8 components against the symbols of the rusty_v8 archive.
It needs the same toolchains and `RUSTY_V8_ARCHIVE` as the build.

## License

Copyright 2026 Musashi Imai and the runv8 contributors. Apache-2.0 (see [`LICENSE`](LICENSE)); the third-party software in the binaries is listed in
[`THIRD_PARTY_NOTICES`](THIRD_PARTY_NOTICES), which `tools/third-party-notices.py` generates.
