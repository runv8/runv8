# Installing on a single node

This page starts with the containerd that k3s brings. For CRI-O, under k3s or another Kubernetes distribution, see [With CRI-O](#with-cri-o); what is not repeated there is the same.

```sh
make                      # the three Go binaries (-trimpath) and the Host (release build). The Host needs RUSTY_V8_ARCHIVE (see the Quick start in ../README.md)
sudo sh deploy/install.sh
sudo systemctl restart k3s   # when install.sh ends by asking for it (it does after a first install)
```

k3s reads the runv8 drop-ins (containerd's and, in the Gateway layout, the one of its own unit) only when it starts, and `install.sh` does not restart it. `install.sh` ends by asking for the restart unless the running k3s already has what the drop-ins say; it also asks when it cannot tell (k3s is not running, for example). A later run asks again as long as that is so. A run that stops before it has reloaded systemd says nothing about k3s: fix what it reported and run it again. After a first install, runv8 Pods stay in `ContainerCreating` until k3s is restarted.

The default install starts one Gateway (`runv8-gw@<range>.service`) for each range of Pods (the node, a namespace or a Pod, as the policy's `group_by` says). It is the same as `--gateway`, which is still accepted to match earlier instructions. In this layout `runv8-manager.service` is a Manager that only places Pods (`--placement --gateway-scope=group`): when it receives a request to start a Pod, it starts the Gateway of that range and hands the Pod over. Hosts and the TaskService run inside the Gateway.

To choose the layout in which one Manager runs all the Hosts, add `--single-manager` when installing. To switch layouts, install again with the arguments of the layout you want (`install.sh` removes the files of the other layout).

```sh
sudo sh deploy/install.sh --single-manager
sudo systemctl restart k3s   # after you switch layouts (the k3s runv8 drop-in is added or removed)
```

What `install.sh` installs (the executables in `bin/`, and what both layouts install; with `--cri-o`, the containerd drop-in is replaced by the files of [With CRI-O](#with-cri-o)):

| File | Where |
|---|---|
| `bin/runv8-{manager,host,image}`, `bin/containerd-shim-runv8-v2` (installed under the handler names, as two files, `containerd-shim-runv8-shared-v2` and `containerd-shim-runv8-dedicated-v2`; it is not installed under the bare name, and one a previous install placed is removed) | `/usr/local/bin/` |
| `runv8-manager.service` (default: the placement Manager. `--single-manager`: `single/runv8-manager.service`) | `/etc/systemd/system/` |
| `runv8-manager-prestart` (prepares `/run/runv8`) | `/usr/local/libexec/runv8/` |
| `runv8-delegate-memory` (starts a Manager that runs Hosts, after it has delegated the memory controller in the unit's cgroup) | `/usr/local/libexec/runv8/` |
| `policy.json` (the prestart copies it to the Manager's runtime directory. Kept if it already exists) | `/etc/runv8/` |
| `containerd-runv8.toml` | `/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.d/runv8.toml` |
| `runtimeclass.yaml` | RuntimeClass `runv8-shared` (the Pod may share a Host with other Pods, as far as the administrator's policy allows) and `runv8-dedicated` (a Host of the Pod's own). A bare `runv8` is not installed |

What only the default (Gateway) layout installs (`--single-manager` removes these):

| File | Where |
|---|---|
| `runv8-gw@.service` (the Gateway template. Hosts run as the non-root user with UID/GID 61001) | `/etc/systemd/system/` |
| `runv8-gateway-prestart` (prepares `/run/runv8-gw-<range>`) | `/usr/local/libexec/runv8/` |
| `runv8-dedicated.service` (the Manager that serves only dedicated Pods; `install.sh` enables and starts it) | `/etc/systemd/system/` |
| `runv8-dedicated-prestart` | `/usr/local/libexec/runv8/` |
| `runv8-placement.conf` (passes `RUNV8_PLACEMENT=1` to the runtime's service, which starts the launcher, so that the launcher goes through the placement Manager to a Gateway) | `/etc/systemd/system/k3s.service.d/60-runv8-placement.conf` (with `--cri-o`: `crio.service.d/60-runv8-placement.conf`) |

What the node gets once a Manager is running: for each parent slice that holds Pods (`kubepods.slice` and, under it, `kubepods-burstable.slice` and `kubepods-besteffort.slice`), one empty slice (`kubepods-runv8.slice`, `kubepods-burstable-runv8.slice` and `kubepods-besteffort-runv8.slice`, created when a runv8 Pod is first placed under that parent). kubelet stops a running Pod when the cpuset controller is not available in the Pod's cgroup. systemd keeps cpuset enabled under a parent slice only while some unit under it asks for cpuset. This slice asks for it (nothing runs in it). It stays after the Pods are gone.

`install.sh` creates the user the dedicated Hosts run as (`runv8-host`, UID/GID 61001, a system account, no shell) if it does not exist. If an account with that name already has that UID/GID, it does nothing. If the name or the number belongs to a different account, it installs nothing and stops.

`install.sh` does not build. If any of the 4 files in `bin/` is older than the sources (`*.go`, `*.rs`, `*.js`, `go.mod`, `go.sum`, `Cargo.*`), it installs nothing and stops.

Without `--cri-o`, `install.sh` needs `/usr/local/bin/k3s` and installs nothing without it. It never guesses the runtime from what is on the node. Installing for one runtime removes the files of the other.

## With CRI-O

`--cri-o` is for a node whose kubelet already uses CRI-O; it does not switch a node from containerd to CRI-O. It needs CRI-O 1.36.8 or later (1.37.3 or later for 1.37). With an older CRI-O a restart of a runv8 service leaves Pods that cannot be deleted, and CRI-O crashes at its next start; `install.sh` refuses one, or one whose version it cannot read, before it changes anything.

**Directories.** `install.sh` does not read CRI-O's configuration, so it assumes CRI-O's defaults. If you changed the storage directories (`runroot`, `root`) or `container_exits_dir` (default `/var/run/crio/exits`; runv8 needs it in `/run`, outside its own directories), say so before you install, in a `70-local.conf` in the drop-in directory of each unit your layout installs (`/etc/systemd/system/runv8-manager.service.d/` and, without `--single-manager`, also `runv8-dedicated.service.d/` and `runv8-gw@.service.d/`), with the lines for what you changed:

```ini
[Service]
Environment=RUNV8_BUNDLE_ROOTS=<runroot>/overlay-containers
Environment=RUNV8_ROOTFS_ROOTS=<root>/overlay
Environment=RUNV8_CRIO_EXITS_DIR=<container_exits_dir>
```

`install.sh` leaves these files alone. If you add or change them later, run `install.sh` again. Remove them before you install for containerd again, or they still win.

Then install:

```sh
make
sudo sh deploy/install.sh --cri-o      # add --single-manager for that layout
sudo systemctl restart crio            # when install.sh ends by asking for it (it does after a first install)
```

On a node without `/usr/local/bin/k3s`, `install.sh` does not touch the cluster: it applies and removes no RuntimeClass, and where this page says `k3s kubectl` or `k3s crictl`, use your own `kubectl` and `crictl`. Apply the RuntimeClasses once, from where an administrator's `kubectl` works:

```sh
kubectl apply -f deploy/runtimeclass.yaml
```

CRI-O learns that a container ended from the answer to one call on its connection to the Pod's task service, and it does not open that connection again. So runv8 also tells it as `conmon` does for other containers, with an empty file named after the container in the exits directory: the Manager or Gateway makes it when a task ends, and when a runv8 service itself ends (stopped, restarted or killed), `runv8-manager --leave-crio-exits`, which its unit runs in `ExecStopPost=`, makes it for the containers whose Manager or Gateway no longer runs. Every installed runv8 unit must name CRI-O's own `container_exits_dir`.

CRI-O starts to watch its exits directory after it has restored its containers, and can miss files made before that. While an exit file is there, runv8 therefore exchanges it with a second file, which makes another event.

The first retry is due after 5 seconds, and each successful exchange doubles the wait for the next. For the containers of a Gateway which has ended, the placement Manager retries in its periodic sweep, which normally starts 30 seconds after the previous one finished, so those retries can come later.

CRI-O can process one exit more than once: `PostStop` hooks and NRI plugins must tolerate repeated calls for one container. After five successful exchanges for one container, runv8 records `task.exit_file_repeated`, once for each run of a Manager or Gateway whose exits it retries. Restarting the process that retries resets the count and the warning.

For tasks created from CRI-O bundles, the task service returns exit code 255 in `State` until it confirms the exit. If CRI-O cannot retrieve the final status, it can keep 255 even after a successful exit, and a Job or a Pod with `restartPolicy: OnFailure` can then repeat completed work.

What `--cri-o` installs besides the executables, the units and the policy of the tables above:

| File | Where |
|---|---|
| `crio-runv8.conf` (the handlers `runv8-shared` and `runv8-dedicated`) | `/etc/crio/crio.conf.d/60-runv8.conf` |
| `runv8-cri-o.conf` (the directories of CRI-O that the Managers and Gateways trust instead of those of k3s's containerd, its exits directory, and `ExecStopPost=`) | `<unit>.d/60-runv8-cri-o.conf` of each installed `runv8-manager.service`, `runv8-dedicated.service` and `runv8-gw@.service`, in `/etc/systemd/system/` |

Restarting CRI-O does not stop the Pods that run.

**Images.** `runv8-image --import` puts an image into the containerd of k3s only. For CRI-O, write the image to a file and copy it with `skopeo`, either into the node's storage or to a registry:

```sh
./bin/runv8-image -t runv8-http:1 -o runv8-http.tar examples/http.js
sudo skopeo copy oci-archive:runv8-http.tar containers-storage:docker.io/library/runv8-http:1
# or, to a registry (name the image for it with -t):
skopeo copy oci-archive:runv8-http.tar docker://registry.example.com/runv8-http:1
```

From a registry, change the image name in `examples/http.yaml` and its `imagePullPolicy: Never`.

**Usage figures.** With CRI-O at its default socket, kubelet reads cgroups itself, so runv8 Pods do not appear in `/stats/summary`, `/metrics/resource` or `kubectl top`. With kubelet's feature gate `PodAndContainerStatsFromCRI`, kubelet takes the figures from CRI-O, which asks runv8 (checked with Kubernetes 1.36.5). The gate is alpha in Kubernetes 1.36 and carries a risk for the whole node, described below; without it, only the figures of runv8 Pods are missing.

Set the gate only on the nodes that run runv8 Pods, then reboot each of them; what runs there stops meanwhile. With k3s, put this in a `.yaml` file in `/etc/rancher/k3s/config.yaml.d/`:

```yaml
kubelet-arg+:
  - "feature-gates=PodAndContainerStatsFromCRI=true"
```

With another Kubernetes distribution, set `featureGates: {PodAndContainerStatsFromCRI: true}` in kubelet's configuration.

The risk, seen with and without runv8: kubelet keeps the list of mounts it found when it started. If Pods were running then, `/stats/summary` can fail once one of them is gone, and while it fails, kubelet does not evict Pods when memory or disk runs short. `/metrics/resource`, which Metrics Server reads for `kubectl top`, kept working.

A reboot of the node, instead of a restart of kubelet (or k3s) alone, makes this less likely, because kubelet then starts before the Pods. On the kubeadm node below, over two boots, `/stats/summary` answered after each of 13 rounds of replacing the test Pods. So reboot the node also after anything else that restarts kubelet, such as an upgrade.

When it happens, kubelet logs `cannot find filesystem info for device`, and this command fails with the same words (`NODE` is the node's name). It can come and go as Pods are replaced, so one good answer does not rule it out:

```sh
kubectl get --raw "/api/v1/nodes/NODE/proxy/stats/summary" >/dev/null
```

**What has been checked.** Single nodes with CRI-O 1.36.8 and no SELinux labels on containers (`selinux = false`): k3s 1.36.5, with `runc` as CRI-O's runtime for other containers, and a kubeadm cluster of Kubernetes 1.36.5 on Debian 13, with `crun` and with Cilium 1.20.3 in place of kube-proxy. The usage figures of runv8 Pods, with the gate, were checked in `/stats/summary` on k3s and, on the kubeadm node, in `/metrics/resource` and with Metrics Server 0.9.2: `kubectl top pod` listed shared and dedicated Pods, and a HorizontalPodAutoscaler on CPU took a Deployment of each from 1 Pod to 4 under load and back to 1 after it.

## A Host of the Pod's own (RuntimeClass `runv8-dedicated`)

A Pod with `runtimeClassName: runv8-dedicated` is not put on a shared Host. It gets a dedicated Host that runs in the Pod's own cgroup (a transient systemd unit). The Host's CPU and memory limits are the Pod's `resources.limits`, and it cannot use swap. After LimitRange defaults are applied, a Pod whose `limits` lack CPU or memory, or whose memory limit is below 192 MiB (the Host's own 128 MiB plus the 64 MiB heap of one task), is refused when its sandbox starts, with the reason `pod_limits_required` (shown by `kubectl describe pod`). A dedicated Host runs as the non-root user given by `--dedicated-host-user` (UID:GID). Both layouts `install.sh` installs pass UID/GID 61001.

A `runv8-shared` Pod is the opposite: if it has even one of `resources.limits` (CPU or memory), it is refused with `pod_limits_declared` when its sandbox starts (the reason is in the `FailedCreatePodSandBox` event of `kubectl describe pod`). A shared Host runs outside the Pod's cgroup and cannot keep the Pod's limits. For both RuntimeClasses, what is judged is "the CPU and memory limits the Pod has after LimitRange defaults are applied"; whether the user wrote them is not looked at. In a namespace where a LimitRange adds default CPU or memory limits, a `runv8-shared` Pod is refused for the same reason because of the limits that were added, and kubelet keeps trying to recreate it and it does not run. Use `runv8-dedicated` in that namespace. A dedicated Pod passes runv8's check if, after defaults are applied, it has both CPU and memory of at least 192 MiB; if it has only one of them, it is refused with `pod_limits_required`.

In the default (Gateway) layout, a dedicated Pod is not placed on a Gateway. It is handed directly to a Manager that serves only dedicated Pods (`runv8-dedicated.service`, `runv8-manager --dedicated`, `/run/runv8-ded`). The launcher learns the handler from the executable name (`containerd-shim-runv8-dedicated-v2`) and goes to this Manager's socket only when the runtime's service (k3s; with `--cri-o`, `crio`) has the runv8 drop-in (`RUNV8_PLACEMENT=1`). In the `--single-manager` layout, that one Manager also serves dedicated Pods. The record of dedicated Hosts (the journal) stays in the Manager's runtime directory (`/run/runv8-ded/dedicated`; with `--single-manager`, `/run/runv8/dedicated`), and when the Manager starts again, it ends the dedicated Hosts of the previous start.

## The promise of a shared Host (RuntimeClass `runv8-shared`)

Sharing is for code that can trust the other code it shares a Host with. When one Pod uses up the Host's memory, the whole Host goes down and the containers of the Pods on that Host end together. With the default restart policy, kubelet restarts all of them. If a Pod uses up memory while it loads (the top level of the module), the Host goes down each time that Pod starts, and the Pods beside it may stop again and again. Recovery time is not guaranteed. To limit the memory of each Pod, use a dedicated Pod (`runv8-dedicated`).

## How Hosts are divided (`/etc/runv8/policy.json`)

```json
{"version":1,"group_by":"node"}
```

- `version`: 1 (required)
- `group_by`: the widest range of Pods that may share a Host (the administrator decides). `pod` (the default when `group_by` is left out: one Host per Pod; `runv8-shared` Pods do not share either), `namespace` (up to the Pods of one namespace), `node` (up to every Pod of the node), `image` (see the note below). On a first install, if no policy exists, `install.sh` installs `deploy/policy.json` (`node`). If the policy file is removed after installing, the Manager does not start.
- `group_by: pod` only gives each Pod a separate Host process; it does not take memory limits. A `runv8-shared` Pod that writes `resources.limits` is refused with `pod_limits_declared` even under `pod`. A Pod that needs a memory limit uses `runv8-dedicated`.
- A Pod can only narrow the range. `runtimeClassName: runv8-dedicated` is a Host of that Pod alone. The Pod annotation `runv8.dev/host-group` divides the inside of the range further, by Pods with the same value (a Pod never joins Pods with the same value across the range; under `pod` it changes nothing; the empty string `""` is "not specified", the same as no annotation). Under the `namespace` range, a Pod whose namespace is not known gets a Host of its own.
- Use `image` only where the users of the same cluster trust one another. It groups the apps inside a Pod by the SHA-256 of their module and puts them on the same Host across Pods (it does not divide by namespace; the range is the same as `node`, and apps are grouped among Pods with the same annotation). Do not use it in a cluster that runs other people's code.
- There are only two RuntimeClasses, `runv8-shared` and `runv8-dedicated`. On a node with k3s, `install.sh` removes the `runv8` that a previous install created (its handler is also `runv8`; a `runv8` that an administrator created pointing to another handler is kept). A new Pod that uses `runtimeClassName: runv8` is rejected at Admission because the RuntimeClass does not exist. A Pod that already exists keeps running, but when its sandbox is recreated, kubelet looks up the RuntimeClass and fails. Change the `runtimeClassName` in the template of the Deployment or other object that creates the Pods to `runv8-shared`, and recreate the Pods. Installing over an existing install stops the Manager and the Gateways, so move the Pods of the old `runv8` to `runv8-shared` with this change before you reinstall.
- Before it places or stops anything, `install.sh` checks an existing `/etc/runv8/policy.json` with the new `runv8-manager --check-policy=<file>`. If the new Manager does not accept the policy (a value of an earlier version, a mistake in the syntax, an unreadable file and so on), it changes nothing, stops, and prints the reason in the Manager's words. It does not rewrite the file by itself, so that the range does not widen. Fix it and run `install.sh` again.
- With a mistake in the file or its contents, the Manager does not start (in the start-failure log `manager.start`, `reason` is `policy_file` and `class` is `invalid_config`). A mistake in the file is one of two things: the copy in the Manager's runtime directory (`/run/runv8`; the dedicated Manager uses `/run/runv8-ded`), which the prestart makes from the one in `/etc/runv8`, is not a regular file owned by the Manager's user with mode 0600, or the file is larger than 64 KiB. `--check-policy` does not judge the owner and mode of the file you give it. For a mistake about a key (an unknown key, the same key twice, a missing `version` or one that is not 1, an invalid `group_by` value), `option` shows the key name. But if the key name is not one lowercase letter followed by up to 63 lowercase letters, digits or `_` (an empty key, `GroupBy`, `group-by`, `--debug` and so on), `option` is `invalid`.

Applying a change (after you fix `/etc/runv8/policy.json`, have the Manager itself check it before the restart. If you restart with a policy that does not start, the service you stopped does not come back. `--check-policy` starts nothing and does not touch the lock or the contents of `/run`; if it accepts the policy it prints nothing and ends, and if not, it prints the reason and ends with 1. It is the same check `install.sh` makes of an existing policy):

```sh
sudo /usr/local/bin/runv8-manager --check-policy=/etc/runv8/policy.json && sudo systemctl restart runv8-manager
```

- Default (Gateway) layout: `sudo systemctl restart runv8-manager`. The placement Manager reads the policy when it starts, and only this Manager makes the decision (which Pod goes on which Host), once for each Pod. A Gateway only uses the result it is given and does not read the policy. There is one Gateway for each range (the node, a namespace, a Pod), and its name is decided by the range alone (it does not grow with Pod annotations; an annotation only divides Hosts inside a Gateway). A running Pod stays where it was placed (when the Pod is recreated, the new policy decides), and if you narrow the policy, new Pods go to the Gateways of the new ranges. A Gateway that is no longer used stays running after the Pods in it end. To move every `runv8-shared` Pod of the node to the new policy and clear away the old Gateways, run `sudo systemctl stop runv8-manager`, then `sudo systemctl stop 'runv8-gw@*.service'`, and last `sudo systemctl start runv8-manager`.
- `--single-manager` layout: `sudo systemctl restart runv8-manager`.

In both, with the default restart policy, kubelet recreates the containers of the Pods that were on the Manager or Gateway that was stopped.

## What usage looks like (`kubectl top`)
The CPU and memory of the app container are the values of that Pod's isolate, and they come through containerd and kubelet (`crictl stats`, kubelet's `/stats/summary` and `/metrics/resource`). On a cluster with metrics-server installed, `kubectl top pod` (also with `--containers`) shows them. With CRI-O, kubelet needs the feature gate in [With CRI-O](#with-cri-o).
- CPU: the total CPU time the Host's worker threads used while running that Pod's code (not elapsed time; time spent waiting while competing with other Pods for CPU is not counted)
- Memory: the total of the V8 heap in use and external memory. When the heap limit is exceeded (external memory has no limit), it is reported as no limit, and the free amount is 0. The share of the Host process itself (shared by the Pods of the same Host) is not included
- The values are those at the time of the Pod's last call that completed and was published. A call that is running is reflected after it completes and is published
- When no value can be taken (the Host does not answer, for example), kubelet's `/stats/summary` and `/metrics/resource` report that container as 0 and `crictl stats` leaves the field empty.
- The field of the infrastructure container (pause) is not shown yet
- **Which numbers appear depends on the RuntimeClass** (kubelet's `/stats/summary`).
  - The app container's field is the value of that Pod's isolate (as above) in both RuntimeClasses.
  - `runv8-dedicated`: the Pod-wide CPU and memory are the values of the Pod's cgroup (the Host runs inside it, so the Host's own share is included).
  - `runv8-shared`: the Pod-wide fields stay 0 (a shared Host runs outside the Pod's cgroup).

## Placing more than 110 Pods on one node

kubelet's default limit is 110 Pods. To place more than 110 in node mode (one node sharing Hosts), raise it in the k3s configuration and restart k3s. Do not rewrite an existing `/etc/rancher/k3s/config.yaml`; add one file to `config.yaml.d` (`kubelet-arg+` is the form that appends to an existing `kubelet-arg`).

```sh
sudo mkdir -p /etc/rancher/k3s/config.yaml.d
printf 'kubelet-arg+:\n  - "max-pods=300"\n' | sudo tee /etc/rancher/k3s/config.yaml.d/runv8-max-pods.yaml
sudo systemctl restart k3s
```

The node's Pod CIDR is /24 by default, so Pod IPs run out at about 250. To place more than that, the cluster has to be created again. One Host can hold up to 512 tasks. But each task reserves a 64 MiB heap and the total must fit within the Host's limit of 16 GiB, so the limit that follows is about 254.

Leave room for replacing Pods. During a rolling update, a Deployment can have up to `maxSurge` Pods above its replica count (25% by default, rounded up), and Pods that are terminating can still hold resources, so the node can need room for more than `replicas + maxSurge`: under `max-pods`, among the Pod IPs and, with `group_by: node`, among the tasks of the shared Host. A lower `maxSurge` needs less extra room, but even `maxSurge: 0` (with `maxUnavailable: 1`) can overlap with Pods that are terminating.

## Stopping and restarting the Manager (the `--single-manager` layout)

In the default (Gateway) layout, stop them with `systemctl stop runv8-manager`, `systemctl stop runv8-dedicated` and `systemctl stop 'runv8-gw@*.service'` (the Gateways). On a reinstall, `install.sh` stops all of them before it replaces them. While a runv8 service runs, do not replace `/run/runv8` with another directory: a lock on it keeps a single Manager and Gateways apart. The rest of this section describes the `--single-manager` layout.

- `systemctl stop runv8-manager`: the stop signal reaches only the Manager (the unit's `KillMode=mixed`). The Manager and the TaskService and Front that run in it stop. systemd then ends the Hosts that are still in the unit.
- `systemctl start runv8-manager` (or `restart`): the Manager does not take over the previous state and starts empty. With the default restart policy, kubelet recreates the containers of the runv8 Pods.
- When the Manager stops, containerd asks once for each runv8 Pod to be cleaned up, and gives up after a few seconds. If the Manager is not back by then, containerd can leave a small directory (about 30 KB) for that Pod under `/run/k3s/containerd`, even after the Pod is deleted. Restarting k3s removes these directories.
- To stop everything: first remove the runv8 Pods (scale the Deployment to 0, or drain the node), then `systemctl stop runv8-manager`.

## When a Manager stops taking Pods

A Manager that finds a contradiction in its own records takes no more work until it is restarted. It does not exit, so its service stays `active`. This can happen to the single Manager, to a Gateway and to the Manager of dedicated Pods, but not to the placement Manager of the default layout. What you see:

- new Pods that go to it stay in `ContainerCreating`, and `kubectl describe pod` repeats `FailedCreatePodSandBox` events. The record in their message may say `bootstrap_refused`, sometimes with the code `UNAVAILABLE`;
- requests to the Pods it already serves get a 503;
- its journal has one `manager.admission_closed` record, whose `reason` says what was wrong. The log's limits can drop it when much is logged at once; the journal may then show only later `admission.refused` records with `"reason":"manager_not_ready"`.

The events alone do not identify a stuck Manager: a service that is starting or stopping refuses Pods too, and so does the placement Manager of the default layout when it cannot start or reach a Gateway (see the Gateways' `systemctl status` and journal). Behind a stuck Manager, the Pods it already serves answer 503 as well, and go on doing so. To find the service of such a Pod, take `info.pid` from `sudo /usr/local/bin/k3s crictl inspect <container id>` and run `systemctl status <PID>`.

Before you stop or restart anything, have the Manager check the policy, and fix what it reports: with a policy that does not start, a stopped service may not come back (see "Applying a change" under [How Hosts are divided](#how-hosts-are-divided-etcrunv8policyjson)).

```sh
sudo /usr/local/bin/runv8-manager --check-policy=/etc/runv8/policy.json
```

Then clear the service that is stuck. With the default restart policy, kubelet recreates the containers of the Pods it served:

| Stuck service | What to run | Pods whose containers are recreated |
|---|---|---|
| `runv8-manager` (`--single-manager`) | `sudo systemctl restart runv8-manager` | every runv8 Pod on the node |
| `runv8-dedicated` (default layout) | `sudo systemctl restart runv8-dedicated` | every `runv8-dedicated` Pod |
| a Gateway (default layout) | `sudo systemctl stop runv8-gw@<range>.service` | the `runv8-shared` Pods of that range |

For a Gateway, use `systemctl stop`: the placement Manager starts it again when it next places a Pod there. After a `systemctl restart` it may stop the Gateway and start it once more at that point. In this layout, restarting `runv8-manager` does not clear a stuck Gateway or `runv8-dedicated`.

If a Gateway is stuck but you cannot tell which one, stop them all (this recreates the containers of every `runv8-shared` Pod):

```sh
sudo systemctl stop runv8-manager
sudo systemctl stop 'runv8-gw@*.service'
sudo systemctl start runv8-manager
```

A `group.blocked` record is narrower: it names a group of Pods whose new containers can be refused with `group_closed`. Its `blocker` field is the first condition found keeping the group closed, and there can be others behind it. The group opens again by itself once none is left, as long as its Manager is not stuck.

## Removal

1. Remove all runv8 Pods (delete the Deployments and other objects that use the RuntimeClass `runv8-shared` or `runv8-dedicated`, or scale them to 0).
2. `sudo k3s kubectl delete runtimeclass runv8-shared runv8-dedicated` (also delete a `runv8` that an earlier version created, if there is one)
3. `sudo systemctl disable --now runv8-manager` (in the default Gateway layout, follow it with `sudo systemctl disable --now runv8-dedicated` and `sudo systemctl stop 'runv8-gw@*.service'`)
4. Stop the slices the Manager created (stopping removes them; ignore any that do not exist): `sudo systemctl stop kubepods-runv8.slice kubepods-burstable-runv8.slice kubepods-besteffort-runv8.slice`
5. Remove the files `install.sh` installed (the tables above), then run `sudo systemctl daemon-reload` and `sudo systemctl restart k3s` (to remove the containerd drop-in).

With CRI-O, do the same. In step 5 remove the files of [With CRI-O](#with-cri-o) too, and restart CRI-O (`sudo systemctl restart crio`) instead of k3s.

## Known pitfalls

- The Manager's diagnostics are in `journalctl -u runv8-manager`; in the default layout, those of the Manager of dedicated Pods are in `journalctl -u runv8-dedicated` and those of a Gateway in `journalctl -u 'runv8-gw@*'`.
- Exit code 137 of an app container does not by itself mean that memory ran out: runv8 also ends a Pod's tasks with 137 when the Pod's HTTP entrance is lost. For that, look in the journal for this pair for the Pod's sandbox: `role.ended` (`role` `front`, `reason` `serve_failed`) and `task.end` (`reason` `front_lost`). Records can be dropped under load (a `diag.dropped` record, or a `dropped` field in the next record, reports it), so not finding them does not rule it out.
- For a running runv8 sandbox or container, the task PID that containerd reports (`info.pid` in the output of `crictl inspectp` for a sandbox and of `crictl inspect` for a container) is that of the Manager that serves the Pod (`runv8-manager`, a Gateway or `runv8-dedicated`), not of a process of the Pod. A signal sent to it goes to that Manager, so killing it ends every Pod it serves, and its namespaces are the node's, not the Pod's. Stop Pods through Kubernetes, and keep tools that signal or enter container PIDs away from runv8 Pods.
- When the Manager or a Gateway is out of file descriptors, a Pod's HTTP entrance stays up but cannot accept connections until some are free. Look for `front.accept_failed` for the Pod's sandbox, written at most once a minute by each running entrance. It can be dropped too, so its absence does not rule this out.
