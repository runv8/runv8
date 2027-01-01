# Security

## Reporting a vulnerability

Please do not open a public issue for a security problem. Report it privately through
GitHub's "Report a vulnerability" form in this repository's Security tab.

## Supported versions

Only the latest v0.2.x release receives fixes.

## What confines a dedicated Host

The app containers of a `runv8-dedicated` Pod run in V8 isolates inside a Host process of the
Pod's own. The confinement below is a second wall, for code that gets out of its isolate and runs
as that process. The systemd unit of every dedicated Host sets it, and no setting turns it off.
runv8 needs systemd 254 or later; this confinement has been checked with systemd 255 and 257.

- The Host runs as a UID and GID that systemd gives its unit for as long as the unit lasts, and
  that no other Host has meanwhile. It has no capability and cannot gain one (`no_new_privs`).
  The processes of other users do not appear in its `/proc`.
- The node's disks are read-only to it, and it has a `/dev` of its own without the node's
  devices. The node's content of `/home`, `/root`, `/run`, `/var`, `/tmp`, `/var/tmp` and
  `/dev/shm` is hidden from it, and it cannot write in those places; where the Host's or the
  Manager's executable is below one of them, it sees that file (see
  [deploy/README.md](deploy/README.md#a-host-of-the-pods-own-runtimeclass-runv8-dedicated) for where
  such a file keeps a Host from starting). It cannot open `/dev/hugepages`, `/dev/pts`,
  `/dev/ptmx` or `/sys/fs/selinux`, and `/proc/sys` and the cgroup tree are read-only.
- It may make only the system calls of systemd's `@system-service` and `@pkey` sets, less
  `@privileged`, `@keyring`, `@aio`, `unshare`, `setns`, `process_vm_readv`, `process_vm_writev`
  and `userfaultfd`. So `ptrace`, `bpf`, `io_uring` and `keyctl`, for example, are refused.
- It cannot make a new namespace, and `socket()` makes only IPv4 and IPv6 sockets.

Before it lets a Host start, the Manager checks that it runs as such a user, with no other group,
no capability, `no_new_privs` and a system call filter. Where that is not so, the Pod does not
start.

The confinement does not do the following:

- A mount that the node makes after a Host has started, at a place that is not hidden (below
  `/mnt` or `/usr/local`, for example), appears to the Host with that mount's own permissions: if
  every user may write there, so may the Host.
- Parts of `/sys` and `/proc` stay mounted writable. Only the permissions of the files there keep
  a Host from writing to them.
- While a container of the node runs as a UID from 61184 to 65519 without a user namespace of its
  own, a dedicated Host may be given the same UID, and their IDs then do not keep the two apart:
  the Host may be able to send signals to that container's processes and to read their files
  under `/proc`, and a container that shares the node's process namespace may be able to do the
  same to the Host. A container may get such a UID from `runAsUser` or from the user that its image names. Do
  not run other containers of the node as a UID from 61184 to 65519 on the node.
- Shared Hosts are not confined this way. Those of a node run as the same user as one another: UID
  and GID 61001 with the installed units of the default layout, root in the single-Manager layout.
- A Host can read the files of the node that every user may read, in `/etc` and `/usr` for
  example.

It is also no defence against a flaw in the Linux kernel or a side channel of the CPU, and it does
not limit what a Host reaches over the Pod's network.

## Out of scope

A shared Host is not a security boundary between Pods. Pods of `runv8-shared` may share a
Host, and Pods that share a Host fail together when one of them uses up the Host's memory
(see [Sharing a Host](README.md#sharing-a-host-what-to-expect)). `group_by: image` groups
apps of different Pods and is only for users who trust one another. A report that one Pod
on a shared Host can bring down, slow down or exhaust the Pods beside it is expected
behaviour, not a vulnerability. Use `runv8-dedicated` for code you do not trust to share a
Host.

There is no promised response time.
