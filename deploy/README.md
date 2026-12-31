# Installing on a single node

This page starts with the containerd that k3s brings. For CRI-O, under k3s or another Kubernetes distribution, see [With CRI-O](#with-cri-o); what is not repeated there is the same.

```sh
make                      # the three Go binaries (-trimpath) and the Host (release build). The Host needs RUSTY_V8_ARCHIVE (see the Quick start in ../README.md)
sudo sh deploy/install.sh
sudo systemctl restart k3s   # when install.sh ends by asking for it (it does after a first install)
```

k3s reads the runv8 drop-ins (containerd's and the one of its own unit) only when it starts, and `install.sh` does not restart it. `install.sh` ends by asking for the restart unless the running k3s started with these drop-ins; it also asks when it cannot tell (k3s is not running, for example). It looks for an identifier, `RUNV8_DROP_INS`, in the environment of the running k3s. The drop-in of the k3s unit sets this identifier, and `install.sh` makes a new one whenever it changes either drop-in. After an upgrade from a version earlier than 0.1.2, the running k3s has no such identifier, so `install.sh` asks for a restart. It asks again in later runs until k3s has been restarted. It cannot see that k3s was restarted with a drop-in changed by hand and that the drop-in was then changed back: restart k3s once more after that. It looks at runv8's settings only, not at whether k3s itself was replaced on disk. If the running k3s has the identifier but was told the other layout (`RUNV8_PLACEMENT` set or unset by something other than `install.sh`), `install.sh` ends with an error that says so. Remove that setting, if it is still there, and run `sudo systemctl daemon-reload && sudo systemctl restart k3s` (`crio` in place of `k3s` with CRI-O); while the setting is there, a restart does not help. With a setting that removes `RUNV8_DROP_INS`, every run asks for the restart. A run that ends before every file is in place says nothing about k3s: fix what it reported and run it again. After a first install, runv8 Pods stay in `ContainerCreating` until k3s is restarted.

In the default layout, `runv8-manager.service` is a Manager that only places Pods (`--placement --gateway-scope=group`). It starts a Gateway (`runv8-gw@<range>.service`) when it first needs one for a `runv8-shared` Pod in that range, and hands the Pods of the range over to it. The policy's `group_by` determines whether a range covers the node, a namespace or one Pod sandbox. One Gateway can serve several groups of Pods, each on a Host of its own. A Gateway runs the task services of its Pods in its own process, and starts a separate process for each Host. `--gateway` names this layout and is still accepted, to match earlier instructions.

To choose the layout in which one Manager runs all the Hosts, add `--single-manager` when installing. To switch layouts, install again with the arguments of the layout you want (`install.sh` removes the files of the other layout).

```sh
sudo sh deploy/install.sh --single-manager
sudo systemctl restart k3s   # after you switch layouts (the drop-in of the k3s unit changes)
```

What `install.sh` installs (the executables in `bin/`, and what both layouts install; with `--cri-o`, the containerd drop-in is replaced by the files of [With CRI-O](#with-cri-o)):

| File | Where |
|---|---|
| `bin/runv8-{manager,host,image}`, `bin/containerd-shim-runv8-v2` (installed under the handler names, as two files, `containerd-shim-runv8-shared-v2` and `containerd-shim-runv8-dedicated-v2`; it is not installed under the bare name, and one a previous install placed is removed) | `/usr/local/bin/` |
| `runv8-manager.service` (default: the placement Manager. `--single-manager`: `single/runv8-manager.service`) | `/etc/systemd/system/` |
| `runv8-manager-prestart` (prepares `/run/runv8`. `--single-manager`: `single/runv8-manager-prestart`) | `/usr/local/libexec/runv8/` |
| `runv8-delegate-memory` (starts a Manager that runs Hosts, after it has delegated the memory controller in the unit's cgroup) | `/usr/local/libexec/runv8/` |
| `policy.json` (the prestart copies it to the Manager's runtime directory; while a Manager runs on that directory, the prestart fails and leaves its copy as it is. Kept if it already exists) | `/etc/runv8/` |
| `containerd-runv8.toml` | `/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.d/runv8.toml` |
| `60-runv8-placement.conf` (written by `install.sh`: the identifier `RUNV8_DROP_INS` described above. In the default layout it also has what `runv8-placement.conf` says, `RUNV8_PLACEMENT=1`: the runtime's service starts the launcher, which with it takes a `runv8-shared` Pod through the placement Manager to a Gateway and a `runv8-dedicated` Pod to `runv8-dedicated.service`) | `/etc/systemd/system/k3s.service.d/` (with `--cri-o`: `crio.service.d/`) |
| `runtimeclass.yaml` | RuntimeClass `runv8-shared` (the Pod may share a Host with other Pods, as far as the administrator's policy allows) and `runv8-dedicated` (a Host of the Pod's own). A bare `runv8` is not installed |

It installs no `/etc/runv8/config.json`: see [Settings](#settings-etcrunv8configjson).

What only the default (Gateway) layout installs (`--single-manager` removes these):

| File | Where |
|---|---|
| `runv8-gw@.service` (the Gateway template. Hosts run as the non-root user with UID/GID 61001) | `/etc/systemd/system/` |
| `runv8-gateway-prestart` (prepares `/run/runv8-gw-<range>`) | `/usr/local/libexec/runv8/` |
| `runv8-dedicated.service` (the Manager that serves only dedicated Pods; `install.sh` enables and starts it) | `/etc/systemd/system/` |
| `runv8-dedicated-prestart` | `/usr/local/libexec/runv8/` |

What the node gets once a Manager is running: for each parent slice that holds Pods (`kubepods.slice` and, under it, `kubepods-burstable.slice` and `kubepods-besteffort.slice`), one empty slice (`kubepods-runv8.slice`, `kubepods-burstable-runv8.slice` and `kubepods-besteffort-runv8.slice`, created when a runv8 Pod is first placed under that parent). kubelet stops a running Pod when the cpuset controller is not available in the Pod's cgroup. systemd keeps cpuset enabled under a parent slice only while some unit under it asks for cpuset. This slice asks for it (nothing runs in it). It stays after the Pods are gone.

`install.sh` creates the user the dedicated Hosts run as and its group (`runv8-host`, UID/GID 61001, a system account, no shell). It keeps an existing `runv8-host` user with UID and primary GID 61001, whatever its group is called, and creates the group only if the name `runv8-host` and GID 61001 are both free. The name and the UID must lead to the same account, or neither may exist. If the name or a number belongs to a different user or, when there is no `runv8-host` user yet, to a different group, it replaces nothing and stops. It asks `getent`, so on a node that takes accounts from a directory service, run it while that service answers.

`install.sh` does not build. If any of the 4 files in `bin/` is older than what it is built from, it replaces nothing and stops. It looks at the Go, Rust and JavaScript files, `Cargo.toml` and `Cargo.lock` under `cmd/`, `internal/` and `host/`, except in directories named `target`, and at `go.mod`, `go.sum` and the `Makefile`. For every file except `runv8-image` it also looks at `CHANGELOG.md`, which supplies the version, and for the Host at `rust-toolchain.toml`. It compares only the times of the files, for the whole tree at once: a change to the Host alone also makes the Go binaries count as old, and it does not notice a file that was removed, one that was put back with an older time, or a different `VERSION`.

`install.sh` first checks what it can and copies each new file next to its place. Only then does it stop the Managers, the Gateways and the Hosts of dedicated Pods. Once they have stopped, it moves the copies into place and removes the files that are no longer used (CRI-O's drop-in has an additional filesystem requirement: see [With CRI-O](#with-cri-o)). If one of the services does not stop, or systemd does not say that it has, `install.sh` replaces nothing and tries to restart the Managers that were running before; if one does not start, it says so. The placement Manager starts a Gateway when it next places a Pod there, and kubelet recreates the stopped containers according to each Pod's restart policy. If `install.sh` fails after the first file has been replaced and before systemd has read the new units, the services stay stopped, and it says so: fix what it reported and run it again. Once systemd has read them, `install.sh` tries to enable and start each Manager of the layout. It tries to start a Manager even if enabling it fails. If `/usr/local/bin/k3s` is an executable file, it also tries to apply the RuntimeClasses. If one of these steps fails, it still tries the others, but keeps the RuntimeClass `runv8` of an earlier version, then reports the failure and ends with an error. The new files stay in place, and the new Managers may already be running: fix what it reported and run it again. From the start of the service shutdown until it has tried to start the Managers, `install.sh` ignores Ctrl-C and the signals HUP, TERM and PIPE. After a `kill -9` or a power failure, run the installer again with the same files and options. It removes leftover copies subject to the checks below. The account, the directories and a first `policy.json` that it has made stay whatever happens afterwards. Its checks also make systemd read all unit files again (`systemctl daemon-reload`), even if it then refuses to install.

After replacing the files on a node with SELinux, `install.sh` runs `restorecon` on the installed files, their directories and some of the directories above. That includes directories shared with other software, such as `/usr/local/bin`, `/usr/local/libexec`, `/etc/systemd/system`, `/var/lib/rancher` and `/var/lib/rancher/k3s` (with `--cri-o`, `/etc/crio`), but not other files in them. It also includes an existing `/etc/runv8/policy.json` and `/etc/runv8/config.json`. This can undo a label that was set for the time being, with `chcon` for example. File context rules set with `semanage fcontext` stay in effect.

Only one `install.sh` runs at a time on a node; a second one stops at once (that of 0.1.1 and earlier does not, so do not run one of those beside it). While it runs, nothing else may start a service of runv8 (neither you nor a monitor or timer that restarts services), update or restart the runtime, or change the policy, the config file, the drop-ins of these services, the files that `install.sh` replaces or removes, the file names it reserves (listed below), the mounts on the way to any of these, or the directory you install from. What starts while the files are replaced can be a mix of two versions, and a file that appears at one of these paths just after the installer has checked it can be replaced or removed. The installer checks file identities again after stopping the runv8 services. It does not recheck the contents of every file.

runv8 reserves service names that begin with `runv8-gw@` or `runv8-app-`, followed by exactly 32 lowercase hexadecimal digits and `.service`. The installer stops every matching service loaded by systemd. Do not use these names for your own services.

`install.sh` reserves the following file names for its temporary copies, for both layouts and both container runtimes. Before making its own copies, it removes any regular file that its first check has found at these paths with a hard link count of one, regardless of who created it. This can happen even if the installation later fails. Before each run, including a retry, move any files you want to keep out of these paths:

- The name of each file it installs with `.runv8-new` appended. For CRI-O's drop-in, the temporary copy is `/etc/crio/60-runv8.conf.runv8-new`.
- The names that 0.1.1 used in `/usr/local/bin/` for temporary copies of its executables: `runv8-manager.new`, `runv8-host.new`, `runv8-image.new`, `containerd-shim-runv8-shared-v2.new` and `containerd-shim-runv8-dedicated-v2.new`.

For each temporary copy, the installer records its path, file type, hard link count, device number, inode number and time of last status change (`ctime`). The record describes the file that the installer has created, even if a mount changes and another file appears at that path. Before and after stopping the runv8 services, it checks every reserved path. Each copy awaiting installation must still match its record, allow writing and be on the same mount as its parent directory. All other reserved paths must be unused. If any of these checks fails, the installer stops before replacing any installed files.

On exit, the installer tries to remove only the copies that still match their records. It leaves changed or unexpected files in place. A later run may remove them under the rules above.

The installer stops before it replaces any file if one of these conditions applies:

- A file the installer would replace or remove is a mount point or a symbolic link to a directory. For files it will move into place or remove after the services stop, the installer checks write access to their parent directories and to each existing regular file it would replace or remove. For CRI-O's drop-in, it checks both directories involved in the move. For a symbolic link, it does not check write access to the link target. The installer requires `lsattr` (from e2fsprogs). It stops if `lsattr` reports any of these directories or regular files as append-only (`chattr +a`). Before creating the first `policy.json`, it also checks `/etc/runv8` for this attribute. If `lsattr` reports that the filesystem does not support the check, the installer proceeds without it for that path, unless the check has worked for that path before in the same run. An undetected restriction can then cause installation to fail after some files have been replaced. The installer stops if `lsattr` is missing, if a check that worked before becomes unavailable, or if the check fails for any other reason. Creating links with `systemctl enable` comes later and can still fail after the files have been replaced.
- A temporary copy is created with group or other permissions that its final mode does not have, which can happen when its directory has a default ACL. A user who opens the copy before its mode is set could keep it open after it has been installed. The group permissions can be the mask of the ACL, so the installer can refuse a copy even if no other user has those permissions.
- Two of the directories where it writes or removes files, for either runtime, are the same directory, through a symbolic link for example: the drop-in directories of `runv8-manager.service`, `runv8-dedicated.service`, `runv8-gw@.service`, `k3s.service` and `crio.service`, those of containerd and CRI-O, `/etc/crio`, `/etc/runv8`, `/etc/systemd/system/multi-user.target.wants` and the directories of the units and the executables.
- A checked path passes through an entry directly under `/run` whose name begins with `runv8`, or through a runtime directory of runv8 mounted elsewhere. This includes symbolic links that eventually lead outside it. A service of runv8 can remove what is there when it stops or starts. The checked paths are:
  - the directories above, `/etc/runv8/policy.json`, `/etc/runv8/config.json`, `/usr/local/bin/k3s` and, with `--cri-o`, the executable that `crio.service` names;
  - all entries matching `runv8-gw@*.service.d` in `/etc/systemd/system/`, and all non-hidden `*.conf` files in the matching directories and in the drop-in directories of the five units listed above;
  - all `.toml` files in the drop-in directory of containerd, and all entries in that of CRI-O and in its subdirectories, including hidden ones. The installer checks symbolic links within CRI-O's drop-in directory but does not recursively list the contents of directories reached through those links.

  For the other container runtime, the installer skips dangling symbolic links when checking drop-in paths and comparing drop-ins before and after the runv8 services stop. It still checks the drop-in directories themselves and rejects names containing newlines. It also removes its own obsolete drop-ins, including dangling symbolic links. This exception to the checks does not apply to drop-ins for runv8's own services.
- A checked path passes through one of the temporary file names reserved by `install.sh` and listed above, or resolves to the same file as one of them, through a bind mount for example. With `--cri-o`, keep the drop-in directory for `crio.service` outside `/etc/crio/crio.conf.d`. CRI-O reads every file in that tree, including any temporary copy of the unit drop-in placed there.
- A reserved name is already in use by anything other than a regular file with a hard link count of one. The installer leaves it in place and stops.
- A checked path contains a dangling symbolic link. This includes links in parent directories of the files the installer manages. Fix or remove the link before installing. Otherwise, creating a directory during installation or service startup could make the link resolve to a file that the installer never checked.
- A drop-in listed above or the drop-in directory of a Gateway instance has a newline in its name. The same rule applies to directories directly under `/run` whose names begin with `runv8`.
- `install.sh` cannot look at a part of a checked path or list one of these drop-in directories, or a checked path leads through more than 40 symbolic links. A part that does not exist yet is not a reason to refuse.
- The installer detects a change in the files or directories it recorded before stopping the runv8 services. It checks for missing paths, changes in device or inode, and changes to the list of drop-ins. It treats a file with a link count of zero as missing, even if the file is still accessible through a mount. The checks include the runtime executables. The installer also checks every reserved path as described above. Changes to a temporary copy's contents, permissions or other attributes can update its `ctime`. The installer checks whether any installation directory, `/etc/runv8/config.json`, `/usr/local/bin/k3s` or `/sys/fs/selinux/enforce` appeared or disappeared during shutdown, and whether `/usr/local/bin/k3s` became executable or stopped being so. It uses the presence of `/sys/fs/selinux/enforce` to decide whether to run `restorecon`. If it detects any of these changes, it stops before replacing any files and tries to restart the Managers that were running before. These checks can detect some cases in which a subdirectory of a runv8 runtime directory is mounted elsewhere.
- For containerd: `/var/lib/rancher/k3s/agent/containerd/io.containerd.snapshotter.v1.overlayfs` or a directory above it is a symbolic link. runv8 follows no link on the way to the images, so no container could be created. To keep the data elsewhere, mount that storage at `/var/lib/rancher`, for example. (`install.sh` supports only the default data directory of k3s, `/var/lib/rancher/k3s`.)
- The service of the runtime you install for (`k3s.service` or `crio.service`) already uses a different file named `60-runv8-placement.conf`, in another directory (`/run/systemd/system/crio.service.d/`, for example). The one that `install.sh` installs would hide it.
- `/etc/runv8/policy.json` is, through a bind mount for example, the same file as `/run/runv8/policy.json` or `/run/runv8-ded/policy.json`, the copies that the services make of it when they start. The same applies to `/etc/runv8/config.json` and the `config.json` of those two directories.
- A drop-in leaves the unit that runs the layout's shared Hosts (`runv8-gw@.service`, or `runv8-manager.service` with `--single-manager`) a hard limit of open files (`LimitNOFILE=`) below 524288: a Host does not start with less. `install.sh` names the unit, the drop-in and the value. A lower soft limit alone is no reason: a Host raises it to the hard one. For this it reads the `.conf` drop-ins of that unit (of `runv8-gw@.service`, also those of each Gateway instance that has a directory of its own), and those for all `runv8-*` services or all services (`runv8-.service.d`, `service.d`), in `systemd/system/` under `/etc`, `/run`, `/usr/local/lib` and `/usr/lib`. It reads decimal numbers and `infinity`, and takes another form (`0x80000`, for example) as enough: a Host with too low a limit then does not start.
- The path to `/etc/runv8/policy.json` or `/etc/runv8/config.json` passes through a symbolic link that the installer replaces or removes. The installer also stops if one of these files is the same file as one it replaces or removes, for example through a bind mount or a hard link. The installer checks only these two files for these dependencies. Make sure your other symbolic links do not depend on files or links that the installer replaces or removes.

Keep installation directories, configuration files, runtime executables and all paths leading to them outside runv8's runtime directories (`/run/runv8*`). This includes files referenced by your drop-ins, such as files specified by `EnvironmentFile=`. The installer does not check those files. This rule also applies to bind mounts of these directories and their contents. A runv8 service can delete files there when it stops, and a Manager can delete them when it starts, even after the installer has completed its checks.

If the installer detects that a file it recorded has disappeared during shutdown, it stops before replacing any files. It cannot detect every such loss and does not restore deleted files.

Without `--cri-o`, `install.sh` needs an executable `/usr/local/bin/k3s` and replaces nothing without it. It never guesses the runtime from what is on the node. Installing for one runtime removes the files of the other.

## With CRI-O

`--cri-o` is for a node whose kubelet already uses CRI-O; it does not switch a node from containerd to CRI-O. It needs CRI-O 1.36.8 or later (1.37.3 or later for 1.37). With an older CRI-O a restart of a runv8 service leaves Pods that cannot be deleted, and CRI-O crashes at its next start, so `install.sh` checks the version before it stops a service or replaces a file. It checks the executable that `crio.service` and its drop-ins name. If CRI-O is running, it also checks the running executable. It refuses unsupported versions, prereleases such as `1.36.8-rc.1`, and an executable whose version it cannot determine. After you replace an older CRI-O, restart CRI-O before you run `install.sh`.

**Directories.** `install.sh` does not read CRI-O's configuration and assumes its default directories. If you changed `runroot`, `root` or `container_exits_dir` (default `/var/run/crio/exits`), configure the corresponding variables before installing.

The exits directory must be a clean path under `/run` or `/var/run`, and the first component below that must not begin with `runv8`. A service that is given an invalid path does not start. Set `RUNV8_CRIO_EXITS_DIR` in every runv8 unit on a CRI-O node. An empty value turns off that unit's reports of exits and its retries, and the single or the dedicated Manager can then also remove pending reports when it starts. The directory itself must be outside runv8's runtime directories, also when the path goes through a symbolic link, and on the same mount as those directories. On another mount, containers can be created, but their exits cannot be reported, and the log says `task.exit_file_failed` with `reason=other_mount`. Only CRI-O and runv8 may put anything in this directory, and only regular files. Do not use the exits directory or its files for logs or any other purpose, even under another name.

Create `70-local.conf` in `/etc/systemd/system/runv8-manager.service.d/`. Unless you install with `--single-manager`, also create it in `/etc/systemd/system/runv8-dedicated.service.d/` and `/etc/systemd/system/runv8-gw@.service.d/`. Include only the settings you changed:

```ini
[Service]
Environment=RUNV8_BUNDLE_ROOTS=<runroot>/overlay-containers
Environment=RUNV8_ROOTFS_ROOTS=<root>/overlay
Environment=RUNV8_CRIO_EXITS_DIR=<container_exits_dir>
```

`install.sh` leaves these files alone. If you add or change them later, run `install.sh` again. Before you move the exits directory, drain the runv8 Pods from the node and let CRI-O process their exits: runv8 does not copy exit files already delivered to the old directory into the new one. `install.sh` does not see a change of `container_exits_dir`, so restart CRI-O yourself after it. `install.sh` does not check the following requirements for CRI-O. If one is not met, a service may not start or containers may not be created:

- All three are written as absolute paths without repeated slashes, a trailing slash, or `.` or `..` components. If CRI-O's own setting ends with a slash, leave that slash out. The first two contain no comma, and the one in `RUNV8_ROOTFS_ROOTS` no `:` or `\` either.
- No part of the path to a bundle or to an image layer is a symbolic link: not the directories in `RUNV8_BUNDLE_ROOTS` and `RUNV8_ROOTFS_ROOTS`, nor those above or below them. If `/var/lib/containers` is a link, for example, mount the storage there instead.
- Both directories, and those below them on the way to a bundle or to an image layer, are owned by root, with no write permission for their group or for others.
- The filesystems of the bundles and of runv8's runtime directories report when a file was made (`stat` shows it as `Birth`).

With either runtime, `RUNV8_BUNDLE_ROOTS`, `RUNV8_STDIO_ROOTS` and `RUNV8_ROOTFS_ROOTS` are comma-separated lists, and the first two do not accept `/`. The prestart scripts make a missing bundle root with mode 0711 and a missing stdio root with mode 0700 (0700 for both with CRI-O), and a directory in both lists with the mode of a stdio root. They leave a directory that is there as it is. Each stdio root must be owned by root and have mode 0700: otherwise runv8 refuses to open log FIFOs under it. Use the same bundle and stdio root settings for all units that share those directories.

When you change the runtime, in either direction, first remove from your own drop-ins the directories of the runtime you leave: they win over what `install.sh` sets, and Pods would not start. When you install for CRI-O you have to look for them yourself.

When you install for containerd, `install.sh` also checks your `.conf` files there and in the drop-in directory of each Gateway instance (`runv8-gw@<range>.service.d`), except hidden ones and links to `/dev/null`. (In the three directories above, `60-runv8-cri-o.conf` is its own file, which it removes; a file of that name in the directory of a Gateway instance is checked like any other of yours.) It refuses to proceed if one of your drop-ins has an `Environment=` line that sets `RUNV8_CRIO_EXITS_DIR` or `RUNV8_ROOTS_PRIVATE` to a value that is not empty, or `RUNV8_BUNDLE_ROOTS`, `RUNV8_STDIO_ROOTS` or `RUNV8_ROOTFS_ROOTS` to anything but a list of directories in `/run/k3s/` or `/var/lib/rancher/k3s/`. Each path must be absolute, with no `.` or `..` components, repeated slashes or trailing slash (`RUNV8_STDIO_ROOTS` takes no `:`, and `RUNV8_ROOTFS_ROOTS` no `:` or `\`). It also refuses a `%` in these three, which systemd replaces with something else: write the path itself. It finds these only where they are written out on that line, in quotes or not: not on a line that continues it, not with escapes, and not in the file of an `EnvironmentFile=` line.

So `install.sh` can miss a wrong directory in these settings. A Manager may then fail to start during the installation. Even if the installation succeeds, a Gateway or a Pod may fail to start later. An empty `Environment=` in such a file also drops what the unit of runv8 sets, and `install.sh` does not check that you set it again. This check of `Environment=` lines reads drop-ins only in `/etc/systemd/system/`. When `install.sh` removes one of its own drop-ins there, a file of the same name in a directory of lower priority (`/run/systemd/system/` or that of a package) takes effect, and one that it installs for the units of runv8 hides such a file. So give your own drop-ins names that `install.sh` does not use, in every directory.

Keep your own settings for runv8, k3s and CRI-O in separate drop-ins. `install.sh` replaces or removes the entire unit files and drop-ins it manages. It preserves an existing `/etc/runv8/policy.json` and `/etc/runv8/config.json`.

CRI-O's drop-in must be on the same mount and device as `/etc/crio`: `install.sh` refuses a `/etc/crio/crio.conf.d` that is a mount or a Btrfs subvolume of its own. The filesystem must also support renaming a file between these two directories. Otherwise `mv` may copy the file, and an interruption can leave an incomplete drop-in. CRI-O reads every file in `/etc/crio/crio.conf.d`, so that directory must not be one that `install.sh` uses for anything else; it refuses one that is.

Then install:

```sh
make
sudo sh deploy/install.sh --cri-o      # add --single-manager for that layout
sudo systemctl restart crio            # when install.sh ends by asking for it (it does after a first install)
```

It also asks for it after you switch layouts. Until you restart CRI-O then, it may show containers of the layout you left as running although they have ended. After a switch to `--single-manager`, the single Manager does not retry the reports that `runv8-dedicated` left in `/run/runv8-ded`, so restart CRI-O as above.

If you removed k3s, also remove a symbolic link left at `/usr/local/bin/k3s` that leads nowhere. If `/usr/local/bin/k3s` is missing or is not an executable file, `install.sh --cri-o` does not touch the cluster: it applies and removes no RuntimeClass, and where this page says `k3s kubectl` or `k3s crictl`, use your own `kubectl` and `crictl`. Apply the RuntimeClasses once, from where an administrator's `kubectl` works:

```sh
kubectl apply -f deploy/runtimeclass.yaml
```

CRI-O learns that a container ended from the answer to one call on its connection to the Pod's task service, and it does not open that connection again. So runv8 also reports the exit as `conmon` does for other containers: when a container exits, the Manager or Gateway renames an empty file, named after the container, into CRI-O's exits directory. If the rename fails, runv8 retries it, so CRI-O can learn of an exit a little after the task service does. Every installed runv8 unit must name CRI-O's own `container_exits_dir`.

When a runv8 service itself ends (stopped, restarted or killed), its unit runs `runv8-manager --leave-crio-exits` in `ExecStopPost=`. This tries to report the pending exits of runs that have ended, and skips runs whose locks are busy. The single and dedicated Managers retry pending notifications when they start. The placement Manager retries those of Gateways whose runs have ended.

CRI-O starts watching the directory after it restores its containers. It can miss files created during recovery. While an exit file exists, runv8 exchanges it with a second file to generate another event. Once the file is gone, runv8 reports that exit no more. If CRI-O has removed it without updating its state, as can happen while it recovers, a container that has ended can still appear to be running.

The first exchange is due five seconds after the initial notification. Each successful exchange doubles the delay. When a Manager takes over an existing retry, it starts a new five-second delay when it first sees the marker. After a Gateway exits, the placement Manager handles retries during its periodic sweep. It normally starts the next sweep 30 seconds after the previous one finishes.

CRI-O may process the same exit more than once, and may begin again before it has finished the time before. `PostStop` hooks and NRI plugins must tolerate repeated and overlapping calls for the same container. After five successful exchanges for one container, runv8 logs `task.exit_file_repeated`, once for each run of a Manager or Gateway whose exits it retries. Restarting the process that tracks the retries resets the count and the warning.

If CRI-O has already forgotten a container when its exit file arrives, for example because the first attempts to report the exit failed, that file and its second file can remain under `/run` until the node reboots. There is no limit on the number of such pairs, and `task.exit_file_repeated` can name such a container.

For tasks created from CRI-O bundles, the task service returns exit code 255 in `State` until it confirms the exit. If CRI-O cannot retrieve the final status, it can keep 255 even after a successful exit, and a Job or a Pod with `restartPolicy: OnFailure` can then repeat completed work.

For each earlier run, a Manager tries to log `task.exit_file_failed` on the first failed pass. It suppresses further records of that failure until a pass finds no failure or the Manager restarts, even if different files fail. The absence of a new record does not mean that all exits were reported. Check the container states in CRI-O as well.

What `--cri-o` installs besides the executables, the units and the policy of the tables above:

| File | Where |
|---|---|
| `crio-runv8.conf` (the handlers `runv8-shared` and `runv8-dedicated`) | `/etc/crio/crio.conf.d/60-runv8.conf` |
| `runv8-cri-o.conf` (the directories of CRI-O that the Managers and Gateways trust instead of those of k3s's containerd, its exits directory, and `ExecStopPost=`) | `<unit>.d/60-runv8-cri-o.conf` of each installed `runv8-manager.service`, `runv8-dedicated.service` and `runv8-gw@.service`, in `/etc/systemd/system/` |

Restarting CRI-O does not stop the Pods that run, and it does not start a Manager that has been stopped (`systemctl start` does).

CRI-O can crash while Pods are deleted: kubelet can ask it to reopen the log of a container that it is deleting, and CRI-O does not handle this for runtimes with `runtime_type = "vm"`, as runv8's handlers are. By their source, CRI-O 1.36.8 to 1.36.10 and 1.37.3 to 1.37.5 all have this defect. Until CRI-O runs again, the node cannot start or delete Pods. Look for `Restart=` in `systemctl cat crio`: with `Restart=on-failure`, systemd tries to start CRI-O again by itself. Once it runs again, CRI-O can remove the directories of containers without asking runv8 to delete them. About every 10 seconds, runv8 looks at the containers and Pod sandboxes that have ended or were never started, and deletes one by itself when its directory is missing in two checks in a row. It deletes one that was never started only when the runtime has no request open for that Pod. The check skips a container that runs. What the check does not delete can keep a socket directory under `task-services` until the Manager or Gateway that serves the Pod ends. Files under `crio-exits` can stay longer.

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

When it happens, kubelet logs `cannot find filesystem info for device`, and this command fails with the same words (`NODE` is the node's name). It can come and go as Pods are replaced, so one good answer does not rule it out. The command needs the right to `get` `nodes/proxy`; without it the answer is `Forbidden`, which says nothing of this:

```sh
kubectl get --raw "/api/v1/nodes/NODE/proxy/stats/summary" >/dev/null
```

**What has been checked.** Single nodes with CRI-O 1.36.8 and no SELinux labels on containers (`selinux = false`): k3s 1.36.5, with `runc` as CRI-O's runtime for other containers, and a kubeadm cluster of Kubernetes 1.36.5 on Debian 13, with `crun` and with Cilium 1.20.3 in place of kube-proxy. The usage figures of runv8 Pods, with the gate, were checked in `/stats/summary` on k3s and, on the kubeadm node, in `/metrics/resource` and with Metrics Server 0.9.2: `kubectl top pod` listed shared and dedicated Pods, and a HorizontalPodAutoscaler on CPU took a Deployment of each from 1 Pod to 4 under load and back to 1 after it.

## A Host of the Pod's own (RuntimeClass `runv8-dedicated`)

A Pod with `runtimeClassName: runv8-dedicated` is not put on a shared Host. It gets a dedicated Host that runs in the Pod's own cgroup (a transient systemd unit). The Host's CPU and memory limits are the Pod's `resources.limits`, and it cannot use swap. After LimitRange defaults are applied, a Pod whose `limits` lack CPU or memory, or whose memory limit is below `host.overhead` plus `container.heap` (192 MiB with the default [settings](#settings-etcrunv8configjson): the Host's own 128 MiB plus the 64 MiB heap of one task), is refused when its sandbox starts, with the reason `pod_limits_required` (shown by `kubectl describe pod`). A dedicated Host runs as the non-root user given by `--dedicated-host-user` (UID:GID). Both layouts `install.sh` installs pass UID/GID 61001.

A `runv8-shared` Pod is the opposite. With a CPU limit, a memory limit or both, it is refused when its sandbox starts, with the reason `pod_limits_declared` (in the `FailedCreatePodSandBox` event of `kubectl describe pod`), because a shared Host runs outside the Pod's cgroup and cannot enforce the Pod's limits. For both RuntimeClasses, runv8 checks the limits that the Pod has after LimitRange defaults are applied. So where a LimitRange supplies a CPU or memory limit, a `runv8-shared` Pod does not run, though kubelet keeps trying. In such a namespace use `runv8-dedicated`, with a CPU limit and a memory limit of at least that amount.

In the default (Gateway) layout, a dedicated Pod is not placed on a Gateway. It is handed directly to a Manager that serves only dedicated Pods (`runv8-dedicated.service`, `runv8-manager --dedicated`, `/run/runv8-ded`). The launcher learns the handler from the executable name (`containerd-shim-runv8-dedicated-v2`) and goes to this Manager's socket only when the runtime's service (k3s; with `--cri-o`, `crio`) has the runv8 drop-in (`RUNV8_PLACEMENT=1`). In the `--single-manager` layout, that one Manager also serves dedicated Pods. The record of dedicated Hosts (the journal) stays in the Manager's runtime directory (`/run/runv8-ded/dedicated`; with `--single-manager`, `/run/runv8/dedicated`), and a Manager that has started tries to end the dedicated Hosts of the previous start. It keeps the record of one that it cannot confirm has ended, and tries again. `install.sh` stops them all before it replaces the executables, also when you switch layouts. If the single Manager cannot open its journal, it says so in its log, serves shared Pods only and tries again about every 30 seconds. Until the journal opens, it refuses dedicated Pods with `handler_not_served` and does not end those Hosts; once it has opened, the Manager serves them and tries to end those Hosts, without a restart.

A switch of layouts leaves the records of dedicated Hosts in the directory of the layout you left. The Manager of the new layout cleans them up too: it tries to end any of those Hosts that still runs, removes the records of those it confirms have ended, and tries again about every 30 seconds. The placement Manager does so for `/run/runv8/dedicated`. The single Manager does so for `/run/runv8-ded/dedicated`, and only once no Manager holds the writer lock of `/run/runv8-ded`; until then it says so in its log and leaves those Hosts and records alone. This cleanup is also skipped, with a line in the log, if `/run/runv8/dedicated` and `/run/runv8-ded/dedicated` are the same directory, or if one of the two cannot be checked (when something is mounted on it, for example). The single Manager still tries to end the Hosts recorded in its own `/run/runv8/dedicated`, as described above, so do not make the two the same directory.

## The promise of a shared Host (RuntimeClass `runv8-shared`)

Sharing is for code that can trust the other code it shares a Host with. When one Pod uses up the Host's memory, the whole Host goes down and all app containers that run on it end together. With the default restart policy, kubelet restarts all of them. If an app container exhausts the Host's memory while loading its module, each restart of that container can bring down the Host again. Other app containers sharing that Host may then stop repeatedly. Recovery time is not guaranteed. To limit the memory of each Pod, use a dedicated Pod (`runv8-dedicated`). The Manager counts `container.heap` (64 MiB by default) towards the Host's memory limit for the heap of each app container, but a container can use more than that. The Host may raise the heap limit by up to 16 MiB to report an error, and part of the increase can stay in use by later calls. Making one large string can take much more for a while.

## How Hosts are divided (`/etc/runv8/policy.json`)

```json
{"version":1,"group_by":"node"}
```

- `version`: 1 (required)
- `group_by`: the widest range of Pods that may share a Host (the administrator decides). `pod` (the default when `group_by` is left out: one Host per Pod; `runv8-shared` Pods do not share either), `namespace` (up to the Pods of one namespace), `node` (up to every Pod of the node), `image` (see the note below). On a first install, if no policy exists, `install.sh` installs `deploy/policy.json` (`node`). If the policy file is removed after installing, the Manager does not start.
- `group_by: pod` only gives each Pod a separate Host process; it does not take memory limits. A `runv8-shared` Pod that writes `resources.limits` is refused with `pod_limits_declared` even under `pod`. A Pod that needs a memory limit uses `runv8-dedicated`.
- A Pod can only narrow the range. `runtimeClassName: runv8-dedicated` is a Host of that Pod alone. The Pod annotation `runv8.dev/host-group` divides the inside of the range further, by Pods with the same value (a Pod never joins Pods with the same value across the range; under `pod` it changes nothing; the empty string `""` is "not specified", the same as no annotation). Under the `namespace` range, a Pod whose namespace is not known gets a Host of its own.
- Use `image` only where the users of the same cluster trust one another. It groups the apps inside a Pod by the SHA-256 of their module and puts them on the same Host across Pods (it does not divide by namespace; the range is the same as `node`, and apps are grouped among Pods with the same annotation). Do not use it in a cluster that runs other people's code.
- runv8 provides two RuntimeClasses, `runv8-shared` and `runv8-dedicated`. After successfully enabling and starting every Manager in the selected layout and applying both RuntimeClasses, `install.sh` tries to remove the obsolete RuntimeClass `runv8` if its handler is also `runv8`. It leaves `runv8` in place if it has a different handler. If someone replaces the RuntimeClass between the installer's lookup and deletion request, the installer leaves the replacement in place. Once the obsolete RuntimeClass has been removed, admission rejects new Pods that specify `runtimeClassName: runv8`. Existing Pods can continue running, but kubelet cannot recreate their sandboxes without that RuntimeClass. Change the `runtimeClassName` in the template of the Deployment or other object that creates the Pods to `runv8-shared`, and recreate the Pods. Installing over an existing install stops the Manager and the Gateways, so move the Pods of the old `runv8` to `runv8-shared` with this change before you reinstall.
- Before it stops a service or replaces a file, `install.sh` checks `/etc/runv8/policy.json` (where there is none, the default it is about to install) with the new `runv8-manager --check-policy=<file>`. If the new Manager does not accept the policy (a value of an earlier version, a mistake in the syntax, an unreadable file and so on), it installs nothing, stops, and prints the reason in the Manager's words. It does not rewrite the file by itself, so that the range does not widen. Fix it and run `install.sh` again.
- With a mistake in the file or its contents, the Manager does not start (in the start-failure log `manager.start`, `reason` is `policy_file` and `class` is `invalid_config`). A mistake in the file is one of two things: the copy in the Manager's runtime directory (`/run/runv8`; the dedicated Manager uses `/run/runv8-ded`), which the prestart makes from the one in `/etc/runv8`, is not a regular file owned by the Manager's user with mode 0600, or the file is larger than 64 KiB. `--check-policy` does not judge the owner and mode of the file you give it. For a mistake about a key (an unknown key, the same key twice, a missing `version` or one that is not 1, an invalid `group_by` value), `option` shows the key name. But if the key name is not one lowercase letter followed by up to 63 lowercase letters, digits or `_` (an empty key, `GroupBy`, `group-by`, `--debug` and so on), `option` is `invalid`.

Applying a change (after you fix `/etc/runv8/policy.json`, have the Manager itself check it before the restart. If you restart with a policy that the Manager does not accept, the service you stopped does not come back. `--check-policy` starts nothing and does not touch the lock or the contents of `/run`; if it accepts the policy it prints nothing and ends, and if not, it prints the reason and ends with 1. It is the same check `install.sh` makes):

```sh
sudo /usr/local/bin/runv8-manager --check-policy=/etc/runv8/policy.json && sudo systemctl restart runv8-manager
```

- Default (Gateway) layout: `sudo systemctl restart runv8-manager`. The placement Manager reads the policy when it starts, and only this Manager chooses the Gateway and the grouping, for each new assignment of a `runv8-shared` Pod sandbox. A Gateway only uses the result it is given and does not read the policy; with `group_by: image`, it combines the sandbox's group with the digest of the app container's module when the container is created. There is one Gateway for each range (the node, a namespace or a Pod sandbox), and its name is decided by the range alone (it does not grow with Pod annotations; an annotation only divides Hosts inside a Gateway). An existing sandbox stays where it was placed (when kubelet creates the Pod's sandbox again, the new policy decides), and if the new policy changes the range, newly placed sandboxes go to the Gateways of the new ranges. A Gateway that is no longer used stays running after the Pods in it end. To move every `runv8-shared` Pod of the node to the new policy and clear away the old Gateways, run `sudo systemctl stop runv8-manager`, then `sudo systemctl stop 'runv8-gw@*.service'`, and last `sudo systemctl start runv8-manager`.
- `--single-manager` layout: `sudo systemctl restart runv8-manager`. This stops every runv8 container of the node, and the new policy applies when kubelet creates their sandboxes again.

In both, with the default restart policy, kubelet recreates the containers of the Pods that were on the Manager or Gateway that was stopped.

## Settings (`/etc/runv8/config.json`)

The memory of Hosts and containers, and two limits of `fetch()`, can be set in `/etc/runv8/config.json`. `install.sh` neither creates nor changes this file. Without it every value is the default, and only what it writes changes:

```json
{"version":1,"host":{"memory":"8Gi"},"container":{"heap":"128Mi"}}
```

The Managers that the units start read it when they start (`--config-file`). A Gateway reads no file of its own: when it starts, it reads the copy that the placement Manager, once it has checked the file, puts in `/run/runv8`.

If a drop-in of your own replaces the `ExecStart=` of `runv8-manager.service` or `runv8-dedicated.service`, add `--config-file=/etc/runv8/config.json` to it, and run `sudo systemctl daemon-reload` before the restart. Without that argument the Manager does not read the file and does not say so: it runs with the defaults, and so do the Gateways of that placement Manager, even if `--check-config` accepts the file. Do not add it to `runv8-gw@.service`: a Gateway refuses it.

- It is a regular file owned by root that neither its group nor others can write (a symbolic link may lead to it), at most 64 KiB, outside runv8's runtime directories (`/run/runv8*`).
- `version` is required and is 1. A size is a whole number of bytes, or a string of a whole number with `Ki`, `Mi` or `Gi`.
- An unknown key, a key written twice, `null`, an empty file and anything after the JSON value are refused, and so is a size of 0.

| Key | Default | What it sets |
|---|---|---|
| `host.memory` | `16Gi` | The memory limit (`memory.max`) of each shared Host. A dedicated Host has the memory limit of its Pod instead |
| `host.overhead` | `128Mi` | The memory counted for a Host itself, besides the heaps of its app containers |
| `container.heap` | `64Mi` | The V8 heap limit of each app container, and the memory counted for it |
| `host.rss_admission_limit` | `5Gi` | A Host takes no further app container while its resident memory is at or above this, or at or above `host.memory` less `container.heap` if that is lower (for a dedicated Host, the Pod's memory limit less `container.heap`). It may be larger than `host.memory` |
| `fetch.response_body` | `8Mi` | The most the body of one response of `fetch()` may have |
| `fetch.requests_per_call` | `50` | The most times one call of a module may call `fetch()`. A whole number, not a string |

Limits of the values:

- `container.heap` is at least 2883584 bytes, because V8 cannot hold a heap to less. V8 is given it cut down to whole pages of 256 KiB.
- `host.memory` is cut down to whole memory pages, as the kernel does, and must then hold `host.overhead` plus one `container.heap`. A shared Host takes at most as many app containers as fit this way, and never more than 512.
- A dedicated Pod needs a memory limit of at least `host.overhead` plus `container.heap`, rounded up to whole pages: 192 MiB with the defaults. The requests, answers and connections of the Pod are held in this memory too, so give a Pod that takes many large ones at a time more than the least. The connections on which no request is with the module may take a third of what the limit leaves beside these two values, but at least about 35 MiB (which is what a limit below about 298 MiB gives with the defaults) and at most 224 MiB. 35 MiB is room for 65 bodies of 512 KiB that are being received, when their headers are small and nothing else is waiting; beyond it the Host closes connections.
- `fetch.response_body` is at most `108Mi`. The `fetch()` requests of a Host share one room of memory, 224 MiB on a shared Host, and a container takes more of it only while what it then holds is no more than what is free, so allow twice `fetch.response_body` for a body that comes without a length: its buffer grows by doubling. A dedicated Host's room is a third of what the Pod's limit leaves beside `host.overhead` and `container.heap`, at most 224 MiB, and at least twice `fetch.response_body` plus 8 MiB: 24 MiB with the default. A larger `response_body` raises that least, also for a Pod whose limit is too small to hold it.
- `fetch.requests_per_call` is from 1 to 4294967295. Requests beyond the six that may be without a response wait to be sent. A body given as bytes is copied when `fetch()` is called, and the copies (at most 512 KiB each) are outside the V8 heap limit, so a larger number lets waiting requests take more memory.

**Take care when you make `host.memory` or `host.overhead` smaller.** Only the heaps reserved for the containers and `host.overhead` are counted against a Host's memory. Modules, connections, the inputs of requests, answers that are not sent yet and queued log records are not counted, and `host.overhead` is an estimate that nothing enforces. When a Host runs out of memory, all app containers on it end together.

After you change the file, have the Manager check it before the restart:

```sh
sudo /usr/local/bin/runv8-manager --check-config=/etc/runv8/config.json && sudo systemctl restart runv8-manager
```

`--check-config` starts nothing. If the file passes, it lists the values then in force and where each is from; if not, it prints the reason and ends with 1. The file must be there: after you remove it to go back to the defaults, restart without the check. `install.sh` makes the same check of an existing file before it stops a service or replaces a file, and installs nothing if it does not pass.

- Default (Gateway) layout: restarting `runv8-manager` publishes the new copy. A Gateway that is running keeps the values it started with until it ends, also for Pods placed on it later, and `runv8-dedicated` keeps its own until it is restarted. To apply the file to every Pod of the node (this stops their containers; with the default restart policy, kubelet recreates them):

  ```sh
  sudo systemctl stop runv8-manager
  sudo systemctl stop 'runv8-gw@*.service'
  sudo systemctl start runv8-manager
  sudo systemctl restart runv8-dedicated
  ```

- `--single-manager` layout: the restart of `runv8-manager` above applies it, and stops every runv8 container of the node.

A Manager whose file does not pass does not start (`manager.start` with `reason` `config_file`, and the reason in words in its journal). The copy in `/run/runv8` then stays as it was, and a Gateway that is running is not affected.

To see which values a Manager or Gateway runs with, look at its `manager.ready` record: `config_sha256` is the SHA-256 of the file it judged (of `{"version":1}` where there is none), `config_changed` names the keys whose values are not the defaults (it is left out when all are), and `host_memory`, of a single Manager and of a Gateway, is the memory of each shared Host in bytes.

`--host-memory-max-bytes=<bytes>` sets for the one Manager or Gateway that has it what `host.memory` sets. Write one of the two, or the same value in both: different values are refused. A file that passes only together with the argument is refused too, because others read it without the argument, so write the value in the file. A placement Manager takes no value but the default, 17179869184. `install.sh` checks the file without your arguments, so if you added this one to a unit, give it to `--check-config` as well (with `--placement` for the placement Manager).

## What usage looks like (`kubectl top`)
The CPU and memory of the app container are the values of that Pod's isolate, and they come through containerd and kubelet (`crictl stats`, kubelet's `/stats/summary` and `/metrics/resource`). On a cluster with metrics-server installed, `kubectl top pod` (also with `--containers`) shows them. With CRI-O at its default socket, kubelet needs the feature gate described in [With CRI-O](#with-cri-o).
- CPU: the total CPU time the Host's worker threads used while running that Pod's code (not elapsed time; time spent waiting while competing with other Pods for CPU is not counted)
- Memory: the total of the V8 heap in use and external memory. When the heap limit is exceeded (external memory has no limit), it is reported as no limit, and the free amount is 0. The share of the Host process itself (shared by the Pods of the same Host) is not included
- The values are those at the time the Pod's code last finished a turn, the callback of a timer included. Code that is running is reflected after it finishes
- When no value can be taken (the Host does not answer, for example), kubelet's `/stats/summary` and `/metrics/resource` report that container as 0 and `crictl stats` leaves the field empty. With CRI-O at its default socket and `PodAndContainerStatsFromCRI` disabled, the entire runv8 Pod can be missing from kubelet's statistics.
- The field of the infrastructure container (pause) is not shown yet
- **Which numbers appear depends on the RuntimeClass** (kubelet's `/stats/summary`).
  - The app container's field is the value of that Pod's isolate (as above) in both RuntimeClasses.
  - `runv8-dedicated`: the Pod-wide CPU and memory are the values of the Pod's cgroup (the Host runs inside it, so the Host's own share is included).
  - `runv8-shared`: the Pod-wide fields stay 0 (a shared Host runs outside the Pod's cgroup).

## Placing more than 110 Pods on one node

kubelet's default limit is 110 Pods. To place more than 110 in node mode (one node sharing Hosts), raise it in the k3s configuration, which k3s reads when it starts. Do not rewrite an existing `/etc/rancher/k3s/config.yaml`; add one file to `config.yaml.d` (`kubelet-arg+` is the form that appends to an existing `kubelet-arg`). If you have set the feature gate `PodAndContainerStatsFromCRI` for CRI-O, reboot the node instead of the last command below, for the reason given in [With CRI-O](#with-cri-o).

```sh
sudo mkdir -p /etc/rancher/k3s/config.yaml.d
printf 'kubelet-arg+:\n  - "max-pods=300"\n' | sudo tee /etc/rancher/k3s/config.yaml.d/runv8-max-pods.yaml
# With PodAndContainerStatsFromCRI, reboot the node instead.
sudo systemctl restart k3s
```

The node's Pod CIDR is /24 by default, so Pod IPs run out at about 250. To place more than that, the cluster has to be created again. A shared Host has a limit of 512 tasks and, with the default [settings](#settings-etcrunv8configjson), a memory budget of 16 GiB. The Manager then counts 128 MiB for the Host itself and 64 MiB for each app container's heap. This allows at most 254 app containers per Host, subject to the other admission checks.

Leave room for replacing Pods. During a rolling update, a Deployment can have up to `maxSurge` Pods above its replica count (25% by default, rounded up), and Pods that are terminating can still hold resources, so the node can need room for more than `replicas + maxSurge`: under `max-pods`, among the Pod IPs and, with `group_by: node`, among the tasks of the shared Host. A lower `maxSurge` needs less extra room, but even `maxSurge: 0` (with `maxUnavailable: 1`) can overlap with Pods that are terminating.

## Stopping and restarting the Manager (the `--single-manager` layout)

In the default (Gateway) layout, stop them with `systemctl stop runv8-manager`, `systemctl stop runv8-dedicated` and `systemctl stop 'runv8-gw@*.service'` (the Gateways). On a reinstall, `install.sh` stops all of them before it replaces them. While a runv8 service runs, do not replace `/run/runv8` with another directory: a lock on it keeps a single Manager and Gateways apart.

systemd starts `runv8-manager` and `runv8-dedicated` again when they fail, but with its default limits it gives up after five starts within 10 seconds. The service then stays `failed`, even after the cause is gone. For example, a single Manager does not start while a Gateway still runs, and its log says that `/run/runv8` is in use. Find the cause with `journalctl -u runv8-manager` and remove it. Then start the service again (for the Manager of dedicated Pods, use `runv8-dedicated` in these commands):

```sh
sudo systemctl reset-failed runv8-manager
sudo systemctl start runv8-manager
```

The rest of this section describes the `--single-manager` layout.

- `systemctl stop runv8-manager`: the stop signal reaches only the Manager (the unit's `KillMode=mixed`). The Manager and the TaskService and Front that run in it stop. systemd then ends the Hosts that are still in the unit.
- `systemctl start runv8-manager` (or `restart`): the Manager does not take over the previous state and starts empty. With the default restart policy, kubelet recreates the containers of the runv8 Pods.
- When the Manager stops, containerd asks once for each runv8 Pod to be cleaned up, and gives up after a few seconds. If the Manager is not back by then, containerd can leave a small directory (about 30 KB) for that Pod under `/run/k3s/containerd`, even after the Pod is deleted. Restarting k3s removes these directories.
- To stop everything: first remove the runv8 Pods (scale the Deployment to 0, or drain the node), then `systemctl stop runv8-manager`.

## Cleaning up abandoned sandboxes

containerd or CRI-O can start the task service for a Pod's sandbox and then never ask it to create the sandbox's first task (its infrastructure container). For example, the container runtime may stop before it sends the first Create request. What runv8 has made for that sandbox (its task service and its directory) can be cleaned up after a timeout, `--abandoned-sandbox-after` of `runv8-manager`: 1 hour by default, and the units runv8 installs do not set it. The timeout starts when the Manager has started the task service. Until the Manager accepts the first Create request, each successful request from the launcher for the same task service resets the timeout. The Manager refuses a first Create request that it receives after the timeout has expired. The cleanup can begin sooner when that start failed, or the task service has ended or lost its connection to the Manager. This is when it can begin, not when it has ended: the Manager looks for such sandboxes about every 10 seconds, and the cleanup can take more time to finish.

For an abandoned sandbox that has run containers, the timeout starts when the Manager records the loss of the task service. A deletion request from the runtime's launcher can trigger that record. While the Manager is waiting, each subsequent deletion request it accepts from the launcher resets the timeout. The cleanup also needs every container in the sandbox to be known to have ended, and no request about it to be in progress. The usual removal of a Pod does not wait for this.

The same timeout applies to both cases. If you shorten it, the Manager refuses the first Create request of a container runtime that takes longer than that to send it. After the cleanup of a sandbox that has run containers, runv8 can no longer tell containerd's delete launcher how they ended. The reports to CRI-O through its exits directory do not depend on this cleanup.

## When a Manager stops taking Pods

A Manager that finds a contradiction in its own records, or cannot tell whether it safely finished removing the last record of a Pod, for example, takes no more work until it is restarted. It does not exit, so its service stays `active`. (Other cleanups that fail are tried again.) This can happen to the single Manager, to a Gateway and to the Manager of dedicated Pods, but not to the placement Manager of the default layout. What you see:

- new Pods that go to it stay in `ContainerCreating`, and `kubectl describe pod` repeats `FailedCreatePodSandBox` events. The record in their message may say `bootstrap_refused`, sometimes with the code `UNAVAILABLE`;
- requests to the Pods it already serves get a 503;
- its journal has one `manager.admission_closed` record, whose `reason` says what was wrong. The log's limits can drop it when much is logged at once; the journal may then show only later `admission.refused` records with `"reason":"manager_not_ready"`.

The events alone do not identify a stuck Manager: a service that is starting or stopping refuses Pods too, and so does the placement Manager of the default layout when it cannot start or reach a Gateway (see the Gateways' `systemctl status` and journal). Behind a stuck Manager, the Pods it already serves answer 503 as well, and go on doing so. To find the service of such a Pod, take `info.pid` from `sudo /usr/local/bin/k3s crictl inspect <container id>` and run `systemctl status <PID>`.

Before you stop or restart anything, have the Manager check the policy and, if there is one, the config file, and fix what it reports: with a file that the Manager does not accept, a stopped service may not come back (see "Applying a change" under [How Hosts are divided](#how-hosts-are-divided-etcrunv8policyjson), and [Settings](#settings-etcrunv8configjson)).

```sh
sudo /usr/local/bin/runv8-manager --check-policy=/etc/runv8/policy.json
sudo /usr/local/bin/runv8-manager --check-config=/etc/runv8/config.json   # if the file is there
```

Then clear the service that is stuck. With the default restart policy, kubelet recreates the containers of the Pods it served:

| Stuck service | What to run | Pods whose containers are recreated |
|---|---|---|
| `runv8-manager` (`--single-manager`) | `sudo systemctl restart runv8-manager` | every runv8 Pod on the node |
| `runv8-dedicated` (default layout) | `sudo systemctl restart runv8-dedicated` | every `runv8-dedicated` Pod |
| a Gateway (default layout) | `sudo systemctl stop runv8-gw@<range>.service` | the `runv8-shared` Pods of that range |

For a Gateway, use `systemctl stop`: the placement Manager starts it again when it next places a Pod there. After a `systemctl restart`, the placement Manager may stop the restarted Gateway once more, either to clean up what Pods of the earlier run left behind, which it tries when it starts and then about 30 seconds after each try, or when it next places a Pod there. It starts the Gateway again only to place a Pod there. In this layout, restarting `runv8-manager` does not clear a stuck Gateway or `runv8-dedicated`.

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
5. Remove the files `install.sh` installed (the tables above; keep a copy of `/etc/runv8/policy.json` if it is your own) and `/etc/runv8/config.json` if you wrote one, then run `sudo systemctl daemon-reload` and `sudo systemctl restart k3s` (to remove the drop-ins from the running k3s).

With CRI-O, do the same. In step 5 remove the files of [With CRI-O](#with-cri-o) too, and restart CRI-O (`sudo systemctl restart crio`) instead of k3s.

## Known pitfalls

- The Manager's diagnostics are in `journalctl -u runv8-manager`; in the default layout, those of the Manager of dedicated Pods are in `journalctl -u runv8-dedicated` and those of a Gateway in `journalctl -u 'runv8-gw@*'`.
- The launcher itself refuses a `runv8-dedicated` Pod that lacks a CPU or a memory limit, but only the Manager judges whether the memory limit is large enough. So while the launcher cannot reach that Manager, a Pod whose memory limit is too small fails with `manager_unreachable`, not `pod_limits_required`.
- Exit code 137 of an app container does not by itself mean that memory ran out: runv8 also ends a Pod's tasks with 137 when the Pod's HTTP entrance is lost. For that, look in the journal for this pair for the Pod's sandbox: `role.ended` (`role` `front`, `reason` `serve_failed`) and `task.end` (`reason` `front_lost`). A container whose end was already settled keeps its exit code. For one that was still being ended for another reason, by the TERM of a normal stop for example, the Manager may then raise that to a kill, which can come too late to matter: it can end with 137 or with the code of that reason (143, for example), and can have such a `task.end` in both cases. Records can be dropped under load (a `diag.dropped` record, or a `dropped` field in the next record, reports it), so not finding them does not rule it out.
- For a running runv8 sandbox or container, the task PID that containerd reports (`info.pid` in the output of `crictl inspectp` for a sandbox and of `crictl inspect` for a container) is that of the Manager that serves the Pod (`runv8-manager`, a Gateway or `runv8-dedicated`), not of a process of the Pod. A signal sent to it goes to that Manager, so killing it ends every Pod it serves, and its namespaces are the node's, not the Pod's. Stop Pods through Kubernetes, and keep tools that signal or enter container PIDs away from runv8 Pods.
- If a request to stop a sandbox runs out of time before the Pod's address has begun to close, the sandbox can still be shown as running, and removing it can fail until its end is confirmed. Stop it again through the container runtime before you remove it.
- When the process that accepts a Pod's HTTP connections (a Host, the Manager or a Gateway) is out of file descriptors, the Pod's HTTP entrance stays up but cannot accept connections until some are free. Look for `front.accept_failed` for the Pod's sandbox; for this shortage each running entrance writes it at most once a minute. (A Host also writes it, with `reason` `serve_failed` and at once, when accepting fails in a way that ends the entrance.) It can be dropped too, so its absence does not rule this out. A dedicated Host writes its records to the journal of its own unit (`journalctl -u 'runv8-app-*'`).
