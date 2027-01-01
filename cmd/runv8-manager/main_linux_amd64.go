//go:build linux && amd64

// A CPU quota on the Manager's cgroup does not change how many worker threads
// its shared Hosts get (defaultWorkerCount), as before Go took GOMAXPROCS from it.
//go:debug containermaxprocs=0
//go:debug updatemaxprocs=0

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/coreos/go-systemd/v22/daemon"
	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/bundle"
	"github.com/runv8/runv8/internal/dedicatedjournal"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/egress"
	"github.com/runv8/runv8/internal/hostpool"
	"github.com/runv8/runv8/internal/hostproto"
	"github.com/runv8/runv8/internal/launchsvc"
	"github.com/runv8/runv8/internal/manager"
	"github.com/runv8/runv8/internal/placement"
	"github.com/runv8/runv8/internal/podcgroup"
	"github.com/runv8/runv8/internal/podfront"
	"github.com/runv8/runv8/internal/privatedir"
	"github.com/runv8/runv8/internal/rolerun"
	"github.com/runv8/runv8/internal/supervisor"
	"github.com/runv8/runv8/internal/taskservice"
	"golang.org/x/sys/unix"
)

func main() {
	if len(os.Args) > 1 && strings.HasPrefix(os.Args[1], "--install-stop=") {
		if os.Args[1] == "--install-stop=stop" {
			// Preserve the installer's shutdown signal policy across exec,
			// including for the systemctl job started by the helper.
			signal.Ignore(syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGPIPE)
		}
		if err := installStop(os.Args[1:]); err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: install stop: %v\n", err)
			os.Exit(1)
		}
		return
	}
	// --check-policy=FILE only says whether the policy file would be accepted (install.sh asks it
	// before it stops or replaces anything). It comes before every step of a start (arguments, log, writer
	// lock, runtime directory) and takes no other argument.
	if path, requested, err := checkPolicyArgument(os.Args[1:]); requested {
		if err == nil {
			err = checkPolicyFile(path)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: --check-policy: %v\n", err)
			os.Exit(1)
		}
		return
	}
	// --check-config=FILE says whether a start would accept the config file, alone and with the
	// arguments given beside it, and lists the values then in force. It too comes before every step
	// of a start.
	if options, requested, err := checkConfigArguments(os.Args[1:]); requested {
		if err == nil {
			err = checkConfig(options, os.Stdout)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: --check-config: %v\n", err)
			os.Exit(1)
		}
		return
	}
	// --leave-crio-exits RUNTIME_DIR EXITS_DIR starts no Manager either: on CRI-O, systemd runs it
	// after a runv8 service ended, however it ended (ExecStopPost= in deploy/runv8-cri-o.conf).
	if len(os.Args) == 4 && os.Args[1] == "--leave-crio-exits" {
		if err := leaveCrioExits(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: --leave-crio-exits: %v\n", err)
			os.Exit(1)
		}
		return
	}
	diaglog.CatchSIGPIPE()
	logs := &managerLog{stage: "args"}
	err := runManager(os.Args[1:], logs)
	logs.exit(err)
	if err != nil {
		os.Exit(1)
	}
}

// fileHold is the hold of a publication lock, a descriptor that Release closes.
type fileHold struct{ file *os.File }

func (h fileHold) Release() { _ = h.file.Close() }

// runManager runs the Manager and then its end-of-process cleanup. The cleanup
// stops the server and the Manager, which take their locks; it runs only after
// runManagerSteps returns, so a panic in a step, which may hold one of them,
// ends the process with its own stack instead of waiting on the lock.
func runManager(args []string, logs *managerLog) error {
	delegatedUnit, delegate := os.LookupEnv(delegateMemoryEnv)
	_ = os.Unsetenv(delegateMemoryEnv)
	lifetimeCtx, cancelLifetime := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancelLifetime()
	startupCtx, cancelStartup := context.WithTimeout(lifetimeCtx, supervisor.MaxStartupTimeout)
	defer cancelStartup()
	cleanup := managerRunCleanup{}
	cleanup.stopService = cancelLifetime
	options, argErr := parseArgs(args)
	var inheritedCgroup *os.File
	if argErr == nil && delegate && (delegatedUnit == "" || options.placement || options.supervisorCgroupFD != 0) {
		argErr = &managerOptionError{"--supervisor-cgroup-subtree", fmt.Errorf("%s requires a unit cgroup path and cannot be used with --placement or --supervisor-cgroup-fd", delegateMemoryEnv)}
		fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", argErr)
	}
	if argErr == nil {
		var err error
		inheritedCgroup, err = claimSupervisorCgroupFD(options)
		if err != nil {
			argErr = &managerOptionError{"--supervisor-cgroup-fd", fmt.Errorf("--supervisor-cgroup-fd: %w", err)}
			fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", argErr)
		}
		if inheritedCgroup != nil {
			defer closeStartupFile(&inheritedCgroup)
		}
	}
	if errors.Is(argErr, errDynamicHostUser) {
		// The record of a start failure carries no error text.
		fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", argErr)
	}
	// A Gateway settles its values later, from the copy of its placement Manager.
	if argErr == nil && !options.gateway {
		settled, _, err := applySettings(options, false)
		switch {
		case err == nil:
			options = settled
		case options.configFile == "":
			argErr = err
		default:
			argErr = err
			// The record of a start failure carries no error text.
			logs.stage = "config_file"
			fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", err)
		}
	}
	runErr := runManagerSteps(args, logs, options, argErr, lifetimeCtx, startupCtx, cancelStartup, &cleanup, delegatedUnit, &inheritedCgroup)
	startupErr := runErr
	if argErr != nil {
		// Readiness descriptor cleanup can add its own failure to runErr.
		startupErr = argErr
	}
	logs.startupFailed(startupErr)
	return cleanup.finish(runErr)
}

func runManagerSteps(args []string, logs *managerLog, options managerOptions, argErr error, lifetimeCtx, startupCtx context.Context, cancelStartup context.CancelFunc, cleanup *managerRunCleanup, delegatedUnit string, inheritedCgroup **os.File) error {
	var readiness *managerReadinessFD
	if argErr != nil {
		if managerReadinessRequested(args) {
			readiness, claimErr := claimManagerReadinessFD(3)
			if readiness != nil {
				claimErr = errors.Join(claimErr, readiness.Close())
			}
			return errors.Join(argErr, claimErr)
		}
		return argErr
	}
	if err := logs.open(startupCtx, options); err != nil {
		return err
	}
	if options.dedicatedHostIDs {
		logs.dedicatedIDsUnused()
	}
	if options.managerReady {
		var err error
		readiness, err = claimManagerReadinessFD(3)
		if err != nil {
			logs.stage = "not_ready"
			return err
		}
		cleanup.readiness = readiness
	}
	logs.stage = "writer_lock"
	writerLock, err := acquireManagerRuntimeWriterLock(startupCtx, options.runtimeDir, -1)
	if err != nil {
		return fmt.Errorf("acquire manager runtime writer lock: %w", err)
	}
	cleanup.closeWriterLock = writerLock.Close
	// A Gateway reads no policy: the placement Manager decides and hands it the result.
	var policy managerPolicy
	if !options.gateway {
		logs.stage = "policy_file"
		if policy, err = readPolicyFile(options.runtimeDir, options.policyFile); err != nil {
			return err
		}
	}
	// recovery is the periodic pass over the dedicated journal (the first one
	// runs at start); it stays nil (and start is then a no-op) in every mode
	// that does not open a journal.
	var recovery *dedicatedjournal.Sweeper
	// otherLayout is a single Manager's pass over what the Gateway layout recorded
	// (the placement Manager has its own, in runPlacement).
	var otherLayout *dedicatedjournal.Sweeper
	// publishConfig puts the copy of the config file in the runtime directory,
	// under the writer lock and before this Manager takes a request. A Gateway
	// publishes none.
	publishConfig := func() error {
		logs.stage = "config_file"
		if err := publishConfigCopy(writerLock.runtimeDirFD, options.configContent); err != nil {
			// The record of a start failure carries no error text.
			err = fmt.Errorf("publish the copy of the config file in %s: %w", options.runtimeDir, err)
			fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", err)
			return err
		}
		logs.settings(options)
		return nil
	}
	ready := func() error {
		if err := startupBudgetError(startupCtx, time.Now); err != nil {
			return fmt.Errorf("manager exceeded its startup budget before serving: %w", err)
		}
		if err := lifetimeCtx.Err(); err != nil {
			return err
		}
		if options.managerReady && readiness == nil {
			return errors.New("manager readiness descriptor ownership was lost")
		}
		// Every unit of runv8 is Type=notify; without NOTIFY_SOCKET this does
		// nothing. systemd is told first: a reader of the readiness descriptor
		// is told nothing when that fails. --manager-ready-fd is for one who runs
		// the Manager by hand; where it is given, a failure to write it fails the
		// start as well, though systemd was already told. A READY sent while a
		// stop arrives needs no guard: systemd ignores it, or cannot tell it from
		// one sent just before the service ended.
		if _, err := daemon.SdNotify(false, daemon.SdNotifyReady); err != nil {
			return fmt.Errorf("notify readiness: %w", err)
		}
		if options.managerReady {
			if err := readiness.WriteAndClose(); err != nil {
				return err
			}
		}
		cancelStartup()
		logs.ready()
		recovery.Start()
		otherLayout.Start()
		return nil
	}
	if options.placement {
		// Before it can start a Gateway, which reads the copy.
		if err := publishConfig(); err != nil {
			return err
		}
		return runPlacement(lifetimeCtx, startupCtx, options, policy, writerLock, cleanup, logs, ready)
	}
	var leases *placement.GatewayLeases
	var placementRoot, assignmentsDir string
	// bootID names this run of the Manager. A Gateway's is its unit's invocation, which its placement
	// Manager knows it by.
	var bootID string
	// A Gateway only ever runs what the placement Manager handed it: parseArgs
	// refuses one without the directory where that hand-over is recorded.
	if options.gateway {
		placementRoot = options.placementDir
		assignmentsDir = filepath.Join(placementRoot, "assignments")
		// Shared with the other Gateways, taken before the assignments directory is opened, and never
		// closed: it is held until this process ends.
		logs.stage = "runtime_lock"
		common, err := privatedir.Open(placementRoot, placementRoot)
		if err != nil {
			return commonRuntimeDirRefused(fmt.Errorf("open the common runtime directory: %w", err))
		}
		if err := lockCommonRuntimeDir(placementRoot, common, unix.LOCK_SH); err != nil {
			return commonRuntimeDirRefused(err)
		}
		// Read once: what the placement Manager publishes later is for a later start.
		logs.stage = "config_file"
		file, err := readConfigCopy(common, placementRoot)
		if err == nil {
			options, err = settleSettings(options, file, filepath.Join(placementRoot, configCopyName))
		}
		if err != nil {
			// The record of a start failure carries no error text.
			fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", err)
			return err
		}
		logs.settings(options)
		logs.stage = "start_empty"
		fd, err := privatedir.Open(assignmentsDir, placementRoot)
		if err != nil {
			return fmt.Errorf("open gateway assignments directory: %w", err)
		}
		if err := unix.Close(fd); err != nil {
			return fmt.Errorf("close gateway assignments directory: %w", err)
		}
		logs.stage = "boot_id"
		bootID = os.Getenv("INVOCATION_ID")
		if !validManagerBootID(bootID) || bootID == "00000000000000000000000000000000" {
			return errors.New("gateway placement requires a valid systemd INVOCATION_ID")
		}
		leases = placement.NewGatewayLeases(assignmentsDir, placementRoot)
	}
	// A single Manager is about to empty the directory that Gateways run on. It takes the lock on the
	// writer lock's directory descriptor, so it holds it until it is done with that directory, its
	// cleanup included: writerLock.Close gives it up, before the writer lock.
	if !options.gateway && !options.dedicated {
		logs.stage = "runtime_lock"
		if err := lockCommonRuntimeDir(writerLock.runtimePath, writerLock.runtimeDirFD, unix.LOCK_EX); err != nil {
			return commonRuntimeDirRefused(err)
		}
	}
	logs.stage = "start_empty"
	if options.gateway {
		if err := verifyGatewayRuntime(writerLock); err != nil {
			return err
		}
	}
	scope, err := prepareStartupCgroup(startupCtx, options, delegatedUnit, inheritedCgroup)
	if err != nil {
		err = &managerOptionError{"--supervisor-cgroup-subtree", fmt.Errorf("--supervisor-cgroup-subtree %q: %w", options.supervisorCgroup, err)}
		fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", err)
		return err
	}
	defer scope.close()
	// A single Manager publishes only once no Gateway runs on the directory.
	if !options.gateway {
		if err := publishConfig(); err != nil {
			return err
		}
	}
	logs.stage = "start_empty"
	// emptying names the cgroups of an earlier run that are still being emptied.
	var emptying map[string]supervisor.CgroupID
	if !options.gateway {
		emptying, cleanup.emptied, err = startEmpty(lifetimeCtx, startupCtx, options, writerLock, logs.writer, scope)
		if err != nil {
			return err
		}
	}
	if !options.gateway {
		logs.stage = "boot_id"
		if bootID, err = newManagerBootID(); err != nil {
			return fmt.Errorf("create manager boot ID: %w", err)
		}
	}
	// The Manager that runs Hosts itself keeps a dedicated journal: the single
	// Manager and the Manager of --dedicated. The placement Manager runs no
	// Hosts, and a Gateway starts from a fresh runtime directory (it refuses any
	// existing entry), so neither keeps a journal of its own, which would only
	// break that rule. (The placement Manager and the single Manager also recover
	// what the other layout recorded: recoverOtherLayout.) An unavailable journal
	// never stops the single
	// Manager: it is logged, it takes no dedicated Pod until the journal opens
	// (each recovery pass tries again), and the shared path is unaffected. The
	// Manager of --dedicated exists for those Pods alone.
	var journal *dedicatedjournal.Journal
	if !options.gateway {
		logs.stage = "recovery"
		journal = dedicatedJournal(options, writerLock, bootID)
		cleanup.closeDedicatedJournal = journal.Close
		if !journal.Open(os.Stderr) && options.dedicated {
			// With no journal this Manager would take no Pod at all, so it does
			// not start (systemd restarts it).
			return errors.New("the dedicated Manager needs its dedicated journal")
		}
	}
	// dumpManager and dumpSupervisor are set once each exists.
	var dumpManager atomic.Pointer[manager.Manager]
	// directIPC is the IPC server in-process task services register with, bound once it exists.
	var directIPC atomic.Pointer[manager.IPCServer]
	// The supervisor keeps its records itself; the dump shows them once the
	// supervisor exists.
	var dumpSupervisor atomic.Pointer[supervisor.Supervisor]
	// dumpOwner is the control socket's owner, set once it exists.
	var dumpOwner atomic.Pointer[managerControlSocketOwner]
	// One dump is one moment: the Manager's lock, the pool's, its socket pin
	// lock, the Registry's, the control socket owner's and the supervisor's
	// table lock are taken one inside the other and held until all is read.
	dump := func() (map[string][]byte, []string, bool) {
		rest := func(put func(kind, id string, value any)) {
			processes := func() {
				if processes := dumpSupervisor.Load(); processes != nil {
					processes.DumpRecords(put)
				}
			}
			owner := dumpOwner.Load()
			if owner == nil {
				processes()
				return
			}
			if bound, ok := owner.dumpRecord(processes); ok {
				put(managerSocketOwnerRecordKind, managerSocketOwnerRecordID, bound)
			}
		}
		if managed := dumpManager.Load(); managed != nil {
			out, blockers := managed.Dump(rest)
			return out, blockers, true
		}
		out := make(map[string][]byte)
		rest(func(kind, id string, value any) {
			if data, err := json.Marshal(value); err == nil {
				out[kind+"."+id+".json"] = data
			}
		})
		// The Manager may have been published while the rest was taken; then
		// its records belong in this moment too, so take the dump again.
		if managed := dumpManager.Load(); managed != nil {
			out, blockers := managed.Dump(rest)
			return out, blockers, true
		}
		return out, nil, false
	}
	cleanup.beginDumpStop, cleanup.waitDump = dumpOnSignal(options.runtimeDir, dump)
	logs.stage = "bundle_filesystems"
	if err := probeBundleFilesystems(options); err != nil {
		return err
	}
	logs.stage = "pod_cgroup_init"
	podCgroups, err := podcgroup.New(startupCtx, options.cgroupDriver, options.cgroupRoot)
	if err != nil {
		return fmt.Errorf("initialize Pod cgroups: %w", err)
	}
	cleanup.closePodCgroups = podCgroups.Close

	supervisorConfig := supervisor.Config{
		ManagerBootID:           bootID,
		CgroupSubtree:           scope.canonical,
		ConfiguredCgroupPath:    options.supervisorCgroup,
		DelegatingUnitCgroup:    scope.unit,
		RequireEmptySubtree:     options.gateway || !scope.reclaim,
		RequireNoCgroupChildren: !options.gateway && !scope.reclaim,
		RuntimeDir:              options.runtimeDir,
		// Listed by start_empty, so not unknown to the check at start.
		EmptyingCgroups: emptying,
		Executables: map[supervisor.Role]string{
			supervisor.RoleHost: options.hostExecutable,
		},
		WorkingDirectoryRoots: workingDirectoryRoots(options),
		HostMemoryMaxBytes:    options.hostMemoryMaxBytes,
		Diag:                  logs.writer,
		ChildStderr:           logs.file,
		DedicatedJournal:      journal,
	}
	logs.stage = "supervisor_init"
	processes, err := supervisor.New(supervisorConfig, scope.root, scope.mount)
	if err != nil {
		var executableErr *supervisor.ExecutableConfigError
		if errors.As(err, &executableErr) {
			err = &managerOptionError{"--" + string(executableErr.Role) + "-executable", err}
		}
		return fmt.Errorf("initialize process supervisor: %w", err)
	}
	cleanup.closeSupervisor = processes.Close
	if err := scope.close(); err != nil {
		return fmt.Errorf("close verified startup cgroup: %w", err)
	}
	dumpSupervisor.Store(processes)
	if journal != nil {
		// Its first pass runs once the Manager serves: what an earlier Manager
		// left (a Host still running in its Pod's cgroup) is ended and resolved.
		recovery = dedicatedjournal.NewSweeper(journal, processes.DedicatedObserver(), processes.DedicatedKiller(), os.Stderr, dedicatedjournal.DefaultSweepInterval)
		cleanup.beginJournalRecovery = recovery.Begin
		cleanup.waitJournalRecovery = recovery.Wait
		if !options.dedicated {
			otherLayout = recoverOtherLayout(cleanup, options, writerLock, bootID, recovery, journal)
		}
	}
	limits := budgetLimits(options)
	hostPoolConfig := hostpool.HostPoolConfig{
		RuntimeDir:        options.runtimeDir,
		HostExecutable:    options.hostExecutable,
		HostUser:          options.hostUser,
		DedicatedHostUser: options.dedicatedHostUser,
		ManagerBootID:     bootID,
		StartupTimeout:    options.hostStartupBudget,
		WorkerCount:       options.workerCount,
		MaxTasksPerHost:   limits.MaxTasksPerHost,
		Times:             options.times,
		Diag:              logs.writer,
		Correlate:         manager.CorrelateHostCall,
	}
	logs.stage = "hostpool_init"
	hosts, err := hostpool.NewHostPool(hostPoolConfig, processes)
	if err != nil {
		return fmt.Errorf("initialize host pool: %w", err)
	}
	logs.stage = "front_init"
	// TaskServices and Fronts run inside the Manager as runs of one table.
	runs, err := rolerun.New(bootID, logs.writer)
	if err != nil {
		return fmt.Errorf("initialize role runner: %w", err)
	}
	cleanup.beginRunnerClose = runs.BeginShutdown
	cleanup.waitRunner = func(ctx context.Context) error { return runs.WaitStopped(ctx, managerServingRunGrace) }
	registryDeps := podfront.RegistryDependencies{Runs: runs, LifetimeContext: lifetimeCtx}
	if leases != nil {
		registryDeps.ListenPodHTTP = func(sandboxID, _ string, want podfront.NetNSIdentity) (net.Listener, error) {
			return podfront.ActivatePodHTTP(leases.TakeHTTP(sandboxID), want)
		}
	}
	sandboxes, err := podfront.NewRegistry(podfront.RegistryConfig{
		ManagerBootID:  bootID,
		StartupTimeout: supervisor.MaxStartupTimeout,
		Times:          options.times,
	}, registryDeps)
	if err != nil {
		return fmt.Errorf("initialize front registry: %w", err)
	}
	cleanup.beginRegistryClose = sandboxes.BeginShutdown
	cleanup.waitRegistry = sandboxes.WaitStopped
	managerConfig := manager.Config{
		BootID:                bootID,
		GroupBy:               policy.groupBy,
		BundleRoots:           options.bundleRoots,
		DeadDeleteTimeout:     options.deadDeleteTimeout,
		AbandonedSandboxAfter: options.abandonedSandboxAfter,
		HostMemoryMaxBytes:    options.hostMemoryMaxBytes,
		Limits:                limits,
		RuntimeDir:            options.runtimeDir,
		ManagerSocket:         options.managerSocket,
		StartupTimeout:        supervisor.MaxStartupTimeout,
		Times:                 options.times,
		ManagerResponseBytes:  int64(options.managerResponseBytes),
		Handlers:              bootstrapHandlers(options),
		Diag:                  logs.writer,
		Fetch: hostpool.FetchLimits{
			ResponseBodyBytes:         options.fetchResponseBodyBytes,
			RequestsPerCall:           uint32(options.fetchRequestsPerCall),
			ConcurrentRequestsPerCall: uint32(options.fetchConcurrentRequests),
			MaxTimers:                 uint32(options.maxTimers),
		},
		BindingLimits: options.podBindingLimits(),
		HostBindings: hostpool.BindingLimits{
			FileBytes:        options.bindingFileBytes,
			NameBytes:        uint32(options.bindingNameBytes),
			KeyBytes:         uint32(options.bindingKeyBytes),
			ConcurrentReads:  uint32(options.bindingConcurrentReads),
			RoadRequestBytes: uint32(options.bindingRoadRequestBytes),
			ReadOverhead:     options.bindingReadOverhead,
		},
	}
	if journal != nil {
		managerConfig.DedicatedOpen = journal.Opened
	}
	managerDependencies := manager.Dependencies{
		PodCgroups: podCgroups,
		Hosts:      hosts,
		Sandboxes:  sandboxes,
		Supervisor: processes,
		Runs:       runs,
		TaskServices: taskServiceStarter{
			runs: runs, registrar: directTaskServiceRegistrar{server: &directIPC}, runtimeDir: options.runtimeDir,
			stdioRoots: options.stdioRoots, rootfsRoots: options.rootfsRoots, publicationRoot: placementRoot, gatewayLeases: leases,
			kubeletRoot: options.kubeletRoot, bindingLimits: managerConfig.BindingLimits,
		},
	}
	var egressTasks atomic.Pointer[manager.Manager]
	managerDependencies.Egress = egress.New(egress.Config{
		Task: func(host any, key hostproto.TaskKey) (egress.TaskInfo, bool) {
			managed := egressTasks.Load()
			if managed == nil {
				return egress.TaskInfo{}, false
			}
			sandbox, bundleDir, bindings, ok := managed.EgressTask(host, key)
			info := egress.TaskInfo{SandboxID: sandbox, BundleDir: bundleDir}
			if bindings != nil {
				info.PodUID, info.Volumes = bindings.PodUID, bindings.Volumes
			}
			return info, ok
		},
		Bindings: egress.BindingLimits{
			FileBytes:        int64(options.bindingFileBytes),
			KeyBytes:         int(options.bindingKeyBytes),
			CopyChunkBytes:   options.bindingEffectiveCopyChunkBytes,
			RoadRequestBytes: options.bindingRoadRequestBytes,
			ConcurrentReads:  uint32(options.bindingConcurrentReads),
			ReadRetries:      uint32(options.bindingReadRetries),
			GetTime:          options.times.FetchGetTime,
		},
		KubeletRoot: options.kubeletRoot,
		NetNS:       sandboxes.PodNetNS,
		Front: func(sandboxID, runID string) (egress.FrontSocket, bool) {
			socket := sandboxes.FrontSocket(sandboxID, runID)
			return socket, socket != nil
		},
		Diag: logs.writer,
	})
	if leases != nil {
		managerConfig.TaskServiceRuntimeDir = placementRoot
		managerDependencies.GatewayAssignments = leases
		managerDependencies.PublishGatewayTaskServiceDirectory = leases.PublishTaskServiceDirectory
		managerDependencies.LockGatewayTaskDirectoryAuthority = func(sandboxID string) (manager.Hold, error) {
			hold, err := leases.LockTaskServiceDirectoryAuthority(sandboxID)
			if err != nil {
				return nil, err
			}
			return hold, nil
		}
		managerDependencies.AcquireGatewayPublicationLock = func(ctx context.Context, sandboxID string) (manager.Hold, error) {
			lock, err := placement.AcquireSandboxPublicationLock(ctx, assignmentsDir, placementRoot, sandboxID)
			if err != nil {
				return nil, err
			}
			return fileHold{lock}, nil
		}
		managerDependencies.ReleaseGatewayAssignment = leases.Retire
		managerDependencies.ConfirmGatewayDelete = func(sandboxID, taskID, bundleDir string, identity api.BundleIdentity, ownerSession string, sequence uint64, answer api.DeleteDeadResponse) (api.DeleteDeadResponse, error) {
			key := placement.TaskClaimKey{SandboxID: sandboxID, TaskID: taskID, BundleDir: bundleDir, Bundle: bundle.Identity{
				Directory:    bundle.FileIdentity(identity.Directory),
				Config:       bundle.FileIdentity(identity.Config),
				ConfigSHA256: identity.ConfigSHA256,
			}}
			stored, err := leases.ConfirmTaskDelete(sandboxID, key, ownerSession, sequence, placement.TaskDeleteResult{PID: uint32(answer.SandboxPID), ExitCode: uint32(answer.Exit.Code), ExitedAt: answer.Exit.ExitedAt})
			if errors.Is(err, placement.ErrResultUnrecordable) {
				return answer, fmt.Errorf("%w: %w", manager.ErrAnswerUnrecordable, err)
			}
			if err != nil {
				return answer, err
			}
			answer.Exit.Code, answer.Exit.ExitedAt, answer.SandboxPID = int32(stored.ExitCode), stored.ExitedAt, int(stored.PID)
			return answer, nil
		}
	}
	logs.stage = "recovery"
	// Only CRI-O has to be told of the exits: containerd learns of each by its
	// own Wait, and the Manager is then given none.
	if options.crioExitsDir != "" {
		managerConfig.ExitNotices, err = openExitNotices(options, writerLock, placementRoot, bootID)
		if err != nil {
			return fmt.Errorf("recover manager state: open the markers of CRI-O exits: %w", err)
		}
	}
	managed, err := manager.NewManagerWithStartupContext(startupCtx, managerConfig, managerDependencies)
	if err != nil {
		return fmt.Errorf("recover manager state: %w", err)
	}
	dumpManager.Store(managed)
	egressTasks.Store(managed)
	cleanup.beginManagerClose = managed.BeginClose
	cleanup.waitManagerClose = waitForManagerClose(managed.Close)
	logs.stage = "socket_owner"
	socketOwner, err := newManagerControlSocketOwner(startupCtx, writerLock, options.runtimeDir, options.managerSocket, bootID)
	if err != nil {
		return fmt.Errorf("initialize manager socket owner: %w", err)
	}
	dumpOwner.Store(socketOwner)
	cleanup.closeOwner = socketOwner.Close
	if err := socketOwner.Reconcile(startupCtx); err != nil {
		return fmt.Errorf("reconcile manager control socket ownership: %w", err)
	}
	logs.stage = "ipc_bind"
	server, err := manager.NewIPCServerWithOptions(startupCtx, managed, manager.IPCServerOptions{
		SocketOwner:          managerControlSocketIPCAdapter{owner: socketOwner},
		DeferSocketCleanup:   true,
		MaxLaunchConnections: int(options.maxLaunchConnections),
	})
	if server != nil {
		cleanup.logs = logs
		cleanup.stopServer = server.Stop
		cleanup.waitServer = server.WaitStopped
		cleanup.cleanupOwnedSocket = server.CleanupOwnedSocket
	}
	if err != nil {
		return fmt.Errorf("bind manager IPC server: %w", err)
	}
	directIPC.Store(server)
	if leases != nil {
		record, ok := socketOwner.dumpRecord(func() {})
		if !ok {
			return errors.New("manager control socket ownership record is unavailable")
		}
		identity := managerControlSocketIdentity{Path: record.SocketPath, Device: record.SocketDevice, Inode: record.SocketInode}
		logs.stage = "activation_bind"
		activations, err := placement.ListenGatewayActivations(lifetimeCtx, filepath.Join(options.runtimeDir, "activation.sock"), assignmentsDir, placementRoot, privateManagerSocketControl, int(options.maxActivations), supervisor.MaxStartupTimeout, gatewayActivationHandler(lifetimeCtx, bootID, identity, leases, server))
		if err != nil {
			return fmt.Errorf("bind gateway activation listener: %w", err)
		}
		cleanup.stopServer = func() error {
			return errors.Join(activations.Close(), server.Stop())
		}
		cleanup.waitServer = func(ctx context.Context) error {
			return errors.Join(activations.WaitStopped(ctx), server.WaitStopped(ctx))
		}
	}
	logs.stage = "serve"
	return server.ServeWithReady(lifetimeCtx, ready)
}

func newManagerBootID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

// managerControlSocketIPCAdapter bridges the CLI's inode record to the
// manager RPC package's transport-owned identity type.
type managerControlSocketIPCAdapter struct {
	owner *managerControlSocketOwner
}

func (adapter managerControlSocketIPCAdapter) Listen(ctx context.Context, socketPath string) (*net.UnixListener, launchsvc.SocketIdentity, error) {
	if adapter.owner == nil {
		return nil, launchsvc.SocketIdentity{}, errors.New("manager control socket owner is unavailable")
	}
	listener, identity, err := adapter.owner.Listen(ctx, socketPath)
	return listener, launchsvc.SocketIdentity{Path: identity.Path, Device: identity.Device, Inode: identity.Inode}, err
}

func (adapter managerControlSocketIPCAdapter) CleanupOwned(ctx context.Context, identity launchsvc.SocketIdentity) error {
	if adapter.owner == nil {
		return errors.New("manager control socket owner is unavailable")
	}
	return adapter.owner.CleanupOwned(ctx, managerControlSocketIdentity{Path: identity.Path, Device: identity.Device, Inode: identity.Inode})
}

// workingDirectoryRoots are the supervisor's allowed working-directory roots
// per role: a Host works in its executable's directory.
func workingDirectoryRoots(options managerOptions) map[supervisor.Role][]string {
	return map[supervisor.Role][]string{
		supervisor.RoleHost: {filepath.Dir(options.hostExecutable)},
	}
}

// Probe each configured bundle root before process recovery or READY. Each
// config read also checks its own filesystem, including nested mounts.
func probeBundleFilesystems(options managerOptions) error {
	for _, root := range append([]string{options.runtimeDir}, options.bundleRoots...) {
		if err := bundle.ProbeBirthTime(root); err != nil {
			return fmt.Errorf("bundle filesystem %q: %w", root, err)
		}
	}
	return nil
}

// directTaskServiceRegistrar registers TaskServices with the IPC server. Before the
// server exists a TaskService is refused as unavailable.
type directTaskServiceRegistrar struct {
	server *atomic.Pointer[manager.IPCServer]
}

func (r directTaskServiceRegistrar) RegisterOwner(ctx context.Context, sandboxID string, run rolerun.Identity, heldAll func([]api.TaskKey) bool) (taskservice.ManagerClient, api.OwnerRegistration, error) {
	server := r.server.Load()
	if server == nil {
		return nil, api.OwnerRegistration{}, errManagerNotServing
	}
	owner, registration, err := server.RegisterDirectOwner(ctx, sandboxID, run, heldAll)
	if err != nil {
		return nil, api.OwnerRegistration{}, err
	}
	return owner, registration, nil
}

// taskServiceStarter starts a sandbox's TaskService as a run, with the
// Manager's own trusted roots.
type taskServiceStarter struct {
	runs            *rolerun.Runner
	registrar       directTaskServiceRegistrar
	runtimeDir      string
	stdioRoots      []string
	rootfsRoots     []string
	publicationRoot string
	gatewayLeases   *placement.GatewayLeases
	kubeletRoot     string
	bindingLimits   bundle.BindingLimits
}

func (s taskServiceStarter) StartTaskService(ctx context.Context, start manager.TaskServiceStart) (*rolerun.Handle, error) {
	return taskservice.StartTaskService(ctx, taskservice.TaskServiceConfig{
		Runner: s.runs, Registrar: s.registrar, SandboxID: start.SandboxID, BundleDir: start.BundleDir,
		RuntimeDir: s.runtimeDir, SocketRuntimeDir: start.SocketRuntimeDir, PublicationRoot: s.publicationRoot, GatewayLeases: s.gatewayLeases, Debug: start.Debug, Dedicated: start.Dedicated, StdioRoots: s.stdioRoots, RootfsRoots: s.rootfsRoots,
		KubeletRoot: s.kubeletRoot, BindingLimits: s.bindingLimits,
	})
}

var errManagerNotServing = fmt.Errorf("manager IPC server is not serving: %w", syscall.ECONNREFUSED)
