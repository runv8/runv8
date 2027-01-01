//go:build linux && amd64

package supervisor

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path"
	"runtime"
	"time"

	"github.com/godbus/dbus/v5"
	"github.com/runv8/runv8/internal/adapters/records/dedicatedjournal"
	systembus "github.com/runv8/runv8/internal/adapters/systemd"
	"golang.org/x/sys/unix"
)

// dedicatedSettleBudget bounds the cleanup after a failed start. It is a clock
// of its own: the start's context is usually what ran out.
const dedicatedSettleBudget = MaxStartupTimeout

// hostDescriptors is the descriptor limit of a Host, the one a Host asks for
// before it starts.
const hostDescriptors = 524288

// dedicatedStart is everything one start of a dedicated Host takes. The caller
// has chosen the generation (Record.SpawnID is new for every attempt) and has
// prepared the Pod's cgroup and network namespace the Record names.
type dedicatedStart struct {
	Journal *dedicatedjournal.Journal
	// Observer lets a start that finds its Pod held end the holder when the
	// journal allows it; nil leaves every conflict to the caller.
	Observer dedicatedjournal.Observer
	Killer   dedicatedjournal.Killer
	// Record is what Reserve takes: Sandbox, Task, SpawnID, Unit, Pod and Config.
	Record dedicatedjournal.Record
	Mount  *os.File // the cgroup2 mount the Pod's path is below
	NetNS  *os.File // the pinned network namespace Config names
	// Ready is the writer end of the READY pipe, consumed whatever happens: the
	// gate gets its own copy with the COMMIT.
	Ready *os.File
	// Listeners are the Host's control and then invoke sockets: the COMMIT
	// carries them to the gate next to Ready. The caller keeps its own copies
	// and closes them.
	Listeners []*os.File
}

// dedicatedStarted is a committed start. The caller closes both.
type dedicatedStarted struct {
	Reservation *dedicatedjournal.Reservation
	Gate        *verifiedDedicatedGate
	PID         int
}

// unitOpenFile is one entry of the unit property OpenFile, a(sst).
type unitOpenFile struct {
	Path, Name string
	Flags      uint64
}

// openFileReadOnly is systemd's read-only flag of an OpenFile entry.
const openFileReadOnly uint64 = 1

type unitProperty struct {
	Name  string
	Value dbus.Variant
}

type unitCommand struct {
	Path    string
	Args    []string
	Unclean bool
}

type auxiliaryUnit struct {
	Name       string
	Properties []unitProperty
}

// dedicatedAttempt owns what one start holds from Reserve on.
type dedicatedAttempt struct {
	start         dedicatedStart
	spec          dedicatedGateSpec
	gate          gateConfig
	res           *dedicatedjournal.Reservation
	channel       *net.UnixConn
	gateEnd, lock *os.File
}

// submitDedicated starts one dedicated Host's gate as a transient unit and
// commits it, in this order: open the system bus, reserve the generation, make
// the one Call, receive the gate's Hello and check its placement, attest the
// generation, send the COMMIT. ctx must have a deadline and bounds everything
// but the cleanup after a failure.
//
// A failure before Reserve leaves nothing. A failure after it, the COMMIT's
// included, runs the same cleanup (settle): if that proves the generation over
// it is gone from the journal and the error is plain; otherwise the generation
// is kept and the error is ErrUncertainSpawn, for its owner to end by its
// SpawnID (a Recover ends only what an earlier Manager left). The
// cleanup removes a generation only when its lock is free and the evidence
// proves it over, so a COMMIT that did reach the gate (whose unit then holds
// the lock) is never removed. A COMMIT that fails is not sent: the channel is a
// SOCK_SEQPACKET socket, whose send is the whole message or nothing.
func submitDedicated(ctx context.Context, in dedicatedStart) (_ *dedicatedStarted, err error) {
	if in.Ready != nil {
		defer in.Ready.Close()
	}
	exe, spec, gate, err := dedicatedStartSpec(ctx, in)
	if err != nil {
		return nil, err
	}
	// The gate waits MaxStartupTimeout for the COMMIT from the moment its unit
	// starts, which is after this start began: a start that runs no longer than
	// that sends its COMMIT, if at all, before the gate gives up.
	ctx, cancel := context.WithTimeout(ctx, MaxStartupTimeout)
	defer cancel()
	bus, err := openSystemBus(ctx)
	if err != nil {
		return nil, err
	}
	defer bus.Close()
	res, err := in.Journal.Reserve(ctx, in.Record)
	var held *dedicatedjournal.ConflictError
	if errors.As(err, &held) && in.Observer != nil {
		// The Pod is held by an unresolved generation. If it is one this start
		// may end (a Host an earlier Manager left running), it is ended once
		// and the Pod reserved once more, within the start's own budget; any
		// other holder leaves the conflict to the caller's retry.
		if done, _ := in.Journal.Reclaim(ctx, held.SpawnID, in.Observer, in.Killer); done {
			res, err = in.Journal.Reserve(ctx, in.Record)
		}
	}
	if err != nil {
		return nil, err
	}
	a := &dedicatedAttempt{start: in, spec: spec, gate: gate, res: res}
	started, err := a.run(ctx, bus, exe)
	if err == nil {
		a.close(ctx, false)
		return started, nil
	}
	if a.settle(ctx) {
		return nil, err
	}
	return nil, errors.Join(ErrUncertainSpawn, err)
}

func (a *dedicatedAttempt) run(ctx context.Context, bus *systembus.Conn, exe string) (_ *dedicatedStarted, err error) {
	in := a.start
	if a.lock, err = a.res.DuplicateLock(ctx); err != nil {
		return nil, err
	}
	if a.channel, a.gateEnd, err = newDedicatedChannel(); err != nil {
		return nil, err
	}
	props, err := dedicatedUnitProperties(exe, in.Record, a.spec, a.lock, a.gateEnd)
	if err != nil {
		return nil, err
	}
	// The one Call of this generation. The descriptors stay open until it has
	// returned: a message in flight holds its own references in the kernel.
	body, err := bus.Call(systemdManagerPath, "org.freedesktop.systemd1.Manager.StartTransientUnit", a.spec.unit, "fail", props, []auxiliaryUnit{})
	runtime.KeepAlive(a.lock)
	runtime.KeepAlive(a.gateEnd)
	_ = bus.Close()
	a.closeDescriptors()
	if err != nil {
		return nil, err
	}
	var job dbus.ObjectPath
	if err = dbus.Store(body, &job); err != nil {
		return nil, err
	}
	hello, spec, gate, err := placeDedicatedGate(ctx, a.channel, in.Mount, in.NetNS, in.Record.Pod, a.spec)
	if err != nil {
		// A gate that the unit's user cannot execute sends no Hello: the channel
		// ends or the start's time does. Only then, and where the permission bits
		// keep that user from this binary, does the failure name it. That is an
		// inference: it has no errno, as none was received.
		silent := spec.pid == 0 && (errors.Is(err, io.EOF) || errors.Is(err, os.ErrDeadlineExceeded))
		if silent && !othersMayExecute(exe) {
			err = errors.Join(err, &dedicatedAccessError{stage: "exec", resource: "gate_executable"})
		}
		return nil, err
	}
	defer func() {
		if err != nil {
			gate.Close()
		}
	}()
	a.spec = spec
	if err = in.Journal.Attest(ctx, a.res, dedicatedjournal.Attestation{
		Invocation: hello.Invocation,
		PID:        hello.PID,
		StartTicks: gate.startTicks,
		LeafPath:   path.Join(in.Record.Pod.Path, in.Record.Unit),
		Leaf:       gate.leafIdentity,
	}); err != nil {
		return nil, err
	}
	// An Attest can take a while: a start that is no longer wanted is not committed.
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if err = sendSystemdGateCommit(ctx, a.channel, hello, a.gate, in.Ready, in.Listeners); err != nil {
		return nil, err
	}
	return &dedicatedStarted{Reservation: a.res, Gate: gate, PID: hello.PID}, nil
}

func (a *dedicatedAttempt) closeDescriptors() {
	for _, f := range []*os.File{a.gateEnd, a.lock} {
		if f != nil {
			_ = f.Close()
		}
	}
	a.gateEnd, a.lock = nil, nil
}

// close is the one place the creator's side of a start is closed, in this
// order. A start that succeeded keeps its Reservation and only drops the
// channel. A failed one first stops writing to the channel, so no COMMIT can
// reach a gate that is still alive, then releases its own Reservation (which
// would keep the lock held), and waits for the channel to read EOF: that is
// when PID 1's message and the unit's processes are gone, every holder of the
// gate's end. The wait is outside the journal. ctx bounds the wait.
func (a *dedicatedAttempt) close(ctx context.Context, failed bool) {
	a.closeDescriptors()
	if failed {
		if a.channel != nil {
			_ = a.channel.CloseWrite()
		}
		_ = a.res.Close()
	}
	if a.channel != nil {
		if failed {
			_ = waitChannelEOF(ctx, a.channel)
		}
		_ = a.channel.Close()
		a.channel = nil
	}
}

// settle is the cleanup of every failed start after Reserve: close the
// creator's side, then end the generation when its lock is free and the system
// proves it over, retrying within a budget. It reports whether the generation
// is gone from the journal.
func (a *dedicatedAttempt) settle(parent context.Context) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), dedicatedSettleBudget)
	defer cancel()
	a.close(ctx, true)
	return settleGeneration(ctx, a.start.Journal, a.start.Record.SpawnID)
}

// settleGeneration ends a generation whose Reservation is closed and whose
// processes its owner ended: the journal waits, within ctx, until the lock is
// free and the system proves the generation over. It reports whether the
// generation is gone from the journal.
func settleGeneration(ctx context.Context, journal *dedicatedjournal.Journal, spawnID string) bool {
	if journal == nil {
		return false
	}
	done, _ := journal.Settle(ctx, spawnID, dedicatedjournal.LocalObserver{Units: SystemdUnitProbe{}})
	return done
}

// waitChannelEOF reads and discards what the gate end's other holders send,
// closing any descriptor it carries, until the channel reads EOF or ctx ends.
func waitChannelEOF(ctx context.Context, channel *net.UnixConn) error {
	if deadline, ok := ctx.Deadline(); ok {
		if err := channel.SetReadDeadline(deadline); err != nil {
			return err
		}
	}
	stop := context.AfterFunc(ctx, func() { _ = channel.SetReadDeadline(time.Now()) })
	defer stop()
	data := make([]byte, 512)
	control := make([]byte, unix.CmsgSpace(4*8)+unix.CmsgSpace(unix.SizeofUcred))
	for {
		n, oobn, _, _, err := channel.ReadMsgUnix(data, control)
		if messages, perr := unix.ParseSocketControlMessage(control[:oobn]); perr == nil {
			for _, message := range messages {
				if fds, e := unix.ParseUnixRights(&message); e == nil {
					for _, fd := range fds {
						_ = unix.Close(fd)
					}
				}
			}
		}
		if errors.Is(err, io.EOF) || err == nil && n == 0 && oobn == 0 {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// newDedicatedChannel makes the private channel: the creator's end with
// SO_PASSCRED set before anything can be sent, and the gate's end, blocking
// (it is the gate's standard input), with a read timeout of at most
// MaxStartupTimeout, so a gate whose creator vanishes ends.
func newDedicatedChannel() (*net.UnixConn, *os.File, error) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, nil, err
	}
	fail := func(err error) (*net.UnixConn, *os.File, error) {
		_ = unix.Close(fds[0])
		_ = unix.Close(fds[1])
		return nil, nil, err
	}
	if err = configureSystemdGatePeer(fds[0]); err != nil {
		return fail(err)
	}
	limit := unix.NsecToTimeval(MaxStartupTimeout.Nanoseconds())
	if err = unix.SetsockoptTimeval(fds[1], unix.SOL_SOCKET, unix.SO_RCVTIMEO, &limit); err != nil {
		return fail(err)
	}
	creator := os.NewFile(uintptr(fds[0]), "gate-channel")
	conn, err := net.FileConn(creator)
	_ = creator.Close()
	if err != nil {
		_ = unix.Close(fds[1])
		return nil, nil, err
	}
	channel, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		_ = unix.Close(fds[1])
		return nil, nil, errors.New("gate channel is not a Unix connection")
	}
	return channel, os.NewFile(uintptr(fds[1]), "gate-end"), nil
}

// dedicatedStartSpec checks a start's inputs and derives what the later stages
// use: the executable the unit runs (this very binary), the unit's identity and
// limits, and what the gate executes after the COMMIT.
func dedicatedStartSpec(ctx context.Context, in dedicatedStart) (string, dedicatedGateSpec, gateConfig, error) {
	var noSpec dedicatedGateSpec
	var noGate gateConfig
	c := in.Record.Config
	if !hasDeadline(ctx) || in.Journal == nil || in.Mount == nil || in.NetNS == nil || in.Ready == nil {
		return "", noSpec, noGate, ErrInvalidConfig
	}
	spec := dedicatedGateSpec{unit: in.Record.Unit, cpuQuota: c.CPUQuota, cpuPeriod: c.CPUPeriod, memory: c.MemoryBytes}
	// No HostIdentity: the gate is already the unit's dynamic user, confined.
	gate := gateConfig{Executable: c.Executable, Args: c.Args, Env: c.Env, WorkingDir: c.WorkingDir}
	// The quota is given to systemd per second: it must convert exactly.
	if !validDedicatedGateSpec(spec, in.Record.Pod) || !validGateConfig(gate) || !validLaunchSize(gate) || c.SwapBytes != 0 ||
		spec.cpuQuota > math.MaxUint64/1_000_000 || (spec.cpuQuota*1_000_000)%spec.cpuPeriod != 0 {
		return "", noSpec, noGate, ErrInvalidConfig
	}
	var netns unix.Stat_t
	if err := unix.Fstat(int(in.NetNS.Fd()), &netns); err != nil || uint64(netns.Dev) != c.NetworkDevice || netns.Ino != c.NetworkInode {
		return "", noSpec, noGate, ErrInvalidConfig
	}
	exe, err := os.Readlink("/proc/self/exe")
	if err != nil || !path.IsAbs(exe) || path.Clean(exe) != exe {
		return "", noSpec, noGate, ErrInvalidConfig
	}
	// The unit runs this binary as its gate: the path must still be it.
	named, err1 := os.Stat(exe)
	self, err2 := os.Stat("/proc/self/exe")
	if err1 != nil || err2 != nil || !os.SameFile(named, self) {
		return "", noSpec, noGate, ErrInvalidConfig
	}
	return exe, spec, gate, nil
}

// dedicatedUnitProperties is the transient unit of one gate: everything the
// placement check later reads back, the confinement of the Host, a bounded
// start, and a collect mode that removes a failed unit by itself so no stop
// authority is needed to clean up.
//
// The gate, and the Host it becomes, run as a dynamic user with the node's
// disks read-only, and find none of the node's content of /home, /root, /run,
// /var, /tmp and /dev/shm but their own two executables (dedicatedConfinement).
//
// The gate's end of the private channel is the unit's standard input and the
// duplicate of the generation's lock its standard error; PID 1 keeps both for as
// long as it keeps the unit's resources. The lock is not the standard output,
// because systemd can make standard error a copy of that, and never the reverse.
// The gate makes both the Host's: StandardOutput says where its log goes.
// The one opened file is descriptor 3, where the gate puts the Host's READY
// writer: taken before the Go runtime starts, so that the runtime's poller cannot
// take the number.
func dedicatedUnitProperties(exe string, record dedicatedjournal.Record, spec dedicatedGateSpec, lock, gateEnd *os.File) ([]unitProperty, error) {
	if exe == "" || lock == nil || gateEnd == nil {
		return nil, ErrInvalidConfig
	}
	v := dbus.MakeVariant
	properties := []unitProperty{
		{"Description", v("runv8 dedicated Host " + record.SpawnID)},
		{"StandardInputFileDescriptor", v(dbus.UnixFD(gateEnd.Fd()))},
		{"StandardOutput", v("journal")},
		{"StandardErrorFileDescriptor", v(dbus.UnixFD(lock.Fd()))},
		{"OpenFile", v([]unitOpenFile{{os.DevNull, reservedDescriptorName, openFileReadOnly}})},
		{"CollectMode", v("inactive-or-failed")},
		{"TimeoutStartUSec", v(uint64(MaxStartupTimeout / time.Microsecond))},
		{"Type", v("exec")},
		{"Restart", v("no")},
		{"Delegate", v(false)},
		{"KillMode", v("control-group")},
		{"Slice", v(record.Pod.Slice)},
		{"ExecStart", v([]unitCommand{{exe, []string{exe}, false}})},
		{"Environment", v([]string{gateEnvironment + "=2"})},
		{"NoNewPrivileges", v(true)},
		{"CapabilityBoundingSet", v(uint64(0))},
		{"AmbientCapabilities", v(uint64(0))},
		{"CPUQuotaPerSecUSec", v(spec.cpuQuota * 1_000_000 / spec.cpuPeriod)},
		{"CPUQuotaPeriodUSec", v(spec.cpuPeriod)},
		{"MemoryMax", v(spec.memory)},
		{"MemorySwapMax", v(uint64(0))},
		{"NetworkNamespacePath", v(record.Pod.NetworkNSPath)},
		{"LimitNOFILE", v(uint64(hostDescriptors))},
		{"LimitNOFILESoft", v(uint64(hostDescriptors))},
	}
	return append(properties, dedicatedConfinement(exe, record.Config.Executable)...), nil
}
