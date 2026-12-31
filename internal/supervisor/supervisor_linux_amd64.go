//go:build linux && amd64

package supervisor

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/runv8/runv8/internal/diag"
)

const (
	cgroup2SuperMagic = 0x63677270
	gateEnvironment   = "RUNV8_SUPERVISOR_EXEC_GATE"
	maxGateConfig     = 64 << 10
	gateReadyFD       = 3
	gateCommitFD      = 4
	gateConfigFD      = 5
	gateExecFailed    = byte('E')
)

type gateConfig struct {
	Executable   string
	Args         []string
	Env          []string
	WorkingDir   string
	HostIdentity *HostIdentity
}

// The launch gate is this package's private child command. It runs before the
// configured executable or its runtime initializes and exits on EOF/invalid
// COMMIT. The committed process then replaces itself with the allowed target.
func init() {
	switch os.Getenv(gateEnvironment) {
	case "1":
		os.Exit(runExecGate())
	case "2":
		os.Exit(runSystemdExecGate())
	}
}

func runExecGate() int {
	commit := os.NewFile(gateCommitFD, "runv8-commit")
	configFile := os.NewFile(gateConfigFD, "runv8-launch-config")
	if commit == nil || configFile == nil {
		return 126
	}
	configBytes, err := io.ReadAll(io.LimitReader(configFile, maxGateConfig+1))
	_ = configFile.Close()
	if err != nil || len(configBytes) == 0 || len(configBytes) > maxGateConfig {
		_ = commit.Close()
		return 126
	}
	cfg, err := decodeGateConfig(configBytes)
	if err != nil {
		_ = commit.Close()
		return 126
	}

	var signal [1]byte
	if _, err := io.ReadFull(commit, signal[:]); err != nil || signal[0] != commitByte {
		_ = commit.Close()
		return 126
	}
	var extra [1]byte
	if n, err := commit.Read(extra[:]); n != 0 || err != io.EOF {
		_ = commit.Close()
		return 126
	}
	_ = commit.Close()
	return execGateConfig(cfg)
}

func decodeGateConfig(configBytes []byte) (gateConfig, error) {
	var cfg gateConfig
	decoder := json.NewDecoder(strings.NewReader(string(configBytes)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return gateConfig{}, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF || !validGateConfig(cfg) {
		return gateConfig{}, errors.New("invalid launch configuration")
	}
	return cfg, nil
}

func execGateConfig(cfg gateConfig) int {
	if err := syscall.Chdir(cfg.WorkingDir); err != nil {
		return 126
	}
	if cfg.HostIdentity != nil {
		runtime.LockOSThread()
		if err := prepareNonrootHost(cfg.HostIdentity); err != nil {
			return 126
		}
		cfg.Args = append(cfg.Args, "--managed-listeners")
	}
	argv := append([]string{cfg.Executable}, cfg.Args...)
	if err := syscall.Exec(cfg.Executable, argv, cfg.Env); err != nil {
		// A successful exec gives the READY writer to the target. Only on
		// failure does the gate use it to send a bounded errno report.
		if errno, ok := err.(syscall.Errno); ok && errno > 0 && errno <= 4095 {
			if ready := os.NewFile(gateReadyFD, "runv8-ready"); ready != nil {
				status := [3]byte{gateExecFailed}
				binary.LittleEndian.PutUint16(status[1:], uint16(errno))
				_ = writePipeAll(ready, status[:])
				_ = ready.Close()
			}
		}
		return 127
	}
	return 127
}

func validGateConfig(cfg gateConfig) bool {
	if !filepath.IsAbs(cfg.Executable) || filepath.Clean(cfg.Executable) != cfg.Executable ||
		!filepath.IsAbs(cfg.WorkingDir) || filepath.Clean(cfg.WorkingDir) != cfg.WorkingDir {
		return false
	}
	if cfg.HostIdentity != nil && !validHostIdentity(cfg.HostIdentity) {
		return false
	}
	for _, value := range cfg.Args {
		if strings.IndexByte(value, 0) >= 0 {
			return false
		}
	}
	for _, value := range cfg.Env {
		if strings.IndexByte(value, 0) >= 0 || !strings.Contains(value, "=") {
			return false
		}
	}
	return true
}

func New(cfg Config) (*Supervisor, error) {
	return newWithHandleKernel(cfg, realCgroupHandleKernel{})
}

func newWithHandleKernel(cfg Config, kernel cgroupHandleKernel) (*Supervisor, error) {
	if cfg.ManagerBootID == "" || len(cfg.ManagerBootID) > 128 ||
		kernel == nil ||
		cfg.HostMemoryMaxBytes == 0 || cfg.HostMemoryMaxBytes%uint64(os.Getpagesize()) != 0 || cfg.CleanupTimeout < 0 ||
		!filepath.IsAbs(cfg.CgroupSubtree) || filepath.Clean(cfg.CgroupSubtree) != cfg.CgroupSubtree ||
		cfg.CgroupSubtree == string(filepath.Separator) ||
		!filepath.IsAbs(cfg.RuntimeDir) || filepath.Clean(cfg.RuntimeDir) != cfg.RuntimeDir || cfg.RuntimeDir == string(filepath.Separator) {
		return nil, ErrInvalidConfig
	}
	for _, role := range []Role{RoleHost} {
		executable := cfg.Executables[role]
		if err := checkExecutable(executable); err != nil {
			return nil, &ExecutableConfigError{Role: role, cause: err}
		}
		roots := cfg.WorkingDirectoryRoots[role]
		if len(roots) == 0 {
			return nil, fmt.Errorf("%w: working-directory roots are incomplete", ErrInvalidConfig)
		}
		for _, root := range roots {
			if !safeAbsoluteDirectory(root) {
				return nil, fmt.Errorf("%w: invalid working-directory root", ErrInvalidConfig)
			}
		}
	}
	if err := validatePrivateRuntimeDir(cfg.RuntimeDir); err != nil {
		return nil, fmt.Errorf("%w: runtime directory is not private", ErrInvalidConfig)
	}
	rootFD, err := openAbsoluteDirectory(cfg.CgroupSubtree)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot open configured cgroup subtree", ErrInvalidConfig)
	}
	closeOnError := true
	defer func() {
		if closeOnError {
			_ = rootFD.Close()
		}
	}()
	var fs syscall.Statfs_t
	if err := syscall.Fstatfs(int(rootFD.Fd()), &fs); err != nil || uint64(fs.Type) != cgroup2SuperMagic {
		return nil, fmt.Errorf("%w: configured subtree is not cgroup v2", ErrInvalidConfig)
	}
	controllers, err := readAtFile(int(rootFD.Fd()), "cgroup.controllers", 4096)
	if err != nil || !containsWord(string(controllers), "memory") {
		return nil, fmt.Errorf("%w: memory controller is unavailable in the delegated subtree", ErrInvalidConfig)
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(int(rootFD.Fd()), &st); err != nil || st.Ino == 0 {
		return nil, fmt.Errorf("%w: cannot identify configured cgroup subtree", ErrInvalidConfig)
	}
	if _, err := cgroupProcPath(cfg.CgroupSubtree); err != nil {
		return nil, fmt.Errorf("%w: cgroup subtree cannot be mapped to proc identity", ErrInvalidConfig)
	}
	mountFD, err := openAbsoluteDirectory("/sys/fs/cgroup")
	if err != nil {
		return nil, fmt.Errorf("%w: cgroup_mount: %w", ErrInvalidConfig, err)
	}
	defer func() {
		if closeOnError {
			_ = mountFD.Close()
		}
	}()
	var mountFS syscall.Statfs_t
	var mountStat syscall.Stat_t
	if err := syscall.Fstatfs(int(mountFD.Fd()), &mountFS); err != nil || uint64(mountFS.Type) != cgroup2SuperMagic {
		return nil, fmt.Errorf("%w: cgroup_mount is not cgroup v2", ErrInvalidConfig)
	}
	if err := syscall.Fstat(int(mountFD.Fd()), &mountStat); err != nil || mountStat.Dev != st.Dev {
		return nil, fmt.Errorf("%w: cgroup_mount device differs from delegated subtree", ErrInvalidConfig)
	}
	if err := probeOwnCgroupHandles(mountFD, kernel); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return nil, fmt.Errorf("read kernel boot ID: %w", err)
	}
	kernelBootID := strings.TrimSpace(string(data))
	if !validKernelBootID(kernelBootID) {
		return nil, fmt.Errorf("invalid kernel boot ID")
	}
	closeOnError = false
	return &Supervisor{state: &supervisorState{
		kernelBootID: kernelBootID,
		cfg:          cfg, root: rootFD, rootDev: uint64(st.Dev), rootIno: st.Ino,
		mount: mountFD, mountDevice: uint64(mountStat.Dev), handleKernel: kernel,
		cleanupTimeout: cleanupBudget(cfg.CleanupTimeout),
		active:         make(map[string]*managedProcess),
		records:        make(map[string]ProcessRecord),
	}}, nil
}

func checkExecutable(value string) error {
	if !filepath.IsAbs(value) || filepath.Clean(value) != value {
		return ErrInvalidConfig
	}
	info, err := os.Lstat(value)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode()&0o111 == 0 || info.Mode()&os.ModeSymlink != 0 {
		return ErrInvalidConfig
	}
	return nil
}

func safeAbsoluteDirectory(value string) bool {
	if !filepath.IsAbs(value) || filepath.Clean(value) != value {
		return false
	}
	info, err := os.Lstat(value)
	return err == nil && info.IsDir() && info.Mode()&os.ModeSymlink == 0
}

func validatePrivateRuntimeDir(path string) error {
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return ErrInvalidConfig
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) || st.Mode&0o7777 != 0o700 {
		return ErrInvalidConfig
	}
	return nil
}

func openAbsoluteDirectory(path string) (*os.File, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, ErrInvalidConfig
	}
	current, err := syscall.Open(string(filepath.Separator), syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	for _, part := range strings.Split(strings.TrimPrefix(path, string(filepath.Separator)), string(filepath.Separator)) {
		if part == "" {
			continue
		}
		next, openErr := syscall.Openat(current, part, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
		_ = syscall.Close(current)
		if openErr != nil {
			return nil, openErr
		}
		current = next
	}
	return os.NewFile(uintptr(current), path), nil
}

func readAtFile(dirFD int, name string, limit int64) ([]byte, error) {
	fd, err := syscall.Openat(dirFD, name, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), name)
	data, readErr := io.ReadAll(io.LimitReader(file, limit+1))
	closeErr := file.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if int64(len(data)) > limit {
		return nil, errors.New("cgroup control file exceeded read limit")
	}
	return data, nil
}

func writeAtFile(dirFD int, name string, data []byte) error {
	fd, err := syscall.Openat(dirFD, name, syscall.O_WRONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(fd), name)
	for len(data) > 0 {
		n, writeErr := file.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if writeErr != nil {
			_ = file.Close()
			return writeErr
		}
		if n == 0 {
			_ = file.Close()
			return io.ErrShortWrite
		}
	}
	return file.Close()
}

func containsWord(value, word string) bool {
	for _, field := range strings.Fields(value) {
		if field == word {
			return true
		}
	}
	return false
}

func cgroupProcPath(configuredPath string) (string, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		separator := -1
		for i, field := range fields {
			if field == "-" {
				separator = i
				break
			}
		}
		if separator < 0 || len(fields) <= separator+1 || fields[separator+1] != "cgroup2" || len(fields) < 6 {
			continue
		}
		root := UnescapeMountField(fields[3])
		mount := UnescapeMountField(fields[4])
		rel, relErr := filepath.Rel(mount, configuredPath)
		if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			continue
		}
		base := filepath.Clean(root)
		if base == "." {
			base = string(filepath.Separator)
		}
		if rel != "." {
			base = filepath.Join(base, rel)
		}
		return filepath.Clean(base), nil
	}
	return "", errors.New("no cgroup v2 mount contains configured subtree")
}

// UnescapeMountField gives a field of /proc/self/mountinfo as it was before the
// kernel wrote its spaces, tabs, newlines and backslashes in octal.
func UnescapeMountField(value string) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\\' && i+3 < len(value) {
			if decoded, err := strconv.ParseUint(value[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(decoded))
				i += 3
				continue
			}
		}
		b.WriteByte(value[i])
	}
	return b.String()
}

func cleanupBudget(configured time.Duration) time.Duration {
	if configured <= 0 || configured > MaxCleanupTimeout {
		return MaxCleanupTimeout
	}
	return configured
}

func startupBudget(configured time.Duration) (time.Duration, error) {
	if configured < 0 {
		return 0, ErrInvalidProcess
	}
	if configured == 0 || configured > MaxStartupTimeout {
		return MaxStartupTimeout, nil
	}
	return configured, nil
}

func (s *Supervisor) Spawn(ctx context.Context, cfg ProcessConfig) (_ ProcessIdentity, spawnErr error) {
	if s == nil || s.state == nil {
		return ProcessIdentity{}, ErrInvalidConfig
	}
	stage := "validate"
	identity := ProcessIdentity{Role: cfg.Role, SubjectID: cfg.SubjectID}
	defer func() {
		if spawnErr != nil {
			if s.state.cfg.Diag != nil {
				s.logSpawnFailed(identity, stage, spawnErr)
			}
		}
	}()
	s.state.mu.Lock()
	closed := s.state.closed
	s.state.mu.Unlock()
	if closed {
		return ProcessIdentity{}, ErrInvalidConfig
	}
	if ctx == nil {
		ctx = context.Background()
	}
	budget, err := startupBudget(cfg.StartupTimeout)
	if err != nil {
		return ProcessIdentity{}, err
	}
	if err := s.validateProcessConfig(&cfg); err != nil {
		return ProcessIdentity{}, err
	}
	startupCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	stage = "intent"
	spawnID, err := freshSpawnID()
	if err != nil {
		return ProcessIdentity{}, err
	}
	identity = ProcessIdentity{
		SpawnID: spawnID, Role: cfg.Role, SubjectID: cfg.SubjectID,
		ManagerBootID: s.state.cfg.ManagerBootID, CgroupPath: "spawn-" + spawnID,
	}
	processRecord := ProcessRecord{
		SchemaVersion: ProcessRecordSchemaVersion, KernelBootID: s.state.kernelBootID,
		SpawnID: spawnID, Role: cfg.Role, SubjectID: cfg.SubjectID,
		ManagerBootID: s.state.cfg.ManagerBootID, CgroupPath: identity.CgroupPath, State: StateIntent,
	}
	stage = "intent"
	s.putRecord(processRecord)
	s.logSpawnFact(diag.EventSpawnIntent, identity, "")
	stage = "cgroup"
	if err := startupCtx.Err(); err != nil {
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	var cgroupFD *os.File
	var st syscall.Stat_t
	if err := syscall.Mkdirat(int(s.state.root.Fd()), identity.CgroupPath, 0o755); err != nil {
		if errors.Is(err, syscall.EEXIST) {
			return partialIdentity(identity), uncertainSpawn(err)
		}
		s.retireEmptySpawn(processRecord)
		return ProcessIdentity{}, fmt.Errorf("create private process cgroup: %w", err)
	}
	cgroupFD, st, err = s.openCgroup(identity.CgroupPath)
	if err != nil {
		return partialIdentity(identity), uncertainSpawn(err)
	}
	defer cgroupFD.Close()
	identity.CgroupDevice, identity.CgroupInode = uint64(st.Dev), st.Ino
	processRecord.CgroupDevice, processRecord.CgroupInode = identity.CgroupDevice, identity.CgroupInode
	processRecord.CgroupIdentity, err = captureCgroupHandle(cgroupFD, s.state.handleKernel)
	if err != nil {
		// No child has been cloned. The intent stays in the in-memory table and
		// the spawn is uncertain; the Manager's end of the incarnation settles
		// it (SettleFailedSpawn), and a Manager restart starts with an empty
		// table. Do not save a partial handle.
		return partialIdentity(identity), uncertainSpawn(fmt.Errorf("encode process cgroup: %w", err))
	}
	if cfg.Role == RoleHost {
		if err := configureHostCgroup(int(cgroupFD.Fd()), s.state.cfg.HostMemoryMaxBytes); err != nil {
			return s.rollbackSpawn(ctx, identity, processRecord, err)
		}
	}
	s.putRecord(processRecord)
	stage = "exec"
	if err := startupCtx.Err(); err != nil {
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	readyRead, readyWrite, err := os.Pipe()
	if err != nil {
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	commitRead, commitWrite, err := os.Pipe()
	if err != nil {
		_ = readyRead.Close()
		_ = readyWrite.Close()
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	configRead, configWrite, err := os.Pipe()
	if err != nil {
		_ = readyRead.Close()
		_ = readyWrite.Close()
		_ = commitRead.Close()
		_ = commitWrite.Close()
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	gateExecutable, err := os.Executable()
	if err != nil {
		_ = readyRead.Close()
		_ = readyWrite.Close()
		_ = commitRead.Close()
		_ = commitWrite.Close()
		_ = configRead.Close()
		_ = configWrite.Close()
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	command := exec.Command(gateExecutable)
	command.Dir = cfg.WorkingDir
	command.Env = []string{gateEnvironment + "=1"}
	command.ExtraFiles = []*os.File{readyWrite, commitRead, configRead}
	if cfg.HostIdentity != nil {
		placeholder, openErr := os.OpenFile(os.DevNull, os.O_RDONLY, 0)
		if openErr != nil {
			_ = readyRead.Close()
			_ = readyWrite.Close()
			_ = commitRead.Close()
			_ = commitWrite.Close()
			_ = configRead.Close()
			_ = configWrite.Close()
			return s.rollbackSpawn(ctx, identity, processRecord, openErr)
		}
		defer placeholder.Close()
		command.ExtraFiles = append(command.ExtraFiles, placeholder, placeholder)
	}
	// stdout stays /dev/null; stderr is the Manager's log file itself.
	if stderr := s.state.cfg.ChildStderr; stderr != nil {
		command.Stderr = stderr
	}
	// The pidfd comes from the clone itself (CLONE_PIDFD), so it names the
	// process clone created even if that process exits and is reaped (and its
	// PID reused) before anything else runs; it is -1 when the kernel gives
	// none. Go keeps its own duplicate for Wait.
	pidfd := -1
	command.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(cgroupFD.Fd()), PidFD: &pidfd}
	if err := command.Start(); err != nil {
		_ = readyRead.Close()
		_ = readyWrite.Close()
		_ = commitRead.Close()
		_ = commitWrite.Close()
		_ = configRead.Close()
		_ = configWrite.Close()
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	leaderPID := command.Process.Pid
	_ = readyWrite.Close()
	_ = commitRead.Close()
	_ = configRead.Close()
	exitLog := &childExitLog{ready: make(chan ProcessIdentity, 1)}
	defer close(exitLog.ready)
	go exitLog.wait(command, s.state.cfg.Diag)
	if pidfd < 0 {
		_ = commitWrite.Close()
		_ = configWrite.Close()
		_ = readyRead.Close()
		identity.PID = leaderPID
		processRecord.PID = leaderPID
		return s.rollbackSpawn(ctx, identity, processRecord, errors.New("the kernel gave no pidfd for the spawned process"))
	}
	startTicks, err := processStartTime(leaderPID)
	if err == nil {
		probe := processRecord
		probe.PID, probe.StartTimeTicks = leaderPID, startTicks
		err = s.verifyProcessMembership(probe)
	}
	if err != nil {
		_ = syscall.Close(pidfd)
		_ = commitWrite.Close()
		_ = configWrite.Close()
		_ = readyRead.Close()
		identity.PID = leaderPID
		processRecord.PID = leaderPID
		return s.rollbackSpawn(ctx, identity, processRecord, err)
	}
	identity.PID, identity.StartTimeTicks = leaderPID, startTicks
	processRecord.PID, processRecord.StartTimeTicks = leaderPID, startTicks
	s.logSpawnFact(diag.EventSpawnStarted, identity, "")
	processRecord.State = StateCommitted
	stage = "commit"
	s.putRecord(processRecord)
	managed := &managedProcess{identity: identity, pidfd: pidfd, exitLog: exitLog}
	s.state.mu.Lock()
	s.state.active[spawnID] = managed
	s.state.mu.Unlock()
	s.logLifecycle(diag.EventSpawnCommitted, identity, nil, false)
	stage = "ready"
	failReady := func(deadlineStage string, cause error) (ProcessIdentity, error) {
		s.logSpawnReadyDeadline(identity, deadlineStage, cause)
		return s.rollbackSpawn(ctx, identity, processRecord, cause)
	}
	gateBytes, marshalErr := json.Marshal(gateConfig{
		Executable: cfg.Executable, Args: cfg.Args, Env: cfg.Env, WorkingDir: cfg.WorkingDir, HostIdentity: cfg.HostIdentity,
	})
	if marshalErr != nil || len(gateBytes) > maxGateConfig {
		if marshalErr == nil {
			marshalErr = errors.New("launch configuration exceeds gate limit")
		}
		_ = commitWrite.Close()
		_ = configWrite.Close()
		_ = readyRead.Close()
		return failReady("prepare", marshalErr)
	}
	if err := writePipeAllContext(startupCtx, configWrite, gateBytes); err != nil {
		_ = commitWrite.Close()
		_ = configWrite.Close()
		_ = readyRead.Close()
		return failReady("prepare", err)
	}
	if err := configWrite.Close(); err != nil {
		_ = commitWrite.Close()
		_ = readyRead.Close()
		return failReady("prepare", err)
	}
	s.logSpawnFact(diag.EventSpawnGate, identity, "config_sent")
	if err := startupCtx.Err(); err != nil {
		_ = commitWrite.Close()
		_ = readyRead.Close()
		return failReady("prepare", err)
	}
	if err := writePipeAll(commitWrite, []byte{commitByte}); err != nil {
		_ = commitWrite.Close()
		_ = readyRead.Close()
		return failReady("prepare", err)
	}
	if err := commitWrite.Close(); err != nil {
		_ = readyRead.Close()
		return failReady("prepare", err)
	}
	s.logSpawnFact(diag.EventSpawnGate, identity, "commit_sent")
	readyCh := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(io.LimitReader(readyRead, 16))
		readyCh <- data
	}()
	var ready []byte
	select {
	case ready = <-readyCh:
	case <-startupCtx.Done():
		_ = readyRead.Close()
		return failReady("ready", startupCtx.Err())
	}
	_ = readyRead.Close()
	if len(ready) == 3 && ready[0] == gateExecFailed {
		errno := syscall.Errno(binary.LittleEndian.Uint16(ready[1:]))
		if errno > 0 && errno <= 4095 {
			stage = "exec"
			return s.rollbackSpawn(ctx, identity, processRecord, fmt.Errorf("execute configured process: %w", errno))
		}
	}
	if len(ready) != 1 || ready[0] != readyByte {
		return failReady("ready", errors.New("child did not send exactly one READY byte"))
	}
	s.logSpawnFact(diag.EventSpawnGate, identity, "ready_received")
	s.state.mu.Lock()
	if current := s.state.active[spawnID]; current != nil {
		current.ready = true
	}
	s.state.mu.Unlock()
	if err := s.CheckLive(startupCtx, identity); err != nil {
		return failReady("live_check", err)
	}
	s.logSpawnFact(diag.EventSpawnReady, identity, "")
	exitLog.ready <- identity
	return identity, nil
}

func (s *Supervisor) validateProcessConfig(cfg *ProcessConfig) error {
	if cfg.HostIdentity != nil && (cfg.Role != RoleHost || !validHostIdentity(cfg.HostIdentity)) {
		return ErrInvalidProcess
	}
	if !cfg.Role.valid() || !subjectIDPattern.MatchString(cfg.SubjectID) ||
		cfg.Executable == "" || cfg.Executable != s.state.cfg.Executables[cfg.Role] || checkExecutable(cfg.Executable) != nil {
		return ErrInvalidProcess
	}
	if !safeAbsoluteDirectory(cfg.WorkingDir) || !pathWithinAny(cfg.WorkingDir, s.state.cfg.WorkingDirectoryRoots[cfg.Role]) {
		return ErrInvalidProcess
	}
	argumentBytes := 0
	for _, argument := range cfg.Args {
		if strings.IndexByte(argument, 0) >= 0 {
			return ErrInvalidProcess
		}
		argumentBytes += len(argument) + 1
	}
	for _, variable := range cfg.Env {
		if strings.IndexByte(variable, 0) >= 0 || !strings.Contains(variable, "=") {
			return ErrInvalidProcess
		}
		argumentBytes += len(variable) + 1
	}
	if argumentBytes > maxGateConfig/2 {
		return ErrInvalidProcess
	}
	return nil
}

func pathWithinAny(path string, roots []string) bool {
	for _, root := range roots {
		rel, err := filepath.Rel(root, path)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return true
		}
	}
	return false
}

func freshSpawnID() (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(nonce[:]), nil
}

func partialIdentity(identity ProcessIdentity) ProcessIdentity {
	return identity
}

func uncertainSpawn(err error) error {
	if err == nil {
		return ErrUncertainSpawn
	}
	return fmt.Errorf("%w: %v", ErrUncertainSpawn, err)
}
