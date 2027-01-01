//go:build linux && amd64

package wiring

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"

	"github.com/runv8/runv8/internal/adapters/linux/process/supervisor"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
	"github.com/runv8/runv8/internal/adapters/roles/manager"
)

// managerLog owns the Manager's log writer and its destination :
// stderr, or the --log file. The same *os.File is
// the supervisor's children's stderr.
type managerLog struct {
	writer *diaglog.Writer
	file   *os.File
	// stage names the start step in progress; a start failure is written
	// with it as its reason, never with the error's text.
	stage          string
	readyPublished bool
	// What settings noted for the ready record: the SHA-256 of the content of
	// the config file or of its copy, the values not at their defaults, and the
	// memory of each shared Host, 0 where this Manager starts none.
	configSHA256, configChanged string
	hostMemory                  uint64
}

// settings notes what the Manager runs with, once that is settled: a Gateway's
// comes from a copy that it reads only after its start record.
func (l *managerLog) settings(options managerOptions) {
	sum := sha256.Sum256(options.configContent)
	l.configSHA256, l.configChanged = hex.EncodeToString(sum[:]), changedSettings(options)
	if !options.placement && !options.dedicated {
		l.hostMemory = options.hostMemoryMaxBytes
	}
}

// open creates the writer. A refused --log option fails the start, and so does
// the end of ctx; an I/O failure of its first open falls back to stderr with an
// ERROR record.
func (l *managerLog) open(ctx context.Context, options managerOptions) error {
	l.file = os.Stderr
	dest := "stderr"
	var fallback error
	if options.logPath != "" {
		file, err := openLogFile(ctx, options)
		ended := checkManagerContext(ctx)
		switch {
		case errors.Is(err, errLogOptionRefused):
			l.stage = "log_open"
			return err
		case ended != nil:
			if file != nil {
				_ = file.Close()
			}
			l.stage = "log_open"
			return ended
		case err == nil:
			l.file, dest = file, "file"
		default:
			fallback = err
		}
	}
	l.writer = diaglog.New(diaglog.Config{Component: diag.ComponentManager, Sink: l.file, Debug: options.debug,
		Rates: diaglog.ManagerRates})
	start := diag.New(diag.LevelInfo, diag.EventManagerStart)
	level := "INFO"
	if options.debug {
		level = "DEBUG"
	}
	start.Op, start.Result = "start", diag.ResultOK
	start.Str(diag.FieldLevel, level).Str(diag.FieldDest, dest).Int(diag.FieldWorkers, int64(options.workerCount))
	l.writer.Emit(start)
	if fallback != nil {
		r := diag.New(diag.LevelError, diag.EventManagerLogFallback)
		r.Op, r.Result, r.Reason, r.Scope, r.Next = "start", diag.ResultFailed, "log_open", diag.ScopeProcess, diag.NextOperator
		if errno := logOpenErrno(fallback); errno != 0 {
			r.Str(diag.FieldErrno, diag.ErrnoName(errno))
		}
		l.writer.Emit(r)
	}
	return nil
}

// dedicatedIDsUnused says, once at a start, that the UID:GID of
// --dedicated-host-user names no user.
func (l *managerLog) dedicatedIDsUnused() {
	r := diag.New(diag.LevelWarn, diag.EventManagerOptionValueUnused)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = "start", diag.ResultOK, "dynamic_user", diag.ScopeProcess, diag.NextOperator
	r.Str(diag.FieldOption, "--dedicated-host-user")
	l.writer.Emit(r)
}

func (l *managerLog) stopEnd() {
	r := diag.New(diag.LevelInfo, diag.EventManagerStopEnd)
	r.Op, r.Result = "stop", diag.ResultOK
	l.writer.Emit(r)
}

func (l *managerLog) ready() {
	l.readyPublished = true
	r := diag.New(diag.LevelInfo, diag.EventManagerReady)
	r.Op, r.Result = "ready", diag.ResultOK
	r.Str(diag.FieldMode, "service").Str(diag.FieldConfigSHA256, l.configSHA256)
	if l.configChanged != "" {
		r.Str(diag.FieldConfigChanged, l.configChanged)
	}
	if l.hostMemory != 0 {
		r.Int(diag.FieldHostMemory, int64(l.hostMemory))
	}
	l.writer.Emit(r)
}

// commonRuntimeDirRefused fails the start on the lock of the common runtime directory. The start-failure
// record carries no error text, so what to do is also written to stderr.
func commonRuntimeDirRefused(err error) error {
	fmt.Fprintf(os.Stderr, "runv8-manager: %v\n", err)
	return err
}

// Early startup failures and the final exit share the same stderr writer.
func (l *managerLog) ensureWriter() {
	if l.writer == nil {
		l.writer = diaglog.New(diaglog.Config{Component: diag.ComponentManager, Sink: os.Stderr, Rates: diaglog.ManagerRates})
	}
}

// Record the startup error before cleanup can add an independent error.
func (l *managerLog) startupFailed(err error) {
	if err == nil || l.readyPublished {
		return
	}
	l.ensureWriter()
	r := diag.New(diag.LevelError, diag.EventManagerStart)
	r.Op, r.Result, r.Reason, r.Scope, r.Next = "start", diag.ResultFailed, l.stage, diag.ScopeProcess, diag.NextOperator
	var option *managerOptionError
	if errors.As(err, &option) {
		r.Str(diag.FieldOption, option.option)
	} else if l.stage == "log_open" && errors.Is(err, errLogOptionRefused) {
		r.Str(diag.FieldOption, "--log")
	}
	if errors.Is(err, errRuntimeDirTooLong) {
		r.Int(diag.FieldLimit, int64(maxRuntimeDirBytes))
	}
	var tooSmall *manager.HostMemoryTooSmallError
	if errors.As(err, &tooSmall) {
		r.Int(diag.FieldLimit, int64(tooSmall.Least))
	}
	if l.stage == "supervisor_init" && errors.Is(err, supervisor.ErrCgroupProbeCreate) {
		r.Str(diag.FieldStage, "write").Str(diag.FieldResource, "runtime_cgroup")
	}
	diag.Classify(err, managerSentinels...).Apply(&r)
	l.writer.Emit(r)
}

// managerSentinels are the runtime's own sentinels for error classes.
var managerSentinels = []diag.Sentinel{
	{Err: supervisor.ErrCorrupt, Class: diag.ClassCorrupt},
	{Err: supervisor.ErrNotFound, Class: diag.ClassNotFound},
	{Err: supervisor.ErrInvalidConfig, Class: diag.ClassInvalidConfig},
	{Err: supervisor.ErrIdentityMismatch, Class: diag.ClassIdentityMismatch},
	{Err: supervisor.ErrUnsupported, Class: diag.ClassUnsupported},
	{Err: supervisor.ErrExitUnproven, Class: diag.ClassExitUnproven},
	{Err: errLogOptionRefused, Class: diag.ClassInvalidConfig},
	{Err: errNoLongerSupported, Class: diag.ClassUnsupported},
	{Err: errRuntimeDirTooLong, Class: diag.ClassInvalidConfig},
	{Err: errReservedName, Class: diag.ClassInvalidConfig},
	{Err: errDynamicHostUser, Class: diag.ClassInvalidConfig},
	{Err: errPlacementHostMemory, Class: diag.ClassUnsupported},
	{Err: errInvalidPolicy, Class: diag.ClassInvalidConfig},
	{Err: errInvalidConfigFile, Class: diag.ClassInvalidConfig},
	{Err: manager.ErrInvalidConfig, Class: diag.ClassInvalidConfig},
}

// exit writes manager.exit and flushes the writer within its bound. A failure
// before the writer exists is written by a writer on stderr made for it.
func (l *managerLog) exit(err error) {
	l.ensureWriter()
	r := diag.New(diag.LevelInfo, diag.EventManagerExit)
	r.Op, r.Result = "stop", diag.ResultOK
	if err != nil {
		r.Level, r.Result, r.Reason, r.Scope, r.Next = diag.LevelError, diag.ResultFailed, l.stage, diag.ScopeProcess, diag.NextOperator
		diag.Classify(err, managerSentinels...).Apply(&r)
	}
	l.writer.Emit(r)
	if err != nil {
		l.writer.Flush(diaglog.CloseBound)
		return
	}
	l.writer.Close(diaglog.CloseBound)
}
