//go:build linux && amd64

package main

import (
	"errors"
	"os"
	"strings"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/manager"
	"github.com/runv8/runv8/internal/supervisor"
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
}

// open creates the writer. A refused --log option fails the start; an I/O
// failure of its first open falls back to stderr with an ERROR record.
func (l *managerLog) open(options managerOptions) error {
	l.file = os.Stderr
	dest := "stderr"
	var fallback error
	if options.logPath != "" {
		open := openLogFile
		if options.gateway {
			open = openGatewayLogFile
		}
		file, err := open(options.logPath)
		switch {
		case err == nil:
			l.file, dest = file, "file"
		case errors.Is(err, errLogOptionRefused):
			l.stage = "log_open"
			return err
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

// socketPathWarning is the warning of a runtime directory too long for the task
// service socket of a sandbox whose ID has 64 bytes, as containerd's do. It
// refuses nothing: a shorter ID fits.
func socketPathWarning(runtimeDir string) (diag.Record, bool) {
	if len(api.TaskServiceSocketPath(runtimeDir, strings.Repeat("a", 64))) <= api.TaskServiceSocketPathMaxBytes {
		return diag.Record{}, false
	}
	r := diag.New(diag.LevelWarn, diag.EventManagerSocketPathTooLong)
	r.Op, r.Result, r.Scope, r.Next = "start", diag.ResultOK, diag.ScopeProcess, diag.NextOperator
	r.Str(diag.FieldOption, "--runtime-dir").Str(diag.FieldResource, "task_service_socket").
		Int(diag.FieldLimit, api.TaskServiceSocketPathMaxBytes)
	return r, true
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
	r.Str(diag.FieldMode, "service")
	l.writer.Emit(r)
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
	{Err: errInvalidPolicy, Class: diag.ClassInvalidConfig},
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
