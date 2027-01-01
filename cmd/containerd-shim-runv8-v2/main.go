package main

import (
	"context"
	"errors"
	"fmt"
	"google.golang.org/protobuf/proto"
	"io"
	"os"
	"strings"

	"github.com/runv8/runv8/internal/diag"
	"github.com/runv8/runv8/internal/diaglog"
	"github.com/runv8/runv8/internal/taskservice"
	"github.com/runv8/runv8/internal/version"
)

func main() {
	diaglog.CatchSIGPIPE()
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run is the launcher that containerd executes: `start` prints the address of
// the sandbox's TaskService, `delete` answers a protobuf DeleteResponse. Its
// diagnostics are log records, never an error's text:
//   - both pinned CRIs read `start` with CombinedOutput, so on success the
//     launcher's stdout is only the address and its stderr stays empty; its
//     records go to the bundle's log FIFO, without a stderr fallback;
//   - on a refusal or failure, one launcher.start or launcher.delete record goes to stderr, where
//     it becomes the CRI's error text.
func run(args []string, stdout, stderr io.Writer) int {
	// CRI-O asks a runtime handler's binary for its version when it starts.
	if len(args) == 1 && (args[0] == "--version" || args[0] == "-v") {
		if _, err := fmt.Fprintf(stdout, "containerd-shim-runv8-v2 %s\n", version.Build()); err != nil {
			return 1
		}
		return 0
	}
	// containerd 2 asks for it when it creates a container.
	if len(args) == 1 && args[0] == "-info" {
		if err := writeRuntimeInfo(stdout); err != nil {
			return 1
		}
		return 0
	}
	if len(args) > 0 && strings.HasPrefix(args[0], "--") {
		launchFailed(stderr, taskservice.LaunchResult{}, &taskservice.LaunchError{Reason: "invalid_argument", Option: "invalid", Err: errors.New("unknown internal launcher mode")})
		return 1
	}
	bundleDir, err := os.Getwd()
	if err != nil {
		failure := &taskservice.LaunchError{Reason: "bundle_invalid", Err: err}
		if len(args) > 0 && args[len(args)-1] == "delete" {
			launchDeleteFailed(stderr, failure)
		} else {
			launchFailed(stderr, taskservice.LaunchResult{}, failure)
		}
		return 1
	}
	if len(args) > 0 && args[len(args)-1] == "delete" {
		response, err := taskservice.DeleteLaunch(context.Background(), args, bundleDir)
		if err != nil {
			launchDeleteFailed(stderr, err)
			return 1
		}
		data, err := proto.Marshal(response)
		if err != nil {
			launchDeleteFailed(stderr, err)
			return 1
		}
		n, err := stdout.Write(data)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		if err != nil {
			launchDeleteFailed(stderr, err)
			return 1
		}
		return 0
	}
	result, err := taskservice.BootstrapLaunch(context.Background(), args, bundleDir)
	if err != nil {
		launchFailed(stderr, result, err)
		return 1
	}
	if _, err := io.WriteString(stdout, result.Address); err != nil {
		launchFailed(stderr, result, &taskservice.LaunchError{Reason: "publish_failed", Err: err})
		return 1
	}
	launchSucceeded(bundleDir, result)
	return 0
}

func launchSucceeded(bundleDir string, result taskservice.LaunchResult) {
	sink := taskservice.OpenLaunchLogSink(bundleDir)
	defer sink.Close()
	writer := diaglog.New(diaglog.Config{Component: diag.ComponentLauncher, Sink: sink, Debug: result.Debug, Rates: diaglog.ChildRates})
	for _, stage := range result.Stages {
		r := diag.New(diag.LevelDebug, diag.EventLauncherStage)
		r.Op = "bootstrap"
		r.Set(diag.IDTask, result.TaskID).Set(diag.IDSandbox, result.SandboxID)
		r.Str(diag.FieldStage, stage.Name).Dur(stage.Duration)
		writer.Emit(r)
	}
	requested := ""
	if result.Debug {
		requested = "debug"
	}
	if result.ServedLevel != requested {
		r := diag.New(diag.LevelInfo, diag.EventLauncherLevelKept)
		r.Op = "bootstrap"
		r.Set(diag.IDTask, result.TaskID).Set(diag.IDSandbox, result.SandboxID)
		level := "INFO"
		if result.ServedLevel == "debug" {
			level = "DEBUG"
		}
		r.Str(diag.FieldLevel, level)
		writer.Emit(r)
	}
	r := diag.New(diag.LevelInfo, diag.EventLauncherStart)
	r.Op, r.Result = "start", diag.ResultOK
	r.Set(diag.IDTask, result.TaskID).Set(diag.IDSandbox, result.SandboxID)
	writer.Emit(r)
	writer.Close(diaglog.CloseBound)
}

func launchFailed(stderr io.Writer, result taskservice.LaunchResult, err error) {
	r := diag.New(diag.LevelError, diag.EventLauncherStart)
	r.Op = "start"
	r.Set(diag.IDTask, result.TaskID).Set(diag.IDSandbox, result.SandboxID)
	emitLaunchFailure(stderr, r, err)
}

func launchDeleteFailed(stderr io.Writer, err error) {
	r := diag.New(diag.LevelError, diag.EventLauncherDelete)
	r.Op = "delete"
	emitLaunchFailure(stderr, r, err)
}

func emitLaunchFailure(stderr io.Writer, r diag.Record, err error) {
	writer := diaglog.New(diaglog.Config{Component: diag.ComponentLauncher, Sink: stderr, Rates: diaglog.ChildRates})
	r.Result, r.Reason, r.Scope, r.Next = diag.ResultFailed, "invalid_argument", diag.ScopeSandbox, diag.NextOperator
	var launch *taskservice.LaunchError
	if errors.As(err, &launch) {
		r.Reason = launch.Reason
		if launch.Option != "" {
			r.Str(diag.FieldOption, launch.Option)
		}
		if launch.Code != "" {
			r.Str(diag.FieldCode, launch.Code)
		}
		if launch.Stage != "" {
			r.Str(diag.FieldStage, launch.Stage)
		}
		switch launch.Reason {
		case "invalid_argument", "unsupported_option", "duplicate_option", "missing_option", "bootstrap_refused", "delete_refused",
			"pod_limits_declared", "pod_limits_required", "pod_limits_unknown":
			r.Level, r.Result = diag.LevelWarn, diag.ResultRefused
		default:
			// A reason the Manager named is a refusal too.
			if launch.Refusal {
				r.Level, r.Result = diag.LevelWarn, diag.ResultRefused
			}
		}
	}
	r.PodLimits(err)
	classification := diag.Classify(err)
	if launch != nil && (launch.Reason == "pod_limits_declared" || launch.Reason == "pod_limits_required") {
		classification.Class, classification.Type = diag.ClassUnsupported, ""
	}
	if field, ok := taskservice.StartupProfileRefusalField(err); ok {
		r.Level, r.Result = diag.LevelWarn, diag.ResultRefused
		r.ProfileRefusal(field)
		if classification.Class == diag.ClassUnclassified {
			classification.Class, classification.Type = diag.ClassUnsupported, ""
		}
	}
	classification.Apply(&r)
	writer.Emit(r)
	writer.Flush(diaglog.CloseBound)
}
