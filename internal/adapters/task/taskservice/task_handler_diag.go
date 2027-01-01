package taskservice

import (
	"context"
	"strings"
	"time"

	taskapi "github.com/containerd/containerd/api/runtime/task/v2"
	"github.com/containerd/ttrpc"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type taskHandlerKey struct{}

// Copy only the observation to work whose cancellation belongs to a different
// lifetime, such as a shared Wait or an AbortCreate after caller cancellation.
func withTaskHandler(lifetime, caller context.Context) context.Context {
	if caller == nil {
		return lifetime
	}
	if record, ok := caller.Value(taskHandlerKey{}).(*diag.Record); ok {
		return context.WithValue(lifetime, taskHandlerKey{}, record)
	}
	return lifetime
}

func (s *Service) observeTaskHandler(ctx context.Context, unmarshal ttrpc.Unmarshaler, info *ttrpc.UnaryServerInfo, handler ttrpc.Method) (any, error) {
	method, ok := strings.CutPrefix(info.FullMethod, "/containerd.task.v2.Task/")
	if !ok || s.diag == nil {
		return handler(ctx, unmarshal)
	}
	level := diag.LevelDebug
	switch method {
	case "Create", "Start", "Kill", "Delete", "Shutdown":
		level = diag.LevelInfo
	}
	debug := s.diag.Debug()
	if level == diag.LevelDebug && !debug {
		return handler(ctx, unmarshal)
	}
	base := diag.New(diag.LevelDebug, diag.EventTaskServiceHandler)
	base.Set(diag.IDSandbox, s.sandboxID).SetNum(diag.NumHandlerSeq, s.handlerSequence.Add(1))
	base.Str(diag.FieldMethod, method)
	if debug {
		ctx = context.WithValue(ctx, taskHandlerKey{}, &base)
	}
	start := time.Now()
	response, err := handler(ctx, func(request any) error {
		if err := unmarshal(request); err != nil {
			return err
		}
		// Generated dispatch unmarshals before invoking the service. From
		// that point the record carried in its context is immutable.
		if id, ok := request.(interface{ GetID() string }); ok {
			base.Set(diag.IDTask, id.GetID())
		}
		if kill, ok := request.(*taskapi.KillRequest); ok && kill.GetSignal() == 0 {
			level = diag.LevelDebug
		}
		if debug {
			r := base
			r.Str(diag.FieldStage, "handler_started")
			s.diag.Emit(r)
		}
		return nil
	})
	code := status.Code(err)
	if code == codes.Unimplemented {
		level = diag.LevelDebug
	}
	r := base
	r.Level = level
	r.Str(diag.FieldStage, "handler_done")
	r.Result = diag.ResultOK
	if err != nil {
		r.Result = diag.ResultRefused
	}
	r.Dur(time.Since(start)).Str(diag.FieldCode, code.String())
	s.diag.Emit(r)
	return response, err
}
