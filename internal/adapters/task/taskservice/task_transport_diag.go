package taskservice

import (
	"context"
	"io"
	"net"

	"github.com/containerd/log"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	"github.com/sirupsen/logrus"
)

// ttrpc logs transport failures through containerd/log's context logger.
// Keep them on the Service's bounded writer, without changing the global
// logger or serializing the library's free-text message and fields.
func taskServiceLogContext(ctx context.Context, service *Service) context.Context {
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	logger.SetFormatter(taskServiceLogFormatter{service: service})
	return log.WithLogger(ctx, logrus.NewEntry(logger))
}

type taskServiceLogFormatter struct{ service *Service }

func (f taskServiceLogFormatter) Format(entry *logrus.Entry) ([]byte, error) {
	r := diag.New(diag.LevelError, diag.EventRPCInternal)
	r.Reason, r.Result, r.Scope, r.Next = "serve", diag.ResultFailed, diag.ScopeProcess, diag.NextUnknownOutcome
	if entry.Message == "failed sending message on channel" {
		r.Event, r.Level, r.Op = diag.EventRPCWriteFailed, diag.LevelWarn, "write"
	}
	err, _ := entry.Data[logrus.ErrorKey].(error)
	diag.Classify(err, diag.Sentinel{Err: net.ErrClosed, Class: diag.ClassCanceled}).Apply(&r)
	r.Set(diag.IDSandbox, f.service.sandboxID)
	f.service.diag.Emit(r)
	return nil, nil
}
