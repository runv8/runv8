package taskservice

import (
	"context"
	"math"

	stats "github.com/containerd/cgroups/v3/cgroup2/stats"
	task "github.com/containerd/containerd/api/runtime/task/v2"
	"github.com/runv8/runv8/internal/adapters/logs/diag"
	bundle "github.com/runv8/runv8/internal/adapters/oci"
	"github.com/runv8/runv8/internal/adapters/task/api"
	rpccode "google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
)

type PodCgroupClient interface {
	ReadPodCgroup(context.Context, api.TaskKey, string) (api.PodCgroupResult, error)
}

const linuxResourcesTypeURL = "types.containerd.io/opencontainers/runtime-spec/1/LinuxResources"

func (s *Service) Stats(ctx context.Context, request *task.StatsRequest) (response *task.StatsResponse, answerErr error) {
	if s.diag != nil {
		s.statsMu.Lock()
		counting := !s.statsClosed
		if counting {
			s.statsActive++
		}
		s.statsMu.Unlock()
		defer func() {
			// A panic before the handler returns leaves both results unset.
			completed := response != nil || answerErr != nil
			code := status.Code(answerErr)
			if counting {
				s.statsMu.Lock()
				if completed {
					bucket := code
					if bucket > codes.Unauthenticated {
						bucket = codes.Unknown
					}
					s.statsAnswers[bucket]++
				}
				s.statsActive--
				s.statsMu.Unlock()
			}
			if !completed || !s.diag.Debug() {
				return
			}
			r := diag.New(diag.LevelDebug, diag.EventRPCDone)
			r.Op, r.Result = "Stats", diag.ResultOK
			if answerErr != nil {
				r.Result = diag.ResultRefused
			}
			r.Set(diag.IDSandbox, s.sandboxID).Set(diag.IDTask, request.GetID())
			r.Str(diag.FieldCode, rpccode.Code(code).String())
			s.diag.Emit(r)
		}()
	}
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "missing stats request")
	}
	snapshot, err := s.lookup(ctx, request.ID)
	if err != nil {
		return nil, serviceError(err)
	}
	if snapshot.TaskKind == api.TaskApp {
		if snapshot.State != api.StateRunning && snapshot.State != api.StateStopping {
			return nil, status.Error(codes.FailedPrecondition, "task is not eligible for stats")
		}
		measured, err := s.manager.Stats(ctx, snapshot.Key)
		if err != nil {
			return nil, serviceError(err)
		}
		value, err := proto.Marshal(appMetrics(measured))
		if err != nil {
			return nil, internalStatus()
		}
		return &task.StatsResponse{Stats: &anypb.Any{TypeUrl: api.PodMetricsTypeURL, Value: value}}, nil
	}
	if snapshot.TaskKind != api.TaskInfra {
		return nil, status.Error(codes.FailedPrecondition, "task kind is not eligible for cgroup statistics")
	}
	result, err := s.manager.ReadPodCgroup(ctx, snapshot.Key, api.PodCgroupMetrics)
	if err != nil {
		return nil, serviceError(err)
	}
	var metrics stats.Metrics
	if result.TypeURL != api.PodMetricsTypeURL || result.RefusedField != "" || len(result.Metrics) == 0 || proto.Unmarshal(result.Metrics, &metrics) != nil ||
		metrics.CPU == nil || metrics.Memory == nil || metrics.Pids == nil || metrics.Io == nil || metrics.Rdma == nil {
		return nil, status.Error(codes.Unavailable, "sandbox cgroup statistics are incomplete")
	}
	return &task.StatsResponse{Stats: &anypb.Any{TypeUrl: result.TypeURL, Value: result.Metrics}}, nil
}

// appMetrics is an app container's isolate as the cgroup v2 statistics of a
// container, the only form containerd takes for a task's usage. A container
// of runv8 has no cgroup of its own: its module runs in a Host that serves
// other Pods' modules too, so the figures are the isolate's.
//
//   - CPU usage is the CPU time of the Host's worker thread while it ran the
//     module (Initialize and each Invoke), not the time those calls took.
//   - Memory usage is the V8 heap in use plus the memory held outside it
//     (buffers, which no limit holds), as measured. The limit is the heap
//     limit while usage is within it. Past it, or with no limit, the limit is
//     reported as none (the largest value), which containerd reads as no
//     limit and turns into available 0: usage is never cut to the limit, and
//     what containerd computes (available is limit less working set) never
//     goes below zero.
//   - Nothing else of the Host's, such as its process memory, is any one
//     container's and none of it is added.
//   - An isolate holds no process, so the process figures are there and zero:
//     CRI-O's VM runtime type reads them without looking whether they are there,
//     and ends on their absence.
func appMetrics(measured api.AppStats) *stats.Metrics {
	limit := measured.HeapLimitBytes
	usage := measured.HeapUsedBytes + measured.ExternalBytes
	if usage < measured.HeapUsedBytes {
		usage = math.MaxUint64
	}
	if limit == 0 || usage > limit {
		// containerd reads a limit above 2^62 as none, and then reports no
		// memory available.
		limit = math.MaxUint64
	}
	return &stats.Metrics{
		Pids:   &stats.PidsStat{},
		CPU:    &stats.CPUStat{UsageUsec: measured.CPUNS / 1000},
		Memory: &stats.MemoryStat{Usage: usage, UsageLimit: limit, Anon: usage},
	}
}

func (s *Service) Update(ctx context.Context, request *task.UpdateTaskRequest) (*emptypb.Empty, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "missing update request")
	}
	snapshot, err := s.lookup(ctx, request.ID)
	if err != nil {
		return nil, serviceError(err)
	}
	if len(request.Annotations) != 0 {
		return nil, status.Error(codes.FailedPrecondition, "annotations refused")
	}
	if request.Resources != nil {
		if request.Resources.TypeUrl != linuxResourcesTypeURL {
			return nil, status.Error(codes.FailedPrecondition, "linux.resources refused")
		}
		if err := bundle.ValidateResources(request.Resources.Value); err != nil {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
	}
	if snapshot.TaskKind == api.TaskInfra {
		result, err := s.manager.ReadPodCgroup(ctx, snapshot.Key, api.PodCgroupLimits)
		if err != nil {
			return nil, serviceError(err)
		}
		if len(result.Metrics) != 0 || result.TypeURL != "" {
			return nil, status.Error(codes.Unavailable, "invalid Pod limit response")
		}
		switch result.RefusedField {
		case "":
		case "memory.max", "memory.high", "cpu.max", "cpuset.cpus":
			return nil, status.Error(codes.FailedPrecondition, result.RefusedField+" refused")
		default:
			return nil, status.Error(codes.Unavailable, "invalid Pod limit response")
		}
	} else if snapshot.TaskKind != api.TaskApp {
		return nil, status.Error(codes.FailedPrecondition, "task kind cannot be updated")
	}
	return &emptypb.Empty{}, nil
}
