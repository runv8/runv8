package manager

import (
	"maps"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/roles/rolerun"
	"github.com/runv8/runv8/internal/adapters/task/api"
)

// RPC conversions preserve the JSON representation of every field they copy;
// apiExit leaves out the Manager's exit message.
func apiGeneration(generation hostproto.Generation) api.Generation {
	return api.Generation{BootID: generation.BootID, OwnerSession: generation.OwnerSession, CreateSequence: generation.CreateSequence}
}

func generationFromAPI(generation api.Generation) hostproto.Generation {
	return hostproto.Generation{BootID: generation.BootID, OwnerSession: generation.OwnerSession, CreateSequence: generation.CreateSequence}
}

func apiTaskKey(key hostproto.TaskKey) api.TaskKey {
	return api.TaskKey{TaskID: key.TaskID, Generation: apiGeneration(key.Generation)}
}

func taskKeyFromAPI(key api.TaskKey) hostproto.TaskKey {
	return hostproto.TaskKey{TaskID: key.TaskID, Generation: generationFromAPI(key.Generation)}
}

func apiRunIdentity(identity rolerun.Identity) api.RunIdentity {
	return api.RunIdentity{RunID: identity.RunID, Role: api.Role(identity.Role), SubjectID: identity.SubjectID, ManagerBootID: identity.ManagerBootID}
}

func runIdentityFromAPI(identity api.RunIdentity) rolerun.Identity {
	return rolerun.Identity{RunID: identity.RunID, Role: rolerun.Role(identity.Role), SubjectID: identity.SubjectID, ManagerBootID: identity.ManagerBootID}
}

func apiExit(exit Exit) api.Exit {
	out := api.Exit{Code: exit.Code, ExitedAt: exit.ExitedAt, Confirmed: exit.Confirmed}
	if exit.LogSeq != nil {
		last := *exit.LogSeq
		out.LogSeq = &last
	}
	return out
}

func apiSnapshot(snapshot Snapshot) api.Snapshot {
	out := api.Snapshot{
		Key: apiTaskKey(snapshot.Key), State: api.State(snapshot.State), TaskKind: api.TaskKind(snapshot.TaskKind),
		BundleDir: snapshot.BundleDir, AnnotationFamily: snapshot.AnnotationFamily, Stdout: snapshot.Stdout, Stderr: snapshot.Stderr, Terminal: snapshot.Terminal,
		TaskPID: snapshot.TaskPID, HostID: snapshot.HostID, HostPID: snapshot.HostPID, WorkerID: snapshot.WorkerID,
	}
	if snapshot.Exit != nil {
		exit := apiExit(*snapshot.Exit)
		out.Exit = &exit
	}
	return out
}

func apiOwnerRegistration(owner Owner) api.OwnerRegistration {
	return api.OwnerRegistration{Session: owner.Session, BootID: owner.BootID, SandboxID: owner.SandboxID}
}

func apiBootstrapEnsureTaskServiceResponse(response BootstrapEnsureTaskServiceResponse) api.BootstrapEnsureTaskServiceResponse {
	return api.BootstrapEnsureTaskServiceResponse{Address: response.Address, LogLevel: response.LogLevel}
}

func apiTaskServiceSocketRecord(record TaskServiceSocketRecord) api.TaskServiceSocketRecord {
	return api.TaskServiceSocketRecord{
		Identity: apiRunIdentity(record.Identity), Address: record.Address, Device: record.Device, Inode: record.Inode,
		Retiring: record.Retiring, ManagerRetires: record.ManagerRetires, DeadlineUnixNanos: record.DeadlineUnixNanos, Deadline: record.Deadline,
	}
}

func createRequestFromAPI(request api.CreateRequest) CreateRequest {
	return CreateRequest{
		OwnerSession: request.OwnerSession, CreateSequence: request.CreateSequence, TaskID: request.TaskID, SandboxID: request.SandboxID,
		BundleDir: request.BundleDir, TaskKind: TaskKind(request.TaskKind), BundleDigest: request.BundleDigest, CodeUTF8: request.CodeUTF8,
		Env:       maps.Clone(request.Env),
		Bindings:  request.Bindings.Clone(),
		HeapBytes: request.HeapBytes, SharingGroup: request.SharingGroup, Stdout: request.Stdout, Stderr: request.Stderr, Terminal: request.Terminal,
		BundleIdentity: cloneBundleIdentity(request.BundleIdentity), AnnotationFamily: request.AnnotationFamily,
	}
}

func stopTaskRequestFromAPI(request api.StopTaskRequest) StopTaskRequest {
	return StopTaskRequest{Key: taskKeyFromAPI(request.Key), Signal: request.Signal, DeadlineUnixMS: request.DeadlineUnixMS}
}

func taskKeyRequestFromAPI(request api.TaskKeyRequest) TaskKeyRequest {
	return TaskKeyRequest{Key: taskKeyFromAPI(request.Key)}
}

func bootstrapEnsureTaskServiceRequestFromAPI(request api.BootstrapEnsureTaskServiceRequest) BootstrapEnsureTaskServiceRequest {
	return BootstrapEnsureTaskServiceRequest{SandboxID: request.SandboxID, BundleDir: request.BundleDir, LogLevel: request.LogLevel, RuntimeHandler: request.RuntimeHandler}
}

func publishTaskServiceSocketRequestFromAPI(request api.PublishTaskServiceSocketRequest) PublishTaskServiceSocketRequest {
	return PublishTaskServiceSocketRequest{Address: request.Address, Device: request.Device, Inode: request.Inode}
}

func clearTaskServiceSocketRequestFromAPI(request api.ClearTaskServiceSocketRequest) ClearTaskServiceSocketRequest {
	return ClearTaskServiceSocketRequest{ExpectedIdentity: runIdentityFromAPI(request.ExpectedIdentity), Device: request.Device, Inode: request.Inode}
}
