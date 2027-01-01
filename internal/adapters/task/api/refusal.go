package api

import "errors"

// Reasons of a refused Create: a closed vocabulary. A reason travels with its
// stage across the management API (RPCError) and into the task service's
// status for the CRI; nothing else of a refusal does. The fixed message of a
// reason (RefusalMessage) is the only text a client or the CRI is given for
// it: never a path, a socket or slice name, an identifier, a D-Bus or Host
// message or a raw error string.
const (
	ReasonGroupClosed     = "group_closed"
	ReasonMaxTasksPerHost = "max_tasks_per_host"
	ReasonMemoryBudget    = "memory_budget"
	ReasonRSSThreshold    = "rss_threshold"
	ReasonRSSUnavailable  = "rss_unavailable"
	ReasonHostExited      = "host_exited"
	// ReasonHostStartAbandoned: the group's Host start was abandoned and
	// nothing proves why (its waiters all left); the group is not known to be
	// closed.
	ReasonHostStartAbandoned = "host_start_abandoned"
	ReasonManagerNotReady    = "manager_not_ready"
	ReasonProtocolError      = "protocol_error"
	ReasonInternalError      = "internal_error"
	ReasonCleanupUncertain   = "cleanup_uncertain"
	// ReasonTaskIDReclaiming: the owner's earlier Create of the task ID failed
	// and its task is not finalized yet; the Manager does that without another
	// request.
	ReasonTaskIDReclaiming = "task_id_reclaiming"
	// ReasonHandlerNotServed: the Pod's runtime handler is not one this
	// Manager takes (a dedicated Pod at a Manager that starts no dedicated
	// Host, or a shared Pod at one that takes dedicated Pods alone).
	ReasonHandlerNotServed = "handler_not_served"
	// ReasonPodLimitsRequired: a dedicated Pod's limits are not enough for
	// its Host. The numbers travel beside the reason (RPCError.PodLimits).
	ReasonPodLimitsRequired = "pod_limits_required"

	// The Pod's cgroup, from the bootstrap's resolver.
	ReasonPodCgroupInvalid     = "pod_cgroup_invalid"
	ReasonPodCgroupConfig      = "pod_cgroup_config"
	ReasonPodCgroupOutsideRoot = "pod_cgroup_outside_root"
	ReasonPodCgroupInactive    = "pod_cgroup_inactive"
	ReasonPodCgroupIncomplete  = "pod_cgroup_incomplete"
	ReasonPodCgroupUnavailable = "pod_cgroup_unavailable"
)

// Stages of a refused Create, a closed vocabulary like the reasons: the phase
// of the Manager's Create (or of the bootstrap) that decided.
const (
	StageAdmission     = "admission"
	StageReserve       = "reserve"
	StageBeforeHost    = "before_host"
	StagePlacement     = "placement"
	StageBeforePrepare = "before_prepare"
	StagePrepare       = "prepare"
	StageCommit        = "commit"
	StageDispatch      = "dispatch"
	StageCleanup       = "cleanup"
	StageBootstrap     = "bootstrap"
)

type refusalInfo struct {
	// code is the wire code that answers the reason.
	code string
	// message is the fixed public text of the reason.
	message string
}

var refusals = map[string]refusalInfo{
	ReasonGroupClosed:          {CodeUnavailable, "the sharing group is not accepting new tasks right now; a retry can succeed once it reopens"},
	ReasonMaxTasksPerHost:      {CodeMaxTasksPerHost, "sharing group host already holds its maximum task count"},
	ReasonMemoryBudget:         {CodeResourceExhausted, "the sharing group's Host memory budget cannot hold another task"},
	ReasonRSSThreshold:         {CodeRSSAdmissionThreshold, "host RSS is at or above the admission threshold"},
	ReasonRSSUnavailable:       {CodeUnavailable, "the Host's memory use could not be measured in time; a retry can succeed"},
	ReasonHostExited:           {CodeUnavailable, "the task's Host exited during the call; a retry can succeed"},
	ReasonHostStartAbandoned:   {CodeUnavailable, "the sharing group's Host start was abandoned before it finished; a retry can succeed"},
	ReasonManagerNotReady:      {CodeUnavailable, "manager is not ready to admit this operation"},
	ReasonProtocolError:        {CodeProtocol, "manager RPC protocol violation"},
	ReasonInternalError:        {CodeInternal, "manager operation failed"},
	ReasonCleanupUncertain:     {CodeUnavailable, "the failed Create's cleanup is not confirmed yet; the caller can retry"},
	ReasonTaskIDReclaiming:     {CodeUnavailable, "the previous Create of this task ID failed and is still being cleaned up; a retry can succeed"},
	ReasonHandlerNotServed:     {CodeFailedPrecondition, "this Manager does not take Pods of the Pod's runtime handler"},
	ReasonPodLimitsRequired:    {CodeInvalidArgument, "the Pod's limits are not enough for a dedicated Host"},
	ReasonPodCgroupInvalid:     {CodeInvalidArgument, "the Pod's cgroup location is invalid for the configured cgroup driver"},
	ReasonPodCgroupConfig:      {CodeFailedPrecondition, "the Manager's Pod cgroup configuration does not fit this Pod"},
	ReasonPodCgroupOutsideRoot: {CodeFailedPrecondition, "the Pod's cgroup is not below the configured cgroup root"},
	ReasonPodCgroupInactive:    {CodeFailedPrecondition, "the Pod's cgroup or its slice is not active"},
	ReasonPodCgroupIncomplete:  {CodeFailedPrecondition, "the Pod's cgroup has no complete kernel identity"},
	ReasonPodCgroupUnavailable: {CodeUnavailable, "the Pod's cgroup could not be looked up; a retry can succeed"},
}

var refusalStages = map[string]bool{
	StageAdmission: true, StageReserve: true, StageBeforeHost: true, StagePlacement: true, StageBeforePrepare: true,
	StagePrepare: true, StageCommit: true, StageDispatch: true, StageCleanup: true, StageBootstrap: true,
}

// KnownRefusalReason reports whether reason is in the closed vocabulary.
func KnownRefusalReason(reason string) bool {
	_, ok := refusals[reason]
	return ok
}

// KnownRefusalStage reports whether stage is in the closed vocabulary.
func KnownRefusalStage(stage string) bool { return refusalStages[stage] }

// RefusalCode is the wire code that answers a known reason, "" for any other.
func RefusalCode(reason string) string { return refusals[reason].code }

// RefusalMessage is the fixed public text of a known reason, and a fixed
// generic text for any other.
func RefusalMessage(reason string) string {
	if info, ok := refusals[reason]; ok {
		return info.message
	}
	return "the operation was refused"
}

// Refusal is a Create (or bootstrap) refused for a reason of the closed
// vocabulary. Its text is the reason's fixed message; the cause behind it,
// which can hold anything, is reachable through errors.Is and errors.As only
// and is never part of the text nor of what crosses the wire.
type Refusal struct {
	Reason string
	Stage  string
	cause  error
}

// NewRefusal is a Refusal of reason at stage, wrapping cause (may be nil). A
// stage outside the vocabulary is dropped.
func NewRefusal(reason, stage string, cause error) Refusal {
	if !KnownRefusalStage(stage) {
		stage = ""
	}
	return Refusal{Reason: reason, Stage: stage, cause: cause}
}

func (e Refusal) Error() string { return RefusalMessage(e.Reason) }

func (e Refusal) Unwrap() error { return e.cause }

// Is matches another Refusal of the same reason, and the sentinels that
// answered the same refusal before reasons were typed.
func (e Refusal) Is(target error) bool {
	if other, ok := target.(Refusal); ok {
		return other.Reason == e.Reason
	}
	switch e.Reason {
	case ReasonMaxTasksPerHost:
		return target == ErrMaxTasksPerHost || target == ErrResourceExhausted
	case ReasonRSSThreshold:
		return target == ErrRSSAdmissionThreshold || target == ErrResourceExhausted
	case ReasonMemoryBudget:
		return target == ErrResourceExhausted
	case ReasonManagerNotReady:
		return target == ErrManagerNotReady
	case ReasonCleanupUncertain:
		return target == ErrUncertainCleanup
	case ReasonProtocolError:
		return target == ErrProtocol
	case ReasonHandlerNotServed, ReasonPodCgroupConfig, ReasonPodCgroupOutsideRoot, ReasonPodCgroupInactive, ReasonPodCgroupIncomplete:
		return target == ErrFailedPrecondition
	}
	return false
}

// RefusalOf is the reason and stage of the first Refusal in err's chain, as
// the closed vocabulary allows them: an unknown reason is "" and an unknown
// stage is "".
func RefusalOf(err error) (reason, stage string) {
	var refusal Refusal
	if !errors.As(err, &refusal) || !KnownRefusalReason(refusal.Reason) {
		return "", ""
	}
	if !KnownRefusalStage(refusal.Stage) {
		return refusal.Reason, ""
	}
	return refusal.Reason, refusal.Stage
}

func refusalKnown(err error) bool {
	reason, _ := RefusalOf(err)
	return reason != ""
}

// WithRefusalStage is err with the stage given to its Refusal when that has
// none. Any other error, and a Refusal that has a stage, is returned as is.
func WithRefusalStage(err error, stage string) error {
	var refusal Refusal
	if err == nil || !KnownRefusalStage(stage) || !errors.As(err, &refusal) || refusal.Stage != "" || !KnownRefusalReason(refusal.Reason) {
		return err
	}
	return Refusal{Reason: refusal.Reason, Stage: stage, cause: err}
}

// PublicMessage is the text a client or the CRI is given for a Refusal: the
// reason's fixed message and the closed reason and stage. A reason or stage
// outside the vocabulary is left out.
func (e Refusal) PublicMessage() string {
	return PublicRefusalMessage(e.Reason, e.Stage)
}

// PublicRefusalMessage is PublicMessage for a reason and stage.
func PublicRefusalMessage(reason, stage string) string {
	if !KnownRefusalReason(reason) {
		return RefusalMessage("")
	}
	text := RefusalMessage(reason) + " (reason=" + reason
	if KnownRefusalStage(stage) {
		text += ", stage=" + stage
	}
	return text + ")"
}

// refusalFromWire is the Refusal a response error stands for, when its reason
// is known and fits its code; base is the error its code stands for.
func refusalFromWire(remote *RPCError, base error) error {
	info, ok := refusals[remote.Reason]
	if !ok || info.code != remote.Code {
		return base
	}
	if remote.Reason == ReasonPodLimitsRequired && remote.PodLimits != nil {
		base = *remote.PodLimits
	}
	return NewRefusal(remote.Reason, remote.Stage, base)
}
