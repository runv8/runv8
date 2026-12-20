package podcgroup

// Reasons of a refused Pod cgroup lookup: a closed set. Their values are the
// management API's reasons of the same names (api.ReasonPodCgroup*), so the
// bootstrap passes a Failure on as that refusal without reading the error
// behind it.
const (
	// ReasonInvalid: the bundle's cgroup input is missing, malformed, or names
	// two different Pods.
	ReasonInvalid = "pod_cgroup_invalid"
	// ReasonConfig: the Manager's own cgroup configuration does not fit.
	ReasonConfig = "pod_cgroup_config"
	// ReasonOutsideRoot: the Pod's cgroup is not below the configured root.
	ReasonOutsideRoot = "pod_cgroup_outside_root"
	// ReasonInactive: the Pod's slice is not loaded and active.
	ReasonInactive = "pod_cgroup_inactive"
	// ReasonIncomplete: the Pod's cgroup has no complete kernel identity.
	ReasonIncomplete = "pod_cgroup_incomplete"
	// ReasonUnavailable: a lookup or an inspection failed; a retry can succeed.
	ReasonUnavailable = "pod_cgroup_unavailable"
)

// Failure is a refused Pod cgroup lookup with its closed reason. Its text is
// the reason; the cause behind it (a path, a slice name, a systemd error) is
// reachable through errors.Is and errors.As only, for the operator's own
// records, and is never part of what an answer or the CRI is given.
type Failure struct {
	Reason string
	cause  error
}

func (e *Failure) Error() string { return "Pod cgroup refused: " + e.Reason }

func (e *Failure) Unwrap() error { return e.cause }

func refuse(reason string, cause error) error { return &Failure{Reason: reason, cause: cause} }
