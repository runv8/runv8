package api

// Transitional adapter-only reads. Unlike runtime Stats, these never sample
// the shared Host. No caller pathname, PID, identity or filename is accepted.
const (
	PodCgroupMetrics  = "metrics"
	PodCgroupLimits   = "limits"
	PodMetricsTypeURL = "io.containerd.cgroups.v2.Metrics"
)

type PodCgroupRequest struct {
	Key       TaskKey `json:"key"`
	Operation string  `json:"operation"`
}

type PodCgroupResult struct {
	Metrics      []byte `json:"metrics,omitempty"`
	TypeURL      string `json:"type_url,omitempty"`
	RefusedField string `json:"refused_field,omitempty"`
}
