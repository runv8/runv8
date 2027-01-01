package api

import (
	"encoding/json"

	bundle "github.com/runv8/runv8/internal/adapters/oci"
)

// ProtocolVersion is the only management API version accepted today. Version
// 2 is the frame without lanes: a length and one envelope.
const ProtocolVersion uint16 = 2

// MessageKind is the envelope kind.
type MessageKind string

const (
	MessageRequest  MessageKind = "request"
	MessageResponse MessageKind = "response"
)

// Message is the JSON envelope of every management API frame body. Field
// order, tags and omitempty are part of the wire contract.
type Message struct {
	Version   uint16          `json:"version"`
	Kind      MessageKind     `json:"kind"`
	RequestID string          `json:"request_id,omitempty"`
	Method    string          `json:"method,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *RPCError       `json:"error,omitempty"`
}

// RPCError is the error member of a response envelope. Reason and Stage are
// a refusal's closed reason and stage (refusal.go), and are present only for
// a refusal. The decoder refuses unknown fields, so a receiver that does not
// know them rejects the whole response: both ends are updated together. A
// receiver that knows them checks them against its vocabulary and the code.
type RPCError struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Stage   string `json:"stage,omitempty"`
	// PodLimits are the numbers of a pod_limits_required refusal: the typed
	// error the receiver gives for it.
	PodLimits *bundle.PodLimitsRequired `json:"pod_limits,omitempty"`
}
