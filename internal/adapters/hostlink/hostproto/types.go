package hostproto

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/adapters/jsontext"
)

const ProtocolVersion uint16 = 1
const MaxCodeBytes = 1 << 20
const MaxJSONBytes = 1 << 20
const MaxLogMessageBytes = 16 << 10

var (
	ErrUnsupportedVersion = errors.New("unsupported protocol version")
	ErrUnknownMethod      = errors.New("unknown protocol method")
	ErrUnknownEvent       = errors.New("unknown protocol event")
	ErrInvalidRequest     = errors.New("invalid protocol request")
	ErrInvalidResponse    = errors.New("invalid protocol response")
	ErrInvalidPayload     = errors.New("invalid method payload")
	ErrInvalidResult      = errors.New("invalid method result")
	ErrInvalidEvent       = errors.New("invalid protocol event")
	ErrInvalidUTF8        = errors.New("protocol body is not valid UTF-8")
	ErrInvalidJSON        = errors.New("protocol body is not valid JSON")
	ErrDuplicateJSONKey   = errors.New("duplicate JSON object key")
)

type Method string

const (
	MethodPrepare    Method = "Prepare"
	MethodInitialize Method = "Initialize"
	MethodInvoke     Method = "Invoke"
	MethodEnd        Method = "End"
	MethodForget     Method = "Forget"
	MethodStats      Method = "Stats"
	// MethodCheck asks the Host's net thread whether a call the Host accepted
	// itself is overdue. It names no task: its request carries the empty
	// TaskKey.
	MethodCheck Method = "Check"
)

func (m Method) Valid() bool {
	switch m {
	case MethodPrepare, MethodInitialize, MethodInvoke, MethodEnd, MethodForget, MethodStats, MethodCheck:
		return true
	default:
		return false
	}
}

type Generation struct {
	BootID         string `json:"boot_id"`
	OwnerSession   string `json:"owner_session"`
	CreateSequence uint64 `json:"create_sequence"`
}

type TaskKey struct {
	TaskID     string     `json:"task_id"`
	Generation Generation `json:"generation"`
}

func (g Generation) Validate() error {
	if !validIdentifier(g.BootID) || !validIdentifier(g.OwnerSession) || g.CreateSequence == 0 {
		return fmt.Errorf("%w: invalid generation", ErrInvalidRequest)
	}
	return nil
}

func (k TaskKey) Validate() error {
	if !validIdentifier(k.TaskID) {
		return fmt.Errorf("%w: invalid task_id", ErrInvalidRequest)
	}
	return k.Generation.Validate()
}

// MaxIdentifierBytes is the wire limit of a request ID or TaskKey identifier.
const MaxIdentifierBytes = 128

func validIdentifier(value string) bool {
	if len(value) < 1 || len(value) > MaxIdentifierBytes {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

type Request struct {
	Version   uint16 `json:"version"`
	RequestID string `json:"request_id"`
	Method    Method `json:"method"`
	TaskKey
	Payload json.RawMessage `json:"payload"`
}

type RemoteError struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	// Receipt is the receipt of the task a failed Initialize or Invoke
	// ended.
	Receipt *DestroyAck `json:"receipt,omitempty"`
}

type Response struct {
	Version   uint16          `json:"version"`
	RequestID string          `json:"request_id"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *RemoteError    `json:"error,omitempty"`
}

type EmptyPayload struct{}

// ForgetPayload names the receipt the Forget releases.
type ForgetPayload struct {
	Receipt *DestroyAck `json:"receipt"`
}

type PreparePayload struct {
	CodeUTF8     string            `json:"code_utf8"`
	ModuleDigest string            `json:"module_digest"`
	HeapBytes    uint64            `json:"heap_bytes"`
	Env          map[string]string `json:"env,omitempty"`
	// Bindings are the names alone of the module's bindings, sorted: what each
	// is stays with the Manager, which reads it when the Host asks.
	Bindings []string `json:"bindings,omitempty"`
}

type InitializePayload struct {
	DeadlineUnixMS int64 `json:"deadline_unix_ms"`
}

type InvokePayload struct {
	InvokeSequence uint64 `json:"invoke_sequence"`
	InputJSON      string `json:"input_json"`
	DeadlineUnixMS int64  `json:"deadline_unix_ms"`
}

// EndMode is how an End asks a task to end: term lets a running call finish,
// kill stops it.
type EndMode string

const (
	EndTerm EndMode = "term"
	EndKill EndMode = "kill"
)

type EndPayload struct {
	Mode EndMode `json:"mode"`
}

type EndState string

const (
	// EndAccepted: the task's receipt does not exist yet; one will.
	EndAccepted EndState = "accepted"
	// EndEnded: the task has ended, and Receipt is its receipt.
	EndEnded EndState = "ended"
)

// CheckPayload says how long past its entry deadline a call the Host accepted
// itself may be owed its worker's reply.
type CheckPayload struct {
	AnswerGraceMS uint64 `json:"answer_grace_ms"`
}

// CheckResult says whether such a call is overdue.
type CheckResult struct {
	Overdue bool `json:"overdue"`
}

type EndResult struct {
	State   EndState    `json:"state"`
	Receipt *DestroyAck `json:"receipt,omitempty"`
}

type PrepareResult struct {
	Prepared bool `json:"prepared"`
}

type InitializeResult struct {
	// Fetch says the module may use fetch(): before its first Invoke, the Host
	// needs the road to the Manager.
	Fetch    bool   `json:"fetch,omitempty"`
	WorkerID uint16 `json:"worker_id"`
}

type DestroyCause string

const (
	DestroyCauseTerm              DestroyCause = "term"
	DestroyCauseKill              DestroyCause = "kill"
	DestroyCauseTimeout           DestroyCause = "timeout"
	DestroyCauseInitializeFailure DestroyCause = "initialize_failure"
)

type DestroyExecutionKind string

const (
	// DestroyExecutionNone: the task never crossed Initialize's entry gate;
	// only its stored source was released.
	DestroyExecutionNone       DestroyExecutionKind = "none"
	DestroyExecutionIdle       DestroyExecutionKind = "idle"
	DestroyExecutionInitialize DestroyExecutionKind = "initialize"
	DestroyExecutionInvoke     DestroyExecutionKind = "invoke"
)

type DestroyAck struct {
	Key            TaskKey              `json:"key"`
	WorkerID       uint16               `json:"worker_id"`
	Cause          DestroyCause         `json:"cause"`
	ExecutionKind  DestroyExecutionKind `json:"execution_kind"`
	InvokeSequence uint64               `json:"invoke_sequence"`
	// LogSeq is the number of the task's last console record (0: none).
	LogSeq uint64 `json:"log_seq"`
}

func (ack DestroyAck) Validate() error {
	if err := ack.Key.Validate(); err != nil {
		return fmt.Errorf("%w: invalid DestroyAck key", ErrInvalidResult)
	}
	switch ack.Cause {
	case DestroyCauseTerm:
		if (ack.ExecutionKind == DestroyExecutionNone || ack.ExecutionKind == DestroyExecutionIdle) && ack.InvokeSequence == 0 {
			return nil
		}
	case DestroyCauseKill:
		if (ack.ExecutionKind == DestroyExecutionNone || ack.ExecutionKind == DestroyExecutionIdle ||
			ack.ExecutionKind == DestroyExecutionInitialize) && ack.InvokeSequence == 0 {
			return nil
		}
		if ack.ExecutionKind == DestroyExecutionInvoke && ack.InvokeSequence != 0 {
			return nil
		}
	case DestroyCauseTimeout:
		if ack.ExecutionKind == DestroyExecutionInitialize && ack.InvokeSequence == 0 {
			return nil
		}
		if ack.ExecutionKind == DestroyExecutionInvoke && ack.InvokeSequence != 0 {
			return nil
		}
	case DestroyCauseInitializeFailure:
		if ack.ExecutionKind == DestroyExecutionInitialize && ack.InvokeSequence == 0 {
			return nil
		}
	}
	return fmt.Errorf("%w: invalid DestroyAck cause/execution/sequence tuple", ErrInvalidResult)
}

// ForgetResult says the Forget released the task its receipt names.
type ForgetResult struct {
	Forgotten bool `json:"forgotten"`
}

type StatsResult struct {
	HeapUsedBytes  uint64 `json:"heap_used_bytes"`
	HeapLimitBytes uint64 `json:"heap_limit_bytes"`
	ExternalBytes  uint64 `json:"external_bytes"`
	CPUNS          uint64 `json:"cpu_ns"`
}

type EventName string

const (
	EventDestroyAck EventName = "DestroyAck"
	EventLog        EventName = "Log"
)

type LogLevel string

const (
	LogStdout LogLevel = "stdout"
	LogStderr LogLevel = "stderr"
)

// LogEventPayload is one console record of a task. Seq numbers the task's
// records, stdout and stderr in one sequence from 1, counting the records the
// Host did not keep; the task's DestroyAck carries the number of its last one
// (LogSeq), so a number missing from the log is a record lost on the way. The
// unit is the console record: one console call, whatever newlines its text
// holds. A shared Host is trusted to attribute the records among its own
// tasks: the key is the Host's word, checked against the tasks the Manager
// placed on that Host, not against the isolate that ran.
type LogEventPayload struct {
	Key     TaskKey  `json:"key"`
	Level   LogLevel `json:"level"`
	Seq     uint64   `json:"seq"`
	Message string   `json:"message"`
}

type Event struct {
	Version uint16          `json:"version"`
	Name    EventName       `json:"event"`
	Payload json.RawMessage `json:"payload"`
}

func NewRequest(method Method, key TaskKey, payload any) (Request, error) {
	if !method.Valid() {
		return Request{}, ErrUnknownMethod
	}
	if err := validateTaskNamed(method, key); err != nil {
		return Request{}, err
	}
	if method == MethodPrepare {
		switch value := payload.(type) {
		case PreparePayload:
			if !ValidEnvironment(value.Env) {
				return Request{}, fmt.Errorf("%w: invalid Prepare payload", ErrInvalidPayload)
			}
		case *PreparePayload:
			if value != nil && !ValidEnvironment(value.Env) {
				return Request{}, fmt.Errorf("%w: invalid Prepare payload", ErrInvalidPayload)
			}
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Request{}, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	req := Request{Version: ProtocolVersion, Method: method, TaskKey: key, Payload: raw}
	if err := ValidatePayload(method, raw); err != nil {
		return Request{}, err
	}
	if err := validateRequestKey(method, key, raw); err != nil {
		return Request{}, err
	}
	return req, nil
}

func ValidateRequest(req Request) error {
	if req.Version != ProtocolVersion {
		return ErrUnsupportedVersion
	}
	if !validIdentifier(req.RequestID) {
		return fmt.Errorf("%w: invalid request_id", ErrInvalidRequest)
	}
	if !req.Method.Valid() {
		return ErrUnknownMethod
	}
	if err := validateTaskNamed(req.Method, req.TaskKey); err != nil {
		return err
	}
	if err := ValidatePayload(req.Method, req.Payload); err != nil {
		return err
	}
	return validateRequestKey(req.Method, req.TaskKey, req.Payload)
}

// validateTaskNamed checks that a request names its task: every method does but
// Check, which names none.
func validateTaskNamed(method Method, key TaskKey) error {
	if method != MethodCheck {
		return key.Validate()
	}
	if key != (TaskKey{}) {
		return fmt.Errorf("%w: a Check names no task", ErrInvalidRequest)
	}
	return nil
}

func MarshalRequest(req Request) ([]byte, error) {
	if err := ValidateRequest(req); err != nil {
		return nil, err
	}
	data, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if len(data) > int(MaxFrameSize) {
		return nil, ErrFrameTooLarge
	}
	return data, nil
}

func ValidateResponse(resp Response) error {
	if resp.Version != ProtocolVersion {
		return ErrUnsupportedVersion
	}
	if !validIdentifier(resp.RequestID) {
		return fmt.Errorf("%w: invalid request_id", ErrInvalidResponse)
	}
	hasResult := len(resp.Result) != 0
	if hasResult == (resp.Error != nil) {
		return fmt.Errorf("%w: exactly one of result or error is required", ErrInvalidResponse)
	}
	if hasResult {
		if err := validateJSONObject(resp.Result); err != nil {
			return fmt.Errorf("%w: result: %v", ErrInvalidResponse, err)
		}
	}
	if resp.Error != nil {
		if !validIdentifier(resp.Error.Code) || len(resp.Error.Message) > 1024 || !utf8.ValidString(resp.Error.Message) {
			return fmt.Errorf("%w: invalid error object", ErrInvalidResponse)
		}
		if resp.Error.Receipt != nil {
			if err := resp.Error.Receipt.Validate(); err != nil {
				return fmt.Errorf("%w: invalid error receipt", ErrInvalidResponse)
			}
		}
	}
	return nil
}

// Error codes a Host can answer to every method: its state is busy, the
// request or its connection is wrong, or its worker failed.
var commonErrorCodes = []string{"worker_busy", "worker_unavailable", "internal_error", "invalid_request", "wrong_connection", "deadline_exceeded"}

// methodErrorCodes are the further error codes each method can answer. An
// error code outside them is an answer the Host cannot give: a protocol
// violation, as an invalid result is.
var methodErrorCodes = map[Method][]string{
	MethodPrepare: {"duplicate_task", "host_capacity", "invalid_heap_size", "too_large"},
	MethodInitialize: {"unknown_task", "task_busy", "task_terminating", "task_already_initialized", "invalid_heap_size", "too_large",
		"js_exception", "invalid_module", "unsupported_async", "unsupported_import", "task_killed"},
	MethodInvoke: {"unknown_task", "task_busy", "task_terminating", "task_not_initialized", "queue_deadline_exceeded",
		"js_exception", "invalid_json", "too_large", "out_of_memory", "unsupported_async", "unsupported_import", "task_killed",
		"invoke_wait_exceeded"},
	MethodEnd:    {"unknown_task", "task_busy"},
	MethodForget: {"unknown_task", "task_busy"},
	MethodStats:  {"unknown_task", "task_busy", "task_terminating", "task_not_initialized", "stats_unavailable"},
}

// ErrorCodeOf reports whether method can answer the error code.
func ErrorCodeOf(method Method, code string) bool {
	// A Check is answered with its result or not at all.
	if method == MethodCheck {
		return false
	}
	if slices.Contains(commonErrorCodes, code) {
		return true
	}
	return slices.Contains(methodErrorCodes[method], code)
}

// receiptErrorCodes are the failures of an Initialize or Invoke that can end
// the task; such a failure carries the task's receipt. Those of
// receiptRequiredCodes always end it: the module ran and failed.
var receiptErrorCodes = map[Method][]string{
	MethodInitialize: {"js_exception", "invalid_module", "unsupported_async", "unsupported_import", "deadline_exceeded", "task_killed"},
	MethodInvoke:     {"deadline_exceeded", "task_killed"},
}

var receiptRequiredCodes = map[Method][]string{
	MethodInitialize: {"js_exception", "invalid_module", "unsupported_async", "unsupported_import"},
}

// ValidateErrorReceipt checks the receipt an error answer carries, or its
// absence, for a call of method about key.
func ValidateErrorReceipt(method Method, key TaskKey, answer RemoteError) error {
	if answer.Receipt == nil {
		if slices.Contains(receiptRequiredCodes[method], answer.Code) {
			return fmt.Errorf("%w: %s error %q without the task's receipt", ErrInvalidResponse, method, answer.Code)
		}
		return nil
	}
	if !slices.Contains(receiptErrorCodes[method], answer.Code) {
		return fmt.Errorf("%w: %s error %q cannot carry a receipt", ErrInvalidResponse, method, answer.Code)
	}
	if err := answer.Receipt.Validate(); err != nil {
		return err
	}
	if answer.Receipt.Key != key {
		return fmt.Errorf("%w: receipt of another task", ErrInvalidResponse)
	}
	return nil
}

func DecodeResponse(data []byte) (Response, error) {
	var resp Response
	if err := decodeStrict(data, &resp); err != nil {
		return Response{}, fmt.Errorf("%w: %v", ErrInvalidResponse, err)
	}
	if err := ValidateResponse(resp); err != nil {
		return Response{}, err
	}
	return resp, nil
}

func ValidatePayload(method Method, raw json.RawMessage) error {
	switch method {
	case MethodPrepare:
		_, err := DecodePreparePayload(raw)
		return err
	case MethodInitialize:
		_, err := DecodeInitializePayload(raw)
		return err
	case MethodInvoke:
		_, err := DecodeInvokePayload(raw)
		return err
	case MethodEnd:
		_, err := DecodeEndPayload(raw)
		return err
	case MethodForget:
		_, err := DecodeForgetPayload(raw)
		return err
	case MethodStats:
		_, err := decodePayload[EmptyPayload](raw)
		return err
	case MethodCheck:
		_, err := decodePayload[CheckPayload](raw, "answer_grace_ms")
		return err
	default:
		return ErrUnknownMethod
	}
}

func DecodeEndPayload(raw json.RawMessage) (EndPayload, error) {
	payload, err := decodePayload[EndPayload](raw, "mode")
	if err != nil {
		return EndPayload{}, err
	}
	if payload.Mode != EndTerm && payload.Mode != EndKill {
		return EndPayload{}, fmt.Errorf("%w: invalid End payload", ErrInvalidPayload)
	}
	return payload, nil
}

func DecodeForgetPayload(raw json.RawMessage) (ForgetPayload, error) {
	payload, err := decodePayload[ForgetPayload](raw, "receipt")
	if err != nil {
		return ForgetPayload{}, err
	}
	if payload.Receipt == nil || payload.Receipt.Validate() != nil {
		return ForgetPayload{}, fmt.Errorf("%w: invalid Forget receipt", ErrInvalidPayload)
	}
	return payload, nil
}

// validateRequestKey checks what a payload says of the task against the
// request's key: a named Forget names a receipt of the task it releases.
func validateRequestKey(method Method, key TaskKey, raw json.RawMessage) error {
	if method != MethodForget {
		return nil
	}
	payload, err := DecodeForgetPayload(raw)
	if err != nil {
		return err
	}
	if payload.Receipt.Key != key {
		return fmt.Errorf("%w: Forget names a receipt of another task", ErrInvalidPayload)
	}
	return nil
}

func DecodePreparePayload(raw json.RawMessage) (PreparePayload, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) == nil {
		if env, exists := fields["env"]; exists && !jsontext.ValidUnicode(env) {
			return PreparePayload{}, fmt.Errorf("%w: invalid Prepare payload", ErrInvalidPayload)
		}
	}
	payload, err := decodePayload[PreparePayload](raw, "code_utf8", "module_digest", "heap_bytes")
	if err != nil {
		return PreparePayload{}, err
	}
	if len(payload.CodeUTF8) > MaxCodeBytes || !utf8.ValidString(payload.CodeUTF8) || payload.HeapBytes == 0 || !validSHA256(payload.ModuleDigest) || !ValidEnvironment(payload.Env) ||
		!validBindingNames(payload.Bindings, payload.Env) {
		return PreparePayload{}, fmt.Errorf("%w: invalid Prepare payload", ErrInvalidPayload)
	}
	return payload, nil
}

// ValidBindingName checks the syntax of a binding name. The Manager and Host
// apply the configured maximum length when creating or preparing a task.
func ValidBindingName(name string) bool {
	if name == "" || name[0] >= '0' && name[0] <= '9' {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}

// validBindingNames checks the bindings of a Prepare: left out when there is
// none, otherwise valid names in ascending order, none twice and none also an
// environment variable's: env has one property for each.
func validBindingNames(names []string, env map[string]string) bool {
	if names != nil && len(names) == 0 {
		return false
	}
	for i, name := range names {
		if !ValidBindingName(name) || i > 0 && name <= names[i-1] {
			return false
		}
		if _, also := env[name]; also {
			return false
		}
	}
	return true
}

// ValidEnvironment checks names and values without including them in errors.
func ValidEnvironment(env map[string]string) bool {
	for name, value := range env {
		if name == "" || !utf8.ValidString(name) || !utf8.ValidString(value) ||
			strings.ContainsAny(name, "=\x00") || strings.ContainsRune(value, 0) {
			return false
		}
	}
	return true
}

func DecodeInitializePayload(raw json.RawMessage) (InitializePayload, error) {
	return decodePayload[InitializePayload](raw, "deadline_unix_ms")
}

func DecodeInvokePayload(raw json.RawMessage) (InvokePayload, error) {
	payload, err := decodePayload[InvokePayload](raw, "invoke_sequence", "input_json", "deadline_unix_ms")
	if err != nil {
		return InvokePayload{}, err
	}
	if payload.InvokeSequence == 0 || len(payload.InputJSON) > MaxJSONBytes || !utf8.ValidString(payload.InputJSON) || !json.Valid([]byte(payload.InputJSON)) {
		return InvokePayload{}, fmt.Errorf("%w: invalid Invoke payload", ErrInvalidPayload)
	}
	return payload, nil
}

func DecodeResult(method Method, raw json.RawMessage) (any, error) {
	switch method {
	case MethodPrepare:
		result, err := decodePayload[PrepareResult](raw, "prepared")
		if err == nil && !result.Prepared {
			err = fmt.Errorf("%w: prepared must be true", ErrInvalidResult)
		}
		return result, err
	case MethodInitialize:
		return decodePayload[InitializeResult](raw, "worker_id")
	case MethodInvoke:
		return decodeInvokeResult(raw)
	case MethodEnd:
		result, err := decodePayload[EndResult](raw, "state")
		if err != nil {
			return EndResult{}, err
		}
		if result.State != EndAccepted && result.State != EndEnded {
			return EndResult{}, fmt.Errorf("%w: unknown End state", ErrInvalidResult)
		}
		// ended carries the task's receipt; accepted carries none.
		if (result.State == EndEnded) != (result.Receipt != nil) {
			return EndResult{}, fmt.Errorf("%w: End state %s with receipt %t", ErrInvalidResult, result.State, result.Receipt != nil)
		}
		if result.Receipt != nil {
			ack, err := decodeResultAck(raw, "receipt")
			if err != nil {
				return EndResult{}, err
			}
			result.Receipt = ack
		}
		return result, nil
	case MethodForget:
		result, err := decodePayload[ForgetResult](raw, "forgotten")
		if err != nil {
			return ForgetResult{}, err
		}
		if !result.Forgotten {
			return ForgetResult{}, fmt.Errorf("%w: forgotten must be true", ErrInvalidResult)
		}
		return result, nil
	case MethodStats:
		return decodePayload[StatsResult](raw, "heap_used_bytes", "heap_limit_bytes", "external_bytes", "cpu_ns")
	case MethodCheck:
		return decodePayload[CheckResult](raw, "overdue")
	default:
		return nil, ErrUnknownMethod
	}
}

func DecodeEvent(data []byte) (Event, error) {
	var event Event
	if err := decodeStrict(data, &event); err != nil {
		return Event{}, fmt.Errorf("%w: %v", ErrInvalidEvent, err)
	}
	if err := ValidateEvent(event); err != nil {
		return Event{}, err
	}
	return event, nil
}

func ValidateEvent(event Event) error {
	if event.Version != ProtocolVersion {
		return ErrUnsupportedVersion
	}
	switch event.Name {
	case EventDestroyAck:
		var ack DestroyAck
		if err := decodeObject(event.Payload, &ack, "key", "worker_id", "cause", "execution_kind", "invoke_sequence", "log_seq"); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidEvent, err)
		}
		if err := ack.Validate(); err != nil {
			return fmt.Errorf("%w: invalid DestroyAck", ErrInvalidEvent)
		}
	case EventLog:
		var logPayload LogEventPayload
		if err := decodeObject(event.Payload, &logPayload, "key", "level", "seq", "message"); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidEvent, err)
		}
		if err := logPayload.Key.Validate(); err != nil {
			return fmt.Errorf("%w: invalid Log key", ErrInvalidEvent)
		}
		if (logPayload.Level != LogStdout && logPayload.Level != LogStderr) || logPayload.Seq == 0 || len(logPayload.Message) > MaxLogMessageBytes || !utf8.ValidString(logPayload.Message) {
			return fmt.Errorf("%w: invalid Log payload", ErrInvalidEvent)
		}
	default:
		return ErrUnknownEvent
	}
	return nil
}

// decodeResultAck decodes the DestroyAck in a result's field, every field of
// it required.
func decodeResultAck(raw json.RawMessage, field string) (*DestroyAck, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("%w: invalid result", ErrInvalidResult)
	}
	var ack DestroyAck
	if err := decodeObject(fields[field], &ack, "key", "worker_id", "cause", "execution_kind", "invoke_sequence", "log_seq"); err != nil {
		return nil, fmt.Errorf("%w: invalid DestroyAck: %v", ErrInvalidResult, err)
	}
	if err := ack.Validate(); err != nil {
		return nil, err
	}
	return &ack, nil
}

func decodePayload[T any](raw json.RawMessage, required ...string) (T, error) {
	var payload T
	if err := decodeObject(raw, &payload, required...); err != nil {
		return payload, fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	return payload, nil
}

func decodeObject(raw []byte, destination any, required ...string) error {
	if !isJSONObject(raw) {
		return ErrInvalidJSON
	}
	if err := rejectDuplicateJSONKeys(raw); err != nil {
		return err
	}
	if err := validateJSONShape(raw, reflect.TypeOf(destination).Elem()); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	for _, name := range required {
		if _, ok := fields[name]; !ok {
			return fmt.Errorf("missing required field %q", name)
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	return ensureEOF(decoder)
}

func decodeStrict(data []byte, destination any) error {
	if !utf8.Valid(data) {
		return ErrInvalidUTF8
	}
	if !json.Valid(data) {
		return ErrInvalidJSON
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return err
	}
	typeOfDestination := reflect.TypeOf(destination)
	if typeOfDestination == nil || typeOfDestination.Kind() != reflect.Pointer {
		return errors.New("JSON destination must be a pointer")
	}
	if err := validateJSONShape(data, typeOfDestination.Elem()); err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		return err
	}
	return ensureEOF(decoder)
}

var rawMessageType = reflect.TypeOf(json.RawMessage{})

// validateJSONShape enforces exact JSON field spelling, required fields, and
// non-null values before encoding/json applies its intentionally permissive
// case-insensitive struct matching and null-to-zero scalar behavior.
func validateJSONShape(raw []byte, expected reflect.Type) error {
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, []byte("null")) {
		return errors.New("null is not allowed")
	}
	for expected.Kind() == reflect.Pointer {
		expected = expected.Elem()
	}
	if expected == rawMessageType {
		return nil
	}
	switch expected.Kind() {
	case reflect.Struct:
		if !isJSONObject(raw) {
			return errors.New("expected JSON object")
		}
		var values map[string]json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return err
		}
		fields := jsonStructFields(expected)
		for name := range values {
			if _, ok := fields[name]; !ok {
				return fmt.Errorf("unknown field %q", name)
			}
		}
		for name, field := range fields {
			value, present := values[name]
			if !present {
				if field.required {
					return fmt.Errorf("missing required field %q", name)
				}
				continue
			}
			if err := validateJSONShape(value, field.typeOf); err != nil {
				return fmt.Errorf("field %q: %w", name, err)
			}
		}
		return nil
	case reflect.Map:
		var values map[string]json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return err
		}
		for _, value := range values {
			if err := validateJSONShape(value, expected.Elem()); err != nil {
				return errors.New("invalid map value")
			}
		}
		return nil
	case reflect.Slice, reflect.Array:
		var values []json.RawMessage
		if err := json.Unmarshal(raw, &values); err != nil {
			return err
		}
		if expected.Kind() == reflect.Array && len(values) != expected.Len() {
			return fmt.Errorf("expected array of length %d", expected.Len())
		}
		if expected.Elem().Kind() == reflect.Uint8 {
			return nil
		}
		for i, value := range values {
			if err := validateJSONShape(value, expected.Elem()); err != nil {
				return fmt.Errorf("array item %d: %w", i, err)
			}
		}
		return nil
	default:
		return json.Unmarshal(raw, reflect.New(expected).Interface())
	}
}

type jsonFieldShape struct {
	typeOf   reflect.Type
	required bool
}

func jsonStructFields(expected reflect.Type) map[string]jsonFieldShape {
	fields := make(map[string]jsonFieldShape)
	var collect func(reflect.Type)
	collect = func(current reflect.Type) {
		for current.Kind() == reflect.Pointer {
			current = current.Elem()
		}
		for i := 0; i < current.NumField(); i++ {
			field := current.Field(i)
			if field.PkgPath != "" {
				continue
			}
			tag := field.Tag.Get("json")
			parts := strings.Split(tag, ",")
			name := parts[0]
			if name == "-" {
				continue
			}
			if field.Anonymous && name == "" {
				embeddedType := field.Type
				for embeddedType.Kind() == reflect.Pointer {
					embeddedType = embeddedType.Elem()
				}
				if embeddedType.Kind() == reflect.Struct {
					collect(embeddedType)
					continue
				}
			}
			if name == "" {
				name = field.Name
			}
			optional := false
			for _, option := range parts[1:] {
				if option == "omitempty" {
					optional = true
					break
				}
			}
			fields[name] = jsonFieldShape{typeOf: field.Type, required: !optional}
		}
	}
	collect(expected)
	return fields
}

func ensureEOF(decoder *json.Decoder) error {
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	// Numbers stay text: a number that is valid JSON but beyond float64 (1e400)
	// is for the method's own decoding to refuse, not a failure of this walk.
	decoder.UseNumber()
	if err := walkJSONValue(decoder); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func walkJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return ErrInvalidJSON
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("%w: %q", ErrDuplicateJSONKey, key)
			}
			seen[key] = struct{}{}
			if err := walkJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') {
			return ErrInvalidJSON
		}
	case '[':
		for decoder.More() {
			if err := walkJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim(']') {
			return ErrInvalidJSON
		}
	default:
		return ErrInvalidJSON
	}
	return nil
}

func validSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, c := range value {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func isJSONObject(data []byte) bool {
	return json.Valid(data) && strings.HasPrefix(strings.TrimSpace(string(data)), "{")
}

// validateJSONObject checks what a response needs of its result to be told
// from another message: valid UTF-8 and JSON, an object, no key twice. What
// is in the object's fields is the method's own decoding (DecodeResult), so a
// field that is wrong (null, say) is that call's result being unreadable and
// not the frame's.
func validateJSONObject(data []byte) error {
	if !utf8.Valid(data) {
		return ErrInvalidUTF8
	}
	if !json.Valid(data) {
		return ErrInvalidJSON
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return err
	}
	if !isJSONObject(data) {
		return ErrInvalidJSON
	}
	return nil
}
