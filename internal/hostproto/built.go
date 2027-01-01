package hostproto

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"time"
	"unicode/utf8"
)

// BuiltRequest is a request built, checked and encoded once, written under a
// fresh request ID each time it is sent: a Prepare asked again while its Host
// is busy carries the same module at every attempt. A control call is built
// by BuildRequest; an Invoke, which carries a wire deadline and a sequence,
// by BuildInvoke.
type BuiltRequest struct {
	method Method
	key    TaskKey
	// head and tail are the encoded request around its request ID's value;
	// an Invoke's sequence and the rest of its body follow tail.
	head, tail, seq, rest []byte
	deadline              time.Time
	// inputSize is an Invoke's input's length in bytes, before its encoding.
	inputSize int
}

// BuildRequest builds and checks a request as NewRequest does, and encodes it
// once, as MarshalRequest would with a request ID of the longest length,
// checked as Frame checks a body.
func BuildRequest(method Method, key TaskKey, payload any) (*BuiltRequest, error) {
	if method == MethodInitialize || method == MethodInvoke {
		return nil, fmt.Errorf("%w: %s carries a wire deadline", ErrInvalidRequest, method)
	}
	return buildRequest(method, key, payload, 0)
}

// BuildPrepare builds a Prepare with the Manager's binding name limit.
func BuildPrepare(key TaskKey, payload PreparePayload, nameBytes int) (*BuiltRequest, error) {
	for _, name := range payload.Bindings {
		if len(name) > nameBytes {
			return nil, fmt.Errorf("%w: binding name too long", ErrInvalidPayload)
		}
	}
	return BuildRequest(MethodPrepare, key, payload)
}

// BuildInitialize builds an Initialize and retains its wire deadline.
func BuildInitialize(key TaskKey, payload InitializePayload) (*BuiltRequest, error) {
	built, err := buildRequest(MethodInitialize, key, payload, 0)
	if err != nil {
		return nil, err
	}
	if payload.DeadlineUnixMS <= 0 {
		return nil, fmt.Errorf("%s has no wire deadline", MethodInitialize)
	}
	built.deadline = time.UnixMilli(payload.DeadlineUnixMS)
	return built, nil
}

const emptyObject = "{}"

// buildRequest is BuildRequest for a body that may grow by extra bytes when
// written.
func buildRequest(method Method, key TaskKey, payload any, extra int) (*BuiltRequest, error) {
	var req Request
	var err error
	fast := false
	switch p := payload.(type) {
	case InitializePayload:
		fast = method == MethodInitialize
	case InvokePayload:
		// An Invoke reaches here from BuildInvoke alone, its input checked
		// (InvokeInput).
		fast = method == MethodInvoke && p.InvokeSequence != 0
	}
	// raw is the payload of a fast request as json.Marshal encoded it here:
	// the request is encoded around an empty object, and raw is put in its
	// place. Encoding it as part of the request would read its input again.
	var raw []byte
	if fast {
		if err = key.Validate(); err == nil {
			raw, err = json.Marshal(payload)
			if err == nil {
				req = Request{Version: ProtocolVersion, Method: method, TaskKey: key, Payload: json.RawMessage(emptyObject)}
			}
		}
	} else {
		req, err = NewRequest(method, key, payload)
	}
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if fast {
		// The payload is the request's last field (Request).
		envelope, found := bytes.CutSuffix(body, []byte(emptyObject+"}"))
		if !found {
			return nil, fmt.Errorf("%w: unexpected request encoding", ErrInvalidRequest)
		}
		body = append(append(append(make([]byte, 0, len(envelope)+len(raw)+1), envelope...), raw...), '}')
	}
	if len(body)+MaxIdentifierBytes+extra > int(MaxFrameSize) {
		return nil, ErrFrameTooLarge
	}
	if !utf8.Valid(body) {
		return nil, ErrInvalidUTF8
	}
	if !json.Valid(body) {
		return nil, ErrInvalidJSON
	}
	// The request ID is the second field, empty here: its value goes between
	// the head and the tail.
	head := fmt.Appendf(nil, `{"version":%d,"request_id":"`, ProtocolVersion)
	if !bytes.HasPrefix(body, head) || len(body) <= len(head) || body[len(head)] != '"' {
		return nil, fmt.Errorf("%w: unexpected request encoding", ErrInvalidRequest)
	}
	return &BuiltRequest{method: method, key: key, head: head, tail: body[len(head):]}, nil
}

// InvokeBuild is an Invoke built, checked and encoded once without its
// sequence, which Sequenced writes.
type InvokeBuild struct {
	key                 TaskKey
	head, before, after []byte
	deadline            time.Time
	inputSize           int
}

// invokeSequenceSlot is where the sequence an Invoke is built with sits in
// its encoding: the payload's first field, which the payload's encoding
// (InvokePayload) puts first and the request's (Request) last.
var invokeSequenceSlot = []byte(`,"payload":{"invoke_sequence":`)

// maxSequenceDigits is the longest sequence's decimal length.
const maxSequenceDigits = 20

// InvokeInput is an input that passed the checks an Invoke's input must pass
// (CheckInvokeInput), which BuildInvoke does not repeat. The zero value has
// passed none.
type InvokeInput struct {
	json    string
	checked bool
}

// CheckInvokeInput checks inputJSON as an Invoke's input: its size, its UTF-8
// and that it is one JSON value. It reports whether it passed.
func CheckInvokeInput(inputJSON string) (InvokeInput, bool) {
	if len(inputJSON) > MaxJSONBytes || !utf8.ValidString(inputJSON) || !json.Valid([]byte(inputJSON)) {
		return InvokeInput{}, false
	}
	return InvokeInput{json: inputJSON, checked: true}, true
}

// BuildInvoke builds and checks an Invoke as NewRequest does and encodes it
// once, as BuildRequest does, with its sequence left out: its input, most of
// the request, is encoded here, so a caller can do it outside its own lock
// and write the Invoke inside it (Sequenced). The wire deadline goes with it.
func BuildInvoke(key TaskKey, input InvokeInput, deadlineUnixMS int64) (*InvokeBuild, error) {
	if !input.checked {
		return nil, fmt.Errorf("%w: unchecked Invoke input", ErrInvalidPayload)
	}
	built, err := buildRequest(MethodInvoke, key, InvokePayload{InvokeSequence: 1, InputJSON: input.json, DeadlineUnixMS: deadlineUnixMS},
		maxSequenceDigits-1)
	if err != nil {
		return nil, err
	}
	// The input is a JSON string in the payload: a quote of its own is
	// escaped, so the slot is found once, after the task's fields.
	at := bytes.Index(built.tail, invokeSequenceSlot)
	if at < 0 || bytes.Count(built.tail, invokeSequenceSlot) != 1 {
		return nil, fmt.Errorf("%w: unexpected request encoding", ErrInvalidRequest)
	}
	cut := at + len(invokeSequenceSlot)
	if cut+1 >= len(built.tail) || built.tail[cut] != '1' || built.tail[cut+1] != ',' {
		return nil, fmt.Errorf("%w: unexpected request encoding", ErrInvalidRequest)
	}
	return &InvokeBuild{key: key, head: built.head, before: built.tail[:cut], after: built.tail[cut+1:],
		deadline: time.UnixMilli(deadlineUnixMS), inputSize: len(input.json)}, nil
}

// Sequenced is the built Invoke with sequence, which must not be zero. It
// copies nothing of the body.
func (b *InvokeBuild) Sequenced(sequence uint64) *BuiltRequest {
	return &BuiltRequest{method: MethodInvoke, key: b.key, head: b.head, tail: b.before,
		seq: strconv.AppendUint(nil, sequence, 10), rest: b.after, deadline: b.deadline, inputSize: b.inputSize}
}

// Method is the built request's method.
func (b *BuiltRequest) Method() Method { return b.method }

// TaskKey is the built request's task.
func (b *BuiltRequest) TaskKey() TaskKey { return b.key }

// Deadline is the built request's wire deadline, zero for a control call.
func (b *BuiltRequest) Deadline() time.Time { return b.deadline }

// InputSize is the length in bytes of a built Invoke's input, as the Host
// holds it; zero for every other request.
func (b *BuiltRequest) InputSize() int { return b.inputSize }

// Size is the encoded request's size without its request ID.
func (b *BuiltRequest) Size() int { return len(b.head) + len(b.tail) + len(b.seq) + len(b.rest) }

// BuiltFrame is b as one frame whose request ID is requestID, to be written as
// one. The request is not encoded or checked again: only the ID is.
func BuiltFrame(b *BuiltRequest, requestID string) (net.Buffers, error) {
	if !validIdentifier(requestID) {
		return nil, fmt.Errorf("%w: invalid request_id", ErrInvalidRequest)
	}
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(b.Size()+len(requestID)))
	return net.Buffers{prefix[:], b.head, []byte(requestID), b.tail, b.seq, b.rest}, nil
}
