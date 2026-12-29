package hostproto

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"unicode/utf8"
)

// A Host writes a successful Invoke's answer in one form: the version, the
// request ID and a result holding output_json alone, with no space between
// them. These are its fixed parts.
var (
	invokeAnswerHead   = fmt.Appendf(nil, `{"version":%d,"request_id":"`, ProtocolVersion)
	invokeAnswerResult = []byte(`","result":`)
	invokeAnswerOutput = []byte(`{"output_json":`)
	invokeAnswerTail   = []byte(`}}`)
)

// DecodeInvokeAnswer reads a successful Invoke's answer written in that form,
// going over its output once instead of at every step of the general
// decoding. When ok, response is what DecodeResponse gives for body and result
// what DecodeResult(MethodInvoke, response.Result) gives, which shares body's
// bytes. Every other message, valid or not, is not ok and is left to those two,
// which accept or refuse it.
func DecodeInvokeAnswer(body []byte) (response Response, result InvokeResult, ok bool) {
	rest, found := bytes.CutPrefix(body, invokeAnswerHead)
	if !found {
		return Response{}, InvokeResult{}, false
	}
	end := bytes.IndexByte(rest, '"')
	if end < 0 {
		return Response{}, InvokeResult{}, false
	}
	requestID := string(rest[:end])
	rest, found = bytes.CutPrefix(rest[end:], invokeAnswerResult)
	if !found || !validIdentifier(requestID) || !bytes.HasPrefix(rest, invokeAnswerOutput) || !bytes.HasSuffix(rest, invokeAnswerTail) {
		return Response{}, InvokeResult{}, false
	}
	// What is left is the output's string literal between the result's opening
	// and the two closing braces: that it is one JSON string, which
	// AppendUnquote checks, makes the whole body the form above.
	literal := rest[len(invokeAnswerOutput) : len(rest)-len(invokeAnswerTail)]
	if len(literal) < 2 || literal[0] != '"' || literal[len(literal)-1] != '"' || !utf8.Valid(literal) {
		return Response{}, InvokeResult{}, false
	}
	// A literal it refuses, the general decoding decides.
	unquoted, err := jsontext.AppendUnquote(make([]byte, 0, len(literal)), literal)
	if err != nil || len(unquoted) > MaxJSONBytes || !json.Valid(unquoted) {
		return Response{}, InvokeResult{}, false
	}
	raw := rest[: len(rest)-1 : len(rest)-1]
	return Response{Version: ProtocolVersion, RequestID: requestID, Result: raw}, InvokeResult{OutputJSON: string(unquoted)}, true
}
