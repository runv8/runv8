package podfront

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"testing"
)

// Only the size of a request's headers is bounded, not how many there are:
// net/http's own bound of 500 values would answer 431 before the module is asked.
func TestManyHeaderValuesReachTheModule(t *testing.T) {
	const count = 2000
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	server, _ := serveHTTPWith(listener, &httpFront{sandboxID: "sb", direct: func(_ context.Context, _, _, input string) (json.RawMessage, string, string) {
		var request httpInput
		if err := json.Unmarshal([]byte(input), &request); err != nil {
			t.Error(err)
		}
		got = len(request.HeaderValues["x-many"])
		return json.RawMessage(`{"body":"ok"}`), "", ""
	}})
	defer server.Close()
	request, err := http.NewRequest(http.MethodGet, "http://"+listener.Addr().String()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	for range count {
		request.Header.Add("X-Many", "a")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK || got != count {
		t.Fatalf("status %d and %d values, want 200 and %d", response.StatusCode, got, count)
	}
}
