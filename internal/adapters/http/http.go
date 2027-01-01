package podfront

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	"github.com/runv8/runv8/internal/adapters/task/api"
	"golang.org/x/sys/unix"
)

// HTTPPort is where a Front listens inside its Pod's network namespace.
const HTTPPort = 8080

const maxHTTPBodyBytes = 512 << 10

// NetNSIdentity is the device and inode a Pod's network namespace file must
// have; the zero value asks for no check (a shared Pod, named by its path).
type NetNSIdentity struct{ Device, Inode uint64 }

var errNetNSIdentity = errors.New("Pod network namespace is not the one named")

// check judges an opened namespace file.
func (want NetNSIdentity) check(fd int) error {
	if want == (NetNSIdentity{}) {
		return nil
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("inspect Pod network namespace: %w", err)
	}
	if uint64(st.Dev) != want.Device || st.Ino != want.Inode {
		return errNetNSIdentity
	}
	if kind, err := unix.IoctlRetInt(fd, unix.NS_GET_NSTYPE); err != nil || kind != unix.CLONE_NEWNET {
		return errNetNSIdentity
	}
	return nil
}

// checkSocket judges the network namespace a socket lives in: the one its
// SIOCGSKNS descriptor names.
func (want NetNSIdentity) checkSocket(socket int) error {
	if want == (NetNSIdentity{}) {
		return nil
	}
	ns, err := unix.IoctlRetInt(socket, unix.SIOCGSKNS)
	if err != nil {
		return fmt.Errorf("find the network namespace of the HTTP socket: %w", err)
	}
	defer unix.Close(ns)
	return want.check(ns)
}

// listenInNetNS opens a TCP listener inside the network namespace at path.
// Only the socket lives there: the thread that enters the namespace returns
// to its own namespace before it is unlocked, so the rest of the Manager keeps
// the host's namespaces.
//
// A non-zero want is the identity (device and inode) the opened file must
// have, and it must be a network namespace: any other file is refused before
// the thread enters it. A zero want trusts the path by name.
func listenInNetNS(path string, want NetNSIdentity, port int) (net.Listener, error) {
	var listener net.Listener
	err := inNetNS(path, want, func() error {
		var err error
		listener, err = net.Listen("tcp", ":"+strconv.Itoa(port))
		return err
	})
	return listener, err
}

func inNetNS(path string, want NetNSIdentity, fn func() error) error {
	type result struct {
		err error
	}
	done := make(chan result, 1)
	go func() {
		runtime.LockOSThread()
		// Switch the thread back afterwards rather than letting it exit, so the
		// Go runtime never has to destroy a locked thread (mdestroy) in the
		// Manager's process.
		home, err := unix.Open("/proc/thread-self/ns/net", unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			runtime.UnlockOSThread()
			done <- result{err: fmt.Errorf("open own network namespace: %w", err)}
			return
		}
		defer unix.Close(home)
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			runtime.UnlockOSThread()
			done <- result{err: fmt.Errorf("open Pod network namespace: %w", err)}
			return
		}
		defer unix.Close(fd)
		if err := want.check(fd); err != nil {
			runtime.UnlockOSThread()
			done <- result{err: err}
			return
		}
		if err := unix.Setns(fd, unix.CLONE_NEWNET); err != nil {
			runtime.UnlockOSThread()
			done <- result{err: fmt.Errorf("enter Pod network namespace: %w", err)}
			return
		}
		err = fn()
		if unix.Setns(home, unix.CLONE_NEWNET) == nil {
			runtime.UnlockOSThread() // back in the host namespace: reusable
		} // else the thread stays locked and is retired with the goroutine
		done <- result{err: err}
	}()
	r := <-done
	return r.err
}

// BindPodHTTP reserves the HTTP port in path without listening. An empty path
// means HTTP is disabled and returns (nil, nil). On success the caller owns
// the close-on-exec file and must close it or transfer ownership to ActivatePodHTTP.
// The Pod is trusted by its name: a dedicated Pod, whose identity is known, is
// bound through BindPodHTTPIdentified.
func BindPodHTTP(path string) (*os.File, error) {
	return BindPodHTTPIdentified(path, NetNSIdentity{})
}

// BindPodHTTPIdentified is BindPodHTTP for a Pod whose network namespace has a
// known identity: a non-zero want must be the namespace file's device and
// inode, or nothing is bound.
func BindPodHTTPIdentified(path string, want NetNSIdentity) (*os.File, error) {
	if path == "" {
		return nil, nil
	}
	var file *os.File
	err := inNetNS(path, want, func() error {
		// Ask Go's TCP listener selection for the wildcard address family,
		// including its IPv4-mapped IPv6 capability and fallback rules.
		probe, err := net.Listen("tcp", ":0")
		if err != nil {
			return err
		}
		addr := probe.Addr().(*net.TCPAddr)
		family := unix.AF_INET6
		if addr.IP.To4() != nil {
			family = unix.AF_INET
		}
		if err := probe.Close(); err != nil {
			return err
		}
		fd, err := unix.Socket(family, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, unix.IPPROTO_TCP)
		if err != nil {
			return err
		}
		defer func() {
			if fd >= 0 {
				_ = unix.Close(fd)
			}
		}()
		if err = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
			return err
		}
		var sa unix.Sockaddr = &unix.SockaddrInet4{Port: HTTPPort}
		if family == unix.AF_INET6 {
			if err = unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY, 0); err != nil {
				return err
			}
			sa = &unix.SockaddrInet6{Port: HTTPPort}
		}
		if err = unix.Bind(fd, sa); err != nil {
			return err
		}
		file = os.NewFile(uintptr(fd), "pod-http")
		fd = -1
		return nil
	})
	return file, err
}

// ActivatePodHTTP consumes file on every outcome and returns an owned listener.
// A nil file represents a Pod without HTTP and returns (nil, nil). A non-zero
// want must be the identity of the network namespace the socket lives in; a
// socket of any other namespace is refused and closed.
func ActivatePodHTTP(file *os.File, want NetNSIdentity) (net.Listener, error) {
	if file == nil {
		return nil, nil
	}
	defer file.Close()
	fd := int(file.Fd())
	if err := want.checkSocket(fd); err != nil {
		return nil, err
	}
	typ, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil {
		return nil, fmt.Errorf("HTTP socket type: %w", err)
	}
	protocol, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_PROTOCOL)
	if err != nil {
		return nil, fmt.Errorf("HTTP socket protocol: %w", err)
	}
	accepting, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
	if err != nil {
		return nil, fmt.Errorf("HTTP socket state: %w", err)
	}
	addr, err := unix.Getsockname(fd)
	if err != nil {
		return nil, fmt.Errorf("HTTP socket address: %w", err)
	}
	valid := false
	switch a := addr.(type) {
	case *unix.SockaddrInet4:
		valid = a.Port == HTTPPort && a.Addr == [4]byte{}
	case *unix.SockaddrInet6:
		valid = a.Port == HTTPPort && a.Addr == [16]byte{} && a.ZoneId == 0
	}
	if typ != unix.SOCK_STREAM || protocol != unix.IPPROTO_TCP || accepting != 0 || !valid {
		return nil, fmt.Errorf("invalid bound HTTP socket")
	}
	if err := unix.Listen(fd, unix.SOMAXCONN); err != nil {
		return nil, fmt.Errorf("listen on HTTP socket: %w", err)
	}
	listener, err := net.FileListener(file)
	if err != nil {
		return nil, fmt.Errorf("activate HTTP socket: %w", err)
	}
	return listener, nil
}

// httpInput is the argument handle receives for one HTTP request.
type httpInput struct {
	Method       string              `json:"method"`
	URL          string              `json:"url"`
	Headers      map[string]string   `json:"headers"`
	HeaderValues map[string][]string `json:"headerValues,omitempty"`
	Body         *string             `json:"body,omitempty"`
	// BodyBase64 holds a body that is not UTF-8, and Body is then empty: a
	// string cannot carry its bytes without loss.
	BodyBase64 []byte `json:"bodyBase64,omitempty"`
	// Lost stands in place of Body where such a body is too large as Base64:
	// its text, each byte that is not UTF-8 as U+FFFD. The name is as long as
	// "body", so that the input is no longer for saying that bytes were lost.
	Lost *string `json:"lost,omitempty"`
}

// encodeInput writes input with body in the first of these forms that is within
// the limit on an input: with headerValues and then without, and each time, for
// a body that is not UTF-8, as Base64 and then as text. When none is, the last
// is returned, which is refused as too large.
func encodeInput(input httpInput, body []byte) (encoded []byte, err error) {
	text := string(body)
	var forms []httpInput
	if utf8.Valid(body) {
		input.Body = &text
		forms = []httpInput{input}
	} else {
		whole, lost := input, input
		whole.Body, whole.BodyBase64 = new(string), body
		lost.Lost = &text
		forms = []httpInput{whole, lost}
	}
	for _, values := range []bool{true, false} {
		if !values && input.HeaderValues == nil {
			break
		}
		for _, form := range forms {
			if !values {
				form.HeaderValues = nil
			}
			encoded, err = json.Marshal(form)
			if err != nil || len(encoded) <= hostproto.MaxJSONBytes {
				return encoded, err
			}
		}
	}
	return encoded, err
}

// httpOutput is what handle returns. A string body is sent as it is, a missing
// or null one is empty, and any other JSON value is sent as JSON.
type httpOutput struct {
	Status  int                        `json:"status"`
	Headers map[string]json.RawMessage `json:"headers"`
	Body    json.RawMessage            `json:"body"`
}

type httpFront struct {
	sandboxID string
	direct    DirectInvoke
	// answerTime is how long a request waits for its answer
	// (timing.Times.HTTPAnswerTime).
	answerTime time.Duration
	requests   atomic.Uint64

	responseMu sync.Mutex
	responses  map[net.Conn]func()
}

type responseConnKey struct{}

// holdResponse gives the reservation to the HTTP/1 connection, which has one
// active request at a time. Only connections with a reservation are recorded.
func (f *httpFront) holdResponse(ctx context.Context, release func()) bool {
	conn, ok := ctx.Value(responseConnKey{}).(net.Conn)
	if !ok {
		return false
	}
	f.responseMu.Lock()
	f.responses[conn] = release
	f.responseMu.Unlock()
	return true
}

func (f *httpFront) responseConnState(conn net.Conn, state http.ConnState) {
	if state != http.StateIdle && state != http.StateClosed {
		return
	}
	// net/http has finished or abandoned the final write. The next request
	// on this connection, if any, is handled only after StateIdle returns.
	f.responseMu.Lock()
	release := f.responses[conn]
	delete(f.responses, conn)
	f.responseMu.Unlock()
	if release != nil {
		release()
	}
}

func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			continue
		}
		return false
	}
	return true
}

func validHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == 0x7f || c < 0x20 && c != '\t' {
			return false
		}
	}
	return true
}

func (f *httpFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxHTTPBodyBytes+1))
	if err != nil {
		http.Error(w, "runv8: read request body failed", http.StatusBadRequest)
		return
	}
	if len(body) > maxHTTPBodyBytes {
		http.Error(w, "runv8: request body exceeds 512 KiB", http.StatusRequestEntityTooLarge)
		return
	}
	input := httpInput{Method: r.Method, URL: "http://" + r.Host + r.URL.RequestURI(), Headers: map[string]string{}}
	for name, values := range r.Header {
		name = strings.ToLower(name)
		separator := ", "
		if name == "cookie" {
			separator = "; "
		}
		input.Headers[name] = strings.Join(values, separator)
		if len(values) > 1 {
			if input.HeaderValues == nil {
				input.HeaderValues = make(map[string][]string)
			}
			input.HeaderValues[name] = append([]string(nil), values...)
		}
	}
	encoded, err := encodeInput(input, body)
	if err != nil {
		http.Error(w, "runv8: encode request failed", http.StatusInternalServerError)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), f.answerTime)
	defer cancel()
	id := fmt.Sprintf("front-%.12s-%d", f.sandboxID, f.requests.Add(1))
	// net/http recovers a panic of its handler and goes on serving. The request
	// runs in the Manager's own process and may panic holding its locks, so it
	// runs in a goroutine of its own, where nothing recovers a panic: the process
	// ends with the panic's message, its stack and exit status 2. The handler
	// waits for it here.
	var (
		result  hostproto.InvokeResult
		release func()
		code    string
		invoked = make(chan struct{})
	)
	go func() {
		result, release, code, _ = f.direct(ctx, f.sandboxID, id, string(encoded))
		close(invoked)
	}()
	<-invoked
	if release != nil && !f.holdResponse(r.Context(), release) {
		// When called outside this HTTP server, the handler owns the output.
		defer release()
	}
	if code != "" {
		writeInvokeError(w, code)
		return
	}
	var output httpOutput
	if err := json.Unmarshal([]byte(result.OutputJSON), &output); err != nil {
		http.Error(w, "runv8: handle must return {status, headers, body}", http.StatusBadGateway)
		return
	}
	status := output.Status
	if status == 0 {
		status = http.StatusOK
	}
	if status < 200 || status > 599 {
		http.Error(w, "runv8: handle returned an invalid status", http.StatusBadGateway)
		return
	}
	responseHeaders := make(http.Header)
	names := make([]string, 0, len(output.Headers))
	for name := range output.Headers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if !validHeaderName(name) {
			http.Error(w, "runv8: handle returned invalid headers", http.StatusBadGateway)
			return
		}
		var value string
		var values []string
		if bytes.Equal(bytes.TrimSpace(output.Headers[name]), []byte("null")) {
			http.Error(w, "runv8: handle returned invalid headers", http.StatusBadGateway)
			return
		}
		if json.Unmarshal(output.Headers[name], &value) == nil {
			values = []string{value}
		} else {
			var items []json.RawMessage
			if err := json.Unmarshal(output.Headers[name], &items); err != nil {
				http.Error(w, "runv8: handle returned invalid headers", http.StatusBadGateway)
				return
			}
			for _, item := range items {
				if bytes.Equal(bytes.TrimSpace(item), []byte("null")) || json.Unmarshal(item, &value) != nil {
					http.Error(w, "runv8: handle returned invalid headers", http.StatusBadGateway)
					return
				}
				values = append(values, value)
			}
		}
		for _, value := range values {
			if !validHeaderValue(value) {
				http.Error(w, "runv8: handle returned invalid headers", http.StatusBadGateway)
				return
			}
			responseHeaders.Add(name, value)
		}
	}
	if len(responseHeaders.Values("Content-Type")) > 1 {
		http.Error(w, "runv8: handle returned invalid headers", http.StatusBadGateway)
		return
	}
	var payload []byte
	var text string
	switch {
	case result.Body != nil:
		payload = result.Body
	case len(output.Body) == 0 || string(output.Body) == "null":
	case json.Unmarshal(output.Body, &text) == nil:
		payload = []byte(text)
	default:
		payload = output.Body
		if _, set := responseHeaders["Content-Type"]; !set {
			responseHeaders.Set("Content-Type", "application/json")
		}
	}
	for name, values := range responseHeaders {
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

func writeInvokeError(w http.ResponseWriter, code string) {
	status := http.StatusBadGateway
	switch code {
	case api.CodeFailedPrecondition, api.CodeUnavailable, api.CodeResourceExhausted:
		status = http.StatusServiceUnavailable
	case api.CodeInvokeDeadlineExceeded, api.CodeInvokeQueueDeadlineExceeded, api.CodeInvokeWaitExceeded,
		api.CodeDeadlineExceeded:
		status = http.StatusGatewayTimeout
	case api.CodeJSException, api.CodeInvalidResult:
		status = http.StatusInternalServerError
	}
	http.Error(w, "runv8: "+http.StatusText(status), status)
}

// serveHTTPWith serves front on listener. The returned channel receives the
// error that ends the accepting, once, and is then closed: the Front's run
// reads it, since a Front that does not accept any more serves nothing.
func serveHTTPWith(listener net.Listener, front *httpFront, readHeaderTimeout time.Duration) (*http.Server, <-chan error) {
	front.responses = make(map[net.Conn]func())
	server := &http.Server{
		Handler:           front,
		ReadHeaderTimeout: readHeaderTimeout,
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return context.WithValue(ctx, responseConnKey{}, conn)
		},
		ConnState: front.responseConnState,
		// The size of the headers is the bound, as it was before net/http
		// began to refuse more than 500 values: no more than this fit in it.
		MaxHeaderValueCount: http.DefaultMaxHeaderBytes,
	}
	ended := make(chan error, 1)
	go func() {
		ended <- server.Serve(listener)
		close(ended)
	}()
	return server, ended
}
