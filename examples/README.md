# Running JS as a Deployment and Service

Prerequisite: runv8 is installed by the steps in `deploy/README.md`. Run the commands at the root of the repository.

```sh
K="sudo /usr/local/bin/k3s kubectl"
```

## 1. Build an image from JS and import it into k3s

```sh
sudo ./bin/runv8-image -t runv8-http:1 --import examples/http.js
```

The last line shows the image name: `docker.io/library/runv8-http:1@sha256:...`

With CRI-O there is no `--import`, here and in step 4; see [With CRI-O](../deploy/README.md#with-cri-o) for how to load the image. Without k3s, set `K=kubectl`.

## 2. Create the Deployment and Service

```sh
$K apply -f examples/http.yaml
$K get pods -l app=runv8-http
```

In a few seconds both are `1/1 Running`.

## 3. curl the ClusterIP

```sh
IP=$($K get svc runv8-http -o jsonpath='{.spec.clusterIP}')
curl -i http://$IP/hello
curl -X POST -d 'abc' http://$IP/post
```

The output you should see:

```
HTTP/1.1 200 OK
Content-Type: text/plain; charset=utf-8
...
hello from runv8: GET http://10.43.x.x/hello (request N in this isolate)
hello from runv8: POST http://10.43.x.x/post (request M in this isolate)
```

`request N` is a running number for each Pod (each isolate). The Pod's readiness probe asks for `/healthz`, which `handle` answers without counting it, so probes do not move the number. The Service spreads requests over the 2 Pods, so if you call several times, the numbers advance separately.

When you bring an example that already runs up to date, import it under a new tag and set that image on the Deployment, as in step 4. Importing it again under the same tag does not replace the Pods that run: an earlier `http.js` counts the requests of the probes too.

`console.log` appears in `kubectl logs`:

```sh
$K logs -l app=runv8-http --prefix
# [pod/runv8-http-.../app] runv8 http example: module loaded
```

`console.log`, `console.info`, `console.debug`, `console.dir`, `console.dirxml`, `console.table`,
`console.group` and `console.groupCollapsed` write to stdout, all in the same way: `table` draws no table
and `group` indents nothing. `console.error`, `console.warn`, `console.trace` and `console.assert` write to
stderr. `trace` writes `Trace`, followed by `: ` and its arguments if it has any. When its first argument is
missing or falsy, `assert` writes `Assertion failed`, followed by `: ` and the remaining arguments if any.
`console.groupEnd`, `clear`, `count`, `countReset`, `time`, `timeEnd`, `timeLog`, `timeStamp`, `profile`
and `profileEnd` can be called and do nothing. What is said below about the output of `console.log` and
`console.error` holds for every function that writes.

When a module fails to load, `handle` throws, or what it returns cannot be sent as JSON, the reason is a
`[runv8]` line on stderr in the same log. It is bounded like the output of `console.error`, and may be dropped like it.
When a module fails to load, `[location from exception]` marks a location that V8 saved with the exception, usually
where an Error was created, which can differ from where it was thrown. Syntax errors found while the module is
compiled, and what `handle` throws, have no such mark.

## 4. Replace it with your own JS

Edit `examples/http.js` or make another file, import it with a different tag, and `apply` with the `image:` in `examples/http.yaml` changed to match.

```sh
sudo ./bin/runv8-image -t runv8-http:2 --import my.js
$K set image deployment/runv8-http app=runv8-http:2
```

The shape of the JS (the shape for now):

```js
export function handle(request) {
  // request = { method, url, headers, headerValues, body }  the names of the HTTP headers are lowercase, body is a string
  return { status: 200, headers: { "content-type": "text/plain" }, body: "hi\n" };
  // a string body is sent as it is, a missing or null one is empty, any other value is sent as JSON
}
```

Write the response fields as `status`, `headers` and `body`. runv8 currently accepts other capitalizations, such as `Status`, but do not rely on that, and do not write the same field twice with different capitalizations. Other fields are not used, but the whole result is turned into JSON first, so a value there that cannot be sent as JSON, such as a BigInt, fails the request. An object with none of the three, or `null`, gives a 200 with an empty body. The response to a HEAD request, and one with status 204 or 304, is sent without its body.

The readiness probe in `examples/http.yaml` asks for `/healthz`: the Pod becomes Ready only if your `handle` answers it with a status from 200 to 399.

Give your own Deployments a readiness probe and a liveness probe. Without a readiness probe, a Pod can stay Ready, and keep receiving requests from the Service, while nothing answers it (for example just after a Manager restart). With a liveness probe, kubelet restarts a container that goes on not answering. Make it slower to give up than the readiness probe, so that a briefly busy Pod only leaves the Service:

```yaml
        readinessProbe:
          httpGet: {path: /healthz, port: 8080}
          periodSeconds: 1
          timeoutSeconds: 1
          failureThreshold: 1
        livenessProbe:
          httpGet: {path: /healthz, port: 8080}
          periodSeconds: 10
          timeoutSeconds: 5
          failureThreshold: 3
```

A probe is an ordinary request that calls `handle`, so answer it cheaply. A restarted container loads its module again, and what it held in memory is gone.

What `handle` returns is turned into JSON. In an object, symbol keys are skipped, and an enumerable property is
left out when its value, after its `toJSON` if it has one, is `undefined`, a function or a symbol.
The request fails when the whole result is one of those three, when an array holds one of them, has a hole or has
an enumerable property or a symbol key besides its elements, and for `NaN`, `Infinity`, a BigInt, a Promise, a symbol made
into an object with `Object()`, a cycle, or more than 512 levels. For a `Proxy` around an array,
only the keys that `Reflect.ownKeys` lists and that have a property descriptor count, so holes are left out. The
enumerable string keys among them are written as the properties of an object, and the request fails if the value of one
becomes `undefined`, a function or a symbol. It also fails if there is a symbol key among them, even one that is not
enumerable. Getters, `toJSON` and the traps of a Proxy run while the result is turned into JSON. If conversion fails
and the isolate keeps running, their changes remain.

The values of `headers` are strings. For a name with more than one field line, `headerValues` also holds an array of strings in order of arrival.
When no name has more than one field line, `headerValues` is omitted.
When the input JSON would exceed the size limit, `headerValues` is left out of it before it is sent; a request that is still too large is refused.
The `headers` of a response accept a string or an array of strings, and each value of an array is sent as a separate field line.

To use the Pod's environment variables, declare two or more
required parameters, as in `export function handle(request, env)`. For a Pod with
environment variables set, `env` is passed as a read-only object you can look up by name,
and it includes values referenced from a ConfigMap or a Secret.
When no environment variables are set, the second argument is not passed. Only the parameters before
the first one with a default value, or before a rest parameter, count: `handle.length` must be 2 or more.
The decision uses the fact that the function's own `length` is a numeric data property, and the second argument is not passed to a Proxy
or a bound function.

Current limits:

- `handle` is synchronous only: it cannot return a Promise, so it cannot be an `async` function, and the module cannot use `await` outside a function. There is no `fetch` and no timer. The only API added to JavaScript's own is `console`, as above.
- Promise callbacks that can run when the module has loaded, or when the result of `handle` has been made, run then, within the time of the load or of the call (each 1 second by default, see [Times](../deploy/README.md#times)) and the same limits on output. They cannot change that result, but what they change in the module is there for the next call. runv8 writes no line about an error thrown in one of them.
- The output of `console.log` / `console.error` may be dropped when it backs up. runv8 tries to report the number dropped in the Pod's log (`kubectl logs`), as a `[runv8] dropped=N` line before the next entry it writes there, or when the container ends. That line needs room in the same output, so it can be missing too, above all at the end of a container's log. One call of `console.log` / `console.error`, or one `[runv8]` line about a failure, counts as one entry, even if it contains newlines. The number does not include output that runv8 had written and that was lost before the container runtime read it.

  One entry holds at most 1024 bytes: a string given to `console.log` or `console.error` that is longer by itself shows as `[large string]`, and arguments that are longer together are cut off there. The text of a long exception is cut off, with `…` at the end. It holds at most 32 arguments: ` …` stands for the rest, where there is room for it. One run of `handle` keeps at most 64 entries and 8 KiB.

  Separately from this, each run of a container has an allowance of what it may emit, refilled at 250 lines and 64 KiB per second. It can store up to 128 lines and 32 KiB while it is quiet, and is refilled when a run of `handle` begins, not during it. While the line allowance is 1 or more and the byte allowance is positive, the next entry passes, unless it is over one of the limits above or the time of the call is over. It passes even if it uses more than is left (an entry with 1024 newlines passes as 1025 lines). The excess is taken from what is refilled later: until the allowance has recovered, the entries that follow are dropped. If a line is about 262 bytes (64 KiB / 250) or less, the line limit takes effect first, and if you keep emitting 400 lines per second, about 37.5% are dropped in the steady state when no other limit is reached. For longer lines, the byte limit (64 KiB per second) takes effect first. `console.log`, `console.error` and the `[runv8]` lines about failures share the allowance, so once it has run out, entries of all three can be dropped.
- With the containerd of k3s, what a container writes to stdout and stderr while k3s is stopped can wait in a pipe for each of the two and appear in `kubectl logs` once k3s is back. A pipe normally holds 64 KiB, and what does not fit can be dropped. When the container ends, runv8 waits only briefly for a reader: what is unread is lost if the pipe closes before one is back.
- Each call of `handle` has 1 second by default (`request.run_time`, see [Times](../deploy/README.md#times)) to finish, with the Promise callbacks that run after it. The Host discards an answer that is not ready by then. If the Host stops the call for exceeding that limit, the container exits with code 1 and, with the default restart policy, kubelet restarts it.

  A call can be stopped later than that when the node is too busy to run the Host's threads in time, or has suspended them. Some functions built into JavaScript can delay stopping a call too, sometimes indefinitely: `Array.prototype.includes` on an object with a very large `length`, for example, or an `apply` that keeps calling itself. So can a loop of shorter calls. Meanwhile other calls on the same thread of the Host may time out.

  After reading the HTTP request and encoding it as JSON, runv8 allows 5 seconds by default for queueing and execution (`request.queue_time` plus `request.run_time`). This excludes the time spent receiving the request body and sending the response. The Host starts a call only if the whole running time, 1 second by default, remains, so by default a call that has waited more than about 4 seconds (`request.queue_time`) does not run.

  By default, runv8 allows 40 seconds after the 5-second deadline before treating an unanswered call as overdue.
  For a call the Manager sends to the Host, that wait starts when the Manager finishes writing it if that is later.
  The Manager counts the last `host.check_interval` (10 seconds by default) in read periods and can add up to
  one more interval's worth of periods while data from the Host remains unread. For a call the Host accepts
  itself, the Manager asks the Host whether any call is overdue. It sends the next check one `host.check_interval`
  after the previous reply, so the check schedule and the time to get a reply can delay detection. Delays in the
  Manager itself can lengthen either wait. See [When runv8 gives up a Host](../deploy/README.md#when-runv8-gives-up-a-host).

  When the Manager gives up a Host, all app containers running on that Host stop. Once the Manager confirms
  that the Host has exited, it records exit code 137 for each app container assigned to that Host whose exit
  it has not already confirmed.
- The Pod listens on 8080 (fixed). Set the Service's `targetPort` to 8080.
- A `runv8-shared` Pod that has `resources.limits` (CPU or memory) after LimitRange defaults are applied is rejected with `pod_limits_declared` when its sandbox is created. In a namespace where a LimitRange adds default CPU or memory limits, the Pod is rejected the same way because of the limits that were added, even if it wrote none, so use `runv8-dedicated` there. `runv8-dedicated` is the opposite: after defaults are applied it needs both CPU and memory, with memory of 192 MiB or more, or it is rejected with `pod_limits_required`. The reason (which limit and its value) appears in the events of `kubectl describe pod`. For details, see [the Limits section of README.md](../README.md#limits-shared-and-dedicated-pods-take-opposite-rules). If a shared Host fails, all app containers running on it stop together ([Sharing a Host in README.md](../README.md#sharing-a-host-what-to-expect)). The request body is at most 512 KiB.
- A Pod serves HTTP only with exactly one running app container.

## Modules written the way Cloudflare Workers are

A module that does not export `handle` and whose default export is an object with a `fetch` method
runs as a Worker does:

```js
export default {
  async fetch(request, env, ctx) {
    return new Response("Hello " + request.url);
  },
};
```

A module that exports `handle` runs as described above, and sees none of what follows.

A Worker can use top-level `await` to initialize values before serving requests.

```js
const greeting = await new Promise(resolve => queueMicrotask(() => resolve("Hello")));

export default {
  fetch() {
    return new Response(greeting);
  },
};
```

The module fails to load if its evaluation Promise rejects or is still pending after the
microtask queue drains. Evaluation and its microtasks count toward `container.initialize_time`.
Outgoing `fetch()`, binding `get()` and timers require a request. Each Worker consists of a
single module. Static imports and re-exports from other modules are rejected.
See [initialization time](../deploy/README.md#times) and the `import()` rules below.

- Workers have `Headers`, `Request` (`method`, `url`, `headers`), `Response`
  (`new Response(body, init)`, `status`, `statusText`, `ok`, `headers`, `clone()`, `Response.json()`),
  [`fetch()`](#fetch) and `console`. Both `Request` and `Response` have
  [`body`, `bodyUsed`, `arrayBuffer()`, `bytes()`, `text()` and `json()`](#http-bodies).
  Incoming request headers are read-only.
- [`TextEncoder`, `TextDecoder`, `atob()` and `btoa()`](#utf-8-and-base64) are available both
  while the module loads and while it handles requests.
- [`URL` and `URLSearchParams`](#url-and-urlsearchparams) are available at module load and
  during requests.
- [Web Crypto](#web-crypto) is available at module load and during requests.
- [Readable streams](#readable-streams) are available at module load and during requests.
- Use `new DOMException(message, name)` to create an error with `name`, `message`, `code` and a V8
  error stack. It is initialized together with [the event and abort globals](#events-and-abort-signals)
  when one of them is first read, including through a property descriptor. The globals are
  non-enumerable.
- `env` holds the Pod's environment variables and its [bindings](#bindings), read-only; it is empty
  when the Pod has neither.
- The module's `fetch` may be `async`, and may wait for `fetch()`, for [`get()`](#bindings) and for
  timers: `setTimeout`,
  `setInterval`, `clearTimeout` and `clearInterval` are there. While one request waits, the others of
  the Pod run. `queueMicrotask` is there too; what it queues runs before the Pod's next request or
  timer does. A Promise made in one request may be settled in another.
- A request has 1 second of running time in all, waiting not counted, and may wait until 30 seconds
  after its start. These are the defaults of `request.run_time` and `request.wait_time` (see
  [Times](../deploy/README.md#times), also for what else to change when you make them longer). A
  request that exhausts its running time gets HTTP 504 and the container exits. When runv8 ends a
  request's wait because its wait time has expired, it sends HTTP 504, leaves the container running
  and tries to report the wait timeout in a `[runv8]` log line. If the container starts to shut down
  before runv8 determines the result, a waiting request can get HTTP 503 even after runv8 detects
  that its wait time has expired. For example, another request can exhaust its running time and end
  the container. When one request settles a Promise that another waits for, the resulting callbacks
  count toward the first request's running time. If they exhaust it, the first request can get
  HTTP 504 and the container is restarted.
- A request may have 10,000 timers at a time by default (`request.max_timers`), counting
  `setTimeout()`, `setInterval()` and `AbortSignal.timeout()` together. The timers end when the
  request is answered or times out. A timer due at or after the answer deadline counts toward
  the limit and never fires. Only timers from `setTimeout()` and `setInterval()` can be cleared.
  All three timer functions throw during module load. `queueMicrotask` can be used then.
  An exception from a timer or microtask callback is logged as a `[runv8]` line. The request
  and any interval continue, and any Promise the callback returns is ignored.
- `new Request()`, `Request.clone()`, `Response.redirect()`, `ctx.waitUntil()`,
  `ctx.passThroughOnException()`, WebSocket responses, `setImmediate`, `scheduler` and asynchronous
  `WebAssembly` are unavailable. Asynchronous I/O is limited to outgoing `fetch()` and binding reads.
- `statusText` is kept on the Response but not sent, and neither are its `Content-Length` and
  `Transfer-Encoding` headers: the server sets those. A `Content-Type` appended twice gets the
  502 below for invalid headers.
- The other limits above (logs, how long a request may wait to start, Pods), and the table below,
  hold for the module's `fetch` as for `handle`. Each call to it and each firing of a timer has its
  own limit of 64 log entries and 8 KiB, shared with all microtasks that run in the same turn.
  A `fetch` of the module that throws, rejects or returns something else than a Response gets the
  500, and the `[runv8]` line says `fetch`. For a rejection, as an `async` `fetch` that throws gives,
  and for what a microtask threw, the line marks its location, when it has one, with
  `[location from exception]`. The next rule covers `import()` calls that runv8 rejects as
  unsupported. When V8 rejects an `import()` itself, as with `import(Symbol())`, the usual
  rejection rules apply.
- If runv8 rejects an `import()` as unsupported, the rejection counts against the Workers request
  whose code used it. A request still awaiting an answer gets the 502 below for that rejection if
  its `fetch` returned a value or Promise and runv8 can decide the result before its deadline.
  This applies even if the code catches the rejection and returns a successful Response, or if the
  request's Promise callback or `await` continuation runs during another request.
- A module with `fetch` fails to load if runv8 rejects an `import()` as unsupported during the
  load, including in a Promise callback or `await` continuation, even if the module catches the
  rejection. In a module with `handle`, a Promise callback queued at load time runs after runv8
  has judged the load and receives the rejection then. If a module with `fetch` registers a
  callback as it loads and a later request makes it run, an `import()` that runv8 rejects as
  unsupported in that callback counts against the request that makes it run.

### URL and URLSearchParams

`request.url` gives the original URL string supplied to the Worker. Use `new URL(request.url)`
to read its parsed components or to build another URL. These globals are scoped to Workers-style
modules. A module that exports `handle` receives the `handle` input described above.

| API | Behavior |
| --- | --- |
| `new URL(input, base)`, `URL.parse(input, base)`, `URL.canParse(input, base)` | Parse an absolute URL or resolve a relative reference against a base. For a URL that cannot be parsed, the constructor throws `TypeError`, `parse()` returns `null`, and `canParse()` returns `false`. String conversion errors propagate in all three forms. |
| URL properties | Read `origin` and read or set `href`, `protocol`, `username`, `password`, `host`, `hostname`, `port`, `pathname`, `search` and `hash`. `href`, `toString()` and `toJSON()` give the serialized URL. |
| `URLSearchParams` | Create an ordered list from a query string, a record or an iterable of pairs. Repeated names are kept. Use `getAll()` to read all their values, `size` to count pairs, and `toString()` to get form-encoded text without the leading `?`. |
| `url.searchParams` | Read or edit the URL's query through the same object. Edits update the URL and can re-encode the query, for example by changing `%20` to `+`. Assigning `url.search` or `url.href` updates the object. |

```js
export default {
  fetch(request) {
    const incoming = new URL(request.url);
    const items = new URL("./items", "https://api.example.com/v1/");
    for (const tag of incoming.searchParams.getAll("tag")) {
      items.searchParams.append("tag", tag);
    }
    return Response.json({ path: incoming.pathname, items: items.href });
  },
};
```

`fetch(url)` converts a `URL` object to a string and applies the [outgoing URL rules](#the-request).
The parser also accepts URLs such as `file:///tmp/items`, while `fetch()` requires HTTP or HTTPS.
A `URLSearchParams` body passed to `fetch()` or `new Response()` is converted to text and gets the
default `text/plain;charset=UTF-8` content type. To send it as a form body, set `Content-Type`
to `application/x-www-form-urlencoded;charset=UTF-8` explicitly.

URL and query processing use the Worker's heap and count toward `container.initialize_time`
during module load or `request.run_time` during a request. See [Times](../deploy/README.md#times).

### UTF-8 and Base64

- `new TextEncoder().encode(text)` returns a new UTF-8 `Uint8Array`. Omit the argument or pass
  `undefined` to encode an empty string. Other values are converted to strings, and unpaired
  UTF-16 surrogates are replaced with U+FFFD.
- `encoder.encodeInto(text, destination)` requires both arguments and a `Uint8Array` backed by
  a fixed-length buffer, including a fixed-length `SharedArrayBuffer`. It returns
  `{ read, written }`, counting UTF-16 code units consumed and bytes written. It stops before
  a character whose bytes would exceed the view's available space and leaves unused bytes
  alone. A detached destination has zero capacity. The text argument is converted to a
  string, so an explicit `undefined` encodes the string `"undefined"`.
- `new TextDecoder(label, { fatal, ignoreBOM })` supports UTF-8 only. The default label is
  `utf-8`. The accepted labels are `utf-8`, `utf8`, `unicode-1-1-utf-8`, `unicode11utf8`,
  `unicode20utf8` and `x-unicode20utf8`, with ASCII case and leading or trailing ASCII
  whitespace ignored. Other labels throw a `RangeError` that names the supplied label.
  Instances of both `TextEncoder` and `TextDecoder` report `"utf-8"` in `encoding`.
- `decoder.decode(input, { stream })` returns a string from a fixed-length `ArrayBuffer`,
  `SharedArrayBuffer`, typed array or `DataView`. For a view, only its byte range is read.
  Omitted, `undefined` or detached input is treated as empty. Passing `null` as input throws
  `TypeError`. Both `decode()` and `encodeInto()` reject resizable and growable buffers and
  their views with `TypeError`.
- By default decoding replaces malformed UTF-8 with U+FFFD and strips a leading byte order
  mark. Set `fatal: true` to throw `TypeError` for malformed UTF-8 or `ignoreBOM: true` to keep
  the leading mark. With `stream: true`, the decoder carries an incomplete sequence over to
  its next call. Finish by calling `decode()` without `stream: true`, with or without a final
  input. The next call starts a new stream.
- `btoa(text)` treats each UTF-16 code unit from U+0000 through U+00FF as one byte and returns
  standard Base64 with padding. `atob(text)` returns a string with one code unit per decoded
  byte. It uses the standard Base64 alphabet, permits omitted padding and ignores ASCII
  whitespace. Invalid Base64 and code units above U+00FF passed to `btoa()` throw a
  `DOMException` named `InvalidCharacterError`. Both functions require one argument and
  convert it to a string. Passing a Symbol throws `TypeError`.

### Web Crypto

Workers-style modules have `crypto` and the `Crypto`, `SubtleCrypto` and `CryptoKey` interfaces.
You can call the APIs during module initialization, including with top-level `await`, and during
requests.

- `crypto.getRandomValues(array)` fills an integer typed array in place and returns the same
  array. It accepts clamped and BigInt integer typed arrays. Web Crypto limits each call to
  65,536 bytes. If `array.byteLength` exceeds that limit, the call throws `QuotaExceededError`
  before writing any bytes.
- `crypto.randomUUID()` returns a lowercase version 4 UUID string.
- `crypto.subtle.digest(algorithm, data)` resolves to an `ArrayBuffer` with the digest. The supported
  names are `SHA-256`, `SHA-384`, `SHA-512` and, for compatibility, `SHA-1`.
- `crypto.subtle.importKey("raw", keyData, algorithm, extractable, keyUsages)` imports an HMAC
  secret key as a `CryptoKey` with `sign` or `verify` usage, or both. HMAC supports the same
  four hash names. `crypto.subtle.sign()` resolves to the HMAC tag as an `ArrayBuffer`, and
  `crypto.subtle.verify()` resolves to a boolean indicating whether a supplied tag matches.

The `SubtleCrypto` methods return Promises. The work runs in the current JavaScript turn and
counts toward `container.initialize_time` during module load or `request.run_time` during a
request. See [Times](../deploy/README.md#times).

```js
const data = new TextEncoder().encode("Hello");
const digest = await crypto.subtle.digest("SHA-256", data);
const hex = Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");

export default {
  fetch() {
    return new Response(hex);
  },
};
```

JWK (`jwk`), PKCS 8 (`pkcs8`) and SPKI (`spki`) key imports are unavailable. AES, RSA,
elliptic-curve algorithms, encryption, decryption, key generation, export, derivation and wrapping
are also unavailable.

### Events and abort signals

- `new Event(type, { bubbles, cancelable, composed })` creates an event with `timeStamp` set to
  zero. `new EventTarget()` supports `addEventListener()`, `removeEventListener()` and
  `dispatchEvent()`. Dispatch is at the target only. Capture listeners run first, with
  registration order within each group. The options are `capture`, `once`, `passive` and
  `signal` for adding a listener, and `capture` for removing one. A signal removes its
  listeners when aborted and prevents registration if already aborted. A `null` listener signal
  throws `TypeError`. `stopPropagation()` skips the next group, and
  `stopImmediatePropagation()` skips all remaining listeners. Listener exceptions are logged and
  dispatch continues. A cancelable event makes `dispatchEvent()` return `false` if a non-passive
  listener calls `preventDefault()`. Legacy initialization with `initEvent()` is unavailable.
- `new AbortController()` gives you a `signal` with `aborted`, `reason`, `throwIfAborted()` and
  `onabort`. `controller.abort(reason)` aborts once. The default reason is an `AbortError`
  `DOMException`. A supplied value, including `null` or an object, is kept as-is and
  `throwIfAborted()` throws that value. The runtime dispatches a trusted, non-cancelable
  `abort` event. Manually dispatching an event named `abort` does not change the signal's state.
- Use the controller or the static methods to create a signal. `AbortSignal.abort(reason)`
  creates an already aborted signal without dispatching an event.
  `AbortSignal.any(iterable)` requires every input to be an `AbortSignal`. It uses the first
  already aborted input's reason in iteration order, or the reason of the first input to abort
  later. An empty iterable gives a signal that never aborts. Aborting a source ordinarily
  dispatches its event synchronously before those of its dependent signals, which run in creation
  order. Replacing an `onabort` listener keeps its registration position. Removing it and adding
  it again gives it a new position.
- `AbortSignal.timeout(ms)` aborts with a `TimeoutError` `DOMException` in a timer turn of the
  request that created it. The delay is required and is converted to a number and truncated to
  an integer from zero through `Number.MAX_SAFE_INTEGER`. Non-finite values, BigInts and values
  outside that range after truncation throw. Timers due at the same time as an abort timer in
  the same isolate run in registration order, with microtasks after each turn. A network result
  that arrives before a pending abort timer is due can be applied first. Results arriving at
  or after that time wait for the timer's turn.

### Readable streams

Workers can use `new ReadableStream(source, strategy)` to pass chunks between producers and
consumers in the same Worker. The source can provide `start(controller)`, `pull(controller)` and
`cancel(reason)`. `start` runs during construction. Once it succeeds, pulls run one at a time
as the queue or pending reads need more chunks. `ReadableStreamDefaultController` provides
`enqueue(chunk)`, `close()`, `error(reason)` and `desiredSize`. The default strategy counts each
chunk as one and has a `highWaterMark` of `1`. You can supply `highWaterMark` and `size(chunk)`
to set when the stream asks for more. Closing lets the reader drain the queue before it sees EOF.

- `stream.getReader()` or `new ReadableStreamDefaultReader(stream)` locks the stream to one
  reader. `stream.locked` reports the lock. `reader.read()` gives a Promise for the next
  `{ value, done }` result. `reader.closed` fulfills on close and rejects on error or if the
  lock is released before the stream ends. `reader.releaseLock()` rejects pending reads and
  leaves queued chunks for the next reader. Use `reader.cancel(reason)` while the stream is
  locked, or `stream.cancel(reason)` while it is unlocked. Cancellation discards queued chunks
  and waits for the source's cancellation result.
- `stream.tee()` locks the original and sends the same chunk values to both branches in order.
  Either branch can read to EOF first. Unread chunks accumulate in the slower branch's queue.
  If you cancel one branch, its cancellation waits for the other branch to cancel or for the tee
  to see EOF or an error from the source. If both branches cancel while the original is still
  readable, its `cancel` callback receives both reasons in branch order.
- A `for await (const chunk of stream)` loop uses the stream's `Symbol.asyncIterator` method,
  which is also available as `stream.values()`. The iterator holds a reader until EOF or a
  stream error. Exiting the loop early cancels the stream and releases the reader. Use
  `stream.values({ preventCancel: true })` to release the reader on early exit with queued chunks
  still available for the next reader.

Chunks can be JavaScript values, including `Uint8Array` chunks. Byte streams (`type: "bytes"`),
BYOB readers, `pipeTo()`, `pipeThrough()`, `WritableStream` and `TransformStream` are unavailable.
Stream code runs under the usual Worker time and heap limits.

### HTTP bodies

Accessing `request.body` or `response.body` repeatedly gives the same readable stream. Cloning a
response replaces its stream with a branch. Body streams from HTTP yield `Uint8Array` chunks.
An absent body gives `null` and keeps `bodyUsed` false, even after reading it as empty input.
An empty string supplied to `new Response("")` has a body.

- `new Response(body, init)` accepts a string, a fixed non-shared `ArrayBuffer` or a view of one,
  or an unread, unlocked `ReadableStream`. It copies the bytes in the supplied buffer or view's
  range. A string defaults to `content-type: text/plain;charset=UTF-8`. Supply a `Content-Type` for
  binary data when needed. A stream is used as supplied and must yield `Uint8Array` chunks. A
  response with status 204, 205 or 304 requires an absent body.
- For an unused body, accessing `body` or taking a reader leaves `bodyUsed` false. Reading or
  cancelling the stream uses the body, even if you later release the reader. `arrayBuffer()`,
  `bytes()`, `text()` and `json()` read the entire body. They reject with `TypeError` for a locked
  or used body. Returning a response from the Worker also consumes its body. If a stream yields
  a chunk of the wrong type, consumption fails with `TypeError` and runv8 cancels the live branch.
- `arrayBuffer()` and `bytes()` preserve the bytes. `text()` and `json()` decode UTF-8 across chunk
  boundaries, replace invalid sequences and skip a leading byte order mark. If an incoming request's
  invalid UTF-8 body is too large with its URL and headers to pass on byte for byte, `arrayBuffer()`,
  `bytes()` and forwarding the body with `fetch()` fail before consuming it. A stream read of that
  body fails as well. On the unread body, `text()` and `json()` can still use the text with replacement
  characters.
- Call `response.clone()` while the body is unlocked and unused. It copies the headers and gives
  the response and clone separate body branches. Read either to EOF first, or read both together.
  Their byte chunks can be edited independently. Unread chunks build up in the slower branch.
  Cancelling one branch leaves the other readable. Cancelling both live branches cancels the source.

A Worker can echo the original bytes by returning the incoming stream:

```js
export default {
  fetch(request) {
    return new Response(request.body, {
      headers: { "content-type": "application/octet-stream" },
    });
  },
};
```

The stream API operates inside the Worker. runv8 reads the whole incoming HTTP body before calling
the Worker and collects the whole returned body before sending its HTTP response. An outgoing
`fetch()` can resolve at the headers, and its body yields bytes once runv8 has received the whole
upstream body. Uploading a stream as an outgoing `fetch()` body is unavailable.

The incoming body limit is 512 KiB. The 1 MiB output limit counts the whole JSON result for `handle`
and for a Worker response without a body. For a Worker response with a body, runv8 uses JSON if
UTF-8 text preserves the body bytes and the whole JSON result fits. Otherwise runv8 applies the
same limit to the raw body bytes plus the JSON for the status and headers. For example, a string
with many newlines may fit as raw UTF-8 bytes even when escaping the newlines makes its JSON too
large.

The memory available to hold an answer also limits what can be returned. A response from an
outgoing `fetch()` that the Worker returns to the client must fit both
`fetch.response_body` and the Worker output limit. Collecting a returned stream uses the call's
existing [running and waiting time](../deploy/README.md#times).

Use the Manager, Host, shim, units and `runv8-delegate-memory` wrapper from one release on each
node. Pairing a 0.2.0 Manager with this release's Host, or this release's Manager with a 0.2.0 Host,
fails at Host startup. With this release, binary responses work on connections the Host accepts
directly and on requests the Manager passes on.
See [installation and upgrades](../deploy/README.md#installing-on-a-single-node).

### `fetch()`

A module of this shape can send HTTP and HTTPS requests of its own:

```js
export default {
  async fetch(request) {
    const reply = await fetch("http://backend:8080/items", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ url: request.url }),
    });
    if (!reply.ok) return new Response("backend said " + reply.status, { status: 502 });
    return Response.json(await reply.json());
  },
};
```

#### The request

- The forms are `fetch(url)`, `fetch(url, init)`, `fetch(request)`, `fetch(request, init)` and
  `fetch(url, request)`, where `request` is the one the module was given (there is no `new Request()`
  yet). With a Request, its method, headers and body are used where `init` does not give them. A
  body taken from the Request counts as read. The `url` argument can be a string or a [`URL`
  object](#url-and-urlsearchparams).
- `init` takes `method`, `headers`, `body` and `signal`. Any other option with a value, such as
  `redirect`, is refused. `signal` is read once, including when inherited, and must be an
  `AbortSignal`, `null` or `undefined`. The last two mean there is no signal.
- The URL is absolute, `http://` or `https://`, without a user name or password. The host is a name
  of ASCII letters, digits, `.`, `-` and `_` (write other names in their `xn--` form) or an IPv4
  address; IPv6 addresses are not supported yet. What follows `#` is dropped.
- `CONNECT`, `TRACE` and `TRACK` are refused, and a GET or HEAD cannot have a body.
- `body` is a string, or an `ArrayBuffer` or a view of one, whose bytes are copied when `fetch()` is
  called. Any other value is turned into a string, so use `JSON.stringify` for JSON. A string body
  gets `content-type: text/plain;charset=UTF-8` unless you set one. Streams and `SharedArrayBuffer`
  are refused.
- runv8 decides these headers itself, and leaves yours out without an error: `Accept-Encoding`,
  `Connection`, `Content-Length`, `Expect`, `Host`, `Keep-Alive`, `Proxy-Connection`, `TE`,
  `Trailer`, `Transfer-Encoding` and `Upgrade`. No `User-Agent` is sent unless you set one.
- It always sends `Accept-Encoding: identity` and decompresses nothing: if a server compresses
  anyway, you get the compressed bytes.
- `fetch(request)` goes to `request.url`, the address the client asked for, which is usually this
  Pod's own Service: the request comes back, and can go round and round. To pass it on, give another
  URL, as in `fetch("http://backend:8080/items", request)`. The client's headers, `Cookie` and
  `Authorization` among them, go with it.

#### The response

- `fetch()` resolves when the head of the response has come, whatever the status: a 404 or a 500 is
  a response, not an error. Only a 101 and a status over 599 make it fail. `status`, `statusText`,
  `ok` and `headers` (which cannot be changed) are there; `url` and `redirected` are not.
- The headers that are only for the connection (`Connection`, `Keep-Alive`, `Proxy-Connection`,
  `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade` and those that the response's `Connection` header
  names) are not among `headers`. A header value is read as UTF-8, or byte by byte, as Latin-1,
  where it is not UTF-8. Values are always sent as UTF-8, so one that came as Latin-1 goes on in
  other bytes.
- Use `body` or one of the [body methods](#http-bodies) to read the response. You can clone it before
  the bytes arrive. A response to HEAD or with status 204, 205 or 304 has `body` set to `null`.
- Redirects are not followed, unlike the default in Workers: you get the 3xx with its `location`.
- You can return the response as it is (`return fetch("http://backend:8080/items")`), including
  compressed or other binary bodies, within the [response limits](#http-bodies).

#### Cancellation

- Pass a signal in `fetch(url, { signal })`. If it is already aborted or aborts while the request
  waits to start, the request is never sent. Until the headers are delivered, an abort rejects
  `fetch()` with the signal's reason. An attempt that has started may already have reached the
  server. Abort stops local delivery of its result, and the server may continue to process it.
  Releasing memory for a cancelled request can take time.
- Once `fetch()` has resolved, an abort can still stop reception of the body. A pending body
  read rejects with the signal's reason. An unread body or clone branch rejects a read with that
  reason even if the body arrived successfully. Such a read consumes the body, and returning
  that response from the Worker gives HTTP 500. A completed read keeps its result. Responses
  with no body can still be read. Cancelling a fetched body or its last live clone branch stops
  any reception still in progress and leaves the signal's state unchanged.
- The incoming `request.signal` is unavailable. A client disconnect does not dispatch an
  `abort` event in the Worker. When runv8 detects that the caller has gone, it can end the call
  and stop its outstanding work without settling its fetch promises. Aborting an outgoing signal
  cancels fetches using that signal or its dependents. Binding `get()` does not take a signal.

#### Limits

- Sent: a body of up to 512 KiB, and up to 144 KiB of method, URL and headers together, where each
  header counts 4 bytes more than its name and value. A single name may be up to 65,535 bytes; a
  `fetch()` with a longer one sends nothing and fails with
  `fetch() got a header name longer than 65,535 bytes`, unless something else of the request is
  refused first.
- Received: up to 128 KiB of headers and a body of up to 8 MiB (`fetch.response_body`). runv8
  receives the whole body even if you never read it, unless cancelled or cut short.
- A URL's path and query may be up to 65,534 bytes as they are sent, percent-encoded.
- Headers are at most 1,024 lines, in a request and in a response.
- One request to your module may call `fetch()` and [`get()`](#bindings) 50 times together
  (`fetch.requests_per_call`).
- By default up to six of those may be waiting for response headers or a file at a time
  (`fetch.concurrent_requests_per_call`). Further valid requests within the total limit wait
  their turn in the order you called them. Cancelling a fetch that is waiting for headers frees
  its concurrent slot. Cancellation never returns a slot in the total count.
- Within the total limit, runv8 charges the attempt and checks the outgoing request before it
  waits to start or rejects with an already aborted signal's reason. For example, an invalid
  URL fails with `TypeError` before the abort reason. Queued requests are checked again when
  they start.
- A `fetch()` has a time of its own (`fetch.response_time`), from when it is started, after any
  wait for its turn, until its whole response has come. Looking up the name, connecting and TLS are
  part of it, so it can run out before the request is sent. Past it, it fails as one whose
  connection was not made or ended. By default it is the time of your request (`request.wait_time`,
  30 seconds), so waiting for it is just part of that. A signal's timeout starts when the signal
  is created and can expire while the fetch is still queued.
- A `fetch()` belongs to the request that made it. When that request is answered, or times out, what
  it has not finished is cut off or never sent, and its Promise never settles, also for another
  request that waits for it. So `await` what you need: there is no `ctx.waitUntil()`.
- `fetch()` cannot be used while the module loads.

The settings in parentheses are set in `/etc/runv8/config.json` (see
[Settings](../deploy/README.md#settings-etcrunv8configjson)).

#### Failures

A network failure rejects `fetch()` or its body read with a `TypeError`. Cancellation uses the
[signal's reason](#cancellation). A `fetch()` called while the module loads rejects with an
`Error`. For a request that could not be made or finished, the message starts with `fetch failed:`:

- the name could not be resolved;
- the connection could not be made, which is also how a refused certificate shows;
- the network of the Pod is not available;
- the connection ended before a response;
- the response is not valid HTTP (HTTP/1.1 is what is spoken: an HTTP/1.0 response fails too, and so
  do headers over the limit);
- the response body is over the limit, or was cut short: these show when the body is read, not when
  `fetch()` resolves;
- the Host has no room for it (see Memory below), or could not get the connection from the Manager.

If the error reaches the Promise that your module's `fetch` returned, its request gets a 500, as for
any other exception. So it does if you return a response whose body did not come whole. The failure of
a `fetch()` that nothing waits for changes nothing in the answer.

runv8 does not retry, except when a reused connection turns out to have been closed by the server.
Then the request goes once more on a new connection, if none of it had been sent, or if it is a GET,
HEAD, OPTIONS, PUT or DELETE without a body and no byte of an answer had come.

#### Network and HTTPS

- Connections and name lookups are made in the Pod's network namespace, so the Pod's NetworkPolicy
  applies as to any other container. An egress policy has to allow the name server too. Depending on
  the network plugin, a policy you add later may stop only new connections: requests can then go on
  over one that is already open, until it has been unused for 5 seconds (`fetch.idle_time`, by
  default). No HTTP proxy is used.
- Names are looked up with the Pod's `/etc/hosts` and `/etc/resolv.conf`, which are read once for each
  start of the container, at its first connection. Of `resolv.conf`, the first three name servers, the
  search list and the options `ndots`, `timeout` and `attempts` are used. Other options have no effect.
  Either file is left out, without an error, if it is over 64 KiB.
- HTTPS is TLS 1.2 or 1.3. Certificates and names are checked against the certificate authorities of
  the node, not those of the image: the first of these files that exists on the node:
  `/etc/ssl/certs/ca-certificates.crt`, `/etc/pki/tls/certs/ca-bundle.crt`,
  `/etc/ssl/ca-bundle.pem`, `/etc/pki/tls/cacert.pem`,
  `/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem` and `/etc/ssl/cert.pem`. On a node with none
  of them, a built-in list is used (the `webpki-roots` crate).
- If a readable PEM file has a `-----BEGIN CERTIFICATE-----` joined directly to a line that
  starts with `-----END CERTIFICATE-----`, runv8 tries reading it with a line break between the
  markers. It uses the result only if all certificates found in the original file are still
  present, in the same order.
- If the file is there but cannot be used (it cannot be read, is over 1 MiB, is not PEM all through or
  holds no certificate that can be read), or is removed after a Host has taken it, every new `https:`
  connection fails: no other list stands in for it.
- A change of that file applies to connections made after it. A connection that is already open is
  used on as it is.
- There is no option to turn the check off, or to send a client certificate. Signatures made with a
  P-521 key, or with SHA-512 by a P-256 or P-384 key, are not accepted.
- A Pod's connections are used again for its later requests to the same scheme, host and port, never
  for another Pod's, and an idle one is closed after 5 seconds by default (`fetch.idle_time`). runv8
  does not reuse a connection on which something has arrived meanwhile, but a response that a server
  sends unasked after that check can be taken for the answer to the next request on that connection;
  only that server can do this.

#### Memory

- The bytes of a body that `arrayBuffer()` or `bytes()` give are outside the V8 heap, so
  `container.heap` does not limit them. What a module keeps of them uses the memory of its Host: when
  a Host runs out, all app containers on it end. The strings of `text()` and `json()` are in the heap.
- A Host has a bounded amount of memory for what its `fetch()` calls and connections hold: 224 MiB in
  a shared Host, for all its Pods; in a dedicated Host a third of what the Pod's memory limit leaves
  beside its heap and the Host's own memory, at least twice `fetch.response_body` plus 8 MiB (24 MiB
  by default) and at most 224 MiB. The more of it a Pod holds, the more likely it is to be refused more; no
  Pod is promised a part of it.
  Not counted: after a change of the node's certificate file, a connection that stays open may keep the
  former list in memory.

### Bindings

A module of this shape can read the files of a volume its Pod mounts at `/bindings/<NAME>`, as
`env.NAME`. The volume is a Secret, a ConfigMap, a projected or a downward-API volume:

```js
export default {
  async fetch(request, env) {
    const key = await env.API_KEY.get("key");
    if (key === null) return new Response("no key", { status: 500 });
    return fetch("https://api.example.com/items", { headers: { authorization: "Bearer " + key } });
  },
};
```

For that module, the entry `key` of a Secret `api`:

```yaml
spec:
  containers:
    - name: app
      # image, ports and so on
      volumeMounts:
        - { name: api-key, mountPath: /bindings/API_KEY, readOnly: true }
  volumes:
    - name: api-key
      secret: { secretName: api }
```

A token of the Pod's ServiceAccount for one audience, read with `await env.IDENTITY.get("token")`:

```yaml
spec:
  containers:
    - name: app
      # image, ports and so on
      volumeMounts:
        - { name: identity, mountPath: /bindings/IDENTITY, readOnly: true }
  volumes:
    - name: identity
      projected:
        sources:
          - serviceAccountToken: { audience: "https://api.example.com", expirationSeconds: 600, path: token }
```

- `NAME` matches `[A-Za-z_][A-Za-z0-9_]*`, is at most `bindings.name_bytes` bytes (128 by default),
  is mounted once and is distinct from the container's environment variable names.
- `get(key)` reads the current file on each call. It resolves with the text of the file, decoded as
  `text()` decodes a body, with an empty string for an empty file and `null` when the volume has no
  such file. If the file exceeds `bindings.file_bytes` (1 MiB by default), cannot be read, or the
  read runs past `fetch.get_time` (10 seconds by default from the start of its turn), `get()` rejects
  with a `TypeError` whose message starts with `get failed:`. Retries during a volume update share
  that deadline. See [binding read settings](../deploy/README.md#binding-reads).
- `key` is a relative path of at most `bindings.key_bytes` bytes of UTF-8 (1,024 by default), none
  of whose parts is empty, is `.` or begins with `..`, and without NUL. Anything else is a `TypeError`.
- As a `fetch()`, a `get()` belongs to the request that calls it and cannot be used while the module
  loads. They share the [concurrent and total limits](#limits).
- Not there: other volumes (`emptyDir`, `hostPath`, PersistentVolumeClaim and CSI volumes among
  them), `subPath`, other types than text (`get()` takes no second argument), a list of the files,
  and bindings for `handle`: in a container with a binding, a module with `handle` does not load.
- A container with any other mount at `/bindings` or below is not created, and the Pod's events
  (`kubectl describe pod`) say why. A node whose kubelet keeps the volumes elsewhere than in
  `/var/lib/kubelet` needs [`kubelet.root`](../deploy/README.md#settings-etcrunv8configjson).
- runv8 reads the files as root on the node: the Pod's `runAsUser` and the modes of the files do not
  limit `get()`.
- A module gets what you mount there and nothing else: not the ServiceAccount token that Kubernetes
  mounts by itself.
- A container that restarts in its Pod reads the same files. So a token that a service takes only
  once, and that was used, stays used until kubelet puts a new one in its place.

## Responses runv8 makes itself

runv8 answers with these statuses on its own, with one line of plain text (none for a HEAD request). The `[runv8]`
lines named here are the ones described above; read them with `$K logs`.

| Status | Body | When | Where to look |
|---|---|---|---|
| 400 | `runv8: read request body failed` | The request body could not be read. | The client. No `[runv8]` line is written. |
| 413 | `runv8: request body exceeds 512 KiB` | The request body is over 512 KiB. | The client. No `[runv8]` line is written. |
| 500 | `runv8: Internal Server Error` | `handle` threw, or what it returned cannot be sent as JSON (for example nothing, a Promise as an `async` `handle` returns, `NaN` or a cycle). | The `[runv8]` line in `$K logs`. |
| 502 | `runv8: handle must return {status, headers, body}` | The result is a string, a number, a boolean or an array, a non-null `status` cannot be read as a signed 64-bit integer, or `headers` is neither an object nor `null`. | What `handle` returns. No `[runv8]` line is written. |
| 502 | `runv8: handle returned an invalid status` | The decoded `status` is outside 200 to 599 (0 and `null` count as 200). | What `handle` returns. No `[runv8]` line is written. |
| 502 | `runv8: handle returned invalid headers` | A header name is not a valid one, a value is not a string or an array of strings or has a control character other than tab, or `content-type` has more than one value. | What `handle` returns. No `[runv8]` line is written. |
| 502 | `runv8: handle returned too many or too large headers` | The headers come to more than 1024 lines or about 1 MiB, on a connection the Host accepted itself (see below). | What `handle` returns. No `[runv8]` line is written. |
| 502 | `runv8: Bad Gateway` | The `handle` result is over 1 MiB as JSON, or a Worker response is over 1 MiB under its [body and metadata size rules](#http-bodies). The Host may have too little memory for the result, or runv8 may have failed the call for an `import()` it rejected as unsupported. The Host drops a result when the container's unsent results, this one included, come to more than is still free of the Host's 224 MiB. A Manager or Gateway that is held up does the same with the results it has received and not yet handled, up to 224 MiB for each Host. | The `[runv8]` line in `$K logs`. None is written for a result that the Manager or Gateway drops. |
| 502 | `runv8: Bad Gateway` | The result is not known: the container ended during the call, or no result came in time (for example behind slow requests). | `$K describe pod` (last state and restart count). A `[runv8]` line may still appear in `$K logs`. |
| 503 | `runv8: Service Unavailable` | The Pod has no app container available to take the request, or it has more than one running app container. A container may be starting, stopping or restarting, or its module may have failed to load. | `$K get pods` and `$K describe pod`; `$K logs` for a module that failed to load. |
| 503 | `runv8: Service Unavailable` | The container starts to shut down before runv8 determines the result of a waiting request. This can happen even after runv8 detects that the request's wait time has expired. | `$K describe pod` (last state and restart count). |
| 503 | `runv8: Service Unavailable` | Too many requests at once. A container takes up to 65 requests, including the one running. It may take fewer when its Host is short of room: a Host takes up to 4064 requests, with up to about 358 MiB of input together, the connections of the requests it accepted itself included (224 MiB for the requests a Manager or Gateway passes on), and refuses a request when the container's requests or their input, this one included, come to more than is still free. | The load on the Pod and on the Pods that share its Host. No `[runv8]` line is written. |
| 503 | `runv8: Service Unavailable` | The Manager or Gateway lacks room to hold the completed result for delivery. The call has already run and may have had side effects. | The load and slow connections across Pods served by that Manager or Gateway. See [HTTP responses held for delivery](../deploy/README.md#http-responses-held-for-delivery). |
| 503 | `runv8: Service Unavailable` | The request, written as JSON for the module, is over 1 MiB. Characters such as `<` and control characters take up to 6 bytes each there, so a body within 512 KiB can be too large. A body that is not UTF-8 is written as Base64, 4 bytes for every 3, and is refused only if it is too large as text too. | The client. No `[runv8]` line is written. |
| 503 | `runv8: Service Unavailable` | The Host needed the room of a connection it accepted itself while its request was still arriving (see below). The connection is closed. | The load on the Pod and on the Pods that share its Host. No `[runv8]` line is written. |
| 503 | `runv8: Service Unavailable` | runv8 itself is starting or stopping, or has stopped taking requests. | On the node, in the default layout, `systemctl status 'runv8-gw@*.service'` for a `runv8-shared` Pod and `systemctl status runv8-dedicated` for a `runv8-dedicated` Pod; in the single-Manager layout, `systemctl status runv8-manager`. If it lasts, see [When a Manager stops taking Pods](../deploy/README.md#when-a-manager-stops-taking-pods). |
| 504 | `runv8: Gateway Timeout` | The call timed out (the times here are the [default ones](../deploy/README.md#times)). Either it ran longer than 1 second, with the Promise callbacks that run after it, and the container exits with code 1; or less than 1 second of the request's 5 seconds was left while it waited to start, so it was not run and the container keeps running; or runv8 ended the module's `fetch` wait because `request.wait_time` (30 seconds from its start by default) had expired, and the container keeps running. | `$K describe pod` (last state and restart count). In `$K logs`, runv8 tries to write a `[runv8]` line for a wait timeout, and a line about an earlier failure in the call may still appear. None is written for a call that was not run. |

While a Host runs the app container, it accepts new connections to the Pod itself. The Manager accepts
them for `runv8-shared` Pods with `group_by: image`, and where the Host could not take over the Pod's
socket, for example for want of a file descriptor. On the connections a Host accepts:

- If the Host ends during a call, for example because it is out of memory, the connection is closed without
  an answer. `$K describe pod` shows the restart.
- A request that is not valid HTTP gets 400 and does not reach the module. Neither does one with a request
  target of 65,535 bytes or more (414), an `Expect` other than `100-continue` (417), more than 1024 header
  lines or about 1 MiB of them (431), the method `CONNECT` (501), or another `Transfer-Encoding` before
  `chunked` (501).
- A connection that is idle, or that is receiving a request or sending an answer, may be closed when all
  such connections of the Host together take more than their room: 224 MiB in a shared Host, less in a
  dedicated Pod with a small memory limit. The Host then closes connections of the Pod whose connections
  take the most, first the one that has waited longest. For a request whose head has arrived and whose
  answer is not yet being sent, the Host tries to send 503 (`runv8: Service Unavailable`,
  `Connection: close`) before the close. It does not wait to do so, and sends none while the answer to an
  earlier request on the connection is still going out or something it sent has not been acknowledged. A
  client that is still sending its body may see the connection reset and miss the answer. Other
  connections are closed without an answer.

## Clean up

```sh
$K delete -f examples/http.yaml
```
