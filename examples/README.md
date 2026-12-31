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

- `handle` is synchronous only: it cannot return a Promise, so it cannot be an `async` function, and the module cannot use `await` outside a function. There is no `fetch` and no timer. The available APIs are `console.log` and `console.error`.
- Promise callbacks that can run when the module has loaded, or when the result of `handle` has been made, run then, within the same second and the same limits on output. They cannot change that result, but what they change in the module is there for the next call. runv8 writes no line about an error thrown in one of them.
- The output of `console.log` / `console.error` may be dropped when it backs up. runv8 tries to report the number dropped in the Pod's log (`kubectl logs`), as a `[runv8] dropped=N` line before the next entry it writes there, or when the container ends. That line needs room in the same output, so it can be missing too, above all at the end of a container's log. One call of `console.log` / `console.error`, or one `[runv8]` line about a failure, counts as one entry, even if it contains newlines. The number does not include output that runv8 had written and that was lost before the container runtime read it.

  One entry holds at most 1024 bytes: a string given to `console.log` or `console.error` that is longer by itself shows as `[large string]`, and arguments that are longer together are cut off there. The text of a long exception is cut off, with `…` at the end. It holds at most 32 arguments: ` …` stands for the rest, where there is room for it. One run of `handle` keeps at most 64 entries and 8 KiB.

  Separately from this, each run of a container has an allowance of what it may emit, refilled at 250 lines and 64 KiB per second. It can store up to 128 lines and 32 KiB while it is quiet, and is refilled when a run of `handle` begins, not during it. While the line allowance is 1 or more and the byte allowance is positive, the next entry passes, unless it is over one of the limits above or the time of the call is over. It passes even if it uses more than is left (an entry with 1024 newlines passes as 1025 lines). The excess is taken from what is refilled later: until the allowance has recovered, the entries that follow are dropped. If a line is about 262 bytes (64 KiB / 250) or less, the line limit takes effect first, and if you keep emitting 400 lines per second, about 37.5% are dropped in the steady state when no other limit is reached. For longer lines, the byte limit (64 KiB per second) takes effect first. `console.log`, `console.error` and the `[runv8]` lines about failures share the allowance, so once it has run out, entries of all three can be dropped.
- With the containerd of k3s, what a container writes to stdout and stderr while k3s is stopped can wait in a pipe for each of the two and appear in `kubectl logs` once k3s is back. A pipe normally holds 64 KiB, and what does not fit can be dropped. When the container ends, runv8 waits only briefly for a reader: what is unread is lost if the pipe closes before one is back.
- Each call of `handle` has 1 second to finish, with the Promise callbacks that run after it. The Host discards an answer that is not ready by then. If the Host stops the call for exceeding that limit, the container exits with code 1 and, with the default restart policy, kubelet restarts it.

  A call can be stopped later than that when the node is too busy to run the Host's threads in time, or has suspended them. Some functions built into JavaScript can delay stopping a call too, sometimes indefinitely: `Array.prototype.includes` on an object with a very large `length`, for example, or an `apply` that keeps calling itself. So can a loop of shorter calls. Meanwhile other calls on the same thread of the Host may time out.

  After reading the HTTP request and encoding it as JSON, runv8 allows 5 seconds for queueing and execution. This excludes the time spent receiving the request body and sending the response. The Host starts a call only if at least 1 second remains, so a call that has waited more than about 4 seconds does not run.

  If a call still has no result 40 seconds after the 5-second deadline, the Manager begins shutting down the Host. It can take up to about 30 seconds longer while data from the Host remains unread. For a request that the Host accepted itself, the Manager asks the Host about this about every 10 seconds, so it can take longer too. All app containers running on that Host stop. Once the Manager confirms that the Host has exited, it records exit code 137 for each app container assigned to that Host whose exit it has not already confirmed.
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

- Available: `Headers`, `Request` (`method`, `url`, `headers`, `arrayBuffer()`, `bytes()`,
  `text()`, `json()`), `Response` (`new Response(body, init)`, `status`, `statusText`, `ok`,
  `headers`, `arrayBuffer()`, `bytes()`, `text()`, `json()`, `Response.json()`), [`fetch()`](#fetch),
  and `console.log` / `console.error`. A body can be read once. The headers of the incoming request
  cannot be changed.
- `env` holds the Pod's environment variables, read-only; it is empty when none are set.
- `request.arrayBuffer()` and `request.bytes()` give the body's bytes as they came. `text()` and
  `json()` decode them as UTF-8, as Fetch does: bytes that are not UTF-8 are replaced, without an
  error, and a byte order mark at the start is left out. When a body that is not UTF-8 is too
  large beside its URL and headers to be passed on byte for byte, `arrayBuffer()` and `bytes()` fail with a
  `TypeError`, and `text()` and `json()` read it with one U+FFFD for each such byte.
- The module's `fetch` may be `async`, and may wait for `fetch()` and for timers: `setTimeout`,
  `setInterval`, `clearTimeout` and `clearInterval` are there. While one request waits, the others of
  the Pod run. `queueMicrotask` is there too; what it queues runs before the Pod's next request or
  timer does. A Promise made in one request may be settled in another.
- A request has 1 second of running time in all, waiting not counted, and may wait until 30 seconds
  after its start. Past either it gets the 504. Running out of the 1 second also ends the
  container, and the requests waiting in it get the 503. A request that ran out of the 30 seconds
  leaves the container running, and a `[runv8]` line says so. When one request settles a Promise
  that another waits for, what the other then runs counts toward the 1 second of the first. So if
  that runs too long, the first can get the 504 though nothing was wrong with it, and the container
  is restarted.
- A request's timers end when it is answered, and it may have 10000 at a time. `setTimeout` and
  `setInterval` cannot be used while the module loads; `queueMicrotask` can. An exception that the
  callback of a timer or a microtask throws is a `[runv8]` line in the log and does not by itself
  fail the request; an interval goes on. A Promise that such a callback returns is not looked at.
- Not available yet, and an error when used: binary `Response` bodies, streaming bodies,
  `request.body`, `response.body`, `new Request()`, `ctx.waitUntil()`,
  `ctx.passThroughOnException()` and WebSocket responses. `URL`, `TextEncoder`, `setImmediate`,
  `scheduler` and `AbortSignal` are not defined, there is no other I/O to wait for and no
  asynchronous `WebAssembly`, and the other methods of Fetch (`clone()`, `Response.redirect()` and
  so on) do not exist.
- `statusText` is kept on the Response but not sent, and neither are its `Content-Length` and
  `Transfer-Encoding` headers: the server sets those. A `Content-Type` appended twice gets the
  502 below for invalid headers.
- The other limits above (logs, how long a request may wait to start, Pods), and the table below,
  hold for the module's `fetch` as for `handle`. Each call to it and each firing of a timer has its
  own limit of 64 log entries and 8 KiB, shared with all microtasks that run in the same turn.
  A `fetch` of the module that throws, rejects or returns something else than a Response gets the
  500, and the `[runv8]` line says `fetch`. For a rejection, as an `async` `fetch` that throws gives,
  and for what a microtask threw, the line marks its location, when it has one, with
  `[location from exception]`.
- An `import()` in a Promise callback that runs as the module loads fails the load. In a module with
  `handle` it does not: there the callback runs after the load has been judged, and its `import()`
  is only rejected. If a module with `fetch` registers a callback as it loads and a later request
  makes it run, its `import()` fails that request.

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
  body taken from the Request counts as read.
- `init` takes `method`, `headers` and `body`. Any other option with a value, such as `redirect` or
  `signal`, is refused.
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
  `TE`, `Trailer`, `Transfer-Encoding` and `Upgrade`) are not among `headers`. A header value is read
  as UTF-8, or byte by byte, as Latin-1, where it is not UTF-8. Values are always sent as UTF-8, so
  one that came as Latin-1 goes on in other bytes.
- Read the body once, with `arrayBuffer()`, `bytes()`, `text()` or `json()`. Each gives it when all
  of it has come: there is no `body` stream. A response to HEAD, and one with status 204, 205 or
  304, has no body.
- Redirects are not followed, unlike the default in Workers: you get the 3xx with its `location`.
- You can return the response as it is (`return fetch("http://backend:8080/items")`) only if its body
  is UTF-8 text and the whole response fits what a module may return (see the table below). Bytes
  that are not UTF-8, as compressed ones usually are not, give a 500.

#### Limits

- Sent: a body of up to 512 KiB, and up to 144 KiB of method, URL and headers together, where each
  header counts 4 bytes more than its name and value. A single name may be up to 65,535 bytes; with a longer
  one the `fetch()` fails as if the connection had ended.
- Received: up to 128 KiB of headers and a body of up to 8 MiB (`fetch.response_body`). runv8
  receives the whole body, whether or not you read it.
- A URL's path and query may be up to 65,534 bytes as they are sent, percent-encoded.
- Headers are at most 1,024 lines, in a request and in a response.
- One request to your module may call `fetch()` 50 times (`fetch.requests_per_call`).
- Six of those may be waiting for the head of their response at a time. Further ones wait their
  turn, in the order you called them.
- `fetch()` has no time limit of its own, and there is no `AbortSignal`: waiting for it is part of
  the 30 seconds of your request.
- A `fetch()` belongs to the request that made it. When that request is answered, or times out, what
  it has not finished is cut off or never sent, and its Promise never settles, also for another
  request that waits for it. So `await` what you need: there is no `ctx.waitUntil()`.
- `fetch()` cannot be used while the module loads.

The two settings in parentheses are set in `/etc/runv8/config.json` (see
[Settings](../deploy/README.md#settings-etcrunv8configjson)).

#### Failures

A `fetch()` that fails rejects with a `TypeError`, and so does reading a body that did not come
whole. (A `fetch()` called while the module loads rejects with an `Error`.) The message says what was
wrong. For a request that could not be made or finished it starts with `fetch failed:`:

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
  over one that is already open, until it has been unused for 5 seconds. No HTTP proxy is used.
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
- If the file is there but cannot be used (it cannot be read, is over 1 MiB, is not PEM all through or
  holds no certificate that can be read), or is removed after a Host has taken it, every new `https:`
  connection fails: no other list stands in for it.
- A change of that file applies to connections made after it. A connection that is already open is
  used on as it is.
- There is no option to turn the check off, or to send a client certificate. Signatures made with a
  P-521 key, or with SHA-512 by a P-256 or P-384 key, are not accepted.
- A Pod's connections are used again for its later requests to the same scheme, host and port, never
  for another Pod's, and an idle one is closed after 5 seconds. runv8 does not reuse a connection on
  which something has arrived meanwhile, but a response that a server sends unasked after that check
  can be taken for the answer to the next request on that connection; only that server can do this.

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
| 502 | `runv8: Bad Gateway` | The result is over 1 MiB as JSON, the Host could not get memory for it, or the call failed because runv8 does not support `import()`. Or the call ran, but its Host had no room to hold the result: the Host drops it when the container's unsent results, this one included, come to more than is still free of the Host's 224 MiB. A Manager or Gateway that is held up does the same with the results it has received and not yet handled, up to 224 MiB for each Host. | The `[runv8]` line in `$K logs`. None is written for a result that the Manager or Gateway drops. |
| 502 | `runv8: Bad Gateway` | The result is not known: the container ended during the call, or no result came in time (for example behind slow requests). | `$K describe pod` (last state and restart count). A `[runv8]` line may still appear in `$K logs`. |
| 503 | `runv8: Service Unavailable` | The Pod has no app container available to take the request, or it has more than one running app container. A container may be starting, stopping or restarting, or its module may have failed to load. | `$K get pods` and `$K describe pod`; `$K logs` for a module that failed to load. |
| 503 | `runv8: Service Unavailable` | Too many requests at once. A container takes up to 65 requests, including the one running. It may take fewer when its Host is short of room: a Host takes up to 4064 requests, with up to about 358 MiB of input together, the connections of the requests it accepted itself included (224 MiB for the requests a Manager or Gateway passes on), and refuses a request when the container's requests or their input, this one included, come to more than is still free. | The load on the Pod and on the Pods that share its Host. No `[runv8]` line is written. |
| 503 | `runv8: Service Unavailable` | The request, written as JSON for the module, is over 1 MiB. Characters such as `<` and control characters take up to 6 bytes each there, so a body within 512 KiB can be too large. A body that is not UTF-8 is written as Base64, 4 bytes for every 3, and is refused only if it is too large as text too. | The client. No `[runv8]` line is written. |
| 503 | `runv8: Service Unavailable` | The Host needed the room of a connection it accepted itself while its request was still arriving (see below). The connection is closed. | The load on the Pod and on the Pods that share its Host. No `[runv8]` line is written. |
| 503 | `runv8: Service Unavailable` | runv8 itself is starting or stopping, or has stopped taking requests. | On the node, in the default layout, `systemctl status 'runv8-gw@*.service'` for a `runv8-shared` Pod and `systemctl status runv8-dedicated` for a `runv8-dedicated` Pod; in the single-Manager layout, `systemctl status runv8-manager`. If it lasts, see [When a Manager stops taking Pods](../deploy/README.md#when-a-manager-stops-taking-pods). |
| 504 | `runv8: Gateway Timeout` | The call timed out. Either it ran longer than 1 second, with the Promise callbacks that run after it, and the container exits with code 1; or less than 1 second of the request's 5 seconds was left while it waited to start, so it was not run and the container keeps running; or the module's `fetch` was still waiting 30 seconds after its start, and the container keeps running. | `$K describe pod` (last state and restart count). A `[runv8]` line is written for the 30 seconds, and one about an earlier failure in the call may still appear in `$K logs`. None is written for a call that was not run. |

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
