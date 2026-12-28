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

`request N` is a running number for each Pod (each isolate). The Pod's readiness probe calls `handle` too, so the number you see first may be higher than 1. The Service spreads requests over the 2 Pods, so if you call several times, the numbers advance separately.

`console.log` appears in `kubectl logs`:

```sh
$K logs -l app=runv8-http --prefix
# [pod/runv8-http-.../app] runv8 http example: module loaded
```

## 4. Replace it with your own JS

Edit `examples/http.js` or make another file, import it with a different tag, and `apply` with the `image:` in `examples/http.yaml` changed to match.

```sh
sudo ./bin/runv8-image -t runv8-http:2 --import my.js
$K set image deployment/runv8-http app=runv8-http:2
```

The shape of the JS (the shape for now):

```js
export function handle(request) {
  // request = { method, url, headers, headerValues, body }  field names are lowercase, body is a string
  return { status: 200, headers: { "content-type": "text/plain" }, body: "hi\n" };
  // if body is not a string, it is sent as JSON
}
```

What `handle` returns is turned into JSON. In an object, symbol keys are skipped, and an enumerable property is
left out when its value, after its `toJSON` if it has one, is `undefined`, a function or a symbol.
The request fails when the whole result is one of those three, when an array holds one of them, has a hole or has
extra properties, and for `NaN`, `Infinity`, a BigInt, a Promise or a cycle.

The values of `headers` are strings. For a name with more than one field line, `headerValues` also holds an array of strings in order of arrival.
When no name has more than one field line, `headerValues` is omitted.
When the input JSON would exceed the size limit, it is sent again with `headerValues` omitted.
The `headers` of a response accept a string or an array of strings, and each value of an array is sent as a separate field line.

To use the Pod's environment variables, declare two or more
required parameters, as in `export function handle(request, env)`. For a Pod with
environment variables set, `env` is passed as a read-only object you can look up by name,
and it includes values referenced from a ConfigMap or a Secret.
When no environment variables are set, the second argument is not passed. Optional
parameters and rest parameters do not count as required parameters. The decision uses the fact that
the function's own `length` is a numeric data property, and the second argument is not passed to a Proxy
or a bound function.

Current limits:

- `handle` is synchronous only (no Promise / await / fetch / timers). The available APIs are `console.log` and `console.error`.
- The output of `console.log` / `console.error` may be dropped when it backs up. The number dropped appears in the Pod's log (`kubectl logs`) as a `[runv8] dropped=N` line at the place where it was dropped. The unit counted is one call of `console.log` / `console.error`, and output that contains newlines also counts as one. One run of `handle` keeps at most 64 entries and 8 KiB. Separately from this, each run of a container has an allowance of what it may emit, refilled at 250 lines and 64 KiB per second. It can store up to 128 lines and 32 KiB while it is quiet. While the line allowance is 1 or more and the byte allowance is positive, the next entry passes. It passes even if it is larger than the allowance, and the allowance goes negative by that much (an entry with 1024 newlines passes as 1025 lines). While it is negative, the logs that follow are dropped until the allowance recovers. If a line is about 262 bytes (64 KiB / 250) or less, the line limit takes effect first, and if you keep emitting 400 lines per second, about 37.5% are dropped in the steady state when no other limit is reached. For longer lines, the byte limit (64 KiB per second) takes effect first. The allowance is shared by `console.log` and `console.error`, so the `console.error` of the same container is dropped together.
- One call takes at most 1 second. If it runs longer, that container exits with exit 1 and, with the default restart policy, kubelet restarts it.
- The Pod listens on 8080 (fixed). Set the Service's `targetPort` to 8080.
- A `runv8-shared` Pod that has `resources.limits` (CPU or memory) after LimitRange defaults are applied is rejected with `pod_limits_declared` when its sandbox is created. In a namespace where a LimitRange adds default CPU or memory limits, the Pod is rejected the same way because of the limits that were added, even if it wrote none, so use `runv8-dedicated` there. `runv8-dedicated` is the opposite: after defaults are applied it needs both CPU and memory, with memory of 192 MiB or more, or it is rejected with `pod_limits_required`. The reason (which limit and its value) appears in the events of `kubectl describe pod`. For details, see [the Limits section of README.md](../README.md#limits-shared-and-dedicated-pods-take-opposite-rules). A shared Pod fails together with the Pods on the same Host ([Sharing a Host in README.md](../README.md#sharing-a-host-what-to-expect)). The request body is at most 512 KiB.
- A Pod serves HTTP only with exactly one running app container.

## Clean up

```sh
$K delete -f examples/http.yaml
```
