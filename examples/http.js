// handle receives one HTTP request and returns the response.
//   input:  { method, url, headers, body }   (header names in lower case, body as text)
//   output: { status, headers, body }        (body: text, or any JSON value)
console.log("runv8 http example: module loaded");

let served = 0;

export function handle(request) {
  // The readiness probe of http.yaml asks for /healthz; it is not counted.
  // request.url is "http://host/path?query", and there is no URL class.
  const path = request.url.replace(/^http:\/\/[^/]*|\?.*$/g, "");
  if (path === "/healthz") return { status: 200, body: "ok\n" };
  served += 1;
  return {
    status: 200,
    headers: { "content-type": "text/plain; charset=utf-8" },
    body: `hello from runv8: ${request.method} ${request.url} (request ${served} in this isolate)\n`,
  };
}
