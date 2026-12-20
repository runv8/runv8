// handle receives one HTTP request and returns the response.
//   input:  { method, url, headers, body }   (header names in lower case, body as text)
//   output: { status, headers, body }        (body: text, or any JSON value)
console.log("runv8 http example: module loaded");

let served = 0;

export function handle(request) {
  served += 1;
  return {
    status: 200,
    headers: { "content-type": "text/plain; charset=utf-8" },
    body: `hello from runv8: ${request.method} ${request.url} (request ${served} in this isolate)\n`,
  };
}
