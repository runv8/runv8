package api

// DedicatedRuntimeDir is the runtime directory of the Manager that serves
// dedicated Pods alone (runv8-manager --dedicated). A dedicated Pod is served by
// this Manager directly, never placed behind a Gateway. The Manager takes the
// directory as its own and accepts no other (its unit does not name it), and the
// launcher dials the Manager's socket in it, so the two cannot disagree. It is
// short on purpose: a task socket's address
// (<dir>/task-services/<64 characters>/task.sock) must stay under the 108 bytes
// of a socket address.
const DedicatedRuntimeDir = "/run/runv8-ded"
