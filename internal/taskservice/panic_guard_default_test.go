package taskservice

// panicGuardKills says whether the process may end by SIGKILL instead of Go's
// own panic exit: the guard of this build is the panic.
const panicGuardKills = false
