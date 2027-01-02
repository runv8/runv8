//go:build linux && amd64

// A CPU quota on the Manager's cgroup does not change how many worker threads
// its shared Hosts get (defaultWorkerCount), as before Go took GOMAXPROCS from it.
//go:debug containermaxprocs=0
//go:debug updatemaxprocs=0

package main

import (
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/runv8/runv8/internal/wiring"
)

func main() {
	if len(os.Args) > 1 && strings.HasPrefix(os.Args[1], "--install-stop=") {
		if os.Args[1] == "--install-stop=stop" {
			// Preserve the installer's shutdown signal policy across exec,
			// including for the systemctl job started by the helper.
			signal.Ignore(syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGPIPE)
		}
		if err := wiring.InstallStop(os.Args[1:]); err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: install stop: %v\n", err)
			os.Exit(1)
		}
		return
	}
	// --check-policy=FILE only says whether the policy file would be accepted (install.sh asks it
	// before it stops or replaces anything). It comes before every step of a start (arguments, log, writer
	// lock, runtime directory) and takes no other argument.
	if requested, err := wiring.CheckPolicy(os.Args[1:]); requested {
		if err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: --check-policy: %v\n", err)
			os.Exit(1)
		}
		return
	}
	// --check-config=FILE says whether a start would accept the config file, alone and with the
	// arguments given beside it, and lists the values then in force. It too comes before every step
	// of a start.
	if requested, err := wiring.CheckConfig(os.Args[1:]); requested {
		if err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: --check-config: %v\n", err)
			os.Exit(1)
		}
		return
	}
	// --leave-crio-exits RUNTIME_DIR EXITS_DIR starts no Manager either: on CRI-O, systemd runs it
	// after a runv8 service ended, however it ended (ExecStopPost= in deploy/runv8-cri-o.conf).
	if len(os.Args) == 4 && os.Args[1] == "--leave-crio-exits" {
		if err := wiring.LeaveCrioExits(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintf(os.Stderr, "runv8-manager: --leave-crio-exits: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if err := wiring.RunManager(os.Args[1:]); err != nil {
		os.Exit(1)
	}
}
