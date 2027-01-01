package main

import (
	"os"

	"github.com/runv8/runv8/internal/adapters/bootstrap/shim"
	"github.com/runv8/runv8/internal/adapters/logs/diaglog"
)

func main() {
	diaglog.CatchSIGPIPE()
	os.Exit(shim.Run(os.Args[1:], os.Stdout, os.Stderr))
}
