//go:build !linux || !amd64

package main

import (
	"fmt"
	"os"
)

func main() {
	_, _ = fmt.Fprintln(os.Stderr, "runv8-manager requires linux/amd64")
	os.Exit(2)
}
