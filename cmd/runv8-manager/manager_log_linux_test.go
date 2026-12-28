//go:build linux && amd64

package main

import (
	"strings"
	"testing"

	"github.com/runv8/runv8/internal/api"
	"github.com/runv8/runv8/internal/diag"
)

// A runtime directory too long, in bytes, for the task service socket of a
// 64-byte sandbox ID is warned about with the option and the limit. The
// directories the install uses are not warned about.
func TestSocketPathWarning(t *testing.T) {
	for _, directory := range []string{defaultRuntimeDir, api.DedicatedRuntimeDir, "/" + strings.Repeat("r", 17)} {
		if _, long := socketPathWarning(directory); long {
			t.Errorf("%s is warned about", directory)
		}
	}
	for _, directory := range []string{"/" + strings.Repeat("r", 18), "/" + strings.Repeat("é", 9)} {
		record, long := socketPathWarning(directory)
		if !long {
			t.Fatalf("%s is not warned about", directory)
		}
		record.Sanitize()
		line := string(diag.Encode(diag.Header{Component: diag.ComponentManager}, &record, diag.Dropped{}))
		for _, want := range []string{`"level":"WARN"`, `"event":"manager.socket_path_too_long"`, `"next":"operator"`,
			`"option":"--runtime-dir"`, `"resource":"task_service_socket"`, `"limit":107`} {
			if !strings.Contains(line, want) {
				t.Errorf("record lacks %s: %s", want, line)
			}
		}
	}
}
