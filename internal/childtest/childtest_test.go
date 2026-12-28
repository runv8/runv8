package childtest

import (
	"os"
	"testing"
)

//go:noinline
func leaveAFileAndPanic() {
	if _, err := os.CreateTemp("", "left"); err != nil {
		os.Exit(4)
	}
	panic("left behind")
}

func TestRunRemovesTheChildsTemporaryFiles(t *testing.T) {
	cases := map[string]Case{"leaves_a_file": {Frame: "childtest.leaveAFileAndPanic", Run: leaveAFileAndPanic}}
	Child("RUNV8_CHILDTEST_CASE", cases)
	parent := t.TempDir()
	t.Setenv("TMPDIR", parent)
	Run(t, "RUNV8_CHILDTEST_CASE", cases, false)
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("temporary files remain after the case: %v", entries)
	}
}
