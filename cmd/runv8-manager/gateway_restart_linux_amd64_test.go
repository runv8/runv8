//go:build linux && amd64

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/runv8/runv8/internal/placement"
	"golang.org/x/sys/unix"
)

// fakeGatewayUnit is one gateway unit as systemd would report it. A start begins
// the next invocation; stopped says what a stop job leaves behind.
type fakeGatewayUnit struct {
	id         string
	state      string // active, deactivating, inactive or failed
	pid        uint32 // the main process while active
	invocation [16]byte
	next       byte
	calls      []string
	stopped    func(*fakeGatewayUnit) error
}

func (u *fakeGatewayUnit) read(context.Context, string) (placement.GatewayUnitObservation, error) {
	name := "runv8-gw@" + u.id + ".service"
	o := placement.GatewayUnitObservation{Name: name, ActiveState: u.state, SubState: "dead", Slice: "system.slice", InvocationID: u.invocation}
	if u.state == "active" {
		o.SubState, o.MainPID, o.ControlGroup, o.Running = "running", u.pid, "/system.slice/"+name, true
	}
	return o, nil
}

func (u *fakeGatewayUnit) start(context.Context, string) error {
	u.calls = append(u.calls, "start")
	u.next++
	u.state, u.invocation = "active", [16]byte{u.next}
	return nil
}

func (u *fakeGatewayUnit) stop(context.Context, string) error {
	u.calls = append(u.calls, "stop")
	return u.stopped(u)
}

// leaves is a stop that leaves the unit in state, still reporting its
// invocation or, as after systemd unloaded the unit, none.
func leaves(state string, reported bool) func(*fakeGatewayUnit) error {
	return func(u *fakeGatewayUnit) error {
		u.state = state
		if !reported {
			u.invocation = [16]byte{}
		}
		return nil
	}
}

// recordedGateway is a placement Manager that recorded invocation recorded of a
// fresh instance as ready.
func recordedGateway(t *testing.T, recorded [16]byte) (*placementHandler, *fakeGatewayUnit) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("gateway records require root")
	}
	root := t.TempDir()
	assignments := filepath.Join(root, "assignments")
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(assignments, 0700); err != nil {
		t.Fatal(err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	h := &placementHandler{runtimeDir: root, assignmentsDir: assignments}
	u := &fakeGatewayUnit{id: hex.EncodeToString(id[:]), state: "active", pid: 1, invocation: recorded, next: recorded[0]}
	o, _ := u.read(context.Background(), u.id)
	if err := placement.StoreGatewayReady(assignments, root, u.id, recorded, o); err != nil {
		t.Fatal(err)
	}
	return h, u
}

// mainProcess gives the unit a main process whose environment is env as it is:
// exec.Cmd would drop all but the last entry of a name.
func mainProcess(t *testing.T, u *fakeGatewayUnit, env ...string) {
	t.Helper()
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatal(err)
	}
	p, err := os.StartProcess(sleep, []string{"sleep", "60"}, &os.ProcAttr{Env: env})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = p.Kill()
		_, _ = p.Wait()
	})
	u.pid = uint32(p.Pid)
	// Just after the exec the kernel still shows an empty environment.
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(p.Pid), "environ"))
		if err != nil {
			t.Fatal(err)
		}
		if len(data) != 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the process shows no environment")
		}
	}
}

func invocationEntry(invocation [16]byte) string {
	return "INVOCATION_ID=" + hex.EncodeToString(invocation[:])
}

func directoryEntry(dir string) string { return "RUNV8_GATEWAY_PLACEMENT_DIR=" + dir }

// restart leaves the unit running another invocation, which takes its sandboxes
// from h.
func restart(t *testing.T, h *placementHandler, u *fakeGatewayUnit, invocation [16]byte) {
	t.Helper()
	u.invocation, u.next = invocation, invocation[0]
	mainProcess(t, u, invocationEntry(invocation), directoryEntry(h.runtimeDir))
}

func gatewayEnd(h *placementHandler, u *fakeGatewayUnit, invocation [16]byte) error {
	return placement.LoadGatewayStopEvidence(h.assignmentsDir, h.runtimeDir, u.id, invocation)
}

func readyGateway(t *testing.T, h *placementHandler, u *fakeGatewayUnit) [16]byte {
	t.Helper()
	ready, err := placement.LoadGatewayReady(h.assignmentsDir, h.runtimeDir, u.id)
	if err != nil {
		t.Fatal(err)
	}
	return ready
}

// A running invocation other than the recorded one, whose end nothing recorded,
// is stopped; the recorded one's end is then recorded and a new one started.
func TestRestartedGatewayIsStoppedAndStartedAgain(t *testing.T) {
	for name, reported := range map[string]bool{"stopped unit reports the invocation": true, "stopped unit reports none": false} {
		t.Run(name, func(t *testing.T) {
			first, restarted := [16]byte{1}, [16]byte{2}
			h, u := recordedGateway(t, first)
			restart(t, h, u, restarted)
			u.stopped = leaves("inactive", reported)
			identity, err := h.selectGatewayUnit(context.Background(), u, u.id)
			if err != nil {
				t.Fatal(err)
			}
			if want := ([16]byte{3}); identity.InvocationID != want || readyGateway(t, h, u) != want {
				t.Fatalf("selected %x, ready %x", identity.InvocationID, readyGateway(t, h, u))
			}
			if !slices.Equal(u.calls, []string{"stop", "start"}) {
				t.Fatalf("calls %q", u.calls)
			}
			if err := gatewayEnd(h, u, first); err != nil {
				t.Fatalf("end of the recorded invocation: %v", err)
			}
			// The one that was stopped was never recorded, so nothing asks for its end.
			if err := gatewayEnd(h, u, restarted); !errors.Is(err, unix.ENOENT) {
				t.Fatalf("end of the stopped invocation: %v", err)
			}
		})
	}
}

func TestRestartedGatewayIsRefusedUntilItIsStopped(t *testing.T) {
	failed := errors.New("stop job failed")
	for name, stopped := range map[string]func(*fakeGatewayUnit) error{
		"stop fails":     func(*fakeGatewayUnit) error { return failed },
		"still stopping": leaves("deactivating", true),
		"still running":  leaves("active", true),
		"started again": func(u *fakeGatewayUnit) error {
			u.invocation = [16]byte{9}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			first := [16]byte{1}
			h, u := recordedGateway(t, first)
			restart(t, h, u, [16]byte{2})
			u.stopped = stopped
			refused(t, h, u, first, "stop")
		})
	}
}

// refused selects a Gateway, which must fail after calls with nothing recorded
// of the end of the recorded invocation, which stays the ready one.
func refused(t *testing.T, h *placementHandler, u *fakeGatewayUnit, recorded [16]byte, calls ...string) {
	t.Helper()
	if identity, err := h.selectGatewayUnit(context.Background(), u, u.id); err == nil {
		t.Fatalf("selected %x", identity.InvocationID)
	}
	if !slices.Equal(u.calls, calls) {
		t.Fatalf("calls %q, want %q", u.calls, calls)
	}
	if err := gatewayEnd(h, u, recorded); !errors.Is(err, unix.ENOENT) {
		t.Fatalf("end of the recorded invocation: %v", err)
	}
	if readyGateway(t, h, u) != recorded {
		t.Fatalf("ready %x", readyGateway(t, h, u))
	}
}

// A unit's name is the same for every placement Manager, and the record is of
// one assignments directory: a running Gateway is stopped only when it is shown
// to take its sandboxes from this one.
func TestGatewayOfAnotherDirectoryIsNotStopped(t *testing.T) {
	first, running := [16]byte{1}, [16]byte{2}
	own := invocationEntry(running)
	for name, environment := range map[string]func(dir string) []string{
		"another directory": func(dir string) []string { return []string{own, directoryEntry(dir + "-other")} },
		"no directory":      func(string) []string { return []string{own} },
		"a relative directory": func(dir string) []string {
			return []string{own, directoryEntry(filepath.Base(dir))}
		},
		"two directories": func(dir string) []string {
			return []string{own, directoryEntry(dir), directoryEntry(dir + "-other")}
		},
		"another invocation's process": func(dir string) []string {
			return []string{invocationEntry(first), directoryEntry(dir)}
		},
		"no process": nil,
	} {
		t.Run(name, func(t *testing.T) {
			h, u := recordedGateway(t, first)
			if err := os.MkdirAll(filepath.Join(h.runtimeDir+"-other", "assignments"), 0700); err != nil {
				t.Fatal(err)
			}
			u.invocation, u.next, u.stopped = running, running[0], leaves("inactive", true)
			if environment == nil {
				u.pid = math.MaxInt32
			} else {
				mainProcess(t, u, environment(h.runtimeDir)...)
			}
			refused(t, h, u, first)
		})
	}
}

// A stop that outlived its request leaves a stopped unit that may still report
// the invocation that was never recorded. The next request goes on from there,
// and so does the proof a sweep or a delete asks for.
func TestStoppedGatewayReportingALaterInvocation(t *testing.T) {
	first, later := [16]byte{1}, [16]byte{2}
	t.Run("selection", func(t *testing.T) {
		h, u := recordedGateway(t, first)
		u.state, u.invocation, u.next = "failed", later, 2
		identity, err := h.selectGatewayUnit(context.Background(), u, u.id)
		if err != nil {
			t.Fatal(err)
		}
		if identity.InvocationID != [16]byte{3} || !slices.Equal(u.calls, []string{"start"}) {
			t.Fatalf("selected %x after %q", identity.InvocationID, u.calls)
		}
		if err := gatewayEnd(h, u, first); err != nil {
			t.Fatalf("end of the recorded invocation: %v", err)
		}
	})
	t.Run("proof", func(t *testing.T) {
		h, u := recordedGateway(t, first)
		u.state, u.invocation = "failed", later
		o, _ := u.read(context.Background(), u.id)
		// Only the recorded invocation is taken to have ended by it.
		other := [16]byte{7}
		if err := h.confirmGatewayStopped(u.id, other, first, true, o); !errors.Is(err, unix.EINVAL) {
			t.Fatalf("end of an invocation that is not the recorded one: %v", err)
		}
		if err := gatewayEnd(h, u, other); !errors.Is(err, unix.ENOENT) {
			t.Fatalf("evidence for it: %v", err)
		}
		if err := h.confirmGatewayStopped(u.id, first, first, true, o); err != nil {
			t.Fatal(err)
		}
		if err := gatewayEnd(h, u, first); err != nil {
			t.Fatal(err)
		}
	})
}

// A process left in the unit's cgroup keeps the end of every invocation of the
// unit unproven.
func TestStoppedGatewayWithAPopulatedCgroupIsRefused(t *testing.T) {
	first := [16]byte{1}
	h, u := recordedGateway(t, first)
	group := "/sys/fs/cgroup/system.slice/runv8-gw@" + u.id + ".service"
	if err := os.Mkdir(group, 0755); err != nil {
		t.Skip("cannot make a cgroup:", err)
	}
	left := exec.Command("sleep", "60")
	t.Cleanup(func() {
		if left.Process != nil {
			_ = left.Process.Kill()
			_ = left.Wait()
		}
		if err := os.Remove(group); err != nil {
			t.Log(err)
		}
	})
	if err := left.Start(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(group, "cgroup.procs"), []byte(strconv.Itoa(left.Process.Pid)), 0); err != nil {
		t.Fatal(err)
	}
	restart(t, h, u, [16]byte{2})
	u.stopped = leaves("inactive", true)
	refused(t, h, u, first, "stop")
}
