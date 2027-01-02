//go:build linux && amd64

package supervisor

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"time"

	"github.com/godbus/dbus/v5"
	systembus "github.com/runv8/runv8/internal/adapters/systemd"
)

const (
	systemdManagerPath = dbus.ObjectPath("/org/freedesktop/systemd1")
	// What PID 1 answers when nothing is there (measured on systemd 257). The
	// two differ: an unknown invocation is not "no such unit".
	errNoSuchUnit             = "org.freedesktop.systemd1.NoSuchUnit"
	errNoUnitForInvocationID  = "org.freedesktop.systemd1.NoUnitForInvocationID"
	unitProbeBudget           = MaxStartupTimeout
	maxUnitName               = 256
	openRetryFirst, openRetry = 5 * time.Millisecond, 200 * time.Millisecond
)

// openSystemBus connects to PID 1's private socket and waits out a failure
// until ctx ends: opening sends nothing that matters, and a daemon-reload or
// daemon-reexec in progress only delays it. A peer that is not PID 1, a
// protocol error and a context without a deadline are final.
func openSystemBus(ctx context.Context) (*systembus.Conn, error) {
	for wait := openRetryFirst; ; wait = min(2*wait, openRetry) {
		bus, err := systembus.Open(ctx)
		if err == nil {
			return bus, nil
		}
		if errors.Is(err, systembus.ErrWrongPeer) || errors.Is(err, systembus.ErrProtocol) || errors.Is(err, systembus.ErrNoDeadline) || ctx.Err() != nil {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(err, ctx.Err())
		case <-time.After(wait):
		}
	}
}

// VerifyManagerDelegation checks what PID 1 knows about this process's unit
// against its actual parent cgroup and subgroup.
func VerifyManagerDelegation(ctx context.Context, member, subgroup string) error {
	bus, err := openSystemBus(ctx)
	if err != nil {
		return err
	}
	defer bus.Close()
	// GetUnitByPID takes a uint32 PID and returns the unit object path.
	body, err := bus.Call(systemdManagerPath, "org.freedesktop.systemd1.Manager.GetUnitByPID", uint32(os.Getpid()))
	if err != nil {
		return err
	}
	var unit dbus.ObjectPath
	if err := dbus.Store(body, &unit); err != nil {
		return err
	}
	body, err = bus.Call(unit, "org.freedesktop.DBus.Properties.GetAll", "org.freedesktop.systemd1.Service")
	if err != nil {
		return err
	}
	var props map[string]dbus.Variant
	if err := dbus.Store(body, &props); err != nil {
		return err
	}
	if props["ControlGroup"].Value() != member || props["Delegate"].Value() != true || props["DelegateSubgroup"].Value() != subgroup {
		return fmt.Errorf("unit must report ControlGroup=%s, Delegate=yes and DelegateSubgroup=%s", member, subgroup)
	}
	return nil
}

// SystemdUnitProbe is the dedicated journal's UnitProbe over PID 1's private
// socket. It keeps no state: each question opens its own connection, so it
// works across a daemon-reexec and needs no lifecycle. Anything not plainly
// "absent" is "present" or an error, never a guess: a unit that is loaded but
// inactive or failed, or only a stub of a name some other unit refers to, is
// present.
type SystemdUnitProbe struct{}

func validUnitName(name string) bool {
	return name != "" && len(name) <= maxUnitName && strings.IndexByte(name, 0) < 0 && path.Base(name) == name && name != "." && name != ".."
}

// UnitAbsent: GetUnit answers NoSuchUnit. An empty name is never asked: PID 1
// answers it with the caller's own unit.
func (SystemdUnitProbe) UnitAbsent(ctx context.Context, unit string) (bool, error) {
	if !validUnitName(unit) {
		return false, fmt.Errorf("unit probe: invalid unit name: %w", ErrInvalidConfig)
	}
	return systemdAbsent(ctx, "GetUnit", unit, errNoSuchUnit)
}

// InvocationAbsent: GetUnitByInvocationID answers NoUnitForInvocationID. An
// all-zero invocation is never asked: PID 1 answers it with a unit.
func (SystemdUnitProbe) InvocationAbsent(ctx context.Context, invocation string) (bool, error) {
	if !validInvocation(invocation) {
		return false, fmt.Errorf("unit probe: invalid invocation: %w", ErrInvalidConfig)
	}
	id, err := hex.DecodeString(invocation)
	if err != nil {
		return false, err
	}
	return systemdAbsent(ctx, "GetUnitByInvocationID", id, errNoUnitForInvocationID)
}

func systemdAbsent(ctx context.Context, method string, argument any, absentName string) (bool, error) {
	if ctx == nil {
		return false, ErrInvalidConfig
	}
	if !hasDeadline(ctx) {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, unitProbeBudget)
		defer cancel()
	}
	bus, err := openSystemBus(ctx)
	if err != nil {
		return false, err
	}
	defer bus.Close()
	body, err := bus.Call(systemdManagerPath, "org.freedesktop.systemd1.Manager."+method, argument)
	var failure dbus.Error
	if errors.As(err, &failure) && failure.Name == absentName {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	var unitPath dbus.ObjectPath
	if err = dbus.Store(body, &unitPath); err != nil {
		return false, err
	}
	if !unitPath.IsValid() || unitPath == "/" {
		return false, fmt.Errorf("unit probe: %s answered %q", method, unitPath)
	}
	return false, nil
}
