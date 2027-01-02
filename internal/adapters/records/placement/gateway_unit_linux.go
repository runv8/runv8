package placement

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"time"

	systemd "github.com/coreos/go-systemd/v22/dbus"
	"github.com/godbus/dbus/v5"

	systembus "github.com/runv8/runv8/internal/adapters/systemd"
)

// GatewayUnitObservation is a single snapshot of a gateway unit.
type GatewayUnitObservation struct {
	Name         string
	ActiveState  string
	SubState     string
	MainPID      uint32
	InvocationID [16]byte
	ControlGroup string
	Slice        string
	Running      bool
}

// unitReadBudget bounds one read of a unit under a context with no earlier
// deadline.
const unitReadBudget = 25 * time.Second

// unitProperties reads all properties of unit name over a connection of its own
// to PID 1, closed before it returns. It subscribes to no signal, and ctx ending
// aborts it wherever it waits.
func unitProperties(ctx context.Context, name string) (map[string]dbus.Variant, error) {
	ctx, cancel := context.WithTimeout(ctx, unitReadBudget)
	defer cancel()
	bus, err := systembus.Open(ctx)
	if err != nil {
		return nil, err
	}
	defer bus.Close()
	body, err := bus.Call(dbus.ObjectPath("/org/freedesktop/systemd1/unit/"+systemd.PathBusEscape(name)), "org.freedesktop.DBus.Properties.GetAll", "")
	if err != nil {
		return nil, err
	}
	var properties map[string]dbus.Variant
	if err := dbus.Store(body, &properties); err != nil {
		return nil, err
	}
	return properties, nil
}

// ReadGatewayUnit observes a gateway without starting or stopping it. A unit
// systemd says it does not know (NoSuchUnit) is observed as an inactive one, as
// a systemd that loads the instance to answer reports it: what may be left of
// it is for the check of its cgroup, as for any stopped unit.
func ReadGatewayUnit(ctx context.Context, id string) (GatewayUnitObservation, error) {
	var observation GatewayUnitObservation
	if ctx == nil || !id128(id) {
		return observation, fmt.Errorf("invalid gateway instance ID")
	}
	name := "runv8-gw@" + id + ".service"
	properties, err := unitProperties(ctx, name)
	var dbusErr dbus.Error
	if errors.As(err, &dbusErr) && dbusErr.Name == "org.freedesktop.systemd1.NoSuchUnit" {
		return GatewayUnitObservation{Name: name, ActiveState: "inactive", SubState: "dead"}, nil
	}
	if err != nil {
		return observation, fmt.Errorf("read %s: %w", name, err)
	}
	observation.Name = name
	var activeOK, subOK, sliceOK, groupOK, pidOK, idOK bool
	observation.ActiveState, activeOK = properties["ActiveState"].Value().(string)
	observation.SubState, subOK = properties["SubState"].Value().(string)
	observation.Slice, sliceOK = properties["Slice"].Value().(string)
	observation.ControlGroup, groupOK = properties["ControlGroup"].Value().(string)
	observation.MainPID, pidOK = properties["MainPID"].Value().(uint32)
	rawID, idOK := properties["InvocationID"].Value().([]byte)
	if !activeOK || observation.ActiveState == "" || !subOK || observation.SubState == "" ||
		!sliceOK || !groupOK || !pidOK || !idOK || (len(rawID) != 0 && len(rawID) != len(observation.InvocationID)) {
		return GatewayUnitObservation{}, fmt.Errorf("%s has invalid or incomplete runtime properties", name)
	}
	copy(observation.InvocationID[:], rawID)
	if observation.ActiveState == "active" && observation.SubState == "running" {
		if observation.Slice != "system.slice" || observation.ControlGroup != "/system.slice/"+name ||
			observation.MainPID == 0 || observation.MainPID > math.MaxInt32 || observation.InvocationID == [16]byte{} {
			return GatewayUnitObservation{}, fmt.Errorf("%s has invalid or incomplete runtime properties", name)
		}
		observation.Running = true
	}
	return observation, nil
}

// VerifyGatewayInvocation checks that an assignment still names the observed
// running invocation of its gateway unit. It does not start the unit.
func VerifyGatewayInvocation(ctx context.Context, instance, generation string) error {
	if ctx == nil || !id128(instance) || !id128(generation) {
		return fmt.Errorf("invalid gateway invocation identity")
	}
	observation, err := ReadGatewayUnit(ctx, instance)
	if err != nil {
		return err
	}
	if !observation.Running || hex.EncodeToString(observation.InvocationID[:]) != generation {
		return fmt.Errorf("gateway invocation changed")
	}
	return ctx.Err()
}

// unitJobBudget bounds the wait for a start or stop job under a context with no
// earlier deadline.
const unitJobBudget = 10 * time.Minute

// StopGatewayUnit asks systemd to stop one invocation of the instance and waits
// for that job. It asks on the object that names the invocation, not the unit,
// so that an invocation which has taken its place is left running. systemd
// refuses an invocation it no longer has, which is no error here: nothing of it
// is left to ask for. A job that ended does not show the unit stopped: the
// caller observes it. Cancellation does not cancel a job already sent to
// systemd.
func StopGatewayUnit(ctx context.Context, id string, invocation [16]byte) error {
	if invocation == [16]byte{} {
		return fmt.Errorf("invalid gateway invocation")
	}
	object := dbus.ObjectPath("/org/freedesktop/systemd1/unit/" + systemd.PathBusEscape(hex.EncodeToString(invocation[:])))
	err := gatewayUnitJob(ctx, "stop", id, object, "org.freedesktop.systemd1.Unit.Stop", "fail")
	var dbusErr dbus.Error
	if errors.As(err, &dbusErr) && dbusErr.Name == "org.freedesktop.systemd1.NoUnitForInvocationID" {
		return nil
	}
	return err
}

// StartGatewayUnit asks systemd to start the instance and waits for that job. A
// job that ended does not show the unit running: the caller observes it.
// Cancellation does not cancel a job already sent to systemd.
func StartGatewayUnit(ctx context.Context, id string) error {
	return gatewayUnitJob(ctx, "start", id, "/org/freedesktop/systemd1", "org.freedesktop.systemd1.Manager.StartUnit", "runv8-gw@"+id+".service", "fail")
}

// gatewayUnitJob runs one job of the instance's unit, which member on path asks
// for with args, over a connection of its own to PID 1, closed before it
// returns; ctx ending aborts it wherever it waits.
func gatewayUnitJob(ctx context.Context, verb, id string, path dbus.ObjectPath, member string, args ...interface{}) error {
	if ctx == nil || !id128(id) {
		return fmt.Errorf("invalid gateway instance ID")
	}
	name := "runv8-gw@" + id + ".service"
	ctx, cancel := context.WithTimeout(ctx, unitJobBudget)
	defer cancel()
	bus, err := systembus.Open(ctx)
	if err != nil {
		return fmt.Errorf("%s %s: %w", verb, name, err)
	}
	defer bus.Close()
	result, err := bus.UnitJob(name, path, member, args...)
	if err != nil {
		return fmt.Errorf("%s %s: %w", verb, name, err)
	}
	if result != "done" {
		return fmt.Errorf("%s %s: job result %q", verb, name, result)
	}
	return nil
}
