package placement

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"strings"

	systemd "github.com/coreos/go-systemd/v22/dbus"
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

// ReadGatewayUnit observes a gateway without starting or stopping it.
func ReadGatewayUnit(ctx context.Context, conn *systemd.Conn, id string) (GatewayUnitObservation, error) {
	var observation GatewayUnitObservation
	if ctx == nil || conn == nil || len(id) != 32 || strings.Trim(id, "0123456789abcdef") != "" {
		return observation, fmt.Errorf("invalid gateway connection or instance ID")
	}
	name := "runv8-gw@" + id + ".service"
	properties, err := conn.GetAllPropertiesContext(ctx, name)
	if err != nil {
		return observation, fmt.Errorf("read %s: %w", name, err)
	}
	observation.Name = name
	var activeOK, subOK, sliceOK, groupOK, pidOK, idOK bool
	observation.ActiveState, activeOK = properties["ActiveState"].(string)
	observation.SubState, subOK = properties["SubState"].(string)
	observation.Slice, sliceOK = properties["Slice"].(string)
	observation.ControlGroup, groupOK = properties["ControlGroup"].(string)
	observation.MainPID, pidOK = properties["MainPID"].(uint32)
	rawID, idOK := properties["InvocationID"].([]byte)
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
	if ctx == nil || len(instance) != 32 || strings.Trim(instance, "0123456789abcdef") != "" || len(generation) != 32 || strings.Trim(generation, "0123456789abcdef") != "" {
		return fmt.Errorf("invalid gateway invocation identity")
	}
	conn, err := systemd.NewSystemConnectionContext(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	name := "runv8-gw@" + instance + ".service"
	properties, err := conn.GetAllPropertiesContext(ctx, name)
	if err != nil {
		return err
	}
	active, activeOK := properties["ActiveState"].(string)
	sub, subOK := properties["SubState"].(string)
	slice, sliceOK := properties["Slice"].(string)
	group, groupOK := properties["ControlGroup"].(string)
	pid, pidOK := properties["MainPID"].(uint32)
	invocation, invocationOK := properties["InvocationID"].([]byte)
	if !activeOK || active != "active" || !subOK || sub != "running" ||
		!sliceOK || slice != "system.slice" || !groupOK || group != "/system.slice/"+name ||
		!pidOK || pid == 0 || pid > math.MaxInt32 || !invocationOK || len(invocation) != 16 ||
		hex.EncodeToString(invocation) != generation || strings.Trim(generation, "0") == "" {
		return fmt.Errorf("gateway invocation changed")
	}
	return ctx.Err()
}

// StopGatewayUnit asks systemd to stop the instance and waits for that job. A
// job that ended does not show the unit stopped: the caller observes it. The
// caller owns conn. Cancellation does not cancel a job already sent to systemd.
func StopGatewayUnit(ctx context.Context, conn *systemd.Conn, id string) error {
	if conn == nil || len(id) != 32 || strings.Trim(id, "0123456789abcdef") != "" {
		return fmt.Errorf("invalid gateway connection or instance ID")
	}
	name := "runv8-gw@" + id + ".service"
	result := make(chan string, 1)
	if _, err := conn.StopUnitContext(ctx, name, "fail", result); err != nil {
		return fmt.Errorf("stop %s: %w", name, err)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case status := <-result:
		if status != "done" {
			return fmt.Errorf("stop %s: job result %q", name, status)
		}
	}
	return nil
}

// StartGatewayUnit starts the instance and returns its observed process identity.
// The caller owns conn. Cancellation does not cancel a job already sent to systemd.
func StartGatewayUnit(ctx context.Context, conn *systemd.Conn, id string) (string, uint32, string, [16]byte, error) {
	var invocation [16]byte
	if conn == nil || len(id) != 32 || strings.Trim(id, "0123456789abcdef") != "" {
		return "", 0, "", invocation, fmt.Errorf("invalid gateway connection or instance ID")
	}
	name := "runv8-gw@" + id + ".service"
	result := make(chan string, 1)
	if _, err := conn.StartUnitContext(ctx, name, "fail", result); err != nil {
		return "", 0, "", invocation, fmt.Errorf("start %s: %w", name, err)
	}
	select {
	case <-ctx.Done():
		return "", 0, "", invocation, ctx.Err()
	case status := <-result:
		if status != "done" {
			return "", 0, "", invocation, fmt.Errorf("start %s: job result %q", name, status)
		}
	}
	unit, err := conn.GetUnitPropertiesContext(ctx, name)
	if err != nil {
		return "", 0, "", invocation, fmt.Errorf("read %s: %w", name, err)
	}
	service, err := conn.GetUnitTypePropertiesContext(ctx, name, "Service")
	if err != nil {
		return "", 0, "", invocation, fmt.Errorf("read %s service: %w", name, err)
	}
	active, activeOK := unit["ActiveState"].(string)
	sub, subOK := unit["SubState"].(string)
	slice, sliceOK := service["Slice"].(string)
	group, groupOK := service["ControlGroup"].(string)
	pid, pidOK := service["MainPID"].(uint32)
	rawID, idOK := unit["InvocationID"].([]byte)
	if !activeOK || active != "active" || !subOK || sub != "running" ||
		!sliceOK || slice != "system.slice" || !groupOK || group != "/system.slice/"+name ||
		!pidOK || pid == 0 || pid > math.MaxInt32 || !idOK || len(rawID) != len(invocation) {
		return "", 0, "", invocation, fmt.Errorf("%s has invalid or incomplete runtime properties", name)
	}
	copy(invocation[:], rawID)
	if invocation == [16]byte{} {
		return "", 0, "", invocation, fmt.Errorf("%s has empty invocation ID", name)
	}
	return name, pid, group, invocation, nil
}
