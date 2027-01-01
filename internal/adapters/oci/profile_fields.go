package bundle

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"

	specs "github.com/opencontainers/runtime-spec/specs-go"
)

// These are the fields with an explicit disposition.
// An unknown name is refused even when its value is empty or null.
func validateProfileFields(fields map[string]json.RawMessage) error {
	if err := profileFieldNames("", fields, "ociVersion", "root", "process", "mounts", "hooks", "hostname", "domainname", "annotations", "linux"); err != nil {
		return err
	}
	for _, row := range []struct {
		name    string
		allowed []string
	}{
		{"root", []string{"path", "readonly"}},
		{"process", []string{"terminal", "args", "env", "cwd", "user", "capabilities", "rlimits", "noNewPrivileges", "apparmorProfile", "selinuxLabel", "oomScoreAdj", "ioPriority", "scheduler", "consoleSize", "execCPUAffinity"}},
		{"linux", []string{"namespaces", "cgroupsPath", "resources", "sysctl", "devices", "seccomp", "maskedPaths", "readonlyPaths", "mountLabel", "rootfsPropagation", "uidMappings", "gidMappings", "personality", "intelRdt", "timeOffsets"}},
	} {
		raw, present := fields[row.name]
		if !present || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			continue
		}
		object, err := decodeRawObject(raw)
		if err != nil {
			return fmt.Errorf("%w: invalid %s object", ErrInvalidBundle, row.name)
		}
		if err := profileFieldNames(row.name, object, row.allowed...); err != nil {
			return err
		}
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	return validateKnownFields(encoded, "", reflect.TypeOf(profileSchema{}))
}

// Pin the nested names to the existing OCI schema. The disposition table above
// still decides which top-level features runv8 accepts. execCPUAffinity is the
// table's additional process member (the OCI runtime spec's initial and final
// CPU lists).
type profileSchema struct {
	specs.Spec
	Process *profileProcess `json:"process"`
}

type profileProcess struct {
	specs.Process
	ExecCPUAffinity *struct {
		Initial string `json:"initial"`
		Final   string `json:"final"`
	} `json:"execCPUAffinity"`
}

// Inspect object members without applying process-only settings to a module.
// Map keys are data (annotations, clocks, RDMA devices); their object values
// still have a schema. JSON scalar types are checked by their owning parser.
func validateKnownFields(data []byte, prefix string, typ reflect.Type) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return nil
	}
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	switch typ.Kind() {
	case reflect.Struct:
		object, err := decodeRawObject(data)
		if err != nil {
			return resourceRefusal(prefix)
		}
		known := make(map[string]reflect.Type)
		var collect func(reflect.Type)
		collect = func(t reflect.Type) {
			for i := 0; i < t.NumField(); i++ {
				field := t.Field(i)
				platform := field.Tag.Get("platform")
				if platform != "" && !strings.Contains(","+platform+",", ",linux,") {
					continue
				}
				name := strings.Split(field.Tag.Get("json"), ",")[0]
				if field.Anonymous && name == "" {
					collect(field.Type)
					continue
				}
				if name != "" && name != "-" {
					known[name] = field.Type
				}
			}
		}
		collect(typ)
		var names []string
		for name := range object {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			field := name
			if prefix != "" {
				field = prefix + "." + name
			}
			child, exists := known[name]
			if !exists {
				return resourceRefusal(field)
			}
			if err := validateKnownFields(object[name], field, child); err != nil {
				return err
			}
		}
	case reflect.Slice, reflect.Array:
		var entries []json.RawMessage
		if err := json.Unmarshal(data, &entries); err != nil {
			return resourceRefusal(prefix)
		}
		for i, entry := range entries {
			if err := validateKnownFields(entry, fmt.Sprintf("%s[%d]", prefix, i), typ.Elem()); err != nil {
				return err
			}
		}
	case reflect.Map:
		object, err := decodeRawObject(data)
		if err != nil {
			return resourceRefusal(prefix)
		}
		var names []string
		for name := range object {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			// The key stays out of the refused field, which names the map.
			if err := validateKnownFields(object[name], prefix, typ.Elem()); err != nil {
				return err
			}
		}
	}
	return nil
}

func profileFieldNames(parent string, fields map[string]json.RawMessage, allowed ...string) error {
	known := make(map[string]bool, len(allowed))
	for _, name := range allowed {
		known[name] = true
	}
	var unknown []string
	for name := range fields {
		if !known[name] {
			unknown = append(unknown, name)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	field := unknown[0]
	if parent != "" {
		field = parent + "." + field
	}
	return resourceRefusal(field)
}

func supportedOCIVersion(version string) bool {
	parts := strings.Split(version, ".")
	if len(parts) != 3 || parts[0] != "1" || (parts[1] != "0" && parts[1] != "1" && parts[1] != "2" && parts[1] != "3") {
		return false
	}
	patch := parts[2]
	if patch == "" || len(patch) > 1 && patch[0] == '0' {
		return false
	}
	for _, digit := range patch {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}
