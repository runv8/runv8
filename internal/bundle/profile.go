package bundle

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/runv8/runv8/internal/jsontext"
)

type runtimeConfig struct {
	env              map[string]string
	rootPath         string
	cgroupsPath      string
	networkNSPath    string
	namespace        string
	hostGroup        string
	cgroupParent     string
	containerType    string
	annotationFamily string
	sandboxID        string
	podLimits        PodLimits
	dedicatedLimits  *DedicatedLimits
}

// containerdDefaultSysctls are the sysctls that containerd's CRI, with its
// default settings (enable_unprivileged_ports and enable_unprivileged_icmp),
// writes into a sandbox with its own network namespace. They concern the Pod's network
// namespace, which the CRI owns, so runv8 accepts them with exactly these
// values without applying them.
var containerdDefaultSysctls = map[string]string{
	"net.ipv4.ip_unprivileged_port_start": "0",
	"net.ipv4.ping_group_range":           "0 2147483647",
}

func parseRuntimeConfig(data []byte) (runtimeConfig, error) {
	return parseRuntimeConfigPolicy(data, false)
}

func parseRuntimeConfigPolicy(data []byte, dedicated bool) (runtimeConfig, error) {
	var config runtimeConfig
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return config, fmt.Errorf("%w: %v", ErrInvalidBundle, err)
	}

	fields, err := decodeRawObject(data)
	if err != nil {
		return config, fmt.Errorf("%w: %v", ErrInvalidBundle, err)
	}
	if err := validateProfileFields(fields); err != nil {
		return config, err
	}
	// The other OCI fields a container runtime writes (hostname, capabilities,
	// linux namespaces and the like) are not applied: the module runs in V8,
	// not as a process. Fields that would need runv8 to act are refused when
	// set: a terminal, hooks, sysctl and devices.

	var ociVersion string
	if err := decodeRequired(fields, "ociVersion", &ociVersion); err != nil || ociVersion == "" {
		return config, fmt.Errorf("%w: missing OCI version", ErrInvalidBundle)
	}
	if !supportedOCIVersion(ociVersion) {
		return config, resourceRefusal("ociVersion")
	}

	rootFields, err := decodeRequiredRawObject(fields, "root")
	if err != nil {
		return config, fmt.Errorf("%w: invalid root object", ErrInvalidBundle)
	}
	if err := decodeRequired(rootFields, "path", &config.rootPath); err != nil {
		return config, fmt.Errorf("%w: missing root path", ErrInvalidBundle)
	}
	if err := validateRootPath(config.rootPath); err != nil {
		return config, err
	}
	if readonly, exists := rootFields["readonly"]; exists {
		var ignored bool
		if err := json.Unmarshal(readonly, &ignored); err != nil {
			return config, fmt.Errorf("%w: invalid root readonly flag", ErrInvalidBundle)
		}
	}

	processFields, err := decodeRequiredRawObject(fields, "process")
	if err != nil {
		return config, fmt.Errorf("%w: invalid process object", ErrInvalidBundle)
	}
	if terminal, exists := processFields["terminal"]; exists {
		var enabled bool
		if err := json.Unmarshal(terminal, &enabled); err != nil {
			return config, fmt.Errorf("%w: invalid terminal flag", ErrInvalidBundle)
		}
		if enabled {
			return config, resourceRefusal("process.terminal")
		}
	}
	var processEnv []string
	env, hasEnv := processFields["env"]
	if args, exists := processFields["args"]; exists {
		var values []string
		if err := json.Unmarshal(args, &values); err != nil {
			return config, fmt.Errorf("%w: invalid process args", ErrInvalidBundle)
		}
	}
	if cwd, exists := processFields["cwd"]; exists {
		var value string
		if err := json.Unmarshal(cwd, &value); err != nil {
			return config, fmt.Errorf("%w: invalid process cwd", ErrInvalidBundle)
		}
		// The working directory is not used by the module.
		_ = value
	}

	if mounts, exists := fields["mounts"]; exists && !bytes.Equal(bytes.TrimSpace(mounts), []byte("null")) {
		var entries []json.RawMessage
		if err := json.Unmarshal(mounts, &entries); err != nil {
			return config, fmt.Errorf("%w: invalid mounts", ErrInvalidBundle)
		}
		// Mounts are not made: the module reads nothing but its rootfs files.
		_ = entries
	}
	if hooks, exists := fields["hooks"]; exists && !bytes.Equal(bytes.TrimSpace(hooks), []byte("null")) {
		var lists map[string][]json.RawMessage
		if err := json.Unmarshal(hooks, &lists); err != nil {
			return config, fmt.Errorf("%w: invalid hooks", ErrInvalidBundle)
		}
		for name, list := range lists {
			if len(list) != 0 {
				return config, resourceRefusal("hooks." + name)
			}
		}
	}
	// Determine the validated task kind before the app-only resource default.
	// Other profile and resource validators still run independently.
	var annotations map[string]string
	if err := decodeRequired(fields, "annotations", &annotations); err != nil {
		return config, fmt.Errorf("%w: missing OCI annotations", ErrInvalidBundle)
	}
	validatedAnnotations, err := validateAnnotations(annotations)
	if err != nil {
		return config, err
	}
	if hasEnv {
		if validatedAnnotations.ContainerType == ContainerTypeContainer && !jsontext.ValidUnicode(env) {
			return config, fmt.Errorf("%w: invalid process environment", ErrInvalidBundle)
		}
		if err := json.Unmarshal(env, &processEnv); err != nil {
			return config, fmt.Errorf("%w: invalid process environment", ErrInvalidBundle)
		}
	}
	if dedicated && validatedAnnotations.AnnotationFamily != "containerd" {
		return config, resourceRefusal("annotations")
	}
	if linux, exists := fields["linux"]; exists && !bytes.Equal(bytes.TrimSpace(linux), []byte("null")) {
		linuxFields, err := decodeRawObject(linux)
		if err != nil {
			return config, fmt.Errorf("%w: invalid linux object", ErrInvalidBundle)
		}
		if resources, present := linuxFields["resources"]; present {
			var limits *DedicatedLimits
			if dedicated && validatedAnnotations.ContainerType == ContainerTypeContainer {
				limits = &DedicatedLimits{}
			}
			if err := validateResourcesPolicy(resources, "linux.resources", validatedAnnotations.ContainerType == ContainerTypeContainer, limits); err != nil {
				return config, err
			}
			config.dedicatedLimits = limits
		}
		if value, exists := linuxFields["cgroupsPath"]; exists {
			if bytes.Equal(bytes.TrimSpace(value), []byte("null")) || json.Unmarshal(value, &config.cgroupsPath) != nil {
				return config, fmt.Errorf("%w: linux.cgroupsPath must be a string", ErrInvalidBundle)
			}
		}
		if value, exists := linuxFields["namespaces"]; exists {
			var namespaces []struct {
				Type string `json:"type"`
				Path string `json:"path"`
			}
			if err := json.Unmarshal(value, &namespaces); err != nil {
				return config, fmt.Errorf("%w: invalid linux.namespaces", ErrInvalidBundle)
			}
			for _, namespace := range namespaces {
				if namespace.Type == "network" && namespace.Path != "" {
					if !strings.HasPrefix(namespace.Path, "/") || strings.IndexByte(namespace.Path, 0) >= 0 {
						return config, fmt.Errorf("%w: linux.namespaces network path must be absolute", ErrInvalidBundle)
					}
					config.networkNSPath = namespace.Path
				}
			}
		}
		if sysctl, exists := linuxFields["sysctl"]; exists {
			var values map[string]string
			if err := json.Unmarshal(sysctl, &values); err != nil {
				return config, fmt.Errorf("%w: invalid linux.sysctl", ErrInvalidBundle)
			}
			for key, value := range values {
				if expected, ok := containerdDefaultSysctls[key]; !ok || expected != value {
					return config, resourceRefusal("linux.sysctl " + key)
				}
			}
		}
		if devices, exists := linuxFields["devices"]; exists {
			var entries []json.RawMessage
			if err := json.Unmarshal(devices, &entries); err != nil {
				return config, fmt.Errorf("%w: invalid linux.devices", ErrInvalidBundle)
			}
			if len(entries) != 0 {
				return config, resourceRefusal("linux.devices")
			}
		}
	}

	config.containerType = validatedAnnotations.ContainerType
	if config.containerType == ContainerTypeSandbox {
		config.podLimits = readPodLimits(annotations)
	} else {
		if len(processEnv) != 0 {
			config.env = make(map[string]string, len(processEnv))
			for _, entry := range processEnv {
				name, value, found := strings.Cut(entry, "=")
				if !found || name == "" || strings.ContainsRune(entry, 0) {
					return config, fmt.Errorf("%w: invalid process environment", ErrInvalidBundle)
				}
				config.env[name] = value
			}
		}
		if dedicated && config.dedicatedLimits == nil {
			config.dedicatedLimits = &DedicatedLimits{}
		}
	}
	config.annotationFamily = validatedAnnotations.AnnotationFamily
	config.sandboxID = validatedAnnotations.SandboxID
	config.namespace = annotations[AnnotationSandboxNamespace]
	config.hostGroup = annotations[AnnotationHostGroup]
	config.cgroupParent = annotations["io.kubernetes.cri-o.CgroupParent"]
	return config, nil
}

type RuntimeAnnotations struct {
	AnnotationFamily string
	ContainerType    string
	SandboxID        string
}

func validateAnnotations(annotations map[string]string) (RuntimeAnnotations, error) {
	var validated RuntimeAnnotations
	for name := range annotations {
		if strings.HasPrefix(name, reservedAnnotationPrefix) && name != AnnotationImageDigest {
			return validated, resourceRefusal("annotations." + name)
		}
	}
	// CRI-O and containerd name the container type and the sandbox ID
	// differently.
	containerType, sandboxID, err := criIdentity(annotations)
	if err != nil {
		return validated, err
	}
	if containerType != ContainerTypeSandbox && containerType != ContainerTypeContainer {
		return validated, fmt.Errorf("%w: unsupported container type", ErrInvalidAnnotations)
	}
	if err := ValidateID(sandboxID); err != nil {
		return validated, fmt.Errorf("%w: sandbox ID: %v", ErrInvalidAnnotations, err)
	}
	// CRI-O does not set the runv8 image digest; when it is present it must be
	// a lowercase sha256 digest. The module digest checks the code that is run.
	if imageDigest, ok := annotations[AnnotationImageDigest]; ok && !validImageDigest(imageDigest) {
		return validated, fmt.Errorf("%w: image digest must be lowercase sha256", ErrInvalidAnnotations)
	}

	stopSignal := "SIGTERM"
	imageSignal, hasImageSignal := annotations[AnnotationStopSignal]
	crioSignal, hasCRIOSignal := annotations[annotationCRIStopSignal]
	if hasImageSignal && hasCRIOSignal && imageSignal != crioSignal {
		return validated, fmt.Errorf("%w: conflicting stop signal annotations", ErrUnsupportedStopSignal)
	}
	if hasImageSignal {
		stopSignal = imageSignal
	} else if hasCRIOSignal {
		stopSignal = crioSignal
	}
	switch stopSignal {
	case "SIGTERM", "15", "SIGKILL", "9":
	default:
		return validated, fmt.Errorf("%w: %q", ErrUnsupportedStopSignal, stopSignal)
	}

	validated.AnnotationFamily = "crio"
	if _, hasCRIO := annotations[AnnotationContainerType]; !hasCRIO {
		validated.AnnotationFamily = "containerd"
	}
	validated.ContainerType = containerType
	validated.SandboxID = sandboxID
	return validated, nil
}

func validImageDigest(digest string) bool {
	const prefix = "sha256:"
	if len(digest) != len(prefix)+64 || digest[:len(prefix)] != prefix {
		return false
	}
	for i := len(prefix); i < len(digest); i++ {
		c := digest[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ValidateID checks the ASCII identifier format used for task and sandbox IDs.
func ValidateID(id string) error {
	if len(id) < 1 || len(id) > 128 {
		return ErrInvalidIdentifier
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return ErrInvalidIdentifier
	}
	return nil
}

func decodeRawObject(data []byte) (map[string]json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	var fields map[string]json.RawMessage
	if err := decoder.Decode(&fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, errors.New("expected JSON object")
	}
	if err := requireJSONEOF(decoder); err != nil {
		return nil, err
	}
	return fields, nil
}

func decodeRequiredRawObject(fields map[string]json.RawMessage, key string) (map[string]json.RawMessage, error) {
	data, exists := fields[key]
	if !exists {
		return nil, fmt.Errorf("missing %s", key)
	}
	return decodeRawObject(data)
}

func decodeRequired(fields map[string]json.RawMessage, key string, target any) error {
	data, exists := fields[key]
	if !exists {
		return fmt.Errorf("missing %s", key)
	}
	return json.Unmarshal(data, target)
}

// criIdentity is the container type and sandbox ID from the CRI annotation
// families: CRI-O's and containerd's. A family is used only when both of its
// annotations are present; a partial family, or neither, is refused, and two
// complete families must agree on both values.
func criIdentity(annotations map[string]string) (containerType, sandboxID string, err error) {
	crioType, hasCRIOType := annotations[AnnotationContainerType]
	crioSandbox, hasCRIOSandbox := annotations[AnnotationSandboxID]
	ctrType, hasCtrType := annotations[AnnotationContainerdContainerType]
	ctrSandbox, hasCtrSandbox := annotations[AnnotationContainerdSandboxID]
	if hasCRIOType != hasCRIOSandbox {
		return "", "", fmt.Errorf("%w: partial CRI-O annotation family", ErrInvalidAnnotations)
	}
	if hasCtrType != hasCtrSandbox {
		return "", "", fmt.Errorf("%w: partial containerd annotation family", ErrInvalidAnnotations)
	}
	switch {
	case hasCRIOType && hasCtrType:
		if crioType != ctrType || crioSandbox != ctrSandbox {
			return "", "", fmt.Errorf("%w: the CRI-O and containerd annotation families disagree", ErrInvalidAnnotations)
		}
		return crioType, crioSandbox, nil
	case hasCRIOType:
		return crioType, crioSandbox, nil
	case hasCtrType:
		return ctrType, ctrSandbox, nil
	}
	return "", "", fmt.Errorf("%w: missing the container type and sandbox ID annotations", ErrInvalidAnnotations)
}
