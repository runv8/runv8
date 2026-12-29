package bundle

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
)

const (
	MaxModuleBytes   = 1 << 20
	MaxManifestBytes = 64 << 10
	maxConfigBytes   = 1 << 20
)

var (
	ErrInvalidBundle              = errors.New("invalid OCI bundle")
	ErrInvalidIdentifier          = errors.New("invalid runtime identifier")
	ErrInvalidAnnotations         = errors.New("invalid CRI-O annotations")
	ErrInvalidManifest            = errors.New("invalid runv8 manifest")
	ErrUnsupportedManifestAPI     = errors.New("unsupported runv8 manifest engine API")
	ErrUnsupportedManifestVersion = errors.New("unsupported runv8 manifest format version")
	ErrUnsupportedProfile         = errors.New("unsupported synthetic OCI profile")
	ErrUnsupportedStopSignal      = errors.New("unsupported stop signal")
	ErrPathEscape                 = errors.New("bundle path escapes its root")
	ErrModuleTooLarge             = errors.New("module exceeds the 1 MiB limit")
	ErrManifestTooLarge           = errors.New("manifest exceeds the 64 KiB limit")
	ErrFileTooLarge               = errors.New("file exceeds its read limit")
	ErrNotRegularFile             = errors.New("bundle file is not a regular file")
	ErrBirthTimeUnsupported       = errors.New("bundle filesystem does not report birth time")
	ErrSecurePathUnsupported      = errors.New("secure bundle path resolution requires linux/amd64 openat2")
)

const (
	AnnotationContainerType = "io.kubernetes.cri-o.ContainerType"
	AnnotationSandboxID     = "io.kubernetes.cri-o.SandboxID"
	// containerd's CRI plugin writes the same facts under its own names.
	AnnotationContainerdContainerType = "io.kubernetes.cri.container-type"
	AnnotationContainerdSandboxID     = "io.kubernetes.cri.sandbox-id"
	AnnotationStopSignal              = "org.opencontainers.image.stopSignal"
	AnnotationImageDigest             = reservedAnnotationPrefix + "image-digest"
	// AnnotationSandboxNamespace is the Pod's namespace (containerd's CRI).
	AnnotationSandboxNamespace = "io.kubernetes.cri.sandbox-namespace"
	// AnnotationHostGroup is a Pod annotation naming the Host group, passed
	// through by containerd's pod_annotations setting.
	AnnotationHostGroup     = podAnnotationPrefix + "host-group"
	annotationCRIStopSignal = "io.kubernetes.cri-o.StopSignal"
	// CRI-O's names for the Pod's namespace and cgroup parent.
	annotationCRIONamespace    = "io.kubernetes.cri-o.Namespace"
	annotationCRIOCgroupParent = "io.kubernetes.cri-o.CgroupParent"

	// podAnnotationPrefix and reservedAnnotationPrefix are the one domain the
	// product names, runv8.dev, in its two spellings: a Kubernetes annotation
	// takes the domain as a prefix, an OCI annotation reverses it. A change of
	// domain changes both here.
	podAnnotationPrefix      = "runv8.dev/"
	reservedAnnotationPrefix = "dev.runv8."

	ContainerTypeSandbox   = "sandbox"
	ContainerTypeContainer = "container"
	EngineAPI              = "runv8-json-v1"
)

// Manifest identifies the single module supported by the bundle profile.
type Manifest struct {
	FormatVersion int    `json:"format_version"`
	Entrypoint    string `json:"entrypoint"`
	EngineAPI     string `json:"engine_api"`
}

// Bundle owns a private copy of the module bytes. Code returns another copy so
// callers cannot mutate the bytes covered by Digest.
//
// Digest is the module SHA-256 as bare lowercase hex: the one representation
// carried unchanged by CreateRequest.BundleDigest, the manager task record and
// the host wire's Prepare.module_digest. ImageDigest
// is the separate OCI image digest and keeps its "sha256:" prefix. A sandbox
// bundle has no module, so its Digest is empty.
type Bundle struct {
	// RootPath is the OCI root.path: where the rootfs is, or where a runtime
	// that passes the rootfs as mounts (containerd) expects it.
	RootPath string
	Identity Identity
	// CgroupsPath and CgroupParent are copied from the same validated config
	// as the sandbox identity; the Pod lookup must not reopen an unchecked config.
	CgroupsPath  string
	CgroupParent string
	// NetworkNSPath is the Pod's network namespace a sandbox config names
	// (containerd's CRI pins it under /run/netns); the Front listens there.
	NetworkNSPath string
	// Namespace and HostGroup feed the Manager's group_by policy.
	Namespace        string
	HostGroup        string
	ContainerType    string
	AnnotationFamily string
	SandboxID        string
	// PodLimits is what a sandbox bundle says of its Pod's limits; the
	// launcher and the Manager decide on it before a task service starts.
	PodLimits PodLimits
	// DedicatedLimits contains OCI app limits for the dedicated cgroup caller to enforce.
	DedicatedLimits *DedicatedLimits
	Digest          string
	module          []byte
	env             map[string]string
}

// Code returns a copy of the module bytes pinned by this Bundle.
func (b Bundle) Code() []byte {
	return bytes.Clone(b.module)
}

// Environment returns the app's environment without exposing the pinned copy.
func (b Bundle) Environment() map[string]string {
	return maps.Clone(b.env)
}

// LoadConfig validates config.json alone and reads no module: it identifies a
// bundle whose rootfs is not mounted yet, such as containerd's when the launcher
// starts. Create still pins the module with LoadRoot.
// The caller authenticates the bundle root walk and passes its pinned proc-fd
// path when this identity will authorize a Create or CLI delete; LoadConfig
// alone does not establish trust in a pathname.
func LoadConfig(ctx context.Context, bundleDir string) (Bundle, error) {
	return load(ctx, bundleDir, false)
}

// LoadDedicatedConfig opts into the dedicated-cgroup resource policy.
// The caller must establish and enforce the exact Pod cgroup before execution.
func LoadDedicatedConfig(ctx context.Context, bundleDir string) (Bundle, error) {
	return load(ctx, bundleDir, true)
}

// LoadRoot validates config.json and reads application code through a borrowed
// root directory FD. The caller has checked and pinned that root and retains
// ownership of the descriptor. The bundle's root.path is not reopened.
func LoadRoot(ctx context.Context, bundleDir string, rootFD int) (Bundle, error) {
	loaded, err := LoadConfig(ctx, bundleDir)
	return loadRootModule(ctx, loaded, err, rootFD)
}

// LoadDedicatedRoot applies the dedicated policy and reads code through rootFD.
func LoadDedicatedRoot(ctx context.Context, bundleDir string, rootFD int) (Bundle, error) {
	loaded, err := LoadDedicatedConfig(ctx, bundleDir)
	return loadRootModule(ctx, loaded, err, rootFD)
}

func loadRootModule(ctx context.Context, loaded Bundle, err error, rootFD int) (Bundle, error) {
	if err != nil || loaded.ContainerType == ContainerTypeSandbox {
		return loaded, err
	}
	if rootFD < 0 {
		return Bundle{}, fmt.Errorf("%w: invalid root descriptor", ErrInvalidBundle)
	}
	return loadModule(ctx, loaded, rootFD)
}

func load(ctx context.Context, bundleDir string, dedicated bool) (Bundle, error) {
	if ctx == nil {
		return Bundle{}, fmt.Errorf("%w: nil context", ErrInvalidBundle)
	}
	if err := ctx.Err(); err != nil {
		return Bundle{}, err
	}
	if bundleDir == "" {
		return Bundle{}, fmt.Errorf("%w: empty bundle path", ErrInvalidBundle)
	}

	configData, identity, directoryFD, err := readConfig(bundleDir)
	if err != nil {
		return Bundle{}, fmt.Errorf("read OCI config: %w", err)
	}
	defer closeRootFS(directoryFD)
	config, err := parseRuntimeConfigPolicy(configData, dedicated)
	if err != nil {
		return Bundle{}, err
	}

	loaded := Bundle{
		Identity:         identity,
		RootPath:         config.rootPath,
		CgroupsPath:      config.cgroupsPath,
		CgroupParent:     config.cgroupParent,
		NetworkNSPath:    config.networkNSPath,
		Namespace:        config.namespace,
		HostGroup:        config.hostGroup,
		ContainerType:    config.containerType,
		AnnotationFamily: config.annotationFamily,
		SandboxID:        config.sandboxID,
		PodLimits:        config.podLimits,
		env:              config.env,
		DedicatedLimits:  config.dedicatedLimits,
	}
	return loaded, nil
}

func loadModule(ctx context.Context, loaded Bundle, rootFD int) (Bundle, error) {
	if err := ctx.Err(); err != nil {
		return Bundle{}, err
	}
	manifestData, err := readRootFile(rootFD, "runv8/manifest.json", MaxManifestBytes)
	if errors.Is(err, ErrFileTooLarge) {
		return Bundle{}, ErrManifestTooLarge
	}
	if err != nil {
		return Bundle{}, fmt.Errorf("read runv8 manifest: %w", err)
	}
	manifest, err := parseManifest(manifestData)
	if err != nil {
		return Bundle{}, err
	}
	if err := ctx.Err(); err != nil {
		return Bundle{}, err
	}

	entrypoint, err := validateEntryPoint(manifest.Entrypoint)
	if err != nil {
		return Bundle{}, err
	}
	module, err := readRootFile(rootFD, entrypoint, MaxModuleBytes)
	if errors.Is(err, ErrFileTooLarge) {
		return Bundle{}, ErrModuleTooLarge
	}
	if err != nil {
		return Bundle{}, fmt.Errorf("read runv8 module: %w", err)
	}
	if err := validateModuleSize(len(module)); err != nil {
		return Bundle{}, err
	}

	digest := sha256.Sum256(module)
	loaded.module = bytes.Clone(module)
	loaded.Digest = hex.EncodeToString(digest[:])
	return loaded, nil
}

func parseManifest(data []byte) (Manifest, error) {
	if len(data) > MaxManifestBytes {
		return Manifest{}, ErrManifestTooLarge
	}
	if err := rejectDuplicateJSONKeys(data); err != nil {
		return Manifest{}, fmt.Errorf("%w: %v", ErrInvalidManifest, err)
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var manifest Manifest
	if err := decoder.Decode(&manifest); err != nil {
		return Manifest{}, fmt.Errorf("%w: %v", ErrInvalidManifest, err)
	}
	if err := requireJSONEOF(decoder); err != nil {
		return Manifest{}, fmt.Errorf("%w: %v", ErrInvalidManifest, err)
	}
	if manifest.FormatVersion != 1 {
		return Manifest{}, ErrUnsupportedManifestVersion
	}
	if manifest.EngineAPI != EngineAPI {
		return Manifest{}, ErrUnsupportedManifestAPI
	}
	if _, err := validateEntryPoint(manifest.Entrypoint); err != nil {
		return Manifest{}, err
	}
	return manifest, nil
}

func validateModuleSize(size int) error {
	if size < 0 || size > MaxModuleBytes {
		return ErrModuleTooLarge
	}
	return nil
}

func rejectDuplicateJSONKeys(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := consumeJSONValue(decoder); err != nil {
		return err
	}
	return requireJSONEOF(decoder)
}

func consumeJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, isDelimiter := token.(json.Delim)
	if !isDelimiter {
		return nil
	}

	switch delimiter {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return fmt.Errorf("object key is not a string")
			}
			if _, duplicate := seen[key]; duplicate {
				return fmt.Errorf("duplicate object key %q", key)
			}
			seen[key] = struct{}{}
			if err := consumeJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil {
			return err
		}
		if end != json.Delim('}') {
			return fmt.Errorf("unterminated JSON object")
		}
	case '[':
		for decoder.More() {
			if err := consumeJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil {
			return err
		}
		if end != json.Delim(']') {
			return fmt.Errorf("unterminated JSON array")
		}
	default:
		return fmt.Errorf("unexpected JSON delimiter %q", delimiter)
	}
	return nil
}

func requireJSONEOF(decoder *json.Decoder) error {
	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}
