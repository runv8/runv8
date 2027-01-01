package bundle

import (
	"encoding/json"
	"errors"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/runv8/runv8/internal/adapters/hostlink/hostproto"
	podcgroup "github.com/runv8/runv8/internal/adapters/linux/cgroup"
)

// A binding is a volume a Pod mounts at /bindings/<NAME>, which its module reads
// as env.NAME. Mounts are not made: the Manager reads the volume's files where
// the kubelet keeps them, so only the kinds of volume the kubelet writes as
// files of its own are taken. Only mounts at /bindings or below are looked at.

const bindingsDirectory = "/bindings"

// bindingPlugins are the volumes a binding can be, by the name of their
// directory under a Pod's volumes.
var bindingPlugins = []string{"kubernetes.io~secret", "kubernetes.io~configmap", "kubernetes.io~projected", "kubernetes.io~downward-api"}

// BindingLimits holds the Manager's limits for declaring app bindings.
type BindingLimits struct {
	NameBytes, VolumeBytes, DiagnosticNameBytes int
}

// Bindings are the volumes a Pod declares as its module's bindings.
type Bindings struct {
	PodUID string `json:"pod_uid"`
	// Volumes has, of each NAME, its volume's directory under
	// <kubelet root>/pods/<UID>/volumes, as <plugin>/<volume>.
	Volumes map[string]string `json:"volumes"`
}

// Clone returns a copy that shares nothing with b.
func (b *Bindings) Clone() *Bindings {
	if b == nil {
		return nil
	}
	return &Bindings{PodUID: b.PodUID, Volumes: maps.Clone(b.Volumes)}
}

// Names returns the bindings' names, sorted, nil when there is none.
func (b *Bindings) Names() []string {
	if b == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(b.Volumes))
}

// Valid reports whether b names a Pod and, under well-formed names, volumes of
// the kinds a binding can be.
func (b *Bindings) Valid(limits BindingLimits) bool {
	if b == nil || !podcgroup.ValidPodUID(b.PodUID) || len(b.Volumes) == 0 {
		return false
	}
	for name, directory := range b.Volumes {
		volume, valid := bindingVolumeName(directory)
		if len(name) > limits.NameBytes || !hostproto.ValidBindingName(name) || !valid || len(volume) > limits.VolumeBytes {
			return false
		}
	}
	return true
}

// bindingVolumeName returns the volume name and reports whether the directory
// has a binding plugin and a single valid path component for the volume.
func bindingVolumeName(directory string) (string, bool) {
	plugin, volume, _ := strings.Cut(directory, "/")
	return volume, slices.Contains(bindingPlugins, plugin) && volume != "" && volume != "." && volume != ".." &&
		utf8.ValidString(volume) && !strings.ContainsAny(volume, "/\x00")
}

// bindingMount is a mount of a container at /bindings or below, as config.json
// has it.
type bindingMount struct {
	destination, source string
	readOnly            bool
}

// bindingMounts picks the mounts at /bindings or below. A destination is judged
// by the place it leads to, so that another spelling of one is refused and not
// passed over. A mount whose other members cannot be read is kept, as one that
// is not read-only.
func bindingMounts(entries []json.RawMessage) []bindingMount {
	var picked []bindingMount
	for _, entry := range entries {
		var at struct {
			Destination string `json:"destination"`
		}
		if json.Unmarshal(entry, &at) != nil {
			continue
		}
		place := path.Clean(at.Destination)
		if place != bindingsDirectory && !strings.HasPrefix(place, bindingsDirectory+"/") {
			continue
		}
		mount := bindingMount{destination: at.Destination}
		var rest struct {
			Source  string   `json:"source"`
			Options []string `json:"options"`
		}
		if json.Unmarshal(entry, &rest) == nil {
			mount.source = rest.Source
			mount.readOnly = (slices.Contains(rest.Options, "ro") || slices.Contains(rest.Options, "rro")) && !slices.Contains(rest.Options, "rw")
		}
		picked = append(picked, mount)
	}
	return picked
}

// bindingRefusal is why a Create with bindings is refused. Its text is for the
// Pod's events: it names what the Pod declares, never a path of the node.
type bindingRefusal string

func (r bindingRefusal) Error() string { return string(r) }

const (
	badBindingMountPrefix = "runv8: the mount at "
	badBindingMountSuffix = " is refused: a binding is mounted at exactly /bindings/<NAME>"
	badBindingNamePrefix  = "runv8: the binding name "
	badBindingNameSuffix  = " is refused: a name is [A-Za-z_][A-Za-z0-9_]{0,"
	bindingAtPrefix       = "runv8: the binding at /bindings/"
	bindingAtSuffix       = " is refused: "
	repeatedBinding       = "it is mounted more than once"
	bindingEnvConflict    = "the container has an environment variable of the same name"
	unknownBindingPod     = "the Pod's UID cannot be told from the container's cgroup path"
	badBindingVolume      = "it must be a whole secret, configMap, projected or downwardAPI volume of this Pod, without subPath, " +
		"under the kubelet directory this node is configured with (kubelet.root)"
	writableBinding = "the mount is not read-only; set readOnly: true"
	bindingEllipsis = "..."
)

func bindingNameSuffix(nameBytes int) string {
	return badBindingNameSuffix + strconv.Itoa(nameBytes-1) + "}"
}

func longBindingVolume(volumeBytes int) string {
	return "the volume name is too long for bindings.volume_bytes=" + strconv.Itoa(volumeBytes)
}

// CheckDiagnosticBytes checks the longest refusal texts that the limits allow.
func (limits BindingLimits) CheckDiagnosticBytes(maxLine int) error {
	if limits.NameBytes <= 0 || limits.DiagnosticNameBytes <= 0 {
		return errors.New("binding name and diagnostic limits must be positive")
	}
	quotedFixed := len(strconv.Quote(bindingEllipsis)) + max(
		len(badBindingMountPrefix)+len(badBindingMountSuffix),
		len(badBindingNamePrefix)+len(bindingNameSuffix(limits.NameBytes)),
	)
	// strconv.Quote can replace each input byte with up to four bytes (\xNN).
	// Divide before comparing the input limit to avoid overflow.
	if maxLine < quotedFixed || limits.DiagnosticNameBytes > (maxLine-quotedFixed)/len(`\xNN`) {
		return errors.New("diagnostics.binding_name_bytes would make a binding refusal too long")
	}
	nameFixed := len(bindingAtPrefix) + len(bindingAtSuffix) + max(
		len(repeatedBinding), len(bindingEnvConflict), len(unknownBindingPod), len(badBindingVolume), len(writableBinding),
		len(longBindingVolume(limits.VolumeBytes)),
	)
	if maxLine < nameFixed || limits.NameBytes > maxLine-nameFixed {
		return errors.New("bindings.name_bytes would make a binding refusal too long")
	}
	return nil
}

// shown quotes what the config says for a refusal, cut to a bounded length.
func shown(text string, most int) string {
	if len(text) > most {
		text = text[:most] + bindingEllipsis
	}
	return strconv.Quote(text)
}

// Bindings returns the app's bindings, nil when it declares none, or why its
// Create is refused. kubeletRoot is the directory the kubelet keeps the Pods'
// volumes under, as the node's administrator says. The bundle's parser only
// records the mounts, so that a bundle that is refused here can still be read.
func (b Bundle) Bindings(kubeletRoot string, limits BindingLimits) (*Bindings, error) {
	if len(b.bindingMounts) == 0 {
		return nil, nil
	}
	uid, known := podcgroup.PodUID(b.CgroupsPath)
	found := &Bindings{PodUID: uid, Volumes: make(map[string]string, len(b.bindingMounts))}
	for _, mount := range b.bindingMounts {
		name, below := strings.CutPrefix(mount.destination, bindingsDirectory+"/")
		if !below || name == "" || strings.Contains(name, "/") {
			return nil, bindingRefusal(badBindingMountPrefix + shown(mount.destination, limits.DiagnosticNameBytes) + badBindingMountSuffix)
		}
		if len(name) > limits.NameBytes || !hostproto.ValidBindingName(name) {
			return nil, bindingRefusal(badBindingNamePrefix + shown(name, limits.DiagnosticNameBytes) + bindingNameSuffix(limits.NameBytes))
		}
		at := bindingAtPrefix + name + bindingAtSuffix
		if _, twice := found.Volumes[name]; twice {
			return nil, bindingRefusal(at + repeatedBinding)
		}
		if _, also := b.env[name]; also {
			return nil, bindingRefusal(at + bindingEnvConflict)
		}
		if !known {
			return nil, bindingRefusal(at + unknownBindingPod)
		}
		// The volume's kind before read-only, which would not make another kind
		// one that is taken.
		directory, inPod := strings.CutPrefix(mount.source, strings.TrimSuffix(kubeletRoot, "/")+"/pods/"+uid+"/volumes/")
		volume, valid := bindingVolumeName(directory)
		if !inPod || !valid {
			return nil, bindingRefusal(at + badBindingVolume)
		}
		if len(volume) > limits.VolumeBytes {
			return nil, bindingRefusal(at + longBindingVolume(limits.VolumeBytes))
		}
		if !mount.readOnly {
			return nil, bindingRefusal(at + writableBinding)
		}
		found.Volumes[name] = directory
	}
	return found, nil
}
