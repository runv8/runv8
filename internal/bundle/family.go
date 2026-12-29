package bundle

import "fmt"

// annotationFamily is where one runtime's bundle says what runv8 reads of its
// Pod. Once the family is told, only its own keys are read: CRI-O copies a
// Pod's own annotations into the sandbox config, containerd's keys among them.
type annotationFamily struct {
	// name is Bundle.AnnotationFamily.
	name string
	// containerType and sandboxID tell the family: both or neither are there.
	containerType, sandboxID string
	// namespace is the Pod's namespace.
	namespace string
	// cgroupParent is the Pod's cgroup parent, or empty for a runtime that
	// names none.
	cgroupParent string
	// podLimits reads what a sandbox bundle says of its Pod's limits.
	podLimits func(annotations map[string]string) PodLimits
}

var (
	crioFamily = annotationFamily{
		name:          "crio",
		containerType: AnnotationContainerType,
		sandboxID:     AnnotationSandboxID,
		namespace:     annotationCRIONamespace,
		cgroupParent:  annotationCRIOCgroupParent,
		podLimits:     readCRIOPodLimits,
	}
	containerdFamily = annotationFamily{
		name:          "containerd",
		containerType: AnnotationContainerdContainerType,
		sandboxID:     AnnotationContainerdSandboxID,
		namespace:     AnnotationSandboxNamespace,
		podLimits:     readContainerdPodLimits,
	}
)

// criIdentity is the annotation family of a bundle, with the container type and
// sandbox ID it names. A family is used only when both of its annotations are
// present; a partial family, or neither, is refused, and two complete families
// must agree on both values: the bundle is then CRI-O's.
func criIdentity(annotations map[string]string) (family annotationFamily, containerType, sandboxID string, err error) {
	crioType, hasCRIOType := annotations[crioFamily.containerType]
	crioSandbox, hasCRIOSandbox := annotations[crioFamily.sandboxID]
	ctrType, hasCtrType := annotations[containerdFamily.containerType]
	ctrSandbox, hasCtrSandbox := annotations[containerdFamily.sandboxID]
	if hasCRIOType != hasCRIOSandbox {
		return family, "", "", fmt.Errorf("%w: partial CRI-O annotation family", ErrInvalidAnnotations)
	}
	if hasCtrType != hasCtrSandbox {
		return family, "", "", fmt.Errorf("%w: partial containerd annotation family", ErrInvalidAnnotations)
	}
	switch {
	case hasCRIOType && hasCtrType:
		if crioType != ctrType || crioSandbox != ctrSandbox {
			return family, "", "", fmt.Errorf("%w: the CRI-O and containerd annotation families disagree", ErrInvalidAnnotations)
		}
		return crioFamily, crioType, crioSandbox, nil
	case hasCRIOType:
		return crioFamily, crioType, crioSandbox, nil
	case hasCtrType:
		return containerdFamily, ctrType, ctrSandbox, nil
	}
	return family, "", "", fmt.Errorf("%w: missing the container type and sandbox ID annotations", ErrInvalidAnnotations)
}
