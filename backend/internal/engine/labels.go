package engine

import (
	"crypto/sha256"
	"encoding/hex"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
)

// InstanceGVK is OpenEverest's Instance.
var InstanceGVK = schema.GroupVersionKind{Group: "core.openeverest.io", Version: "v1alpha1", Kind: "Instance"}

// Labels and annotations of the objects the plugin makes, whatever the provider.
const (
	// ManagedByLabel marks the objects the plugin creates.
	ManagedByLabel = "app.kubernetes.io/managed-by"
	// ManagedBy is ManagedByLabel's value.
	ManagedBy = "plugin-branching"
	// BranchLabel holds the name of the Branch an object was made for.
	BranchLabel = "plugin-branching.plugins.openeverest.io/branch"
	// BranchUIDLabel holds the Branch's UID: the plugin only deletes objects
	// with it.
	BranchUIDLabel = "plugin-branching.plugins.openeverest.io/branch-uid"
	// SourceInstanceAnnotation names the Instance a branch Instance was made from.
	SourceInstanceAnnotation = "plugin-branching.plugins.openeverest.io/source-instance"
	// RestorePointUIDLabel marks the snapshots of a restore point.
	RestorePointUIDLabel = "plugin-branching.plugins.openeverest.io/restore-point-uid"
	// OperationUIDLabel marks the snapshots an operation takes.
	OperationUIDLabel = "plugin-branching.plugins.openeverest.io/operation-uid"
	// ProgressID is the Progress key of the operation's or restore point's
	// UID, which engines name what they make after.
	ProgressID = "id"
)

// ShortHash is a short hash of s, for names.
func ShortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:8]
}

// SnapshotName names a branch's VolumeSnapshot after its Instance and a hash
// of the Branch's UID, which users of the Everest API can't see: they can't
// guess it to start an Instance of their own from it.
func SnapshotName(branch *v1alpha1.Branch) string {
	return branch.Spec.InstanceName + "-" + ShortHash(string(branch.UID))
}

// BranchLabels mark an object made for a Branch.
func BranchLabels(name string, uid string) map[string]string {
	return map[string]string{ManagedByLabel: ManagedBy, BranchLabel: name, BranchUIDLabel: uid}
}

// MadeFor reports whether obj was made for the Branch with uid.
func MadeFor(obj metav1.Object, uid string) bool {
	return obj.GetLabels()[BranchUIDLabel] == uid
}

// RestorePointSnapshotName names a restore point's snapshot of an instance.
func RestorePointSnapshotName(rp *v1alpha1.RestorePoint, inst string) string {
	return "rp-" + ShortHash(string(rp.UID)) + "-" + inst
}
