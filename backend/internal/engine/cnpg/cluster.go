package cnpg

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

var (
	ClusterGVK      = schema.GroupVersionKind{Group: "postgresql.cnpg.io", Version: "v1", Kind: "Cluster"}
	DatabaseRoleGVK = schema.GroupVersionKind{Group: "postgresql.cnpg.io", Version: "v1", Kind: "DatabaseRole"}
	DatabaseGVK     = schema.GroupVersionKind{Group: "postgresql.cnpg.io", Version: "v1", Kind: "Database"}
)

const (
	postgresPort = "5432"
	// The branching role connects to a database of its own: CREATE DATABASE
	// can't run connected to its template, and CloudNativePG 1.31 and later
	// only let superusers and its own roles connect to postgres.
	maintenanceDatabase = "oe_branching"
	// defaultAppDatabase is where to read the catalog when the cluster
	// declares no application database.
	defaultAppDatabase = "postgres"
	conditionReady     = "Ready"
)

// imageMajorVersion is the PostgreSQL major version in an image tag, as in
// ghcr.io/cloudnative-pg/postgresql:18.6-standard-trixie.
var imageMajorVersion = regexp.MustCompile(`:(\d+)(?:\.|-|$)`)

// Bootstrap methods that create the application database and its owner, in
// the order CloudNativePG looks them up.
var bootstrapMethods = []string{"initdb", "recovery", "pg_basebackup"}

// cluster is what the engine needs from a CloudNativePG Cluster. The
// provider names the Cluster after the Instance.
type cluster struct {
	name      string
	namespace string
	uid       types.UID
	ready     bool
	instances int
	// host of the read-write service, which always points at the primary.
	// The server certificate has its name, so it verifies connections to
	// any instance.
	host string
	// addr overrides the address to connect to, e.g. a standby's pod IP.
	addr string
	// primary is the current primary's name, also its PVC's.
	primary string
	// healthy instances, sorted by name.
	healthy []string
	// instanceNames are all the cluster's instances, sorted by name.
	instanceNames []string
	// walStorage tells whether WAL is on a separate volume.
	walStorage bool
	// majorVersion is PostgreSQL's, from the image tag; 0 when unknown.
	majorVersion int
	// appDatabase is the application database the application owner connects to.
	appDatabase string
	caSecret    string
	// loginSecrets hold credentials to read the catalog with, in order of preference.
	loginSecrets []string
}

func clusterFrom(obj *unstructured.Unstructured) cluster {
	c := cluster{
		name:        obj.GetName(),
		namespace:   obj.GetNamespace(),
		uid:         obj.GetUID(),
		host:        fmt.Sprintf("%s-rw.%s.svc", obj.GetName(), obj.GetNamespace()),
		appDatabase: defaultAppDatabase,
		instances:   1,
	}
	if n, ok, _ := unstructured.NestedInt64(obj.Object, "spec", "instances"); ok {
		c.instances = int(n)
	}
	c.primary, _, _ = unstructured.NestedString(obj.Object, "status", "currentPrimary")
	c.healthy, _, _ = unstructured.NestedStringSlice(obj.Object, "status", "instancesStatus", "healthy")
	slices.Sort(c.healthy)
	c.instanceNames, _, _ = unstructured.NestedStringSlice(obj.Object, "status", "instanceNames")
	slices.Sort(c.instanceNames)
	_, c.walStorage, _ = unstructured.NestedMap(obj.Object, "spec", "walStorage")
	image, _, _ := unstructured.NestedString(obj.Object, "status", "image")
	if image == "" {
		image, _, _ = unstructured.NestedString(obj.Object, "spec", "imageName")
	}
	if m := imageMajorVersion.FindStringSubmatch(image); m != nil {
		c.majorVersion, _ = strconv.Atoi(m[1])
	}
	conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, item := range conditions {
		if condition, ok := item.(map[string]any); ok && condition["type"] == conditionReady {
			c.ready = condition["status"] == string(metav1.ConditionTrue)
		}
	}
	appSecret := c.name + "-app"
	for _, method := range bootstrapMethods {
		database, _, _ := unstructured.NestedString(obj.Object, "spec", "bootstrap", method, "database")
		if database == "" {
			continue
		}
		c.appDatabase = database
		if secret, _, _ := unstructured.NestedString(obj.Object, "spec", "bootstrap", method, "secret", "name"); secret != "" {
			appSecret = secret
		}
		break
	}
	superuserSecret, _, _ := unstructured.NestedString(obj.Object, "spec", "superuserSecret", "name")
	if superuserSecret == "" {
		superuserSecret = c.name + "-superuser"
	}
	c.loginSecrets = []string{appSecret, superuserSecret}
	c.caSecret, _, _ = unstructured.NestedString(obj.Object, "status", "certificates", "serverCASecret")
	if c.caSecret == "" {
		c.caSecret = c.name + "-ca"
	}
	return c
}

// standbys are the healthy instances that aren't the primary.
func (c cluster) standbys() []string {
	return slices.DeleteFunc(slices.Clone(c.healthy), func(name string) bool { return name == c.primary })
}

// ownerReference makes an object owned by the Cluster, so it's deleted with it.
func (c cluster) ownerReference() metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: ClusterGVK.GroupVersion().String(),
		Kind:       ClusterGVK.Kind,
		Name:       c.name,
		UID:        c.uid,
	}
}

func (e *Engine) cluster(ctx context.Context, target engine.Target) (cluster, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ClusterGVK)
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: target.Namespace, Name: target.Instance}, obj)
	if apierrors.IsNotFound(err) {
		return cluster{}, errClusterNotFound
	}
	if err != nil {
		return cluster{}, fmt.Errorf("get CloudNativePG cluster: %w", err)
	}
	return clusterFrom(obj), nil
}

// readyCluster returns the cluster when it's ready to branch.
func (e *Engine) readyCluster(ctx context.Context, target engine.Target) (cluster, error) {
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return c, engine.Pending(engine.ReasonNotReady, "PostgreSQL cluster not found")
	}
	if err != nil {
		return c, err
	}
	if !c.ready {
		return c, engine.Pending(engine.ReasonNotReady, "PostgreSQL cluster is not ready")
	}
	return c, nil
}

// isOperatorRole reports whether a role belongs to the operator or the
// plugin, so it must not be a branch's owner.
func isOperatorRole(name string) bool {
	switch name {
	case "postgres", "streaming_replica", roleName:
		return true
	}
	return strings.HasPrefix(name, "cnpg_") || strings.HasPrefix(name, "pg_")
}

// isNoMatch reports an API that isn't installed, e.g. VolumeSnapshots
// without the snapshot CRDs.
func isNoMatch(err error) bool {
	return meta.IsNoMatchError(err)
}
