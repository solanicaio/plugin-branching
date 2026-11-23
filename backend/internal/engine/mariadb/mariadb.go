// Package mariadb implements the Snapshot method for provider-mariadb: a
// branch is a single-node Instance started from a VolumeSnapshot of the
// source's data volume, a replica's when there is one.
//
// MariaDB keeps root's password in the data (mysql.global_priv), so it
// travels with every snapshot: the engine records the root password each
// snapshot was taken with, and gives it to whichever instance the snapshot's
// volume goes to, asking provider-mariadb to rotate it when the data comes
// from another instance.
package mariadb

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

// ProviderName is provider-mariadb's Provider.
const ProviderName = "mariadb"

var (
	MariaDBGVK     = schema.GroupVersionKind{Group: "k8s.mariadb.com", Version: "v1alpha1", Kind: "MariaDB"}
	StatefulSetGVK = schema.GroupVersionKind{Group: "apps", Version: "v1", Kind: "StatefulSet"}
)

const (
	// BootstrapInstanceAnnotation is provider-mariadb's authorization for a
	// VolumeSnapshot to start the Instance it names.
	BootstrapInstanceAnnotation = "provider-mariadb.openeverest.io/bootstrap-instance"
	// rotateRootAnnotation on an Instance's root password Secret asks
	// provider-mariadb to replace the password once the instance runs.
	rotateRootAnnotation    = "provider-mariadb.openeverest.io/rotate-root"
	rootRotatedAtAnnotation = "provider-mariadb.openeverest.io/root-rotated-at"
	rootPasswordKey         = "root-password"
	engineComponent         = "engine"
	port                    = 3306
	// gtidWaitSeconds bounds a wait for a replica to catch up in one reconcile.
	gtidWaitSeconds = 2
)

// rootSecretName is provider-mariadb's Secret of an Instance's root password.
func rootSecretName(inst string) string { return "everest-secrets-" + inst + "-root" }

// internalSecretName is mariadb-operator's copy of the root password it
// connects with.
func internalSecretName(inst string) string { return "internal-" + inst }

// snapshotRootSecretName holds the root password a snapshot was taken with.
func snapshotRootSecretName(snapshot string) string { return snapshot + "-root" }

func podName(inst string, i int) string { return fmt.Sprintf("%s-%d", inst, i) }

// pvcName is the operator's data PVC of a pod.
func pvcName(pod string) string { return "storage-" + pod }

// session is a connection to one MariaDB server, as root.
type session interface {
	value(ctx context.Context, query string, args ...any) (string, error)
	exec(ctx context.Context, query string, args ...any) error
	close()
}

// Engine makes Snapshot branches of provider-mariadb instances.
type Engine struct {
	reader client.Reader
	writer client.Writer
	dial   func(ctx context.Context, addr, password string) (session, error)
	now    func() time.Time
}

var _ engine.Engine = (*Engine)(nil)
var _ engine.Operations = (*Engine)(nil)

// NewSnapshot returns the engine.
func NewSnapshot(reader client.Reader, writer client.Writer) *Engine {
	return &Engine{reader: reader, writer: writer, dial: dialMySQL, now: time.Now}
}

func (e *Engine) kit() *volume.Kit {
	return &volume.Kit{Reader: e.reader, Writer: e.writer, Now: e.now}
}

// cluster is what the engine knows of a MariaDB.
type cluster struct {
	namespace, name string
	replicas        int
	replication     bool
	galera          bool
	// primary is the replication primary's pod.
	primary string
	ready   bool
	// readyPods are the pods ready to serve.
	readyPods []string
}

func (c cluster) pods() []string {
	pods := make([]string, 0, c.replicas)
	for i := 0; i < c.replicas; i++ {
		pods = append(pods, podName(c.name, i))
	}
	return pods
}

// snapshotSource picks the pod to snapshot: a ready replica, the last ready
// Galera node, or the only node.
func (c cluster) snapshotSource() string {
	if pods := c.snapshotCandidates(); len(pods) > 0 {
		return pods[0]
	}
	return ""
}

// snapshotCandidates are the pods that can be snapshotted, best first:
// ready replicas, then the primary; Galera nodes from the last.
func (c cluster) snapshotCandidates() []string {
	var out []string
	switch {
	case c.replication:
		for _, pod := range c.readyPods {
			if pod != c.primary {
				out = append(out, pod)
			}
		}
		if slices.Contains(c.readyPods, c.primary) {
			out = append(out, c.primary)
		}
	default:
		for i := len(c.readyPods) - 1; i >= 0; i-- {
			out = append(out, c.readyPods[i])
		}
	}
	return out
}

var errClusterNotFound = fmt.Errorf("MariaDB not found")

func (e *Engine) cluster(ctx context.Context, target engine.Target) (cluster, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(MariaDBGVK)
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: target.Namespace, Name: target.Instance}, obj); err != nil {
		if apierrors.IsNotFound(err) || volume.IsNoMatch(err) {
			return cluster{}, errClusterNotFound
		}
		return cluster{}, fmt.Errorf("get MariaDB %q: %w", target.Instance, err)
	}
	c := cluster{namespace: target.Namespace, name: target.Instance, replicas: 1}
	if n, ok, _ := unstructured.NestedInt64(obj.Object, "spec", "replicas"); ok && n > 0 {
		c.replicas = int(n)
	}
	c.replication, _, _ = unstructured.NestedBool(obj.Object, "spec", "replication", "enabled")
	c.galera, _, _ = unstructured.NestedBool(obj.Object, "spec", "galera", "enabled")
	c.primary, _, _ = unstructured.NestedString(obj.Object, "status", "currentPrimary")
	if c.primary == "" {
		c.primary = podName(c.name, 0)
	}
	conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, cond := range conditions {
		m, _ := cond.(map[string]any)
		if m["type"] == "Ready" && m["status"] == "True" {
			c.ready = true
		}
	}
	pods, err := e.readyPods(ctx, c.namespace, c.name)
	if err != nil {
		return cluster{}, err
	}
	for _, pod := range c.pods() {
		if pods[pod] {
			c.readyPods = append(c.readyPods, pod)
		}
	}
	return c, nil
}

func (e *Engine) readyCluster(ctx context.Context, target engine.Target) (cluster, error) {
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return c, engine.Pending(engine.ReasonNotReady, "MariaDB %s not found", target.Instance)
	}
	if err != nil {
		return c, err
	}
	if !c.ready {
		return c, engine.Pending(engine.ReasonNotReady, "MariaDB %s isn't ready", target.Instance)
	}
	return c, nil
}

// instancePods lists a MariaDB's pods, ready or not.
func (e *Engine) instancePods(ctx context.Context, namespace, name string) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := e.reader.List(ctx, &pods, client.InNamespace(namespace),
		client.MatchingLabels{"app.kubernetes.io/instance": name, "app.kubernetes.io/name": "mariadb"}); err != nil {
		return nil, fmt.Errorf("list pods: %w", err)
	}
	return pods.Items, nil
}

func (e *Engine) readyPods(ctx context.Context, namespace, name string) (map[string]bool, error) {
	pods, err := e.instancePods(ctx, namespace, name)
	if err != nil {
		return nil, err
	}
	ready := map[string]bool{}
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				ready[pod.Name] = true
			}
		}
	}
	return ready, nil
}

// secretValue reads a key of a Secret.
func (e *Engine) secretValue(ctx context.Context, namespace, name, key string) (string, error) {
	var secret corev1.Secret
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", engine.Pending(engine.ReasonNotReady, "Secret %s not found", name)
		}
		return "", fmt.Errorf("get Secret %q: %w", name, err)
	}
	v, ok := secret.Data[key]
	if !ok || len(v) == 0 {
		return "", engine.Failed(engine.ReasonUnsupportedSource, "Secret %s has no %s", name, key)
	}
	return string(v), nil
}

// dialPod connects to a MariaDB pod as root.
func (e *Engine) dialPod(ctx context.Context, namespace, inst, pod string) (session, error) {
	var p corev1.Pod
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: pod}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, engine.Pending(engine.ReasonNotReady, "pod %s not found", pod)
		}
		return nil, fmt.Errorf("get pod %q: %w", pod, err)
	}
	if p.Status.PodIP == "" {
		return nil, engine.Pending(engine.ReasonNotReady, "pod %s has no IP yet", pod)
	}
	password, err := e.secretValue(ctx, namespace, rootSecretName(inst), rootPasswordKey)
	if err != nil {
		return nil, err
	}
	s, err := e.dial(ctx, p.Status.PodIP, password)
	if err != nil {
		return nil, engine.Pending(engine.ReasonNotReady, "connect to %s: %v", pod, err)
	}
	return s, nil
}

type sqlSession struct{ db *sql.DB }

func dialMySQL(ctx context.Context, addr, password string) (session, error) {
	cfg := mysql.NewConfig()
	cfg.User = "root"
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = addr + ":" + strconv.Itoa(port)
	cfg.TLSConfig = "preferred"
	cfg.Timeout = 5 * time.Second
	cfg.ReadTimeout = 30 * time.Second
	cfg.WriteTimeout = 30 * time.Second
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, err
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &sqlSession{db: db}, nil
}

func (s *sqlSession) value(ctx context.Context, query string, args ...any) (string, error) {
	var v sql.NullString
	if err := s.db.QueryRowContext(ctx, query, args...).Scan(&v); err != nil {
		return "", err
	}
	return v.String, nil
}

func (s *sqlSession) exec(ctx context.Context, query string, args ...any) error {
	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

func (s *sqlSession) close() { _ = s.db.Close() }
