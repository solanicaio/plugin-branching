// Package pxc implements the Snapshot method for
// provider-percona-xtradb-cluster: a branch is a single-node Instance started
// from a VolumeSnapshot of a Synced Galera node's data volume.
//
// The system users' passwords (root, operator, monitor, xtrabackup,
// replication, proxyadmin) live in the data, so they travel with every
// snapshot. The engine records the ones a snapshot was taken with, from the
// operator's internal-<instance> Secret, and gives them to the instance the
// snapshot's volume goes to as its internal-<instance> Secret. The operator
// logs in with those and changes them to the instance's own
// (everest-secrets-<instance>), so a branch never keeps its source's.
package pxc

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"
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

// ProviderName is provider-percona-xtradb-cluster's Provider.
const ProviderName = "percona-xtradb-cluster"

// PXCGVK is the Percona Operator's PerconaXtraDBCluster.
var PXCGVK = schema.GroupVersionKind{Group: "pxc.percona.com", Version: "v1", Kind: "PerconaXtraDBCluster"}

const (
	// BootstrapInstanceAnnotation is provider-percona-xtradb-cluster's
	// authorization for a VolumeSnapshot to start the Instance it names.
	BootstrapInstanceAnnotation = "provider-percona-xtradb-cluster.openeverest.io/bootstrap-instance"
	rootKey                     = "root"
	engineComponent             = "engine"
	proxyComponent              = "proxy"
	port                        = 3306
	stateReady                  = "ready"
	synced                      = "Synced"
)

// systemUsers are the users the operator manages and rotates.
var systemUsers = []string{"root", "operator", "monitor", "xtrabackup", "replication", "proxyadmin"}

const proxyAdminUser = "proxyadmin"

// internalSecretName is the operator's Secret of the system users'
// passwords the data holds, which it logs in with.
func internalSecretName(inst string) string { return "internal-" + inst }

// usersSecretName is the Secret of the passwords the instance should have;
// the operator changes the data's to them.
func usersSecretName(inst string) string { return "everest-secrets-" + inst }

// snapshotUsersSecretName holds the system users' passwords a snapshot's data holds.
func snapshotUsersSecretName(snapshot string) string { return snapshot + "-users" }

func podName(inst string, i int) string { return fmt.Sprintf("%s-pxc-%d", inst, i) }

// pvcName is the operator's data PVC of a pod.
func pvcName(pod string) string { return "datadir-" + pod }

func pxcLabels(inst string) client.MatchingLabels {
	return client.MatchingLabels{"app.kubernetes.io/instance": inst, "app.kubernetes.io/component": "pxc"}
}

// session is a connection to one PXC node, as root.
type session interface {
	value(ctx context.Context, query string, args ...any) (string, error)
	exec(ctx context.Context, query string, args ...any) error
	close()
}

// Engine makes Snapshot branches of provider-percona-xtradb-cluster instances.
type Engine struct {
	reader client.Reader
	writer client.Writer
	status client.SubResourceWriter
	dial   func(ctx context.Context, addr, password string) (session, error)
	exec   PodExec
	now    func() time.Time
}

var _ engine.Engine = (*Engine)(nil)
var _ engine.Operations = (*Engine)(nil)

// NewSnapshot returns the engine; exec runs commands in PXC pods.
func NewSnapshot(reader client.Reader, c client.Client, exec PodExec) *Engine {
	return &Engine{reader: reader, writer: c, status: c.Status(), dial: dialMySQL, exec: exec, now: time.Now}
}

func (e *Engine) kit() *volume.Kit {
	return &volume.Kit{Reader: e.reader, Writer: e.writer, Now: e.now}
}

// cluster is what the engine knows of a PerconaXtraDBCluster.
type cluster struct {
	namespace, name string
	size            int
	state           string
	paused          bool
	// readyPods are the PXC pods ready to serve, by ordinal.
	readyPods []string
}

func (c cluster) pods() []string {
	pods := make([]string, 0, c.size)
	for i := 0; i < c.size; i++ {
		pods = append(pods, podName(c.name, i))
	}
	return pods
}

// candidates are the ready nodes to snapshot, highest ordinal first: HAProxy
// sends writes to pxc-0, which comes last.
func (c cluster) candidates() []string {
	pods := slices.Clone(c.readyPods)
	slices.Reverse(pods)
	return pods
}

var errClusterNotFound = fmt.Errorf("PerconaXtraDBCluster not found")

func (e *Engine) cluster(ctx context.Context, target engine.Target) (cluster, error) {
	obj, err := e.pxc(ctx, target.Namespace, target.Instance)
	if err != nil {
		return cluster{}, err
	}
	if obj == nil {
		return cluster{}, errClusterNotFound
	}
	c := cluster{namespace: target.Namespace, name: target.Instance, size: 1}
	if n, ok, _ := unstructured.NestedInt64(obj.Object, "spec", "pxc", "size"); ok && n > 0 {
		c.size = int(n)
	}
	c.state, _, _ = unstructured.NestedString(obj.Object, "status", "state")
	c.paused, _, _ = unstructured.NestedBool(obj.Object, "spec", "pause")
	ready, err := e.readyPods(ctx, c.namespace, c.name)
	if err != nil {
		return cluster{}, err
	}
	for _, pod := range c.pods() {
		if ready[pod] {
			c.readyPods = append(c.readyPods, pod)
		}
	}
	return c, nil
}

func (e *Engine) pxc(ctx context.Context, namespace, name string) (*unstructured.Unstructured, error) {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(PXCGVK)
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj); err != nil {
		if apierrors.IsNotFound(err) || volume.IsNoMatch(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get PerconaXtraDBCluster %q: %w", name, err)
	}
	return obj, nil
}

func (e *Engine) readyCluster(ctx context.Context, target engine.Target) (cluster, error) {
	c, err := e.cluster(ctx, target)
	if err == errClusterNotFound {
		return c, engine.Pending(engine.ReasonNotReady, "PerconaXtraDBCluster %s not found", target.Instance)
	}
	if err != nil {
		return c, err
	}
	if c.paused || c.state != stateReady {
		return c, engine.Pending(engine.ReasonNotReady, "PerconaXtraDBCluster %s isn't ready", target.Instance)
	}
	return c, nil
}

// instancePods lists a cluster's PXC pods, ready or not; not its proxies'.
func (e *Engine) instancePods(ctx context.Context, namespace, name string) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := e.reader.List(ctx, &pods, client.InNamespace(namespace), pxcLabels(name)); err != nil {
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

// secretData reads a Secret of system users' passwords; a missing Secret
// is pending.
func (e *Engine) secretData(ctx context.Context, namespace, name string) (map[string][]byte, error) {
	var secret corev1.Secret
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, engine.Pending(engine.ReasonNotReady, "Secret %s not found", name)
		}
		return nil, fmt.Errorf("get Secret %q: %w", name, err)
	}
	if len(secret.Data[rootKey]) == 0 {
		return nil, engine.Failed(engine.ReasonUnsupportedSource, "Secret %s has no %s password", name, rootKey)
	}
	return secret.Data, nil
}

// dialPod connects to a PXC pod as root, with the password the operator
// logs in with.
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
	users, err := e.secretData(ctx, namespace, internalSecretName(inst))
	if err != nil {
		return nil, err
	}
	s, err := e.dial(ctx, p.Status.PodIP, string(users[rootKey]))
	if err != nil {
		return nil, engine.Pending(engine.ReasonNotReady, "connect to %s: %v", pod, err)
	}
	return s, nil
}

// sqlSession pins one connection: wsrep_sync_wait is a session variable.
type sqlSession struct {
	db   *sql.DB
	conn *sql.Conn
}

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
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &sqlSession{db: db, conn: conn}, nil
}

func (s *sqlSession) value(ctx context.Context, query string, args ...any) (string, error) {
	var v sql.NullString
	if err := s.conn.QueryRowContext(ctx, query, args...).Scan(&v); err != nil {
		return "", err
	}
	return v.String, nil
}

func (s *sqlSession) exec(ctx context.Context, query string, args ...any) error {
	_, err := s.conn.ExecContext(ctx, query, args...)
	return err
}

func (s *sqlSession) close() {
	_ = s.conn.Close()
	_ = s.db.Close()
}

// nodeState is a node's wsrep_local_state_comment: Synced when it serves
// the cluster's current data.
func nodeState(ctx context.Context, s session) (string, error) {
	state, err := s.value(ctx, "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'wsrep_local_state_comment'")
	return strings.TrimSpace(state), err
}
