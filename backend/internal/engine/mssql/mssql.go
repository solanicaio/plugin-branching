// Package mssql implements the Snapshot method for provider-mssql: a branch
// is a standalone Instance started from a VolumeSnapshot of the source's data
// volume (a synchronized secondary's when the source is an Availability
// Group), through the provider's bootstrap.volumeSnapshot.
//
// The mssql-operator does the SQL Server side: it starts the copy fenced and
// cleans up what the copied master database holds of the source (its
// Availability Groups, endpoints, backup credentials, Agent jobs and server
// name) before the branch serves, and does so again whenever a branch's
// volume is swapped. The SA password travels with the data: the engine
// records the one each snapshot holds, and gives it to whichever instance
// gets the snapshot's volume, for the operator to log in with and switch to
// the instance's own.
package mssql

import (
	"context"
	"database/sql"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "github.com/microsoft/go-mssqldb" // the "sqlserver" driver
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
	"github.com/solanicaio/plugin-branching/backend/internal/engine/volume"
)

// ProviderName is provider-mssql's Provider.
const ProviderName = "mssql"

var (
	InstanceGVK = schema.GroupVersionKind{Group: "mssql.solanica.io", Version: "v1alpha1", Kind: "MSSQLInstance"}
	AGGVK       = schema.GroupVersionKind{Group: "mssql.solanica.io", Version: "v1alpha1", Kind: "MSSQLAvailabilityGroup"}
)

const (
	// BootstrapInstanceAnnotation is provider-mssql's authorization for a
	// VolumeSnapshot to start the Instance it names.
	BootstrapInstanceAnnotation = "provider-mssql.openeverest.io/bootstrap-instance"
	saPasswordKey               = "MSSQL_SA_PASSWORD"
	engineComponent             = "engine"
	port                        = 1433
	// appName is the mssql-operator's app.kubernetes.io/name.
	appName = "solanica-mssql"
)

// appliedSecretName is the operator's Secret of the SA password SQL Server
// accepts: it logs in with it, and switches it to the Instance's own.
func appliedSecretName(inst string) string { return inst + "-sa-applied" }

// bootstrapSecretName is provider-mssql's Secret of the SA password a
// bootstrap snapshot holds; the provider keeps one that exists.
func bootstrapSecretName(inst string) string { return "everest-secrets-" + inst + "-bootstrap" }

// snapshotSASecretName holds the SA password a snapshot was taken with.
func snapshotSASecretName(snapshot string) string { return snapshot + "-sa" }

func podName(inst string, i int) string { return fmt.Sprintf("%s-%d", inst, i) }

// pvcName is the operator's data PVC of a pod.
func pvcName(pod string) string { return "mssql-data-" + pod }

// session is a connection to one SQL Server, as sa.
type session interface {
	value(ctx context.Context, query string, args ...any) (string, error)
	pairs(ctx context.Context, query string, args ...any) (map[string]string, error)
	exec(ctx context.Context, query string, args ...any) error
	close()
}

// Engine makes Snapshot branches of provider-mssql instances.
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
	return &Engine{reader: reader, writer: writer, dial: dialSQLServer, now: time.Now}
}

func (e *Engine) kit() *volume.Kit {
	return &volume.Kit{Reader: e.reader, Writer: e.writer, Now: e.now}
}

// server is what the engine knows of the operator resource behind an
// Instance: an MSSQLInstance or an MSSQLAvailabilityGroup.
type server struct {
	namespace, name string
	gvk             schema.GroupVersionKind
	replicas        int
	ag              bool
	agName          string
	// primary is the AG primary's pod, or the standalone instance's.
	primary string
	// healthySecondaries are AG secondaries the operator reports
	// synchronized and connected.
	healthySecondaries []string
	separateVolumes    bool
	ready              bool
	readyPods          []string
}

func (s server) pods() []string {
	pods := make([]string, 0, s.replicas)
	for i := 0; i < s.replicas; i++ {
		pods = append(pods, podName(s.name, i))
	}
	return pods
}

// snapshotSource picks the pod to snapshot: a synchronized secondary of an
// Availability Group, keeping the work off the primary, else the primary.
func (s server) snapshotSource() string {
	for _, pod := range s.healthySecondaries {
		if slices.Contains(s.readyPods, pod) {
			return pod
		}
	}
	if slices.Contains(s.readyPods, s.primary) {
		return s.primary
	}
	return ""
}

var errServerNotFound = fmt.Errorf("SQL Server resource not found")

func (e *Engine) server(ctx context.Context, target engine.Target) (server, error) {
	for _, gvk := range []schema.GroupVersionKind{InstanceGVK, AGGVK} {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(gvk)
		err := e.reader.Get(ctx, client.ObjectKey{Namespace: target.Namespace, Name: target.Instance}, obj)
		if apierrors.IsNotFound(err) || volume.IsNoMatch(err) {
			continue
		}
		if err != nil {
			return server{}, fmt.Errorf("get %s %q: %w", gvk.Kind, target.Instance, err)
		}
		return e.describe(ctx, obj)
	}
	return server{}, errServerNotFound
}

func (e *Engine) describe(ctx context.Context, obj *unstructured.Unstructured) (server, error) {
	s := server{namespace: obj.GetNamespace(), name: obj.GetName(), gvk: obj.GroupVersionKind(), replicas: 1}
	if n, ok, _ := unstructured.NestedInt64(obj.Object, "spec", "size"); ok && n > 0 {
		s.replicas = int(n)
	}
	_, s.separateVolumes, _ = unstructured.NestedMap(obj.Object, "spec", "storage", "volumes")
	state, _, _ := unstructured.NestedString(obj.Object, "status", "state")
	s.ready = state == "Ready"
	s.primary = podName(s.name, 0)
	if s.gvk == AGGVK {
		s.ag = true
		s.agName, _, _ = unstructured.NestedString(obj.Object, "spec", "availabilityGroup", "name")
		if s.agName == "" {
			s.agName = s.name + "-ag"
		}
		if p, _, _ := unstructured.NestedString(obj.Object, "status", "availabilityGroup", "primary"); p != "" {
			s.primary = p
		}
		replicas, _, _ := unstructured.NestedSlice(obj.Object, "status", "availabilityGroup", "replicas")
		for _, r := range replicas {
			m, _ := r.(map[string]any)
			name, _ := m["name"].(string)
			connected, _ := m["connected"].(bool)
			if name != "" && name != s.primary && m["role"] == "SECONDARY" && m["syncHealth"] == "HEALTHY" && connected {
				s.healthySecondaries = append(s.healthySecondaries, name)
			}
		}
		sort.Strings(s.healthySecondaries)
	}
	ready, err := e.readyPods(ctx, s.namespace, s.name)
	if err != nil {
		return server{}, err
	}
	for _, pod := range s.pods() {
		if ready[pod] {
			s.readyPods = append(s.readyPods, pod)
		}
	}
	return s, nil
}

func (e *Engine) readyServer(ctx context.Context, target engine.Target) (server, error) {
	s, err := e.server(ctx, target)
	if err == errServerNotFound {
		return s, engine.Pending(engine.ReasonNotReady, "SQL Server %s not found", target.Instance)
	}
	if err != nil {
		return s, err
	}
	if !s.ready {
		return s, engine.Pending(engine.ReasonNotReady, "SQL Server %s isn't ready", target.Instance)
	}
	return s, nil
}

// unsupported tells why the engine can't branch the server, if it can't.
func (s server) unsupported() string {
	switch {
	case s.separateVolumes:
		return "the instance keeps data and log on separate volumes, whose snapshots aren't taken at the same instant"
	case !s.ag && s.replicas > 1:
		return "the instance runs several independent SQL Servers"
	}
	return ""
}

// instancePods lists a server's pods, ready or not.
func (e *Engine) instancePods(ctx context.Context, namespace, name string) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := e.reader.List(ctx, &pods, client.InNamespace(namespace),
		client.MatchingLabels{"app.kubernetes.io/instance": name, "app.kubernetes.io/name": appName}); err != nil {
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

// saPassword is the SA password SQL Server accepts on an instance, as the
// operator records it.
func (e *Engine) saPassword(ctx context.Context, namespace, inst string) (string, error) {
	return e.secretValue(ctx, namespace, appliedSecretName(inst), saPasswordKey)
}

// dialPod connects to a SQL Server pod as sa.
func (e *Engine) dialPod(ctx context.Context, s server, pod string) (session, error) {
	var p corev1.Pod
	if err := e.reader.Get(ctx, client.ObjectKey{Namespace: s.namespace, Name: pod}, &p); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, engine.Pending(engine.ReasonNotReady, "pod %s not found", pod)
		}
		return nil, fmt.Errorf("get pod %q: %w", pod, err)
	}
	if p.Status.PodIP == "" {
		return nil, engine.Pending(engine.ReasonNotReady, "pod %s has no IP yet", pod)
	}
	password, err := e.saPassword(ctx, s.namespace, s.name)
	if err != nil {
		return nil, err
	}
	conn, err := e.dial(ctx, p.Status.PodIP, password)
	if err != nil {
		return nil, engine.Pending(engine.ReasonNotReady, "connect to %s: %v", pod, err)
	}
	return conn, nil
}

type sqlSession struct{ db *sql.DB }

func dialSQLServer(ctx context.Context, addr, password string) (session, error) {
	q := url.Values{}
	// The operator's certificates are self-signed; the connection is
	// encrypted, not authenticated, as the operator's own are.
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("dial timeout", "5")
	q.Set("connection timeout", "60")
	u := url.URL{
		Scheme:   "sqlserver",
		User:     url.UserPassword("sa", password),
		Host:     net.JoinHostPort(addr, strconv.Itoa(port)),
		RawQuery: q.Encode(),
	}
	db, err := sql.Open("sqlserver", u.String())
	if err != nil {
		return nil, fmt.Errorf("open connection to %s", addr)
	}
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

func (s *sqlSession) pairs(ctx context.Context, query string, args ...any) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k, v sql.NullString
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k.String] = v.String
	}
	return out, rows.Err()
}

func (s *sqlSession) exec(ctx context.Context, query string, args ...any) error {
	_, err := s.db.ExecContext(ctx, query, args...)
	return err
}

func (s *sqlSession) close() { _ = s.db.Close() }

// encodeLSNs renders database LSNs as "db=lsn,…", sorted, for a Branch's
// targetLSN.
func encodeLSNs(lsns map[string]string) string {
	names := make([]string, 0, len(lsns))
	for name := range lsns {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, name+"="+lsns[name])
	}
	return strings.Join(parts, ",")
}

func decodeLSNs(s string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(s, ",") {
		if name, lsn, ok := strings.Cut(part, "="); ok {
			out[name] = lsn
		}
	}
	return out
}

// lsnsCover reports whether have reached want for every database in want,
// and the first that hasn't. LSNs are decimal numbers of up to 25 digits.
func lsnsCover(have, want map[string]string) (bool, string) {
	names := make([]string, 0, len(want))
	for name := range want {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		w, okW := new(big.Int).SetString(want[name], 10)
		if !okW {
			continue
		}
		h, okH := new(big.Int).SetString(have[name], 10)
		if !okH || h.Cmp(w) < 0 {
			return false, name
		}
	}
	return true, ""
}
