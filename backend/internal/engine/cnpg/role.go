package cnpg

import (
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

const (
	// roleName is the role the plugin makes branches as.
	roleName = "oe_branching"
	// signalRole lets the role terminate other users' sessions.
	signalRole = "pg_signal_backend"
	// checkpointRole lets the role run CHECKPOINT (PostgreSQL 15+).
	checkpointRole = "pg_checkpoint"
	// ManagedByLabel marks the objects the plugin creates.
	ManagedByLabel = engine.ManagedByLabel
	managedBy      = engine.ManagedBy
	reloadLabel    = "cnpg.io/reload"
	passwordLength = 32
	passwordChars  = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

// roleObjectName names the role's DatabaseRole, Database and password Secret.
func roleObjectName(c cluster) string {
	return c.name + "-oe-branching"
}

func generatePassword() (string, error) {
	b := make([]byte, passwordLength)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(passwordChars))))
		if err != nil {
			return "", err
		}
		b[i] = passwordChars[n.Int64()]
	}
	return string(b), nil
}

// roleCredentials returns the branching role's password, creating its Secret
// when it doesn't exist yet.
func (e *Engine) roleCredentials(ctx context.Context, c cluster) (string, error) {
	key := client.ObjectKey{Namespace: c.namespace, Name: roleObjectName(c)}
	var secret corev1.Secret
	err := e.reader.Get(ctx, key, &secret)
	if err == nil {
		password := string(secret.Data[corev1.BasicAuthPasswordKey])
		if password == "" {
			return "", fmt.Errorf("secret %q has no password", key.Name)
		}
		return password, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("get secret %q: %w", key.Name, err)
	}
	password, err := generatePassword()
	if err != nil {
		return "", fmt.Errorf("generate password: %w", err)
	}
	secret = corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
			// CloudNativePG applies password changes right away.
			Labels:          map[string]string{ManagedByLabel: managedBy, reloadLabel: "true"},
			OwnerReferences: []metav1.OwnerReference{c.ownerReference()},
		},
		Type: corev1.SecretTypeBasicAuth,
		Data: map[string][]byte{
			corev1.BasicAuthUsernameKey: []byte(roleName),
			corev1.BasicAuthPasswordKey: []byte(password),
		},
	}
	if err := e.writer.Create(ctx, &secret); err != nil {
		return "", fmt.Errorf("create secret %q: %w", key.Name, err)
	}
	return password, nil
}

// declareRole declares the branching role and its password Secret, and
// returns the role's DatabaseRole once it exists.
func (e *Engine) declareRole(ctx context.Context, c cluster) (*unstructured.Unstructured, error) {
	if _, err := e.roleCredentials(ctx, c); err != nil {
		return nil, err
	}
	role := &unstructured.Unstructured{}
	role.SetGroupVersionKind(DatabaseRoleGVK)
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: roleObjectName(c)}, role)
	if apierrors.IsNotFound(err) {
		if err := e.writer.Create(ctx, desiredRole(c, []string{signalRole})); err != nil {
			return nil, fmt.Errorf("create DatabaseRole: %w", err)
		}
		return nil, engine.Pending(engine.ReasonRoleNotApplied, "waiting for the operator to create the branching role")
	}
	if err != nil {
		return nil, fmt.Errorf("get DatabaseRole: %w", err)
	}
	return role, nil
}

// declareDatabase declares the database the branching role connects to, and
// returns a PendingError until the operator has created it.
func (e *Engine) declareDatabase(ctx context.Context, c cluster) error {
	db := &unstructured.Unstructured{}
	db.SetGroupVersionKind(DatabaseGVK)
	err := e.reader.Get(ctx, client.ObjectKey{Namespace: c.namespace, Name: roleObjectName(c)}, db)
	if apierrors.IsNotFound(err) {
		if err := e.writer.Create(ctx, desiredDatabase(c)); err != nil {
			return fmt.Errorf("create Database: %w", err)
		}
		return engine.Pending(engine.ReasonNotReady, "waiting for the operator to create the branching role's database")
	}
	if err != nil {
		return fmt.Errorf("get Database: %w", err)
	}
	if applied, _, _ := unstructured.NestedBool(db.Object, "status", "applied"); !applied {
		message, _, _ := unstructured.NestedString(db.Object, "status", "message")
		if message == "" {
			message = "waiting for the operator to create the branching role's database"
		}
		return engine.Pending(engine.ReasonNotReady, "%s", message)
	}
	return nil
}

// roleApplied reports whether the operator has applied the role's current
// spec, and if not, why.
func roleApplied(role *unstructured.Unstructured) (bool, string) {
	applied, _, _ := unstructured.NestedBool(role.Object, "status", "applied")
	observed, _, _ := unstructured.NestedInt64(role.Object, "status", "observedGeneration")
	if applied && observed == role.GetGeneration() {
		return true, ""
	}
	message, _, _ := unstructured.NestedString(role.Object, "status", "message")
	if message == "" {
		message = "waiting for the operator to apply the branching role"
	}
	return false, message
}

// syncMemberships makes the role a member of pg_signal_backend,
// pg_checkpoint where it exists, and owner, keeping the memberships it has
// in roles that still exist: the operator grants all memberships at once,
// so one dropped role would fail them all.
func (e *Engine) syncMemberships(ctx context.Context, s session, role *unstructured.Unstructured, owner string) error {
	current, _, _ := unstructured.NestedStringSlice(role.Object, "spec", "inRoles")
	existing, err := s.existingRoles(ctx, append(slices.Clone(current), checkpointRole))
	if err != nil {
		return err
	}
	kept := slices.DeleteFunc(slices.Clone(current), func(r string) bool { return !slices.Contains(existing, r) })
	if slices.Contains(existing, checkpointRole) && !slices.Contains(kept, checkpointRole) {
		kept = append(kept, checkpointRole)
	}
	want := inRoles(kept, owner)
	if slices.Equal(want, current) {
		return nil
	}
	patch := client.MergeFrom(role.DeepCopy())
	if err := unstructured.SetNestedStringSlice(role.Object, want, "spec", "inRoles"); err != nil {
		return err
	}
	if err := e.writer.Patch(ctx, role, patch); err != nil {
		return fmt.Errorf("update DatabaseRole: %w", err)
	}
	return engine.Pending(engine.ReasonRoleNotApplied, "waiting for the operator to apply the branching role's memberships %v", want)
}

// inRoles returns the role's memberships: the current ones, pg_signal_backend
// and owner, sorted.
func inRoles(current []string, owner string) []string {
	roles := slices.Clone(current)
	for _, r := range []string{signalRole, owner} {
		if r != "" && !slices.Contains(roles, r) {
			roles = append(roles, r)
		}
	}
	slices.Sort(roles)
	return roles
}

func desiredRole(c cluster, memberships []string) *unstructured.Unstructured {
	role := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"cluster":                   map[string]any{"name": c.name},
			"name":                      roleName,
			"comment":                   "OpenEverest branching plugin",
			"login":                     true,
			"createdb":                  true,
			"inRoles":                   toAny(memberships),
			"passwordSecret":            map[string]any{"name": roleObjectName(c)},
			"databaseRoleReclaimPolicy": "delete",
		},
	}}
	role.SetGroupVersionKind(DatabaseRoleGVK)
	role.SetName(roleObjectName(c))
	role.SetNamespace(c.namespace)
	role.SetLabels(map[string]string{ManagedByLabel: managedBy})
	role.SetOwnerReferences([]metav1.OwnerReference{c.ownerReference()})
	return role
}

func desiredDatabase(c cluster) *unstructured.Unstructured {
	db := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"cluster":               map[string]any{"name": c.name},
			"name":                  maintenanceDatabase,
			"owner":                 roleName,
			"databaseReclaimPolicy": "delete",
		},
	}}
	db.SetGroupVersionKind(DatabaseGVK)
	db.SetName(roleObjectName(c))
	db.SetNamespace(c.namespace)
	db.SetLabels(map[string]string{ManagedByLabel: managedBy})
	db.SetOwnerReferences([]metav1.OwnerReference{c.ownerReference()})
	return db
}

func toAny(s []string) []any {
	out := make([]any, len(s))
	for i, v := range s {
		out[i] = v
	}
	return out
}
