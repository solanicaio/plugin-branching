package cnpg

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/solanicaio/plugin-branching/backend/api/v1alpha1"
	"github.com/solanicaio/plugin-branching/backend/internal/engine"
)

// namedCluster is a ready cluster whose first instance is the primary.
func namedCluster(name string, instances ...string) *unstructured.Unstructured {
	obj := clusterObj(int64(len(instances)), true)
	obj.SetName(name)
	_ = unstructured.SetNestedField(obj.Object, instances[0], "status", "currentPrimary")
	_ = unstructured.SetNestedStringSlice(obj.Object, instances, "status", "instanceNames")
	_ = unstructured.SetNestedStringSlice(obj.Object, instances, "status", "instancesStatus", "healthy")
	return obj
}

// instanceVolume is an instance's pod, PVC and PV, as CloudNativePG makes them.
func instanceVolume(cluster, name string) []client.Object {
	pv := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-" + name},
		Spec: corev1.PersistentVolumeSpec{
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			PersistentVolumeSource:        corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: zfsDriver, VolumeHandle: "handle-" + name}},
		},
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   ns,
			Name:        name,
			Labels:      map[string]string{"cnpg.io/cluster": cluster, "cnpg.io/instanceName": name, "cnpg.io/pvcRole": "PG_DATA"},
			Annotations: map[string]string{"cnpg.io/nodeSerial": "1", "cnpg.io/pvcStatus": "ready", "pv.kubernetes.io/bind-completed": "yes"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: ClusterGVK.GroupVersion().String(), Kind: "Cluster", Name: cluster, UID: "cluster-uid",
			}},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To(zfsClass),
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			VolumeName:       pv.Name,
		},
	}
	return []client.Object{pv, pvc, instancePod(cluster, name)}
}

func instancePod(cluster, name string) *corev1.Pod {
	ip := "10.0.1.1"
	if name == standbyName {
		ip = standbyIP
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{"cnpg.io/cluster": cluster, "cnpg.io/podRole": "instance"}},
		Status: corev1.PodStatus{
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

// snapshotContent records a snapshot of the volume with the handle.
func snapshotContent(name, handle string) *unstructured.Unstructured {
	c := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"source": map[string]any{"volumeHandle": handle}}}}
	c.SetGroupVersionKind(VolumeSnapshotContentGVK)
	c.SetName(name)
	return c
}

func readySnapshot(name, pvc string, labels map[string]string) *unstructured.Unstructured {
	s := &unstructured.Unstructured{Object: map[string]any{
		"spec":   map[string]any{"source": map[string]any{"persistentVolumeClaimName": pvc}},
		"status": map[string]any{"readyToUse": true, "creationTime": "2026-11-10T12:00:05Z"},
	}}
	s.SetGroupVersionKind(VolumeSnapshotGVK)
	s.SetNamespace(ns)
	s.SetName(name)
	s.SetLabels(labels)
	return s
}

// operator plays CloudNativePG and the storage between calls to an engine
// operation: it stops a hibernated cluster's pods, starts them again and
// readies the snapshots the engine took.
func (h *snapshotHarness) operator(t *testing.T, cluster string, instances ...string) {
	t.Helper()
	ctx := context.Background()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(ClusterGVK)
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: cluster}, obj); err != nil {
		t.Fatal(err)
	}
	hibernated := obj.GetAnnotations()[hibernationAnnotation] == "on"
	for _, name := range instances {
		pod := &corev1.Pod{}
		err := h.client.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, pod)
		switch {
		case hibernated && err == nil:
			_ = h.client.Delete(ctx, pod)
		case !hibernated && err != nil:
			_ = h.client.Create(ctx, instancePod(cluster, name))
		}
	}
	snaps := &unstructured.UnstructuredList{}
	snaps.SetGroupVersionKind(VolumeSnapshotGVK.GroupVersion().WithKind("VolumeSnapshotList"))
	_ = h.client.List(ctx, snaps)
	for i := range snaps.Items {
		if ready, _, _ := unstructured.NestedBool(snaps.Items[i].Object, "status", "readyToUse"); !ready {
			h.patch(t, &snaps.Items[i], map[string]any{"readyToUse": true, "creationTime": "2026-11-10T13:00:00Z"}, "status")
		}
	}
}

// run calls step until it's done, with the operator acting in between.
func (h *snapshotHarness) run(t *testing.T, cluster string, instances []string, step func() error) []string {
	t.Helper()
	var messages []string
	for i := 0; i < 30; i++ {
		err := step()
		if err == nil {
			return messages
		}
		p, ok := engine.IsPending(err)
		if !ok {
			t.Fatalf("after %v: %v", messages, err)
		}
		messages = append(messages, p.Message)
		h.operator(t, cluster, instances...)
	}
	t.Fatalf("not done: %v", messages)
	return nil
}

func (h *snapshotHarness) pvc(t *testing.T, name string) *corev1.PersistentVolumeClaim {
	t.Helper()
	var pvc corev1.PersistentVolumeClaim
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: name}, &pvc); err != nil {
		t.Fatal(err)
	}
	return &pvc
}

func TestSnapshotReset(t *testing.T) {
	const branchInstance = "orders-feature-x"
	objs := append([]client.Object{snapshotCluster(false), sourceInstance(), roleSecret(), appliedRole(checkpointRole, signalRole), appliedDatabase()}, storageObjects(true)...)
	objs = append(objs, namedCluster(branchInstance, branchInstance+"-1"))
	objs = append(objs, instanceVolume(branchInstance, branchInstance+"-1")...)
	h := newSnapshotHarness(t, objs...)
	h.standby.replayed = "0/5000000"
	h.branch.Status.Instance = branchInstance
	h.branch.Status.VolumeSnapshot = SnapshotName(h.branch)
	if err := h.client.Create(context.Background(), readySnapshot(SnapshotName(h.branch), standbyName, branchLabels(h.branch.Name, "branch-uid"))); err != nil {
		t.Fatal(err)
	}

	p := &engine.Progress{Values: map[string]string{}}
	var res engine.Result
	messages := h.run(t, branchInstance, []string{branchInstance + "-1"}, func() (err error) {
		res, err = h.engine.Reset(context.Background(), engine.Target{Namespace: ns, Instance: instance}, h.branch, p)
		return err
	})

	newSnap := SnapshotName(h.branch) + "-r1"
	if res.VolumeSnapshot != newSnap || res.SnapshotSource != standbyName || res.Instance != branchInstance {
		t.Errorf("result %+v", res)
	}
	if h.standby.checkpoints != 1 {
		t.Errorf("checkpoints %d", h.standby.checkpoints)
	}
	// The branch instance's volume is a new one, made from the new snapshot,
	// with what CloudNativePG put on the old one.
	pvc := h.pvc(t, branchInstance+"-1")
	if pvc.Spec.DataSource == nil || pvc.Spec.DataSource.Name != newSnap || pvc.Annotations[RestoredFromAnnotation] != newSnap {
		t.Errorf("PVC %+v", pvc.Spec)
	}
	if pvc.Labels["cnpg.io/instanceName"] != branchInstance+"-1" || pvc.Annotations["cnpg.io/nodeSerial"] != "1" ||
		pvc.Annotations["pv.kubernetes.io/bind-completed"] != "" || len(pvc.OwnerReferences) != 1 {
		t.Errorf("PVC metadata %+v", pvc.ObjectMeta)
	}
	cl := h.get(t, ClusterGVK, branchInstance)
	if cl.GetAnnotations()[hibernationAnnotation] != "off" {
		t.Errorf("cluster left hibernated: %v", cl.GetAnnotations())
	}
	// The old snapshot is gone with the old volume; the source isn't touched.
	if h.get(t, VolumeSnapshotGVK, SnapshotName(h.branch)) != nil {
		t.Error("old snapshot left")
	}
	if src := h.get(t, ClusterGVK, instance); src.GetAnnotations()[hibernationAnnotation] != "" {
		t.Error("hibernated the source")
	}
	if !strings.Contains(strings.Join(messages, ";"), "stopping") || !strings.Contains(strings.Join(messages, ";"), "starting") {
		t.Errorf("messages %v", messages)
	}
}

func TestSnapshotRestorePointAndRollback(t *testing.T) {
	primary, standby := instance+"-1", standbyName
	objs := []client.Object{namedCluster(instance, primary, standby), sourceInstance(), roleSecret(), appliedRole(checkpointRole, signalRole), appliedDatabase()}
	objs = append(objs, storageObjects(true)[0]) // the storage class
	vsc := storageObjects(true)[3]
	objs = append(objs, vsc)
	objs = append(objs, instanceVolume(instance, primary)...)
	objs = append(objs, instanceVolume(instance, standby)...)
	h := newSnapshotHarness(t, objs...)
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", UID: "rp-uid"},
		Spec:       v1alpha1.RestorePointSpec{InstanceRef: v1alpha1.InstanceReference{Name: instance}, Method: v1alpha1.MethodSnapshot},
	}
	target := engine.Target{Namespace: ns, Instance: instance}

	// The primary's snapshot isn't taken before the standby's is ready.
	p := &engine.Progress{Values: map[string]string{}}
	_, err := h.engine.CreateRestorePoint(context.Background(), target, rp, p)
	wantPending(t, err, engine.ReasonInProgress)
	if h.get(t, VolumeSnapshotGVK, rpSnapshotName(rp, standby)) == nil || h.get(t, VolumeSnapshotGVK, rpSnapshotName(rp, primary)) != nil {
		t.Fatal("snapshotted the primary before the standby")
	}
	var res engine.RestorePointResult
	h.run(t, instance, []string{primary, standby}, func() (err error) {
		res, err = h.engine.CreateRestorePoint(context.Background(), target, rp, p)
		return err
	})
	if len(res.Snapshots) != 2 || !res.Snapshots[1].Primary || res.Snapshots[1].Instance != primary || h.standby.checkpoints != 1 || h.primary.checkpoints != 1 {
		t.Fatalf("result %+v, checkpoints %d %d", res, h.standby.checkpoints, h.primary.checkpoints)
	}
	rp.Status.Snapshots = res.Snapshots

	// The storage records the snapshots of the volumes.
	for _, inst := range []string{primary, standby} {
		if err := h.client.Create(context.Background(), snapshotContent("content-"+inst, "handle-"+inst)); err != nil {
			t.Fatal(err)
		}
	}
	p = &engine.Progress{Values: map[string]string{ProgressID: "op-uid"}}
	h.run(t, instance, []string{primary, standby}, func() error {
		return h.engine.Rollback(context.Background(), target, rp, p)
	})
	for _, inst := range []string{primary, standby} {
		pvc := h.pvc(t, inst)
		if pvc.Spec.DataSource == nil || pvc.Spec.DataSource.Name != rpSnapshotName(rp, inst) {
			t.Errorf("%s: PVC %+v", inst, pvc.Spec)
		}
		// The old volume holds the restore point's snapshot: it's retained.
		var pv corev1.PersistentVolume
		if err := h.client.Get(context.Background(), client.ObjectKey{Name: "pv-" + inst}, &pv); err != nil {
			t.Fatal(err)
		}
		if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || pv.Labels[RetainedLabel] != instance {
			t.Errorf("%s: old volume %+v", inst, pv.Spec.PersistentVolumeReclaimPolicy)
		}
	}

	// Rolling back to it again replaces the volumes again.
	written := h.pvc(t, primary)
	written.UID, written.Annotations["written"] = "since-rollback", "yes"
	if err := h.client.Update(context.Background(), written); err != nil {
		t.Fatal(err)
	}
	p = &engine.Progress{Values: map[string]string{ProgressID: "op2-uid"}}
	h.run(t, instance, []string{primary, standby}, func() error {
		return h.engine.Rollback(context.Background(), target, rp, p)
	})
	if after := h.pvc(t, primary); after.Annotations["written"] != "" || after.Spec.DataSource.Name != rpSnapshotName(rp, primary) {
		t.Errorf("second rollback kept the volume: %v", after.Annotations)
	}

	// Deleting the restore point waits for the storage to delete the
	// snapshots, then releases the volumes kept for them.
	for _, inst := range []string{primary, standby} {
		c := snapshotContent("rp-content-"+inst, "handle-"+inst)
		_ = unstructured.SetNestedField(c.Object, ns, "spec", "volumeSnapshotRef", "namespace")
		_ = unstructured.SetNestedField(c.Object, rpSnapshotName(rp, inst), "spec", "volumeSnapshotRef", "name")
		if err := h.client.Create(context.Background(), c); err != nil {
			t.Fatal(err)
		}
	}
	wantPending(t, h.engine.DeleteRestorePoint(context.Background(), target, rp), engine.ReasonInProgress)
	for _, inst := range []string{primary, standby} {
		for _, name := range []string{"content-" + inst, "rp-content-" + inst} {
			c := &unstructured.Unstructured{}
			c.SetGroupVersionKind(VolumeSnapshotContentGVK)
			c.SetName(name)
			_ = h.client.Delete(context.Background(), c)
		}
		var pv corev1.PersistentVolume
		_ = h.client.Get(context.Background(), client.ObjectKey{Name: "pv-" + inst}, &pv)
		pv.Status.Phase = corev1.VolumeReleased
		if err := h.client.Status().Update(context.Background(), &pv); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.engine.DeleteRestorePoint(context.Background(), target, rp); err != nil {
		t.Fatal(err)
	}
	var pv corev1.PersistentVolume
	_ = h.client.Get(context.Background(), client.ObjectKey{Name: "pv-" + primary}, &pv)
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Errorf("old volume still retained")
	}
}

// CloudNativePG joins a standby only on a volume it made: a PVC the plugin
// makes with the old one's annotations passes for an initialized one.
func TestSwapLeavesRebuiltStandbysToTheOperator(t *testing.T) {
	primary, standby := instance+"-1", standbyName
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{corev1.LabelHostname: "n1"}}}
	objs := []client.Object{node, namedCluster(instance, primary, standby)}
	for _, inst := range []string{primary, standby} {
		volume := instanceVolume(instance, inst)
		volume[0].(*corev1.PersistentVolume).Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
				{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"n1"}},
			}}},
		}}
		objs = append(objs, volume...)
	}
	h := newSnapshotHarness(t, objs...)
	c, err := h.engine.cluster(context.Background(), engine.Target{Namespace: ns, Instance: instance})
	if err != nil {
		t.Fatal(err)
	}
	p := &engine.Progress{Values: map[string]string{}}
	h.run(t, instance, []string{primary, standby}, func() error {
		return h.engine.swapVolumes(context.Background(), c, primarySwaps(c, "snap"), p, "swap")
	})
	if pvc := h.pvc(t, primary); pvc.Spec.DataSource == nil || pvc.Spec.DataSource.Name != "snap" {
		t.Errorf("primary's PVC %+v", pvc.Spec)
	}
	var pvc corev1.PersistentVolumeClaim
	if err := h.client.Get(context.Background(), client.ObjectKey{Namespace: ns, Name: standby}, &pvc); !apierrors.IsNotFound(err) {
		t.Errorf("standby's PVC %+v, error %v; want none", pvc.ObjectMeta, err)
	}
}

func TestSnapshotRollbackNeedsTheSamePrimary(t *testing.T) {
	cl := namedCluster(instance, standbyName, instance+"-1")
	h := newSnapshotHarness(t, cl)
	rp := &v1alpha1.RestorePoint{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rp1", UID: "rp-uid"},
		Status: v1alpha1.RestorePointStatus{Snapshots: []v1alpha1.RestorePointSnapshot{
			{Instance: standbyName, VolumeSnapshot: "a"}, {Instance: instance + "-1", VolumeSnapshot: "b", Primary: true},
		}},
	}
	err := h.engine.Rollback(context.Background(), engine.Target{Namespace: ns, Instance: instance}, rp, &engine.Progress{Values: map[string]string{}})
	wantFailed(t, err, engine.ReasonUnsupportedSource)
	if a := h.get(t, ClusterGVK, instance).GetAnnotations()[hibernationAnnotation]; a != "" {
		t.Error("stopped the cluster")
	}
}

func TestCollectRetainedVolumes(t *testing.T) {
	retained := func(name string) *corev1.PersistentVolume {
		return &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{RetainedLabel: instance}},
			Spec: corev1.PersistentVolumeSpec{
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
				PersistentVolumeSource:        corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{VolumeHandle: "handle-" + name}},
			},
			Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased},
		}
	}
	h := newSnapshotHarness(t, retained("kept"), retained("free"), snapshotContent("c", "handle-kept"))
	if err := h.engine.collectRetainedVolumes(context.Background()); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]corev1.PersistentVolumeReclaimPolicy{"kept": corev1.PersistentVolumeReclaimRetain, "free": corev1.PersistentVolumeReclaimDelete} {
		var pv corev1.PersistentVolume
		if err := h.client.Get(context.Background(), client.ObjectKey{Name: name}, &pv); err != nil {
			t.Fatal(err)
		}
		if pv.Spec.PersistentVolumeReclaimPolicy != want {
			t.Errorf("%s: %s, want %s", name, pv.Spec.PersistentVolumeReclaimPolicy, want)
		}
	}
}

// Swaps stop the cluster with a fast shutdown: a smart one waits for pooled
// clients, up to smartShutdownTimeout. The setting is put back on start.
func TestSwapsStopWithAFastShutdown(t *testing.T) {
	for name, before := range map[string]any{"set": int64(180), "unset": nil} {
		t.Run(name, func(t *testing.T) {
			obj := namedCluster(instance, "orders-1")
			if before != nil {
				_ = unstructured.SetNestedField(obj.Object, before, "spec", "smartShutdownTimeout")
			}
			h := newSnapshotHarness(t, obj)
			w := &hibernated{e: h.engine.Engine, c: cluster{namespace: ns, name: instance}}
			ctx := context.Background()
			get := func() *unstructured.Unstructured {
				o, err := h.engine.kit().Object(ctx, ClusterGVK, ns, instance)
				if err != nil {
					t.Fatal(err)
				}
				return o
			}

			// First the shutdown is made fast, then the cluster hibernates.
			if _, ok := engine.IsPending(w.Stop(ctx)); !ok {
				t.Fatal("hibernated before lowering the smart shutdown timeout")
			}
			if v, _, _ := unstructured.NestedInt64(get().Object, "spec", "smartShutdownTimeout"); v != 0 || get().GetAnnotations()[hibernationAnnotation] == "on" {
				t.Fatalf("timeout %d, annotations %v", v, get().GetAnnotations())
			}
			if err := w.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			if get().GetAnnotations()[hibernationAnnotation] != "on" {
				t.Fatal("not hibernated")
			}

			if err := w.Start(ctx); err != nil {
				t.Fatal(err)
			}
			got, found, _ := unstructured.NestedFieldNoCopy(get().Object, "spec", "smartShutdownTimeout")
			if before == nil && found {
				t.Errorf("timeout %v left, want it unset", got)
			}
			if before != nil && got != before {
				t.Errorf("timeout %v, want %v", got, before)
			}
			if _, kept := get().GetAnnotations()[smartShutdownAnnotation]; kept {
				t.Error("annotation left")
			}
		})
	}
}
