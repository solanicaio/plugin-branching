// Package v1alpha1 contains the plugin's API: database branches declared as
// Kubernetes resources.
//
// +kubebuilder:object:generate=true
// +groupName=plugin-branching.plugins.openeverest.io
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	// GroupVersion follows the plugin CRD group convention <plugin>.plugins.openeverest.io.
	GroupVersion = schema.GroupVersion{Group: "plugin-branching.plugins.openeverest.io", Version: "v1alpha1"}

	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}

	AddToScheme = SchemeBuilder.AddToScheme
)
