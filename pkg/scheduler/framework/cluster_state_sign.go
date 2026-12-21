/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package framework

import (
	"context"
	"encoding/json"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

// ClusterStateSignPlugin is implemented by sign plugins whose treatment of a pod also depends on
// cluster state, such as which Services select it or which label keys existing pods' affinity
// terms use. Two pods are interchangeable only if both their pod signatures and their cluster-state
// signatures are equal.
//
// The interface is internal to kube-scheduler while its shape settles, in particular for placement
// caching (#142726); it may move to k8s.io/kube-scheduler/framework later.
type ClusterStateSignPlugin interface {
	fwk.SignPlugin
	// SignPodWithClusterState returns the cluster facts that decide how the plugin treats pod, read from
	// the scheduler's snapshot and listers at the time of the call. Results are only comparable
	// when computed against the same cluster state, so they must not be cached with the pod. It
	// must be cheap: no walks over all nodes or pods. A non-success status means the pod can't be
	// compared with others.
	//
	// A cluster change between signing a pod and scoring it, such as a Service created in between,
	// can leave the signature and the plugin's scores disagreeing for that pod. As with other
	// cluster changes during a batch, that only skews scores, and the hinted node is always
	// filtered again.
	SignPodWithClusterState(ctx context.Context, pod *v1.Pod) ([]fwk.SignFragment, *fwk.Status)
}

// ClusterStateFragments are the cluster-state fragment values by key that a cluster-state
// signature was built from.
type ClusterStateFragments map[string]any

// SignPodWithClusterState combines the cluster-state fragments of plugins for pod. It returns a nil
// signature if a plugin can't sign the pod, and an empty, non-nil signature if there are no
// plugins. It also returns the fragments the signature was built from, so that a batch can be
// validated against exactly the cluster state it is keyed by (see BatchPreScorePlugin).
func SignPodWithClusterState(ctx context.Context, plugins []ClusterStateSignPlugin, pod *v1.Pod) (fwk.PodSignature, ClusterStateFragments) {
	if len(plugins) == 0 {
		return fwk.PodSignature{}, ClusterStateFragments{}
	}
	logger := klog.FromContext(ctx)
	sig := ClusterStateFragments{}
	for _, pl := range plugins {
		fragments, status := pl.SignPodWithClusterState(ctx, pod)
		if !status.IsSuccess() {
			if status.Code() == fwk.Error {
				logger.Error(status.AsError(), "SignPodWithClusterState failed for plugin", "plugin", pl.Name(), "pod", klog.KObj(pod))
			}
			logger.V(5).Info("Can't sign cluster state for pod", "plugin", pl.Name(), "pod", klog.KObj(pod), "status", status)
			return nil, nil
		}
		for _, f := range fragments {
			sig[f.Key] = f.Value
		}
	}
	b, err := json.Marshal(sig)
	if err != nil {
		logger.Error(err, "Marshalling cluster-state signature", "pod", klog.KObj(pod))
		return nil, nil
	}
	return b, sig
}

// BatchPreScorePlugin is implemented by sign plugins whose scores on nodes other than the chosen
// one change when a batch pod is placed. When a batch starts, the plugin hands over a copy of its
// PreScore state, which the batch updates per placement, like PreFilterExtensions.AddPod does for
// PreFilter state. The plugin's own Score and NormalizeScore then rescore the other cached nodes
// without re-running PreScore.
//
// Feasibility on other nodes must never change through such a plugin; pods for which it would are
// refused at signing.
type BatchPreScorePlugin interface {
	fwk.SignPlugin
	// NewBatchPreScoreExtension is called when a batch is created, after the batch's first pod was
	// filtered and scored, with that pod, its cycle state and the cluster-state fragments the
	// batch is keyed by. A plugin whose PreScore depends on cluster state must check that state
	// against signed, not read the cluster again, which may have changed since it was signed. It
	// returns ok=false if the pod must not start a batch, and a nil extension if none is needed.
	// Plugins log their own errors.
	NewBatchPreScoreExtension(ctx context.Context, state fwk.CycleState, pod *v1.Pod, signed ClusterStateFragments) (ext BatchPreScoreExtension, ok bool)
}

// BatchPreScoreExtension holds a batch's copy of one plugin's PreScore state.
type BatchPreScoreExtension interface {
	// AddPod is called when a batch pod was assigned to node, including the pod that created the
	// batch.
	AddPod(ctx context.Context, placed *v1.Pod, node fwk.NodeInfo)
	// WritePreScoreState writes the up-to-date PreScore state into state, where the plugin's Score
	// and NormalizeScore read it.
	WritePreScoreState(state fwk.CycleState)
}

// NamedPreScoreExtension is a BatchPreScoreExtension with the name of the plugin that built it.
type NamedPreScoreExtension struct {
	Plugin    string
	Extension BatchPreScoreExtension
}

// NewBatchPreScoreExtensions asks each plugin for its extension for a batch started by pod and
// keyed by the cluster-state fragments signed. It returns false if pod must not start a batch.
func NewBatchPreScoreExtensions(ctx context.Context, plugins []BatchPreScorePlugin, state fwk.CycleState, pod *v1.Pod, signed ClusterStateFragments) ([]NamedPreScoreExtension, bool) {
	if len(plugins) == 0 {
		return nil, true
	}
	logger := klog.FromContext(ctx)
	if pod == nil || state == nil {
		logger.V(4).Info("PreScore extensions need the pod and its cycle state")
		return nil, false
	}
	var exts []NamedPreScoreExtension
	for _, pl := range plugins {
		e, ok := pl.NewBatchPreScoreExtension(ctx, state, pod, signed)
		if !ok {
			logger.V(4).Info("Pod can't start a batch", "pod", klog.KObj(pod), "plugin", pl.Name())
			return nil, false
		}
		if e != nil {
			exts = append(exts, NamedPreScoreExtension{Plugin: pl.Name(), Extension: e})
		}
	}
	return exts, true
}
