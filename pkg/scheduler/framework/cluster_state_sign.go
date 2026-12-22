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

// ClusterStateFragments are the cluster-state fragment values by key that a cluster-state
// signature was built from.
type ClusterStateFragments map[string]any

// SignPodWithClusterState combines the cluster-state fragments of plugins for pod. It returns a nil
// signature if a plugin can't sign the pod, and an empty, non-nil signature if there are no
// plugins. It also returns the fragments the signature was built from, so that a batch can be
// validated against exactly the cluster state it is keyed by (see BatchStartValidator).
func SignPodWithClusterState(ctx context.Context, plugins []fwk.ClusterStateSignPlugin, pod *v1.Pod) (fwk.PodSignature, ClusterStateFragments) {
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

// BatchStartValidator is implemented by cluster-state sign plugins whose PreScore state depends
// on the cluster state they sign. A batch is keyed by the fragments signed after its first pod was
// scored; the cluster may have changed between that pod's PreScore and the signing, so such a
// plugin must check that its PreScore state was built for exactly the fragments signed, not read
// the cluster again.
//
// The framework only validates with plugins enabled at both PreScore and Score; with any other
// configuration there is no PreScore state to check. Such a profile still signs the plugin's
// cluster state, so the plugin can still refuse to sign pods.
//
// The interface is internal to kube-scheduler and only used by opportunistic batching.
type BatchStartValidator interface {
	fwk.ClusterStateSignPlugin
	// ValidateBatchStart is called when pod is about to start a batch, with its CycleState after
	// PreScore and Score and the cluster-state fragments the batch is keyed by. A non-success
	// status refuses the batch; its message says why.
	ValidateBatchStart(ctx context.Context, state fwk.CycleState, pod *v1.Pod, signed ClusterStateFragments) *fwk.Status
}

// ValidateBatchStart reports whether all plugins let pod start a batch keyed by signed.
func ValidateBatchStart(ctx context.Context, plugins []BatchStartValidator, state fwk.CycleState, pod *v1.Pod, signed ClusterStateFragments) bool {
	if len(plugins) == 0 {
		return true
	}
	logger := klog.FromContext(ctx)
	if pod == nil || state == nil {
		logger.V(4).Info("Batch start validation needs the pod and its cycle state")
		return false
	}
	for _, pl := range plugins {
		if status := pl.ValidateBatchStart(ctx, state, pod, signed); !status.IsSuccess() {
			if status.Code() == fwk.Error {
				logger.Error(status.AsError(), "ValidateBatchStart failed for plugin", "plugin", pl.Name(), "pod", klog.KObj(pod))
			}
			logger.V(4).Info("Pod can't start a batch", "pod", klog.KObj(pod), "plugin", pl.Name(), "status", status)
			return false
		}
	}
	return true
}
