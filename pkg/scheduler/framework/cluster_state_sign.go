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
	"sync"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

// ClusterStateFragments are the cluster-state fragment values by key that the cluster-state sign
// plugins returned for a pod, including those returned by plugins that couldn't sign it.
type ClusterStateFragments map[string]any

// SignPodWithClusterState combines the cluster-state fragments of plugins for pod. It returns a nil
// signature if a plugin can't sign the pod, and an empty, non-nil signature if there are no
// plugins. It also returns the fragments the plugins returned, including those returned alongside
// a non-success status: a plugin may still need the cluster state it read for a pod it can't
// sign (see ResolveClusterStateFragment).
func SignPodWithClusterState(ctx context.Context, plugins []fwk.ClusterStateSignPlugin, pod *v1.Pod) (fwk.PodSignature, ClusterStateFragments) {
	if len(plugins) == 0 {
		return fwk.PodSignature{}, ClusterStateFragments{}
	}
	logger := klog.FromContext(ctx)
	sig := ClusterStateFragments{}
	signable := true
	for _, pl := range plugins {
		fragments, status := pl.SignPodWithClusterState(ctx, pod)
		for _, f := range fragments {
			sig[f.Key] = f.Value
		}
		if !status.IsSuccess() {
			if status.Code() == fwk.Error {
				logger.Error(status.AsError(), "SignPodWithClusterState failed for plugin", "plugin", pl.Name(), "pod", klog.KObj(pod))
			}
			logger.V(5).Info("Can't sign cluster state for pod", "plugin", pl.Name(), "pod", klog.KObj(pod), "status", status)
			signable = false
		}
	}
	if !signable {
		return nil, sig
	}
	b, err := json.Marshal(sig)
	if err != nil {
		logger.Error(err, "Marshalling cluster-state signature", "pod", klog.KObj(pod))
		return nil, sig
	}
	return b, sig
}

const clusterStateMemoKey fwk.StateKey = "kube-scheduler/ClusterStateSignature"

// clusterStateMemo signs a pod's cluster state at most once per scheduling attempt, the first
// time a step needs it. Opportunistic batching keys a batch by the cluster-state signature, and
// plugins such as PodTopologySpread build their PreFilter and PreScore state from the same
// cluster facts; reading them once keeps both consistent within the attempt, even if the
// cluster changes in between.
type clusterStateMemo struct {
	once      sync.Once
	sign      func(ctx context.Context) (fwk.PodSignature, ClusterStateFragments)
	signature fwk.PodSignature
	fragments ClusterStateFragments
}

// Clone returns the memo itself, so that clones of the attempt's CycleState, such as the one
// a batch rescores with, share the attempt's cluster state.
func (m *clusterStateMemo) Clone() fwk.StateData {
	return m
}

func (m *clusterStateMemo) resolve(ctx context.Context) {
	m.once.Do(func() {
		m.signature, m.fragments = m.sign(ctx)
		m.sign = nil
	})
}

// InstallClusterStateMemo makes the pod's cluster state, as sign returns it, read at most once
// for the scheduling attempt that state belongs to. sign isn't called until a step needs the
// cluster state.
func InstallClusterStateMemo(state fwk.CycleState, sign func(ctx context.Context) (fwk.PodSignature, ClusterStateFragments)) {
	state.Write(clusterStateMemoKey, &clusterStateMemo{sign: sign})
}

// DropClusterStateMemo removes the cluster-state memo from state, so that state can't carry an
// attempt's cluster state beyond that attempt.
func DropClusterStateMemo(state fwk.CycleState) {
	if isNilCycleState(state) {
		return
	}
	state.Delete(clusterStateMemoKey)
}

func isNilCycleState(state fwk.CycleState) bool {
	if state == nil {
		return true
	}
	cs, ok := state.(*CycleState)
	return ok && cs == nil
}

func readClusterStateMemo(state fwk.CycleState) *clusterStateMemo {
	if isNilCycleState(state) {
		return nil
	}
	data, err := state.Read(clusterStateMemoKey)
	if err != nil {
		return nil
	}
	m, _ := data.(*clusterStateMemo)
	return m
}

// ResolveClusterState returns the attempt's cluster-state signature and fragments, signing them
// on first use. ok is false if no memo is installed in state. The signature and fragments are
// shared by every caller in the attempt and must not be modified.
func ResolveClusterState(ctx context.Context, state fwk.CycleState) (signature fwk.PodSignature, fragments ClusterStateFragments, ok bool) {
	m := readClusterStateMemo(state)
	if m == nil {
		return nil, nil, false
	}
	m.resolve(ctx)
	return m.signature, m.fragments, true
}

// ResolveClusterStateFragment returns the attempt's cluster-state fragment for key, signing the
// cluster state on first use. The fragment is returned even if the pod can't be signed. ok is
// false if no memo is installed in state or no plugin returned the key. The value is shared by
// every caller in the attempt and must not be modified.
func ResolveClusterStateFragment(ctx context.Context, state fwk.CycleState, key string) (value any, ok bool) {
	_, fragments, installed := ResolveClusterState(ctx, state)
	if !installed {
		return nil, false
	}
	value, ok = fragments[key]
	return value, ok
}
