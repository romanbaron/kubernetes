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

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

// BatchCompatibilityPlugin is implemented by sign plugins whose treatment of a pod depends on cluster
// state that a pod-only signature can't capture, for example which Services select the pod. Pods with
// equal signatures share a batch only if every such plugin's check accepts them.
//
// The interface is internal to kube-scheduler while its shape settles, in particular for placement
// caching (#142726); it may move to k8s.io/kube-scheduler/framework later.
type BatchCompatibilityPlugin interface {
	fwk.SignPlugin
	// NewBatchCheck is called when a batch is created, after the batch's first pod was filtered and
	// scored, with that pod and its cycle state. It returns ok=false if the pod must not start a
	// batch. With ok=true, a nil check means none is needed; otherwise every later pod must pass it.
	// Plugins log their own errors and return ok=false.
	NewBatchCheck(ctx context.Context, state fwk.CycleState, pod *v1.Pod) (check BatchCheck, ok bool)
}

// BatchCheck validates a later pod against the batch's first pod.
type BatchCheck interface {
	// Compatible is called for each later pod with an equal signature, after its PreFilter and
	// before a cached result is used. It must be cheap: no walks over all nodes or pods. It
	// returns false when compatibility can't be established.
	Compatible(ctx context.Context, state fwk.CycleState, pod *v1.Pod) bool
}

// BatchPreScoreExtension is a batch check whose plugin's scores on nodes other than the chosen one
// change when a batch pod is placed. The check owns a copy of the plugin's PreScore state taken at
// batch creation and updates it incrementally per placement, like PreFilterExtensions.AddPod does
// for PreFilter state. The plugin's own Score and NormalizeScore then rescore the other cached
// nodes without re-running PreScore.
//
// Feasibility on other nodes must never change through such a plugin; pods for which it would are
// refused at signing.
type BatchPreScoreExtension interface {
	BatchCheck
	// AddPod is called when a batch pod was assigned to node, including the pod that created the
	// batch.
	AddPod(ctx context.Context, placed *v1.Pod, node fwk.NodeInfo)
	// WritePreScoreState writes the up-to-date PreScore state into state, where the plugin's Score
	// and NormalizeScore read it.
	WritePreScoreState(state fwk.CycleState)
}

// BatchChecks holds the cluster-dependent checks built for the pod that starts a batch. Equal pod
// signatures are not enough for two pods to be interchangeable: every cache keyed by signatures
// must also require Compatible, and must account for HasPreScoreExtensions if it reuses scores of
// nodes the placed pods didn't land on.
//
// Checks capture cluster state when the batch starts. Changes made by other actors during the
// batch, such as pods bound by another scheduler, are not seen until the next batch, the same as
// for the cached scores themselves.
//
// A nil *BatchChecks has no checks: every pod is compatible and there are no PreScore extensions.
type BatchChecks struct {
	checks             []namedCheck
	preScoreExtensions []NamedPreScoreExtension
}

type namedCheck struct {
	plugin string
	check  BatchCheck
}

// NamedPreScoreExtension is a BatchPreScoreExtension with the name of the plugin that built it.
type NamedPreScoreExtension struct {
	Plugin    string
	Extension BatchPreScoreExtension
}

// NewBatchChecks asks each plugin for its check for a batch started by pod. It returns false if pod
// must not start a batch.
func NewBatchChecks(ctx context.Context, plugins []BatchCompatibilityPlugin, state fwk.CycleState, pod *v1.Pod) (*BatchChecks, bool) {
	if len(plugins) == 0 {
		return nil, true
	}
	logger := klog.FromContext(ctx)
	if pod == nil || state == nil {
		logger.V(4).Info("Batch checks need the pod and its cycle state")
		return nil, false
	}
	c := &BatchChecks{}
	for _, pl := range plugins {
		check, ok := pl.NewBatchCheck(ctx, state, pod)
		if !ok {
			logger.V(4).Info("Pod can't start a batch", "pod", klog.KObj(pod), "plugin", pl.Name())
			return nil, false
		}
		if check == nil {
			continue
		}
		c.checks = append(c.checks, namedCheck{plugin: pl.Name(), check: check})
		if e, ok := check.(BatchPreScoreExtension); ok {
			c.preScoreExtensions = append(c.preScoreExtensions, NamedPreScoreExtension{Plugin: pl.Name(), Extension: e})
		}
	}
	return c, true
}

// Compatible reports whether pod passes every check. If not, it returns the name of the plugin
// whose check failed.
func (c *BatchChecks) Compatible(ctx context.Context, state fwk.CycleState, pod *v1.Pod) (bool, string) {
	if c == nil {
		return true, ""
	}
	for _, nc := range c.checks {
		if !nc.check.Compatible(ctx, state, pod) {
			return false, nc.plugin
		}
	}
	return true, ""
}

// HasPreScoreExtensions reports whether placing a batch pod changes scores on nodes it didn't land on.
func (c *BatchChecks) HasPreScoreExtensions() bool {
	return c != nil && len(c.preScoreExtensions) > 0
}

// PreScoreExtensions returns the checks that keep their plugin's PreScore state up to date.
func (c *BatchChecks) PreScoreExtensions() []NamedPreScoreExtension {
	if c == nil {
		return nil
	}
	return c.preScoreExtensions
}
