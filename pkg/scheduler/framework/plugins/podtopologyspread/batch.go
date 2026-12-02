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

package podtopologyspread

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/helper"
)

var _ framework.BatchCompatibilityPlugin = &PodTopologySpread{}

// NewBatchCheck decides from the first pod's own cycle state which constraints applied to it,
// rather than recomputing them, so the check matches the scores that were cached. It accepts only
// on positive evidence.
func (pl *PodTopologySpread) NewBatchCheck(ctx context.Context, state fwk.CycleState, pod *v1.Pod) (framework.BatchCheck, bool) {
	refuse := func(reason string) (framework.BatchCheck, bool) {
		klog.FromContext(ctx).V(5).Info("Pod can't start a batch", "pod", klog.KObj(pod), "reason", reason)
		return nil, false
	}
	explicit := len(pod.Spec.TopologySpreadConstraints) > 0
	if !explicit && len(pl.defaultConstraints) == 0 {
		return nil, true
	}
	if s, err := getPreFilterState(state); err == nil && s != nil && len(s.Constraints) > 0 {
		return refuse("DoNotSchedule topology spread constraints apply")
	}
	if state.GetSkipScorePlugins().Has(Name) {
		if explicit {
			// PreScore only skips explicit ScheduleAnyway constraints when there are no nodes,
			// which never creates a batch.
			return refuse("topology spread scoring was skipped")
		}
		return &noSelectorCheck{pl: pl}, true
	}
	s, err := getPreScoreState(state)
	if err != nil || s == nil || len(s.Constraints) == 0 {
		return refuse("topology spread scoring state unavailable")
	}
	e := &spreadPreScoreExtension{
		pl:                   pl,
		namespace:            pod.Namespace,
		state:                s.deepCopy(),
		requiredNodeAffinity: nodeaffinity.GetRequiredNodeAffinity(pod),
		requireAllTopologies: explicit || !pl.systemDefaulted,
	}
	if !explicit {
		// Explicit constraints are in the signature; default ones get their selector from the cluster.
		e.defaultSelector = s.Constraints[0].Selector.String()
	}
	return e, true
}

// noSelectorCheck accepts pods that no Service or controller selects, so the default constraints
// don't apply to them and this plugin doesn't score them at all.
type noSelectorCheck struct {
	pl *PodTopologySpread
}

func (c *noSelectorCheck) Compatible(_ context.Context, _ fwk.CycleState, pod *v1.Pod) bool {
	return len(pod.Spec.TopologySpreadConstraints) == 0 && c.pl.defaultSelector(pod).Empty()
}

func (pl *PodTopologySpread) defaultSelector(pod *v1.Pod) labels.Selector {
	return helper.DefaultSelector(pod, pl.services, pl.replicationCtrls, pl.replicaSets, pl.statefulSets)
}

func (pl *PodTopologySpread) defaultSelectorString(pod *v1.Pod) (string, bool) {
	sel := pl.defaultSelector(pod)
	return sel.String(), !sel.Empty()
}

var _ framework.BatchPreScoreExtension = &spreadPreScoreExtension{}

// spreadPreScoreExtension owns the batch's copy of the spread counts. Placing a batch pod in a
// domain changes the score of every node in that domain, so the counts are updated per placement
// and the cached nodes are rescored from them.
type spreadPreScoreExtension struct {
	pl *PodTopologySpread
	// namespace scopes the counts: only pods in this namespace are counted. Batch pods share it,
	// since the signature includes the namespace.
	namespace string
	state     *preScoreState
	// defaultSelector is the selector derived for the default constraints, empty for explicit ones.
	defaultSelector      string
	requiredNodeAffinity nodeaffinity.RequiredNodeAffinity
	requireAllTopologies bool
}

func (e *spreadPreScoreExtension) Compatible(_ context.Context, _ fwk.CycleState, pod *v1.Pod) bool {
	if e.defaultSelector == "" {
		return len(pod.Spec.TopologySpreadConstraints) > 0
	}
	if len(pod.Spec.TopologySpreadConstraints) > 0 {
		return false
	}
	sel, ok := e.pl.defaultSelectorString(pod)
	return ok && sel == e.defaultSelector
}

// AddPod applies PreScore's counting rules to a single pod. Hostname counts are not kept in the
// state; Score reads them from the snapshot.
func (e *spreadPreScoreExtension) AddPod(ctx context.Context, placed *v1.Pod, nodeInfo fwk.NodeInfo) {
	node := nodeInfo.Node()
	if node == nil || placed.Namespace != e.namespace || placed.DeletionTimestamp != nil || e.state.IgnoredNodes.Has(node.Name) {
		return
	}
	if !e.pl.enableNodeInclusionPolicyInPodTopologySpread {
		if match, _ := e.requiredNodeAffinity.Match(node); !match {
			return
		}
	}
	if e.requireAllTopologies && !nodeLabelsMatchSpreadConstraints(node.Labels, e.state.Constraints) {
		return
	}
	logger := klog.FromContext(ctx)
	placedInfo := []fwk.PodInfo{&framework.PodInfo{Pod: placed}}
	for i, c := range e.state.Constraints {
		if c.TopologyKey == v1.LabelHostname {
			continue
		}
		if e.pl.enableNodeInclusionPolicyInPodTopologySpread &&
			!c.matchNodeInclusionPolicies(logger, placed, node, e.requiredNodeAffinity, e.pl.enableTaintTolerationComparisonOperators) {
			continue
		}
		cnt := e.state.TopologyValueToPodCounts[i][node.Labels[c.TopologyKey]]
		if cnt == nil {
			continue
		}
		*cnt += int64(countPodsMatchSelector(placedInfo, c.Selector, e.namespace))
	}
}

func (e *spreadPreScoreExtension) WritePreScoreState(state fwk.CycleState) {
	state.Write(preScoreStateKey, e.state)
}

// deepCopy copies the counts, which preScoreState.Clone shares.
func (s *preScoreState) deepCopy() *preScoreState {
	c := &preScoreState{
		Constraints:               s.Constraints,
		IgnoredNodes:              sets.New(s.IgnoredNodes.UnsortedList()...),
		TopologyValueToPodCounts:  make([]map[string]*int64, len(s.TopologyValueToPodCounts)),
		TopologyNormalizingWeight: s.TopologyNormalizingWeight,
	}
	for i, m := range s.TopologyValueToPodCounts {
		c.TopologyValueToPodCounts[i] = make(map[string]*int64, len(m))
		for k, v := range m {
			n := *v
			c.TopologyValueToPodCounts[i][k] = &n
		}
	}
	return c
}
