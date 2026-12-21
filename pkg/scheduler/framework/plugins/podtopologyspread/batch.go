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

var (
	_ framework.ClusterStateSignPlugin = &PodTopologySpread{}
	_ framework.BatchPreScorePlugin    = &PodTopologySpread{}
)

const defaultSelectorSignerName = "PodTopologySpread.DefaultSelector"

// SignPodWithClusterState signs the selector of the default constraints, which the Services and
// controllers selecting the pod determine. Explicit constraints are in the pod signature. An empty
// selector means the default constraints don't apply and this plugin doesn't score the pod.
// Default DoNotSchedule constraints that apply can change other nodes' feasibility, so those pods
// are not signed.
func (pl *PodTopologySpread) SignPodWithClusterState(_ context.Context, pod *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	if len(pod.Spec.TopologySpreadConstraints) > 0 || len(pl.defaultConstraints) == 0 {
		return nil, nil
	}
	sel := pl.defaultSelector(pod)
	if !sel.Empty() {
		for _, c := range pl.defaultConstraints {
			if c.WhenUnsatisfiable != v1.ScheduleAnyway {
				return nil, fwk.NewStatus(fwk.Unschedulable, "pods with DoNotSchedule default topology constraints are not signable")
			}
		}
	}
	return []fwk.SignFragment{{Key: defaultSelectorSignerName, Value: sel.String()}}, nil
}

// NewBatchPreScoreExtension copies the spread counts from the first pod's PreScore state. It
// decides from that state which constraints applied, rather than recomputing them, so the counts
// match the scores that were cached. It accepts only on positive evidence.
//
// The batch is keyed by the default selector in signed, which SignPodWithClusterState produced just
// before. The listers are not read again: a Service changing since then would let the counts
// disagree with the stored signature. The signed selector must agree with the one PreScore used.
func (pl *PodTopologySpread) NewBatchPreScoreExtension(ctx context.Context, state fwk.CycleState, pod *v1.Pod, signed framework.ClusterStateFragments) (framework.BatchPreScoreExtension, bool) {
	refuse := func(reason string) (framework.BatchPreScoreExtension, bool) {
		klog.FromContext(ctx).V(5).Info("Pod can't start a batch", "pod", klog.KObj(pod), "reason", reason)
		return nil, false
	}
	explicit := len(pod.Spec.TopologySpreadConstraints) > 0
	if !explicit && len(pl.defaultConstraints) == 0 {
		return nil, true
	}
	var signedSelector string
	if !explicit {
		var ok bool
		if signedSelector, ok = signed[defaultSelectorSignerName].(string); !ok {
			return refuse("default selector not signed")
		}
	}
	if state.GetSkipScorePlugins().Has(Name) {
		if explicit {
			// PreScore only skips explicit ScheduleAnyway constraints when there are no nodes,
			// which never creates a batch.
			return refuse("topology spread scoring was skipped")
		}
		if signedSelector != "" {
			// PreScore skipped because nothing selected the pod then, so there are no counts
			// for the selector signed.
			return refuse("default selector appeared since PreScore")
		}
		// No Service or controller selected the pod; the signed empty selector covers it.
		return nil, true
	}
	s, err := getPreScoreState(state)
	if err != nil || s == nil || len(s.Constraints) == 0 {
		return refuse("topology spread scoring state unavailable")
	}
	if !explicit && s.Constraints[0].Selector.String() != signedSelector {
		// The batch is keyed by the signed selector; the counts must be for the same one.
		return refuse("default selector changed since PreScore")
	}
	return &spreadPreScoreExtension{
		pl:                   pl,
		namespace:            pod.Namespace,
		state:                s.deepCopy(),
		requiredNodeAffinity: nodeaffinity.GetRequiredNodeAffinity(pod),
		requireAllTopologies: explicit || !pl.systemDefaulted,
	}, true
}

func (pl *PodTopologySpread) defaultSelector(pod *v1.Pod) labels.Selector {
	return helper.DefaultSelector(pod, pl.services, pl.replicationCtrls, pl.replicaSets, pl.statefulSets)
}

var _ framework.BatchPreScoreExtension = &spreadPreScoreExtension{}

// spreadPreScoreExtension owns the batch's copy of the spread counts. Placing a batch pod in a
// domain changes the score of every node in that domain, so the counts are updated per placement
// and the cached nodes are rescored from them.
type spreadPreScoreExtension struct {
	pl *PodTopologySpread
	// namespace scopes the counts: only pods in this namespace are counted. Batch pods share it,
	// since the signature includes the namespace.
	namespace            string
	state                *preScoreState
	requiredNodeAffinity nodeaffinity.RequiredNodeAffinity
	requireAllTopologies bool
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
