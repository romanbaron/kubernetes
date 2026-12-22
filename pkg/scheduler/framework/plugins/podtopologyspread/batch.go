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
	"encoding/json"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/helper"
)

var (
	_ fwk.ClusterStateSignPlugin           = &PodTopologySpread{}
	_ framework.PreScoreExtensionsProvider = &PodTopologySpread{}
	_ framework.PreScoreExtensions         = spreadPreScoreExtensions{}
)

const defaultSelectorSignerName = "PodTopologySpread.DefaultSelector"

// defaultSelectorFragment carries the default constraints' selector in the attempt's cluster
// state, so PreFilter and PreScore can use the selector that was signed. It is signed as the
// selector's string.
type defaultSelectorFragment struct {
	selector labels.Selector
}

func (f defaultSelectorFragment) MarshalJSON() ([]byte, error) {
	return json.Marshal(f.selector.String())
}

// SignPodWithClusterState signs the selector of the default constraints, which the Services and
// controllers selecting the pod determine. Explicit constraints are in the pod signature. An empty
// selector means the default constraints don't apply and this plugin doesn't score the pod.
// Default DoNotSchedule constraints that apply can change other nodes' feasibility, so those pods
// are not signed; the selector is still returned with the non-success status, so that PreFilter
// enforces the constraints with the selector read for the attempt.
func (pl *PodTopologySpread) SignPodWithClusterState(_ context.Context, pod *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	if len(pod.Spec.TopologySpreadConstraints) > 0 || len(pl.defaultConstraints) == 0 {
		return nil, nil
	}
	sel := pl.defaultSelector(pod)
	fragments := []fwk.SignFragment{{Key: defaultSelectorSignerName, Value: defaultSelectorFragment{selector: sel}}}
	if !sel.Empty() {
		for _, c := range pl.defaultConstraints {
			if c.WhenUnsatisfiable != v1.ScheduleAnyway {
				return fragments, fwk.NewStatus(fwk.Unschedulable, "pods with DoNotSchedule default topology constraints are not signable")
			}
		}
	}
	return fragments, nil
}

func (pl *PodTopologySpread) defaultSelector(pod *v1.Pod) labels.Selector {
	return helper.DefaultSelector(pod, pl.services, pl.replicationCtrls, pl.replicaSets, pl.statefulSets)
}

// liveDefaultSelector reads the default constraints' selector from the listers when called.
func (pl *PodTopologySpread) liveDefaultSelector(pod *v1.Pod) func() labels.Selector {
	return func() labels.Selector { return pl.defaultSelector(pod) }
}

// cycleDefaultSelector returns the default constraints' selector of the scheduling attempt that
// state belongs to: the one in the attempt's cluster state, which batching keys the batch by.
// Without one, the listers are read.
func (pl *PodTopologySpread) cycleDefaultSelector(ctx context.Context, state fwk.CycleState, pod *v1.Pod) func() labels.Selector {
	return func() labels.Selector {
		if v, ok := framework.ResolveClusterStateFragment(ctx, state, defaultSelectorSignerName); ok {
			if f, ok := v.(defaultSelectorFragment); ok {
				return f.selector
			}
		}
		return pl.defaultSelector(pod)
	}
}

// PreScoreExtensions returns the batch's incremental update of the spread counts.
func (pl *PodTopologySpread) PreScoreExtensions() framework.PreScoreExtensions {
	return spreadPreScoreExtensions{pl: pl}
}

// spreadPreScoreExtensions updates the spread counts in a batch's CycleState. Placing a batch pod
// in a domain changes the score of every node in that domain.
type spreadPreScoreExtensions struct {
	pl *PodTopologySpread
}

// AddPod applies PreScore's counting rules to placedPod. Batch pods share their signature, which
// covers the namespace, the constraints and the node inclusion inputs, so placedPod stands in for
// the pod the counts were built for. Hostname counts are not kept in the state; Score reads them
// from the snapshot, so they only change the placed node's score. The other nodes need rescoring
// only if a domain count changed.
func (e spreadPreScoreExtensions) AddPod(ctx context.Context, state fwk.CycleState, placedPod *v1.Pod, nodeInfo fwk.NodeInfo) (bool, *fwk.Status) {
	s, err := getPreScoreState(state)
	if err != nil {
		return false, fwk.AsStatus(err)
	}
	node := nodeInfo.Node()
	if node == nil || placedPod.DeletionTimestamp != nil || s.IgnoredNodes.Has(node.Name) {
		return false, nil
	}
	requiredNodeAffinity := nodeaffinity.GetRequiredNodeAffinity(placedPod)
	if !e.pl.enableNodeInclusionPolicyInPodTopologySpread {
		if match, _ := requiredNodeAffinity.Match(node); !match {
			return false, nil
		}
	}
	requireAllTopologies := len(placedPod.Spec.TopologySpreadConstraints) > 0 || !e.pl.systemDefaulted
	if requireAllTopologies && !nodeLabelsMatchSpreadConstraints(node.Labels, s.Constraints) {
		return false, nil
	}
	logger := klog.FromContext(ctx)
	placedInfo := []fwk.PodInfo{&framework.PodInfo{Pod: placedPod}}
	changed := false
	for i, c := range s.Constraints {
		if c.TopologyKey == v1.LabelHostname {
			continue
		}
		if e.pl.enableNodeInclusionPolicyInPodTopologySpread &&
			!c.matchNodeInclusionPolicies(logger, placedPod, node, requiredNodeAffinity, e.pl.enableTaintTolerationComparisonOperators) {
			continue
		}
		cnt := s.TopologyValueToPodCounts[i][node.Labels[c.TopologyKey]]
		if cnt == nil {
			continue
		}
		if n := countPodsMatchSelector(placedInfo, c.Selector, placedPod.Namespace); n > 0 {
			*cnt += int64(n)
			changed = true
		}
	}
	return changed, nil
}
