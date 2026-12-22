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
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/helper"
)

var (
	_ fwk.ClusterStateSignPlugin           = &PodTopologySpread{}
	_ framework.BatchStartValidator        = &PodTopologySpread{}
	_ framework.PreScoreExtensionsProvider = &PodTopologySpread{}
	_ framework.PreScoreExtensions         = spreadPreScoreExtensions{}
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

// ValidateBatchStart checks that the first pod's PreScore state was built for the default
// selector signed into the batch's cluster-state signature. It decides from that state which
// constraints applied, rather than recomputing them, so the counts the batch updates match the
// scores that were cached. It accepts only on positive evidence.
//
// The listers are not read again: a Service changing since signing would let the counts disagree
// with the stored signature.
//
// The framework only calls it when the plugin scores. A Filter-only profile writes no PreScore
// state, which would refuse every batch; SignPodWithClusterState still refuses pods whose default
// DoNotSchedule constraints apply there.
func (pl *PodTopologySpread) ValidateBatchStart(_ context.Context, state fwk.CycleState, pod *v1.Pod, signed framework.ClusterStateFragments) *fwk.Status {
	refuse := func(reason string) *fwk.Status {
		return fwk.NewStatus(fwk.Unschedulable, reason)
	}
	explicit := len(pod.Spec.TopologySpreadConstraints) > 0
	if !explicit && len(pl.defaultConstraints) == 0 {
		return nil
	}
	var signedSelector string
	if !explicit {
		var ok bool
		if signedSelector, ok = signed[defaultSelectorSignerName].(string); !ok {
			return refuse("default topology spread selector not signed")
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
			return refuse("default topology spread selector appeared since PreScore")
		}
		// No Service or controller selected the pod; the signed empty selector covers it.
		return nil
	}
	s, err := getPreScoreState(state)
	if err != nil || s == nil || len(s.Constraints) == 0 {
		return refuse("topology spread scoring state unavailable")
	}
	if !explicit && s.Constraints[0].Selector.String() != signedSelector {
		return refuse("default topology spread selector changed since PreScore")
	}
	return nil
}

func (pl *PodTopologySpread) defaultSelector(pod *v1.Pod) labels.Selector {
	return helper.DefaultSelector(pod, pl.services, pl.replicationCtrls, pl.replicaSets, pl.statefulSets)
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
