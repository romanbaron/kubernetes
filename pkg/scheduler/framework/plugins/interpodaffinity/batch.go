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

package interpodaffinity

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

var _ framework.BatchCompatibilityPlugin = &InterPodAffinity{}

// NewBatchCheck captures which of the pod's labels existing pods' terms can look at. Two pods
// without terms of their own are treated the same by this plugin if they have the same values on
// those keys. Required anti-affinity terms only affect Filter, but are included so that pods
// which would fail on many cached nodes don't share a batch.
//
// The keys are collected once per batch. A pod with new terms that another actor binds during the
// batch isn't seen until the next batch; like other cluster changes during a batch, that only
// skews scores, as the hinted node is always filtered again.
func (pl *InterPodAffinity) NewBatchCheck(ctx context.Context, _ fwk.CycleState, pod *v1.Pod) (framework.BatchCheck, bool) {
	if pl.args.IgnorePreferredTermsOfExistingPods {
		// Existing pods' terms then only matter for Filter, which re-checks every hint.
		return nil, true
	}
	nodes, err := pl.sharedLister.NodeInfos().HavePodsWithAffinityList()
	if err != nil {
		klog.FromContext(ctx).Error(err, "Listing nodes with affinity pods for a batch check", "pod", klog.KObj(pod))
		return nil, false
	}
	// The signature includes the namespace, so every pod in the batch shares this one.
	keys := sets.New[string]()
	addKeys := func(t fwk.AffinityTerm) {
		if !t.Namespaces.Has(pod.Namespace) && labels.MatchesNothing(t.NamespaceSelector) {
			return
		}
		reqs, _ := t.Selector.Requirements()
		for _, r := range reqs {
			keys.Insert(r.Key())
		}
	}
	for _, n := range nodes {
		for _, p := range n.GetPodsWithAffinity() {
			for _, t := range p.GetRequiredAffinityTerms() {
				addKeys(t)
			}
			for _, t := range p.GetRequiredAntiAffinityTerms() {
				addKeys(t)
			}
			for _, t := range p.GetPreferredAffinityTerms() {
				addKeys(t.AffinityTerm)
			}
			for _, t := range p.GetPreferredAntiAffinityTerms() {
				addKeys(t.AffinityTerm)
			}
		}
	}
	return &labelKeysCheck{values: project(pod.Labels, keys)}, true
}

// labelKeysCheck accepts pods whose labels match the first pod's on the collected keys.
type labelKeysCheck struct {
	// values holds the first pod's value per key; nil means the label was absent.
	values map[string]*string
}

func (c *labelKeysCheck) Compatible(_ context.Context, _ fwk.CycleState, pod *v1.Pod) bool {
	for k, want := range c.values {
		got, ok := pod.Labels[k]
		if ok != (want != nil) || (ok && got != *want) {
			return false
		}
	}
	return true
}

// project keeps "absent" distinct from "empty" for Exists and DoesNotExist selectors.
func project(podLabels map[string]string, keys sets.Set[string]) map[string]*string {
	out := make(map[string]*string, len(keys))
	for k := range keys {
		if v, ok := podLabels[k]; ok {
			out[k] = &v
		} else {
			out[k] = nil
		}
	}
	return out
}
