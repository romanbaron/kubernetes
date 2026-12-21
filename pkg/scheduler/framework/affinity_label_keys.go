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
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

// AffinityLabelKeysLister is implemented by the scheduler's snapshot. It lets InterPodAffinity
// find which pod labels existing pods' terms can look at without walking those pods.
//
// The interface is internal to kube-scheduler. With listers that don't implement it, such as
// snapshots built by other components, InterPodAffinity refuses to sign the pod's cluster state
// rather than walking the pods.
type AffinityLabelKeysLister interface {
	// AffinityLabelKeys returns the label keys selected by existing pods' inter-pod affinity and
	// anti-affinity terms that can apply to pods in namespace. The caller owns the returned set.
	AffinityLabelKeys(namespace string) sets.Set[string]
	// RequiredAntiAffinityLabelKeys returns the label keys selected by existing pods' required
	// anti-affinity terms that can apply to pods in namespace. The caller owns the returned set.
	RequiredAntiAffinityLabelKeys(namespace string) sets.Set[string]
}

// AffinityLabelKeys reference-counts the label keys that pods' inter-pod affinity and
// anti-affinity terms (required and preferred) select on, by the namespaces the terms apply to.
// The keys of required anti-affinity terms are also counted on their own, since Filter checks
// those terms even when Score ignores existing pods' terms.
// Two pods in a namespace without terms of their own are treated the same by InterPodAffinity
// if their labels agree on the keys for that namespace.
//
// Keys come from the terms' label selectors as stored in the pod spec, the same selectors PodInfo
// parses. Each AddPod must be matched by a RemovePod of the same pod object.
type AffinityLabelKeys struct {
	// all holds the keys of all terms.
	all affinityKeyCounts
	// requiredAntiAffinity holds the keys of required anti-affinity terms only.
	requiredAntiAffinity affinityKeyCounts
	// generation changes whenever a key appears in or disappears from a bucket of either set.
	// Count changes that leave the key sets as they were don't change it.
	generation int64
}

// affinityKeyCounts counts label keys by the namespaces the terms selecting on them apply to.
type affinityKeyCounts struct {
	// namespaced holds the keys of terms that apply to listed namespaces, by namespace.
	namespaced map[string]map[string]int
	// anyNamespace holds the keys of terms with a namespace selector, which may apply to any
	// namespace.
	anyNamespace map[string]int
}

func newAffinityKeyCounts() affinityKeyCounts {
	return affinityKeyCounts{
		namespaced:   map[string]map[string]int{},
		anyNamespace: map[string]int{},
	}
}

// NewAffinityLabelKeys returns an empty index.
func NewAffinityLabelKeys() *AffinityLabelKeys {
	return &AffinityLabelKeys{
		all:                  newAffinityKeyCounts(),
		requiredAntiAffinity: newAffinityKeyCounts(),
	}
}

// AddPod counts the keys of pod's affinity terms.
func (a *AffinityLabelKeys) AddPod(pod *v1.Pod) {
	a.update(pod, 1)
}

// RemovePod uncounts the keys of pod's affinity terms.
func (a *AffinityLabelKeys) RemovePod(pod *v1.Pod) {
	a.update(pod, -1)
}

// Generation identifies the current key sets. It is only comparable between an index and its
// clones.
func (a *AffinityLabelKeys) Generation() int64 {
	if a == nil {
		return 0
	}
	return a.generation
}

// Keys returns the keys of terms that can apply to pods in namespace.
func (a *AffinityLabelKeys) Keys(namespace string) sets.Set[string] {
	if a == nil {
		return sets.New[string]()
	}
	return a.all.keys(namespace)
}

// RequiredAntiAffinityKeys returns the keys of required anti-affinity terms that can apply to
// pods in namespace.
func (a *AffinityLabelKeys) RequiredAntiAffinityKeys(namespace string) sets.Set[string] {
	if a == nil {
		return sets.New[string]()
	}
	return a.requiredAntiAffinity.keys(namespace)
}

// Clone returns a deep copy, or nil for a nil index.
func (a *AffinityLabelKeys) Clone() *AffinityLabelKeys {
	if a == nil {
		return nil
	}
	return &AffinityLabelKeys{
		all:                  a.all.clone(),
		requiredAntiAffinity: a.requiredAntiAffinity.clone(),
		generation:           a.generation,
	}
}

func (c *affinityKeyCounts) keys(namespace string) sets.Set[string] {
	ns := c.namespaced[namespace]
	keys := make(sets.Set[string], len(ns)+len(c.anyNamespace))
	for k := range ns {
		keys.Insert(k)
	}
	for k := range c.anyNamespace {
		keys.Insert(k)
	}
	return keys
}

func (c *affinityKeyCounts) clone() affinityKeyCounts {
	out := affinityKeyCounts{
		namespaced:   make(map[string]map[string]int, len(c.namespaced)),
		anyNamespace: make(map[string]int, len(c.anyNamespace)),
	}
	for ns, counts := range c.namespaced {
		m := make(map[string]int, len(counts))
		for k, n := range counts {
			m[k] = n
		}
		out.namespaced[ns] = m
	}
	for k, n := range c.anyNamespace {
		out.anyNamespace[k] = n
	}
	return out
}

func (a *AffinityLabelKeys) update(pod *v1.Pod, delta int) {
	if a == nil || pod == nil || pod.Spec.Affinity == nil {
		return
	}
	forTerm := func(c *affinityKeyCounts, term *v1.PodAffinityTerm) {
		if term.LabelSelector == nil || (len(term.LabelSelector.MatchLabels) == 0 && len(term.LabelSelector.MatchExpressions) == 0) {
			return
		}
		if term.NamespaceSelector != nil {
			a.updateKeys(c.anyNamespace, term.LabelSelector, delta)
			return
		}
		// Without a namespace selector, a term with no namespaces applies to the pod's own.
		if len(term.Namespaces) == 0 {
			a.updateNamespace(c, pod.Namespace, term.LabelSelector, delta)
			return
		}
		for _, ns := range term.Namespaces {
			a.updateNamespace(c, ns, term.LabelSelector, delta)
		}
	}
	if aff := pod.Spec.Affinity.PodAffinity; aff != nil {
		for i := range aff.RequiredDuringSchedulingIgnoredDuringExecution {
			forTerm(&a.all, &aff.RequiredDuringSchedulingIgnoredDuringExecution[i])
		}
		for i := range aff.PreferredDuringSchedulingIgnoredDuringExecution {
			forTerm(&a.all, &aff.PreferredDuringSchedulingIgnoredDuringExecution[i].PodAffinityTerm)
		}
	}
	if anti := pod.Spec.Affinity.PodAntiAffinity; anti != nil {
		for i := range anti.RequiredDuringSchedulingIgnoredDuringExecution {
			forTerm(&a.all, &anti.RequiredDuringSchedulingIgnoredDuringExecution[i])
			forTerm(&a.requiredAntiAffinity, &anti.RequiredDuringSchedulingIgnoredDuringExecution[i])
		}
		for i := range anti.PreferredDuringSchedulingIgnoredDuringExecution {
			forTerm(&a.all, &anti.PreferredDuringSchedulingIgnoredDuringExecution[i].PodAffinityTerm)
		}
	}
}

func (a *AffinityLabelKeys) updateNamespace(c *affinityKeyCounts, namespace string, selector *metav1.LabelSelector, delta int) {
	counts := c.namespaced[namespace]
	if counts == nil {
		if delta < 0 {
			return
		}
		counts = map[string]int{}
		c.namespaced[namespace] = counts
	}
	a.updateKeys(counts, selector, delta)
	if len(counts) == 0 {
		delete(c.namespaced, namespace)
	}
}

func (a *AffinityLabelKeys) updateKeys(counts map[string]int, selector *metav1.LabelSelector, delta int) {
	update := func(key string) {
		n := counts[key] + delta
		switch {
		case n > 0:
			if counts[key] == 0 {
				a.generation++
			}
			counts[key] = n
		case counts[key] > 0:
			// Removing a key that isn't counted is ignored rather than going negative.
			delete(counts, key)
			a.generation++
		}
	}
	for k := range selector.MatchLabels {
		update(k)
	}
	for _, r := range selector.MatchExpressions {
		update(r.Key)
	}
}
