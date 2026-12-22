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

package cache

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

var affinityTestNamespaces = []string{"ns1", "ns2", "ns3"}

// walkAffinityLabelKeys is the reference the index is checked against: it collects the keys
// without an index, from the parsed terms of the pods on nodes with affinity pods. With
// requiredAntiAffinityOnly, only the keys of required anti-affinity terms are collected.
func walkAffinityLabelKeys(s *Snapshot, namespace string, requiredAntiAffinityOnly bool) sets.Set[string] {
	keys := sets.New[string]()
	add := func(t fwk.AffinityTerm) {
		if !t.Namespaces.Has(namespace) && labels.MatchesNothing(t.NamespaceSelector) {
			return
		}
		reqs, _ := t.Selector.Requirements()
		for _, r := range reqs {
			keys.Insert(r.Key())
		}
	}
	for _, n := range s.havePodsWithAffinityNodeInfoList {
		for _, p := range n.GetPodsWithAffinity() {
			for _, t := range p.GetRequiredAntiAffinityTerms() {
				add(t)
			}
			if requiredAntiAffinityOnly {
				continue
			}
			for _, t := range p.GetRequiredAffinityTerms() {
				add(t)
			}
			for _, t := range p.GetPreferredAffinityTerms() {
				add(t.AffinityTerm)
			}
			for _, t := range p.GetPreferredAntiAffinityTerms() {
				add(t.AffinityTerm)
			}
		}
	}
	return keys
}

func checkAffinityLabelKeys(t *testing.T, s *Snapshot, step string) {
	t.Helper()
	for _, ns := range affinityTestNamespaces {
		want := walkAffinityLabelKeys(s, ns, false)
		got := s.AffinityLabelKeys(ns)
		if diff := cmp.Diff(sets.List(want), sets.List(got)); diff != "" {
			t.Fatalf("%s: keys for namespace %s differ from the walk (-walk +index):\n%s", step, ns, diff)
		}
		want = walkAffinityLabelKeys(s, ns, true)
		got = s.RequiredAntiAffinityLabelKeys(ns)
		if diff := cmp.Diff(sets.List(want), sets.List(got)); diff != "" {
			t.Fatalf("%s: required anti-affinity keys for namespace %s differ from the walk (-walk +index):\n%s", step, ns, diff)
		}
	}
}

func randomAffinityTerm(r *rand.Rand) v1.PodAffinityTerm {
	keys := []string{"a", "b", "c", "d", "e"}
	sel := &metav1.LabelSelector{}
	for range 1 + r.Intn(2) {
		k := keys[r.Intn(len(keys))]
		switch r.Intn(3) {
		case 0:
			if sel.MatchLabels == nil {
				sel.MatchLabels = map[string]string{}
			}
			sel.MatchLabels[k] = "v"
		case 1:
			sel.MatchExpressions = append(sel.MatchExpressions, metav1.LabelSelectorRequirement{Key: k, Operator: metav1.LabelSelectorOpExists})
		default:
			sel.MatchExpressions = append(sel.MatchExpressions, metav1.LabelSelectorRequirement{Key: k, Operator: metav1.LabelSelectorOpIn, Values: []string{"x", "y"}})
		}
	}
	term := v1.PodAffinityTerm{LabelSelector: sel, TopologyKey: "zone"}
	switch r.Intn(5) {
	case 0:
		term.Namespaces = []string{"ns2"}
	case 1:
		term.Namespaces = []string{"ns1", "ns3"}
	case 2:
		term.NamespaceSelector = &metav1.LabelSelector{}
	case 3:
		term.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"team": "x"}}
	}
	return term
}

func randomAffinityPod(r *rand.Rand, i int, node string) *v1.Pod {
	ns := affinityTestNamespaces[r.Intn(len(affinityTestNamespaces))]
	name := fmt.Sprintf("p%d", i)
	pod := st.MakePod().Namespace(ns).Name(name).UID(name).Node(node).Obj()
	if r.Intn(10) < 3 {
		return pod
	}
	aff := &v1.Affinity{PodAffinity: &v1.PodAffinity{}, PodAntiAffinity: &v1.PodAntiAffinity{}}
	for range 1 + r.Intn(3) {
		term := randomAffinityTerm(r)
		switch r.Intn(4) {
		case 0:
			aff.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution = append(aff.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution, term)
		case 1:
			aff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution = append(aff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution, term)
		case 2:
			aff.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution = append(aff.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution, v1.WeightedPodAffinityTerm{Weight: 1, PodAffinityTerm: term})
		default:
			aff.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution = append(aff.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution, v1.WeightedPodAffinityTerm{Weight: 1, PodAffinityTerm: term})
		}
	}
	pod.Spec.Affinity = aff
	return pod
}

// TestAffinityLabelKeysMatchWalk checks that the snapshot's index agrees with walking the pods,
// after random sequences of cache changes, of in-cycle assume and forget in the snapshot, and of
// mutation sessions adding and removing pods.
func TestAffinityLabelKeysMatchWalk(t *testing.T) {
	for seed := range int64(20) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			logger, ctx := ktesting.NewTestContext(t)
			cache := newCache(ctx, time.Second, nil, false, false)
			nodes := []string{"n1", "n2", "n3"}
			for _, n := range nodes {
				cache.AddNode(logger, st.MakeNode().Name(n).Obj())
			}
			snapshot := NewEmptySnapshot()
			var added, assumed []*v1.Pod
			next := 0
			newPod := func() *v1.Pod {
				next++
				return randomAffinityPod(r, next, nodes[r.Intn(len(nodes))])
			}
			pick := func(pods []*v1.Pod) ([]*v1.Pod, *v1.Pod) {
				i := r.Intn(len(pods))
				p := pods[i]
				return append(pods[:i:i], pods[i+1:]...), p
			}

			for step := range 200 {
				var op string
				switch k := r.Intn(8); {
				case k == 0 || len(added)+len(assumed) == 0:
					op = "add"
					p := newPod()
					if err := cache.AddPod(logger, p); err != nil {
						t.Fatal(err)
					}
					added = append(added, p)
				case k == 1:
					op = "assume"
					p := newPod()
					if err := cache.AssumePod(logger, p); err != nil {
						t.Fatal(err)
					}
					assumed = append(assumed, p)
				case k == 2 && len(assumed) > 0:
					op = "confirm assumed"
					var p *v1.Pod
					assumed, p = pick(assumed)
					if err := cache.AddPod(logger, p.DeepCopy()); err != nil {
						t.Fatal(err)
					}
					added = append(added, p)
				case k == 3 && len(assumed) > 0:
					op = "forget assumed"
					var p *v1.Pod
					assumed, p = pick(assumed)
					if err := cache.ForgetPod(logger, p); err != nil {
						t.Fatal(err)
					}
				case k == 4 && len(added) > 0:
					op = "update"
					var old *v1.Pod
					added, old = pick(added)
					updated := randomAffinityPod(r, 0, old.Spec.NodeName)
					updated.ObjectMeta = old.ObjectMeta
					if err := cache.UpdatePod(logger, old, updated); err != nil {
						t.Fatal(err)
					}
					added = append(added, updated)
				case k == 5 && len(added) > 0:
					op = "remove"
					var p *v1.Pod
					added, p = pick(added)
					if err := cache.RemovePod(logger, p); err != nil {
						t.Fatal(err)
					}
				case k == 6:
					op = "mutation session"
					if err := cache.UpdateSnapshot(logger, snapshot); err != nil {
						t.Fatal(err)
					}
					before := map[string][]string{}
					for _, ns := range affinityTestNamespaces {
						before[ns] = sets.List(snapshot.AffinityLabelKeys(ns))
					}
					if err := snapshot.StartMutations(); err != nil {
						t.Fatal(err)
					}
					// Pods the snapshot holds that the session may remove.
					held := slices.Clone(added)
					for range 1 + r.Intn(6) {
						var what string
						if len(held) > 0 && r.Intn(2) == 0 {
							var p *v1.Pod
							held, p = pick(held)
							if err := snapshot.RemovePod(logger, p, p.Spec.NodeName); err != nil {
								t.Fatal(err)
							}
							what = "removing " + p.Name
						} else {
							p := newPod()
							p.UID = types.UID(fmt.Sprintf("in-session-%d", next))
							pi, err := framework.NewPodInfo(p)
							if err != nil {
								t.Fatal(err)
							}
							if err := snapshot.AddPod(pi, p.Spec.NodeName); err != nil {
								t.Fatal(err)
							}
							held = append(held, p)
							what = "adding " + p.Name
						}
						checkAffinityLabelKeys(t, snapshot, fmt.Sprintf("step %d: after %s in a mutation session", step, what))
					}
					if err := snapshot.EndMutations(); err != nil {
						t.Fatal(err)
					}
					checkAffinityLabelKeys(t, snapshot, fmt.Sprintf("step %d: after EndMutations", step))
					for _, ns := range affinityTestNamespaces {
						if diff := cmp.Diff(before[ns], sets.List(snapshot.AffinityLabelKeys(ns))); diff != "" {
							t.Fatalf("step %d: keys for namespace %s not restored by EndMutations (-before +after):\n%s", step, ns, diff)
						}
					}
				default:
					op = "in-cycle assume and forget"
					if err := cache.UpdateSnapshot(logger, snapshot); err != nil {
						t.Fatal(err)
					}
					var inCycle []*v1.Pod
					for range 1 + r.Intn(3) {
						p := newPod()
						p.UID = types.UID(fmt.Sprintf("in-cycle-%d", next))
						pi, err := framework.NewPodInfo(p)
						if err != nil {
							t.Fatal(err)
						}
						if err := snapshot.AssumePod(pi); err != nil {
							t.Fatal(err)
						}
						inCycle = append(inCycle, p)
						checkAffinityLabelKeys(t, snapshot, fmt.Sprintf("step %d: after assuming %s", step, p.Name))
					}
					// Leave some assumed: UpdateSnapshot must forget them.
					keep := r.Intn(2)
					for i := len(inCycle) - 1; i >= keep; i-- {
						if err := snapshot.ForgetPod(logger, inCycle[i]); err != nil {
							t.Fatal(err)
						}
						checkAffinityLabelKeys(t, snapshot, fmt.Sprintf("step %d: after forgetting %s", step, inCycle[i].Name))
					}
				}
				if err := cache.UpdateSnapshot(logger, snapshot); err != nil {
					t.Fatal(err)
				}
				checkAffinityLabelKeys(t, snapshot, fmt.Sprintf("step %d (%s)", step, op))
			}
		})
	}
}

// TestAffinityLabelKeysMutations checks that a mutation session restores the snapshot's keys.
func TestAffinityLabelKeysMutations(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	var pods []*v1.Pod
	for i := range 10 {
		pods = append(pods, randomAffinityPod(r, i, "n1"))
	}
	snapshot := NewSnapshot(pods, []*v1.Node{st.MakeNode().Name("n1").Obj()})
	checkAffinityLabelKeys(t, snapshot, "initial")
	before := map[string][]string{}
	for _, ns := range affinityTestNamespaces {
		before[ns] = sets.List(snapshot.AffinityLabelKeys(ns))
	}

	if err := snapshot.StartMutations(); err != nil {
		t.Fatal(err)
	}
	p := randomAffinityPod(r, 100, "n1")
	p.Spec.Affinity = &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"only-in-session": "v"}},
			TopologyKey:   "zone",
		}},
	}}
	pi, err := framework.NewPodInfo(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.AssumePod(pi); err != nil {
		t.Fatal(err)
	}
	if !snapshot.AffinityLabelKeys(p.Namespace).Has("only-in-session") {
		t.Errorf("assumed pod's key missing during the mutation session")
	}
	if err := snapshot.EndMutations(); err != nil {
		t.Fatal(err)
	}
	for _, ns := range affinityTestNamespaces {
		if diff := cmp.Diff(before[ns], sets.List(snapshot.AffinityLabelKeys(ns))); diff != "" {
			t.Errorf("keys for namespace %s not restored by EndMutations (-before +after):\n%s", ns, diff)
		}
	}
}

// TestAffinityLabelKeysAfterRolledBackAssume checks that a pod assumed during a mutation session
// is not forgotten again by the next UpdateSnapshot: EndMutations already rolled it back, and
// uncounting it then would drop a key that a pod in the restored snapshot still selects on.
func TestAffinityLabelKeysAfterRolledBackAssume(t *testing.T) {
	logger, ctx := ktesting.NewTestContext(t)
	cache := newCache(ctx, time.Second, nil, false, false)
	cache.AddNode(logger, st.MakeNode().Name("n1").Obj())
	withAntiAffinity := func(name string) *v1.Pod {
		p := st.MakePod().Namespace("ns1").Name(name).UID(name).Node("n1").Obj()
		p.Spec.Affinity = &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"shared": "v"}},
				TopologyKey:   "zone",
			}},
		}}
		return p
	}
	if err := cache.AddPod(logger, withAntiAffinity("live")); err != nil {
		t.Fatal(err)
	}
	snapshot := NewEmptySnapshot()
	if err := cache.UpdateSnapshot(logger, snapshot); err != nil {
		t.Fatal(err)
	}
	checkAffinityLabelKeys(t, snapshot, "before the mutation session")

	if err := snapshot.StartMutations(); err != nil {
		t.Fatal(err)
	}
	pi, err := framework.NewPodInfo(withAntiAffinity("rolled-back"))
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.AssumePod(pi); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.EndMutations(); err != nil {
		t.Fatal(err)
	}
	if len(snapshot.assumedPodStates) != 0 || len(snapshot.assumedPodKeys) != 0 {
		t.Errorf("EndMutations left the rolled-back pod assumed: %d states, keys %v", len(snapshot.assumedPodStates), snapshot.assumedPodKeys)
	}
	checkAffinityLabelKeys(t, snapshot, "after EndMutations")

	if err := cache.UpdateSnapshot(logger, snapshot); err != nil {
		t.Fatal(err)
	}
	checkAffinityLabelKeys(t, snapshot, "after UpdateSnapshot")
	for _, keys := range []sets.Set[string]{snapshot.AffinityLabelKeys("ns1"), snapshot.RequiredAntiAffinityLabelKeys("ns1")} {
		if !keys.Has("shared") {
			t.Errorf("the live pod's key was dropped: got %v", sets.List(keys))
		}
	}
}

// TestForgetPodKeepsKeysOfPodNotHeld checks that ForgetPod uncounts a pod's keys only after its
// node held the pod, so a failed ForgetPod doesn't drop keys shared with other pods.
func TestForgetPodKeepsKeysOfPodNotHeld(t *testing.T) {
	logger, _ := ktesting.NewTestContext(t)
	withAntiAffinity := func(name string) *v1.Pod {
		p := st.MakePod().Namespace("ns1").Name(name).UID(name).Node("n1").Obj()
		p.Spec.Affinity = &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"shared": "v"}},
				TopologyKey:   "zone",
			}},
		}}
		return p
	}
	snapshot := NewSnapshot([]*v1.Pod{withAntiAffinity("live")}, []*v1.Node{st.MakeNode().Name("n1").Obj()})
	// A state recorded for a pod the node doesn't hold, as EndMutations used to leave behind.
	ghost := withAntiAffinity("ghost")
	key, err := framework.GetPodKey(ghost)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.assumedPodStates[key] = &assumedPodState{pod: ghost}
	snapshot.assumedPodKeys = append(snapshot.assumedPodKeys, key)

	if err := snapshot.ForgetPod(logger, ghost); err == nil {
		t.Fatal("ForgetPod of a pod the node doesn't hold succeeded")
	}
	if keys := snapshot.AffinityLabelKeys("ns1"); !keys.Has("shared") {
		t.Errorf("the live pod's key was dropped: got %v", sets.List(keys))
	}
	// The failed ForgetPod must keep the bookkeeping for a retry or the next UpdateSnapshot.
	if _, ok := snapshot.assumedPodStates[key]; !ok {
		t.Error("the assumed state was dropped")
	}
	if n := len(snapshot.assumedPodKeys); n == 0 || snapshot.assumedPodKeys[n-1] != key {
		t.Errorf("the assumed key was popped: got %v", snapshot.assumedPodKeys)
	}
}

// TestForgetAffinityPodOnPlaceholderAfterStartMutations checks that forgetting, during a mutation
// session, an affinity-bearing pod assumed before it on a placeholder NodeInfo (no Node) doesn't
// panic. StartMutations rebuilds the affinity lists from nodeInfoList only, so the placeholder is
// not at their end and the revert reports an error that must not dereference the missing Node.
func TestForgetAffinityPodOnPlaceholderAfterStartMutations(t *testing.T) {
	logger, _ := ktesting.NewTestContext(t)
	snapshot := NewSnapshot(nil, []*v1.Node{st.MakeNode().Name("n1").Obj()})
	pod := st.MakePod().Namespace("ns1").Name("p").UID("p").Node("placeholder").Obj()
	pod.Spec.Affinity = &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{{
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"k": "v"}},
			TopologyKey:   "zone",
		}},
	}}
	podInfo, err := framework.NewPodInfo(pod)
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.AssumePod(podInfo); err != nil {
		t.Fatal(err)
	}
	if n := snapshot.nodeInfoMap["placeholder"]; n == nil || n.Node() != nil {
		t.Fatalf("expected a placeholder NodeInfo without a Node, got %v", n)
	}
	if err := snapshot.StartMutations(); err != nil {
		t.Fatal(err)
	}

	if err := snapshot.ForgetPod(logger, pod); err != nil {
		t.Fatalf("ForgetPod: %v", err)
	}
	if _, ok := snapshot.nodeInfoMap["placeholder"]; ok {
		t.Error("the emptied placeholder NodeInfo was not removed")
	}
	if len(snapshot.havePodsWithAffinityNodeInfoList) != 0 || len(snapshot.havePodsWithRequiredAntiAffinityNodeInfoList) != 0 {
		t.Errorf("affinity lists changed: %d with affinity, %d with required anti-affinity",
			len(snapshot.havePodsWithAffinityNodeInfoList), len(snapshot.havePodsWithRequiredAntiAffinityNodeInfoList))
	}
	if keys := snapshot.AffinityLabelKeys("ns1"); keys.Len() != 0 {
		t.Errorf("the forgotten pod's keys are still counted: %v", sets.List(keys))
	}
	if err := snapshot.EndMutations(); err != nil {
		t.Fatal(err)
	}
	if len(snapshot.assumedPodStates) != 1 || len(snapshot.assumedPodKeys) != 1 {
		t.Errorf("EndMutations did not restore the pod assumed before the session: %d states, keys %v", len(snapshot.assumedPodStates), snapshot.assumedPodKeys)
	}
}

// TestForgetPodWithoutNodeKeepsAssumedState checks that ForgetPod fails, rather than panics or
// succeeds, and keeps the assumed state when the pod's NodeInfo is missing or doesn't hold it.
func TestForgetPodWithoutNodeKeepsAssumedState(t *testing.T) {
	tests := []struct {
		name  string
		setup func(s *Snapshot)
	}{
		{
			name:  "node entry missing",
			setup: func(s *Snapshot) { delete(s.nodeInfoMap, "n1") },
		},
		{
			// A NodeInfo without a Node, as AssumePod creates for an unknown node, that doesn't
			// hold the pod.
			name:  "placeholder NodeInfo without the pod",
			setup: func(s *Snapshot) { s.nodeInfoMap["n1"] = framework.NewNodeInfo() },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger, _ := ktesting.NewTestContext(t)
			snapshot := NewSnapshot(nil, nil)
			pod := st.MakePod().Namespace("ns1").Name("p").UID("p").Node("n1").Obj()
			podInfo, err := framework.NewPodInfo(pod)
			if err != nil {
				t.Fatal(err)
			}
			if err := snapshot.AssumePod(podInfo); err != nil {
				t.Fatal(err)
			}
			key, err := framework.GetPodKey(pod)
			if err != nil {
				t.Fatal(err)
			}
			tt.setup(snapshot)

			if err := snapshot.ForgetPod(logger, pod); err == nil {
				t.Fatal("ForgetPod succeeded")
			}
			if _, ok := snapshot.assumedPodStates[key]; !ok {
				t.Error("the assumed state was dropped")
			}
			if n := len(snapshot.assumedPodKeys); n == 0 || snapshot.assumedPodKeys[n-1] != key {
				t.Errorf("the assumed key was popped: got %v", snapshot.assumedPodKeys)
			}
		})
	}
}
