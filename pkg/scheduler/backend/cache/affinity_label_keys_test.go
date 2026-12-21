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
// without an index, from the parsed terms of the pods on nodes with affinity pods.
func walkAffinityLabelKeys(s *Snapshot, namespace string) sets.Set[string] {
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
			for _, t := range p.GetRequiredAffinityTerms() {
				add(t)
			}
			for _, t := range p.GetRequiredAntiAffinityTerms() {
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
		want := walkAffinityLabelKeys(s, ns)
		got := s.AffinityLabelKeys(ns)
		if diff := cmp.Diff(sets.List(want), sets.List(got)); diff != "" {
			t.Fatalf("%s: keys for namespace %s differ from the walk (-walk +index):\n%s", step, ns, diff)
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
// after random sequences of cache changes and of in-cycle assume and forget in the snapshot.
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
				switch k := r.Intn(7); {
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
