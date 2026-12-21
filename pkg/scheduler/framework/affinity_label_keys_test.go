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
	"testing"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

func TestAffinityLabelKeysNil(t *testing.T) {
	var a *AffinityLabelKeys
	if c := a.Clone(); c != nil {
		t.Errorf("Clone of nil: got %+v, want nil", c)
	}
	if g := a.Generation(); g != 0 {
		t.Errorf("Generation of nil: got %d, want 0", g)
	}
	if k := a.Keys("ns1"); k.Len() != 0 {
		t.Errorf("Keys of nil: got %v, want none", sets.List(k))
	}
	if k := a.RequiredAntiAffinityKeys("ns1"); k.Len() != 0 {
		t.Errorf("RequiredAntiAffinityKeys of nil: got %v, want none", sets.List(k))
	}
	// Counting on a nil index is a no-op.
	a.AddPod(&v1.Pod{})
	a.RemovePod(&v1.Pod{})
}

func TestAffinityLabelKeysBuckets(t *testing.T) {
	term := func(key string) v1.PodAffinityTerm {
		return v1.PodAffinityTerm{
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{key: "v"}},
			TopologyKey:   "zone",
		}
	}
	pod := func(name string, aff *v1.Affinity) *v1.Pod {
		return &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns1"}, Spec: v1.PodSpec{Affinity: aff}}
	}
	preferred := pod("preferred", &v1.Affinity{
		PodAffinity: &v1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution:  []v1.PodAffinityTerm{term("required-affinity")},
			PreferredDuringSchedulingIgnoredDuringExecution: []v1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: term("shared")}},
		},
		PodAntiAffinity: &v1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []v1.WeightedPodAffinityTerm{{Weight: 1, PodAffinityTerm: term("preferred-anti")}},
		},
	})
	requiredAnti := pod("required-anti", &v1.Affinity{
		PodAntiAffinity: &v1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{term("shared")},
		},
	})

	a := NewAffinityLabelKeys()
	check := func(step string, wantAll, wantRequiredAnti []string) {
		t.Helper()
		if diff := cmp.Diff(wantAll, sets.List(a.Keys("ns1"))); diff != "" {
			t.Errorf("%s: all keys (-want +got):\n%s", step, diff)
		}
		if diff := cmp.Diff(wantRequiredAnti, sets.List(a.RequiredAntiAffinityKeys("ns1"))); diff != "" {
			t.Errorf("%s: required anti-affinity keys (-want +got):\n%s", step, diff)
		}
	}

	a.AddPod(preferred)
	check("preferred pod added", []string{"preferred-anti", "required-affinity", "shared"}, []string{})

	// "shared" is already in the all-keys set, but appears in the required anti-affinity set.
	gen := a.Generation()
	a.AddPod(requiredAnti)
	check("required anti-affinity pod added", []string{"preferred-anti", "required-affinity", "shared"}, []string{"shared"})
	if a.Generation() == gen {
		t.Error("a key appearing in the required anti-affinity set didn't change the generation")
	}

	clone := a.Clone()
	if clone.Generation() != a.Generation() {
		t.Errorf("clone generation: got %d, want %d", clone.Generation(), a.Generation())
	}

	gen = a.Generation()
	a.RemovePod(requiredAnti)
	check("required anti-affinity pod removed", []string{"preferred-anti", "required-affinity", "shared"}, []string{})
	if a.Generation() == gen {
		t.Error("a key disappearing from the required anti-affinity set didn't change the generation")
	}

	// The clone is unaffected by changes to the original.
	if diff := cmp.Diff([]string{"shared"}, sets.List(clone.RequiredAntiAffinityKeys("ns1"))); diff != "" {
		t.Errorf("clone's required anti-affinity keys changed with the original (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]string{"preferred-anti", "required-affinity", "shared"}, sets.List(clone.Keys("ns1"))); diff != "" {
		t.Errorf("clone's keys changed with the original (-want +got):\n%s", diff)
	}

	gen = a.Generation()
	a.AddPod(preferred)
	if a.Generation() != gen {
		t.Error("count changes that leave the key sets as they were changed the generation")
	}
	a.RemovePod(preferred)
	a.RemovePod(preferred)
	check("all pods removed", []string{}, []string{})
}
