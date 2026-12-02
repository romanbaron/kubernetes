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
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2/ktesting"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	plugintesting "k8s.io/kubernetes/pkg/scheduler/framework/plugins/testing"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

// TestNewBatchCheckNamespaceScope checks which existing pods' terms count for a pod in ns1.
func TestNewBatchCheckNamespaceScope(t *testing.T) {
	node := st.MakeNode().Name("n1").Label(v1.LabelHostname, "n1").Obj()
	podWithTerm := func(ns, key string, namespaces []string, nsSelector *metav1.LabelSelector) *v1.Pod {
		p := st.MakePod().Name("e-" + key).Namespace(ns).Node("n1").Obj()
		p.Spec.Affinity = &v1.Affinity{PodAntiAffinity: &v1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []v1.WeightedPodAffinityTerm{{
				Weight: 1,
				PodAffinityTerm: v1.PodAffinityTerm{
					LabelSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: key, Operator: metav1.LabelSelectorOpExists},
					}},
					TopologyKey:       v1.LabelHostname,
					Namespaces:        namespaces,
					NamespaceSelector: nsSelector,
				},
			}},
		}}
		return p
	}
	existing := []*v1.Pod{
		podWithTerm("ns2", "own-namespace", nil, nil),
		podWithTerm("ns2", "lists-ns1", []string{"ns1"}, nil),
		podWithTerm("ns2", "all-namespaces", nil, &metav1.LabelSelector{}),
		podWithTerm("ns2", "namespace-labels", nil, &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}}),
	}
	first := st.MakePod().Name("p").Namespace("ns1").Label("own-namespace", "x").Obj()

	_, ctx := ktesting.NewTestContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	snapshot := cache.NewSnapshot(existing, []*v1.Node{node})
	pl := plugintesting.SetupPluginWithInformers(ctx, t, schedruntime.FactoryAdapter(feature.Features{}, New), &config.InterPodAffinityArgs{}, snapshot, namespaces)
	check, ok := pl.(*InterPodAffinity).NewBatchCheck(ctx, framework.NewCycleState(), first)
	if !ok {
		t.Fatal("NewBatchCheck refused the pod")
	}

	for key, counted := range map[string]bool{
		// The term only covers ns2.
		"own-namespace":  false,
		"lists-ns1":      true,
		"all-namespaces": true,
		// Namespace labels aren't compared, so a namespace selector counts unless it matches nothing.
		"namespace-labels": true,
	} {
		other := first.DeepCopy()
		other.Labels = map[string]string{"own-namespace": "x", key: "set"}
		if key == "own-namespace" {
			other.Labels[key] = "changed"
		}
		if got := !check.Compatible(ctx, nil, other); got != counted {
			t.Errorf("key %q: counted %v, want %v", key, got, counted)
		}
	}
}

func TestNewBatchCheck(t *testing.T) {
	node := st.MakeNode().Name("n1").Label(v1.LabelHostname, "n1").Label(v1.LabelTopologyZone, "z1").Obj()
	// Terms default to their own pod's namespace.
	withTerms := []*v1.Pod{
		st.MakePod().Name("e1").Namespace("ns1").Node("n1").PodAffinityExists("tier", v1.LabelTopologyZone, st.PodAffinityWithPreferredReq).Obj(),
		st.MakePod().Name("e2").Namespace("ns1").Node("n1").PodAntiAffinityIn("app", v1.LabelHostname, []string{"db"}, st.PodAntiAffinityWithRequiredReq).Obj(),
		// Only covers ns2, so it doesn't matter to pods in ns1.
		st.MakePod().Name("e3").Namespace("ns2").Node("n1").PodAntiAffinityExists("team", v1.LabelTopologyZone, st.PodAntiAffinityWithPreferredReq).Obj(),
	}
	pod := func(ns string, labels map[string]string) *v1.Pod {
		return st.MakePod().Name("p").Namespace(ns).Labels(labels).Obj()
	}
	first := pod("ns1", map[string]string{"tier": "a", "app": "web", "index": "0", "team": "x"})

	tests := []struct {
		name         string
		args         config.InterPodAffinityArgs
		existing     []*v1.Pod
		first        *v1.Pod
		wantNoCheck  bool
		compatible   []*v1.Pod
		incompatible []*v1.Pod
	}{
		{
			name:     "labels compared only on keys existing terms use",
			existing: withTerms,
			first:    first,
			compatible: []*v1.Pod{
				pod("ns1", map[string]string{"tier": "a", "app": "web", "index": "1", "team": "y"}),
			},
			incompatible: []*v1.Pod{
				pod("ns1", map[string]string{"tier": "b", "app": "web", "index": "0"}),
				pod("ns1", map[string]string{"app": "web", "index": "0"}),
				pod("ns1", map[string]string{"tier": "a", "app": "db"}),
			},
		},
		{
			name:         "absent and empty labels differ",
			existing:     withTerms,
			first:        pod("ns1", map[string]string{"app": "web"}),
			compatible:   []*v1.Pod{pod("ns1", map[string]string{"app": "web", "index": "3"})},
			incompatible: []*v1.Pod{pod("ns1", map[string]string{"app": "web", "tier": ""})},
		},
		{
			name:         "no existing terms: labels don't matter",
			first:        first,
			compatible:   []*v1.Pod{pod("ns1", map[string]string{"anything": "else"})},
			incompatible: nil,
		},
		{
			name:        "existing pods' preferred terms ignored by config",
			args:        config.InterPodAffinityArgs{IgnorePreferredTermsOfExistingPods: true},
			existing:    withTerms,
			first:       first,
			wantNoCheck: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			snapshot := cache.NewSnapshot(tt.existing, []*v1.Node{node})
			pl := plugintesting.SetupPluginWithInformers(ctx, t, schedruntime.FactoryAdapter(feature.Features{}, New), &tt.args, snapshot, namespaces)
			p := pl.(*InterPodAffinity)

			check, ok := p.NewBatchCheck(ctx, framework.NewCycleState(), tt.first)
			if !ok {
				t.Fatal("NewBatchCheck refused the pod")
			}
			if got := check == nil; got != tt.wantNoCheck {
				t.Fatalf("no check: got %v, want %v", got, tt.wantNoCheck)
			}
			if tt.wantNoCheck {
				return
			}
			if !check.Compatible(ctx, nil, tt.first) {
				t.Error("the first pod must be compatible with its own check")
			}
			for _, p := range tt.compatible {
				if !check.Compatible(ctx, nil, p) {
					t.Errorf("pod %s %v: want compatible", p.Namespace, p.Labels)
				}
			}
			for _, p := range tt.incompatible {
				if check.Compatible(ctx, nil, p) {
					t.Errorf("pod %s %v: want incompatible", p.Namespace, p.Labels)
				}
			}
		})
	}
}
