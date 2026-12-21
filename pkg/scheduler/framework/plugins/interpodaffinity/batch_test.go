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
	"bytes"
	"context"
	"testing"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	plugintesting "k8s.io/kubernetes/pkg/scheduler/framework/plugins/testing"
	schedruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

func setupSignPlugin(ctx context.Context, t *testing.T, args *config.InterPodAffinityArgs, lister fwk.SharedLister) *InterPodAffinity {
	t.Helper()
	pl := plugintesting.SetupPluginWithInformers(ctx, t, schedruntime.FactoryAdapter(feature.Features{}, New), args, lister, namespaces)
	return pl.(*InterPodAffinity)
}

// clusterSignature signs pod's cluster state and fails the test if the plugin refuses.
func clusterSignature(ctx context.Context, t *testing.T, p *InterPodAffinity, pod *v1.Pod) fwk.PodSignature {
	t.Helper()
	sig, _ := framework.SignPodWithClusterState(ctx, []framework.ClusterStateSignPlugin{p}, pod)
	if sig == nil {
		t.Fatalf("pod %s %v: cluster state not signed", pod.Namespace, pod.Labels)
	}
	return sig
}

// TestSignPodWithClusterStateNamespaceScope checks which existing pods' terms count for a pod in ns1.
func TestSignPodWithClusterStateNamespaceScope(t *testing.T) {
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
	p := setupSignPlugin(ctx, t, &config.InterPodAffinityArgs{}, cache.NewSnapshot(existing, []*v1.Node{node}))
	want := clusterSignature(ctx, t, p, first)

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
		if got := !bytes.Equal(clusterSignature(ctx, t, p, other), want); got != counted {
			t.Errorf("key %q: counted %v, want %v", key, got, counted)
		}
	}
}

func TestSignPodWithClusterState(t *testing.T) {
	node := st.MakeNode().Name("n1").Label(v1.LabelHostname, "n1").Label(v1.LabelTopologyZone, "z1").Obj()
	// Terms default to their own pod's namespace.
	withTerms := []*v1.Pod{
		st.MakePod().Name("e1").Namespace("ns1").Node("n1").PodAffinityExists("tier", v1.LabelTopologyZone, st.PodAffinityWithPreferredReq).Obj(),
		st.MakePod().Name("e2").Namespace("ns1").Node("n1").PodAntiAffinityIn("app", v1.LabelHostname, []string{"db"}, st.PodAntiAffinityWithRequiredReq).Obj(),
		// Only covers ns2, so it doesn't matter to pods in ns1.
		st.MakePod().Name("e3").Namespace("ns2").Node("n1").PodAntiAffinityExists("team", v1.LabelTopologyZone, st.PodAntiAffinityWithPreferredReq).Obj(),
		st.MakePod().Name("e4").Namespace("ns1").Node("n1").PodAffinityExists("role", v1.LabelTopologyZone, st.PodAffinityWithRequiredReq).Obj(),
		st.MakePod().Name("e5").Namespace("ns1").Node("n1").PodAntiAffinityExists("rack", v1.LabelHostname, st.PodAntiAffinityWithPreferredReq).Obj(),
	}
	pod := func(ns string, labels map[string]string) *v1.Pod {
		return st.MakePod().Name("p").Namespace(ns).Labels(labels).Obj()
	}
	first := pod("ns1", map[string]string{"tier": "a", "app": "web", "index": "0", "team": "x"})

	tests := []struct {
		name      string
		args      config.InterPodAffinityArgs
		existing  []*v1.Pod
		first     *v1.Pod
		equal     []*v1.Pod
		different []*v1.Pod
	}{
		{
			name:     "labels compared only on keys existing terms use",
			existing: withTerms,
			first:    first,
			equal: []*v1.Pod{
				pod("ns1", map[string]string{"tier": "a", "app": "web", "index": "1", "team": "y"}),
			},
			different: []*v1.Pod{
				pod("ns1", map[string]string{"tier": "b", "app": "web", "index": "0"}),
				pod("ns1", map[string]string{"app": "web", "index": "0"}),
				pod("ns1", map[string]string{"tier": "a", "app": "db"}),
				pod("ns1", map[string]string{"tier": "a", "app": "web", "index": "0", "team": "x", "role": "r"}),
				pod("ns1", map[string]string{"tier": "a", "app": "web", "index": "0", "team": "x", "rack": "r"}),
			},
		},
		{
			name:      "absent and empty labels differ",
			existing:  withTerms,
			first:     pod("ns1", map[string]string{"app": "web"}),
			equal:     []*v1.Pod{pod("ns1", map[string]string{"app": "web", "index": "3"})},
			different: []*v1.Pod{pod("ns1", map[string]string{"app": "web", "tier": ""})},
		},
		{
			name:  "no existing terms: labels don't matter",
			first: first,
			equal: []*v1.Pod{pod("ns1", map[string]string{"anything": "else"})},
		},
		{
			// Score is skipped, but Filter still checks existing pods' required anti-affinity.
			name:     "existing pods' preferred terms ignored by config",
			args:     config.InterPodAffinityArgs{IgnorePreferredTermsOfExistingPods: true},
			existing: withTerms,
			first:    first,
			equal: []*v1.Pod{
				// Preferred affinity and anti-affinity, and required affinity: Score only.
				pod("ns1", map[string]string{"tier": "b", "app": "web"}),
				pod("ns1", map[string]string{"tier": "a", "app": "web", "rack": "r"}),
				pod("ns1", map[string]string{"tier": "a", "app": "web", "role": "r"}),
			},
			different: []*v1.Pod{
				pod("ns1", map[string]string{"tier": "a", "app": "db"}),
				pod("ns1", map[string]string{"tier": "a"}),
			},
		},
		{
			name:  "existing pods' preferred terms ignored by config, no required anti-affinity",
			args:  config.InterPodAffinityArgs{IgnorePreferredTermsOfExistingPods: true},
			first: first,
			existing: []*v1.Pod{
				st.MakePod().Name("e1").Namespace("ns1").Node("n1").PodAffinityExists("tier", v1.LabelTopologyZone, st.PodAffinityWithPreferredReq).Obj(),
				st.MakePod().Name("e4").Namespace("ns1").Node("n1").PodAffinityExists("role", v1.LabelTopologyZone, st.PodAffinityWithRequiredReq).Obj(),
			},
			equal: []*v1.Pod{pod("ns1", map[string]string{"tier": "b", "role": "r"})},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			p := setupSignPlugin(ctx, t, &tt.args, cache.NewSnapshot(tt.existing, []*v1.Node{node}))

			if _, status := p.SignPodWithClusterState(ctx, tt.first); !status.IsSuccess() {
				t.Fatalf("SignPodWithClusterState: %v", status)
			}
			want := clusterSignature(ctx, t, p, tt.first)
			if again := clusterSignature(ctx, t, p, tt.first); !bytes.Equal(again, want) {
				t.Errorf("signing the same pod twice: %s, then %s", want, again)
			}
			for _, p2 := range tt.equal {
				if got := clusterSignature(ctx, t, p, p2); !bytes.Equal(got, want) {
					t.Errorf("pod %s %v: got %s, want %s", p2.Namespace, p2.Labels, got, want)
				}
			}
			for _, p2 := range tt.different {
				if got := clusterSignature(ctx, t, p, p2); bytes.Equal(got, want) {
					t.Errorf("pod %s %v: signature %s must differ from the first pod's", p2.Namespace, p2.Labels, got)
				}
			}
		})
	}
}

// TestSignPodWithClusterStateWithoutIndex checks that a lister without the affinity label key index
// leaves pods unsigned rather than walking every pod with affinity terms.
func TestSignPodWithClusterStateWithoutIndex(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	snapshot := cache.NewSnapshot(nil, []*v1.Node{st.MakeNode().Name("n1").Obj()})
	for _, ignorePreferred := range []bool{false, true} {
		p := setupSignPlugin(ctx, t, &config.InterPodAffinityArgs{IgnorePreferredTermsOfExistingPods: ignorePreferred}, struct{ fwk.SharedLister }{snapshot})
		if _, status := p.SignPodWithClusterState(ctx, st.MakePod().Name("p").Namespace("ns1").Obj()); status.IsSuccess() {
			t.Errorf("IgnorePreferredTermsOfExistingPods=%v: want the pod refused without the index", ignorePreferred)
		}
	}
}
