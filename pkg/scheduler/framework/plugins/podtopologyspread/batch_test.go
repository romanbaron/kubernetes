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
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8scache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	plugintesting "k8s.io/kubernetes/pkg/scheduler/framework/plugins/testing"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

func batchTestNodes() []*v1.Node {
	return []*v1.Node{
		st.MakeNode().Name("node-a").Label(v1.LabelHostname, "node-a").Label(v1.LabelTopologyZone, "zone1").Obj(),
		st.MakeNode().Name("node-b").Label(v1.LabelHostname, "node-b").Label(v1.LabelTopologyZone, "zone2").Obj(),
	}
}

func webService(ns string) *v1.Service {
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns},
		Spec:       v1.ServiceSpec{Selector: map[string]string{"app": "web"}},
	}
}

func webPod(name, ns string) *v1.Pod {
	return st.MakePod().Name(name).Namespace(ns).Label("app", "web").Obj()
}

// scoreFirstPod runs PreFilter and PreScore like a full scheduling cycle and records PreScore's
// skip in the cycle state, the way the framework does.
func scoreFirstPod(ctx context.Context, t *testing.T, p *PodTopologySpread, pod *v1.Pod) fwk.CycleState {
	t.Helper()
	nodeInfos, err := p.sharedLister.NodeInfos().List()
	if err != nil {
		t.Fatal(err)
	}
	state := framework.NewCycleState()
	if _, s := p.PreFilter(ctx, state, pod, nodeInfos); !s.IsSuccess() && !s.IsSkip() {
		t.Fatalf("PreFilter: %v", s)
	}
	skip := sets.New[string]()
	s := p.PreScore(ctx, state, pod, nodeInfos)
	if s.IsSkip() {
		skip.Insert(Name)
	} else if !s.IsSuccess() {
		t.Fatalf("PreScore: %v", s)
	}
	state.SetSkipScorePlugins(skip)
	return state
}

// fullSignature combines the plugin's pod and cluster-state fragments, as the framework compares
// them. It returns nil if either refuses the pod.
func fullSignature(ctx context.Context, t *testing.T, p *PodTopologySpread, pod *v1.Pod) []byte {
	t.Helper()
	podFragments, status := p.SignPod(ctx, pod)
	if !status.IsSuccess() {
		return nil
	}
	cluster := framework.SignClusterState(ctx, []framework.ClusterStateSignPlugin{p}, pod)
	if cluster == nil {
		return nil
	}
	b, err := json.Marshal(struct {
		Pod     []fwk.SignFragment
		Cluster json.RawMessage
	}{podFragments, json.RawMessage(cluster)})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestSignClusterState(t *testing.T) {
	spreadByZone := v1.TopologySpreadConstraint{
		MaxSkew:           1,
		TopologyKey:       v1.LabelTopologyZone,
		WhenUnsatisfiable: v1.ScheduleAnyway,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}
	withConstraint := func(p *v1.Pod) *v1.Pod {
		p.Spec.TopologySpreadConstraints = []v1.TopologySpreadConstraint{spreadByZone}
		return p
	}
	doNotScheduleDefaults := config.PodTopologySpreadArgs{
		DefaultingType: config.ListDefaulting,
		DefaultConstraints: []v1.TopologySpreadConstraint{
			{MaxSkew: 1, TopologyKey: v1.LabelTopologyZone, WhenUnsatisfiable: v1.DoNotSchedule},
		},
	}
	tests := []struct {
		name         string
		args         config.PodTopologySpreadArgs
		objs         []runtime.Object
		pod          *v1.Pod
		wantRefused  bool
		wantFragment bool
		equal        []*v1.Pod
		different    []*v1.Pod
	}{
		{
			name:         "system defaults, nothing selects the pod",
			args:         config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting},
			pod:          webPod("p1", "ns1"),
			wantFragment: true,
			equal:        []*v1.Pod{webPod("p2", "ns1")},
			different:    []*v1.Pod{withConstraint(webPod("p4", "ns1"))},
		},
		{
			name:         "system defaults, a Service selects the pod",
			args:         config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting},
			objs:         []runtime.Object{webService("ns1")},
			pod:          webPod("p1", "ns1"),
			wantFragment: true,
			equal:        []*v1.Pod{webPod("p2", "ns1")},
			different: []*v1.Pod{
				st.MakePod().Name("p4").Namespace("ns1").Label("app", "other").Obj(),
				withConstraint(webPod("p5", "ns1")),
			},
		},
		{
			name:      "explicit ScheduleAnyway constraint",
			args:      config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting},
			objs:      []runtime.Object{webService("ns1")},
			pod:       withConstraint(webPod("p1", "ns1")),
			equal:     []*v1.Pod{withConstraint(webPod("p2", "ns1"))},
			different: []*v1.Pod{webPod("p3", "ns1")},
		},
		{
			name:        "DoNotSchedule default constraints apply",
			args:        doNotScheduleDefaults,
			objs:        []runtime.Object{webService("ns1")},
			pod:         webPod("p1", "ns1"),
			wantRefused: true,
		},
		{
			name:         "DoNotSchedule default constraints, nothing selects the pod",
			args:         doNotScheduleDefaults,
			pod:          webPod("p1", "ns1"),
			wantFragment: true,
			equal:        []*v1.Pod{webPod("p2", "ns1")},
		},
		{
			name:  "no default constraints configured",
			args:  config.PodTopologySpreadArgs{DefaultingType: config.ListDefaulting},
			objs:  []runtime.Object{webService("ns1")},
			pod:   webPod("p1", "ns1"),
			equal: []*v1.Pod{st.MakePod().Name("p2").Namespace("ns1").Label("app", "other").Obj()},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			pl := plugintesting.SetupPluginWithInformers(ctx, t, podTopologySpreadFunc, &tt.args, cache.NewSnapshot(nil, batchTestNodes()), tt.objs)
			p := pl.(*PodTopologySpread)

			fragments, status := p.SignClusterState(ctx, tt.pod)
			if got := !status.IsSuccess(); got != tt.wantRefused {
				t.Fatalf("refused: got %v (%v), want %v", got, status, tt.wantRefused)
			}
			if tt.wantRefused {
				return
			}
			if got := len(fragments) > 0; got != tt.wantFragment {
				t.Errorf("fragment: got %v, want %v", fragments, tt.wantFragment)
			}
			want := fullSignature(ctx, t, p, tt.pod)
			if want == nil {
				t.Fatal("the first pod wasn't signed")
			}
			if again := fullSignature(ctx, t, p, tt.pod); !bytes.Equal(again, want) {
				t.Errorf("signing the same pod twice: %s, then %s", want, again)
			}
			for _, pod := range tt.equal {
				if got := fullSignature(ctx, t, p, pod); !bytes.Equal(got, want) {
					t.Errorf("pod %s/%s: got %s, want %s", pod.Namespace, pod.Name, got, want)
				}
			}
			for _, pod := range tt.different {
				if got := fullSignature(ctx, t, p, pod); bytes.Equal(got, want) {
					t.Errorf("pod %s/%s: signature %s must differ from the first pod's", pod.Namespace, pod.Name, got)
				}
			}
		})
	}
}

func TestNewBatchPreScoreExtension(t *testing.T) {
	spreadByZone := v1.TopologySpreadConstraint{
		MaxSkew:           1,
		TopologyKey:       v1.LabelTopologyZone,
		WhenUnsatisfiable: v1.ScheduleAnyway,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}
	tests := []struct {
		name          string
		args          config.PodTopologySpreadArgs
		objs          []runtime.Object
		pod           *v1.Pod
		wantExtension bool
	}{
		{
			name: "system defaults, nothing selects the pod",
			args: config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting},
			pod:  webPod("p1", "ns1"),
		},
		{
			name:          "system defaults, a Service selects the pod",
			args:          config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting},
			objs:          []runtime.Object{webService("ns1")},
			pod:           webPod("p1", "ns1"),
			wantExtension: true,
		},
		{
			name: "explicit ScheduleAnyway constraint",
			args: config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting},
			pod: func() *v1.Pod {
				p := webPod("p1", "ns1")
				p.Spec.TopologySpreadConstraints = []v1.TopologySpreadConstraint{spreadByZone}
				return p
			}(),
			wantExtension: true,
		},
		{
			name: "no default constraints configured",
			args: config.PodTopologySpreadArgs{DefaultingType: config.ListDefaulting},
			objs: []runtime.Object{webService("ns1")},
			pod:  webPod("p1", "ns1"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			existing := []*v1.Pod{st.MakePod().Name("e1").Namespace("ns1").Label("app", "web").Node("node-a").Obj()}
			pl := plugintesting.SetupPluginWithInformers(ctx, t, podTopologySpreadFunc, &tt.args, cache.NewSnapshot(existing, batchTestNodes()), tt.objs)
			p := pl.(*PodTopologySpread)

			ext, ok := p.NewBatchPreScoreExtension(ctx, scoreFirstPod(ctx, t, p, tt.pod), tt.pod)
			if !ok {
				t.Fatal("NewBatchPreScoreExtension refused the pod")
			}
			if got := ext != nil; got != tt.wantExtension {
				t.Errorf("extension: got %v, want %v", got, tt.wantExtension)
			}
		})
	}
}

func zoneCounts(s *preScoreState) map[string]int64 {
	out := map[string]int64{}
	for i, c := range s.Constraints {
		if c.TopologyKey != v1.LabelTopologyZone {
			continue
		}
		for zone, cnt := range s.TopologyValueToPodCounts[i] {
			out[zone] = *cnt
		}
	}
	return out
}

func TestSpreadPreScoreExtensionAddPod(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	existing := []*v1.Pod{st.MakePod().Name("e1").Namespace("ns1").Label("app", "web").Node("node-a").Obj()}
	args := config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting}
	pl := plugintesting.SetupPluginWithInformers(ctx, t, podTopologySpreadFunc, &args, cache.NewSnapshot(existing, batchTestNodes()), []runtime.Object{webService("ns1")})
	p := pl.(*PodTopologySpread)

	first := webPod("p1", "ns1")
	state := scoreFirstPod(ctx, t, p, first)
	ext, ok := p.NewBatchPreScoreExtension(ctx, state, first)
	if !ok {
		t.Fatal("NewBatchPreScoreExtension refused the pod")
	}
	e := ext.(*spreadPreScoreExtension)
	original, err := getPreScoreState(state)
	if err != nil {
		t.Fatal(err)
	}
	nodeA, _ := p.sharedLister.NodeInfos().Get("node-a")
	nodeB, _ := p.sharedLister.NodeInfos().Get("node-b")

	e.AddPod(ctx, first, nodeA)
	e.AddPod(ctx, webPod("p2", "ns1"), nodeB)
	// Not counted: another namespace, or labels the selector doesn't match.
	e.AddPod(ctx, webPod("p3", "ns2"), nodeB)
	e.AddPod(ctx, st.MakePod().Name("p4").Namespace("ns1").Label("app", "other").Obj(), nodeB)

	want := map[string]int64{"zone1": 2, "zone2": 1}
	if got := zoneCounts(e.state); !mapsEqual(got, want) {
		t.Errorf("updated counts: got %v, want %v", got, want)
	}
	if got, want := zoneCounts(original), map[string]int64{"zone1": 1, "zone2": 0}; !mapsEqual(got, want) {
		t.Errorf("the first pod's PreScore state changed: got %v, want %v", got, want)
	}

	// Score reads the updated counts: zone1 now has more matching pods, so node-a scores higher
	// (worse) than node-b.
	scoreState := framework.NewCycleState()
	e.WritePreScoreState(scoreState)
	a, sa := p.Score(ctx, scoreState, first, nodeA)
	b, sb := p.Score(ctx, scoreState, first, nodeB)
	if !sa.IsSuccess() || !sb.IsSuccess() {
		t.Fatalf("Score: %v, %v", sa, sb)
	}
	if a <= b {
		t.Errorf("raw scores: node-a %d, node-b %d; want node-a > node-b", a, b)
	}
}

// TestSpreadPreScoreExtensionMatchesPreScore places pods through AddPod and checks that the
// resulting counts, and the scores computed from them, equal what a fresh PreScore produces on a
// snapshot that already contains those pods.
func TestSpreadPreScoreExtensionMatchesPreScore(t *testing.T) {
	nodes := []*v1.Node{
		st.MakeNode().Name("node-a").Label(v1.LabelHostname, "node-a").Label(v1.LabelTopologyZone, "zone1").Obj(),
		st.MakeNode().Name("node-b").Label(v1.LabelHostname, "node-b").Label(v1.LabelTopologyZone, "zone1").Obj(),
		st.MakeNode().Name("node-c").Label(v1.LabelHostname, "node-c").Label(v1.LabelTopologyZone, "zone2").Obj(),
		// No zone label: system-default spreading still counts it for hostname spreading only.
		st.MakeNode().Name("node-d").Label(v1.LabelHostname, "node-d").Obj(),
	}
	spreadByZone := v1.TopologySpreadConstraint{
		MaxSkew:           1,
		TopologyKey:       v1.LabelTopologyZone,
		WhenUnsatisfiable: v1.ScheduleAnyway,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}
	explicitPod := func(name string) *v1.Pod {
		p := webPod(name, "ns1")
		p.Spec.TopologySpreadConstraints = []v1.TopologySpreadConstraint{spreadByZone}
		return p
	}
	defaultPod := func(name string) *v1.Pod { return webPod(name, "ns1") }

	tests := []struct {
		name   string
		objs   []runtime.Object
		newPod func(name string) *v1.Pod
	}{
		{
			name:   "default constraints, a Service selects the pods",
			objs:   []runtime.Object{webService("ns1")},
			newPod: defaultPod,
		},
		{
			name:   "explicit ScheduleAnyway constraint",
			newPod: explicitPod,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			args := config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting}
			existing := []*v1.Pod{
				st.MakePod().Name("e1").Namespace("ns1").Label("app", "web").Node("node-a").Obj(),
				st.MakePod().Name("e2").Namespace("ns1").Label("app", "web").Node("node-c").Obj(),
			}
			setup := func(pods []*v1.Pod) *PodTopologySpread {
				pl := plugintesting.SetupPluginWithInformers(ctx, t, podTopologySpreadFunc, &args, cache.NewSnapshot(pods, nodes), tt.objs)
				return pl.(*PodTopologySpread)
			}

			first := tt.newPod("p0")
			before := setup(existing)
			ext, ok := before.NewBatchPreScoreExtension(ctx, scoreFirstPod(ctx, t, before, first), first)
			if !ok {
				t.Fatal("NewBatchPreScoreExtension refused the pod")
			}
			e := ext.(*spreadPreScoreExtension)

			placements := []struct {
				pod  *v1.Pod
				node string
			}{
				{first, "node-a"},
				{tt.newPod("p1"), "node-b"},
				{tt.newPod("p2"), "node-b"},
				{tt.newPod("p3"), "node-d"},
				// Not matched by the selector: placed, but never counted.
				{st.MakePod().Name("other").Namespace("ns1").Label("app", "other").Obj(), "node-c"},
			}
			initialCounts := podCounts(e.state)
			after := existing
			for _, pl := range placements {
				nodeInfo, err := before.sharedLister.NodeInfos().Get(pl.node)
				if err != nil {
					t.Fatal(err)
				}
				e.AddPod(ctx, pl.pod, nodeInfo)
				placed := pl.pod.DeepCopy()
				placed.Spec.NodeName = pl.node
				after = append(after, placed)
			}

			if cmp.Equal(initialCounts, podCounts(e.state)) {
				t.Fatal("placements didn't change the counts; the comparison below would be vacuous")
			}

			fresh := setup(after)
			next := tt.newPod("next")
			freshState := scoreFirstPod(ctx, t, fresh, next)
			want, err := getPreScoreState(freshState)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(podCounts(want), podCounts(e.state)); diff != "" {
				t.Errorf("counts (-fresh PreScore, +AddPod):\n%s", diff)
			}
			if !want.IgnoredNodes.Equal(e.state.IgnoredNodes) {
				t.Errorf("ignored nodes: fresh PreScore %v, AddPod %v", want.IgnoredNodes, e.state.IgnoredNodes)
			}

			updatedState := framework.NewCycleState()
			e.WritePreScoreState(updatedState)
			nodeInfos, err := fresh.sharedLister.NodeInfos().List()
			if err != nil {
				t.Fatal(err)
			}
			scores := func(state fwk.CycleState) fwk.NodeScoreList {
				var list fwk.NodeScoreList
				for _, ni := range nodeInfos {
					s, status := fresh.Score(ctx, state, next, ni)
					if !status.IsSuccess() {
						t.Fatalf("Score on %s: %v", ni.Node().Name, status)
					}
					list = append(list, fwk.NodeScore{Name: ni.Node().Name, Score: s})
				}
				if status := fresh.NormalizeScore(ctx, state, next, list); !status.IsSuccess() {
					t.Fatalf("NormalizeScore: %v", status)
				}
				return list
			}
			if diff := cmp.Diff(scores(freshState), scores(updatedState)); diff != "" {
				t.Errorf("normalized scores (-fresh PreScore, +AddPod):\n%s", diff)
			}
		})
	}
}

// TestSignClusterStateSeesServiceChanges checks that later pods are signed against the Services
// that exist when they are scheduled, not when the batch started, and that a batch isn't started
// from counts built for a different selector than the one signed.
func TestSignClusterStateSeesServiceChanges(t *testing.T) {
	tests := []struct {
		name          string
		objs          []runtime.Object
		servicesLater []*v1.Service
		// wantRefused: the first pod's PreScore counts were built for the old selector.
		wantRefused bool
	}{
		{
			name:          "a Service created during the batch selects the pods",
			servicesLater: []*v1.Service{webService("ns1")},
		},
		{
			name:        "the Service selecting the pods is deleted during the batch",
			objs:        []runtime.Object{webService("ns1")},
			wantRefused: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			args := config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting}
			pl := plugintesting.SetupPluginWithInformers(ctx, t, podTopologySpreadFunc, &args, cache.NewSnapshot(nil, batchTestNodes()), tt.objs)
			p := pl.(*PodTopologySpread)

			first := webPod("p1", "ns1")
			state := scoreFirstPod(ctx, t, p, first)
			before := fullSignature(ctx, t, p, first)
			if got := fullSignature(ctx, t, p, webPod("p2", "ns1")); !bytes.Equal(got, before) {
				t.Fatalf("before the Services change: got %s, want %s", got, before)
			}

			indexer := k8scache.NewIndexer(k8scache.MetaNamespaceKeyFunc, k8scache.Indexers{k8scache.NamespaceIndex: k8scache.MetaNamespaceIndexFunc})
			for _, svc := range tt.servicesLater {
				if err := indexer.Add(svc); err != nil {
					t.Fatal(err)
				}
			}
			p.services = corelisters.NewServiceLister(indexer)
			if got := fullSignature(ctx, t, p, webPod("p3", "ns1")); bytes.Equal(got, before) {
				t.Error("want a different signature after the Services change")
			}
			if _, ok := p.NewBatchPreScoreExtension(ctx, state, first); ok == tt.wantRefused {
				t.Errorf("batch start refused: got %v, want %v", !ok, tt.wantRefused)
			}
		})
	}
}

// podCounts flattens the per-constraint domain counts for comparison.
func podCounts(s *preScoreState) []map[string]int64 {
	out := make([]map[string]int64, len(s.TopologyValueToPodCounts))
	for i, m := range s.TopologyValueToPodCounts {
		out[i] = make(map[string]int64, len(m))
		for k, v := range m {
			out[i][k] = *v
		}
	}
	return out
}

func mapsEqual(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
