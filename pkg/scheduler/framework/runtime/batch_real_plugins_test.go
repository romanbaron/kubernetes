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

package runtime

import (
	"bytes"
	"context"
	"maps"
	"sync/atomic"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
)

type countingNodeAffinity struct {
	*nodeaffinity.NodeAffinity
	scoreCalls *atomic.Int32
}

func (pl *countingNodeAffinity) Score(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) (int64, *fwk.Status) {
	pl.scoreCalls.Add(1)
	return pl.NodeAffinity.Score(ctx, state, pod, nodeInfo)
}

type countingFit struct {
	*noderesources.Fit
	scoreCalls *atomic.Int32
}

func (pl *countingFit) Score(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) (int64, *fwk.Status) {
	pl.scoreCalls.Add(1)
	return pl.Fit.Score(ctx, state, pod, nodeInfo)
}

// newRealPluginsBatchFramework builds a profile of in-tree plugins: NodeAffinity, whose
// NormalizeScore scales by the highest raw score, NodeResourcesFit with LeastAllocated, which has
// no NormalizeScore, and NodePorts, which only filters. Both score plugins have weight 1.
func newRealPluginsBatchFramework(ctx context.Context, scoreCalls *atomic.Int32) (*frameworkImpl, *sharedLister, error) {
	r := Registry{
		queueSortPlugin: newQueueSortPlugin,
		bindPlugin:      newBindPlugin,
		names.NodeAffinity: func(ctx context.Context, _ runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
			pl, err := nodeaffinity.New(ctx, &config.NodeAffinityArgs{}, h, feature.Features{})
			if err != nil {
				return nil, err
			}
			return &countingNodeAffinity{NodeAffinity: pl.(*nodeaffinity.NodeAffinity), scoreCalls: scoreCalls}, nil
		},
		names.NodeResourcesFit: func(ctx context.Context, _ runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
			args := &config.NodeResourcesFitArgs{
				ScoringStrategy: &config.ScoringStrategy{
					Type:      config.LeastAllocated,
					Resources: []config.ResourceSpec{{Name: string(v1.ResourceCPU), Weight: 1}, {Name: string(v1.ResourceMemory), Weight: 1}},
				},
			}
			pl, err := noderesources.NewFit(ctx, args, h, feature.Features{})
			if err != nil {
				return nil, err
			}
			return &countingFit{Fit: pl.(*noderesources.Fit), scoreCalls: scoreCalls}, nil
		},
		names.NodePorts: func(ctx context.Context, _ runtime.Object, h fwk.Handle) (fwk.Plugin, error) {
			return nodeports.New(ctx, nil, h, feature.Features{})
		},
	}
	plugins := &config.Plugins{
		QueueSort: config.PluginSet{Enabled: []config.Plugin{{Name: queueSortPlugin}}},
		Bind:      config.PluginSet{Enabled: []config.Plugin{{Name: bindPlugin}}},
		PreFilter: config.PluginSet{Enabled: []config.Plugin{{Name: names.NodeAffinity}, {Name: names.NodeResourcesFit}, {Name: names.NodePorts}}},
		Filter:    config.PluginSet{Enabled: []config.Plugin{{Name: names.NodeAffinity}, {Name: names.NodeResourcesFit}, {Name: names.NodePorts}}},
		PreScore:  config.PluginSet{Enabled: []config.Plugin{{Name: names.NodeAffinity}, {Name: names.NodeResourcesFit}}},
		Score:     config.PluginSet{Enabled: []config.Plugin{{Name: names.NodeAffinity, Weight: 1}, {Name: names.NodeResourcesFit, Weight: 1}}},
	}
	lister := &sharedLister{}
	f, err := NewFramework(ctx, r, &config.KubeSchedulerProfile{Plugins: plugins}, WithSnapshotSharedLister(lister))
	if err != nil {
		return nil, nil, err
	}
	return f.(*frameworkImpl), lister, nil
}

func realPluginsNode(name, rank, size string, pods ...*v1.Pod) fwk.NodeInfo {
	ni := framework.NewNodeInfo(pods...)
	ni.SetNode(&v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"rank": rank}},
		Status: v1.NodeStatus{Allocatable: v1.ResourceList{
			v1.ResourceCPU:    resource.MustParse(size),
			v1.ResourceMemory: resource.MustParse(size + "Gi"),
			v1.ResourcePods:   resource.MustParse("110"),
		}},
	})
	return ni
}

// realPluginsPod prefers nodes with rank high, mid and low with weights 100, 40 and 20, requests
// 1 CPU and 1Gi of memory, and takes host port 8080, so no two of these pods fit on one node.
func realPluginsPod(name string) *v1.Pod {
	term := func(rank string, weight int32) v1.PreferredSchedulingTerm {
		return v1.PreferredSchedulingTerm{
			Weight: weight,
			Preference: v1.NodeSelectorTerm{MatchExpressions: []v1.NodeSelectorRequirement{
				{Key: "rank", Operator: v1.NodeSelectorOpIn, Values: []string{rank}},
			}},
		}
	}
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name)},
		Spec: v1.PodSpec{
			Affinity: &v1.Affinity{NodeAffinity: &v1.NodeAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []v1.PreferredSchedulingTerm{
					term("high", 100), term("mid", 40), term("low", 20),
				},
			}},
			Containers: []v1.Container{{
				Name:  "c",
				Ports: []v1.ContainerPort{{ContainerPort: 8080, HostPort: 8080, Protocol: v1.ProtocolTCP}},
				Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
					v1.ResourceCPU:    resource.MustParse("1"),
					v1.ResourceMemory: resource.MustParse("1Gi"),
				}},
			}},
		},
	}
}

// newRealPluginsAttempt starts a scheduling attempt for pod the way the scheduler does before it
// asks for a hint: with a cluster-state memo and PreFilter run.
func newRealPluginsAttempt(ctx context.Context, t *testing.T, f *frameworkImpl, pod *v1.Pod) fwk.CycleState {
	t.Helper()
	state := framework.NewCycleState()
	framework.InstallClusterStateMemo(state, func(ctx context.Context) (fwk.PodSignature, framework.ClusterStateFragments) {
		return f.SignPodWithClusterState(ctx, pod)
	})
	if _, status, _ := f.RunPreFilterPlugins(ctx, state, pod); !status.IsSuccess() {
		t.Fatalf("PreFilter for %s: %v", pod.Name, status)
	}
	return state
}

// scheduleWithoutBatch runs Filter, PreScore and Score for pod on every node in state's attempt
// and returns the best node, the scores of the other feasible nodes and the nodes' totals.
func scheduleWithoutBatch(ctx context.Context, t *testing.T, f *frameworkImpl, state fwk.CycleState, pod *v1.Pod, nodes []fwk.NodeInfo) (string, framework.SortedScoredNodes, map[string]int64) {
	t.Helper()
	var feasible []fwk.NodeInfo
	for _, n := range nodes {
		status := f.RunFilterPlugins(ctx, state, pod, n)
		if status.IsSuccess() {
			feasible = append(feasible, n)
		} else if !status.IsRejected() {
			t.Fatalf("Filter for %s on %s: %v", pod.Name, n.Node().Name, status)
		}
	}
	if status := f.RunPreScorePlugins(ctx, state, pod, feasible); !status.IsSuccess() {
		t.Fatalf("PreScore for %s: %v", pod.Name, status)
	}
	scores, status := f.RunScorePlugins(ctx, state, pod, feasible)
	if !status.IsSuccess() {
		t.Fatalf("Score for %s: %v", pod.Name, status)
	}
	totals := map[string]int64{}
	for _, s := range scores {
		totals[s.Name] = s.TotalScore
	}
	sorted := framework.NewSortedScoredNodes(scores)
	return sorted.Pop().Name, sorted, totals
}

// TestBatchRealPluginsRankReversalAfterDroppedNode schedules two pods with the same signature on
// three nodes with in-tree plugins. The first pod takes node-a, which holds the highest
// NodeAffinity raw score, and its host port makes node-a infeasible for the second pod. Normalized
// with node-a, node-c leads node-b (20+87 against 40+50). Normalized over node-b and node-c only,
// as the second pod's own scheduling cycle does, node-b leads (100+50 against 50+87). The batch
// hint for the second pod must match the unbatched placement without running Score again.
func TestBatchRealPluginsRankReversalAfterDroppedNode(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	var scoreCalls atomic.Int32
	f, lister, err := newRealPluginsBatchFramework(ctx, &scoreCalls)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	pod1, pod2 := realPluginsPod("pod1"), realPluginsPod("pod2")
	sig1, sig2 := f.SignPod(ctx, pod1), f.SignPod(ctx, pod2)
	if sig1 == nil || !bytes.Equal(sig1, sig2) {
		t.Fatalf("pods must have equal, non-nil signatures, got %q and %q", sig1, sig2)
	}

	emptyNodes := func() []fwk.NodeInfo {
		return []fwk.NodeInfo{realPluginsNode("node-a", "high", "2"), realPluginsNode("node-b", "mid", "2"), realPluginsNode("node-c", "low", "8")}
	}
	nodes := emptyNodes()
	lister.nodes = nodes
	state1 := newRealPluginsAttempt(ctx, t, f, pod1)
	chosen, others, totals := scheduleWithoutBatch(ctx, t, f, state1, pod1, nodes)
	wantTotals := map[string]int64{"node-a": 150, "node-b": 90, "node-c": 107}
	if chosen != "node-a" || !maps.Equal(totals, wantTotals) {
		t.Fatalf("first pod: chose %s with totals %v, want node-a with %v", chosen, totals, wantTotals)
	}
	batch := newOpportunisticBatch(f, false, time.Minute)
	batch.StoreScheduleResults(ctx, pod1, state1, sig1, "", chosen, others, 1)
	if batch.state == nil {
		t.Fatal("no batch was started")
	}

	// pod1 is bound to node-a.
	placed := emptyNodes()
	placed[0] = realPluginsNode("node-a", "high", "2", pod1)

	lister.nodes = placed
	want, _, totals := scheduleWithoutBatch(ctx, t, f, newRealPluginsAttempt(ctx, t, f, pod2), pod2, placed)
	wantTotals = map[string]int64{"node-b": 150, "node-c": 137}
	if want != "node-b" || !maps.Equal(totals, wantTotals) {
		t.Fatalf("second pod without batch: chose %s with totals %v, want node-b with %v", want, totals, wantTotals)
	}

	state2 := newRealPluginsAttempt(ctx, t, f, pod2)
	scoreCallsBefore := scoreCalls.Load()
	hint := batch.GetNodeHint(ctx, pod2, sig2, state2, 2)
	if hint != want {
		t.Errorf("second pod's batch hint: got %q, want %q as scheduling without the batch chose", hint, want)
	}
	if got := scoreCalls.Load() - scoreCallsBefore; got != 0 {
		t.Errorf("Score ran %d times for the hint, want 0", got)
	}
	if hint != "" {
		if status := f.RunFilterPlugins(ctx, state2, pod2, mustGetNode(t, placed, hint)); !status.IsSuccess() {
			t.Errorf("hinted node %s doesn't fit the second pod: %v", hint, status)
		}
	}
}

func mustGetNode(t *testing.T, nodes []fwk.NodeInfo, name string) fwk.NodeInfo {
	t.Helper()
	ni, err := nodeInfoLister(nodes).Get(name)
	if err != nil {
		t.Fatal(err)
	}
	return ni
}
