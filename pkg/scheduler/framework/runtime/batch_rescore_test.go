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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	plfeature "k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/podtopologyspread"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
)

// clusterStateHandle injects cluster-state sign plugins without registering them in the profile.
type clusterStateHandle struct {
	batchHandle
	plugins []*fakeClusterStatePlugin
}

func (h clusterStateHandle) SignPodWithClusterState(ctx context.Context, pod *v1.Pod) (fwk.PodSignature, framework.ClusterStateFragments) {
	plugins := make([]fwk.ClusterStateSignPlugin, len(h.plugins))
	for i, pl := range h.plugins {
		plugins[i] = pl
	}
	return framework.SignPodWithClusterState(ctx, plugins, pod)
}

func (h clusterStateHandle) HasClusterStateSignPlugins() bool { return len(h.plugins) > 0 }

// fakeClusterStatePlugin signs value as its cluster state; tests change value to change the
// cluster state between pods.
type fakeClusterStatePlugin struct {
	name       string
	value      string
	refuseSign bool
	signCalls  int
	// afterSign, if set, runs after every signing, to change the cluster state mid-attempt.
	afterSign func()
}

func (pl *fakeClusterStatePlugin) Name() string { return pl.name }

func (pl *fakeClusterStatePlugin) SignPod(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return nil, nil
}

func (pl *fakeClusterStatePlugin) SignPodWithClusterState(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	pl.signCalls++
	if pl.afterSign != nil {
		defer pl.afterSign()
	}
	if pl.refuseSign {
		return nil, fwk.NewStatus(fwk.Unschedulable, "refused")
	}
	return []fwk.SignFragment{{Key: pl.name, Value: pl.value}}, nil
}

// attemptState returns a CycleState for a scheduling attempt of pod, with the cluster-state memo
// installed the way the scheduling algorithm installs it.
func attemptState(h interface {
	SignPodWithClusterState(context.Context, *v1.Pod) (fwk.PodSignature, framework.ClusterStateFragments)
}, pod *v1.Pod) fwk.CycleState {
	state := framework.NewCycleState()
	framework.InstallClusterStateMemo(state, func(ctx context.Context) (fwk.PodSignature, framework.ClusterStateFragments) {
		return h.SignPodWithClusterState(ctx, pod)
	})
	return state
}

const extScoreName = "extScore"

const extStateKey fwk.StateKey = extScoreName + "/penalty"

// extState is extScorePlugin's PreScore state: a raw score penalty per node.
type extState struct {
	penalty map[string]int64
}

func (s *extState) Clone() fwk.StateData {
	c := &extState{penalty: make(map[string]int64, len(s.penalty))}
	for k, v := range s.penalty {
		c.penalty[k] = v
	}
	return c
}

// extScorePlugin is a score plugin with PreScoreExtensions, like PodTopologySpread: placing a pod
// penalizes the placed node and, unless hostnameOnly, every other node in its zone. Score and
// NormalizeScore fail without its PreScore state, so routing them to a state without it is caught.
type extScorePlugin struct {
	zones        map[string]string
	hostnameOnly bool
	// initial is the penalty PreScore starts from.
	initial map[string]int64
	// minMax normalizes over the candidates, so normalized scores depend on which nodes are left.
	minMax       bool
	skipPreScore bool
	addPodStatus *fwk.Status
	// scoreStatus and normalizeStatus, if set, are returned by Score and NormalizeScore.
	scoreStatus     *fwk.Status
	normalizeStatus *fwk.Status
	// onScore, if set, runs at the start of every Score call.
	onScore        func()
	mu             sync.Mutex
	preScoreCalls  int
	scoredNodes    []string
	placed         []string
	normalizeCalls int
}

var (
	_ framework.PreScoreExtensionsProvider = &extScorePlugin{}
	_ fwk.ScorePlugin                      = &extScorePlugin{}
	_ fwk.FilterPlugin                     = &extScorePlugin{}
)

func (pl *extScorePlugin) Name() string { return extScoreName }

func (pl *extScorePlugin) SignPod(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return nil, nil
}

func (pl *extScorePlugin) Filter(context.Context, fwk.CycleState, *v1.Pod, fwk.NodeInfo) *fwk.Status {
	return nil
}

func (pl *extScorePlugin) PreScore(_ context.Context, state fwk.CycleState, _ *v1.Pod, _ []fwk.NodeInfo) *fwk.Status {
	pl.mu.Lock()
	defer pl.mu.Unlock()
	pl.preScoreCalls++
	if pl.skipPreScore {
		return fwk.NewStatus(fwk.Skip)
	}
	s := &extState{penalty: map[string]int64{}}
	for k, v := range pl.initial {
		s.penalty[k] = v
	}
	state.Write(extStateKey, s)
	return nil
}

func readExtState(state fwk.CycleState) (*extState, *fwk.Status) {
	c, err := state.Read(extStateKey)
	if err != nil {
		return nil, fwk.AsStatus(fmt.Errorf("reading %q: %w", extStateKey, err))
	}
	return c.(*extState), nil
}

func (pl *extScorePlugin) Score(_ context.Context, state fwk.CycleState, _ *v1.Pod, nodeInfo fwk.NodeInfo) (int64, *fwk.Status) {
	if pl.onScore != nil {
		pl.onScore()
	}
	pl.mu.Lock()
	pl.scoredNodes = append(pl.scoredNodes, nodeInfo.Node().Name)
	pl.mu.Unlock()
	if pl.scoreStatus != nil {
		return 0, pl.scoreStatus
	}
	s, status := readExtState(state)
	if status != nil {
		return 0, status
	}
	return s.penalty[nodeInfo.Node().Name], nil
}

func (pl *extScorePlugin) ScoreExtensions() fwk.ScoreExtensions { return pl }

func (pl *extScorePlugin) NormalizeScore(_ context.Context, state fwk.CycleState, _ *v1.Pod, scores fwk.NodeScoreList) *fwk.Status {
	pl.mu.Lock()
	pl.normalizeCalls++
	pl.mu.Unlock()
	if pl.normalizeStatus != nil {
		return pl.normalizeStatus
	}
	if _, status := readExtState(state); status != nil {
		return status
	}
	if !pl.minMax {
		for i := range scores {
			scores[i].Score = max(0, fwk.MaxNodeScore-scores[i].Score)
		}
		return nil
	}
	lo, hi := int64(math.MaxInt64), int64(math.MinInt64)
	for _, s := range scores {
		lo, hi = min(lo, s.Score), max(hi, s.Score)
	}
	for i := range scores {
		if hi == lo {
			scores[i].Score = fwk.MaxNodeScore
			continue
		}
		scores[i].Score = fwk.MaxNodeScore * (hi - scores[i].Score) / (hi - lo)
	}
	return nil
}

func (pl *extScorePlugin) PreScoreExtensions() framework.PreScoreExtensions {
	return extScoreExtensions{pl}
}

type extScoreExtensions struct {
	pl *extScorePlugin
}

func (e extScoreExtensions) AddPod(_ context.Context, state fwk.CycleState, placed *v1.Pod, nodeInfo fwk.NodeInfo) (bool, *fwk.Status) {
	pl := e.pl
	node := nodeInfo.Node().Name
	pl.placed = append(pl.placed, placed.Name+"@"+node)
	if pl.addPodStatus != nil {
		return false, pl.addPodStatus
	}
	s, status := readExtState(state)
	if status != nil {
		return false, status
	}
	if pl.hostnameOnly {
		s.penalty[node] += 10
		return false, nil
	}
	for n, zone := range pl.zones {
		if zone == pl.zones[node] {
			s.penalty[n] += 10
		}
	}
	return true, nil
}

// newExtBatchTestFramework registers ext with weight 1 and, if not nil, other, which has no
// PreScoreExtensions, with weight 2.
// extScorePlugin implements fwk.SignPlugin, but batchTest doesn't, so signatures are disabled;
// the tests pass signatures to the batch directly.
// extPoints lists the extension points ext is enabled at; nil means PreScore and Score.
func newExtBatchTestFramework(ctx context.Context, ext *extScorePlugin, other *configurableScorePlugin, extPoints ...string) (*frameworkImpl, *sharedLister, error) {
	r := Registry{
		"batchTest":     newBatchTestPlugin,
		queueSortPlugin: newQueueSortPlugin,
		bindPlugin:      newBindPlugin,
		extScoreName:    func(context.Context, runtime.Object, fwk.Handle) (fwk.Plugin, error) { return ext, nil },
	}
	plugins := &config.Plugins{}
	plugins.QueueSort.Enabled = []config.Plugin{{Name: queueSortPlugin}}
	plugins.Bind.Enabled = []config.Plugin{{Name: bindPlugin}}
	// batchTest lets blockingPod block its node for later pods.
	plugins.Filter.Enabled = []config.Plugin{{Name: "batchTest"}}
	if extPoints == nil {
		extPoints = []string{"PreScore", "Score"}
	}
	for _, point := range extPoints {
		switch point {
		case "Filter":
			plugins.Filter.Enabled = append(plugins.Filter.Enabled, config.Plugin{Name: extScoreName})
		case "PreScore":
			plugins.PreScore.Enabled = append(plugins.PreScore.Enabled, config.Plugin{Name: extScoreName})
		case "Score":
			plugins.Score.Enabled = append(plugins.Score.Enabled, config.Plugin{Name: extScoreName, Weight: 1})
		default:
			return nil, nil, fmt.Errorf("unsupported extension point %q", point)
		}
	}
	if other != nil {
		r["configurableScore"] = func(context.Context, runtime.Object, fwk.Handle) (fwk.Plugin, error) { return other, nil }
		plugins.PreScore.Enabled = append(plugins.PreScore.Enabled, config.Plugin{Name: "configurableScore"})
		plugins.Score.Enabled = append(plugins.Score.Enabled, config.Plugin{Name: "configurableScore", Weight: 2})
	}
	lister := &sharedLister{nodes: nodeInfoLister{}}
	f, err := NewFramework(ctx, r, &config.KubeSchedulerProfile{Plugins: plugins}, WithSnapshotSharedLister(lister))
	if err != nil {
		return nil, nil, err
	}
	return f.(*frameworkImpl), lister, nil
}

func testNodeInfo(name string, pods ...*v1.Pod) fwk.NodeInfo {
	ni := framework.NewNodeInfo(pods...)
	ni.SetNode(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)}})
	return ni
}

func blockingPod(name string) *v1.Pod {
	return &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(blockingPodID(name))}}
}

func nonBlockingPod(name string) *v1.Pod {
	return &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(nonBlockingPodID(name))}}
}

// pluginScore is a plugin's raw and normalized score on a cached node.
type pluginScore struct {
	plugin      string
	raw, scored int64
}

// cachedNode builds a cached node's scores as a full scoring cycle leaves them, with weight 1.
func cachedNode(name string, scores ...pluginScore) fwk.NodePluginScores {
	ns := fwk.NodePluginScores{Name: name}
	for _, s := range scores {
		ns.RawScores = append(ns.RawScores, fwk.PluginScore{Name: s.plugin, Score: s.raw})
		ns.Scores = append(ns.Scores, fwk.PluginScore{Name: s.plugin, Score: s.scored})
		ns.TotalScore += s.scored
	}
	return ns
}

func scoredNode(name string, score int64) fwk.NodePluginScores {
	return fwk.NodePluginScores{
		Name:       name,
		RawScores:  []fwk.PluginScore{{Name: "configurableScore", Score: score}},
		Scores:     []fwk.PluginScore{{Name: "configurableScore", Score: score}},
		TotalScore: score,
	}
}

// TestBatchCreationClusterState covers what the batch does when the first pod's cluster state
// can't be signed, or its attempt has no cluster-state memo.
func TestBatchCreationClusterState(t *testing.T) {
	tests := []struct {
		name       string
		refuseSign bool
		noMemo     bool
		wantBatch  bool
		wantStore  map[string]int
	}{
		{
			name:      "cluster state signed",
			wantBatch: true,
			wantStore: map[string]int{metrics.StoreResultStored: 1},
		},
		{
			name:       "cluster state of the first pod not signable",
			refuseSign: true,
			wantStore:  map[string]int{metrics.StoreResultBatchRefused: 1},
		},
		{
			// Signing the listers now could disagree with what the pod's PreScore read.
			name:      "no cluster-state memo for the first pod's attempt",
			noMemo:    true,
			wantStore: map[string]int{metrics.StoreResultBatchRefused: 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			testFwk, _, err := newBatchTestFramework(ctx, nil, nil)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			pl := &fakeClusterStatePlugin{name: "fake", refuseSign: tt.refuseSign}
			h := clusterStateHandle{testFwk.(batchHandle), []*fakeClusterStatePlugin{pl}}
			batch := newOpportunisticBatch(h, false, time.Minute)

			resetBatchMetrics()
			pod1 := blockingPod("pod1")
			state := attemptState(h, pod1)
			if tt.noMemo {
				state = framework.NewCycleState()
			}
			batch.StoreScheduleResults(ctx, pod1, state, fwk.PodSignature("sig"), "", "n1", newTestNodes([]string{"n2"}), 1)

			if got := batch.state != nil; got != tt.wantBatch {
				t.Errorf("batch created: got %v, want %v", got, tt.wantBatch)
			}
			assertStoreResults(t, testFwk.ProfileName(), tt.wantStore)
			if tt.noMemo && pl.signCalls != 0 {
				t.Errorf("signed the listers %d times without a memo, want 0", pl.signCalls)
			}
		})
	}
}

func TestBatchClusterStateSignature(t *testing.T) {
	tests := []struct {
		name string
		// laterValue is the cluster state signed for the second pod; the first pod signs "a".
		laterValue string
		refuseSign bool
		// noMemo: the second pod's attempt has no cluster-state memo.
		noMemo    bool
		wantHint  string
		wantFlush map[string]int
	}{
		{
			name:       "equal cluster-state signature gets the hint",
			laterValue: "a",
			wantHint:   "n2",
		},
		{
			name:       "different cluster-state signature flushes the batch",
			laterValue: "b",
			wantFlush:  map[string]int{metrics.BatchFlushClusterStateMismatch: 1},
		},
		{
			name:       "unsignable cluster state flushes the batch",
			laterValue: "a",
			refuseSign: true,
			wantFlush:  map[string]int{metrics.BatchFlushClusterStateMismatch: 1},
		},
		{
			name:       "no cluster-state memo for the attempt flushes the batch",
			laterValue: "a",
			noMemo:     true,
			wantFlush:  map[string]int{metrics.BatchFlushClusterStateMismatch: 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			testFwk, lister, err := newBatchTestFramework(ctx, nil, nil)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			pl := &fakeClusterStatePlugin{name: "fake", value: "a"}
			h := clusterStateHandle{testFwk.(batchHandle), []*fakeClusterStatePlugin{pl}}
			batch := newOpportunisticBatch(h, false, time.Minute)

			pod1 := blockingPod("pod1")
			sig := fwk.PodSignature("sig")
			batch.StoreScheduleResults(ctx, pod1, attemptState(h, pod1), sig, "", "n1", newTestNodes([]string{"n2"}), 1)
			// pod1 blocks n1 for pod2, so the hint comes straight from the cached list.
			lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2")}
			pl.value = tt.laterValue
			pl.refuseSign = tt.refuseSign

			resetBatchMetrics()
			pod2 := blockingPod("pod2")
			state2 := attemptState(h, pod2)
			if tt.noMemo {
				state2 = framework.NewCycleState()
			}
			signCalls := pl.signCalls
			hint := batch.GetNodeHint(ctx, pod2, sig, state2, 2)
			if tt.noMemo && pl.signCalls != signCalls {
				t.Errorf("signed the listers %d times without a memo, want 0", pl.signCalls-signCalls)
			}
			if hint != tt.wantHint {
				t.Errorf("hint: got %q, want %q", hint, tt.wantHint)
			}
			var wantAttempts map[string]int
			if hint == "" {
				wantAttempts = map[string]int{metrics.BatchAttemptNoHint: 1}
			}
			assertBatchCounters(t, testFwk.ProfileName(), wantAttempts, tt.wantFlush, 0)
		})
	}
}

func TestPreScoreExtensionsRegistration(t *testing.T) {
	tests := []struct {
		name           string
		extPoints      []string
		wantRegistered bool
	}{
		{name: "PreScore and Score", extPoints: []string{"PreScore", "Score"}, wantRegistered: true},
		{name: "Filter only", extPoints: []string{"Filter"}},
		{name: "Filter and PreScore, no Score", extPoints: []string{"Filter", "PreScore"}},
		{name: "Score only", extPoints: []string{"Score"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			f, _, err := newExtBatchTestFramework(ctx, &extScorePlugin{}, nil, tt.extPoints...)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			var got []string
			for _, pl := range f.PreScoreExtensionPlugins() {
				got = append(got, pl.Name())
			}
			var want []string
			if tt.wantRegistered {
				want = []string{extScoreName}
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("registered PreScoreExtensions plugins (-want,+got):\n%s", diff)
			}
		})
	}
}

// TestBatchPreScoreExtensions runs a batch with a PreScoreExtensions plugin (extScore) and a plugin
// without (configurableScore). n1 and n2 share a zone. The first pod lands on n1; the batch caches
// n2 ahead of n3. A placement that penalizes the whole zone (rescoreOtherNodes) puts n3 ahead; one
// that penalizes only n1 leaves n2 ahead without rescoring the cached nodes.
func TestBatchPreScoreExtensions(t *testing.T) {
	tests := []struct {
		name         string
		hostnameOnly bool
		dropPrevPod  bool
		// prevNodeFeasible uses pods that don't block their node, so the previous node is
		// rescored instead of rejected.
		prevNodeFeasible bool
		// podGroupCycle schedules the second pod in the same cycle, as in a PodGroup cycle.
		podGroupCycle bool
		wantHint      string
		// wantScored are the nodes extScore scored while providing the hint.
		wantScored    []string
		wantFlush     map[string]int
		wantRescores  int
		wantPlacedEnd []string
	}{
		{
			name:          "zone placement re-ranks the cached nodes when the last node is rejected",
			wantHint:      "n3",
			wantScored:    []string{"n2", "n3"},
			wantPlacedEnd: []string{"pod1@n1", "pod2@n3"},
		},
		{
			name:          "hostname placement skips rescoring the cached nodes when the last node is rejected",
			hostnameOnly:  true,
			wantHint:      "n2",
			wantPlacedEnd: []string{"pod1@n1", "pod2@n2"},
		},
		{
			name:             "zone placement re-ranks the cached nodes when the last node stays feasible",
			prevNodeFeasible: true,
			wantHint:         "n3",
			wantScored:       []string{"n1", "n2", "n3"},
			wantRescores:     1,
			wantPlacedEnd:    []string{"pod1@n1", "pod2@n3"},
		},
		{
			name:             "hostname placement rescores only the last node when it stays feasible",
			hostnameOnly:     true,
			prevNodeFeasible: true,
			wantHint:         "n2",
			wantScored:       []string{"n1"},
			wantRescores:     1,
			wantPlacedEnd:    []string{"pod1@n1", "pod2@n2"},
		},
		{
			name:          "previous pod missing from the snapshot flushes the batch",
			dropPrevPod:   true,
			wantFlush:     map[string]int{metrics.BatchFlushPrevPodMissing: 1},
			wantPlacedEnd: []string{"pod1@n1"},
		},
		{
			name:          "placement reverted within a PodGroup cycle flushes the batch",
			dropPrevPod:   true,
			podGroupCycle: true,
			wantFlush:     map[string]int{metrics.BatchFlushPrevPodMissing: 1},
			wantPlacedEnd: []string{"pod1@n1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			ext := &extScorePlugin{
				zones:        map[string]string{"n1": "a", "n2": "a", "n3": "b"},
				hostnameOnly: tt.hostnameOnly,
				initial:      map[string]int64{"n3": 5},
			}
			other := &configurableScorePlugin{}
			f, lister, err := newExtBatchTestFramework(ctx, ext, other)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			batch := newOpportunisticBatch(f, tt.podGroupCycle, time.Minute)

			newPod := blockingPod
			if tt.prevNodeFeasible {
				newPod = nonBlockingPod
			}
			pod1 := newPod("pod1")
			lister.nodes = nodeInfoLister{testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
			// configurableScore's PreScore sees n2 and n3 only, so its NormalizeScore fails on n1
			// if it is ever handed the batch's CycleState instead of the pod's own.
			firstState := framework.NewCycleState()
			if status := f.RunPreScorePlugins(ctx, firstState, pod1, []fwk.NodeInfo{testNodeInfo("n2"), testNodeInfo("n3")}); !status.IsSuccess() {
				t.Fatalf("PreScore: %v", status)
			}
			sig := fwk.PodSignature("sig")
			cached := framework.NewSortedScoredNodes([]fwk.NodePluginScores{
				cachedNode("n2", pluginScore{extScoreName, 0, 100}, pluginScore{"configurableScore", 0, 0}),
				cachedNode("n3", pluginScore{extScoreName, 5, 95}, pluginScore{"configurableScore", 0, 0}),
			})
			batch.StoreScheduleResults(ctx, pod1, firstState, sig, "", "n1", cached, 1)
			if batch.state == nil {
				t.Fatal("no batch was created")
			}
			if diff := cmp.Diff([]string{"pod1@n1"}, ext.placed); diff != "" {
				t.Fatalf("placements after batch creation (-want,+got):\n%s", diff)
			}
			if got, want := batch.state.needsRescore.Has(extScoreName), !tt.hostnameOnly; got != want {
				t.Errorf("rescore pending after the first placement: got %v, want %v", got, want)
			}
			if s, _ := readExtState(firstState); s.penalty["n1"] != 0 {
				t.Errorf("AddPod changed the first pod's CycleState: %v", s.penalty)
			}

			n1 := testNodeInfo("n1", pod1)
			if tt.dropPrevPod {
				n1 = testNodeInfo("n1")
			}
			lister.nodes = nodeInfoLister{n1, testNodeInfo("n2"), testNodeInfo("n3")}

			resetBatchMetrics()
			ext.scoredNodes = nil
			pod2 := newPod("pod2")
			cycle := int64(2)
			if tt.podGroupCycle {
				cycle = 1
			}
			hint := batch.GetNodeHint(ctx, pod2, sig, framework.NewCycleState(), cycle)
			if hint != tt.wantHint {
				t.Fatalf("hint: got %q, want %q", hint, tt.wantHint)
			}
			if ext.preScoreCalls != 1 {
				t.Errorf("extScore's PreScore ran %d times, want only for the first pod", ext.preScoreCalls)
			}
			if diff := cmp.Diff(tt.wantScored, ext.scoredNodes, cmpSortStrings); diff != "" {
				t.Errorf("nodes extScore scored (-want,+got):\n%s", diff)
			}
			var wantAttempts map[string]int
			if hint == "" {
				wantAttempts = map[string]int{metrics.BatchAttemptNoHint: 1}
			} else {
				if batch.state.needsRescore.Len() != 0 {
					t.Errorf("rescore still pending after rescoring: %v", batch.state.needsRescore)
				}
				// configurableScore must not have written its PreScore state into the batch's.
				if seen, err := batch.state.cycleState.Read(preScoreStateKey); err != nil || len(seen.(preScoreSeenNodes)) != 2 {
					t.Errorf("configurableScore's state in the batch's CycleState: %v, %v", seen, err)
				}
				if diff := cmp.Diff(firstState.GetSkipScorePlugins(), batch.state.cycleState.GetSkipScorePlugins()); diff != "" {
					t.Errorf("the batch's skip set changed (-first pod,+batch):\n%s", diff)
				}
				batch.StoreScheduleResults(ctx, pod2, framework.NewCycleState(), sig, hint, hint, nil, cycle)
				wantAttempts = map[string]int{metrics.BatchAttemptHintUsed: 1}
			}
			assertBatchCounters(t, f.ProfileName(), wantAttempts, tt.wantFlush, tt.wantRescores)
			if diff := cmp.Diff(tt.wantPlacedEnd, ext.placed); diff != "" {
				t.Errorf("placements (-want,+got):\n%s", diff)
			}
		})
	}
}

var cmpSortStrings = cmp.Transformer("sort", func(in []string) []string {
	return sets.List(sets.New(in...))
})

// TestBatchPreScoreExtensionsSkipped checks that a plugin PreScore skipped for the first pod gets
// no AddPod calls, isn't run again during the batch and stays skipped for Score.
func TestBatchPreScoreExtensionsSkipped(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	ext := &extScorePlugin{skipPreScore: true}
	other := &configurableScorePlugin{scoreByNode: map[string]int64{"n1": 1, "n2": 50}}
	f, lister, err := newExtBatchTestFramework(ctx, ext, other)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	batch := newOpportunisticBatch(f, false, time.Minute)

	pod1 := nonBlockingPod("pod1")
	nodes := []fwk.NodeInfo{testNodeInfo("n1"), testNodeInfo("n2")}
	lister.nodes = nodeInfoLister(nodes)
	firstState := framework.NewCycleState()
	if status := f.RunPreScorePlugins(ctx, firstState, pod1, nodes); !status.IsSuccess() {
		t.Fatalf("PreScore: %v", status)
	}
	sig := fwk.PodSignature("sig")
	cached := framework.NewSortedScoredNodes([]fwk.NodePluginScores{cachedNode("n2", pluginScore{"configurableScore", 50, 50})})
	batch.StoreScheduleResults(ctx, pod1, firstState, sig, "", "n1", cached, 1)
	if batch.state == nil {
		t.Fatal("no batch was created")
	}
	if !batch.state.skippedExtensions.Has(extScoreName) || batch.hasPreScoreExtensions() {
		t.Fatalf("extScore must be recorded as skipped, not active: skipped %v, active %v", batch.state.skippedExtensions, batch.state.extensions)
	}

	lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2")}
	state := framework.NewCycleState()
	if hint := batch.GetNodeHint(ctx, nonBlockingPod("pod2"), sig, state, 2); hint != "n2" {
		t.Fatalf("hint: got %q, want n2", hint)
	}
	if ext.preScoreCalls != 1 || len(ext.scoredNodes) != 0 || len(ext.placed) != 0 {
		t.Errorf("extScore ran during the batch: PreScore %d times, scored %v, placed %v", ext.preScoreCalls, ext.scoredNodes, ext.placed)
	}
	if !batch.state.skippedExtensions.Has(extScoreName) {
		t.Error("extScore is no longer recorded as skipped")
	}
	if state.GetSkipScorePlugins().Has(extScoreName) {
		t.Error("the pod's own CycleState was changed by rescoring")
	}
}

// TestBatchPreScoreExtensionsAddPodFailure checks that a non-success AddPod refuses the batch when
// it is created, and drops it when a hinted pod is placed.
func TestBatchPreScoreExtensionsAddPodFailure(t *testing.T) {
	for _, code := range []fwk.Code{fwk.Skip, fwk.Error} {
		for _, onHint := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v, on hint %v", code, onHint), func(t *testing.T) {
				_, ctx := ktesting.NewTestContext(t)
				ext := &extScorePlugin{zones: map[string]string{"n1": "a", "n2": "a", "n3": "a"}}
				f, lister, err := newExtBatchTestFramework(ctx, ext, nil)
				if err != nil {
					t.Fatalf("Failed to create framework: %v", err)
				}
				batch := newOpportunisticBatch(f, false, time.Minute)
				pod1 := blockingPod("pod1")
				lister.nodes = nodeInfoLister{testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
				firstState := framework.NewCycleState()
				if status := f.RunPreScorePlugins(ctx, firstState, pod1, lister.nodes); !status.IsSuccess() {
					t.Fatalf("PreScore: %v", status)
				}
				sig := fwk.PodSignature("sig")
				cached := framework.NewSortedScoredNodes([]fwk.NodePluginScores{
					cachedNode("n2", pluginScore{extScoreName, 0, 100}),
					cachedNode("n3", pluginScore{extScoreName, 0, 100}),
				})
				if !onHint {
					ext.addPodStatus = fwk.NewStatus(code, "injected")
				}
				resetBatchMetrics()
				batch.StoreScheduleResults(ctx, pod1, firstState, sig, "", "n1", cached, 1)
				if onHint {
					if batch.state == nil {
						t.Fatal("no batch was created")
					}
					lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2"), testNodeInfo("n3")}
					pod2 := blockingPod("pod2")
					hint := batch.GetNodeHint(ctx, pod2, sig, framework.NewCycleState(), 2)
					if hint == "" {
						t.Fatal("no hint")
					}
					ext.addPodStatus = fwk.NewStatus(code, "injected")
					batch.StoreScheduleResults(ctx, pod2, framework.NewCycleState(), sig, hint, hint, nil, 2)
				}
				if batch.state != nil {
					t.Error("the batch survived a failed AddPod")
				}
				// A batch that can't count its first pod is never started, so nothing is flushed.
				wantStore := map[string]int{metrics.StoreResultBatchRefused: 1}
				var wantAttempts, wantFlush map[string]int
				if onHint {
					wantStore = map[string]int{metrics.StoreResultStored: 1}
					wantAttempts = map[string]int{metrics.BatchAttemptHintUsed: 1}
					wantFlush = map[string]int{metrics.BatchFlushAddPodError: 1}
				}
				assertStoreResults(t, f.ProfileName(), wantStore)
				assertBatchCounters(t, f.ProfileName(), wantAttempts, wantFlush, 0)
			})
		}
	}
}

// TestRescorePluginRawScoresError checks that a cached node that a plugin can't
// score with the batch's PreScore state drops the batch instead of being kept with a stale score.
func TestRescorePluginRawScoresError(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	ext := &extScorePlugin{zones: map[string]string{"n1": "a", "n2": "a"}}
	f, lister, err := newExtBatchTestFramework(ctx, ext, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	batch := newOpportunisticBatch(f, false, time.Minute)
	pod1 := blockingPod("pod1")
	lister.nodes = nodeInfoLister{testNodeInfo("n1"), testNodeInfo("n2")}
	firstState := framework.NewCycleState()
	if status := f.RunPreScorePlugins(ctx, firstState, pod1, lister.nodes); !status.IsSuccess() {
		t.Fatalf("PreScore: %v", status)
	}
	sig := fwk.PodSignature("sig")
	batch.StoreScheduleResults(ctx, pod1, firstState, sig, "", "n1", framework.NewSortedScoredNodes([]fwk.NodePluginScores{cachedNode("n2", pluginScore{extScoreName, 0, 100})}), 1)
	if batch.state == nil {
		t.Fatal("no batch was created")
	}
	batch.state.cycleState.Delete(extStateKey)

	lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2")}
	resetBatchMetrics()
	if hint := batch.GetNodeHint(ctx, blockingPod("pod2"), sig, framework.NewCycleState(), 2); hint != "" {
		t.Errorf("hint: got %q, want none", hint)
	}
	assertBatchCounters(t, f.ProfileName(), map[string]int{metrics.BatchAttemptNoHint: 1}, map[string]int{metrics.BatchFlushRescoreError: 1}, 0)
}

// TestPodTopologySpreadBatchRegistration checks the real PodTopologySpread plugin: it signs its
// cluster state in every profile, so default DoNotSchedule constraints can refuse signing, but its
// PreScoreExtensions are only used when it scores.
func TestPodTopologySpreadBatchRegistration(t *testing.T) {
	tests := []struct {
		name        string
		points      []string
		wantScoring bool
	}{
		{name: "Filter only", points: []string{"PreFilter", "Filter"}},
		{name: "PreScore only", points: []string{"PreScore"}},
		{name: "PreScore and Score", points: []string{"PreScore", "Score"}, wantScoring: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			r := Registry{
				queueSortPlugin:        newQueueSortPlugin,
				bindPlugin:             newBindPlugin,
				podtopologyspread.Name: FactoryAdapter(plfeature.Features{}, podtopologyspread.New),
			}
			plugins := &config.Plugins{}
			plugins.QueueSort.Enabled = []config.Plugin{{Name: queueSortPlugin}}
			plugins.Bind.Enabled = []config.Plugin{{Name: bindPlugin}}
			for _, point := range tt.points {
				pl := []config.Plugin{{Name: podtopologyspread.Name}}
				switch point {
				case "PreFilter":
					plugins.PreFilter.Enabled = pl
				case "Filter":
					plugins.Filter.Enabled = pl
				case "PreScore":
					plugins.PreScore.Enabled = pl
				case "Score":
					plugins.Score.Enabled = []config.Plugin{{Name: podtopologyspread.Name, Weight: 1}}
				}
			}
			profile := &config.KubeSchedulerProfile{
				Plugins: plugins,
				PluginConfig: []config.PluginConfig{{
					Name: podtopologyspread.Name,
					Args: &config.PodTopologySpreadArgs{DefaultingType: config.SystemDefaulting},
				}},
			}
			client := clientsetfake.NewClientset()
			fw, err := NewFramework(ctx, r, profile,
				WithSnapshotSharedLister(&sharedLister{nodes: nodeInfoLister{}}),
				WithClientSet(client),
				WithInformerFactory(informers.NewSharedInformerFactory(client, 0)))
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			f := fw.(*frameworkImpl)
			names := func(n int, name func(int) string) []string {
				var out []string
				for i := range n {
					out = append(out, name(i))
				}
				return out
			}
			want := []string{podtopologyspread.Name}
			if diff := cmp.Diff(want, names(len(f.clusterStateSignPlugins), func(i int) string { return f.clusterStateSignPlugins[i].Name() })); diff != "" {
				t.Errorf("cluster-state sign plugins (-want,+got):\n%s", diff)
			}
			var wantScoring []string
			if tt.wantScoring {
				wantScoring = want
			}
			if diff := cmp.Diff(wantScoring, names(len(f.preScoreExtensionPlugins), func(i int) string { return f.preScoreExtensionPlugins[i].Name() })); diff != "" {
				t.Errorf("PreScoreExtensions plugins (-want,+got):\n%s", diff)
			}
		})
	}
}

// TestBatchPathBNormalizesAgainstRemainingNodes checks that when the last chosen node is dropped
// from the candidates and nothing asked for a rescore, a PreScoreExtensions plugin whose
// normalization depends on the candidates is still normalized over the remaining nodes, so the
// ranking with a second, weighted plugin matches scoring those nodes from scratch.
func TestBatchPathBNormalizesAgainstRemainingNodes(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	ext := &extScorePlugin{
		hostnameOnly: true,
		minMax:       true,
		initial:      map[string]int64{"n2": 10, "n3": 30},
	}
	other := &configurableScorePlugin{scoreByNode: map[string]int64{"n3": 40}}
	f, lister, err := newExtBatchTestFramework(ctx, ext, other)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	batch := newOpportunisticBatch(f, false, time.Minute)

	pod1 := blockingPod("pod1")
	nodes := []fwk.NodeInfo{testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
	lister.nodes = nodeInfoLister(nodes)
	firstState := framework.NewCycleState()
	if status := f.RunPreScorePlugins(ctx, firstState, pod1, nodes); !status.IsSuccess() {
		t.Fatalf("PreScore: %v", status)
	}
	firstScores, status := f.RunScorePlugins(ctx, firstState, pod1, nodes)
	if !status.IsSuccess() {
		t.Fatalf("Score: %v", status)
	}
	sorted := framework.NewSortedScoredNodes(firstScores)
	// n1: 100 + 0; n2: 66 + 0; n3: 0 + 80. Against n1, n3 ranks above n2.
	if chosen := sorted.Pop().Name; chosen != "n1" {
		t.Fatalf("first pod chose %q, want n1", chosen)
	}
	sig := fwk.PodSignature("sig")
	batch.StoreScheduleResults(ctx, pod1, firstState, sig, "", "n1", sorted, 1)
	if batch.state == nil || batch.state.needsRescore.Len() != 0 {
		t.Fatalf("want a batch without a pending rescore, got %+v", batch.state)
	}

	lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2"), testNodeInfo("n3")}
	ext.scoredNodes = nil
	pod2 := blockingPod("pod2")
	if !batch.batchStateCompatible(ctx, pod2, sig, framework.NewCycleState(), 2, false) || !batch.refreshHintCandidates(ctx, pod2, 2, framework.NewCycleState()) {
		t.Fatal("the batch was dropped")
	}
	if len(ext.scoredNodes) != 0 {
		t.Errorf("extScore scored %v; a hostname-only placement must not rescore the cached nodes", ext.scoredNodes)
	}
	got := map[string]int64{}
	for _, ns := range batch.state.sortedNodes.UnorderedList() {
		got[ns.Name] = ns.TotalScore
	}

	remaining := []fwk.NodeInfo{testNodeInfo("n2"), testNodeInfo("n3")}
	freshState := framework.NewCycleState()
	if status := f.RunPreScorePlugins(ctx, freshState, pod2, remaining); !status.IsSuccess() {
		t.Fatalf("PreScore: %v", status)
	}
	freshScores, status := f.RunScorePlugins(ctx, freshState, pod2, remaining)
	if !status.IsSuccess() {
		t.Fatalf("Score: %v", status)
	}
	want := map[string]int64{}
	for _, ns := range freshScores {
		want[ns.Name] = ns.TotalScore
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("total scores (-fresh scoring,+batch):\n%s", diff)
	}
	if hint := batch.state.sortedNodes.Pop().Name; hint != "n2" {
		t.Errorf("hint: got %q, want n2", hint)
	}
}

// TestRescorePluginRawScoresCanceled cancels the context while a plugin is rescored on many nodes
// in parallel. Scores the parallelizer never got to must not be taken as rescored.
func TestRescorePluginRawScoresCanceled(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	ext := &extScorePlugin{}
	f, _, err := newExtBatchTestFramework(ctx, ext, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ext.onScore = cancel
	state := framework.NewCycleState()
	state.Write(extStateKey, &extState{penalty: map[string]int64{}})
	var nodes []fwk.NodeInfo
	var scores []fwk.NodePluginScores
	for i := range 256 {
		name := fmt.Sprintf("n%d", i)
		nodes = append(nodes, testNodeInfo(name))
		scores = append(scores, cachedNode(name, pluginScore{extScoreName, -1, 0}))
	}
	status := f.RescorePluginRawScores(ctx, state, &v1.Pod{}, extScoreName, nodes, scores)
	if status.IsSuccess() || !errors.Is(status.AsError(), context.Canceled) {
		t.Errorf("RescorePluginRawScores with a canceled context: got %v, want context.Canceled", status)
	}
	if status := f.NormalizeScores(ctx, state, &v1.Pod{}, scores); status.IsSuccess() || !errors.Is(status.AsError(), context.Canceled) {
		t.Errorf("NormalizeScores with a canceled context: got %v, want context.Canceled", status)
	}
}

// TestBatchRescoreSkipOrError checks that a Skip or Error from a PreScoreExtensions plugin's Score
// or NormalizeScore while rescoring drops the batch, on both rescoring paths, and that a Skip
// keeps its code and message in the error.
func TestBatchRescoreSkipOrError(t *testing.T) {
	tests := []struct {
		name string
		// prevNodeFeasible takes Path A, rescoring the last chosen node; otherwise Path B drops
		// it and rescores the cached nodes.
		prevNodeFeasible bool
		hostnameOnly     bool
		failNormalize    bool
		wantFlush        string
		wantRescores     int
	}{
		{name: "Path A Score", prevNodeFeasible: true, wantFlush: metrics.BatchFlushRescoreError, wantRescores: 1},
		{name: "Path A NormalizeScore", prevNodeFeasible: true, failNormalize: true, wantFlush: metrics.BatchFlushNormalizeError, wantRescores: 1},
		{name: "Path B Score", wantFlush: metrics.BatchFlushRescoreError},
		{name: "Path B NormalizeScore without a rescore", hostnameOnly: true, failNormalize: true, wantFlush: metrics.BatchFlushNormalizeError},
	}
	for _, tt := range tests {
		for _, code := range []fwk.Code{fwk.Skip, fwk.Error} {
			t.Run(fmt.Sprintf("%s, %v", tt.name, code), func(t *testing.T) {
				_, ctx := ktesting.NewTestContext(t)
				ext := &extScorePlugin{zones: map[string]string{"n1": "a", "n2": "a", "n3": "a"}, hostnameOnly: tt.hostnameOnly}
				f, lister, err := newExtBatchTestFramework(ctx, ext, nil)
				if err != nil {
					t.Fatalf("Failed to create framework: %v", err)
				}
				batch := newOpportunisticBatch(f, false, time.Minute)
				newPod := blockingPod
				if tt.prevNodeFeasible {
					newPod = nonBlockingPod
				}
				pod1 := newPod("pod1")
				lister.nodes = nodeInfoLister{testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
				firstState := framework.NewCycleState()
				if status := f.RunPreScorePlugins(ctx, firstState, pod1, lister.nodes); !status.IsSuccess() {
					t.Fatalf("PreScore: %v", status)
				}
				sig := fwk.PodSignature("sig")
				cached := framework.NewSortedScoredNodes([]fwk.NodePluginScores{
					cachedNode("n2", pluginScore{extScoreName, 0, 100}),
					cachedNode("n3", pluginScore{extScoreName, 0, 100}),
				})
				batch.StoreScheduleResults(ctx, pod1, firstState, sig, "", "n1", cached, 1)
				if batch.state == nil {
					t.Fatal("no batch was created")
				}

				injected := fwk.NewStatus(code, "injected")
				if tt.failNormalize {
					ext.normalizeStatus = injected
				} else {
					ext.scoreStatus = injected
				}
				lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2"), testNodeInfo("n3")}
				resetBatchMetrics()
				if hint := batch.GetNodeHint(ctx, newPod("pod2"), sig, framework.NewCycleState(), 2); hint != "" {
					t.Errorf("hint: got %q, want none", hint)
				}
				if batch.state != nil {
					t.Error("the batch survived the failure")
				}
				assertBatchCounters(t, f.ProfileName(), map[string]int{metrics.BatchAttemptNoHint: 1}, map[string]int{tt.wantFlush: 1}, tt.wantRescores)
			})
		}
	}

	_, ctx := ktesting.NewTestContext(t)
	ext := &extScorePlugin{scoreStatus: fwk.NewStatus(fwk.Skip, "injected")}
	f, _, err := newExtBatchTestFramework(ctx, ext, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	status := f.RescorePluginRawScores(ctx, framework.NewCycleState(), &v1.Pod{}, extScoreName,
		[]fwk.NodeInfo{testNodeInfo("n1")}, []fwk.NodePluginScores{cachedNode("n1", pluginScore{extScoreName, 0, 0})})
	if msg := status.Message(); !strings.Contains(msg, "Skip") || !strings.Contains(msg, "injected") || strings.Contains(msg, "%!") {
		t.Errorf("Skip from Score lost its details: %q", msg)
	}
}

func TestBatchRefusesNilPod(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	testFwk, _, err := newBatchTestFramework(ctx, nil, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	pl := &fakeClusterStatePlugin{name: "fake"}
	h := clusterStateHandle{testFwk.(batchHandle), []*fakeClusterStatePlugin{pl}}
	batch := newOpportunisticBatch(h, false, time.Minute)
	resetBatchMetrics()
	batch.StoreScheduleResults(ctx, nil, attemptState(h, nil), fwk.PodSignature("sig"), "", "n1", newTestNodes([]string{"n2"}), 1)
	if batch.state != nil {
		t.Error("a batch was started without a pod")
	}
	assertStoreResults(t, testFwk.ProfileName(), map[string]int{metrics.StoreResultBatchRefused: 1})
}

func TestRunPreScorePluginsExcept(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	testFwk, _, err := newBatchTestFramework(ctx, &configurableScorePlugin{}, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	f := testFwk.(*frameworkImpl)
	state := framework.NewCycleState()
	if status := f.RunPreScorePluginsExcept(ctx, state, &v1.Pod{}, []fwk.NodeInfo{testNodeInfo("n1")}, sets.New("configurableScore")); !status.IsSuccess() {
		t.Fatalf("unexpected status: %v", status)
	}
	if _, err := state.Read(preScoreStateKey); err == nil {
		t.Error("excepted plugin's PreScore ran")
	}
	if state.GetSkipScorePlugins().Has("configurableScore") {
		t.Error("excepted plugin must not be skipped for Score")
	}
}

func TestRescoreAndNormalizeCachedScores(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	testFwk, _, err := newBatchTestFramework(ctx, &configurableScorePlugin{scoreByNode: map[string]int64{"n1": 3, "n2": 9}}, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	f := testFwk.(*frameworkImpl)
	state := framework.NewCycleState()
	state.Write(preScoreStateKey, preScoreSeenNodes{"n1": {}, "n2": {}})
	scores := []fwk.NodePluginScores{
		{Name: "n1", RawScores: []fwk.PluginScore{{Name: "configurableScore", Score: 0}}, Scores: []fwk.PluginScore{{Name: "configurableScore", Score: 0}}},
		// Normalized scores of a stale candidate set; they must be replaced.
		{Name: "n2", RawScores: []fwk.PluginScore{{Name: "configurableScore", Score: 0}}, Scores: []fwk.PluginScore{{Name: "configurableScore", Score: 42}}, TotalScore: 42},
	}
	nodes := []fwk.NodeInfo{testNodeInfo("n1"), testNodeInfo("n2")}

	if status := f.RescorePluginRawScores(ctx, state, &v1.Pod{}, "configurableScore", nodes, scores); !status.IsSuccess() {
		t.Fatalf("RescorePluginRawScores: %v", status)
	}
	if changed, status := f.normalizeCachedScores(ctx, state, &v1.Pod{}, scores, sets.New("configurableScore"), nil); !status.IsSuccess() || !changed {
		t.Fatalf("normalizeCachedScores: changed %v, %v", changed, status)
	}
	want := []fwk.NodePluginScores{
		{Name: "n1", RawScores: []fwk.PluginScore{{Name: "configurableScore", Score: 3}}, Scores: []fwk.PluginScore{{Name: "configurableScore", Score: 3}}, TotalScore: 3},
		{Name: "n2", RawScores: []fwk.PluginScore{{Name: "configurableScore", Score: 9}}, Scores: []fwk.PluginScore{{Name: "configurableScore", Score: 9}}, TotalScore: 9},
	}
	if diff := cmp.Diff(want, scores); diff != "" {
		t.Errorf("scores (-want,+got):\n%s", diff)
	}

	unknown := []fwk.NodePluginScores{{Name: "n1", RawScores: []fwk.PluginScore{{Name: "missing", Score: 1}}}}
	if _, status := f.normalizeCachedScores(ctx, state, &v1.Pod{}, unknown, nil, nil); status.IsSuccess() {
		t.Error("expected an error for an unknown plugin")
	}
	partial := []fwk.NodePluginScores{
		{Name: "n1", RawScores: []fwk.PluginScore{{Name: "configurableScore", Score: 1}}},
		{Name: "n2"},
	}
	if _, status := f.normalizeCachedScores(ctx, state, &v1.Pod{}, partial, nil, nil); status.IsSuccess() {
		t.Error("expected an error for a node without the plugin's raw score")
	}
	if status := f.RescorePluginRawScores(ctx, state, &v1.Pod{}, "configurableScore", nil, scores); status.IsSuccess() {
		t.Error("expected an error for mismatched nodes and scores")
	}
}

// clusterStateSignature is what the fake plugin's value signs to.
func clusterStateSignature(t *testing.T, value string) fwk.PodSignature {
	t.Helper()
	b, err := json.Marshal(map[string]string{"fake": value})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestBatchStoreUsesAttemptClusterState changes the cluster state after the first pod's PreScore
// read it and before the batch is stored. The batch is keyed by the cluster state PreScore saw,
// read once; the next pod's attempt reads the change and flushes the batch.
func TestBatchStoreUsesAttemptClusterState(t *testing.T) {
	tests := []struct {
		name          string
		atPreScore    string
		beforeStoring string
	}{
		{name: "S1 to S2", atPreScore: "s1", beforeStoring: "s2"},
		{name: "empty to non-empty", atPreScore: "", beforeStoring: "s1"},
		{name: "non-empty to empty", atPreScore: "s1", beforeStoring: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			testFwk, lister, err := newBatchTestFramework(ctx, nil, nil)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			pl := &fakeClusterStatePlugin{name: "fake", value: tt.atPreScore}
			h := clusterStateHandle{testFwk.(batchHandle), []*fakeClusterStatePlugin{pl}}
			batch := newOpportunisticBatch(h, false, time.Minute)

			pod1 := blockingPod("pod1")
			state1 := attemptState(h, pod1)
			// PreScore reads the cluster state.
			framework.ResolveClusterState(ctx, state1)
			pl.value = tt.beforeStoring
			sig := fwk.PodSignature("sig")
			batch.StoreScheduleResults(ctx, pod1, state1, sig, "", "n1", newTestNodes([]string{"n2"}), 1)
			if batch.state == nil {
				t.Fatal("no batch was started")
			}
			if got, want := batch.state.clusterSignature, clusterStateSignature(t, tt.atPreScore); !bytes.Equal(got, want) {
				t.Errorf("batch cluster-state signature: got %s, want %s", got, want)
			}
			if pl.signCalls != 1 {
				t.Errorf("signed %d times for the first pod, want 1", pl.signCalls)
			}

			lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2")}
			resetBatchMetrics()
			pod2 := blockingPod("pod2")
			if hint := batch.GetNodeHint(ctx, pod2, sig, attemptState(h, pod2), 2); hint != "" {
				t.Errorf("hint for the next pod: got %q, want none", hint)
			}
			assertBatchCounters(t, testFwk.ProfileName(), map[string]int{metrics.BatchAttemptNoHint: 1},
				map[string]int{metrics.BatchFlushClusterStateMismatch: 1}, 0)
			if pl.signCalls != 2 {
				t.Errorf("signed %d times over two pods, want 2", pl.signCalls)
			}
		})
	}
}

// TestBatchHintUsesAttemptClusterState changes the cluster state right after the batch lookup
// read it. Rescoring the hinted node, and storing the results in a new batch when the pod didn't
// take the hint, use the cluster state the lookup read, without reading it again; the next pod's
// attempt reads the change.
func TestBatchHintUsesAttemptClusterState(t *testing.T) {
	tests := []struct {
		name        string
		atLookup    string
		afterLookup string
	}{
		{name: "S1 to S2", atLookup: "s1", afterLookup: "s2"},
		{name: "empty to non-empty", atLookup: "", afterLookup: "s1"},
		{name: "non-empty to empty", atLookup: "s1", afterLookup: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			var preScoreSaw []fwk.PodSignature
			scorePl := &configurableScorePlugin{score: 10, onPreScore: func(ctx context.Context, state fwk.CycleState) {
				sig, _, _ := framework.ResolveClusterState(ctx, state)
				preScoreSaw = append(preScoreSaw, sig)
			}}
			testFwk, lister, err := newBatchTestFramework(ctx, scorePl, nil)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			pl := &fakeClusterStatePlugin{name: "fake", value: tt.atLookup}
			h := clusterStateHandle{testFwk.(batchHandle), []*fakeClusterStatePlugin{pl}}
			batch := newOpportunisticBatch(h, false, time.Minute)

			pod1 := nonBlockingPod("pod1")
			sig := fwk.PodSignature("sig")
			batch.StoreScheduleResults(ctx, pod1, attemptState(h, pod1), sig, "", "n1",
				framework.NewSortedScoredNodes([]fwk.NodePluginScores{scoredNode("n2", 5)}), 1)
			if batch.state == nil {
				t.Fatal("no batch was started")
			}
			// pod1 doesn't block n1, so the lookup rescores it.
			lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2")}

			pod2 := nonBlockingPod("pod2")
			state2 := attemptState(h, pod2)
			pl.afterSign = func() { pl.value = tt.afterLookup }
			resetBatchMetrics()
			hint := batch.GetNodeHint(ctx, pod2, sig, state2, 2)
			if hint == "" {
				t.Fatal("no hint for the second pod")
			}
			assertBatchCounters(t, testFwk.ProfileName(), nil, nil, 1)
			want := clusterStateSignature(t, tt.atLookup)
			if len(preScoreSaw) != 1 || !bytes.Equal(preScoreSaw[0], want) {
				t.Errorf("rescoring PreScore saw cluster state %s, want [%s]", preScoreSaw, want)
			}
			if got := mustClusterSignature(ctx, t, state2); !bytes.Equal(got, want) {
				t.Errorf("cluster state for storing: got %s, want %s", got, want)
			}

			chosen := "n1"
			if hint == chosen {
				chosen = "n2"
			}
			batch.StoreScheduleResults(ctx, pod2, state2, sig, hint, chosen,
				framework.NewSortedScoredNodes([]fwk.NodePluginScores{scoredNode(hint, 5)}), 2)
			if batch.state == nil {
				t.Fatal("no batch was started for the second pod")
			}
			if got := batch.state.clusterSignature; !bytes.Equal(got, want) {
				t.Errorf("new batch cluster-state signature: got %s, want %s", got, want)
			}
			if pl.signCalls != 2 {
				t.Errorf("signed %d times over two pods, want 2", pl.signCalls)
			}

			pod3 := nonBlockingPod("pod3")
			if got, wantNext := mustClusterSignature(ctx, t, attemptState(h, pod3)), clusterStateSignature(t, tt.afterLookup); !bytes.Equal(got, wantNext) {
				t.Errorf("next attempt: got %s, want %s", got, wantNext)
			}
		})
	}
}

func mustClusterSignature(ctx context.Context, t *testing.T, state fwk.CycleState) fwk.PodSignature {
	t.Helper()
	sig, _, ok := framework.ResolveClusterState(ctx, state)
	if !ok {
		t.Fatal("no cluster-state memo in the cycle state")
	}
	return sig
}

// TestBatchCycleStateDropsAttemptClusterState checks that the CycleState the batch keeps for its
// PreScore extensions doesn't carry the first pod's cluster-state memo past its attempt.
func TestBatchCycleStateDropsAttemptClusterState(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	ext := &extScorePlugin{zones: map[string]string{"n1": "a", "n2": "a", "n3": "a"}}
	f, lister, err := newExtBatchTestFramework(ctx, ext, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	h := clusterStateHandle{f, []*fakeClusterStatePlugin{{name: "fake", value: "s1"}}}
	batch := newOpportunisticBatch(h, false, time.Minute)
	pod1 := blockingPod("pod1")
	lister.nodes = nodeInfoLister{testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
	state := attemptState(h, pod1)
	if status := f.RunPreScorePlugins(ctx, state, pod1, lister.nodes); !status.IsSuccess() {
		t.Fatalf("PreScore: %v", status)
	}
	cached := framework.NewSortedScoredNodes([]fwk.NodePluginScores{
		cachedNode("n2", pluginScore{extScoreName, 0, 100}),
		cachedNode("n3", pluginScore{extScoreName, 0, 100}),
	})
	batch.StoreScheduleResults(ctx, pod1, state, fwk.PodSignature("sig"), "", "n1", cached, 1)
	if batch.state == nil || batch.state.cycleState == nil {
		t.Fatal("no batch with a CycleState was created")
	}
	if _, _, ok := framework.ResolveClusterState(ctx, batch.state.cycleState); ok {
		t.Error("the batch's CycleState kept the first pod's cluster-state memo")
	}
	if _, _, ok := framework.ResolveClusterState(ctx, state); !ok {
		t.Error("dropping the memo from the batch's clone dropped it from the attempt")
	}
}
