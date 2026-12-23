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
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
)

// maxNormalizedScorePlugin scales its raw scores so that the highest one becomes MaxNodeScore, as
// NodeAffinity, TaintToleration, PodTopologySpread and InterPodAffinity do.
type maxNormalizedScorePlugin struct {
	name        string
	scoreByNode map[string]int64
	scoreCalls  atomic.Int32
	// skipPreScore makes PreScore return Skip on this many calls, then Success.
	skipPreScore int
}

func (pl *maxNormalizedScorePlugin) Name() string { return pl.name }

func (pl *maxNormalizedScorePlugin) PreScore(context.Context, fwk.CycleState, *v1.Pod, []fwk.NodeInfo) *fwk.Status {
	if pl.skipPreScore > 0 {
		pl.skipPreScore--
		return fwk.NewStatus(fwk.Skip)
	}
	return nil
}

func (pl *maxNormalizedScorePlugin) Score(_ context.Context, _ fwk.CycleState, _ *v1.Pod, nodeInfo fwk.NodeInfo) (int64, *fwk.Status) {
	pl.scoreCalls.Add(1)
	return pl.scoreByNode[nodeInfo.Node().Name], nil
}

func (pl *maxNormalizedScorePlugin) ScoreExtensions() fwk.ScoreExtensions { return pl }

func (pl *maxNormalizedScorePlugin) NormalizeScore(_ context.Context, _ fwk.CycleState, _ *v1.Pod, scores fwk.NodeScoreList) *fwk.Status {
	var highest int64
	for _, s := range scores {
		highest = max(highest, s.Score)
	}
	for i := range scores {
		if highest > 0 {
			scores[i].Score = scores[i].Score * fwk.MaxNodeScore / highest
		}
	}
	return nil
}

// rawScorePlugin is a score plugin without NormalizeScore, like NodeResourcesFit: its scores of a
// node don't depend on the other nodes.
type rawScorePlugin struct {
	*maxNormalizedScorePlugin
}

func (pl rawScorePlugin) ScoreExtensions() fwk.ScoreExtensions { return nil }

type namedScorePlugin interface {
	fwk.PreScorePlugin
	fwk.ScorePlugin
}

// newScoreBatchTestFramework registers scorePlugins and, if not nil, ext, all with weight 1.
func newScoreBatchTestFramework(ctx context.Context, ext *extScorePlugin, scorePlugins ...namedScorePlugin) (*frameworkImpl, *sharedLister, error) {
	r := Registry{
		"batchTest":     newBatchTestPlugin,
		queueSortPlugin: newQueueSortPlugin,
		bindPlugin:      newBindPlugin,
	}
	plugins := &config.Plugins{}
	plugins.QueueSort.Enabled = []config.Plugin{{Name: queueSortPlugin}}
	plugins.Bind.Enabled = []config.Plugin{{Name: bindPlugin}}
	// batchTest lets blockingPod block its node for later pods.
	plugins.Filter.Enabled = []config.Plugin{{Name: "batchTest"}}
	for _, pl := range scorePlugins {
		r[pl.Name()] = func(context.Context, runtime.Object, fwk.Handle) (fwk.Plugin, error) { return pl, nil }
		plugins.PreScore.Enabled = append(plugins.PreScore.Enabled, config.Plugin{Name: pl.Name()})
		plugins.Score.Enabled = append(plugins.Score.Enabled, config.Plugin{Name: pl.Name(), Weight: 1})
	}
	if ext != nil {
		r[extScoreName] = func(context.Context, runtime.Object, fwk.Handle) (fwk.Plugin, error) { return ext, nil }
		plugins.PreScore.Enabled = append(plugins.PreScore.Enabled, config.Plugin{Name: extScoreName})
		plugins.Score.Enabled = append(plugins.Score.Enabled, config.Plugin{Name: extScoreName, Weight: 1})
	}
	lister := &sharedLister{nodes: nodeInfoLister{}}
	f, err := NewFramework(ctx, r, &config.KubeSchedulerProfile{Plugins: plugins}, WithSnapshotSharedLister(lister))
	if err != nil {
		return nil, nil, err
	}
	return f.(*frameworkImpl), lister, nil
}

// scoreFirstPod runs PreScore and Score for pod on nodes like a full scheduling cycle and returns
// the cycle state and every node but chosen, sorted for the batch.
func scoreFirstPod(ctx context.Context, t *testing.T, f *frameworkImpl, pod *v1.Pod, nodes []fwk.NodeInfo, chosen string) (fwk.CycleState, framework.SortedScoredNodes) {
	t.Helper()
	state := framework.NewCycleState()
	if status := f.RunPreScorePlugins(ctx, state, pod, nodes); !status.IsSuccess() {
		t.Fatalf("PreScore: %v", status)
	}
	scores, status := f.RunScorePlugins(ctx, state, pod, nodes)
	if !status.IsSuccess() {
		t.Fatalf("Score: %v", status)
	}
	var others []fwk.NodePluginScores
	for _, s := range scores {
		if s.Name != chosen {
			others = append(others, s)
		}
	}
	return state, framework.NewSortedScoredNodes(others)
}

// TestBatchDroppedNodeRenormalizesCachedScores drops the node the first pod took, which also had
// the highest raw scores, and checks that the remaining nodes are ranked by their scores
// normalized among themselves, without running Score again for plugins whose raw scores are
// unchanged.
func TestBatchDroppedNodeRenormalizesCachedScores(t *testing.T) {
	tests := []struct {
		name string
		// ext, if not nil, is rescored on the cached nodes after the first pod is placed.
		ext *extScorePlugin
	}{
		{name: "no rescore pending"},
		{
			name: "rescore pending",
			// Each node has its own zone, so only n0 is penalized, but AddPodToPreScoreState still
			// asks for a rescore. extScore normalizes every node to 100 regardless of the other
			// nodes.
			ext: &extScorePlugin{zones: map[string]string{"n0": "z0", "n1": "z1", "n2": "z2"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			// Normalized together with n0, n1 leads (40+0 against 20+10). Without n0, the two
			// columns scale differently and n2 leads (100+0 against 50+100).
			a := &maxNormalizedScorePlugin{name: "a", scoreByNode: map[string]int64{"n0": 100, "n1": 40, "n2": 20}}
			b := &maxNormalizedScorePlugin{name: "b", scoreByNode: map[string]int64{"n0": 100, "n1": 0, "n2": 10}}
			f, lister, err := newScoreBatchTestFramework(ctx, tt.ext, a, b)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			pod1 := blockingPod("pod1")
			nodes := []fwk.NodeInfo{testNodeInfo("n0"), testNodeInfo("n1"), testNodeInfo("n2")}
			lister.nodes = nodes
			state, others := scoreFirstPod(ctx, t, f, pod1, nodes, "n0")
			totals := map[string]int64{}
			for _, s := range others.UnorderedList() {
				totals[s.Name] = s.TotalScore
			}
			if totals["n1"] <= totals["n2"] {
				t.Fatalf("first pod's totals %v: want n1 ahead of n2", totals)
			}
			batch := newOpportunisticBatch(f, false, time.Minute)
			sig := fwk.PodSignature("sig")
			batch.StoreScheduleResults(ctx, pod1, state, sig, "", "n0", others, 1)
			if batch.state == nil {
				t.Fatal("no batch was started")
			}
			if got, want := batch.state.needsRescore.Len() > 0, tt.ext != nil; got != want {
				t.Fatalf("rescore pending: got %v, want %v", got, want)
			}
			scoreCalls := a.scoreCalls.Load() + b.scoreCalls.Load()

			// pod1 now blocks n0 for pod2.
			lister.nodes = nodeInfoLister{testNodeInfo("n0", pod1), testNodeInfo("n1"), testNodeInfo("n2")}
			resetBatchMetrics()
			if hint := batch.GetNodeHint(ctx, blockingPod("pod2"), sig, framework.NewCycleState(), 2); hint != "n2" {
				t.Errorf("hint: got %q, want n2", hint)
			}
			if got := a.scoreCalls.Load() + b.scoreCalls.Load() - scoreCalls; got != 0 {
				t.Errorf("Score ran %d times on the cached nodes, want 0", got)
			}
			if batch.state == nil || batch.state.needsRescore.Len() != 0 {
				t.Error("expected the batch to be kept with no rescore pending")
			}
			assertBatchCounters(t, f.ProfileName(), nil, nil, 0)
		})
	}
}

// TestBatchDroppedNodeSkipsColumnsWithoutNormalizeScore checks that only the columns of plugins
// with NormalizeScore are normalized again when the last chosen node drops out, and that they
// can still reorder the nodes.
func TestBatchDroppedNodeSkipsColumnsWithoutNormalizeScore(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	// With n0, n2 leads (20+45 against 40+0). Without n0, a scales up and n1 leads (100+0
	// against 50+45).
	a := &maxNormalizedScorePlugin{name: "a", scoreByNode: map[string]int64{"n0": 100, "n1": 40, "n2": 20}}
	r := rawScorePlugin{&maxNormalizedScorePlugin{name: "r", scoreByNode: map[string]int64{"n0": 0, "n1": 0, "n2": 45}}}
	f, lister, err := newScoreBatchTestFramework(ctx, nil, a, r)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	pod1 := blockingPod("pod1")
	nodes := []fwk.NodeInfo{testNodeInfo("n0"), testNodeInfo("n1"), testNodeInfo("n2")}
	lister.nodes = nodes
	state, others := scoreFirstPod(ctx, t, f, pod1, nodes, "n0")
	// Mark r's weighted score on n2 with a value that only an untouched column keeps.
	cached := others.UnorderedList()
	for i := range cached {
		if cached[i].Name != "n2" {
			continue
		}
		for j := range cached[i].Scores {
			if cached[i].Scores[j].Name == "r" {
				cached[i].Scores[j].Score--
				cached[i].TotalScore--
			}
		}
	}
	batch := newOpportunisticBatch(f, false, time.Minute)
	sig := fwk.PodSignature("sig")
	batch.StoreScheduleResults(ctx, pod1, state, sig, "", "n0", framework.NewSortedScoredNodes(cached), 1)
	scoreCalls := a.scoreCalls.Load() + r.scoreCalls.Load()

	lister.nodes = nodeInfoLister{testNodeInfo("n0", pod1), testNodeInfo("n1"), testNodeInfo("n2")}
	if hint := batch.GetNodeHint(ctx, blockingPod("pod2"), sig, framework.NewCycleState(), 2); hint != "n1" {
		t.Errorf("hint: got %q, want n1", hint)
	}
	if got := a.scoreCalls.Load() + r.scoreCalls.Load() - scoreCalls; got != 0 {
		t.Errorf("Score ran %d times on the cached nodes, want 0", got)
	}
	if batch.state == nil || batch.state.sortedNodes.Len() != 1 {
		t.Fatal("expected n2 to be left in the batch")
	}
	got := batch.state.sortedNodes.UnorderedList()[0]
	want := fwk.NodePluginScores{
		Name:      "n2",
		RawScores: []fwk.PluginScore{{Name: "a", Score: 20}, {Name: "r", Score: 45}},
		Scores:    []fwk.PluginScore{{Name: "a", Score: 50}, {Name: "r", Score: 44}},
		// 50 from a's new column plus r's untouched 44.
		TotalScore: 94,
	}
	if diff := cmp.Diff(want, got, cmpopts.IgnoreFields(fwk.NodePluginScores{}, "Randomizer")); diff != "" {
		t.Errorf("n2's scores (-want,+got):\n%s", diff)
	}
}

// TestBatchDroppedNodeWithoutNormalizeScoreKeepsOrder checks that the cached nodes are not sorted
// again when no column can change after the last chosen node drops out.
func TestBatchDroppedNodeWithoutNormalizeScoreKeepsOrder(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	r := rawScorePlugin{&maxNormalizedScorePlugin{name: "r", scoreByNode: map[string]int64{"n0": 90, "n1": 50, "n2": 50, "n3": 10}}}
	f, lister, err := newScoreBatchTestFramework(ctx, nil, r)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	pod1 := blockingPod("pod1")
	nodes := []fwk.NodeInfo{testNodeInfo("n0"), testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
	lister.nodes = nodes
	state, others := scoreFirstPod(ctx, t, f, pod1, nodes, "n0")
	randomizers := map[string]int{}
	for _, s := range others.UnorderedList() {
		randomizers[s.Name] = s.Randomizer
	}
	batch := newOpportunisticBatch(f, false, time.Minute)
	sig := fwk.PodSignature("sig")
	batch.StoreScheduleResults(ctx, pod1, state, sig, "", "n0", others, 1)
	if batch.state == nil {
		t.Fatal("no batch was started")
	}
	sorted := batch.state.sortedNodes

	lister.nodes = nodeInfoLister{testNodeInfo("n0", pod1), testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
	hint := batch.GetNodeHint(ctx, blockingPod("pod2"), sig, framework.NewCycleState(), 2)
	if hint != "n1" && hint != "n2" {
		t.Errorf("hint: got %q, want n1 or n2", hint)
	}
	if batch.state == nil || batch.state.sortedNodes != sorted {
		t.Fatal("expected the cached nodes to be kept as sorted")
	}
	for _, s := range batch.state.sortedNodes.UnorderedList() {
		if s.Randomizer != randomizers[s.Name] {
			t.Errorf("node %s: tie-breaker drawn again", s.Name)
		}
	}
}

// TestBatchRescoreCachedNodesTieBreak checks that nodes left with equal scores after the last
// chosen node dropped out don't keep the first pod's tie-breakers.
func TestBatchRescoreCachedNodesTieBreak(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	a := &maxNormalizedScorePlugin{name: "a", scoreByNode: map[string]int64{"n0": 50, "n1": 50, "n2": 50}}
	f, lister, err := newScoreBatchTestFramework(ctx, nil, a)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	sig := fwk.PodSignature("sig")
	seen := sets.New[string]()
	// The chance of missing one of 2 equally likely nodes in 100 tries is 2*(1/2)^100.
	for try := range 100 {
		pod1 := blockingPod(fmt.Sprintf("pod1-%d", try))
		nodes := []fwk.NodeInfo{testNodeInfo("n0"), testNodeInfo("n1"), testNodeInfo("n2")}
		lister.nodes = nodes
		state, others := scoreFirstPod(ctx, t, f, pod1, nodes, "n0")
		// The first pod's draws would always put n1 first.
		cached := others.UnorderedList()
		for i := range cached {
			cached[i].Randomizer = 0
			if cached[i].Name == "n1" {
				cached[i].Randomizer = math.MaxInt
			}
		}
		batch := newOpportunisticBatch(f, false, time.Minute)
		batch.StoreScheduleResults(ctx, pod1, state, sig, "", "n0", framework.NewSortedScoredNodes(cached), 1)

		lister.nodes = nodeInfoLister{testNodeInfo("n0", pod1), testNodeInfo("n1"), testNodeInfo("n2")}
		hint := batch.GetNodeHint(ctx, blockingPod(fmt.Sprintf("pod2-%d", try)), sig, framework.NewCycleState(), 2)
		if hint == "" {
			t.Fatalf("try %d: no hint", try)
		}
		seen.Insert(hint)
		if seen.Len() == 2 {
			return
		}
	}
	t.Errorf("expected both tied nodes to be hinted, got %v", sets.List(seen))
}

// TestBatchPreScoreSkipThenSuccess covers a plugin whose PreScore skipped the first pod but not a
// later one: the cached nodes have no raw score of that plugin, so the batch is flushed instead of
// normalizing empty scores.
func TestBatchPreScoreSkipThenSuccess(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	a := &maxNormalizedScorePlugin{name: "a", scoreByNode: map[string]int64{"n0": 10, "n1": 20, "n2": 30}}
	b := &maxNormalizedScorePlugin{name: "b", scoreByNode: map[string]int64{"n0": 10, "n1": 20, "n2": 30}, skipPreScore: 1}
	f, lister, err := newScoreBatchTestFramework(ctx, nil, a, b)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	pod1 := nonBlockingPod("pod1")
	nodes := []fwk.NodeInfo{testNodeInfo("n0"), testNodeInfo("n1"), testNodeInfo("n2")}
	lister.nodes = nodes
	state, others := scoreFirstPod(ctx, t, f, pod1, nodes, "n0")
	for _, s := range others.UnorderedList() {
		if len(s.RawScores) != 1 {
			t.Fatalf("node %s: got raw scores %v, want only plugin a's", s.Name, s.RawScores)
		}
	}
	batch := newOpportunisticBatch(f, false, time.Minute)
	sig := fwk.PodSignature("sig")
	batch.StoreScheduleResults(ctx, pod1, state, sig, "", "n0", others, 1)
	if batch.state == nil {
		t.Fatal("no batch was started")
	}

	// n0 stays feasible, so it is scored again with both plugins and normalized with the cache.
	lister.nodes = nodeInfoLister{testNodeInfo("n0", pod1), testNodeInfo("n1"), testNodeInfo("n2")}
	resetBatchMetrics()
	if hint := batch.GetNodeHint(ctx, nonBlockingPod("pod2"), sig, framework.NewCycleState(), 2); hint != "" {
		t.Errorf("hint: got %q, want none", hint)
	}
	if batch.state != nil {
		t.Error("the batch wasn't flushed")
	}
	assertBatchCounters(t, f.ProfileName(), map[string]int{metrics.BatchAttemptNoHint: 1},
		map[string]int{metrics.BatchFlushNormalizeError: 1}, 1)
}

func TestCachedNodeScores(t *testing.T) {
	full := []fwk.NodePluginScores{
		{Name: "n1", RawScores: []fwk.PluginScore{{Name: "a", Score: 1}, {Name: "b", Score: 2}, {Name: "c", Score: 5}}},
		// Out of plugin order.
		{Name: "n2", RawScores: []fwk.PluginScore{{Name: "b", Score: 4}, {Name: "a", Score: 3}, {Name: "c", Score: 6}}},
	}
	tests := []struct {
		name      string
		names     []string
		positions []int
		want      []fwk.NodeScoreList
	}{
		{
			name:  "plugins in raw score order",
			names: []string{"a", "b"},
			want: []fwk.NodeScoreList{
				{{Name: "n1", Score: 1}, {Name: "n2", Score: 3}},
				{{Name: "n1", Score: 2}, {Name: "n2", Score: 4}},
			},
		},
		{
			name:      "subset of plugins at their positions",
			names:     []string{"b", "c"},
			positions: []int{1, 2},
			want: []fwk.NodeScoreList{
				{{Name: "n1", Score: 2}, {Name: "n2", Score: 4}},
				{{Name: "n1", Score: 5}, {Name: "n2", Score: 6}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var scratch fwk.NodeScoreList
			for _, s := range []*fwk.NodeScoreList{nil, &scratch, &scratch} {
				got, err := cachedNodeScores(tt.names, tt.positions, full, s)
				if err != nil {
					t.Fatalf("cachedNodeScores: %v", err)
				}
				if diff := cmp.Diff(tt.want, got); diff != "" {
					t.Errorf("per-plugin scores (-want,+got):\n%s", diff)
				}
			}
			if len(scratch) != 4 {
				t.Errorf("scratch has %d entries, want 4", len(scratch))
			}

			// The scratch holds n2's scores from the last call, at the same positions.
			partial := []fwk.NodePluginScores{full[0], {Name: "n2", RawScores: []fwk.PluginScore{{Name: "z", Score: 3}}}}
			if _, err := cachedNodeScores(tt.names, tt.positions, partial, &scratch); err == nil {
				t.Error("expected an error for n2 without the plugins' raw scores")
			}
		})
	}
}

// TestNormalizeCachedScoresColumns checks which columns normalizeCachedScores updates: those of
// plugins with NormalizeScore, and those of rescored plugins without it, whose raw scores changed.
func TestNormalizeCachedScoresColumns(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	a := &maxNormalizedScorePlugin{name: "a"}
	r := rawScorePlugin{&maxNormalizedScorePlugin{name: "r"}}
	f, _, err := newScoreBatchTestFramework(ctx, nil, a, r)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	// r's raw score of n1 changed from 30 to 60 since the scores were weighted; a's raw scores
	// are now normalized without a node that had 100.
	newScores := func() []fwk.NodePluginScores {
		return []fwk.NodePluginScores{
			{
				Name:       "n1",
				RawScores:  []fwk.PluginScore{{Name: "a", Score: 50}, {Name: "r", Score: 60}},
				Scores:     []fwk.PluginScore{{Name: "a", Score: 50}, {Name: "r", Score: 30}, {Name: "extender", Score: 7}},
				TotalScore: 87,
			},
		}
	}
	tests := []struct {
		name     string
		rescored sets.Set[string]
		want     []fwk.PluginScore
		total    int64
	}{
		{
			name:  "no rescore",
			want:  []fwk.PluginScore{{Name: "a", Score: 100}, {Name: "r", Score: 30}, {Name: "extender", Score: 7}},
			total: 137,
		},
		{
			name:     "rescored plugin without NormalizeScore",
			rescored: sets.New("r"),
			want:     []fwk.PluginScore{{Name: "a", Score: 100}, {Name: "r", Score: 60}, {Name: "extender", Score: 7}},
			total:    167,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scores := newScores()
			changed, status := f.normalizeCachedScores(ctx, framework.NewCycleState(), &v1.Pod{}, scores, tt.rescored, nil)
			if !status.IsSuccess() || !changed {
				t.Fatalf("normalizeCachedScores: changed %v, %v", changed, status)
			}
			if diff := cmp.Diff(tt.want, scores[0].Scores); diff != "" {
				t.Errorf("scores (-want,+got):\n%s", diff)
			}
			if scores[0].TotalScore != tt.total {
				t.Errorf("total: got %d, want %d", scores[0].TotalScore, tt.total)
			}
		})
	}

	fOnlyRaw, _, err := newScoreBatchTestFramework(ctx, nil, r)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	scores := []fwk.NodePluginScores{{Name: "n1", RawScores: []fwk.PluginScore{{Name: "r", Score: 60}}, Scores: []fwk.PluginScore{{Name: "r", Score: 30}}, TotalScore: 30}}
	if changed, status := fOnlyRaw.normalizeCachedScores(ctx, framework.NewCycleState(), &v1.Pod{}, scores, nil, nil); !status.IsSuccess() || changed {
		t.Errorf("normalizeCachedScores without NormalizeScore or rescore: changed %v, %v", changed, status)
	}
	if scores[0].Scores[0].Score != 30 || scores[0].TotalScore != 30 {
		t.Errorf("scores changed: %v", scores[0])
	}
}
