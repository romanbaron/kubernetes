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
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
)

// checkHandle injects batch-compatibility plugins without registering them in the profile.
type checkHandle struct {
	batchHandle
	plugins []framework.BatchCompatibilityPlugin
}

func (h checkHandle) NewBatchChecks(ctx context.Context, state fwk.CycleState, pod *v1.Pod) (*framework.BatchChecks, bool) {
	return framework.NewBatchChecks(ctx, h.plugins, state, pod)
}

type fakeCheckPlugin struct {
	name   string
	refuse bool
	check  framework.BatchCheck
}

func (pl *fakeCheckPlugin) Name() string { return pl.name }

func (pl *fakeCheckPlugin) SignPod(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return nil, nil
}

func (pl *fakeCheckPlugin) NewBatchCheck(context.Context, fwk.CycleState, *v1.Pod) (framework.BatchCheck, bool) {
	return pl.check, !pl.refuse
}

type fakeCheck struct {
	compatible bool
}

func (c *fakeCheck) Compatible(context.Context, fwk.CycleState, *v1.Pod) bool {
	return c.compatible
}

// fakePreScoreExtension records placements and hands configurableScorePlugin the PreScore state it
// needs.
type fakePreScoreExtension struct {
	fakeCheck
	nodes  []string
	placed []string
}

var _ framework.BatchPreScoreExtension = &fakePreScoreExtension{}

func (e *fakePreScoreExtension) AddPod(_ context.Context, placed *v1.Pod, node fwk.NodeInfo) {
	e.placed = append(e.placed, placed.Name+"@"+node.Node().Name)
}

func (e *fakePreScoreExtension) WritePreScoreState(state fwk.CycleState) {
	seen := preScoreSeenNodes{}
	for _, n := range e.nodes {
		seen[n] = struct{}{}
	}
	state.Write(preScoreStateKey, seen)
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

func scoredNode(name string, score int64) fwk.NodePluginScores {
	return fwk.NodePluginScores{
		Name:       name,
		RawScores:  []fwk.PluginScore{{Name: "configurableScore", Score: score}},
		Scores:     []fwk.PluginScore{{Name: "configurableScore", Score: score}},
		TotalScore: score,
	}
}

// TestBatchCheckCreation covers what the batch does with the outcome of building checks; the
// outcomes themselves are covered by TestNewBatchChecks in the framework package.
func TestBatchCheckCreation(t *testing.T) {
	tests := []struct {
		name      string
		refuse    bool
		wantBatch bool
		wantStore map[string]int
	}{
		{
			name:      "check accepted",
			wantBatch: true,
			wantStore: map[string]int{metrics.StoreResultStored: 1},
		},
		{
			name:      "plugin refuses the first pod",
			refuse:    true,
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
			pl := &fakeCheckPlugin{name: "fakeCheck", refuse: tt.refuse, check: &fakeCheck{compatible: true}}
			batch := newOpportunisticBatch(checkHandle{testFwk.(batchHandle), []framework.BatchCompatibilityPlugin{pl}}, false, time.Minute)

			resetBatchMetrics()
			batch.StoreScheduleResults(ctx, blockingPod("pod1"), framework.NewCycleState(), fwk.PodSignature("sig"), "", "n1", newTestNodes([]string{"n2"}), 1)

			if got := batch.state != nil; got != tt.wantBatch {
				t.Errorf("batch created: got %v, want %v", got, tt.wantBatch)
			}
			assertStoreResults(t, testFwk.ProfileName(), tt.wantStore)
		})
	}
}

func TestBatchCheckCompatible(t *testing.T) {
	tests := []struct {
		name       string
		compatible bool
		wantHint   string
		wantFlush  map[string]int
	}{
		{
			name:       "compatible pod gets the hint",
			compatible: true,
			wantHint:   "n2",
		},
		{
			name:      "incompatible pod flushes the batch",
			wantFlush: map[string]int{metrics.BatchFlushCheckFailed: 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			testFwk, lister, err := newBatchTestFramework(ctx, nil, nil)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			pl := &fakeCheckPlugin{name: "fakeCheck", check: &fakeCheck{compatible: tt.compatible}}
			batch := newOpportunisticBatch(checkHandle{testFwk.(batchHandle), []framework.BatchCompatibilityPlugin{pl}}, false, time.Minute)

			pod1 := blockingPod("pod1")
			sig := fwk.PodSignature("sig")
			batch.StoreScheduleResults(ctx, pod1, framework.NewCycleState(), sig, "", "n1", newTestNodes([]string{"n2"}), 1)
			// pod1 blocks n1 for pod2, so the hint comes straight from the cached list.
			lister.nodes = nodeInfoLister{testNodeInfo("n1", pod1), testNodeInfo("n2")}

			resetBatchMetrics()
			hint := batch.GetNodeHint(ctx, blockingPod("pod2"), sig, framework.NewCycleState(), 2)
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

func TestBatchPreScoreExtension(t *testing.T) {
	tests := []struct {
		name        string
		dropPrevPod bool
		// prevNodeFeasible uses pods that don't block their node, so the previous node is
		// rescored instead of rejected.
		prevNodeFeasible bool
		// podGroupCycle schedules the second pod in the same cycle, as in a PodGroup cycle.
		podGroupCycle bool
		wantHint      string
		wantFlush     map[string]int
		wantRescores  int
		wantPlacedEnd []string
	}{
		{
			// Cached n2 ranks above n3; the rescored nodes reverse that.
			name:          "rescoring re-ranks the cached nodes when the last node is rejected",
			wantHint:      "n3",
			wantPlacedEnd: []string{"pod1@n1", "pod2@n3"},
		},
		{
			// n1 is rescored with the extension's state; the extension plugin's PreScore must not run.
			name:             "rescoring re-ranks the cached nodes when the last node stays feasible",
			prevNodeFeasible: true,
			wantHint:         "n3",
			wantRescores:     1,
			wantPlacedEnd:    []string{"pod1@n1", "pod2@n3"},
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
			scorePl := &configurableScorePlugin{scoreByNode: map[string]int64{"n2": 1, "n3": 9}}
			testFwk, lister, err := newBatchTestFramework(ctx, scorePl, nil)
			if err != nil {
				t.Fatalf("Failed to create framework: %v", err)
			}
			ext := &fakePreScoreExtension{fakeCheck: fakeCheck{compatible: true}, nodes: []string{"n1", "n2", "n3"}}
			pl := &fakeCheckPlugin{name: "configurableScore", check: ext}
			batch := newOpportunisticBatch(checkHandle{testFwk.(batchHandle), []framework.BatchCompatibilityPlugin{pl}}, tt.podGroupCycle, time.Minute)

			newPod := blockingPod
			if tt.prevNodeFeasible {
				newPod = nonBlockingPod
			}
			pod1 := newPod("pod1")
			lister.nodes = nodeInfoLister{testNodeInfo("n1"), testNodeInfo("n2"), testNodeInfo("n3")}
			sig := fwk.PodSignature("sig")
			cached := framework.NewSortedScoredNodes([]fwk.NodePluginScores{scoredNode("n2", 5), scoredNode("n3", 1)})
			batch.StoreScheduleResults(ctx, pod1, framework.NewCycleState(), sig, "", "n1", cached, 1)
			scorePl.preScoreCalls = 0
			if diff := cmp.Diff([]string{"pod1@n1"}, ext.placed); diff != "" {
				t.Fatalf("placements after batch creation (-want,+got):\n%s", diff)
			}

			n1 := testNodeInfo("n1", pod1)
			if tt.dropPrevPod {
				n1 = testNodeInfo("n1")
			}
			lister.nodes = nodeInfoLister{n1, testNodeInfo("n2"), testNodeInfo("n3")}

			resetBatchMetrics()
			pod2 := newPod("pod2")
			cycle := int64(2)
			if tt.podGroupCycle {
				cycle = 1
			}
			hint := batch.GetNodeHint(ctx, pod2, sig, framework.NewCycleState(), cycle)
			if hint != tt.wantHint {
				t.Fatalf("hint: got %q, want %q", hint, tt.wantHint)
			}
			if scorePl.preScoreCalls != 0 {
				t.Errorf("the extension plugin's PreScore ran %d times, want 0", scorePl.preScoreCalls)
			}
			var wantAttempts map[string]int
			if hint == "" {
				wantAttempts = map[string]int{metrics.BatchAttemptNoHint: 1}
			} else {
				batch.StoreScheduleResults(ctx, pod2, framework.NewCycleState(), sig, hint, hint, nil, cycle)
				wantAttempts = map[string]int{metrics.BatchAttemptHintUsed: 1}
			}
			assertBatchCounters(t, testFwk.ProfileName(), wantAttempts, tt.wantFlush, tt.wantRescores)
			if diff := cmp.Diff(tt.wantPlacedEnd, ext.placed); diff != "" {
				t.Errorf("placements (-want,+got):\n%s", diff)
			}
		})
	}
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

func TestRescoreAndNormalizePluginScores(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	testFwk, _, err := newBatchTestFramework(ctx, &configurableScorePlugin{scoreByNode: map[string]int64{"n1": 3}}, nil)
	if err != nil {
		t.Fatalf("Failed to create framework: %v", err)
	}
	f := testFwk.(*frameworkImpl)
	state := framework.NewCycleState()
	state.Write(preScoreStateKey, preScoreSeenNodes{"n1": {}})
	scores := []fwk.NodePluginScores{{
		Name:       "n1",
		RawScores:  []fwk.PluginScore{{Name: "configurableScore", Score: 0}, {Name: "other", Score: 7}},
		Scores:     []fwk.PluginScore{{Name: "configurableScore", Score: 0}, {Name: "other", Score: 7}},
		TotalScore: 7,
	}}

	if status := f.RescorePluginRawScores(ctx, state, &v1.Pod{}, "configurableScore", []fwk.NodeInfo{testNodeInfo("n1")}, scores); !status.IsSuccess() {
		t.Fatalf("RescorePluginRawScores: %v", status)
	}
	if status := f.NormalizePluginScores(ctx, state, &v1.Pod{}, "configurableScore", scores); !status.IsSuccess() {
		t.Fatalf("NormalizePluginScores: %v", status)
	}
	want := []fwk.NodePluginScores{{
		Name:       "n1",
		RawScores:  []fwk.PluginScore{{Name: "configurableScore", Score: 3}, {Name: "other", Score: 7}},
		Scores:     []fwk.PluginScore{{Name: "configurableScore", Score: 3}, {Name: "other", Score: 7}},
		TotalScore: 10,
	}}
	if diff := cmp.Diff(want, scores); diff != "" {
		t.Errorf("scores (-want,+got):\n%s", diff)
	}

	if status := f.NormalizePluginScores(ctx, state, &v1.Pod{}, "missing", scores); status.IsSuccess() {
		t.Error("expected an error for an unknown plugin")
	}
	if status := f.RescorePluginRawScores(ctx, state, &v1.Pod{}, "configurableScore", nil, scores); status.IsSuccess() {
		t.Error("expected an error for mismatched nodes and scores")
	}
}
