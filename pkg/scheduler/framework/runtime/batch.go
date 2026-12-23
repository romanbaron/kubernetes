/*
Copyright 2025 The Kubernetes Authors.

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
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sync/atomic"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
)

// batchHandle is the subset of framework.Framework that OpportunisticBatch requires.
type batchHandle interface {
	ProfileName() string
	SnapshotSharedLister() fwk.SharedLister
	NominatedNodeName(pod *v1.Pod) string
	RunFilterPlugins(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) *fwk.Status
	RunRankNodesPlugins(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodes []fwk.NodeInfo) ([]framework.NodeWithRank, *fwk.Status)
	RunPreScorePlugins(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodes []fwk.NodeInfo) *fwk.Status
	RunPreScorePluginsExcept(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodes []fwk.NodeInfo, except sets.Set[string]) *fwk.Status
	runRawScorePluginsWithStates(ctx context.Context, states scoreStates, pod *v1.Pod, nodeInfo fwk.NodeInfo) ([]fwk.PluginScore, *fwk.Status)
	normalizeScoresWithStates(ctx context.Context, states scoreStates, pod *v1.Pod, scores []fwk.NodePluginScores, scratch *fwk.NodeScoreList) *fwk.Status
	HasClusterStateSignPlugins() bool
	PreScoreExtensionPlugins() []framework.PreScoreExtensions
	RescorePluginRawScores(ctx context.Context, state fwk.CycleState, pod *v1.Pod, pluginName string, nodes []fwk.NodeInfo, scores []fwk.NodePluginScores) *fwk.Status
	normalizeCachedScores(ctx context.Context, state fwk.CycleState, pod *v1.Pod, scores []fwk.NodePluginScores, active []string, rescored sets.Set[string], scratch *fwk.NodeScoreList) (bool, *fwk.Status)
	activeScorePlugins(pod *v1.Pod, state fwk.CycleState) []string
}

// OpportunisticBatching caches results from filtering and scoring when possible to optimize
// scheduling of common pods.
type OpportunisticBatch struct {
	state       *batchState
	lastCycle   schedulingCycle
	handle      batchHandle
	maxBatchAge time.Duration
	disabled    bool

	// ranksInvalidated tells that a plugin reported changed node ranks since the last hint.
	// Unlike the rest of the batch it is atomic, because plugins may report from binding cycles.
	ranksInvalidated atomic.Bool

	// normalizeScratch is reused by every normalization of the cached nodes, which would otherwise
	// allocate a list per plugin over all of them for each pod.
	normalizeScratch fwk.NodeScoreList

	// Used primarily for tests, count the total pods we
	// have successfully batched.
	batchedPods int64

	genericWorkloadEnabled bool
}

type batchState struct {
	signature fwk.PodSignature
	// clusterSignature is the first pod's cluster-state signature, from its attempt's memo: the
	// cluster state its PreFilter and PreScore read.
	clusterSignature fwk.PodSignature
	sortedNodes      framework.SortedScoredNodes
	// activeScorePlugins are the score plugins that scored the cached nodes, in the order of every
	// cached node's RawScores. A node scored again must be scored by the same plugins, or the
	// cached nodes can't be normalized together.
	activeScorePlugins []string
	creationTime       time.Time
	// hintPending is set when GetNodeHint pops a candidate from sortedNodes and
	// cleared when StoreScheduleResults commits the result. If a pod fails after
	// popping a hint without calling StoreScheduleResults, the next GetNodeHint
	// flushes the batch instead of skipping the popped candidate.
	hintPending bool
	// cycleState is a clone of the first pod's CycleState after its PreScore and Score. The
	// plugins in extensions score with it, and their AddPodToPreScoreState keeps their PreScore
	// state in it up to date with the batch's placements. The other plugins' state in it stays the first pod's, which
	// their NormalizeScore reads when the cached scores are normalized again without PreScore. It
	// is nil if StoreScheduleResults got no state.
	cycleState fwk.CycleState
	// extensions are the plugins with PreScoreExtensions that PreScore didn't skip for the first
	// pod.
	extensions []framework.PreScoreExtensions
	// skippedExtensions are the plugins with PreScoreExtensions that PreScore skipped for the
	// first pod. They stay skipped for Score for the whole batch, and their PreScore doesn't run
	// again.
	skippedExtensions sets.Set[string]
	// needsRescore holds the plugins in extensions for which an AddPodToPreScoreState since the
	// last rescoring reported that the other cached nodes' raw scores may have changed.
	needsRescore sets.Set[string]
}

type schedulingCycle struct {
	cycleCount int64
	chosenNode string
	// podUID identifies the pod placed on chosenNode, so the next cycle can verify it is
	// still in the snapshot before trusting state that counted it.
	podUID types.UID
}

const (
	// DefaultMaxBatchAge defines the default maximum duration a batch state is considered valid.
	DefaultMaxBatchAge = 500 * time.Millisecond
)

// SetDisabled disables or re-enables opportunistic batching and clears any cached batch state.
func (b *OpportunisticBatch) SetDisabled(disabled bool) {
	if b == nil {
		return
	}
	b.disabled = disabled
	b.flush()
}

// IsDisabled reports whether opportunistic batching is currently disabled.
func (b *OpportunisticBatch) IsDisabled() bool {
	return b == nil || b.disabled
}

// flush drops the cached results without counting a flush in the metrics. It is meant for
// callers whose cluster view changes (such as switching placements) or that revert tentative
// reservations after a failed evaluation: nothing is wrong with the results, they just no
// longer describe the snapshot state.
func (b *OpportunisticBatch) flush() {
	if b == nil {
		return
	}
	b.state = nil
	b.lastCycle = schedulingCycle{}
	b.ranksInvalidated.Store(false)
}

// InvalidateNodeRanks records that node ranks may have changed since a RankNodes plugin
// returned them. Safe for concurrent use.
func (b *OpportunisticBatch) InvalidateNodeRanks() {
	if b == nil {
		return
	}
	b.ranksInvalidated.Store(true)
}

// GetNodeHint provides a hint for the pod based on the filtering and scoring results of previous cycles. Caching works
// only for consecutive pods with the same signature (pods of one PodGroup scheduling cycle also qualify). The node
// chosen for the previous pod is re-checked first: if it is still feasible it is ranked and rescored and competes with
// the cached candidates, otherwise the cached order is reused as it stands. A feasible node that now ranks behind
// every cached candidate is left out as well, because the cache may lack feasible nodes that rank ahead of it. Returns
// "" and drops the state when it can't be used.
func (b *OpportunisticBatch) GetNodeHint(ctx context.Context, pod *v1.Pod, signature fwk.PodSignature, state fwk.CycleState, cycleCount int64) string {
	if b.disabled {
		return ""
	}
	logger := klog.FromContext(ctx)
	var hint string

	startTime := time.Now()
	defer func() {
		hinted := "hint"
		if hint == "" {
			hinted = "no_hint"
			metrics.BatchAttemptStats.WithLabelValues(b.handle.ProfileName(), metrics.BatchAttemptNoHint).Inc()
			logger.V(4).Info("OpportunisticBatch no node hint available for pod",
				"profile", b.handle.ProfileName(), "pod", klog.KObj(pod), "cycleCount", cycleCount)
		}
		metrics.GetNodeHintDuration.WithLabelValues(hinted, b.handle.ProfileName()).Observe(metrics.SinceInSeconds(startTime))
	}()

	// Invalidations are taken even when there is nothing to drop,
	// so that they can't hit a state that is created after them.
	ranksInvalidated := b.ranksInvalidated.Swap(false)

	// If we don't have state that we can use, then return an empty hint.
	// The state is dropped, otherwise the following pods would find it unusable again and
	// report the same incompatibility.
	if !b.batchStateCompatible(ctx, pod, signature, state, cycleCount, ranksInvalidated) {
		b.state = nil
		return ""
	}

	// Re-check the previously chosen node and rank and re-score it if still feasible.
	if !b.refreshHintCandidates(ctx, pod, cycleCount, state) {
		b.state = nil
		return ""
	}

	// Otherwise, pop the head of the list in our state and return it as
	// a hint. Also record it in our data to compare on storage.
	hint = b.state.sortedNodes.Pop().Name
	b.state.hintPending = true
	logger.V(3).Info("OpportunisticBatch provided node hint",
		"profile", b.handle.ProfileName(), "pod", klog.KObj(pod), "cycleCount", cycleCount, "hint", hint,
		"remainingNodes", b.state.sortedNodes.Len())

	return hint
}

// StoreScheduleResults stores results from scheduling for use as a batch later.
func (b *OpportunisticBatch) StoreScheduleResults(ctx context.Context, pod *v1.Pod, state fwk.CycleState, signature fwk.PodSignature, hintedNode, chosenNode string, otherNodes framework.SortedScoredNodes, cycleCount int64) {
	if b.disabled {
		return
	}
	logger := klog.FromContext(ctx)

	defer metrics.StoreScheduleResultsDuration.ObserveSince(time.Now(), b.handle.ProfileName())()
	// Set our cycle information for next time.
	b.lastCycle = schedulingCycle{
		cycleCount: cycleCount,
		chosenNode: chosenNode,
	}
	if pod != nil {
		b.lastCycle.podUID = pod.UID
	}
	logger.V(4).Info("OpportunisticBatch set cycle state",
		"profile", b.handle.ProfileName(), "cycleCount", cycleCount, "hintedNode", hintedNode, "chosenNode", chosenNode)

	if hintedNode == chosenNode {
		if b.state != nil {
			b.state.hintPending = false
		}
		logger.V(4).Info("OpportunisticBatch skipping set state because hint was provided",
			"profile", b.handle.ProfileName(), "cycleCount", cycleCount, "chosenNode", chosenNode)
		metrics.BatchAttemptStats.WithLabelValues(b.handle.ProfileName(), metrics.BatchAttemptHintUsed).Inc()
		b.batchedPods++
		if reason, err := b.addPod(ctx, pod, chosenNode); reason != "" {
			b.logUnusableState(logger, cycleCount, reason, err)
			b.state = nil
		}
		return
	}

	// Only store new results if we didn't give a hint or it wasn't used.
	// Track the somewhat unusual case where we gave a hint and it wasn't used.
	if hintedNode != "" {
		metrics.BatchAttemptStats.WithLabelValues(b.handle.ProfileName(), metrics.BatchAttemptHintNotUsed).Inc()
		logger.V(4).Info("OpportunisticBatch hint not used",
			"profile", b.handle.ProfileName(), "cycleCount", b.lastCycle.cycleCount, "hint", hintedNode, "chosen", chosenNode)
	}

	// If this pod is batchable, set our results as state.
	// We will check this against the next pod when we give the
	// next hint.
	if signature != nil && otherNodes != nil && otherNodes.Len() > 0 {
		if pod == nil {
			// Cluster-state signers and AddPodToPreScoreState need the pod.
			metrics.StoreScheduleResultsTotal.WithLabelValues(b.handle.ProfileName(), metrics.StoreResultBatchRefused).Inc()
			b.state = nil
			return
		}
		// The attempt's PreFilter and PreScore read the cluster state from the same memo, so the
		// batch's PreScore state matches the signature it is stored under.
		clusterSignature := b.clusterSignature(ctx, state, pod)
		if clusterSignature == nil {
			metrics.StoreScheduleResultsTotal.WithLabelValues(b.handle.ProfileName(), metrics.StoreResultBatchRefused).Inc()
			b.state = nil
			return
		}
		b.state = &batchState{
			signature:          signature,
			clusterSignature:   clusterSignature,
			sortedNodes:        otherNodes,
			activeScorePlugins: scorePluginNames(otherNodes),
			creationTime:       time.Now(),
		}
		if !b.initPreScoreExtensions(state) {
			metrics.StoreScheduleResultsTotal.WithLabelValues(b.handle.ProfileName(), metrics.StoreResultBatchRefused).Inc()
			b.state = nil
			return
		}
		// The first pod's PreScore state doesn't include the first pod; count its placement.
		if reason, err := b.addPod(ctx, pod, chosenNode); reason != "" {
			logger.V(4).Info("OpportunisticBatch refused to start a batch because the first pod's placement can't be counted",
				"profile", b.handle.ProfileName(), "cycleCount", cycleCount, "reason", reason, "err", err)
			metrics.StoreScheduleResultsTotal.WithLabelValues(b.handle.ProfileName(), metrics.StoreResultBatchRefused).Inc()
			b.state = nil
			return
		}
		metrics.StoreScheduleResultsTotal.WithLabelValues(b.handle.ProfileName(), metrics.StoreResultStored).Inc()
		if loggerV := logger.V(6); loggerV.Enabled() {
			loggerV.Info("OpportunisticBatch set batch information",
				"profile", b.handle.ProfileName(), "signature", b.state.signature, "nodes", otherNodes.Len(), "cycleCount", cycleCount)
		} else {
			logger.V(4).Info("OpportunisticBatch set batch information",
				"profile", b.handle.ProfileName(), "nodes", otherNodes.Len(), "cycleCount", cycleCount)
		}
	} else {
		result := metrics.StoreResultEmptyList
		if signature == nil {
			result = metrics.StoreResultPodNotBatchable
		}
		metrics.StoreScheduleResultsTotal.WithLabelValues(b.handle.ProfileName(), result).Inc()
		b.state = nil
	}
}

// logUnusableState our batch state because we can't keep it up to date.
// Record the reason for our invalidation in the stats.
func (b *OpportunisticBatch) logUnusableState(logger klog.Logger, cycleCount int64, reason string, err ...error) {
	metrics.BatchCacheFlushed.WithLabelValues(b.handle.ProfileName(), reason).Inc()
	keysAndValues := []any{"profile", b.handle.ProfileName(), "cycleCount", cycleCount, "reason", reason}
	if joinedErr := errors.Join(err...); joinedErr != nil {
		keysAndValues = append(keysAndValues, "err", joinedErr)
	}
	logger.V(4).Info("OpportunisticBatch found unusable state", keysAndValues...)
}

// batchStateCompatible checks whether the cached batch state is still valid for the new pod.
// ranksInvalidated tells whether a plugin reported changed node ranks since the last hint.
func (b *OpportunisticBatch) batchStateCompatible(ctx context.Context, pod *v1.Pod, signature fwk.PodSignature,
	state fwk.CycleState, cycleCount int64, ranksInvalidated bool) bool {
	// Just return if we don't have any state to use.
	if b.stateEmpty() {
		return false
	}
	logger := klog.FromContext(ctx)

	// In this case, a previous pod was scheduled by another profile or failed to schedule
	// (including popping a hint without committing a result in StoreScheduleResults),
	// meaning we can't use the state anymore.
	sameCycleAllowed := b.genericWorkloadEnabled && cycleCount == b.lastCycle.cycleCount
	if b.state.hintPending || (cycleCount != b.lastCycle.cycleCount+1 && !sameCycleAllowed) {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushPodSkipped)
		return false
	}

	// Pods with a nominated node should bypass opportunistic batching.
	if b.handle.NominatedNodeName(pod) != "" {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushPodNominated)
		return false
	}

	// If the new pod is incompatible with the current state, throw the state away.
	if signature == nil || !bytes.Equal(signature, b.state.signature) {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushPodIncompatible)
		return false
	}

	// If the state is too old, throw the state away. This is to avoid
	// cases where we either have huge numbers of compatible pods in a
	// row or we have a long wait between pods.
	if time.Now().After(b.state.creationTime.Add(b.maxBatchAge)) {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushExpired)
		return false
	}

	// Ranked batches belong to one PodGroup scheduling cycle and hold only while no
	// plugin reported changed node ranks.
	if b.state.sortedNodes.Ranked() {
		if !state.IsPodGroupSchedulingCycle() || cycleCount != b.lastCycle.cycleCount || ranksInvalidated {
			b.logUnusableState(logger, cycleCount, metrics.BatchFlushRankInvalidated)
			return false
		}
	}

	// Signed last: it reads the cluster state, which costs more than the checks above.
	if clusterSignature := b.clusterSignature(ctx, state, pod); clusterSignature == nil || !bytes.Equal(clusterSignature, b.state.clusterSignature) {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushClusterStateMismatch)
		return false
	}

	// Our state matches with our new pod and is useable
	return true
}

// clusterSignature returns the pod's cluster-state signature from the attempt's memo in state.
// Without a memo it returns nil, which refuses the batch, unless the profile signs no cluster
// state: signing the listers now could key the batch by a cluster state that the pod's PreFilter
// and PreScore didn't see.
func (b *OpportunisticBatch) clusterSignature(ctx context.Context, state fwk.CycleState, pod *v1.Pod) fwk.PodSignature {
	if signature, _, ok := framework.ResolveClusterState(ctx, state); ok {
		return signature
	}
	if b.handle.HasClusterStateSignPlugins() {
		klog.FromContext(ctx).V(4).Info("OpportunisticBatch found no cluster-state memo for the scheduling attempt",
			"profile", b.handle.ProfileName(), "pod", klog.KObj(pod))
		return nil
	}
	return fwk.PodSignature{}
}

// refreshHintCandidates checks if the last chosen node is still feasible for the new pod,
// and if so, rescores it and adds it back into the candidate list so it can compete for the
// next hint. A node that now ranks behind every cached candidate is not added back, because
// the cache may lack feasible nodes that rank ahead of it. Returns false if the node is
// missing or rescoring fails.
func (b *OpportunisticBatch) refreshHintCandidates(ctx context.Context, pod *v1.Pod, cycleCount int64,
	state fwk.CycleState) bool {
	logger := klog.FromContext(ctx)
	lastChosenNode, err := b.handle.SnapshotSharedLister().NodeInfos().Get(b.lastCycle.chosenNode)
	if lastChosenNode == nil || err != nil {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushNodeMissing, err)
		return false
	}
	// PreScoreExtensions counted the previous pod at store time. If it never landed or was
	// reverted, the counts are wrong, so don't trust the batch. Only the previous pod is
	// checked: an earlier batch pod that later fails to bind stays counted until the batch
	// ends, which, like other cluster changes during a batch, only skews scores, and the
	// hinted node is always filtered again.
	if b.hasPreScoreExtensions() && b.lastCycle.podUID != "" && !nodeHasPod(lastChosenNode, b.lastCycle.podUID) {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushPrevPodMissing)
		return false
	}

	status := b.handle.RunFilterPlugins(ctx, state, pod, lastChosenNode)
	if status.IsSuccess() {
		// The last chosen node is still feasible: rescore it so it can compete
		// against the cached candidates for the next hint.
		return b.rescoreHintedNode(ctx, pod, state, cycleCount, lastChosenNode)
	}
	if !status.IsRejected() {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushFilterError, status.AsError())
		return false
	}
	return b.rescoreCachedNodes(ctx, pod, state, cycleCount, nil)
}

// scorePluginNames returns the names of the plugins that scored the nodes, which were all scored
// by the same plugins in one scheduling cycle.
func scorePluginNames(nodes framework.SortedScoredNodes) []string {
	list := nodes.UnorderedList()
	if len(list) == 0 {
		return nil
	}
	names := make([]string, len(list[0].RawScores))
	for i, raw := range list[0].RawScores {
		names[i] = raw.Name
	}
	return names
}

func nodeHasPod(nodeInfo fwk.NodeInfo, uid types.UID) bool {
	for _, p := range nodeInfo.GetPods() {
		if p.GetPod().UID == uid {
			return true
		}
	}
	return false
}

// initPreScoreExtensions keeps the first pod's state, which StoreScheduleResults gets right after
// the pod's PreScore and Score, and sets up the batch's PreScoreExtensions from it. It returns
// false if there are PreScoreExtensions but no state to seed them from.
func (b *OpportunisticBatch) initPreScoreExtensions(state fwk.CycleState) bool {
	if state != nil {
		b.state.cycleState = state.Clone()
		// The clone outlives the first pod's attempt, so it must not keep that attempt's cluster
		// state.
		framework.DropClusterStateMemo(b.state.cycleState)
	}
	plugins := b.handle.PreScoreExtensionPlugins()
	if len(plugins) == 0 {
		return true
	}
	if state == nil {
		return false
	}
	skipped := state.GetSkipScorePlugins()
	for _, pl := range plugins {
		if skipped.Has(pl.Name()) {
			if b.state.skippedExtensions == nil {
				b.state.skippedExtensions = sets.New[string]()
			}
			b.state.skippedExtensions.Insert(pl.Name())
			continue
		}
		b.state.extensions = append(b.state.extensions, pl)
	}
	if len(b.state.extensions) > 0 {
		b.state.needsRescore = sets.New[string]()
	}
	return true
}

// hasPreScoreExtensions reports whether the current batch updates PreScore state per placement.
func (b *OpportunisticBatch) hasPreScoreExtensions() bool {
	return b.state != nil && len(b.state.extensions) > 0
}

// addPod counts the placement in the batch's PreScore state. If the node can't be found or a
// plugin can't count the pod, the state can't be kept right: it returns the flush reason and the
// caller drops the batch.
func (b *OpportunisticBatch) addPod(ctx context.Context, pod *v1.Pod, nodeName string) (reason string, err error) {
	if pod == nil || !b.hasPreScoreExtensions() {
		return "", nil
	}
	nodeInfo, err := b.handle.SnapshotSharedLister().NodeInfos().Get(nodeName)
	if err != nil || nodeInfo == nil {
		return metrics.BatchFlushNodeMissing, err
	}
	for _, e := range b.state.extensions {
		rescoreOtherNodes, status := e.AddPodToPreScoreState(ctx, b.state.cycleState, pod, nodeInfo)
		if !status.IsSuccess() {
			return metrics.BatchFlushAddPodError, fmt.Errorf("plugin %q AddPodToPreScoreState returned %s: %s", e.Name(), status.Code(), status.Message())
		}
		if rescoreOtherNodes {
			b.state.needsRescore.Insert(e.Name())
		}
	}
	return "", nil
}

// rescoreCachedNodes updates the cached candidates once the last chosen node has left them. The
// PreScoreExtensions plugins whose placements changed the other nodes' raw scores score every
// cached node again with the batch's CycleState. The columns of those plugins and of every plugin
// with NormalizeScore are then normalized again over the remaining nodes, without running Score:
// they were normalized together with the node that left, which skews max-based normalizers. The
// nodes are sorted again with new tie-breakers, unless no column changed. ranks, if not nil, are
// the cached nodes' new ranks in the order of sortedNodes.UnorderedList, and the nodes are sorted
// again by them even if no column changed.
func (b *OpportunisticBatch) rescoreCachedNodes(ctx context.Context, pod *v1.Pod, state fwk.CycleState, cycleCount int64, ranks []int) bool {
	logger := klog.FromContext(ctx)
	newRanks := ranks != nil
	if !newRanks {
		ranks = b.state.sortedNodes.UnorderedRanks()
	}
	var scores []fwk.NodePluginScores
	var rescored sets.Set[string]
	if b.state.needsRescore.Len() > 0 {
		var nodeInfos []fwk.NodeInfo
		var ok bool
		nodeInfos, scores, ok = b.resolveCachedCandidates()
		if !ok {
			b.logUnusableState(logger, cycleCount, metrics.BatchFlushNodeMissing)
			return false
		}
		for _, e := range b.state.extensions {
			if !b.state.needsRescore.Has(e.Name()) {
				continue
			}
			if status := b.handle.RescorePluginRawScores(ctx, b.state.cycleState, pod, e.Name(), nodeInfos, scores); !status.IsSuccess() {
				b.logUnusableState(logger, cycleCount, metrics.BatchFlushRescoreError, status.AsError())
				return false
			}
		}
		rescored = b.state.needsRescore.Clone()
		b.state.needsRescore.Clear()
	} else {
		// The cached scores are updated in place, which is fine: a failure drops the batch.
		scores = b.state.sortedNodes.UnorderedList()
	}
	normalizeState := b.state.cycleState
	if normalizeState == nil {
		normalizeState = state
	}
	changed, status := b.handle.normalizeCachedScores(ctx, normalizeState, pod, scores, b.state.activeScorePlugins, rescored, &b.normalizeScratch)
	if !status.IsSuccess() {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushNormalizeError, status.AsError())
		return false
	}
	if changed {
		redrawTieBreakers(scores)
	} else if !newRanks {
		// No score depends on the other nodes, so the order without the dropped node holds.
		return true
	}
	b.state.sortedNodes = framework.NewSortedRankedNodes(scores, ranks)
	return true
}

// redrawTieBreakers draws a new Randomizer for every candidate. Keeping the old draws while the
// highest one is popped again and again would ratchet the cached maximum down toward 0 and bias
// ties toward nodes with fresh draws, like a rescored node.
func redrawTieBreakers(scores []fwk.NodePluginScores) {
	for i := range scores {
		scores[i].Randomizer = rand.Int()
	}
}

// rescoreHintedNode re-runs Score() for the last chosen node. It adds the node back into the candidate
// list with fresh scores, ranks and re-normalizes across all candidates, then rebuilds the sorted list.
// A node that now ranks behind every cached candidate is left out and the sorted list stays as it is.
//
// The PreScoreExtensions plugins score with the batch's CycleState, which holds their up-to-date
// PreScore state. Every other plugin runs PreScore again into a clone of the pod's own CycleState
// and scores with that; it never reads or writes the batch's CycleState.
func (b *OpportunisticBatch) rescoreHintedNode(ctx context.Context, pod *v1.Pod, state fwk.CycleState, cycleCount int64,
	lastChosenNodeInfo fwk.NodeInfo) bool {
	logger := klog.FromContext(ctx)
	defer metrics.BatchRescoreDuration.ObserveSince(time.Now(), b.handle.ProfileName())()
	metrics.BatchRescoreAttempts.WithLabelValues(b.handle.ProfileName()).Inc()

	nodeInfos, filteredScores, ok := b.resolveCachedCandidates()
	if !ok {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushNodeMissing)
		return false
	}
	// PreScore must be called with full candidate set, including the node being rescored.
	nodeInfos = append(nodeInfos, lastChosenNodeInfo)

	// Clone the live CycleState so writes from the rescore path don't leak back.
	rescoreState := state.Clone()

	var ranks []int
	if b.state.sortedNodes.Ranked() {
		// Taking the previous pod may have changed the rank of the node. Ranks from different
		// RankNodes calls can't be compared, hence all candidates are ranked together.
		var status *fwk.Status
		ranks, status = b.rankCandidates(ctx, pod, rescoreState, nodeInfos)
		if !status.IsSuccess() {
			b.logUnusableState(logger, cycleCount, metrics.BatchFlushRankError, status.AsError())
			return false
		}
		if len(ranks) == 0 {
			b.logUnusableState(logger, cycleCount, metrics.BatchFlushRankInvalidated)
			return false
		}
		if len(ranks) > 1 {
			maxCachedRank := slices.Max(ranks[:len(ranks)-1])
			if ranks[len(ranks)-1] > maxCachedRank {
				// Cached ranked batches may hold only a prefix of feasible ranks (e.g. due
				// to numNodesToFind), so reinserting a demoted node worse than
				// all remaining cached candidates could schedule it ahead of uncached
				// intermediate ranks. Leaving the node out preserves the cached prefix and
				// falls back to a full search once it drains. The cached nodes still need
				// the previous pod counted and the ranks they were just given.
				return b.rescoreCachedNodes(ctx, pod, state, cycleCount, ranks[:len(ranks)-1])
			}
		}
	}

	except := b.state.skippedExtensions.Clone()
	states := scoreStates{def: rescoreState}
	if b.hasPreScoreExtensions() {
		states.byPlugin = make(map[string]fwk.CycleState, len(b.state.extensions))
		for _, e := range b.state.extensions {
			except.Insert(e.Name())
			states.byPlugin[e.Name()] = b.state.cycleState
		}
	}
	status := b.handle.RunPreScorePluginsExcept(ctx, rescoreState, pod, nodeInfos, except)
	if !status.IsSuccess() {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushPreScoreError, status.AsError())
		return false
	}
	if b.state.skippedExtensions.Len() > 0 {
		rescoreState.SetSkipScorePlugins(rescoreState.GetSkipScorePlugins().Union(b.state.skippedExtensions))
	}
	// A plugin whose PreScore now skips the pod, or no longer does, would score this node but not
	// the cached ones, or the other way around.
	if !slices.Equal(b.handle.activeScorePlugins(pod, rescoreState), b.state.activeScorePlugins) {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushScorePluginsChanged)
		return false
	}

	freshScores, status := b.handle.runRawScorePluginsWithStates(ctx, states, pod, lastChosenNodeInfo)
	if !status.IsSuccess() {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushRescoreError, status.AsError())
		return false
	}

	// Add the last chosen node and its fresh scores so filteredScores
	// stays in sync with nodeInfos, and re-normalize across all candidates.
	filteredScores = append(filteredScores,
		fwk.NodePluginScores{
			Name:      lastChosenNodeInfo.Node().Name,
			RawScores: freshScores,
		},
	)

	// Placements may also have changed the raw scores of some PreScoreExtensions plugins on the
	// cached nodes. The others changed only on the placed node, which was just scored.
	cached := len(nodeInfos) - 1
	for _, e := range b.state.extensions {
		if !b.state.needsRescore.Has(e.Name()) {
			continue
		}
		if status := b.handle.RescorePluginRawScores(ctx, b.state.cycleState, pod, e.Name(), nodeInfos[:cached], filteredScores[:cached]); !status.IsSuccess() {
			b.logUnusableState(logger, cycleCount, metrics.BatchFlushRescoreError, status.AsError())
			return false
		}
	}

	if status := b.handle.normalizeScoresWithStates(ctx, states, pod, filteredScores, &b.normalizeScratch); !status.IsSuccess() {
		b.logUnusableState(logger, cycleCount, metrics.BatchFlushNormalizeError, status.AsError())
		return false
	}

	if b.hasPreScoreExtensions() {
		b.state.needsRescore.Clear()
	}

	redrawTieBreakers(filteredScores)

	b.state.sortedNodes = framework.NewSortedRankedNodes(filteredScores, ranks)
	return true
}

// rankCandidates returns the rank of each of the given nodes, or nil when no RankNodes plugin
// ranks nodes for the pod.
func (b *OpportunisticBatch) rankCandidates(ctx context.Context, pod *v1.Pod, state fwk.CycleState, nodeInfos []fwk.NodeInfo) ([]int, *fwk.Status) {
	rankedNodes, status := b.handle.RunRankNodesPlugins(ctx, state, pod, nodeInfos)
	if !status.IsSuccess() || len(rankedNodes) == 0 {
		return nil, status
	}
	rankByNode := make(map[string]int, len(rankedNodes))
	for _, n := range rankedNodes {
		rankByNode[n.NodeInfo.Node().Name] = n.Rank
	}
	ranks := make([]int, len(nodeInfos))
	for i, nodeInfo := range nodeInfos {
		rank, ok := rankByNode[nodeInfo.Node().Name]
		if !ok {
			return nil, fwk.AsStatus(fmt.Errorf("RankNodes plugins returned no rank for node %q", nodeInfo.Node().Name))
		}
		ranks[i] = rank
	}
	return ranks, nil
}

// resolveCachedCandidates resolves the cached sorted nodes to NodeInfos paired
// with their NodePluginScores. Returns false if any cached node is no longer
// present in the snapshot. The returned scores share their RawScores and Scores
// slices with the cache, so callers that update them in place must drop the batch
// state on failure, which every caller does.
func (b *OpportunisticBatch) resolveCachedCandidates() ([]fwk.NodeInfo, []fwk.NodePluginScores, bool) {
	cached := b.state.sortedNodes.UnorderedList()
	nodeInfos := make([]fwk.NodeInfo, 0, len(cached)+1)
	scores := make([]fwk.NodePluginScores, 0, len(cached)+1)
	lister := b.handle.SnapshotSharedLister().NodeInfos()
	for _, ns := range cached {
		ni, err := lister.Get(ns.Name)
		if err != nil || ni == nil {
			return nil, nil, false
		}
		nodeInfos = append(nodeInfos, ni)
		scores = append(scores, ns)
	}
	return nodeInfos, scores, true
}

// Irritatingly we can end up with a variety of different configurations that are all "empty".
// Rather than trying to normalize all cases when they happen, we just check them all.
func (b *OpportunisticBatch) stateEmpty() bool {
	return b.state == nil || b.state.sortedNodes == nil || b.state.sortedNodes.Len() == 0
}

func newOpportunisticBatch(h batchHandle, genericWorkloadEnabled bool, maxBatchAge time.Duration) *OpportunisticBatch {
	return &OpportunisticBatch{
		handle:                 h,
		genericWorkloadEnabled: genericWorkloadEnabled,
		maxBatchAge:            maxBatchAge,
	}
}
