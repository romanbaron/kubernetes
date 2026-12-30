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

package batch

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
)

const (
	topologyZones        = 3
	topologyNodesPerZone = 4
	topologyPods         = 6
)

// topologyRun is the outcome of scheduling the pods of one run.
type topologyRun struct {
	perZone map[string]int
	// batched is the number of pods that were placed on a batch hint.
	batched int64
	// signed tells whether the default profile signs the pods.
	signed bool
}

// TestBatchingTopologyOnePodPerNode schedules identical pods, created back to back, on zones
// whose nodes fit one pod each, with the default scheduler configuration and a Service that
// selects the pods. A placement fills its node and changes the spreading scores of every node in
// its zone, so a batch that kept ranking the other cached nodes by the first pod's scores would
// pile pods into a zone. The pods must spread over the zones the same way with and without
// Opportunistic Batching.
//
// Pods with inter-pod affinity are not signed, so they must schedule without batch hints and
// spread the same way as without batching.
func TestBatchingTopologyOnePodPerNode(t *testing.T) {
	tests := []struct {
		name string
		// zoneAntiAffinity gives the pods a preferred pod anti-affinity term on the zone key.
		zoneAntiAffinity bool
		wantSigned       bool
	}{
		{name: "default topology spreading", wantSigned: true},
		{name: "preferred pod anti-affinity on zones", zoneAntiAffinity: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var unbatched, batched topologyRun
			t.Run("batching disabled", func(t *testing.T) {
				unbatched = runTopologyPods(t, false, tt.zoneAntiAffinity)
			})
			t.Run("batching enabled", func(t *testing.T) {
				batched = runTopologyPods(t, true, tt.zoneAntiAffinity)
			})
			if t.Failed() {
				return
			}
			t.Logf("per zone %v / %v (batching disabled / enabled), %d of %d pods batched",
				unbatched.perZone, batched.perZone, batched.batched, topologyPods)

			if batched.signed != tt.wantSigned {
				t.Errorf("pods signed: got %v, want %v", batched.signed, tt.wantSigned)
			}
			if tt.wantSigned && batched.batched == 0 {
				t.Error("no pod was placed on a batch hint; the comparison wouldn't exercise batching")
			}
			if !tt.wantSigned && batched.batched != 0 {
				t.Errorf("%d unsigned pods were placed on a batch hint, want 0", batched.batched)
			}
			if got, limit := zoneSkew(batched.perZone), zoneSkew(unbatched.perZone); got > limit {
				t.Errorf("zone skew with batching %d is worse than without it %d", got, limit)
			}
			if !maps.Equal(unbatched.perZone, batched.perZone) {
				t.Errorf("pods per zone: batching disabled %v, batching enabled %v", unbatched.perZone, batched.perZone)
			}
		})
	}
}

func runTopologyPods(t *testing.T, batching, zoneAntiAffinity bool) topologyRun {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.OpportunisticBatching, batching)
	testCtx := schedulerutils.InitTestSchedulerWithNS(t, "batch-topology",
		// The pods are created faster than this, so batches end only when the pods do.
		scheduler.WithMaxBatchAge(time.Minute))
	ns := testCtx.Namespace()
	cs := testCtx.Client()

	nodeZone := map[string]string{}
	for z := range topologyZones {
		zone := fmt.Sprintf("zone-%d", z)
		for n := range topologyNodesPerZone {
			name := fmt.Sprintf("node-z%d-%d", z, n)
			// The pods request 600m CPU, so each node fits one of them.
			node := st.MakeNode().Name(name).Label(v1.LabelHostname, name).Label(v1.LabelTopologyZone, zone).
				Capacity(map[v1.ResourceName]string{v1.ResourceCPU: "1", v1.ResourceMemory: "4Gi", v1.ResourcePods: "110"}).Obj()
			if _, err := schedulerutils.CreateNode(testCtx, cs, node); err != nil {
				t.Fatalf("Creating node %s: %v", name, err)
			}
			nodeZone[name] = zone
		}
	}
	if err := schedulerutils.WaitForNodesInCache(testCtx, testCtx.Scheduler, len(nodeZone)); err != nil {
		t.Fatal(err)
	}

	svc := &v1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: ns},
		Spec: v1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []v1.ServicePort{{Port: 80, TargetPort: intstr.FromInt32(8080)}},
		},
	}
	if _, err := cs.CoreV1().Services(ns).Create(testCtx, svc, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Creating the Service: %v", err)
	}

	var pods []*v1.Pod
	for i := range topologyPods {
		p := st.MakePod().Namespace(ns).Name(fmt.Sprintf("p%d", i)).Label("app", "web").
			Container("image").Res(map[v1.ResourceName]string{v1.ResourceCPU: "600m", v1.ResourceMemory: "100Mi"})
		if zoneAntiAffinity {
			p = p.PodAntiAffinityExists("app", v1.LabelTopologyZone, st.PodAntiAffinityWithPreferredReq)
		}
		pods = append(pods, p.Obj())
	}

	profile := testCtx.Scheduler.Profiles[v1.DefaultSchedulerName]
	run := topologyRun{
		perZone: map[string]int{},
		signed:  profile.SignPod(testCtx, pods[0]) != nil,
	}
	getter, ok := profile.(interface{ TotalBatchedPods() int64 })
	if !ok {
		t.Fatal("the default profile doesn't report batched pods")
	}
	// The profile has no batch to count with the feature gate off.
	batchedPods := func() int64 {
		if !batching {
			return 0
		}
		return getter.TotalBatchedPods()
	}
	before := batchedPods()

	for _, p := range pods {
		if _, err := cs.CoreV1().Pods(ns).Create(testCtx, p, metav1.CreateOptions{}); err != nil {
			t.Fatalf("Creating pod %s: %v", p.Name, err)
		}
	}
	for _, p := range pods {
		if err := schedulerutils.WaitForPodToSchedule(testCtx, cs, p); err != nil {
			t.Fatalf("Waiting for pod %s to be scheduled: %v", p.Name, err)
		}
		scheduled, err := cs.CoreV1().Pods(ns).Get(testCtx, p.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		run.perZone[nodeZone[scheduled.Spec.NodeName]]++
	}
	run.batched = batchedPods() - before
	return run
}

// zoneSkew is the difference between the most and the fewest pods in a zone, counting empty
// zones.
func zoneSkew(perZone map[string]int) int {
	counts := make([]int, 0, topologyZones)
	for z := range topologyZones {
		counts = append(counts, perZone[fmt.Sprintf("zone-%d", z)])
	}
	return slices.Max(counts) - slices.Min(counts)
}
