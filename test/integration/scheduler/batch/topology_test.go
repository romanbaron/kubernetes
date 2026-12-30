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
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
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
	// perZone counts the new pods per zone.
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
// pile pods into one zone. The pods must spread over the zones exactly as without Opportunistic
// Batching.
//
// Pods with inter-pod affinity are not signed, so they must schedule without batch hints.
func TestBatchingTopologyOnePodPerNode(t *testing.T) {
	tests := []struct {
		name string
		// existingPerZone is the number of matching pods bound to distinct nodes of each zone
		// before the new pods are created.
		existingPerZone []int
		// zoneAntiAffinity gives the pods a preferred pod anti-affinity term on the zone key.
		zoneAntiAffinity bool
		wantSigned       bool
		wantPerZone      map[string]int
		wantBatched      int64
	}{
		{
			name:        "default topology spreading, empty zones",
			wantSigned:  true,
			wantPerZone: map[string]int{"zone-0": 2, "zone-1": 2, "zone-2": 2},
			wantBatched: topologyPods - 1,
		},
		{
			// The first pod's scores prefer every free node of zone-0, so without rescoring the
			// batch would hint zone-0 until its nodes are full.
			name:            "default topology spreading, uneven zones",
			existingPerZone: []int{0, 1, 2},
			wantSigned:      true,
			wantPerZone:     map[string]int{"zone-0": 3, "zone-1": 2, "zone-2": 1},
			wantBatched:     topologyPods - 1,
		},
		{
			name:             "preferred pod anti-affinity on zones",
			zoneAntiAffinity: true,
			wantPerZone:      map[string]int{"zone-0": 2, "zone-1": 2, "zone-2": 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, batching := range []bool{false, true} {
				name := "batching disabled"
				if batching {
					name = "batching enabled"
				}
				t.Run(name, func(t *testing.T) {
					run := runTopologyPods(t, batching, tt.existingPerZone, tt.zoneAntiAffinity)
					t.Logf("new pods per zone %v, %d of %d pods batched", run.perZone, run.batched, topologyPods)
					if !maps.Equal(run.perZone, tt.wantPerZone) {
						t.Errorf("new pods per zone: got %v, want %v", run.perZone, tt.wantPerZone)
					}
					if !batching {
						return
					}
					if run.signed != tt.wantSigned {
						t.Errorf("pods signed: got %v, want %v", run.signed, tt.wantSigned)
					}
					if run.batched != tt.wantBatched {
						t.Errorf("pods placed on a batch hint: got %d, want %d", run.batched, tt.wantBatched)
					}
				})
			}
		})
	}
}

func runTopologyPods(t *testing.T, batching bool, existingPerZone []int, zoneAntiAffinity bool) topologyRun {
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
	// PodTopologySpread derives the default selector from the scheduler's Service lister, and
	// signing doesn't notice a missing Service.
	services := testCtx.InformerFactory.Core().V1().Services().Lister().Services(ns)
	if err := wait.PollUntilContextTimeout(testCtx, 100*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
		_, err := services.Get(svc.Name)
		return err == nil, nil
	}); err != nil {
		t.Fatalf("Waiting for the scheduler to see the Service: %v", err)
	}

	newPod := func(name string) *st.PodWrapper {
		p := st.MakePod().Namespace(ns).Name(name).Label("app", "web").
			Container("image").Res(map[v1.ResourceName]string{v1.ResourceCPU: "600m", v1.ResourceMemory: "100Mi"})
		if zoneAntiAffinity {
			p = p.PodAntiAffinityExists("app", v1.LabelTopologyZone, st.PodAntiAffinityWithPreferredReq)
		}
		return p
	}

	var existing []*v1.Pod
	for z, count := range existingPerZone {
		for n := range count {
			p := newPod(fmt.Sprintf("existing-z%d-%d", z, n)).Node(fmt.Sprintf("node-z%d-%d", z, n)).Obj()
			created, err := cs.CoreV1().Pods(ns).Create(testCtx, p, metav1.CreateOptions{})
			if err != nil {
				t.Fatalf("Creating pod %s: %v", p.Name, err)
			}
			existing = append(existing, created)
		}
	}
	if err := schedulerutils.WaitCachedPodsStable(testCtx, cs, testCtx.Scheduler, existing); err != nil {
		t.Fatalf("Waiting for the existing pods in the scheduler cache: %v", err)
	}

	var pods []*v1.Pod
	for i := range topologyPods {
		pods = append(pods, newPod(fmt.Sprintf("p%d", i)).Obj())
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
