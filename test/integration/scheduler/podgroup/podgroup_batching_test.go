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

package podgroup

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	schedulingapi "k8s.io/api/scheduling/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	schedulerutils "k8s.io/kubernetes/test/integration/scheduler"
	stepsframework "k8s.io/kubernetes/test/integration/scheduler/podgroup/stepsframework"
)

// TestBatchingMatchesUnbatchedSpreading checks that Opportunistic Batching under the default
// scheduler configuration places pods the way scheduling without it does, when a Service selects
// the pods so that the system-default topology spreading applies (#144245).
//
// The nodes are large and the pods small, so resource scores don't tell the nodes apart and only
// spreading does. The zones have different numbers of nodes: spreading by zone then pulls pods
// toward the small zones, while spreading by node alone would fill the large zone. Batching
// rescores the chosen node from the live snapshot, so only the zone counts depend on the batch
// keeping them up to date after each placement. Exact nodes aren't compared, since unbatched scheduling
// breaks score ties at random; the distribution over zones and nodes is.
func TestBatchingMatchesUnbatchedSpreading(t *testing.T) {
	const pods = 12
	nodesPerZone := []int{4, 1, 1}
	nodeCapacity := map[v1.ResourceName]string{v1.ResourceCPU: "1000", v1.ResourceMemory: "1000Gi", v1.ResourcePods: "110"}
	var nodes []*v1.Node
	nodeZone := map[string]string{}
	for z, count := range nodesPerZone {
		for n := range count {
			name := fmt.Sprintf("node-z%d-%d", z, n)
			zone := fmt.Sprintf("zone-%d", z)
			nodes = append(nodes, st.MakeNode().Name(name).Label(hostnameKey, name).Label(v1.LabelTopologyZone, zone).Capacity(nodeCapacity).Obj())
			nodeZone[name] = zone
		}
	}

	workload := st.MakeWorkload().Name("workload").
		PodGroupTemplate(st.MakePodGroupTemplate().Name("t").MinCount(pods).Obj()).Obj()
	podGroup := st.MakePodGroup().Name("pg").WorkloadRef("workload", "t").Priority(200).MinCount(pods).Obj()

	type distribution struct {
		perZone map[string]int
		// perNode holds pod counts per node, sorted, since which node gets which count can differ.
		perNode []int
	}

	run := func(t *testing.T, batching, podGroups, cpg bool) (distribution, int64) {
		featuregatetesting.SetFeatureGatesDuringTest(t, utilfeature.DefaultFeatureGate, featuregatetesting.FeatureOverrides{
			features.OpportunisticBatching:           batching,
			features.GenericWorkload:                 true,
			features.TopologyAwareWorkloadScheduling: cpg,
			features.CompositePodGroup:               cpg,
		})
		testCtx := schedulerutils.InitTestSchedulerWithNS(t, "podgroup-batching",
			scheduler.WithPodMaxBackoffSeconds(0),
			scheduler.WithPodInitialBackoffSeconds(0),
			// Pods are created one by one, about 100ms apart. With the default batch age a pod-by-pod
			// batch would expire every few pods and restart from fresh counts, hiding stale ones.
			scheduler.WithMaxBatchAge(time.Minute))
		ns := testCtx.Namespace()
		cs := testCtx.Client()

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

		var podList []*v1.Pod
		var names []string
		for i := range pods {
			p := st.MakePod().Name(fmt.Sprintf("p%d", i)).Label("app", "web").Container("image")
			if podGroups {
				p = p.PodGroupName("pg").Priority(200)
			}
			podList = append(podList, p.Obj())
			names = append(names, fmt.Sprintf("p%d", i))
		}

		steps := []stepsframework.Step{
			{Name: "Create nodes", CreateNodes: nodes},
		}
		if podGroups {
			steps = append(steps,
				stepsframework.Step{Name: "Create workloads", CreateWorkloads: []*schedulingapi.Workload{workload}},
				stepsframework.Step{Name: "Create the PodGroup", CreatePodGroup: podGroup},
			)
		}
		steps = append(steps,
			stepsframework.Step{Name: "Create the pods", CreatePodsInOrder: podList},
			stepsframework.Step{Name: "Wait for the pods to be scheduled", WaitForPodsScheduled: names},
		)
		if err := stepsframework.RunSteps(testCtx, t, ns, steps); err != nil {
			t.Fatal(err)
		}

		d := distribution{perZone: map[string]int{}}
		perNode := map[string]int{}
		for _, name := range names {
			pod, err := cs.CoreV1().Pods(ns).Get(testCtx, name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			perNode[pod.Spec.NodeName]++
			d.perZone[nodeZone[pod.Spec.NodeName]]++
		}
		for _, n := range nodes {
			d.perNode = append(d.perNode, perNode[n.Name])
		}
		slices.Sort(d.perNode)

		if !batching {
			return d, 0
		}
		getter, ok := testCtx.Scheduler.Profiles["default-scheduler"].(interface{ TotalBatchedPods() int64 })
		if !ok {
			t.Fatal("the default profile doesn't report batched pods")
		}
		return d, getter.TotalBatchedPods()
	}

	modes := []struct {
		name      string
		podGroups bool
		cpg       bool
	}{
		{name: "pod by pod"},
		{name: "PodGroup cycle", podGroups: true},
		{name: "PodGroup cycle with CompositePodGroup enabled", podGroups: true, cpg: true},
	}
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			var unbatched, batched distribution
			t.Run("batching disabled", func(t *testing.T) {
				unbatched, _ = run(t, false, m.podGroups, m.cpg)
			})
			t.Run("batching enabled", func(t *testing.T) {
				var n int64
				batched, n = run(t, true, m.podGroups, m.cpg)
				t.Logf("%d of %d pods batched", n, pods)
				if n == 0 {
					t.Error("no pods batched; the comparison wouldn't exercise batching")
				}
			})
			if t.Failed() {
				return
			}
			t.Logf("per zone %v / %v, per node %v / %v (batching disabled / enabled)",
				unbatched.perZone, batched.perZone, unbatched.perNode, batched.perNode)
			if !maps.Equal(unbatched.perZone, batched.perZone) || !slices.Equal(unbatched.perNode, batched.perNode) {
				t.Errorf("placements differ:\n  batching disabled: per zone %v, per node %v\n  batching enabled:  per zone %v, per node %v",
					unbatched.perZone, unbatched.perNode, batched.perZone, batched.perNode)
			}
		})
	}
}
