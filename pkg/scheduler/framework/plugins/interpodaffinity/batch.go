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
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

var _ framework.ClusterStateSignPlugin = &InterPodAffinity{}

const existingTermLabelsSignerName = "InterPodAffinity.ExistingTermLabels"

// SignPodWithClusterState signs the pod's labels on the keys that existing pods' terms in its namespace
// select on. Two pods without terms of their own are treated the same by this plugin if they have
// the same values on those keys. Required anti-affinity terms only affect Filter, but are included
// so that pods which would fail on many cached nodes don't share a batch.
//
// With IgnorePreferredTermsOfExistingPods, Score is skipped for pods without terms of their own,
// which are the only pods signed, so only the keys of existing pods' required anti-affinity terms,
// which Filter still checks, are signed.
//
// The keys come from the snapshot's index, so signing costs O(keys). Without the index, the pod
// isn't signed: collecting the keys would walk every pod with affinity terms.
func (pl *InterPodAffinity) SignPodWithClusterState(_ context.Context, pod *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	l, ok := pl.sharedLister.(framework.AffinityLabelKeysLister)
	if !ok {
		return nil, fwk.NewStatus(fwk.Unschedulable, "the snapshot keeps no index of affinity label keys")
	}
	var keys sets.Set[string]
	if pl.args.IgnorePreferredTermsOfExistingPods {
		keys = l.RequiredAntiAffinityLabelKeys(pod.Namespace)
	} else {
		keys = l.AffinityLabelKeys(pod.Namespace)
	}
	return []fwk.SignFragment{
		{Key: existingTermLabelsSignerName, Value: project(pod.Labels, keys)},
	}, nil
}

// project keeps "absent" (nil) distinct from "empty" for Exists and DoesNotExist selectors.
func project(podLabels map[string]string, keys sets.Set[string]) map[string]*string {
	out := make(map[string]*string, len(keys))
	for k := range keys {
		if v, ok := podLabels[k]; ok {
			out[k] = &v
		} else {
			out[k] = nil
		}
	}
	return out
}
