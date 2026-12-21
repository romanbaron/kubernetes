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

package framework

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/go-cmp/cmp"
	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
)

type fakeClusterStatePlugin struct {
	name      string
	fragments []fwk.SignFragment
	refuse    bool
	ext       BatchPreScoreExtension
}

func (p *fakeClusterStatePlugin) Name() string { return p.name }

func (p *fakeClusterStatePlugin) SignPod(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return nil, nil
}

func (p *fakeClusterStatePlugin) SignPodWithClusterState(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	if p.refuse {
		return nil, fwk.NewStatus(fwk.Unschedulable, "refused")
	}
	return p.fragments, nil
}

func (p *fakeClusterStatePlugin) NewBatchPreScoreExtension(context.Context, fwk.CycleState, *v1.Pod, ClusterStateFragments) (BatchPreScoreExtension, bool) {
	return p.ext, !p.refuse
}

type nopPreScoreExtension struct{}

func (nopPreScoreExtension) AddPod(context.Context, *v1.Pod, fwk.NodeInfo) {}
func (nopPreScoreExtension) WritePreScoreState(fwk.CycleState)             {}

func TestSignPodWithClusterState(t *testing.T) {
	tests := []struct {
		name    string
		plugins []fwk.ClusterStateSignPlugin
		want    fwk.PodSignature
	}{
		{
			name: "no plugins: empty, non-nil signature",
			want: fwk.PodSignature{},
		},
		{
			name: "fragments of all plugins, keys sorted",
			plugins: []fwk.ClusterStateSignPlugin{
				&fakeClusterStatePlugin{name: "b", fragments: []fwk.SignFragment{{Key: "b.key", Value: "x"}}},
				&fakeClusterStatePlugin{name: "a", fragments: []fwk.SignFragment{{Key: "a.key", Value: map[string]*string{"k": nil}}}},
				&fakeClusterStatePlugin{name: "none"},
			},
			want: fwk.PodSignature(`{"a.key":{"k":null},"b.key":"x"}`),
		},
		{
			name: "one refusing plugin: no signature",
			plugins: []fwk.ClusterStateSignPlugin{
				&fakeClusterStatePlugin{name: "a", fragments: []fwk.SignFragment{{Key: "a.key", Value: "x"}}},
				&fakeClusterStatePlugin{name: "refuser", refuse: true},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			got, fragments := SignPodWithClusterState(ctx, tt.plugins, &v1.Pod{})
			if (got == nil) != (tt.want == nil) {
				t.Fatalf("nil signature: got %v, want %v", got == nil, tt.want == nil)
			}
			if diff := cmp.Diff(string(tt.want), string(got)); diff != "" {
				t.Errorf("signature (-want,+got):\n%s", diff)
			}
			if got == nil {
				if fragments != nil {
					t.Errorf("fragments without a signature: %v", fragments)
				}
				return
			}
			if len(tt.plugins) == 0 {
				// No plugins: nothing was signed, so there is nothing to marshal.
				if len(got) != 0 {
					t.Errorf("signature without plugins: %q", got)
				}
				if len(fragments) != 0 {
					t.Errorf("fragments without plugins: %v", fragments)
				}
				return
			}
			// The fragments are exactly what the signature was built from.
			b, err := json.Marshal(fragments)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(string(got), string(b)); diff != "" {
				t.Errorf("fragments (-signature,+fragments):\n%s", diff)
			}
		})
	}
}

func TestNewBatchPreScoreExtensions(t *testing.T) {
	tests := []struct {
		name           string
		plugins        []BatchPreScorePlugin
		nilPod         bool
		wantRefused    bool
		wantExtensions []string
	}{
		{
			name:   "no plugins",
			nilPod: true,
		},
		{
			name: "plugins without an extension are skipped",
			plugins: []BatchPreScorePlugin{
				&fakeClusterStatePlugin{name: "none"},
				&fakeClusterStatePlugin{name: "spread", ext: nopPreScoreExtension{}},
			},
			wantExtensions: []string{"spread"},
		},
		{
			name: "one refusing plugin refuses the batch",
			plugins: []BatchPreScorePlugin{
				&fakeClusterStatePlugin{name: "spread", ext: nopPreScoreExtension{}},
				&fakeClusterStatePlugin{name: "refuser", refuse: true},
			},
			wantRefused: true,
		},
		{
			name:        "extensions needed but no pod to build them from",
			plugins:     []BatchPreScorePlugin{&fakeClusterStatePlugin{name: "spread", ext: nopPreScoreExtension{}}},
			nilPod:      true,
			wantRefused: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			pod := &v1.Pod{}
			if tt.nilPod {
				pod = nil
			}
			exts, ok := NewBatchPreScoreExtensions(ctx, tt.plugins, NewCycleState(), pod, ClusterStateFragments{})
			if ok == tt.wantRefused {
				t.Fatalf("ok: got %v, want %v", ok, !tt.wantRefused)
			}
			var got []string
			for _, e := range exts {
				got = append(got, e.Plugin)
			}
			if diff := cmp.Diff(tt.wantExtensions, got); diff != "" {
				t.Errorf("extensions (-want,+got):\n%s", diff)
			}
		})
	}
}
