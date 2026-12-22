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
	"sync"
	"sync/atomic"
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
}

func (p *fakeClusterStatePlugin) Name() string { return p.name }

func (p *fakeClusterStatePlugin) SignPod(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return nil, nil
}

func (p *fakeClusterStatePlugin) SignPodWithClusterState(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	if p.refuse {
		return p.fragments, fwk.NewStatus(fwk.Unschedulable, "refused")
	}
	return p.fragments, nil
}

func TestSignPodWithClusterState(t *testing.T) {
	tests := []struct {
		name    string
		plugins []fwk.ClusterStateSignPlugin
		want    fwk.PodSignature
		// wantRefusedFragments are the fragments returned without a signature.
		wantRefusedFragments ClusterStateFragments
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
			name: "one refusing plugin: no signature, but the fragments of all plugins",
			plugins: []fwk.ClusterStateSignPlugin{
				&fakeClusterStatePlugin{name: "refuser", refuse: true, fragments: []fwk.SignFragment{{Key: "r.key", Value: "y"}}},
				&fakeClusterStatePlugin{name: "a", fragments: []fwk.SignFragment{{Key: "a.key", Value: "x"}}},
			},
			wantRefusedFragments: ClusterStateFragments{"a.key": "x", "r.key": "y"},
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
				if diff := cmp.Diff(tt.wantRefusedFragments, fragments); diff != "" {
					t.Errorf("fragments without a signature (-want,+got):\n%s", diff)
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

func TestClusterStateMemo(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	calls := 0
	value := "s1"
	sign := func(context.Context) (fwk.PodSignature, ClusterStateFragments) {
		calls++
		if value == "" {
			return nil, ClusterStateFragments{"k": value}
		}
		return fwk.PodSignature(value), ClusterStateFragments{"k": value}
	}

	if _, _, ok := ResolveClusterState(ctx, NewCycleState()); ok {
		t.Error("resolved a memo that was never installed")
	}
	if _, ok := ResolveClusterStateFragment(ctx, nil, "k"); ok {
		t.Error("resolved a fragment without a cycle state")
	}

	state := NewCycleState()
	InstallClusterStateMemo(state, sign)
	clone := state.Clone()
	if calls != 0 {
		t.Fatalf("installing the memo signed %d times, want 0", calls)
	}
	sig, _, ok := ResolveClusterState(ctx, clone)
	if !ok || string(sig) != "s1" {
		t.Fatalf("first resolution through a clone: got %q, %v; want s1", sig, ok)
	}
	value = "s2"
	if sig, _, _ := ResolveClusterState(ctx, state); string(sig) != "s1" {
		t.Errorf("the original state after the cluster changed: got %q, want the clone's s1", sig)
	}
	if v, ok := ResolveClusterStateFragment(ctx, state.Clone(), "k"); !ok || v != "s1" {
		t.Errorf("fragment through a later clone: got %v, %v; want s1", v, ok)
	}
	if _, ok := ResolveClusterStateFragment(ctx, state, "missing"); ok {
		t.Error("resolved a fragment no plugin returned")
	}
	if calls != 1 {
		t.Errorf("signed %d times, want 1", calls)
	}

	// A new attempt gets a new memo, which sees the change.
	next := NewCycleState()
	InstallClusterStateMemo(next, sign)
	if sig, _, _ := ResolveClusterState(ctx, next); string(sig) != "s2" {
		t.Errorf("next attempt: got %q, want s2", sig)
	}

	// A pod that can't be signed still gets the fragments, once.
	value = ""
	refused := NewCycleState()
	InstallClusterStateMemo(refused, sign)
	for range 2 {
		sig, fragments, _ := ResolveClusterState(ctx, refused)
		if sig != nil || fragments["k"] != "" {
			t.Errorf("unsignable attempt: got %q, %v; want no signature and the empty fragment", sig, fragments)
		}
	}
	if calls != 3 {
		t.Errorf("signed %d times over three attempts, want 3", calls)
	}
}

// TestClusterStateMemoConcurrentFirstResolution resolves a memo for the first time from the
// original state and its clones at once, as parallel Filter and Score calls do.
func TestClusterStateMemoConcurrentFirstResolution(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	var calls atomic.Int32
	state := NewCycleState()
	InstallClusterStateMemo(state, func(context.Context) (fwk.PodSignature, ClusterStateFragments) {
		calls.Add(1)
		return fwk.PodSignature("s1"), ClusterStateFragments{"k": "s1"}
	})
	states := []fwk.CycleState{state}
	for range 7 {
		states = append(states, state.Clone())
	}

	var wg sync.WaitGroup
	got := make([]fwk.PodSignature, 4*len(states))
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := states[i%len(states)]
			if i%2 == 0 {
				got[i], _, _ = ResolveClusterState(ctx, s)
			} else if v, ok := ResolveClusterStateFragment(ctx, s, "k"); ok {
				got[i] = fwk.PodSignature(v.(string))
			}
		}()
	}
	wg.Wait()

	if n := calls.Load(); n != 1 {
		t.Errorf("signed %d times, want 1", n)
	}
	for i, sig := range got {
		if string(sig) != "s1" {
			t.Errorf("resolution %d: got %q, want s1", i, sig)
		}
	}
}

func TestClusterStateMemoTypedNilCycleState(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	var cs *CycleState
	var state fwk.CycleState = cs
	if _, _, ok := ResolveClusterState(ctx, state); ok {
		t.Error("resolved a memo from a nil *CycleState")
	}
	if _, ok := ResolveClusterStateFragment(ctx, state, "k"); ok {
		t.Error("resolved a fragment from a nil *CycleState")
	}
	DropClusterStateMemo(state)
	DropClusterStateMemo(nil)
}

func TestDropClusterStateMemo(t *testing.T) {
	_, ctx := ktesting.NewTestContext(t)
	state := NewCycleState()
	InstallClusterStateMemo(state, func(context.Context) (fwk.PodSignature, ClusterStateFragments) {
		return fwk.PodSignature("s1"), nil
	})
	clone := state.Clone()
	DropClusterStateMemo(clone)
	if _, _, ok := ResolveClusterState(ctx, clone); ok {
		t.Error("resolved a dropped memo")
	}
	if _, _, ok := ResolveClusterState(ctx, state); !ok {
		t.Error("dropping the memo from a clone dropped it from the original")
	}
}
