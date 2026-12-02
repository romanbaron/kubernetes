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
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2/ktesting"
	fwk "k8s.io/kube-scheduler/framework"
)

type fakeBatchCheckPlugin struct {
	name   string
	refuse bool
	check  BatchCheck
}

func (p *fakeBatchCheckPlugin) Name() string { return p.name }

func (p *fakeBatchCheckPlugin) SignPod(context.Context, *v1.Pod) ([]fwk.SignFragment, *fwk.Status) {
	return nil, nil
}

func (p *fakeBatchCheckPlugin) NewBatchCheck(context.Context, fwk.CycleState, *v1.Pod) (BatchCheck, bool) {
	return p.check, !p.refuse
}

type constCheck bool

func (c constCheck) Compatible(context.Context, fwk.CycleState, *v1.Pod) bool { return bool(c) }

type constPreScoreExtension struct{ constCheck }

func (constPreScoreExtension) AddPod(context.Context, *v1.Pod, fwk.NodeInfo) {}
func (constPreScoreExtension) WritePreScoreState(fwk.CycleState)             {}

func TestNewBatchChecks(t *testing.T) {
	pod := &v1.Pod{}
	tests := []struct {
		name           string
		plugins        []BatchCompatibilityPlugin
		nilPod         bool
		wantRefused    bool
		wantCompatible bool
		wantFailedBy   string
		wantExtensions []string
	}{
		{
			name:           "no plugins: every pod compatible",
			nilPod:         true,
			wantCompatible: true,
		},
		{
			name: "plugin without a check is ignored",
			plugins: []BatchCompatibilityPlugin{
				&fakeBatchCheckPlugin{name: "none"},
				&fakeBatchCheckPlugin{name: "ok", check: constCheck(true)},
			},
			wantCompatible: true,
		},
		{
			name: "failing check names its plugin",
			plugins: []BatchCompatibilityPlugin{
				&fakeBatchCheckPlugin{name: "ok", check: constCheck(true)},
				&fakeBatchCheckPlugin{name: "no", check: constCheck(false)},
			},
			wantFailedBy: "no",
		},
		{
			name: "PreScore extensions are reported",
			plugins: []BatchCompatibilityPlugin{
				&fakeBatchCheckPlugin{name: "ok", check: constCheck(true)},
				&fakeBatchCheckPlugin{name: "spread", check: constPreScoreExtension{true}},
			},
			wantCompatible: true,
			wantExtensions: []string{"spread"},
		},
		{
			name: "one refusing plugin refuses the batch",
			plugins: []BatchCompatibilityPlugin{
				&fakeBatchCheckPlugin{name: "ok", check: constCheck(true)},
				&fakeBatchCheckPlugin{name: "refuser", refuse: true},
			},
			wantRefused: true,
		},
		{
			name:        "checks needed but no pod to build them from",
			plugins:     []BatchCompatibilityPlugin{&fakeBatchCheckPlugin{name: "ok", check: constCheck(true)}},
			nilPod:      true,
			wantRefused: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, ctx := ktesting.NewTestContext(t)
			p := pod
			if tt.nilPod {
				p = nil
			}
			checks, ok := NewBatchChecks(ctx, tt.plugins, NewCycleState(), p)
			if ok == tt.wantRefused {
				t.Fatalf("ok: got %v, want %v", ok, !tt.wantRefused)
			}
			if tt.wantRefused {
				return
			}
			compatible, failedBy := checks.Compatible(ctx, nil, pod)
			if compatible != tt.wantCompatible || failedBy != tt.wantFailedBy {
				t.Errorf("Compatible: got (%v, %q), want (%v, %q)", compatible, failedBy, tt.wantCompatible, tt.wantFailedBy)
			}
			if got, want := checks.HasPreScoreExtensions(), len(tt.wantExtensions) > 0; got != want {
				t.Errorf("HasPreScoreExtensions: got %v, want %v", got, want)
			}
			var gotExtensions []string
			for _, e := range checks.PreScoreExtensions() {
				gotExtensions = append(gotExtensions, e.Plugin)
			}
			if len(gotExtensions) != len(tt.wantExtensions) {
				t.Fatalf("PreScore extensions: got %v, want %v", gotExtensions, tt.wantExtensions)
			}
			for i := range gotExtensions {
				if gotExtensions[i] != tt.wantExtensions[i] {
					t.Errorf("PreScore extensions: got %v, want %v", gotExtensions, tt.wantExtensions)
				}
			}
		})
	}
}
