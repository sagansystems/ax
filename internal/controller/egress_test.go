// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller_test

import (
	"context"
	"errors"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type egressMockServer struct {
	*mockControlServer

	mu       sync.Mutex
	policies map[string]*ateapipb.EgressPolicy
	creates  []*ateapipb.CreateActorEgressPolicyRequest
	updates  []*ateapipb.UpdateActorEgressPolicyRequest
}

func policyKey(ref *ateapipb.ObjectRef) string { return ref.GetAtespace() + "/" + ref.GetName() }

func (m *egressMockServer) GetActorEgressPolicy(_ context.Context, req *ateapipb.GetActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.policies[policyKey(req.GetActor())]
	if !ok {
		return nil, status.Error(codes.NotFound, "no egress policy")
	}
	return proto.Clone(p).(*ateapipb.EgressPolicy), nil
}

func (m *egressMockServer) CreateActorEgressPolicy(_ context.Context, req *ateapipb.CreateActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.creates = append(m.creates, req)
	p := proto.Clone(req.GetEgressPolicy()).(*ateapipb.EgressPolicy)
	applyServerDefaults(p)
	p.Metadata.Uid = "uid-1"
	p.Metadata.Version = 1
	m.policies[policyKey(req.GetActor())] = p
	return p, nil
}

func (m *egressMockServer) UpdateActorEgressPolicy(_ context.Context, req *ateapipb.UpdateActorEgressPolicyRequest) (*ateapipb.EgressPolicy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.updates = append(m.updates, req)
	cur := m.policies[policyKey(req.GetActor())]
	if cur == nil {
		return nil, status.Error(codes.NotFound, "no egress policy")
	}
	md := req.GetEgressPolicy().GetMetadata()
	if md.GetUid() != cur.GetMetadata().GetUid() || md.GetVersion() != cur.GetMetadata().GetVersion() {
		return nil, status.Error(codes.Aborted, "precondition mismatch")
	}
	p := proto.Clone(req.GetEgressPolicy()).(*ateapipb.EgressPolicy)
	applyServerDefaults(p)
	p.Metadata.Version = cur.GetMetadata().GetVersion() + 1
	m.policies[policyKey(req.GetActor())] = p
	return p, nil
}

// applyServerDefaults fills ports the way ate-api-server does on write.
func applyServerDefaults(p *ateapipb.EgressPolicy) {
	for _, r := range p.GetRules() {
		if r.GetHttps() != nil && r.Https.Ports == nil {
			r.Https.Ports = &ateapipb.Ports{Numbers: []int32{443}}
		}
		if r.GetHttp() != nil && r.Http.Ports == nil {
			r.Http.Ports = &ateapipb.Ports{Numbers: []int32{80}}
		}
	}
}

// fakeConfigMaps serves ConfigMaps keyed by namespace/name.
type fakeConfigMaps struct {
	data map[string]map[string]string
	err  error
}

func (f *fakeConfigMaps) resolve(_ context.Context, namespace, name string) (map[string]string, error) {
	if f.err != nil {
		return nil, f.err
	}
	d, ok := f.data[namespace+"/"+name]
	if !ok {
		return nil, controller.ErrConfigMapNotFound
	}
	return d, nil
}

func newEgressReconciler(t *testing.T, cms *fakeConfigMaps) (*controller.TaskReconciler, *egressMockServer) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	t.Cleanup(func() { lis.Close() })

	mockSrv := &egressMockServer{mockControlServer: &mockControlServer{}, policies: map[string]*ateapipb.EgressPolicy{}}
	grpcServer := grpc.NewServer()
	ateapipb.RegisterControlServer(grpcServer, mockSrv)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)

	client, err := substrate.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("failed to create substrate client: %v", err)
	}
	t.Cleanup(func() { client.Close() })

	r := controller.NewTaskReconciler(client, "test-template", v1alpha1.DefaultSystemNamespace, "")
	r.ConfigMapResolver = cms.resolve
	r.WorkspaceReadyTimeout = 50 * time.Millisecond
	return r, mockSrv
}

func egressTask() *v1alpha1.Task {
	return &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata:   &v1alpha1.ObjectMeta{Name: "egress-task", Atespace: "credtest"},
		Spec:       &v1alpha1.TaskSpec{Image: "example.com/image"},
		Status:     &v1alpha1.TaskStatus{},
	}
}

const (
	baselineYAML = `rules:
- tlsPassthrough:
    hostnames: ["proxy.golang.org"]
    ports: {numbers: [443]}
`
	slackYAML = `rules:
- https:
    hostnames: ["slack.com"]
    effects:
      replaceHeaders:
      - {header: Authorization, prefix: "Bearer ", credentialUri: "ate-secret://k8s/creds/slack"}
`
	slackV3MonitorYAML = `rules:
- https:
    hostnames: ["slack.com"]
    effects:
      replaceHeaders:
      - {header: Authorization, prefix: "Bearer ", credentialUri: "ate-secret://k8s/creds/slack-v3-monitor"}
`
	githubYAML = `metadata:
  name: ignored
rules:
- https:
    hostnames: ["api.github.com"]
`
)

func hostnames(rules []*ateapipb.EgressRule) []string {
	var out []string
	for _, r := range rules {
		out = append(out, r.GetTlsPassthrough().GetHostnames()...)
		out = append(out, r.GetHttps().GetHostnames()...)
		out = append(out, r.GetHttp().GetHostnames()...)
	}
	return out
}

func findCondition(task *v1alpha1.Task, condType string) *v1alpha1.Condition {
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == condType {
			return c
		}
	}
	return nil
}

func TestReconcileEgressPolicy_NoConfigMapCreatesNothing(t *testing.T) {
	r, srv := newEgressReconciler(t, &fakeConfigMaps{})

	task := egressTask()
	if err := r.Suspend(context.Background(), task, nil); err != nil {
		t.Fatalf("Suspend failed: %v", err)
	}
	if len(srv.creates) != 0 || len(srv.updates) != 0 {
		t.Errorf("expected no egress policy writes, got %d creates and %d updates", len(srv.creates), len(srv.updates))
	}
	if c := findCondition(task, "EgressPolicyApplied"); c != nil {
		t.Errorf("expected no EgressPolicyApplied condition, got %v", c)
	}
}

func TestReconcileEgressPolicy_MergesYAMLKeysInOrder(t *testing.T) {
	cms := &fakeConfigMaps{data: map[string]map[string]string{
		"credtest/ax-egress-policy": {
			"github.yaml":   githubYAML,
			"baseline.yaml": baselineYAML,
			"README.md":     "not a policy",
		},
	}}
	r, srv := newEgressReconciler(t, cms)

	for name, call := range map[string]func(context.Context, *v1alpha1.Task, *v1alpha1.Workspace) error{
		"Suspend": r.Suspend,
		"Resume":  r.Resume,
	} {
		task := egressTask()
		if err := call(context.Background(), task, nil); err != nil {
			t.Fatalf("%s failed: %v", name, err)
		}
		assertCondition(t, task, "EgressPolicyApplied", "True", "EgressPolicyApplied")
	}

	if len(srv.creates) != 1 {
		t.Fatalf("expected 1 create, got %d", len(srv.creates))
	}
	if len(srv.updates) != 0 {
		t.Errorf("expected no update for an unchanged policy, got %d", len(srv.updates))
	}
	req := srv.creates[0]
	if got := policyKey(req.GetActor()); got != "credtest/egress-task" {
		t.Errorf("created policy for actor %q, want credtest/egress-task", got)
	}
	md := req.GetEgressPolicy().GetMetadata()
	if md.GetAtespace() != "credtest" || md.GetName() != "default" {
		t.Errorf("policy metadata = %v, want atespace credtest and name default", md)
	}
	got := hostnames(req.GetEgressPolicy().GetRules())
	want := []string{"proxy.golang.org", "api.github.com"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("rule hostnames = %v, want %v", got, want)
	}
}

func TestReconcileEgressPolicy_UpdatesChangedPolicy(t *testing.T) {
	cm := map[string]string{"policy.yaml": baselineYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": cm}}
	r, srv := newEgressReconciler(t, cms)

	if err := r.Suspend(context.Background(), egressTask(), nil); err != nil {
		t.Fatalf("Suspend failed: %v", err)
	}
	cm["policy.yaml"] = githubYAML
	task := egressTask()
	if err := r.Resume(context.Background(), task, nil); err != nil {
		t.Fatalf("Resume failed: %v", err)
	}
	assertCondition(t, task, "EgressPolicyApplied", "True", "EgressPolicyApplied")

	if len(srv.updates) != 1 {
		t.Fatalf("expected 1 update, got %d", len(srv.updates))
	}
	md := srv.updates[0].GetEgressPolicy().GetMetadata()
	if md.GetUid() != "uid-1" || md.GetVersion() != 1 {
		t.Errorf("update preconditions = uid %q version %d, want uid-1 and 1", md.GetUid(), md.GetVersion())
	}
	if got := hostnames(srv.policies["credtest/egress-task"].GetRules()); len(got) != 1 || got[0] != "api.github.com" {
		t.Errorf("stored policy hostnames = %v, want [api.github.com]", got)
	}
}

func TestReconcileEgressPolicy_InvalidYAMLLeavesPolicy(t *testing.T) {
	cm := map[string]string{"policy.yaml": baselineYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": cm}}
	r, srv := newEgressReconciler(t, cms)

	if err := r.Suspend(context.Background(), egressTask(), nil); err != nil {
		t.Fatalf("Suspend failed: %v", err)
	}
	before := proto.Clone(srv.policies["credtest/egress-task"])

	for name, value := range map[string]string{
		"unknown field": "rules:\n- bogus: {}\n",
		"bad yaml":      "rules: [\n",
		"two documents": baselineYAML + "---\n" + githubYAML,
	} {
		cm["policy.yaml"] = value
		task := egressTask()
		if err := r.Suspend(context.Background(), task, nil); err != nil {
			t.Fatalf("%s: Suspend returned %v, want the task suspended anyway", name, err)
		}
		assertCondition(t, task, "EgressPolicyApplied", "False", "InvalidEgressPolicy")
	}
	if len(srv.updates) != 0 {
		t.Errorf("expected no update after invalid YAML, got %d", len(srv.updates))
	}
	if !proto.Equal(srv.policies["credtest/egress-task"], before) {
		t.Errorf("policy changed after invalid YAML: %v", srv.policies["credtest/egress-task"])
	}
}

func TestReconcileEgressPolicy_ConfigMapReadError(t *testing.T) {
	r, srv := newEgressReconciler(t, &fakeConfigMaps{err: errors.New("connection refused")})

	task := egressTask()
	if err := r.Suspend(context.Background(), task, nil); err != nil {
		t.Fatalf("Suspend failed: %v", err)
	}
	assertCondition(t, task, "EgressPolicyApplied", "False", "ConfigMapUnavailable")
	if len(srv.creates) != 0 {
		t.Errorf("expected no create, got %d", len(srv.creates))
	}
}

func TestReconcileEgressPolicy_ReappliesChangedConfigMapToRunningTask(t *testing.T) {
	cm := map[string]string{"policy.yaml": baselineYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": cm}}
	r, srv := newEgressReconciler(t, cms)
	ctx := context.Background()

	task := egressTask()
	if err := r.Resume(ctx, task, nil); err != nil {
		t.Fatalf("Resume failed: %v", err)
	}
	resumed := findCondition(task, "EgressPolicyApplied").GetMessage()
	resumedAt := proto.Clone(findCondition(task, "EgressPolicyApplied").GetUpdateTime())

	time.Sleep(10 * time.Millisecond)
	if r.ReconcileEgressPolicy(ctx, task) {
		t.Errorf("ReconcileEgressPolicy reported a change for an unchanged ConfigMap")
	}
	if got := findCondition(task, "EgressPolicyApplied").GetUpdateTime(); !proto.Equal(got, resumedAt) {
		t.Errorf("condition update time = %v after an unchanged reconcile, want %v", got.AsTime(), resumedAt)
	}
	if len(srv.updates) != 0 {
		t.Errorf("expected no update for an unchanged ConfigMap, got %d", len(srv.updates))
	}

	cm["policy.yaml"] = githubYAML
	if !r.ReconcileEgressPolicy(ctx, task) {
		t.Errorf("ReconcileEgressPolicy reported no change after the ConfigMap changed")
	}
	if len(srv.updates) != 1 {
		t.Fatalf("expected 1 update, got %d", len(srv.updates))
	}
	if got := hostnames(srv.policies["credtest/egress-task"].GetRules()); len(got) != 1 || got[0] != "api.github.com" {
		t.Errorf("stored policy hostnames = %v, want [api.github.com]", got)
	}
	assertCondition(t, task, "EgressPolicyApplied", "True", "EgressPolicyApplied")
	if got := findCondition(task, "EgressPolicyApplied").GetMessage(); got == resumed {
		t.Errorf("condition message %q did not change with the ConfigMap's rules", got)
	}

	delete(cms.data, "credtest/ax-egress-policy")
	if !r.ReconcileEgressPolicy(ctx, task) {
		t.Errorf("ReconcileEgressPolicy reported no change after the ConfigMap was deleted")
	}
	if c := findCondition(task, "EgressPolicyApplied"); c != nil {
		t.Errorf("expected no EgressPolicyApplied condition after the ConfigMap was deleted, got %v", c)
	}
	if got := hostnames(srv.policies["credtest/egress-task"].GetRules()); len(got) != 1 || got[0] != "api.github.com" {
		t.Errorf("policy after ConfigMap deletion = %v, want it left as [api.github.com]", got)
	}
}

func TestSelectEgressKeys(t *testing.T) {
	data := map[string]string{
		"00-baseline.yaml": baselineYAML,
		"aws.yaml":         "",
		"github.yaml":      githubYAML,
		"slack.yaml":       "",
		"README.md":        "not a policy",
	}
	every := []string{"00-baseline.yaml", "aws.yaml", "github.yaml", "slack.yaml"}

	for _, tc := range []struct {
		name        string
		dest        *v1alpha1.Destinations
		wantKeys    []string
		wantUnknown []string
	}{
		{name: "unset", dest: nil, wantKeys: every},
		{name: "neither set", dest: &v1alpha1.Destinations{}, wantKeys: every},
		{name: "allow only", dest: &v1alpha1.Destinations{Allow: []string{"github"}}, wantKeys: []string{"00-baseline.yaml", "github.yaml"}},
		{name: "deny only", dest: &v1alpha1.Destinations{Deny: []string{"github"}}, wantKeys: []string{"00-baseline.yaml", "aws.yaml", "slack.yaml"}},
		{
			name:     "both",
			dest:     &v1alpha1.Destinations{Allow: []string{"github", "slack"}, Deny: []string{"aws"}},
			wantKeys: []string{"00-baseline.yaml", "github.yaml", "slack.yaml"},
		},
		{
			name:     "deny wins over allow",
			dest:     &v1alpha1.Destinations{Allow: []string{"github", "slack"}, Deny: []string{"slack"}},
			wantKeys: []string{"00-baseline.yaml", "github.yaml"},
		},
		{name: "baseline cannot be denied", dest: &v1alpha1.Destinations{Deny: []string{"00-baseline"}}, wantKeys: every},
		{
			name:     "baseline applies without being allowed",
			dest:     &v1alpha1.Destinations{Allow: []string{"aws"}, Deny: []string{"00-baseline"}},
			wantKeys: []string{"00-baseline.yaml", "aws.yaml"},
		},
		{
			name:        "unknown allow never widens",
			dest:        &v1alpha1.Destinations{Allow: []string{"githb"}},
			wantKeys:    []string{"00-baseline.yaml"},
			wantUnknown: []string{"githb"},
		},
		{
			name:        "unknown deny keeps the known denies",
			dest:        &v1alpha1.Destinations{Deny: []string{"githb", "aws"}},
			wantKeys:    []string{"00-baseline.yaml", "github.yaml", "slack.yaml"},
			wantUnknown: []string{"githb"},
		},
		{
			name:        "unknown names listed once, sorted",
			dest:        &v1alpha1.Destinations{Allow: []string{"zz", "github", "README.md"}, Deny: []string{"zz", "aa"}},
			wantKeys:    []string{"00-baseline.yaml", "github.yaml"},
			wantUnknown: []string{"README.md", "aa", "zz"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withAlternate := maps.Clone(data)
			withAlternate["slack.v3-monitor.yaml"] = slackV3MonitorYAML
			for _, d := range []map[string]string{data, withAlternate} {
				keys, unknown, err := controller.SelectEgressKeys(d, tc.dest)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(keys, tc.wantKeys) {
					t.Errorf("%d keys: keys = %v, want %v", len(d), keys, tc.wantKeys)
				}
				if !slices.Equal(unknown, tc.wantUnknown) {
					t.Errorf("%d keys: unknown = %v, want %v", len(d), unknown, tc.wantUnknown)
				}
			}
		})
	}
}

func TestReconcileEgressPolicy_UnsetDestinationsMatchesEveryKey(t *testing.T) {
	data := map[string]string{"00-baseline.yaml": baselineYAML, "github.yaml": githubYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": data}}
	r, srv := newEgressReconciler(t, cms)
	ctx := context.Background()

	task := egressTask()
	if err := r.Resume(ctx, task, nil); err != nil {
		t.Fatalf("Resume failed: %v", err)
	}
	want := proto.Clone(srv.policies["credtest/egress-task"]).(*ateapipb.EgressPolicy)
	if got := hostnames(want.GetRules()); !slices.Equal(got, []string{"proxy.golang.org", "api.github.com"}) {
		t.Fatalf("policy hostnames = %v, want every key's", got)
	}

	task.Spec.Destinations = &v1alpha1.Destinations{}
	if r.ReconcileEgressPolicy(ctx, task) {
		t.Errorf("ReconcileEgressPolicy reported a change for empty destinations")
	}
	if len(srv.updates) != 0 {
		t.Errorf("expected no update for empty destinations, got %d", len(srv.updates))
	}
	if !proto.Equal(srv.policies["credtest/egress-task"], want) {
		t.Errorf("policy = %v, want %v", srv.policies["credtest/egress-task"], want)
	}
}

func TestReconcileEgressPolicy_DenyRemovesKey(t *testing.T) {
	data := map[string]string{"00-baseline.yaml": baselineYAML, "github.yaml": githubYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": data}}
	r, srv := newEgressReconciler(t, cms)

	task := egressTask()
	task.Spec.Destinations = &v1alpha1.Destinations{Deny: []string{"github"}}
	r.ReconcileEgressPolicy(context.Background(), task)

	assertCondition(t, task, "EgressPolicyApplied", "True", "EgressPolicyApplied")
	if got := hostnames(srv.policies["credtest/egress-task"].GetRules()); !slices.Equal(got, []string{"proxy.golang.org"}) {
		t.Errorf("policy hostnames = %v, want [proxy.golang.org]", got)
	}
}

func TestReconcileEgressPolicy_UnknownDestinationAppliesKnownNames(t *testing.T) {
	data := map[string]string{"00-baseline.yaml": baselineYAML, "github.yaml": githubYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": data}}
	r, srv := newEgressReconciler(t, cms)
	ctx := context.Background()

	for _, tc := range []struct {
		dest          *v1alpha1.Destinations
		wantHostnames []string
	}{
		{&v1alpha1.Destinations{Deny: []string{"githb"}}, []string{"proxy.golang.org", "api.github.com"}},
		{&v1alpha1.Destinations{Allow: []string{"githb"}}, []string{"proxy.golang.org"}},
	} {
		task := egressTask()
		task.Spec.Destinations = tc.dest
		r.ReconcileEgressPolicy(ctx, task)

		assertCondition(t, task, "EgressPolicyApplied", "False", "UnknownDestination")
		if msg := findCondition(task, "EgressPolicyApplied").GetMessage(); !strings.Contains(msg, "githb") {
			t.Errorf("%v: condition message %q does not name githb", tc.dest, msg)
		}
		if got := hostnames(srv.policies["credtest/egress-task"].GetRules()); !slices.Equal(got, tc.wantHostnames) {
			t.Errorf("%v: policy hostnames = %v, want %v", tc.dest, got, tc.wantHostnames)
		}
	}
}

func TestSelectEgressKeys_Alternates(t *testing.T) {
	data := map[string]string{
		"00-baseline.yaml":      baselineYAML,
		"github.yaml":           githubYAML,
		"slack.yaml":            slackYAML,
		"slack.v3-monitor.yaml": slackV3MonitorYAML,
		"slack.other.yaml":      slackYAML,
		"00-baseline.open.yaml": githubYAML,
	}
	shared := []string{"00-baseline.yaml", "github.yaml", "slack.yaml"}

	for _, tc := range []struct {
		name        string
		dest        *v1alpha1.Destinations
		wantKeys    []string
		wantUnknown []string
	}{
		{name: "unset never gets an alternate", dest: nil, wantKeys: shared},
		{name: "neither set never gets an alternate", dest: &v1alpha1.Destinations{}, wantKeys: shared},
		{
			name:     "deny only never gets an alternate",
			dest:     &v1alpha1.Destinations{Deny: []string{"github"}},
			wantKeys: []string{"00-baseline.yaml", "slack.yaml"},
		},
		{
			name:     "allow of the destination gets its own key",
			dest:     &v1alpha1.Destinations{Allow: []string{"slack"}},
			wantKeys: []string{"00-baseline.yaml", "slack.yaml"},
		},
		{
			name:     "named alternate replaces its destination",
			dest:     &v1alpha1.Destinations{Alternates: []string{"slack.v3-monitor"}},
			wantKeys: []string{"00-baseline.yaml", "github.yaml", "slack.v3-monitor.yaml"},
		},
		{
			name:     "named alternate with allow",
			dest:     &v1alpha1.Destinations{Allow: []string{"slack"}, Alternates: []string{"slack.v3-monitor"}},
			wantKeys: []string{"00-baseline.yaml", "slack.v3-monitor.yaml"},
		},
		{
			name:     "named alternate of a destination that is not allowed",
			dest:     &v1alpha1.Destinations{Allow: []string{"github"}, Alternates: []string{"slack.v3-monitor"}},
			wantKeys: []string{"00-baseline.yaml", "github.yaml"},
		},
		{
			name:     "deny removes the destination and its alternate",
			dest:     &v1alpha1.Destinations{Deny: []string{"slack"}, Alternates: []string{"slack.v3-monitor"}},
			wantKeys: []string{"00-baseline.yaml", "github.yaml"},
		},
		{
			name:        "alternate in allow is unknown and adds nothing",
			dest:        &v1alpha1.Destinations{Allow: []string{"slack.v3-monitor"}},
			wantKeys:    []string{"00-baseline.yaml"},
			wantUnknown: []string{"slack.v3-monitor"},
		},
		{
			name:        "alternate in deny is unknown and removes nothing",
			dest:        &v1alpha1.Destinations{Deny: []string{"slack.v3-monitor"}},
			wantKeys:    shared,
			wantUnknown: []string{"slack.v3-monitor"},
		},
		{
			name:        "missing alternate is unknown and removes its destination",
			dest:        &v1alpha1.Destinations{Alternates: []string{"slack.v3-monitr"}},
			wantKeys:    []string{"00-baseline.yaml", "github.yaml"},
			wantUnknown: []string{"slack.v3-monitr"},
		},
		{
			name:        "missing alternate of the baseline keeps the baseline",
			dest:        &v1alpha1.Destinations{Alternates: []string{"00-baseline.missing"}},
			wantKeys:    shared,
			wantUnknown: []string{"00-baseline.missing"},
		},
		{
			name:        "existing alternate of the baseline never replaces it",
			dest:        &v1alpha1.Destinations{Allow: []string{"github"}, Alternates: []string{"00-baseline.open"}},
			wantKeys:    []string{"00-baseline.yaml", "github.yaml"},
			wantUnknown: []string{"00-baseline.open"},
		},
		{
			name:        "alternate of a destination with no keys",
			dest:        &v1alpha1.Destinations{Alternates: []string{"linear.v3-monitor"}},
			wantKeys:    shared,
			wantUnknown: []string{"linear.v3-monitor"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys, unknown, err := controller.SelectEgressKeys(data, tc.dest)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(keys, tc.wantKeys) {
				t.Errorf("keys = %v, want %v", keys, tc.wantKeys)
			}
			if !slices.Equal(unknown, tc.wantUnknown) {
				t.Errorf("unknown = %v, want %v", unknown, tc.wantUnknown)
			}
		})
	}
}

func TestSelectEgressKeys_AlternateWithoutItsDestinationKey(t *testing.T) {
	data := map[string]string{"00-baseline.yaml": baselineYAML, "slack.v3-monitor.yaml": slackV3MonitorYAML}

	keys, unknown, err := controller.SelectEgressKeys(data, &v1alpha1.Destinations{Allow: []string{"slack"}})
	if err != nil || len(unknown) != 0 || !slices.Equal(keys, []string{"00-baseline.yaml"}) {
		t.Errorf("without alternates: keys = %v, unknown = %v, err = %v; want only the baseline", keys, unknown, err)
	}
	keys, unknown, err = controller.SelectEgressKeys(data, &v1alpha1.Destinations{Allow: []string{"slack"}, Alternates: []string{"slack.v3-monitor"}})
	if err != nil || len(unknown) != 0 || !slices.Equal(keys, []string{"00-baseline.yaml", "slack.v3-monitor.yaml"}) {
		t.Errorf("with alternates: keys = %v, unknown = %v, err = %v; want the baseline and the alternate", keys, unknown, err)
	}
}

func TestSelectEgressKeys_InvalidAlternates(t *testing.T) {
	data := map[string]string{"00-baseline.yaml": baselineYAML, "slack.a.yaml": slackYAML, "slack.b.yaml": slackYAML}
	for _, tc := range []struct {
		alternates []string
		wantNames  []string
	}{
		{[]string{"slack.a", "slack.b"}, []string{`"slack.a"`, `"slack.b"`, `"slack"`}},
		{[]string{"slack"}, []string{`"slack"`}},
	} {
		_, _, err := controller.SelectEgressKeys(data, &v1alpha1.Destinations{Alternates: tc.alternates})
		if err == nil {
			t.Errorf("%v: expected an error", tc.alternates)
			continue
		}
		for _, name := range tc.wantNames {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("%v: error %q does not name %s", tc.alternates, err, name)
			}
		}
	}
}

func TestReconcileEgressPolicy_AlternateReplacesItsDestination(t *testing.T) {
	data := map[string]string{
		"00-baseline.yaml":      baselineYAML,
		"slack.yaml":            slackYAML,
		"slack.v3-monitor.yaml": slackV3MonitorYAML,
	}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": data}}
	r, srv := newEgressReconciler(t, cms)
	ctx := context.Background()

	credentials := func() []string {
		var out []string
		for _, rule := range srv.policies["credtest/egress-task"].GetRules() {
			for _, h := range rule.GetHttps().GetEffects().GetReplaceHeaders() {
				out = append(out, h.GetCredentialUri())
			}
		}
		return out
	}

	task := egressTask()
	r.ReconcileEgressPolicy(ctx, task)
	assertCondition(t, task, "EgressPolicyApplied", "True", "EgressPolicyApplied")
	if got := credentials(); !slices.Equal(got, []string{"ate-secret://k8s/creds/slack"}) {
		t.Errorf("without alternates: credentials = %v, want only the shared one", got)
	}

	task = egressTask()
	task.Spec.Destinations = &v1alpha1.Destinations{Alternates: []string{"slack.v3-monitor"}}
	r.ReconcileEgressPolicy(ctx, task)
	assertCondition(t, task, "EgressPolicyApplied", "True", "EgressPolicyApplied")
	if got := credentials(); !slices.Equal(got, []string{"ate-secret://k8s/creds/slack-v3-monitor"}) {
		t.Errorf("with the alternate: credentials = %v, want only the alternate's", got)
	}
	if got := hostnames(srv.policies["credtest/egress-task"].GetRules()); !slices.Equal(got, []string{"proxy.golang.org", "slack.com"}) {
		t.Errorf("with the alternate: hostnames = %v, want one slack.com rule", got)
	}
}

func TestReconcileEgressPolicy_MissingAlternateNamesTheKey(t *testing.T) {
	data := map[string]string{"00-baseline.yaml": baselineYAML, "slack.yaml": slackYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": data}}
	r, srv := newEgressReconciler(t, cms)

	task := egressTask()
	task.Spec.Destinations = &v1alpha1.Destinations{Alternates: []string{"slack.v3-monitor"}}
	r.ReconcileEgressPolicy(context.Background(), task)

	assertCondition(t, task, "EgressPolicyApplied", "False", "UnknownDestination")
	if msg := findCondition(task, "EgressPolicyApplied").GetMessage(); !strings.Contains(msg, "slack.v3-monitor") {
		t.Errorf("condition message %q does not name slack.v3-monitor", msg)
	}
	if got := hostnames(srv.policies["credtest/egress-task"].GetRules()); !slices.Equal(got, []string{"proxy.golang.org"}) {
		t.Errorf("policy hostnames = %v, want the shared slack key left out", got)
	}
}

func TestReconcileEgressPolicy_TwoAlternatesOfOneDestinationLeavesPolicy(t *testing.T) {
	data := map[string]string{"00-baseline.yaml": baselineYAML, "slack.a.yaml": slackYAML, "slack.b.yaml": slackV3MonitorYAML}
	cms := &fakeConfigMaps{data: map[string]map[string]string{"credtest/ax-egress-policy": data}}
	r, srv := newEgressReconciler(t, cms)

	task := egressTask()
	task.Spec.Destinations = &v1alpha1.Destinations{Alternates: []string{"slack.a", "slack.b"}}
	r.ReconcileEgressPolicy(context.Background(), task)

	assertCondition(t, task, "EgressPolicyApplied", "False", "InvalidEgressPolicy")
	if msg := findCondition(task, "EgressPolicyApplied").GetMessage(); !strings.Contains(msg, "slack.a") || !strings.Contains(msg, "slack.b") {
		t.Errorf("condition message %q does not name both alternates", msg)
	}
	if len(srv.creates) != 0 || len(srv.updates) != 0 {
		t.Errorf("expected no policy write, got %d creates and %d updates", len(srv.creates), len(srv.updates))
	}
}
