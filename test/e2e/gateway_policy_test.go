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

package e2e_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// atenet-egress caches an actor's egress policy for 10s.
	policyCacheWait = 15 * time.Second
	// A request can fail with 503 for a while after a task starts or resumes.
	resumeSettleWait = 2 * time.Minute

	hostA = "example.com"
	// Not example.org: it shares example.com's CDN addresses, and atenet-egress
	// v1.0.1 fails its upstream TLS with example.com's certificate.
	hostB = "www.wikipedia.org"
)

const gatewayHostsManifest = `apiVersion: ax.io/v1alpha1
kind: Gateway
metadata:
  name: {{.Name}}
  atespace: {{.Atespace}}
spec:
  egress:
  - https:
      hostnames:
      {{- range .Hosts }}
      - {{ . }}
      {{- end }}
`

const gatewayTaskManifest = `apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: {{.Task}}
  atespace: {{.Atespace}}
spec:
  profile:
    image: {{taskImage}}
  debug: true
  gateway:
    name: {{.Gateway}}
`

func applyGatewayHosts(t *testing.T, ns, name string, hosts ...string) {
	t.Helper()
	env.apply(t, ns, renderYAML(t, gatewayHostsManifest, map[string]any{"Name": name, "Atespace": ns, "Hosts": hosts}))
}

// egressStatus returns curl's "<http_code> <errormsg>" for a request made
// inside the task. A request that got no response has code 000.
func egressStatus(t *testing.T, ns, task, curlArgs string) string {
	t.Helper()
	return strings.TrimSpace(env.ssh(t, ns, task, `curl -s -o /dev/null -m 10 -w '%{http_code} %{errormsg}' `+curlArgs+` || true`))
}

func gotResponse(s string) bool { return !strings.HasPrefix(s, "000") }

// expectReachable polls until a request to url from the task gets a response.
func expectReachable(t *testing.T, ns, task, url string, timeout time.Duration) {
	t.Helper()
	start := time.Now()
	var last string
	err := poll(timeout, time.Second, func() error {
		last = egressStatus(t, ns, task, url)
		if strings.HasPrefix(last, "2") || strings.HasPrefix(last, "3") {
			return nil
		}
		return fmt.Errorf("%s", last)
	})
	if err != nil {
		t.Fatalf("GET %s from %s: no 2xx/3xx within %s, last %q", url, task, timeout, last)
	}
	t.Logf("GET %s from %s = %q after %s", url, task, last, time.Since(start).Round(time.Second))
}

// expectUnreachable checks for policyCacheWait that no request to url from
// the task gets a response, and returns the last result.
func expectUnreachable(t *testing.T, ns, task, url string) string {
	t.Helper()
	deadline := time.Now().Add(policyCacheWait)
	var last string
	for {
		last = egressStatus(t, ns, task, url)
		if gotResponse(last) {
			t.Fatalf("GET %s from %s = %q, want no response", url, task, last)
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Second)
	}
	t.Logf("GET %s from %s = %q for %s", url, task, last, policyCacheWait)
	return last
}

// expectBecomesUnreachable polls for policyCacheWait until a request to url
// from the task gets no response, then checks that it stays that way.
func expectBecomesUnreachable(t *testing.T, ns, task, url string) {
	t.Helper()
	start := time.Now()
	var last string
	if err := poll(policyCacheWait, time.Second, func() error {
		if last = egressStatus(t, ns, task, url); gotResponse(last) {
			return fmt.Errorf("%s", last)
		}
		return nil
	}); err != nil {
		t.Fatalf("GET %s from %s still answered %q after %s", url, task, last, policyCacheWait)
	}
	t.Logf("GET %s from %s stopped answering after %s", url, task, time.Since(start).Round(time.Second))
	expectUnreachable(t, ns, task, url)
}

func (s *suiteEnv) suspendResume(t *testing.T, ns, task string) {
	t.Helper()
	s.mustRunAX(t, ns, "suspend", "task", task)
	s.mustRunAX(t, ns, "resume", "task", task)
}

// TestE2E_GatewayUpdateAppliedToTasks verifies that updating a Gateway changes
// the rules of a running task that binds it within atenet-egress's policy
// cache window, without a suspend, and that a suspended task's actor gets the
// new rules while it is suspended, so however it is resumed it has them.
func TestE2E_GatewayUpdateAppliedToTasks(t *testing.T) {
	ns := defaultAtespace
	gw := uniqueName("gw-update")
	running := uniqueName("task-gw-running")
	parked := uniqueName("task-gw-parked")
	env.deleteOnCleanup(t, ns, "gateway", gw)
	env.deleteOnCleanup(t, ns, "task", running)
	env.deleteOnCleanup(t, ns, "task", parked)
	a, b := "https://"+hostA+"/", "https://"+hostB+"/"

	applyGatewayHosts(t, ns, gw, hostA)
	for _, task := range []string{running, parked} {
		env.apply(t, ns, renderYAML(t, gatewayTaskManifest, map[string]string{"Task": task, "Gateway": gw, "Atespace": ns}))
		env.mustRunAX(t, ns, "resume", "task", task)
		expectReachable(t, ns, task, a, resumeSettleWait)
	}
	env.mustRunAX(t, ns, "suspend", "task", parked)

	applyGatewayHosts(t, ns, gw, hostA, hostB)
	expectReachable(t, ns, running, b, policyCacheWait)
	expectReachable(t, ns, running, a, policyCacheWait)

	applyGatewayHosts(t, ns, gw, hostB)
	expectBecomesUnreachable(t, ns, running, a)
	expectReachable(t, ns, running, b, policyCacheWait)

	policy, err := env.SubstrateClient.GetActorEgressPolicy(t.Context(), ns, parked)
	if err != nil {
		t.Fatalf("GetActorEgressPolicy(%s): %v", parked, err)
	}
	var hosts []string
	for _, rule := range policy.GetRules() {
		hosts = append(hosts, rule.GetHttps().GetHostnames()...)
	}
	if len(hosts) != 1 || hosts[0] != hostB {
		t.Errorf("suspended task's egress policy allows %v, want only %s", hosts, hostB)
	}

	env.mustRunAX(t, ns, "resume", "task", parked)
	expectReachable(t, ns, parked, b, resumeSettleWait)
	expectUnreachable(t, ns, parked, a)
}

// TestE2E_NoGatewayNoEgressAfterResume verifies that a task without a Gateway
// has no egress policy and reaches nothing, before and after a suspend and
// resume.
func TestE2E_NoGatewayNoEgressAfterResume(t *testing.T) {
	ns := defaultAtespace
	task := uniqueName("task-nogw")
	env.deleteOnCleanup(t, ns, "task", task)
	a := "https://" + hostA + "/"

	env.apply(t, ns, taskManifest(t, ns, task, true))
	env.mustRunAX(t, ns, "resume", "task", task)
	expectUnreachable(t, ns, task, a)

	env.suspendResume(t, ns, task)
	expectUnreachable(t, ns, task, a)
	if _, err := env.SubstrateClient.GetActorEgressPolicy(t.Context(), ns, task); status.Code(err) != codes.NotFound {
		t.Fatalf("GetActorEgressPolicy after resume: got %v, want NotFound", err)
	}
}
