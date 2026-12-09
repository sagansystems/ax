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
	"strings"
	"testing"
)

const gatewayWildcardManifest = `apiVersion: ax.io/v1alpha1
kind: Gateway
metadata:
  name: {{.Gateway}}
  atespace: {{.Atespace}}
spec:
  egress:
  - tlsPassthrough:
      hostnames: ["*"]
      ports:
        numbers: [443]
  - http:
      hostnames: ["*"]
      ports:
        numbers: [80, 8080]
`

const probeManifest = `apiVersion: v1
kind: Namespace
metadata:
  name: {{.Namespace}}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: probe
  namespace: {{.Namespace}}
spec:
  replicas: 1
  selector:
    matchLabels: {app: probe}
  template:
    metadata:
      labels: {app: probe}
    spec:
      containers:
      - name: probe
        image: {{taskImage}}
        command: ["python3", "-m", "http.server", "80"]
        ports:
        - containerPort: 80
---
apiVersion: v1
kind: Service
metadata:
  name: probe
  namespace: {{.Namespace}}
spec:
  selector: {app: probe}
  ports:
  - port: 80
    targetPort: 80
`

// TestE2E_GatewayWildcard verifies that a Gateway may allow every host with
// "*", and that the egress gateway still refuses loopback, link-local and
// metadata addresses. It logs which in-cluster Services such a task reaches.
func TestE2E_GatewayWildcard(t *testing.T) {
	ns := defaultAtespace
	gw := uniqueName("gw-star")
	task := uniqueName("task-gw-star")
	probeNS := uniqueName("ax-e2e-probe")
	env.deleteOnCleanup(t, ns, "gateway", gw)
	env.deleteOnCleanup(t, ns, "task", task)

	out := env.apply(t, ns, renderYAML(t, gatewayWildcardManifest, map[string]string{"Gateway": gw, "Atespace": ns}))
	assertContains(t, "'ax apply' of a \"*\" gateway", out, "gateway.ax.io/"+gw+" created")

	f := writeManifest(t, renderYAML(t, probeManifest, map[string]string{"Namespace": probeNS}))
	if _, err := env.kubectl("apply", "-f", f); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = env.kubectl("delete", "namespace", probeNS, "--ignore-not-found", "--wait=false") })
	if _, err := env.kubectl("-n", probeNS, "rollout", "status", "deployment/probe", "--timeout=3m"); err != nil {
		t.Fatal(err)
	}

	env.apply(t, ns, renderYAML(t, gatewayTaskManifest, map[string]string{"Task": task, "Gateway": gw, "Atespace": ns}))
	env.mustRunAX(t, ns, "resume", "task", task)
	expectReachable(t, ns, task, "https://"+hostA+"/", resumeSettleWait)

	// The sandbox connects to a public address, so the request reaches the
	// egress gateway, which resolves the name itself. IPv4 only: the host may
	// have no IPv6 route.
	public := strings.Fields(env.ssh(t, ns, task, "getent ahostsv4 "+hostA))[0]
	t.Logf("sending the address filter checks to %s (%s)", public, hostA)
	for _, name := range []string{"169.254.169.254.nip.io", "127.0.0.1.nip.io", "169.254.1.1.nip.io", "localhost"} {
		if got := egressStatus(t, ns, task, "--resolve "+name+":80:"+public+" http://"+name+"/latest/meta-data/"); !strings.HasPrefix(got, "403") {
			t.Errorf("GET http://%s via the gateway = %q, want 403", name, got)
		} else {
			t.Logf("GET http://%s via the gateway = %q", name, got)
		}
		if got := egressStatus(t, ns, task, "-k --resolve "+name+":443:"+public+" https://"+name+"/"); gotResponse(got) {
			t.Errorf("GET https://%s via the gateway over tlsPassthrough = %q, want no response", name, got)
		} else {
			t.Logf("GET https://%s via the gateway over tlsPassthrough = %q", name, got)
		}
	}
	for _, url := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://169.254.169.254.nip.io/latest/meta-data/",
		"http://127.0.0.1.nip.io/",
		"http://" + "probe." + probeNS + ".svc.cluster.local/",
		"http://ax-server." + env.AXSystemNamespace + ".svc.cluster.local:8080/healthz",
		"http://ax-echo." + env.AXSystemNamespace + ".svc.cluster.local/",
		"https://ax-echo." + env.AXSystemNamespace + ".svc.cluster.local/",
		"https://api.ate-system.svc.cluster.local/",
		"https://atenet-router.ate-system.svc.cluster.local/",
	} {
		t.Logf("record: GET %s = %q", url, egressStatus(t, ns, task, "-k "+url))
	}
}

const githubGatewayManifest = `apiVersion: ax.io/v1alpha1
kind: Gateway
metadata:
  name: {{.Gateway}}
  atespace: {{.Atespace}}
spec:
  egress:
  - https:
      hostnames: [github.com]
`

const githubWorkspaceManifest = `apiVersion: ax.io/v1alpha1
kind: Workspace
metadata:
  name: {{.Workspace}}
  atespace: {{.Atespace}}
spec:
  profile:
    image: {{taskImage}}
  setup:
    {{- if .Gateway }}
    gateway:
      name: {{.Gateway}}
    {{- end }}
    git:
    - name: hello
      repo: https://github.com/octocat/Hello-World.git
      ref: master
      depth: 1
`

// TestE2E_WorkspaceSetupGitHubEgress verifies that a Workspace clones from
// GitHub only when its setup Gateway allows github.com.
func TestE2E_WorkspaceSetupGitHubEgress(t *testing.T) {
	ns := defaultAtespace
	gw := uniqueName("gw-github")
	allowed := uniqueName("ws-github")
	denied := uniqueName("ws-github-nogw")
	env.deleteOnCleanup(t, ns, "gateway", gw)
	env.deleteOnCleanup(t, ns, "workspace", allowed)
	env.deleteOnCleanup(t, ns, "workspace", denied)

	env.apply(t, ns, renderYAML(t, githubGatewayManifest, map[string]string{"Gateway": gw, "Atespace": ns}))
	out := env.apply(t, ns, renderYAML(t, githubWorkspaceManifest, map[string]string{"Workspace": allowed, "Gateway": gw, "Atespace": ns}))
	t.Logf("apply with setup.gateway:\n%s", out)
	t.Logf("describe:\n%s", env.mustRunAX(t, ns, "describe", "workspace", allowed))

	out, err := env.runAX(ns, "apply", "-f", writeManifest(t, renderYAML(t, githubWorkspaceManifest, map[string]string{"Workspace": denied, "Gateway": "", "Atespace": ns})))
	if err == nil {
		t.Fatalf("apply without setup.gateway succeeded, want a setup failure:\n%s", out)
	}
	t.Logf("apply without setup.gateway: %v\n%s", err, out)
	if d, err := env.runAX(ns, "describe", "workspace", denied); err == nil {
		t.Logf("describe:\n%s", d)
	}
}
