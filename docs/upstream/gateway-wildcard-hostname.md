# Allow a bare `"*"` hostname in Gateway egress rules

Related: google/ax#798 (Gateway: allow egress to all hosts), which is open and has no agreed design.

## Problem

`ax apply` rejects a Gateway rule whose hostname is `*` alone, because it "matches every host, including hosts inside the cluster" (`deniedEgressHostname` in `internal/apivalidation/gateway.go`). Agents that browse the web, install packages from many mirrors, or call APIs found at run time cannot list their hosts in advance, so there is no way to give them general internet access through a Gateway.

Agent Substrate itself accepts `*`. Since Substrate v1.0.1, atenet-egress resolves each hostname itself and refuses connections to loopback, link-local and cloud metadata addresses (`resolved_address_filter` in `atenet-egress.yaml`), so `*` no longer reaches the egress gateway's own localhost or the metadata server.

## Change

- Remove the `name == "*"` case from `deniedEgressHostname`. Every other check stays: IP addresses, `localhost` and names under it, and `tlsPassthrough` rules without `ports` are still rejected.
- Reject `*` in an `http` or `https` rule that sets `effects` (`ValidateCustom_GatewaySpec_Egress`), because `effects.replace_headers` would then add its credential to requests to every host.
- Remove the matching line from "`ax apply` rejects a rule that" in `docs/manifests.md`.

This is the smallest change that unblocks the use case. It does not add the explicit `allowAll` rule #798 proposes; if upstream prefers that shape, this patch can become its implementation detail.

## What `*` still reaches

Verified in Kind with Substrate v1.0.1:

- Loopback and link-local destinations are refused. Over `http` the egress gateway answers 403 for `169.254.169.254.nip.io`, `127.0.0.1.nip.io`, `169.254.1.1.nip.io` and `localhost`; over `tlsPassthrough` it closes the connection.
- The filter does not cover RFC 1918 or cluster CIDRs. A `*` `tlsPassthrough` rule gives a task a TLS path to any in-cluster Service the egress gateway can reach, including Substrate's control API (`api.ate-system:443` answered 415). That API still requires its own credentials, but a deployment that allows `*` should add a NetworkPolicy, or Substrate should extend the filter to private ranges. #798 lists "excludes in-cluster destinations" as a requirement; this patch does not meet it on its own.

## Tests

- `internal/apivalidation/gateway_test.go`: `*` is accepted in `http`, `https` and `tlsPassthrough` rules without effects and in UpdateGateway, and rejected in an `http` or `https` rule that sets a credential header.
- `test/e2e/gateway_wildcard_test.go`:
  - `TestE2E_GatewayWildcard` creates a Gateway with `tlsPassthrough ["*"]` on 443 and `http ["*"]` on 80 and 8080, reaches `https://example.com`, and checks that the address filter refuses loopback, link-local and metadata names. The checks use `curl --resolve` to a public address so the request reaches the egress gateway, which then resolves the name itself; without it the sandbox network refuses those addresses before egress.
  - `TestE2E_WorkspaceSetupGitHubEgress` checks that a workspace's `setup.gateway` allowing github.com lets setup clone a repository, and that setup fails without it.
