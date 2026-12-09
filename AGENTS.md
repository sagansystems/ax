# Working on AX

AX is a declarative, Kubernetes-shaped orchestrator for sandboxed agent tasks
on [Agent Substrate](https://github.com/agent-substrate/substrate): four kinds
(`Task`, `Workspace`, `Model`, `Gateway`; `ax.io/v1alpha1`) and a `kubectl`-like
CLI. Read `DESIGN.md` before touching the task manager or server.

## Layout

```
cmd/ax                  CLI
cmd/ax-server           Control plane (gRPC API, task actor lifecycle)
cmd/ax-runner, runner/  PID 1 in the sandbox: sets up the Workspace, supervises the agent
client/                 Public Go client (alpha)
pkg/apis/v1alpha1       API: *.proto (source) -> *.pb.go (generated), types.go (YAML codec)
internal/apivalidation  Server-side manifest admission
internal/controller     Task and workspace lifecycle on Substrate
internal/server         gRPC handlers
internal/store          memory + postgres backends
internal/substrate      The only client of the Substrate Control API
internal/install        ax local / ax install: Kind cluster, Substrate bootstrap
internal/workspace      spec.setup: git, files, skills, commands
internal/metadata, internal/guest  In-sandbox metadata server and guest services
deploy/                 Canonical ax-server + postgres manifests (embedded)
test/e2e                Kind-based E2E; skips unless AX_E2E=true
docs/manifests.md       User-facing API reference
```

## Build and test

CI runs exactly this:

```bash
make verify               # generate, tidy, fmt, golangci-lint; CI fails on any diff
go build ./cmd/ax ./cmd/ax-server ./cmd/ax-runner
go test ./...             # E2E tiers self-skip
```

Opt-in tiers (`docs/development.md`, `test/e2e/README.md`):

- Postgres: `AX_TEST_POSTGRES_URL=postgres://ax:ax@localhost:5432/ax?sslmode=disable go test -count=1 ./internal/store/postgres/...`
- E2E: `make test-e2e`
- Local install: `make test-local-install`

## Rules

- **Generated code.** `*.pb.go` and the `zz_generated.validation.go` files are
  generated; edit the `.proto` or `.validation-extensions.yaml` and run
  `make generate`.
- **New API fields** go in the kind's `.proto` (shared messages in
  `common.proto`), get mapped in `types.go`, get validated with `+k8s:` tags or
  in `internal/apivalidation`, and get documented in `docs/manifests.md`.
- **Postgres schema.** `schema.sql` and `schema.go` in `internal/store/postgres`
  change together.
- **Substrate.** Only `internal/substrate/client.go` constructs a Control API
  client; add new calls there. Unit tests use the in-process fakes
  (`mockControlServer` in `internal/controller/task_test.go`,
  `internal/substrate/substratetest`). Load `/substrate` first.
- **Images** in `profile.image` must be digest-pinned; Substrate rejects tags.
- **`ax ssh`** works only when the task sets `spec.debug: true`.
- **License header.** Every `.go`, `.sh`, `Makefile`, and `Dockerfile` carries
  the Apache-2.0 header (copy it from `Makefile`).

## Skills

Load the matching skill before editing:

| Skill | Load when |
|---|---|
| `/substrate` | Touching `internal/substrate`, `internal/install`, `internal/guest`, `internal/metadata`, or any `ate-system` address; bumping Substrate; triaging E2E |
| `/sync-contract` | After any code change, before declaring it done |

Skills live in `skills/<name>/SKILL.md`. Add a row here when you add one.

## Fork differences

This is Gladly's fork (`sagansystems/ax`) of `google/ax`, synced to v0.4.0.
The module path stays `github.com/google/ax`. Keep fork changes few and small
so upstream syncs merge cleanly.

- **Deploys from main.** `.github/workflows/gladly-ax-server-image.yml`
  publishes `docker.io/sagan/ax-server`, `docker.io/sagan/ax-runner-volume`
  (from upstream's `Dockerfile.runner-volume`) and an `ax` CLI release on every
  push to `main`, tagged with the commit's first 8 hex characters, and Kargo
  promotes ax-server to ax.gladly.cloud. Upstream syncs land on an integration
  branch (`gladly/ax-vX.Y.Z`) first, as a merge commit; CI runs for `gladly/**`
  pull requests. Pushes to `gladly/**` publish the same images and a
  prerelease CLI under `<branch>-<sha8>` tags, which Kargo ignores, so they can
  be tested before `main` moves. Never give a non-`main` build an 8-hex tag.
- **Rulesets.** `.github/workflows/rulesets.yml` runs only in `google/ax`;
  the fork's rulesets are not managed from `.github/rulesets/`.
- **`/readyz`** on ax-server pings PostgreSQL with a 1s deadline
  (`Options.Ready` in `internal/server/server.go`, `Store.Ping`); `/healthz`
  stays the liveness check.
- **`--max-connection-age` / `--max-connection-age-grace`** make gRPC clients
  reconnect so they spread across replicas (`internal/server/connage.go`).
- **Port-forward wait.** `internal/tunnel` waits up to 60s for kubectl to
  listen, because Teleport's `tsh` credential plugin is slow.
- **Substrate** is pinned to v1.0.1.
- **Egress** uses upstream Gateways; the fork no longer has its own egress
  policy.
- **Gateway `"*"` hostname** is allowed (`deniedEgressHostname` in
  `internal/apivalidation/gateway.go`); upstream rejects it pending
  google/ax#798. See `docs/upstream/gateway-wildcard-hostname.md`.
- **Gateway updates reach existing tasks.** `UpdateGateway` applies the new
  rules to every task that binds the Gateway, suspended ones included, and
  restores the previous rules if Substrate refuses them; every Resume
  re-applies the bound Gateway's current rules. Upstream applies a Gateway
  only at task creation. See
  `docs/upstream/gateway-update-running-tasks.md`.
- **Locks primary key upgrade** in `internal/store/postgres/schema.sql`
  matches only our `locks` table (`'locks'::regclass`). See
  `docs/upstream/locks-migration-schema.md`.
- **`/sync-contract`** skill is kept; upstream removed it in google/ax#783.
- **`docs/upstream/`** holds the write-ups of fork patches held for upstream;
  its README lists their status.

## Done means

1. `make verify`, the build, and `go test ./...` pass.
2. The Postgres, E2E, or local install tier passes if you touched that area.
3. `/sync-contract` finds `AGENTS.md` and `skills/` in step with the code.
