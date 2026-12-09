# Apply an updated Gateway to the tasks that bind it

Related: google/ax#831 (index tasks by Workspace and Gateway), whose `ListTaskNamesByGateway` this change uses to find the bound tasks. No upstream issue tracks the behaviour change itself yet.

## Problem

A task copies its bound Gateway's rules into its actor's egress policy once, when the task is created. Editing the Gateway afterwards changes nothing for existing tasks, even across a suspend and resume; the only way to pick up new rules is to create a new task. Deployments with long-lived agent tasks, some of which never suspend, cannot add or remove a host without recreating every task.

## Change

1. **Resume re-applies the Gateway.** `TaskManager.Resume` reads the task's bound Gateway and makes its current rules the actor's egress policy before resuming the actor (`rebindGateway` in `internal/controller/task.go`). A task with no Gateway still gets no policy. This is a backstop for a task an update could not reach.
2. **UpdateGateway pushes to every bound task.** After the Gateway is saved, `applyGatewayToTasks` (`internal/server/gateway.go`) lists the bound tasks with `ListTaskNamesByGateway` and, under each task's lock, replaces the egress policy of every bound actor whatever its state (only a deleting actor is skipped). Suspended actors are included because the atenet router resumes a suspended actor on an incoming request without going through AX's Resume. Under the task's lock it re-reads the stored task and skips it if it is gone or now binds another Gateway, since the list was read before the lock. It waits for every task's lock at once and updates up to 8 actors at a time; waiting for the lock and then for a free slot takes at most the per-task lock timeout together, so a task never stays locked behind stalled updates of others.
3. **CreateTask catches an update it raced.** CreateTask binds the Gateway it read at the start and stores the task under the Gateway's shared lock. An update in between did not list the unsaved task, so under that lock CreateTask compares the stored Gateway with the one it bound and applies the stored rules if they changed (`saveNewTask` in `internal/server/server.go`).
4. **`substrate.Client.ReplaceActorEgressPolicy`** creates the policy when the actor has none, does nothing when the rules already match (after filling in the ports ate-api-server defaults), and otherwise calls `UpdateActorEgressPolicy` with the stored policy's uid and version as preconditions, so a concurrent change makes the update fail instead of overwriting it.

### Failure behaviour

- The Gateway is saved first. Every bound task is then tried, up to 8 at a time; one failure does not stop the others.
- If Agent Substrate refuses the rules (`InvalidArgument`) for any task, the previous Gateway is saved again, tasks that took the new rules get the previous ones back, on a context detached from the request so a passed deadline cannot stop it, and UpdateGateway returns `InvalidArgument: Agent Substrate refused gateway "<gw>"'s rules; the gateway was not changed: …`. AX admission does not check everything Substrate does (a port above 65535, for example), and without this a refused edit would stay saved and make the next Resume of every bound task fail. With no bound task, nothing checks the rules until a task binds the Gateway, as upstream.
- If others fail, UpdateGateway returns `Unavailable: gateway "<gw>" saved, but applying it to N of M bound tasks failed; apply it again to retry: task "<t>": …`. Applying the same Gateway again retries; actors whose policy already matches are skipped.
- Each Substrate call retries transient errors (`callWithRetry`); nothing retries the update as a whole.
- UpdateGateway holds the Gateway lock and takes each task's lock in turn. A Resume holds the task lock for up to `WorkspaceReadyTimeout`, so UpdateGateway waits at most `Options.GatewayTaskLockTimeout` (default 10s) per task and reports a task it could not lock as failed. Because every lock is awaited at once, any number of locked tasks costs one timeout, which keeps the call inside `ax apply`'s 30s deadline. A task that times out keeps its old rules until the Gateway is applied again or the task is resumed through AX; nothing retries it in the background.

### Observed timing

In Kind with Substrate v1.0.1, an added host answered within about 9 seconds while the task stayed running, and a removed host stopped resolving within about 1 second.

## Tests

- `internal/controller/task_test.go` `TestTaskManager_ResumeReappliesGateway`: a resume applies the Gateway's current rules and leaves a task without a Gateway with no policy.
- `internal/server/server_test.go`:
  - `TestServer_UpdateGatewayAppliesToRunningTasks`: running and suspended tasks get the update and an unbound task is untouched; with one actor failing the update, the Gateway is saved, the others are updated, the error names only the failed task, and applying again fixes it; when Substrate refuses the rules for one task, the Gateway and every task keep the previous rules.
  - `TestServer_UpdateGatewaySkipsTaskReboundAfterListing`: a task rebound to another Gateway between the listing and its lock keeps its rules.
  - `TestServer_UpdateGatewayBoundsTaskLockWait`: with ten tasks' locks held, more than the concurrency limit, UpdateGateway reports them after one timeout and still updates the free task.
  - `TestServer_UpdateGatewayReleasesLockWaitingForSlot`: with eight updates stalled, a ninth task gives up its lock within the per-task timeout.
  - `TestServer_UpdateGatewayUndoesRefusalAfterDeadline`: a refusal is undone even when the request's deadline passes while another task's lock is awaited.
  - `TestServer_CreateTaskAppliesGatewayUpdatedDuringCreate`: a Gateway updated after CreateTask read it reaches the new task.
- `internal/substrate/substratetest` gains `UpdateActorEgressPolicy` and a hook to make it fail.
- `test/e2e/gateway_policy_test.go`:
  - `TestE2E_GatewayUpdateAppliedToTasks`: adding a host reaches a running task without a suspend; removing a host stops it; a task suspended during both updates has the result in its actor's egress policy before it is resumed, and uses it after.
  - `TestE2E_NoGatewayNoEgressAfterResume`: a task without a Gateway has no egress policy before or after resume.
- `test/e2e/e2e_test.go` `TestE2E_GatewayEgress` step 7 now expects an edited Gateway to apply on resume.
