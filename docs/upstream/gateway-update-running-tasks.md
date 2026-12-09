# Apply an updated Gateway to the running tasks that bind it

Related: google/ax#831 (index tasks by Workspace and Gateway), whose `ListTaskNamesByGateway` this change uses to find the bound tasks. No upstream issue tracks the behaviour change itself yet.

## Problem

A task copies its bound Gateway's rules into its actor's egress policy once, when the task is created. Editing the Gateway afterwards changes nothing for existing tasks, even across a suspend and resume; the only way to pick up new rules is to create a new task. Deployments with long-lived agent tasks, some of which never suspend, cannot add or remove a host without recreating every task.

## Change

1. **Resume re-applies the Gateway.** `TaskManager.Resume` reads the task's bound Gateway and makes its current rules the actor's egress policy before resuming the actor (`rebindGateway` in `internal/controller/task.go`). A task with no Gateway still gets no policy.
2. **UpdateGateway pushes to running tasks.** After the Gateway is saved, `applyGatewayToRunningTasks` (`internal/server/gateway.go`) lists the bound tasks with `ListTaskNamesByGateway` and, under each task's lock, replaces the egress policy of every actor that is `RUNNING` or `RESUMING`. Under the task's lock it re-reads the stored task and skips it if it is gone or now binds another Gateway, since the list was read before the lock. Suspended tasks are skipped; step 1 covers them on resume.
3. **`substrate.Client.ReplaceActorEgressPolicy`** creates the policy when the actor has none, does nothing when the rules already match (after filling in the ports ate-api-server defaults), and otherwise calls `UpdateActorEgressPolicy` with the stored policy's uid and version as preconditions, so a concurrent change makes the update fail instead of overwriting it.

### Failure behaviour

- The Gateway is saved first. Every bound task is then tried in turn; one failure does not stop the others.
- If any fail, UpdateGateway returns `Unavailable: gateway "<gw>" saved, but applying it to N of M bound tasks failed; apply it again to retry: task "<t>": …`. Applying the same Gateway again retries; actors whose policy already matches are skipped.
- Each Substrate call retries transient errors (`callWithRetry`); nothing retries the update as a whole.
- UpdateGateway holds the Gateway lock and takes each task's lock in turn. A Resume holds the task lock for up to `WorkspaceReadyTimeout`, so UpdateGateway waits at most `Options.GatewayTaskLockTimeout` (default 10s) per task and reports a task it could not lock as failed.

### Observed timing

In Kind with Substrate v1.0.1, an added host answered within about 9 seconds while the task stayed running, and a removed host stopped resolving within about 1 second.

## Tests

- `internal/controller/task_test.go` `TestTaskManager_ResumeReappliesGateway`: a resume applies the Gateway's current rules and leaves a task without a Gateway with no policy.
- `internal/server/server_test.go`:
  - `TestServer_UpdateGatewayAppliesToRunningTasks`: running tasks get the update, a suspended task gets it on resume, an unbound task is untouched; with one actor refusing the update, the Gateway is saved, the other task is updated, the error names only the failed task, and applying again fixes it.
  - `TestServer_UpdateGatewaySkipsTaskReboundAfterListing`: a task rebound to another Gateway between the listing and its lock keeps its rules.
  - `TestServer_UpdateGatewayBoundsTaskLockWait`: with one task's lock held, UpdateGateway reports that task after the timeout and still updates the other.
- `internal/substrate/substratetest` gains `UpdateActorEgressPolicy` and a hook to make it fail.
- `test/e2e/gateway_policy_test.go`:
  - `TestE2E_GatewayUpdateAppliedToTasks`: adding a host reaches a running task without a suspend; removing a host stops it; a task suspended during both updates gets the result on resume.
  - `TestE2E_NoGatewayNoEgressAfterResume`: a task without a Gateway has no egress policy before or after resume.
- `test/e2e/e2e_test.go` `TestE2E_GatewayEgress` step 7 now expects an edited Gateway to apply on resume.
