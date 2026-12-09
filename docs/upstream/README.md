# Patches held for upstream

Fork changes that belong in `google/ax`. Each file below is written so it can be pasted into an upstream issue or pull request. None has been proposed upstream yet; open them only when Albert decides to.

| Patch | Status | Fork commits |
|---|---|---|
| [Allow a bare `"*"` hostname in Gateway egress rules](gateway-wildcard-hostname.md) | held | `f92e0bf` and `5f07423` (change), `40c3c3a`, `1693d98` and `a5facda` (E2E) |
| [Apply an updated Gateway to the tasks that bind it](gateway-update-running-tasks.md) | held | `7300528` (resume), `946e837` (update), `97bb86c` (lock wait), `a521d38` (binding recheck), `fb2bd47` (suspended tasks, concurrency, refusal rollback), `cfac355` (create race, rollback context, lock waits), `32bfd54` (slot wait), `61f2448` (E2E) |
| [Restrict the locks primary key upgrade to AX's own table](locks-migration-schema.md) | held | `bfb1452` |

The commits were squash-merged into `gladly/ax-v0.4.0` by sagansystems/ax#20 and stay reachable through that pull request.
