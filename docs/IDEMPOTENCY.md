# Completion idempotency

In the dashboard, click a coordinator name, filter its local task list to
**Completed**, and click **Resend completion** beside a task. This Raft-only
action asks the current leader to pass the saved worker ID, attempt and pixels
through the same completion handler. It reports duplicate recognition and whether
the task record stayed unchanged. It does not restart the worker or recalculate
the tile. Pause, missing leadership, and stale simulation/job selections prevent
the action. A lost reply is reported as an error rather than assumed success.

In Raft mode, resending an accepted completion has the same task-state effect as
sending it once. Within the current simulation, the identity is the task ID,
worker ID and assignment attempt. The result must also match the accepted pixels.

| Request | API outcome | Task state |
| --- | --- | --- |
| First valid completion | HTTP 200, `accepted: true`, `status: completed` | Stores the result and completes the task |
| Identical retry | HTTP 200, `accepted: true`, `status: already_completed` | Unchanged |
| Same identity, different valid pixels | HTTP 422, different-result error | Original result preserved |
| Old assignment attempt or wrong worker | HTTP 200, `accepted: false`, `reason: stale_assignment` | Unchanged |

The stale-assignment response is an application-level rejection even though its
HTTP status is 200. Workers must inspect `accepted`.

`RaftCoordinator.complete_task()` holds the request lock, commits `SYNC_QUEUE`
to establish current committed state, and then checks the assignment and result.
Only a new valid completion proposes `COMPLETE_TASK`. A retry may add a
`SYNC_QUEUE` log entry and diagnostic events; idempotency means the task is not
completed twice, not that every internal log stays unchanged. An isolated leader
cannot confirm a duplicate without establishing that committed state.

Run the focused API tests from the project directory:

```powershell
python -m Tests.test_completion_idempotency
```

These tests cover sequential retries, concurrent retries, conflicting pixels
and wrong workers, obsolete attempts before and after the new attempt completes,
and retrying after SQLite recovery. They inspect committed completion commands,
compare queue state and count calls that apply completion. They use the actual
ASGI routes and SQLite with a single-node Raft cluster and a controlled election;
they do not simulate a network partition.
They also check the resend endpoint and the dashboard's run guards and leader routing.
Run `node Tests/test_completion_resend_ui.mjs` for button and feedback checks.

Related checks:

```powershell
python -m Tests.test_raft_completion
python -m Tests.test_raft_worker_recovery
```

The first checks controlled quorum acknowledgments, uncertain commitment and
replacement of uncommitted entries. The second runs three real coordinator
processes and workers over HTTP, loses a successful completion reply, changes
leaders, and checks restart recovery and obsolete-result rejection.

This verifies completion idempotency in Raft mode. It is not a claim that every
API is idempotent or that computation happens exactly once: an expired task can
be computed again by another worker.
