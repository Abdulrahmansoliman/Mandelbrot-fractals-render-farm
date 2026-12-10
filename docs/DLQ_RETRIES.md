# Failed tasks and manual retries

The DLQ is `Task.dead`: a list of failed task IDs. Full task records remain in
`Task.tasks`. Each Raft coordinator rebuilds both from committed commands saved
in its SQLite database.

An attempt is one accepted assignment to a worker. It is not one HTTP request.
Three attempts means the original assignment plus at most two automatic
reassignments. Polling, heartbeats, and retrying an HTTP request do not increase
this number. Asking again while assigned returns the existing assignment.

## How a task reaches the DLQ

The current system uses assignment deadlines. There is no separate worker
failure-report endpoint and no periodic lease renewal. The leader observes an
expired running assignment and proposes `EXPIRE_TASK`. Applying that committed
command either puts the task back into pending or, at its attempt limit, marks
it failed and adds its ID to the DLQ.

| Situation | What can consume the attempt? |
| --- | --- |
| Worker killed, crashes, or its machine disappears | No accepted result arrives; its assignment expires. |
| Rendering throws an exception | The worker process exits; the coordinator later expires its assignment. |
| Rendering or a paused worker takes longer than its deadline | Expiration can win before the result is committed. A later result from an expired/reassigned attempt is rejected. |
| Worker cannot reach a coordinator | A blocked link, dropped request, long delay, or connection loss can prevent completion before committed expiry. |
| Assignment reply is lost | The assignment already exists, but the worker may not receive it before expiry. A timely retry gets the same assignment. |
| Result is invalid | Validation rejects it. The current worker raises an error and exits; its still-running assignment can expire later. |
| Leader dies while a task is running or a result is uncommitted | A replacement may commit the result, or may expire the unfinished assignment. Leadership change alone does not consume another attempt. |
| Raft cannot form a majority | Neither completion nor expiration can commit. Once a majority is restored, the leader can expire overdue assignments. Time spent partitioned does not create assignments by itself. |
| Saved simulation is stopped while work is running | On restart, its saved wall-clock deadline can already have passed, allowing committed expiry. |

These situations must affect successive assignments to exhaust the allowance.
If all workers stay dead, an expired task returns to pending and stays there;
it does not burn the remaining attempts while waiting for a worker.

A lost reply **after completion has committed** does not make the task fail.
The worker can resubmit the same result and receive `already_completed`.
The leader serializes completion and expiration decisions; whichever valid
decision is committed first determines the task's state. Passing a deadline
alone does not mutate a replica's queue.

## Manual retry

In the dashboard: coordinator name → Local task state → Failed (DLQ) → Retry task.
The request carries the simulation ID, job ID and the failed assignment attempt.
Only a matching failed task can receive a new batch of attempts.

For `max_attempts=3`:

```text
Attempts 1, 2, 3 expire → FAILED / DLQ
Click Retry task       → PENDING, lifetime attempt limit becomes 6
Next assignment       → attempt 4
Attempts 4, 5, 6 expire → FAILED / DLQ again
```

The retry itself does not assign a worker. It leaves every other task unchanged,
including accepted tile results. Repeated requests for that same failed attempt
do not grant another batch. Attempt numbers keep increasing to reject old results.

Restore the underlying fault before retrying. Restart stopped workers explicitly.
If no majority is available, the UI cannot confirm a Raft retry. A timeout can
mean an uncertain outcome; inspect refreshed state and retry the same operation
instead of assuming the task moved. SQLite replay restores committed retry
decisions and their attempt limits after a coordinator restart.
