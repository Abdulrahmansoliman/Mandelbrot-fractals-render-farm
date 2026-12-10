# Plan chaos before a simulation

I open **Simulation settings → Plan chaos**, add timed actions, then press
**Save plan**. Nothing fails yet. I press **Start new simulation** to start
the job and its plan together.

The planner includes a recovery example:

| Time after job startup | Action |
| --- | --- |
| 5 seconds | Kill worker_1 |
| 12 seconds | Restart worker_1 |
| 18 seconds | Isolate the current leader |
| 30 seconds | Restore the network |

I can edit or remove those actions, or clear the example and create my own.
I choose **Slow demo** or a larger image to keep rendering active long enough
to watch failures during work. The schedule uses real seconds; slow mode does
not multiply these times.

## Available actions

- Kill or restart a chosen worker or coordinator.
- Kill the current observed leader. **Restart the leader killed by this plan**
  remembers which node that action actually killed.
- Isolate a coordinator or the current observed leader.
- Block two coordinators, or partition all coordinators.
- Set delay, request loss, response loss or a complete block between a worker
  or coordinator and a chosen coordinator (or all coordinators).
- Restore all network connections, including recovery measurements.

Connections are affected in both directions. Monitoring stays connected.
Restoring the network does not restart killed processes; I add restart actions.

## Timing and results

The countdown starts after the new cluster starts and job creation commits.
It excludes process startup and the first election. At time zero, workers may
already be requesting tasks.

The server runs the plan in a background thread. Closing the browser, pausing
the live display, or finishing the image does not stop it. **Scheduled chaos**
shows scheduled and actual times, successes, skipped actions and failures.
Events also appear in the timeline and saved history.

Actions run one at a time in time order; equal times keep their list order.
A slow restart can delay the next action. If no leader is reachable, a leader
action fails. Later actions still run, including restoration. Completed means
the action ran; it does not prove recovery. I check the recovery panel,
committed state and final image for that.

**Cancel pending actions** stops future actions and leaves existing faults in
place. Stopping, restarting, or starting another simulation cancels pending
actions too. Old schedules cannot act on a new run. **Restart saved simulation**
does not replay the plan.

Before a new run starts, the plan stays in this page. Once submitted, it is
saved with the simulation settings and recorded in event history. After a
launcher crash, the scheduler does not resume a countdown. Random loss is
sampled for each message, so repeating the same plan does not guarantee
identical message failures or timings.

Plans allow up to 30 actions, each between 0 and 3600 seconds. Unknown node
or worker IDs and invalid settings are rejected before stopping the current run.

## Code and tests

| File | Role |
| --- | --- |
| `cluster/chaos_plan.py` | Validates steps and participants. |
| `cluster/chaos_runner.py` | Schedules actions, cancels and records results. |
| `cluster/chaos_actions.py` | Calls existing process and network controls. |
| `cluster/network_actions.py` | Shares restoration with manual controls. |
| `cluster/simulation.py` | Starts plans with new jobs and cancels them when changing runs. |
| `dashboard/static/chaos.js` | Edits a plan and displays progress. |

No Raft rules are changed by the scheduler.

```powershell
.\.venv\Scripts\python.exe -m Tests.test_chaos
.\.venv\Scripts\python.exe -m Tests.test_chaos_http
node Tests/test_chaos_ui.mjs
```

The HTTP test runs three real coordinators, schedules a leader crash and restart,
worker response loss, a total partition, and restoration. It checks rendering
finishes, cancellation works, and saved restarts do not replay the plan.
