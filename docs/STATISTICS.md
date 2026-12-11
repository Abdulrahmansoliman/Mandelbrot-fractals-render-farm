# Statistics and comparison

## Graphs for a normal simulation

Charts are kept off the main dashboard. Click **Graphs** in the header or
**View graphs** beside a finished image to open a separate window. No comparison
is needed. The main chart shows rendering progress with rounded time labels and
up to six numbered major events explained below it. Flat sections mean no newly
accepted results, not necessarily that workers stopped computing. Nearby events
are omitted from the simple chart to keep its labels readable.
Expand **Detailed throughput and all event markers** to see throughput, election
attempts and the full marker list. This section starts collapsed.
The same graphs appear under **Your simulation** in **Statistics & comparison**.

They are rebuilt from saved events, so existing simulations can show them too.
Zero is recorded job creation, with initial elections before zero. The chart ends
at recorded job completion; idle heartbeats do not keep extending a finished chart.
Demo pacing and downtime are included. Restart sessions use saved wall-clock times,
so clock changes can distort timing. Missing events can undercount progress.
Long runs use larger bins to keep at most 600 intervals. Cumulative values are
shown at interval ends. Single-coordinator recomputation after restart counts again;
this curve measures accepted work, not the current number of unique stored tiles.

Graphs load only when the window opens or **Refresh graphs** is clicked. Starting
a different simulation closes the window and clears old data. Expand the data
tables below the plots for the recorded values. Close the window or press Escape
to return to the dashboard.

I can open **Statistics & comparison** beside **Simulation history**. I choose
the image size, bounds, iterations and worker count in Simulation settings first.
The comparison window uses those settings for both modes.

The top of the window shows **Your simulation**: recorded completed tiles, job
duration, throughput, retries, repeated computations and winning election rounds.
It reads the saved events even after I stop the simulation. I use **Refresh
statistics** to update these numbers, or **View summary** for its main events.
This duration runs from job creation to recorded completion, including demo pacing;
it is different from the controlled benchmark clock defined below.

The comparison table is separate. A normal simulation does not automatically
create a matched comparison. If I have not run one yet, the window explains this
and directs me to **Run comparison**. **Pause live view** pauses only the display;
**Stop live simulation** stops the processes before the benchmark starts.

1. Stop the live simulation using the button in the comparison window.
2. Choose no failures, a process crash, or one of the network scenarios below.
3. Choose the completed fraction at which the failure should happen, the restore/restart
   delay, task timeout, time limit and number of repetitions.
4. Click **Run comparison**. Each pair uses one single coordinator and three
   Raft nodes, with the same worker count and fresh storage. Runs are sequential,
   at normal pace. The order alternates across repetitions.
5. Inspect each row, open its summary, or download the comparison as JSON.

Closing the window does not cancel the comparison. **Cancel comparison** stops
the benchmark processes. A live simulation cannot start while it runs. Results
are saved in `data/raft/benchmarks/`; event histories are saved under `data/events/`.
An interrupted server run is marked interrupted after restarting the server.
Custom chaos plans are not used in this comparison.

## Network scenarios

| Scenario | What I change | Recovery |
| --- | --- | --- |
| Delay | Add the chosen milliseconds to each request and reply on every worker–coordinator link. | Clear the delay rules. |
| Dropped requests | Randomly drop the chosen percentage of outgoing worker requests. | Clear the loss rules; workers retry. |
| Dropped replies | Discard the chosen percentage of replies after the server handles the request. The operation may already have succeeded. | Workers retry the same operation; duplicate completions are handled safely. |
| Worker disconnection | Block one busy worker from every coordinator. | Reconnect it; its result is accepted if its attempt is still current, otherwise another attempt finishes the tile. |
| Leader partition | Isolate the current Raft leader from the other two coordinators. | The connected majority can elect a replacement; heal the links so replicas catch up. |
| Total partition | Block every Raft coordinator pair. | No majority can commit new work until links are healed. |

Delay and loss affect worker links in **both modes**, keeping Raft peer traffic
normal for those comparisons. The partition scenarios affect coordinator links
only; workers and monitoring stay connected. Single coordinator is **not
applicable** for those two scenarios, so it is skipped rather than measured as zero.
These are application-level HTTP fault controls, not operating-system packet loss.

Use **Restore / restart after (s)** for the fault duration. For a visible leader
replacement, allow around 8 seconds with the normal election settings. Shorter
partitions may heal before an election. Restoration also runs during cancellation
or error cleanup. Loss below 100% is random: both modes use the same percentage,
not an identical sequence of dropped messages. A short fault can affect no traffic;
check the recorded fault-event counts below each chart.

## What is measured

| Metric | Definition |
| --- | --- |
| Completion time | Worker release to the first observation of all accepted tile results. Includes worker startup, assignment, rendering and completion handling. Excludes coordinator startup and initial election. |
| Tiles per second | Total tiles divided by completion time. Shown only for a completed workload. |
| Election rounds | Winning candidate's election-start event to its leader event, listed separately for each successful round. Excludes failure detection and unsuccessful earlier rounds. Not applicable to single coordinator. |
| Useful work resumes | Failure injection to the next observed accepted tile. Other workers may continue throughout a worker crash. For a restarted single coordinator, newly accepted recalculated tiles count as progress. |
| Work after restore | Restore/restart completion to the next newly observed accepted tile. Not measured when no later work is observed, including jobs already finished before restoration. |
| Task retries | Extra recorded assignments of the same tile. Replica copies and replayed commands are excluded. |
| Repeated computations | Extra recorded render starts of the same tile, including interrupted computations. An HTTP retry of an already calculated result is counted separately in the summary. |
| Missing results | Expected tiles minus entries in the final reachable result manifest. Unreachable is shown as not measured, not zero. |
| Lost committed entries | Compare a saved committed prefix against recovery/final checkpoints. Only Raft has this metric. |
| Lost accepted results | Pre-failure result hashes missing or different at recovery/final checkpoints. A run can finish with zero missing tiles after recalculating results that were lost earlier. |

The benchmark saves a result/log checkpoint before the crash, another when a
usable coordinator is observed after restart, and a final checkpoint. Raft audit
responses are used only from the observed majority-contact leader after a
current-term entry is committed and its queue is applied. These checks cover
those snapshots, not every instant or every possible Raft safety violation.
They do not independently verify every pixel against a reference renderer.
Before a Raft run is marked completed, every coordinator must also expose the
same final result hashes and contain the observed leader's committed prefix.
`replicas_caught_up` records this final checkpoint in the exported JSON.

Single coordinator has an in-memory queue. Restarting it creates a fresh queue
for the same job. Raft restores its queue from its committed SQLite log. This is
part of the implementation comparison, rather than a pure protocol-speed test.

Failure injection follows observed progress, not an identical wall-clock time.
The runner records which process it killed and when. If the job finishes before
the requested failure can occur, the row says **scenario not reached**. Timeouts,
errors and failed tasks remain visible as outcomes. It never fills in estimated
performance or converts an unavailable measurement to zero.

This is a local benchmark. Monitoring, hashing checkpoints, event logging and
other programs on the computer affect measurements. Event-derived counts may
undercount if a killed process lost buffered events. Repeat runs to see variation;
the table shows individual trials. Memory and network usage are still future work.

## Throughput charts

Each finished run adds a chart under the table. Both modes use the same axes.
The line counts **accepted tile completions per second**, not messages sent or
tiles merely calculated. Replica copies, replay and HTTP retries do not multiply
the count. Recomputed accepted results after a single-coordinator restart do
count again, because that is work the restarted application performed.

The bins are one second wide; the final shorter bin uses its actual duration.
Zero is when workers are released. Initial elections appear at negative times,
so I can see them without including startup in the completion-time measurement.
Markers show fault injection, elections, elected leaders, restore/restart and
observed accepted work. Open **Event markers** for the exact times/messages or
**Throughput data** for the numbers. The final observation may include time
waiting for restoration and replica catch-up after rendering finishes.

The runner aligns these local processes using the same host's monotonic clock.
Charts are saved with the comparison and included in JSON export. Existing
comparisons without chart data are not reconstructed with invented values.
Recording gaps or killed-process buffers may undercount the chart, just like
the other event-derived metrics. An empty bin means no recorded acceptance.

## View summary

**View summary** sits beside history in the page header and beneath the finished
image. It also opens from a comparison row. I can choose a saved simulation and
refresh its summary, including its restart sessions.

The summary shows job outcome and counts, then the main events:

- Job creation and completion.
- The first election attempt of a node process and each elected leader.
- Requested kills, restarts, unexpected exits and startup failures.
- Partitions, changed network rules, restoration and observed recovery.
- Expired tasks, rejected results and commitment timeouts.
- Chaos actions and benchmark failure/recovery milestones.
- Recording gaps, if detected.

Routine sends, heartbeats, successful assignments and individual completions
stay in full history. Replicated applications of the same command appear once.
The window shows the latest 150 main events; **View full history** opens the same
simulation's complete saved trace. Timestamps help explain the sequence but are
not proof of causal ordering between different processes.

## Code and checks

- `statistics_lab/events.py`: reduces recorded events into counts and main events.
- `statistics_lab/summary.py`: reads saved histories for summaries.
- `statistics_lab/audit.py`: hashes accepted results and committed log entries.
- `statistics_lab/benchmark.py`: runs, measures, cancels and saves comparisons.
- `statistics_lab/scenarios.py`: injects and restores each process/network fault.
- `statistics_lab/timeline.py`: deduplicates accepted completions and records chart markers.
- `statistics_lab/routes.py`: exposes summaries, comparisons and JSON export.
- `dashboard/static/statistics.js`: the two windows.
- `dashboard/static/throughput.js`: shared-scale charts, event markers and data tables.

```powershell
.\.venv\Scripts\python.exe -m Tests.test_statistics
.\.venv\Scripts\python.exe -m Tests.test_benchmark_http
.\.venv\Scripts\python.exe -m Tests.test_benchmark_recovery
.\.venv\Scripts\python.exe -m Tests.test_benchmark_network
.\.venv\Scripts\python.exe -m Tests.test_benchmark_timeline
node Tests/test_statistics_ui.mjs
```
