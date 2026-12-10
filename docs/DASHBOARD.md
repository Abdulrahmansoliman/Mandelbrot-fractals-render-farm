# The live dashboard

I run this from the project folder:

```powershell
.\.venv\Scripts\python.exe main.py
```

Then I open [the dashboard](http://127.0.0.1:8080/).
The same server has [API documentation](http://127.0.0.1:8080/docs).
The launcher first opens the dashboard without starting any coordinators or workers.
I choose my settings and press **Start new simulation**, or use **Restart saved
simulation** to recover the previous job. I stop the entire launcher with Ctrl+C.
**Stop simulation** stops only the coordinators and workers, keeping the page open.

## What I can do

**View summary**, beside **Simulation history**, shows the job outcome, leader
changes, failures and recovery without routine messages. **Statistics & comparison**
runs single coordinator and Raft sequentially with matching workloads, saves a
metrics table and exports JSON. Stop the live simulation before starting the
comparison. See [statistics and summaries](STATISTICS.md) for details.

Simulation settings come first, followed by a full-width failure controls panel.
Below that, the live cluster and image preview sit side by side on desktop.
Narrow windows stack the panels vertically so the controls and nodes stay readable.

- Choose 1 to 16 workers, including 7, and set the task timeout.
- Choose **Normal**, **Slow demo**, or **Extra slow demo** before starting a new simulation.
- Open **Plan chaos** before starting to schedule crashes, partitions, delay, loss and recovery. See [the chaos planner](CHAOS_PLAN.md) for timing and cancellation rules.
- Submit an 800 × 600 or 1200 × 900 job, or enter custom dimensions.
- Watch each coordinator's reported role, term, log length, committed length and applied length.
- Select a coordinator or worker to inspect it and filter the timeline.
- Kill or restart a chosen process. Kill leader targets the leader in the latest observed snapshot.
- Isolate a coordinator or the observed leader from its peers, then restore communication.
  The process stays alive; the cards and event arrows show the partition.
- Block a link between two chosen coordinators, or use **Total partition** to block every pair.
- Read the recovery status above the live nodes. After **Restore network**, see observed times for majority contact, new commitment, the next completed tile and replica catch-up. These are separate from election duration; [network recovery details](NETWORK_FAILURES.md) explain the measurements.
- Watch accepted image tiles appear. A running tile has an amber border; a failed tile has a red border.
- Select a tile, or enter its task ID, to see its attempt and worker.
- Expand the preview, switch between actual size and fit, and download the final PNG.
- Pause the view without pausing the cluster. Hidden browser tabs also stop polling.

The three Raft coordinators appear as compact cards in one row, with workers
underneath. Each card shows the name, role, term, Log, Commit and Applied counts.
Each card also shows **Local task state**: pending, running, completed and failed
counts from that node's own queue. Unavailable counts appear as a dash, never zero
or a copy of another node's values.

Selecting a coordinator opens its local task table with task ID, status, worker
(or the worker that completed it) and attempt. I can filter by status and browse
25 tasks per page. This observation does not add commands to the Raft log.
Replicas can temporarily show different task states while catching up. After a
node restarts with a saved job, **Rebuilt local queue from committed log** appears
in the important events and simulation summary. The table then follows any newer
committed commands as the node catches up.

Each node keeps its position during elections. Followers share the same blue
color; a gold card and **LEADER** badge show a node reporting leadership. During a partition, two nodes
can temporarily report leadership; the badge alone does not prove a majority.
I select a node or worker name to open its detailed state below the cluster.

The image preview fills its panel width without adding gray bars on either side.
**Expand** gives it more space; **Actual size** shows the original pixel size.
These display choices do not change the rendered image or downloaded PNG.

The dashboard draws smooth curved arrows from recorded messages, with separate
curves for each direction. Coordinator links arch above the cards; worker links
connect below them. Message names appear as plain text along the curves. The
**Recent messages** list also shows the sender, receiver, message type and outcome.
**Show arrows** starts with all messages. I can choose Raft or worker messages,
and selecting a process focuses its links. Each new message briefly lights its
curve, moves a dot along it, then fades away in under a second at normal pace.
Slow demo uses 2.55-second pulses; Extra slow uses 5.1-second pulses. Refreshes and late
acknowledgements do not restart that animation. Bursts on one link are combined
visually; the recent-message list keeps the latest message per direction for ten
seconds. The animation illustrates recorded activity, not measured travel time.
Only a recorded receipt lets the dot reach the destination. Reduced-motion mode
hides moving dots. To keep labels readable, at most
three worker links appear at once (fewer in narrow panels); other recent links
remain in the list. The timeline contains the individual events.
Sent, received, HTTP success, log acknowledgement and commitment are different
events. A missing reply does not prove a dropped request.

## Watching the first election

Starting a simulation immediately resumes the live view and moves to the cluster.
State and event observation stay available while processes start, elect a leader,
and commit the first job. Control buttons stay disabled until startup finishes.
Event polling runs separately from slower node snapshots, so an unavailable node
does not hold up the election messages.

The **First election** section under Recent messages retains election starts,
votes and the first elected leader for this run. Expand it to read the exchange
after the arrows fade. It is recorded history, not a claim about the current leader.
Later elections remain in the main timeline and full simulation history.

Slow modes change the real processes, not only the animation:

| Setting | Normal | Slow demo | Extra slow demo |
| --- | --- | --- | --- |
| Added delay per outgoing message | 0 | 0.5 s | 1.25 s |
| Election timeout | 3–5 s | 9–15 s | 18–30 s |
| Heartbeat interval | 1 s | 3 s | 6 s |
| Pause after a worker receives a task | 0 | 4 s | 10 s |
| Timeout multiplier | 1 | 3 | 6 |

HTTP, commit, task and worker retry waits scale together. For example, a configured
30-second task timeout becomes 90 seconds in Slow demo. Health checks and dashboard
observations have no artificial delay. Rendering itself still uses the same equation.
Recorded durations include these deliberate demo delays; use Normal for performance
measurements. Saved restarts retain their pace. A new simulation can choose another pace.

The view keeps 300 key events separately from 500 recent events, so heartbeats do
not immediately remove elections and task changes. Filters show up to 60 entries.
Event files remain bounded diagnostic traces; a gap means some history is missing.

## Existing jobs and a new experiment

Each simulation supports one job. **Start new simulation** stops the current
processes, creates a separate storage folder, starts three coordinators and my
chosen number of workers, then submits the new job after leader election.
Old databases stay saved. No Raft log or queue is deleted.

**Restart saved simulation** uses the same databases and the same settings.
Completed jobs remain completed. To render again or change worker count, I use
**Start new simulation**. **Stop simulation** leaves the dashboard available.
The last selected simulation is remembered across launcher restarts; it waits
for me to start it again.

With the default launcher, new simulation databases are in
`data/raft/simulations/<experiment-id>/`. `current.json` remembers the latest
experiment. Events remain under `data/events/<run-id>/`. Each process restart
gets a new run ID, so the page resets its event cursor and tile preview.

**Pause live view** only pauses the display. A visible banner explains this;
coordinators and workers keep running and may still print terminal output.
If two of the three coordinators are stopped, the remaining node cannot form
a majority. I restart nodes or the saved simulation to recover.

Changing only the dimensions can change the image's aspect ratio relative to its
complex-plane bounds. The two presets both keep a 4:3 image.

## How the code is separated

| File | One responsibility |
| --- | --- |
| `dashboard/observer.py` | Read a node's local queue metadata and copy accepted tile results. |
| `dashboard/gateway.py` | Collect node snapshots and forward requests to configured coordinators. |
| `dashboard/routes.py` | Expose the dashboard API and serve static files on the controls server. |
| `cluster/simulation.py` | Start, stop and restart simulations, preserve data, and remember settings. |
| `dashboard/static/simulation.js` | Handle configuration, startup progress and simulation buttons. |
| `dashboard/static/app.js` | Connect polling, view pause and process buttons. |
| `dashboard/static/cluster.js` | Draw node/worker state and recent message arrows. |
| `dashboard/static/traffic.js` | Position directed arrows at node edges and keep their labels apart. |
| `dashboard/static/traffic_events.js` | Combine send, receipt and failure evidence for each message. |
| `dashboard/static/traffic_effects.js` | Animate a brief message pulse without restarting it on each poll. |
| `dashboard/static/election.js` | Retain the first election's evidence separately from rendering traffic. |
| `demo_timing.py` | Define supported demo speeds, scaled timeouts and deliberate delays. |
| `dashboard/static/preview.js` | Fetch newly completed tiles, paint the canvas, and handle zoom/selection. |
| `dashboard/static/timeline.js` | Keep and filter the visible event history. |
| `dashboard/static/history.js` | Browse saved simulations, page through events, and download logs. |
| `dashboard/history_routes.py` | Serve saved history independently of live coordinator processes. |
| `events/history.py` | Index recorded files for full-history paging, filtering and export. |
| `dashboard/static/api.js` | Handle browser HTTP requests and shared DOM helpers. |
| `renderer/image_assembler.py` | Convert result values to pixels for tiles and the final PNG. |

No frontend packages or build command are required. The UI uses HTML, CSS and
JavaScript modules served by the existing FastAPI application.

## Reading state does not commit commands

`GET /dashboard/state` collects `/dashboard/snapshot` from all coordinators in
parallel with bounded HTTP timeouts. Each snapshot contains metadata, not pixel
grids or full Raft logs. The gateway chooses the available queue with the greatest
applied length for the preview. It does not declare that snapshot a quorum read.

`GET /dashboard/tiles/{task_id}?node_id=...&job_id=...` fetches one accepted tile.
In Raft mode, queue entries only become completed when their completion command
is committed and applied. Followers can therefore provide their known committed
pixels during an election. These reads do not call `_sync_queue()` and do not
change the log. Uncommitted results, wrong job IDs, and missing tiles are rejected.

The browser retains already painted tiles during an outage and fetches missing
ones again from a later available snapshot. HTTP tile responses are not cached
across experiments; the canvas keeps downloaded tiles for the current job.
The final PNG download still uses the existing leader operation and its quorum
check. Losing the majority can leave the local preview visible while final
download or job submission reports unavailable.

## Current limits

Coordinators launch together. Each process must answer `/health` before it is
ready; Windows startup and restoring saved state can take several seconds.
The settings area shows which nodes are starting and their elapsed time. The
launcher allows 30 seconds for readiness and records the measured startup time.
`No status reply` means the process is alive but its HTTP snapshot could not be
read. The card reports a timeout, connection failure or HTTP error separately.

After changing Python server code, I restart `python main.py` to load it.
**Stop simulation** stops the children while leaving the dashboard server open.
Refreshing the browser loads new JavaScript but does not reload Python endpoints.

Snapshots are observations made at slightly different times. Roles and queue
states can temporarily differ. A running process can be unreachable, and a node
reachable by the monitor may be unable to communicate with its peers.

The dashboard monitors single-coordinator mode too, but job submission and final
download in this UI currently use Raft. Single mode takes its job from `main.py`;
its preview represents accepted local results, not replicated commitment.

Partitions, worker disconnections and message delay/loss work through the
[network controls](NETWORK_FAILURES.md). Monitoring remains connected. I can schedule
failures in the chaos planner and run measured scenarios with throughput charts in
[Statistics & comparison](STATISTICS.md). The
implementation uses local event files and shared network rules, so remote
deployment will need event forwarding and rule distribution.

## Retry a failed task from the DLQ

I click a coordinator name, open **Local task state**, and choose **Failed (DLQ)**.
Each failed row has a **Retry task** button. Other rows have no retry button.
The table shows lifetime assignment attempts and their current limit.

I restore the faulty connections first, then retry the task. This returns only
that task to pending. If workers have stopped, I use **Restart** on a worker card;
retrying a task does not restart killed workers or remove network faults.

In Raft mode the dashboard sends the request to the observed leader. The leader
checks the current job and failed attempt, commits `RETRY_FAILED_TASK`, and each
replica removes the task ID from its DLQ and puts it back into its pending queue.
A follower or an isolated leader cannot confirm the retry without a majority.
The selected node's table can lag until it applies the command.

With a limit of three, failing attempts 1, 2 and 3 puts a task in the DLQ. Manual
retry allows attempts 4, 5 and 6. Attempt numbers never reset, so a late result
from attempt 3 cannot complete attempt 4, even if the worker ID is the same.
The next exhausted batch returns the task to the DLQ again. This is a manual,
bounded retry, not an infinite automatic retry loop.

Repeated clicks and a repeated request after a lost reply do not enqueue the
task twice or grant another batch. Run ID, job ID and failed attempt checks
protect against stale screens. Pending and completed tasks cannot be reopened
by a new retry request. A successful old request may still be acknowledged as
already requeued. The decision survives Raft SQLite replay. Single-coordinator
mode supports the same button locally but remains an in-memory baseline.

The history and summary include the retry. A previously finished job becomes
active again and records its new outcome when all tasks are terminal again.
See [DLQ behavior and failure cases](DLQ_RETRIES.md) for what consumes attempts.

After updating this code, I restart `python main.py` and refresh the browser.

## Checks

```powershell
.\.venv\Scripts\python.exe -m Tests.test_dashboard
.\.venv\Scripts\python.exe -m Tests.test_dashboard_http
.\.venv\Scripts\python.exe -m Tests.test_simulation
.\.venv\Scripts\python.exe -m Tests.test_history
node Tests/test_dashboard_ui.mjs
node Tests/test_local_tasks_ui.mjs
node Tests/test_dlq_retry_ui.mjs
.\.venv\Scripts\python.exe -m unittest Tests.test_dlq_retry
.\.venv\Scripts\python.exe -m Tests.test_dlq_retry_http
.\.venv\Scripts\python.exe -m Tests.test_queue_restoration
node Tests/test_traffic_layout.mjs
node Tests/test_traffic_events.mjs
node Tests/test_traffic_effects.mjs
node Tests/test_election_ui.mjs
node Tests/test_dashboard_startup_ui.mjs
python -m Tests.test_startup_observation
python -m Tests.test_demo_timing
python -m Tests.test_demo_simulation
```

These check hidden uncommitted results, read-only polling, partial PNG tiles,
leader failure and recovery, rejection of a second job, final pixel correctness,
event retention, and keeping old asynchronous tile responses out of a new job.
