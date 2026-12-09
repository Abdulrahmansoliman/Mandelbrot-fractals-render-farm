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

- Choose 1 to 16 workers, including 7, and set the task timeout.
- Submit an 800 × 600 or 1200 × 900 job, or enter custom dimensions.
- Watch each coordinator's reported role, term, log length, committed length and applied length.
- Select a coordinator or worker to inspect it and filter the timeline.
- Kill or restart a chosen process. Kill leader targets the leader in the latest observed snapshot.
- Watch accepted image tiles appear. A running tile has an amber border; a failed tile has a red border.
- Select a tile, or enter its task ID, to see its attempt and worker.
- Expand the preview, switch between actual size and fit, and download the final PNG.
- Pause the view without pausing the cluster. Hidden browser tabs also stop polling.

The dashboard draws arrows from recorded messages. It shows the latest direction
on each pair of endpoints to keep labels readable; the timeline contains the
individual events. Sent, received, HTTP success, log acknowledgement and commitment
are different events. A missing reply does not prove a dropped request.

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

Network partitions, deliberate message delay/loss, scripted chaos experiments,
and benchmark results are the next stage. This first version has real process
kill/restart controls. It uses the existing local event collector, so remote
deployment will need event forwarding.

## Checks

```powershell
.\.venv\Scripts\python.exe -m Tests.test_dashboard
.\.venv\Scripts\python.exe -m Tests.test_dashboard_http
.\.venv\Scripts\python.exe -m Tests.test_simulation
.\.venv\Scripts\python.exe -m Tests.test_history
node Tests/test_dashboard_ui.mjs
```

These check hidden uncommitted results, read-only polling, partial PNG tiles,
leader failure and recovery, rejection of a second job, final pixel correctness,
event retention, and keeping old asynchronous tile responses out of a new job.
