# Mandelbrot Fractals Render Farm

## What am I doing?

I am building a system that uses several worker processes to draw one
Mandelbrot image. I split the image into small rectangles called **tiles**.
Each worker calculates some tiles, then I put the results together into one image.

The main goal is to learn how to share work between workers and recover when
something fails. For example, if one worker stops halfway through, another
worker should finish its missing tiles. I should not need to start the whole
image again.

**The project is still in progress.** I have one coordinator and workers
communicating over HTTP, with task timeouts and worker crash recovery.
I also have three Raft nodes with SQLite storage. Workers can request tiles,
submit results, and find a replacement leader after a failure. Committed jobs,
assignments, results and retries survive a coordinator restart. Once every tile
is completed, I can view or download the final PNG from the Raft leader.
I now have a live dashboard with process controls, message activity, an event
timeline and an image preview that fills in tile by tile.
I can isolate a coordinator or the current leader, keep the processes alive,
and restore communication to watch Raft recover. I can also delay messages, drop requests or replies, and disconnect a worker from one or all coordinators. See [network failures](docs/NETWORK_FAILURES.md).
Before starting, I can open **Plan chaos**, schedule failures and recovery actions,
then run them automatically with the new simulation. See [the chaos planner](docs/CHAOS_PLAN.md).
I can also open **Statistics & comparison** to run single coordinator and Raft
with the same workload, compare normal runs, crashes, delays, message loss and
worker disconnections. Raft also has partition/healing benchmarks. Saved throughput
charts mark failures, elections and recovery. **View summary**, beside history, shows the main failures, leader changes,
recovery and job outcome. See [statistics and summaries](docs/STATISTICS.md).

I now record structured events from the coordinators, workers and process
controls. I can follow messages, acknowledgements, committed commands, task
results and restarts through the same event format.

## How do I run it?

First set the shared dashboard login using the PowerShell instructions in
[Dashboard authentication](docs/AUTH.md). Both launchers require these credentials.

**Processes are the default**, both locally and on the small Azure VM. Each
coordinator runs in its own Python process with a separate SQLite database.
Docker is optional; see [Docker mode](docs/DOCKER.md). The complete Docker Azure
version, including subsequent fixes, is saved at Git tag
[`docker-azure-2026-12-11`](https://github.com/Abdulrahmansoliman/Mandelbrot-fractals-render-farm/tree/docker-azure-2026-12-11).

For the public Azure HTTPS deployment, optional SSH access and smaller workload limits, see
[the Azure deployment guide](docs/AZURE.md).

From the project folder, with my virtual environment activated, I run:

```powershell
python main.py
```

This opens the dashboard server. I visit **http://127.0.0.1:8080/**, choose my
image settings and worker count (1 to 16), then press **Start new simulation**.
The simulation starts three Raft coordinators and the chosen number of workers.
Seven workers is a valid choice; the coordinator count is separate.

I can stop a simulation while keeping the dashboard open. **Restart saved
simulation** recovers the existing job. **Start new simulation** creates a fresh
job in a separate folder and keeps the previous databases. The page shows live
processes, message activity, accepted tiles and the final PNG.

I press `Ctrl+C` in the launcher's terminal to stop the whole application.
**Pause simulation** suspends coordinators and workers; Resume continues the same processes.
For the single-coordinator baseline I still change `mode="single"` in `main.py`.
See [the dashboard guide](docs/DASHBOARD.md) for the controls and code layout.

I open `http://127.0.0.1:8080/docs` to see the kill, restart, status and event endpoints.
These controls run separately from the coordinators, so killing the leader does
not stop the controls or the surviving processes. Each server needs a free port.

The launcher checks `/health`, which returns only `{"ready": true}` after the
node has loaded its saved state. This means the server is ready to receive
requests; an election may still be needed before it can accept work.

Normal `/status` requests show counts and node state without sending the full
message history. I can request `/status?include_history=true` when I need that
history for debugging, but I do not use it for repeated health checks.

When a Raft worker gets no task, the same response tells it whether the job is
finished and how many tasks failed. It does not send an extra job-status request.
While waiting, it checks again after 2, 4, 8, then at most 10 seconds. Finding work
resets that delay. Task requests still confirm the leader through Raft, so they
still add `SYNC_QUEUE` entries, but idle workers add far fewer of them. Existing
SQLite logs are kept; this change does not compact or delete them.

## How do I read the events?

Starting `python main.py` creates a new run folder under `data/events/`.
Each coordinator, worker and the manager writes its own JSONL files there.
One line is one event, with a clear message and fields such as the node, term,
task, attempt and message ID. `run.json` saves the launch settings.

I can read events through the controls server:

```powershell
$page = Invoke-RestMethod "http://127.0.0.1:8080/events?after=0&limit=100"
$page.events | Select-Object timestamp, node_id, event_type, message | Format-Table -Wrap
$cursor = $page.next_cursor
$nextPage = Invoke-RestMethod "http://127.0.0.1:8080/events?after=$cursor&limit=100"
```

I use each response's `next_cursor` to get only later events. If `has_more` is
true, more saved events are waiting to be read. The cursor belongs to that run;
I start from zero after starting a new cluster. Reading events adds no Raft commands.

The terminal shows important changes. The files also contain successful HTTP
traffic and idle heartbeats for the dashboard. A successful HTTP request,
a follower saving an entry, and Raft committing that entry are separate events.
Timeouts mean delivery is uncertain; they are not reported as proven message drops.

The recorder uses a bounded background queue and rotates its files. Forced kills
can lose the buffered tail; overflow produces a `recording.gap` event, and the
API's `gap` flag reports unavailable history. These diagnostic files are separate
from the SQLite state used for Raft recovery. They currently collect processes
running on this computer. The dashboard has coordinator partitions, configurable delay,
random request/response loss and worker-link controls. Restore network clears all of them.

I explain the class, fields, event flow and limits in [the event guide](docs/EVENTS.md).
I can also open **Simulation history** in the dashboard, choose a saved simulation,
and read its events from the beginning. I can filter by node, worker or task,
and download the full recorded history as text or JSONL. Restart sessions stay
with the same simulation. The live timeline stays small; saved history keeps all
log segments by default. Old events already removed by the previous version
cannot be recovered.

I test the recorder and a real cluster with:

```powershell
python -m Tests.test_events
python -m Tests.test_events_cluster
```

## How do I kill and restart a node?

In another PowerShell terminal, I run:

```powershell
Invoke-RestMethod "http://127.0.0.1:8080/cluster/status" | ConvertTo-Json -Depth 5
Invoke-RestMethod -Method Post "http://127.0.0.1:8080/nodes/node_1/kill"
Invoke-RestMethod -Method Post "http://127.0.0.1:8080/nodes/node_1/restart"
```

The status shows each process's ID, whether it is alive, and its exit code.
A restart creates a new process with the same node ID and address. A Raft node
opens its existing SQLite database and catches up with the leader. The baseline
coordinator has an in-memory queue, so restarting it starts its configured job again.
Nodes do not restart automatically. Calling restart on a running node returns
`restarted: false`.

The same controls work for workers at `/workers/worker_1/kill` and
`/workers/worker_1/restart`. Killing a worker stops its process; task deadlines
handle unfinished work through the existing coordinator logic.

I test these controls, saved-state recovery, both modes, startup failure and cleanup with:

```powershell
python -m Tests.test_cluster_manager
```

## How do I submit a job through Raft?

I start `python main.py` with `mode="raft"`. This older command now starts the
same full cluster, including workers and controls:

```powershell
.\.venv\Scripts\python.exe -m protocols.Raft.run
```

They use ports 8011, 8012 and 8013 and save their own databases in `data/raft`.
In another terminal, I check which node is the leader:

```powershell
8011, 8012, 8013 | ForEach-Object {
    Invoke-RestMethod "http://127.0.0.1:$_/status" |
        Select-Object node_id, current_role, current_leader
}
```

I send the job to the leader's port. This example uses 8011; I change that if
`node_2` or `node_3` is the leader:

```powershell
$leaderUrl = "http://127.0.0.1:8011"
$job = @{
    width = 200
    height = 100
    tile_size = 100
    max_iterations = 100
    real_min = -2.0
    real_max = 1.0
    imag_min = -1.125
    imag_max = 1.125
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri "$leaderUrl/jobs" -ContentType "application/json" -Body $job
```

The leader returns success after Raft commits the command and its coordinator
creates the two pending tiles. Followers create their copies when they learn
that the command is committed. A restarted node rebuilds its queue from its
saved committed log before serving requests.

I can inspect any node's local queue like this:

```powershell
(Invoke-RestMethod "http://127.0.0.1:8012/status").coordinator | ConvertTo-Json -Depth 6
```

This version supports one job per cluster. Repeating the same settings does not
duplicate tiles. Different settings return HTTP 409. Invalid settings return
422. A follower returns 503 with the known leader address. A commitment timeout
also returns 503; the command may still commit, so I retry with the same settings.
The status is a local view and a follower can temporarily lag behind the leader.
The workers started by the launcher automatically request and render the tiles.

I test submission, automatic follower application, leader failure and restart
recovery using temporary databases and separate processes:

```powershell
.\.venv\Scripts\python.exe -m Tests.test_raft_jobs
```

## How do I view or download the image?

After the workers finish, I open the current leader's `/jobs/image` address in
my browser. For example, if node_1 is the leader:

```text
http://127.0.0.1:8011/jobs/image
http://127.0.0.1:8011/jobs/image?download=true
```

The first address displays the PNG. The second downloads `mandelbrot.png`.
I can also save it from PowerShell using the current `$leaderUrl`:

```powershell
Invoke-WebRequest "$leaderUrl/jobs/image?download=true" -OutFile "mandelbrot.png"
```

The coordinator first synchronizes its queue through Raft and checks that every
tile is completed. It copies the tile results, releases the request lock, then
builds the image in another thread. Each tile goes into its recorded row and
column position. Pixels that did not escape are black; other values use a blue
to orange gradient.

No job returns 404. Pending, running, failed or missing tiles return 409. A
follower or a leader without a majority returns 503. If the leader changes, I
use the new leader's address.

The PNG is generated from the committed results when requested. After a node
restart, the saved Raft log rebuilds those results, so I can generate the image
again. This endpoint is currently available in Raft mode.

I test tile placement, colors, PNG responses and recovery with:

```powershell
python -m Tests.test_image_assembler
python -m Tests.test_raft_image
python -m Tests.test_raft_image_http
```

## How do I request a task through Raft?

For a manual task request, I use the current leader address and a separate worker
ID. The automatic workers may already have taken or finished the available tiles:

```powershell
$request = @{ worker_id = "manual_worker" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri "$leaderUrl/tasks/request" -ContentType "application/json" -Body $request -TimeoutSec 15 | ConvertTo-Json -Depth 6
```

The response contains `status`, `task`, `job`, `attempt` and `deadline`. The first request
returns `status: assigned`. If I repeat it while that worker is busy, I get
`status: already_assigned`, the same tile, and the same attempt number. Another
worker ID can receive the next tile. If no task is available, I get `task: null`.
This does not mean every task is completed; some may still be running.

Before reading its queue, the leader commits a `SYNC_QUEUE` command. This command
does not change any tasks. It makes the leader apply the earlier log entries and
contact a majority before answering. It then commits `ASSIGN_TASK` before marking
the selected tile `RUNNING` and returning it. Followers apply the same assignment
when they learn it is committed. This simple approach adds a log entry and a
commitment round for each request, including busy-worker retries and empty queues.

Followers and nodes without a majority return 503. If a request times out, its
assignment may still commit. I retry with the same worker ID against the current
leader to recover that assignment. Empty or whitespace-only worker IDs return 422.

Assignments have a 30-second deadline by default. A busy-worker retry returns
the same deadline. It does not extend the assignment.

I test assignments, concurrent requests, leader failure, restart recovery and
loss of the majority with:

```powershell
.\.venv\Scripts\python.exe -m Tests.test_raft_assignment
.\.venv\Scripts\python.exe -m Tests.test_raft_assignment_http
```

The HTTP test manages its own processes and temporary databases.

## How do I run workers against Raft?

`python main.py` already starts the workers. For separately managed Raft nodes,
I can still start only the workers with:

```powershell
.\.venv\Scripts\python.exe -m worker.run_raft
```

This starts three workers. I do not run it alongside `main.py`, because both
would create workers with the same IDs. I change their count in `worker/run_raft.py`.
The workers use the addresses in `protocols/Raft/run.py`. Passing a list of
addresses to `Worker` or `WorkerManager` selects the Raft API. Passing one URL
as a string keeps the original single-coordinator API.

For each tile, the worker sends its `task_id`, `worker_id`, `attempt` and pixel
grid to `POST /tasks/complete`. The leader checks the current assignment and
the grid, commits `COMPLETE_TASK`, applies it to its queue, then returns
`accepted: true`. Followers apply the same completion when they learn it is
committed. Pixel values must be `null` or integers from 0 to `max_iterations - 1`.
This checks the shape and values, not whether the worker calculated them honestly.

If the success response is lost, the worker keeps its calculated grid and sends
the same request again. An already accepted result returns `already_completed`.
The same attempt with a different result returns 422. An obsolete attempt or
wrong worker returns `accepted: false` with `reason: stale_assignment`.

Connection failures, HTTP timeouts, and 502/503/504 responses make the worker try
the other configured addresses. It uses a known leader address when one is
provided. Between unsuccessful rounds, it waits about 1, 2, 4, then at most 5
seconds. It keeps trying until a definite response or I stop it with `Ctrl+C`.
It does not recalculate the tile during these retries. Other HTTP errors are
reported instead of silently retried. The calculated result is kept in worker
memory; if that process dies, another worker can recalculate the expired task.

Only the leader proposes `EXPIRE_TASK`. Once it commits, every replica puts the
task back in `PENDING`, or marks it `FAILED` after the configured attempt limit
(three by default). The next assignment increases the attempt number. Completion
and expiration are applied in log order, so whichever valid decision commits
first wins. Passing the deadline alone does not reject a result.

The assignment stores an absolute Unix deadline in the log. Restarting a node
or electing a leader does not give the assignment extra time. Clocks should be
synchronized between machines; clock changes can make retries happen early or
late, while committed commands still determine the shared queue state. There
are no lease renewals yet, so I choose a timeout longer than normal tile work.
The retry limit is saved with the job. Old saved assignments without a deadline
are treated as expired and recovered through a committed expiration command.

The empty-task response confirms the queue through a majority and returns
`finished: true` when a job exists and every task is completed or failed.
Workers use that response before stopping. Before a job is submitted, workers
wait. `GET /jobs/status` is also available for manual checks. `/status` remains
a local diagnostic view and can be behind on followers.

I can run the completion and recovery tests with:

```powershell
.\.venv\Scripts\python.exe -m Tests.test_raft_completion
.\.venv\Scripts\python.exe -m Tests.test_worker_retries
.\.venv\Scripts\python.exe -m Tests.test_raft_worker_recovery
```

The last test starts its own nodes and workers with temporary databases. It
discards a successful completion response, kills a worker and the leader,
checks that all tiles finish, and restarts the old leader to check its saved
results. It also checks that a node without a majority cannot confirm job
completion. The launcher controls have a separate test in `Tests.test_cluster_manager`.

The recovery test announces each step before killing or restarting a process.
Each event shows the time and the node or worker ID. Task messages also show
the task ID, attempt and new state. Repeated connection failures are summarized
every five seconds, and a successful send after a failure prints a recovery
message. This only reduces console output; the retries still happen.

I can also follow each job or task command through Raft: the leader appends it,
sends it to followers, followers save it and send acknowledgements, then the
leader commits it after a majority. Followers show when they learn the commit
position and apply the command to their own queues. An acknowledgement means
the entry was saved; it does not by itself mean the follower committed it.
`log[N]` is the zero-based Raft log position, while `task_id` identifies a tile.
Routine `SYNC_QUEUE` entries and repeated idle heartbeats stay quiet. Batch
descriptions show up to four commands, and queue changes are printed individually.
The test uses the worker IDs `worker_1`, `worker_2` and `worker_3`.

At the end, I get a table with the observed leader replacement time, task
recovery time, node restart time, task reassignments and completed/failed counts.
Task recovery includes waiting for the remaining assignment deadline. These
are measurements from a four-tile correctness test, not a rendering benchmark.
The final failure stops both followers to test loss of majority; it does not
simulate a network partition.

HTTP delivery and commitment are different events in the output. The leader
sends to each follower independently, with at most one replication request in
flight per follower. Job and task requests still wait for their own command to
be committed and applied locally before returning success. A slow follower
does not make the worker wait after that. The raw `/raft/broadcast` endpoint
returns HTTP 202 after appending locally, so its `committed` field may be false;
I check `/status` to see commitment later.

I can test the slow-follower behavior separately with:

```powershell
.\.venv\Scripts\python.exe -m Tests.test_raft_replication
```

## How do I test a worker crash in the baseline mode?

I set `mode="single"` in `main.py` and start it. While the job is running, I open
another PowerShell terminal and run:

```powershell
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8080/workers/worker_1/kill"
Invoke-RestMethod -Uri "http://127.0.0.1:8000/status" | ConvertTo-Json -Depth 5
```

The kill endpoint stops that local worker process. It does not change the task
queue directly. After the assignment deadline expires, the coordinator retries
the task and another worker can take it. After three unsuccessful attempts,
the task becomes FAILED. An attempt number prevents an old result from
completing a newer assignment.

I set `task_timeout=30` in `main.py`. This is seconds per assignment, not seconds
since the worker was killed. There are no heartbeat renewals yet, so I choose a
timeout longer than a healthy tile normally takes. If the job finishes too
quickly to kill a busy worker manually, I increase its size or iteration count.
If I kill every worker, pending tasks need a worker before they can finish.

The endpoint returns `killed: false` if the worker already stopped, and HTTP
404 for an unknown worker ID. It controls only workers started by this local
manager. It is a local demo control without authentication.

To bring a stopped worker back, I run:

```powershell
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8080/workers/worker_1/restart"
```

This starts a new process with the same worker ID. If the worker is still
running, it returns `restarted: false` and does not create a second copy.
An unknown worker ID returns HTTP 404.

The worker asks the coordinator for work again. If its previous assignment is
still valid, it recalculates that tile from the beginning with the original
deadline. Otherwise, it receives available work normally. Restarting does not
reset the queue, deadlines or attempt counts. If the job is already finished,
the restarted worker exits normally.

I can run a repeatable crash recovery test with:

```powershell
python -m Tests.test_failure_recovery
```

This test deliberately slows one worker, kills it over HTTP, and checks that
the remaining workers complete every tile. It also checks that restarting a
killed worker creates a new process and lets it finish its original assignment.

## How is the code organized?

My Raft implementation is in `protocols/Raft`. It handles elections, replication,
commitment and SQLite recovery. `RaftCoordinator` connects committed jobs,
assignments, completions and expiration decisions to each node's task queue.

I keep the coordination mode separate from the HTTP server and the rendering code.

| File or folder | What it does |
| --- | --- |
| `main.py` | Holds the settings and starts the control server. |
| `cluster/manager.py` | Starts, kills and restarts coordinator and worker processes. |
| `cluster/server.py` | Connects the control HTTP endpoints to the manager. |
| `events/` | Records structured events, correlates HTTP messages and supplies the incremental event feed. |
| `coordinator/server.py` | Builds the HTTP application with `create_app(protocol)` and passes requests to that mode. |
| `protocols/single_coordinator.py` | Implements the current baseline: one local queue, FIFO assignments, status tracking and result checks. |
| `protocols/raft_coordinator.py` | Commits queue operations, validates results and recovers timed-out assignments. |
| `protocols/Raft/` | Runs the Raft nodes, HTTP messages and persistent logs. |
| `coordinator/job.py` | Validates image settings before a job enters Raft. |
| `task/` | Holds the task queue and shared task error types. |
| `worker/` | Runs independent workers and sends their requests over HTTP. |
| `worker/run_raft.py` | Starts workers only, for separately managed Raft nodes. |
| `renderer/` and `tile_generator/` | Calculate pixels and split the image into tiles. |

Each coordination mode needs `get_status()`, `request_task(worker_id)` and
`complete_task(task_id, worker_id, result, attempt)` and `expire_tasks()`. These return the task data and
status responses the workers already use. The HTTP layer converts task errors
into HTTP responses; the mode does not depend on FastAPI.

Both modes use `main.py`. The cluster manager controls process lifetimes; it does
not assign tasks or take part in Raft elections. Other modes may need different state and merging
rules; sharing the HTTP interface does not give them the same guarantees.

## What is a Mandelbrot image?

For each pixel, I choose a complex number `c` based on its position. I start
with `z = 0` and repeat this equation:

```text
z = z² + c
```

If `abs(z)` becomes greater than `2`, I stop and use the number of iterations
to choose a color. If it does not escape within my iteration limit, I color
that pixel black. This gives me a picture like this:

![Example Mandelbrot image with a black shape and colored edges](docs/images/mandelbrot-example.png)

*This is a reference preview calculated from the example settings below. It
shows the kind of image I want to produce; the distributed render farm is
still being built.*

Mandelbrot works well for this project because each pixel can be calculated
independently. Workers can calculate different parts of the same image without
waiting for each other's results. Larger images and higher iteration limits
give them more work to share.

## Example of user input

The user will choose the image size, the area to draw and the iteration limit.
Here is an example job in JSON. These are the field names my Python classes
already use. The Raft API accepts these settings through `POST /jobs`; a form is
still planned.

```json
{
  "width": 800,
  "height": 600,
  "real_min": -2.0,
  "real_max": 1.0,
  "imag_min": -1.125,
  "imag_max": 1.125,
  "max_iterations": 100,
  "tile_size": 100
}
```

| Input | What it means |
| --- | --- |
| `width`, `height` | I want an image that is 800 pixels wide and 600 pixels high. |
| `real_min`, `real_max` | The left and right edges of the area I want to draw. |
| `imag_min`, `imag_max` | The bottom and top edges of that area. Changing these bounds lets me zoom in. |
| `max_iterations` | I repeat the equation at most 100 times for each pixel. A higher limit can show more detail near the boundary, but takes more work. |
| `tile_size` | I split the image into tiles of up to 100 × 100 pixels. This can be a system setting with a default. |

## How will I handle this input?

1. **Check the input.** The coordinator will check that the image dimensions
   are integers greater than 1, the tile size and iteration limit are positive
   integers, and each minimum bound is smaller than its maximum.
2. **Split the image.** `TileGenerator` turns this 800 × 600 image into
   **48 tiles**: 8 across and 6 down. Each tile gets an ID and pixel bounds.
   If the image size does not divide evenly, the edge tiles are smaller.
3. **Queue the work.** Each tile starts as `PENDING`. The coordinator tracks
   its status, assigned worker, attempts and result. My current `Task` class
   keeps this in memory. In Raft mode, committed commands rebuild pending tiles
   assignments, accepted results and retry decisions after a restart.
4. **Give tiles to workers.** A worker asks for work. The coordinator assigns
   a tile and marks it `RUNNING`. The worker uses the job settings and the
   tile's position in the full image to calculate its pixels.
5. **Collect results and recover unfinished work.** A worker sends back a grid
   of iteration counts. The coordinator checks the result and marks the tile
   `COMPLETED`. If a worker stops responding, its unfinished tile can go back
   into the queue for another worker. If it reaches the retry limit, I mark
   it `FAILED` and report the failure.
6. **Build the final image.** When all tiles are completed, the assembler
   converts the counts into colors and places each tile in its correct
   position. The user gets one 800 × 600 PNG image.

For example, the first tile generated from this input is:

```json
{
  "task_id": 0,
  "row_start": 0,
  "row_end": 100,
  "col_start": 0,
  "col_end": 100
}
```

This means rows 0–99 and columns 0–99: the top-left 100 × 100 pixels.
The end values are excluded, so neighboring tiles do not overlap. The worker
also needs the shared job settings above; the tile only describes its part
of the image.

## Why a durable queue and Raft?

The **durable queue** remembers what still needs to be done and what has
already finished, even after a restart. A Python queue in memory alone cannot
do that.

I now run **three coordinators with Raft** for job submission and task processing.
One is the leader. Raft keeps their saved history in agreement, so if the leader
fails, another coordinator can take over using the saved job, assignments and
results. At least two of the three must be available to commit new commands.

This is one logical durable queue with a copy inside each coordinator. I am
not adding a separate queue server. Raft confirms queue changes before
the leader sends an assignment or acknowledges a completed result.

## What have I built so far?

- [`MandelbrotRenderer`](renderer/mandelbrot.py): the equation, pixel mapping
  and a tile-rendering method. This part is still being corrected and tested.
- [`TileGenerator`](tile_generator/tile_generator.py): splits image dimensions
  into tiles, including smaller tiles at the edges.
- [`Task`](task/task.py): keeps an in-memory queue and tracks assignments,
  results, retries and failed tasks.
- [`SingleCoordinator`](protocols/single_coordinator.py): the current scheduling
  mode, using one local queue with no replication.
- [`RaftCoordinator`](protocols/raft_coordinator.py) and [`Raft`](protocols/Raft):
  accept jobs, assignments and results, recover expired tasks, and rebuild queues
  from SQLite after a restart. Workers retry through leader changes.
- [`HTTP server`](coordinator/server.py) and [`Worker`](worker/worker.py):
  exchange task requests and tile results over HTTP.
- [`main.py`](main.py) and [`ClusterManager`](cluster/manager.py): start either
  mode and provide independent kill/restart controls for coordinators and workers.
- [`Tests`](Tests): assertion tests for the renderer, task queue, worker loop,
  single-coordinator mode, Raft, HTTP jobs and assignments, and coordinator recovery.

My next milestone is image assembly, followed by live visualization and more
network failure experiments.

## Architecture diagrams

These diagrams describe the **planned distributed system**. The current Python
pieces are listed above. Raft, durable queue operations, worker retries and saved
assignment deadlines now work. Lease renewals, the web UI and image assembly are planned.
Message names describe a proposed protocol, not an implemented API.

The first milestone uses one coordinator and two workers. The diagrams show the
later architecture with three Raft coordinators and a configurable worker pool.

| Diagram | Scalable image | PNG image | Edit Mermaid source |
| --- | --- | --- | --- |
| 1. System architecture | [SVG](docs/diagrams/01-architecture.svg) | [PNG](docs/diagrams/01-architecture.png) | [Source](docs/diagrams/01-architecture.mmd) |
| 2. Normal message flow | [SVG](docs/diagrams/02-job-sequence.svg) | [PNG](docs/diagrams/02-job-sequence.png) | [Source](docs/diagrams/02-job-sequence.mmd) |
| 3. Worker failure recovery | [SVG](docs/diagrams/03-worker-recovery.svg) | [PNG](docs/diagrams/03-worker-recovery.png) | [Source](docs/diagrams/03-worker-recovery.mmd) |
| 4. Raft leader failover | [SVG](docs/diagrams/04-leader-failover.svg) | [PNG](docs/diagrams/04-leader-failover.png) | [Source](docs/diagrams/04-leader-failover.mmd) |

### 1. System architecture

The **durable task queue** is now drawn explicitly inside each coordinator. It
is one logical queue with three local replicas, not a separate broker or a
fourth server. Each replica holds pending, running, completed and failed tile
records, including attempts, leases and accepted results. The scheduler reads
its local queue; Raft replicates the commands that change it.

Each coordinator has its own persistent log and applies committed commands to
its queue replica. The in-memory queue is recoverable from that committed log
history; a Python collection alone is not durable. Replicas can temporarily lag
and agree after applying the same committed history. The assembler is one
logical role and can run alongside the leader rather than on a separate server.
Replicating full tile grids intentionally limits the initial version to small jobs.

![Planned system architecture](docs/diagrams/01-architecture.svg)

### 2. Normal message flow

The **Durable task queue** lane is the leader's local queue replica. Arrows
between that lane and the scheduler are local reads and state-machine calls,
not network messages to another service. Followers apply the same commands to
their own queue replicas when they learn which entries are committed.

The diagram explicitly shows enqueueing new tiles as `PENDING`, reading pending
work, applying assignments as `RUNNING`, updating leases, storing accepted
results as `COMPLETED`, and reading completed grids for assembly. Queue writes
are applied only after Raft commitment.

Workers pull tiles and return iteration grids. Job settings contain `width`,
`height`, `real_min`, `real_max`, `imag_min`, `imag_max`, and `max_iterations`.
Tile coordinates use `row_start`, `row_end`, `col_start`, and `col_end`; end bounds
are exclusive and coordinates refer to the full image. Grid dimensions must
match those bounds. Python `None` is encoded as JSON `null` for pixels that do
not escape within the iteration limit.

The leader acknowledges assignments, results and any lease extension only after
commitment. Worker heartbeats are separate from Raft heartbeats. A liveness-only
heartbeat need not change replicated state; a lease renewal does.

![Planned normal message sequence](docs/diagrams/02-job-sequence.svg)

### 3. Worker failure recovery

All task statuses shown belong to the **durable task queue**. After committed
expiration, unfinished work is re-enqueued as `PENDING`, or retained as `FAILED`
when the attempt limit is reached. The next assignment updates the same queue
record with a new attempt and lease token.

The leader proposes expiration; followers never change task state using their
own clocks. Commands check the current attempt, token and, for expiration, the
observed lease version when they are applied. This makes races with completion
or renewal deterministic. A matching retry of an accepted completion returns
the existing acknowledgment; an obsolete attempt cannot replace the result.

An expired attempt becomes pending again or enters the durable failed-task list
if the configured attempt limit is reached. The exact lease duration and retry
limit are configuration choices. Wall-clock timeout detection is only a trigger
for a proposal; committed state transitions determine which result is accepted.
The current implementation preserves each assignment's absolute deadline across
leader changes. Lease renewals are not implemented yet.

![Planned worker recovery](docs/diagrams/03-worker-recovery.svg)

### 4. Raft leader failover

This scenario crashes the leader after it commits a tile completion and applies
it to **durable queue replica A**, but before the worker receives its
acknowledgment. The new leader applies the committed history to **replica B**
and reads that replica to recognize the duplicate. The queue stays consistent
with the accepted result and the retry does not add another completed tile.
The new leader commits a no-op in its own term to establish the committed
history before acknowledging the retry. Pending work, attempts, leases and
accepted grids are preserved in the queue state. The PNG can be rebuilt from
those accepted grids.

![Planned Raft leader failover](docs/diagrams/04-leader-failover.svg)

Three coordinators require a majority of two for progress. A leader's new
current-term entry can commit with its own durable copy and one follower's;
the other follower may catch up later. Election, log freshness and commitment
rules follow the [Raft paper](https://raft.github.io/raft.pdf), sections 5.2-5.4.

### Editing and rendering

The `.mmd` files are editable text. Paste one into the
[Mermaid Live Editor](https://mermaid.live/) to preview it. The checked-in SVGs
open directly in a browser and do not require an editor extension.

The shared `docs/diagrams/mermaid-config.json` controls the exported appearance.
These exports were generated with Mermaid CLI 12.0.0. For PNG output, use a
`.png` output filename; `--size 2400` sets the maximum image dimension.
With [Mermaid CLI](https://github.com/mermaid-js/mermaid-cli) installed, run this
from the repository root for each source you change:

```sh
mmdc -i docs/diagrams/01-architecture.mmd -o docs/diagrams/01-architecture.svg -c docs/diagrams/mermaid-config.json -b white
```

Mermaid syntax references: [flowcharts](https://mermaid.js.org/syntax/flowchart.html)
and [sequence diagrams](https://mermaid.js.org/syntax/sequenceDiagram.html).
