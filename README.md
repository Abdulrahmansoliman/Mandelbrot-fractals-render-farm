# Mandelbrot Render Farm: Raft, Failures, and Recovery

What happens if the leader dies while workers are still doing their jobs? What if it is alive, but the other coordinators cannot reach it? And how do I know that the new leader did not lose work that was already accepted?

These are the questions I am working on in this project. I built a render farm with **three Raft coordinators, independent worker processes, persistent logs, and a live dashboard**. I can kill processes, disconnect nodes, delay messages, and drop requests or replies while a job is running.

My goal is to use several workers to build one complete Mandelbrot image, while keeping track of their work through failures. If a worker stops or the leader changes, I want the system to recover and finish the image without losing results that were already committed.

**[Open the live dashboard](https://mandelbrot-soliman.swedencentral.cloudapp.azure.com/)** · [Local setup](#run-it-locally) · [Chaos demo](#run-a-chaos-demo) · [Automated failure tests](#run-the-failure-tests)

The public dashboard requires a shared login. It runs separate processes on one Azure VM, so I can demonstrate process and communication failures there. Losing that VM would stop the whole deployment.

## What are we building together?

A **Mandelbrot image** shows a fractal. To draw it, I use each pixel's position to get a complex number `c`. For each pixel, I start with `z = 0` and repeat this calculation.

```text
z = z² + c
```

If `|z| > 2`, the point escapes. How quickly it escapes determines the pixel's color. If it hasn't escaped by the time I reach the iteration limit, I color the pixel black.

**Why so many iterations?** A point near the fractal's boundary can take a long time to escape. If I stop too early, I might color it black. A higher limit helps me see more detail along the boundary.

An **800 × 600 image has 480,000 pixels**. At 1,000 iterations per pixel, that's up to **480 million repetitions**, though many pixels finish much earlier.

Since each pixel is independent, I can split the image into **48 tiles** of 100 × 100 pixels each. Workers calculate different tiles at the same time and send them back so I can put the image together.

![Example Mandelbrot image with a black shape surrounded by colorful patterns](docs/images/mandelbrot-example.png)

*An example Mandelbrot render. During a simulation, the dashboard builds the image tile by tile from the workers' accepted results.*

It is like building a puzzle together: the workers make the pieces, and the coordinators keep the shared task list. I want to see both the image coming together and what happens to that task list when someone stops working or loses contact. The final image lets me check whether all the pieces made it back; the logs and failure tests help me check how the system got there.

## What is actually running?

```mermaid
flowchart TB
    D[Dashboard: inspect state and inject failures]
    subgraph Coordinators[Three separate coordinator processes]
        L[Leader: proposes task decisions]
        F1[Follower 1: own log and queue]
        F2[Follower 2: own log and queue]
        L <-->|Raft messages| F1
        L <-->|Raft messages| F2
        F1 <-->|Election messages| F2
    end
    W[Worker processes: request tiles and submit results]
    W <-->|HTTP requests and retries| L
    D -.->|Observe and control| Coordinators
    D -.->|Observe and control| W
```

Each coordinator has **its own SQLite log and its own task queue**. They communicate over HTTP. The leader records decisions such as creating a job, assigning a tile, accepting a result, and expiring an assignment. The followers replicate those decisions and apply the committed ones to their own queues.

Workers know the coordinator addresses and retry when a coordinator is unavailable or leadership changes. They calculate tiles; coordinators manage the task history. The dashboard observes these processes and sends failure controls. It does not choose the leader or repair the log for Raft.

## How I can cause a failure and manage it

I start a simulation, then use the failure controls and process cards. This is what I expect to see:

| Failure I introduce | What should happen | How I recover and check it |
| --- | --- | --- |
| **Kill a worker** while it owns a tile | Its assignment stays recorded. After its deadline, the leader can commit an expiration and assign a new attempt. Other workers can continue. | Restart the worker if needed. Inspect the tile's worker and attempt number; check that it eventually completes. |
| **Kill leader** | Assignments and result confirmations may pause during the election. The other two coordinators can elect a replacement. | Restart the stopped coordinator. Watch it catch up without removing previously committed completions. |
| **Isolate leader** | The old leader stays alive but cannot commit alone. The connected pair can elect a replacement and continue. | Press **Restore network**. Watch the old leader learn the newer term and catch up. |
| **Total partition** | All three processes remain alive, but none has a majority. New assignments and completions cannot be confirmed. | Press **Restore network**. Check majority contact, new commits, useful work, and replica catch-up separately. |
| **Delay or drop requests** on a selected connection | Requests take longer or do not reach their destination. Retries and elections may follow, depending on which connection is affected. | Remove that rule or restore the network. Inspect the recorded messages and whether accepted work resumes. |
| **Drop replies** after a request is processed | The worker may not know that its result was already accepted, so it submits it again. | Restore replies. An identical completion for the same accepted attempt should succeed without completing the tile twice. |
| A tile exhausts its attempts | It becomes **FAILED**, in the dead-letter queue (DLQ), instead of retrying forever. | Fix the fault, restart stopped workers, then open a coordinator's **Local task state → Failed (DLQ) → Retry task**. |

**Restore network does not restart killed processes.** I restart those separately. Likewise, retrying a failed tile does not repair its connection. The default task limit is three attempts; a manual retry grants another batch while keeping attempt numbers increasing. A late result from an old attempt cannot complete a newer assignment.

Network failures are injected around the actual HTTP messages in the application. They do not change the operating system firewall. Monitoring stays connected, which lets me inspect a node even when it cannot talk to its peers.

## Run a chaos demo

For a visible demonstration, I choose **Slow demo**, three workers, and enough tiles to keep the job active. An 800 × 600 image with 50 × 50 tiles gives 192 tasks. Slow mode adds real process delays and longer election timeouts; I use **Normal** for performance measurements.

Before starting, I open **Simulation settings → Plan chaos**, replace the example with the following actions, and press **Save plan**, then **Start new simulation**.

| Seconds after job startup | Scheduled action | What I watch |
| --- | --- | --- |
| 5 | Kill `worker_1` | Its assigned tile remains recorded while other workers continue. |
| 15 | Restart `worker_1` | A new worker process starts; unfinished assignments still follow their deadlines. |
| 25 | Configure `worker_2` ↔ all coordinators: 250 ms delay, 30% request loss, 30% response loss | Delayed messages, uncertain replies, and worker retries. |
| 40 | Restore network | Delay and loss rules clear. |
| 50 | Kill the current leader | Leadership changes and accepted work resumes. |
| 75 | Restart the leader killed by this plan | The plan remembers which coordinator it killed; that node catches up. |
| 90 | Partition all coordinators | Commit positions stop advancing without a majority. |
| 115 | Restore network | Majority contact returns, then new commits, completed tiles, and replica catch-up. |

This is a demo plan to run, not a claim that every run has identical timing. Loss is sampled per message. Actions execute one at a time, so a slow restart can delay the next action. The clock starts after cluster startup and job creation commits; slow mode does not multiply the scheduled seconds.

I check **Scheduled chaos** for actual execution times and failed or skipped actions. A completed action only means the fault control ran; it does not prove the system recovered. If the image finishes too early, I increase the number of tiles and start a new simulation. **Cancel pending actions** leaves existing faults in place, so I still need to restore connections and restart stopped processes.

The [chaos planner guide](docs/CHAOS_PLAN.md) explains the scheduler and available actions. For individual experiments, I can use the same controls manually.

## What should I look at during the demo?

| Dashboard view | What it tells me |
| --- | --- |
| **Coordinator cards** | Each node's role, election term, log length, committed length, and applied length. |
| **Local task state** | What that particular coordinator knows about pending, running, completed, and failed tiles. I can compare replicas. |
| **Message arrows and recent messages** | Votes, replication, worker requests, and recorded failures. An arrow is activity evidence, not proof of commitment. |
| **Recovery panel** | After restoration: time to majority contact, a new commit, the next completed tile, and replica catch-up. |
| **Graphs** | Accepted work over time, with failure and recovery events. A flat section means no newly recorded accepted results; workers may still be calculating or retrying. |
| **View summary / Simulation history** | The sequence of elections, crashes, partitions, retries, and recovery, including after the live animation disappears. |

For example, `Log = 12`, `Commit = 10`, and `Applied = 8` means the node has saved 12 entries, knows the first 10 are committed, and has processed only the first 8 in its queue. Entries 9 and 10 still need applying. Entries 11 and 12 are not yet safe to apply.

The committed entries form a **prefix**: the agreed beginning of the log. An uncommitted **suffix** is the part after that beginning, which may be replaced during recovery. It is like a shared task notebook: a replacement leader must keep the agreed pages, but may need to correct unfinished notes at the end.

A follower can temporarily show an older queue. Two disconnected nodes can even both report **Leader** in different terms. These are local observations; a leader badge does not prove that a node can reach a majority. **Pause live view** pauses the display only.

## Why the system stops without a majority: CP

For authoritative task operations, I chose **consistency during a partition over always accepting requests**. This is the CP choice in CAP. With three coordinators, a majority is two.

If the network splits into two coordinators and one, the connected pair can elect a leader and commit work. The isolated coordinator cannot confirm new assignments or completions. If every coordinator is isolated, new commits stop until communication is restored.

Why accept that pause? Imagine two leaders independently giving the same tile to different workers and both saying that their decisions are final. I would then need to reconcile conflicting task histories. Requiring a majority prevents each isolated side from making its own confirmed decisions.

A worker receives an assignment or a successful completion reply only after the decision is committed and applied. Before using its queue for these operations, the leader also commits a `SYNC_QUEUE` entry and applies the history through it. Followers can still display older committed state in the dashboard; those observation views are not authoritative reads.

During an outage, workers may continue calculating existing assignments and retain results in memory for retries. Already received pixels can remain visible. That does not mean new results are being confirmed without a majority. Recovery also needs a reachable majority and sufficiently stable communication; it cannot succeed under every possible sequence of failures.

## Run the failure tests

After [local setup](#run-it-locally), run these from the project root. They create their own temporary clusters and storage; they do not inject faults into the public demo.

```powershell
# Scheduled leader crash/restart, dropped worker replies, partition, and restoration
.\.venv\Scripts\python.exe -m Tests.test_chaos_http

# No new commits during a total partition; recovery and final pixel checks
.\.venv\Scripts\python.exe -m Tests.test_total_partition

# Isolated leader refuses work; the connected majority continues
.\.venv\Scripts\python.exe -m Tests.test_network_partition
```

On macOS or Linux, replace `.\.venv\Scripts\python.exe` with `.venv/bin/python`.

These tests check different things:

- [Scheduled chaos](Tests/test_chaos_http.py) starts three real coordinators, executes the fault plan, checks all 16 tiles complete, and checks that the image can be downloaded. It also checks cancellation and that restarting a saved simulation does not replay its plan. Its automated plan drops replies; the longer dashboard plan above also adds delay and request loss.
- [Total partition](Tests/test_total_partition.py) partitions an unfinished job and checks that commit positions do not advance, assignments are refused, and a worker gets no false success reply. After healing, it compares the saved committed logs, checks duplicate completion handling, and compares the recovered image's pixels against a local render.
- [Leader isolation](Tests/test_network_partition.py) keeps the coordinator processes alive while isolating the leader. It checks minority refusal, majority progress, preservation of committed history, and catch-up after healing.

For a measured comparison, I stop the live simulation and open **Statistics & comparison**. It runs the single-coordinator baseline and Raft with matching workloads for applicable scenarios. I can inspect recovery, missing results, and lost committed entries, then export JSON. Coordinator partition scenarios apply only to Raft. See the [measurement definitions](docs/STATISTICS.md).

### A recorded deployment run

In the December 11, 2026 process-deployment test, the leader was killed and restarted while three workers rendered a 400 × 300 image. A replacement leader was observed after **3.088 seconds**. All three coordinators finished with **48 completed tiles, zero failed tiles**, and log, committed, and applied lengths of **196**. The final PNG was produced. This is one measured run, not a recovery-time guarantee; the [deployment notes](docs/AZURE.md#process-deployment-validation) record its details.

## Run it locally

Use Python 3.14 or newer and Git. The default launcher starts separate processes; Docker is optional. There is no frontend build step.

```bash
git clone https://github.com/Abdulrahmansoliman/Mandelbrot-fractals-render-farm.git
cd Mandelbrot-fractals-render-farm
```

### Windows — PowerShell

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

$dashboardLogin = Get-Credential -Message "Choose the dashboard username and password"
$env:FARM_AUTH_USERNAME = $dashboardLogin.UserName
$env:FARM_AUTH_PASSWORD = $dashboardLogin.GetNetworkCredential().Password

.\.venv\Scripts\python.exe main.py
```

### macOS or Linux — Bash

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt

read -r -p "Dashboard username: " FARM_AUTH_USERNAME
read -r -s -p "Dashboard password: " FARM_AUTH_PASSWORD
printf '\n'
export FARM_AUTH_USERNAME FARM_AUTH_PASSWORD

.venv/bin/python main.py
```

Use ASCII credentials with no colon in the username. Open **[localhost:8080](http://127.0.0.1:8080/)** and sign in using the credentials you just chose. They last for this terminal session. See [authentication](docs/AUTH.md).

Choose **Start new simulation** for a fresh job, or **Restart saved simulation** to recover the previous job from its databases. **Stop simulation** stops the children and leaves the dashboard open; **Ctrl+C** stops the launcher. If port 8080 is occupied, stop the earlier launcher first. API documentation is at [localhost:8080/docs](http://127.0.0.1:8080/docs).

## Why Mandelbrot?

Each pixel can be calculated independently, so I can divide the image into rectangular tiles. For a pixel's complex coordinate `c`, a worker starts with `z = 0` and repeats `z = z*z + c`. If `abs(z)` exceeds 2, its iteration count determines the color; pixels that do not escape within the limit are black.

Changing the image size, tile size, and iteration limit lets me vary the workload. More workers let me test concurrent assignments and retries. Local mode supports 1–16 workers; the small public VM has lower limits. Scaling the workload is useful for keeping failures visible, but adding workers on one machine does not demonstrate recovery from losing that machine.

## Where the distributed systems code lives

| Location | Responsibility |
| --- | --- |
| [protocols/Raft](protocols/Raft) | Elections, voting, log replication, commitment, and SQLite persistence. |
| [protocols/raft_coordinator.py](protocols/raft_coordinator.py) | Applying Raft commands to the task queue and confirming worker operations. |
| [task](task) and [worker](worker) | Assignments, deadlines, attempt checks, result submissions, and retries. |
| [network](network) | Injecting message delays, loss, and disconnections. |
| [cluster](cluster) | Starting, killing, and restarting processes; scheduling chaos. |
| [dashboard](dashboard) and [events](events) | Local state, message activity, recovery observations, and saved history. |
| [statistics_lab](statistics_lab) | Failure comparisons, result/log audits, and progress graphs. |

## Current limits

- The public deployment is one VM. Remote deployment would also need event forwarding and fault-rule distribution; the current dashboard uses local event files and shared rule files.
- Tile results are stored in the replicated log. Large jobs grow that log; compaction is not implemented.
- Each simulation has one job. Assignment deadlines are not renewed, so a healthy but slow worker can time out.
- A worker holds an unacknowledged result in memory. If it crashes, another attempt may have to calculate that tile again. Duplicate submissions are handled safely, but computation is not guaranteed to happen exactly once.
- Result checks validate the assignment, dimensions, and allowed values. They do not prove an untrusted worker calculated the pixels honestly. Raft coordinators are assumed to follow the protocol.

More details: [dashboard](docs/DASHBOARD.md), [network failures and recovery](docs/NETWORK_FAILURES.md), [chaos plans](docs/CHAOS_PLAN.md), [DLQ retries](docs/DLQ_RETRIES.md), [statistics](docs/STATISTICS.md), [events](docs/EVENTS.md), [Azure deployment](docs/AZURE.md), and [optional Docker runtime](docs/DOCKER.md).

